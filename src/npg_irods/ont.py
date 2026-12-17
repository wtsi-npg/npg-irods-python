# -*- coding: utf-8 -*-
#
# Copyright © 2021, 2022, 2023, 2024, 2026 Genome Research Ltd. All
# rights reserved.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
#

"""ONT-specific business logic API."""

import re
import shlex
from dataclasses import dataclass
from datetime import datetime
from os import PathLike
from pathlib import PurePath
from typing import Any, Generator, Iterable, Optional, Type

from npgmlwarehouse.db.schema import OseqFlowcell, Sample, Study
from partisan.exception import RodsError
from partisan.icommands import iquest
from partisan.irods import AC, AVU, Collection, DataObject
from sqlalchemy import asc, distinct, or_
from sqlalchemy.orm import Session
from structlog import get_logger

from npg_irods.common import infer_zone, update_metadata, update_permissions
from npg_irods.db.mlwh import SQL_CHUNK_SIZE
from npg_irods.db.mlwh_cache import SAMPLE_KEY, STUDY_KEY
from npg_irods.metadata.common import SeqConcept
from npg_irods.metadata.lims import (
    ensure_consent_withdrawn,
    has_consent_withdrawn_metadata,
    make_public_read_acl,
    make_sample_acl,
    make_sample_metadata,
    make_study_acl,
    make_study_metadata,
)
from npg_irods.metadata.ont import Instrument

log = get_logger(__package__)

# We are using the tag identifiers defined by ONT in their barcode arrangement files,
# which you can find distributed with MinKNOW and Guppy.
TAG_IDENTIFIER_GROUP = "tag_id"
TAG_IDENTIFIER_REGEX = re.compile(r"(?P<tag_id>\d+)$")

# Directories ignored when searching the run folder for directories containing deplexed
# data. Examples of sibling directories that are not ignored: fast5_fail, fast5_pass
IGNORED_DIRECTORIES = ["other_reports"]


@dataclass(order=True)
class Component:
    """A set of reads from an ONT sequencing run."""

    experiment_name: str
    """The experiment name recorded in MinKNOW."""
    instrument_slot: int
    """The 1-based instrument slot index where the flowcell was run."""

    tag_identifier: Optional[str]
    """The tag identifier, if the reads are from a multiplexed pool."""

    def __init__(
        self,
        experiment_name: str,
        instrument_slot: int,
        tag_identifier: Optional[str] = None,
    ):
        self.experiment_name = experiment_name
        self.instrument_slot = instrument_slot
        self.tag_identifier = tag_identifier


def apply_metadata(
    mlwh_session: Session, since: datetime = None, until: datetime = None, zone=None
) -> tuple[int, int, int]:
    """Apply iRODS metadata to ONT run collections that have been created in iRODS
    within a specified time range. This function detects runs that are multiplexed
    and adds relevant tag identifier and tag index primary metadata to the deplexed
    collections.

    Collections to annotate are identified by having ont:experiment_name and
    ont:instrument_slot metadata already attached to them. This is done for example,
    by the process which moves sequence data from the instrument into iRODS.

    Args:
        mlwh_session: An open SQL session.
        since: A datetime. Limit updates to collections created at this time or later.
        until: A datetime. Limit updates to collections created at this time or earlier.
        zone: The iRODS zone to search for metadata to update.

    Returns:
        A tuple of the number of paths found, the number of paths whose metadata
    were changed and the number of errors encountered.
    """
    if since is None:
        since = datetime.fromtimestamp(0)  # Everything since the Epoch
    if until is None:
        until = datetime.now()

    num_found, num_updated, num_errors = 0, 0, 0

    try:
        colls = find_run_collections(since=since, until=until, zone=zone)
        num_found = len(colls)
        log.info("Collections found", num_colls=len(colls))

        for i, coll in enumerate(colls):
            try:
                expt = coll.avu(Instrument.EXPERIMENT_NAME).value
                slot = coll.avu(Instrument.INSTRUMENT_SLOT).value
                tag_id = (
                    coll.avu(Instrument.TAG_IDENTIFIER).value
                    if coll.has_metadata_attrs(Instrument.TAG_IDENTIFIER)
                    else None
                )

                c: Component = Component(
                    experiment_name=expt, instrument_slot=slot, tag_identifier=tag_id
                )

                if annotate_results_collection(coll, c, mlwh_session):
                    log.info("Updated", item=i, path=coll, comp=c)
                    num_updated += 1
                else:
                    num_errors += 1
            except RodsError as re1:
                log.error(re1.message, item=i, code=re1.code)
                num_errors += 1
            except Exception as e:
                log.error(e)
                num_errors += 1

    except RodsError as re2:
        log.error(re2.message, code=re2.code)
        num_errors += 1
    except Exception as e:
        log.error(e)
        num_errors += 1

    return num_found, num_updated, num_errors


def annotate_results_collection(
    path: PathLike | str, component: Component, mlwh_session: Session
) -> bool:
    """Add or update metadata on an existing iRODS collection containing ONT data.

    There are two main types of run; single-sample and multiplexed-sample. In the
    former, the sequence data files lie directly in the fast5_* / pod5_* / fastq_* etc.
    collections. In the latter, each of the fast5_* / pod5_* / fastq_* etc. collections
    contain further collections named barcode01, barcode02 etc. and it is within these
    that the sequence data files lie.

    This function handles both types of run by detecting the presence of the barcode
    collections. For single-sample runs metadata are added to the runfolder collection
    i.e. to the collection given by the `path` argument. In multiplexed-sample runs,
    metadata are added to each of the barcode01, barcode02 etc. collections.

    The metadata added are fetched from the ML warehouse and include information on the
    sample and the associated study, including data access permissions. This function
    also sets the appropriate permissions in iRODS.

    This function is idempotent. No harm will come from running it on an already
    up-to-date collection.

    Args:
        path: A collection path to annotate.
        component: A Component describing the portion of an instrument
        mlwh_session: An open SQL session.

    Returns:
        True on success.
    """
    c = component
    log.debug("Searching the ML warehouse", comp=c)

    flowcells = find_flowcells_by_component(mlwh_session, c)
    if not flowcells:
        log.warn("Failed to find flowcell information in the ML warehouse", comp=c)
        return False

    coll = Collection(path)
    if not coll.exists():
        log.warn("Collection does not exist", path=coll, comp=c)
        return False

    if not is_multiplexed(flowcells):
        log.info("Found non-multiplexed", comp=c)
        # Non-multiplexed is the simpler case where we can give all files the same
        # permission because there can only be one owner of each file.
        try:
            # Secondary metadata. Updating this here is an optimisation to reduce
            # turn-around-time. If we don't update, we just have to wait for a
            # cron job to call `ensure_secondary_metadata_updated`.
            _do_secondary_metadata_and_perms_update(coll, flowcells)
        except RodsError as e:
            log.error(e.message, code=e.code)
            return False

        return True

    log.info("Found multiplexed", comp=c)
    num_errors = 0

    # Multiplexed is more complex because de-multiplexed files will have a single owner,
    # while files whose scope is the entire run, including raw data and reports, may
    # have a single owner but could have conflicting owners. In the case of conflicting
    # owners we do not give read permissions, except where the file contents are not
    # sensitive.
    #
    # First handle the de-multiplexed files:
    #
    # This expects the barcode directory naming style created by current ONT's
    # Guppy de-multiplexer which creates several subdirectories e.g. "fast5_pass",
    # "fast_fail". Each of these subdirectories contains another directory for each
    # barcode, plus miscellaneous directories such as "mixed" and "unclassified".
    barcode_colls = set()

    for fc in flowcells:
        try:
            bcomp = Component(c.experiment_name, c.instrument_slot, fc.tag_identifier)

            for bcoll in barcode_collections(coll, fc.tag_identifier):
                log.info(
                    "Annotating",
                    path=bcoll,
                    comp=bcomp,
                    sample=fc.sample,
                    study=fc.study,
                )

                barcode_colls.add(bcoll)
                # Primary metadata. We are adding the full tag identifier to enable ML
                # warehouse lookup given just an iRODS path as a starting point. The tag
                # identifier to tag index transformation loses information (the tag
                # prefix), so the existing tag index AVU doesn't allow this.
                bcoll.supersede_metadata(
                    AVU(Instrument.TAG_IDENTIFIER, fc.tag_identifier),
                    AVU(SeqConcept.TAG_INDEX, tag_index_from_id(fc.tag_identifier)),
                    history=True,
                )

                # Secondary metadata. Updating this here is an optimisation to reduce
                # turn-around-time. If we don't update, we just have to wait for a
                # cron job to call `ensure_secondary_metadata_updated`.
                _do_secondary_metadata_and_perms_update(bcoll, [fc])
        except RodsError as e:
            log.error(e.message, code=e.code)
            num_errors += 1

    zone = infer_zone(path)
    studies = {fc.study for fc in flowcells}
    if len(studies) == 1:
        managed_acl = make_study_acl(studies.pop(), zone=zone)
    else:
        managed_acl = []

    # Now handle all collections from the root down, omitting the barcode collections
    # we've already addressed
    for item in [coll, *coll.contents(recurse=True)]:
        if isinstance(item, Collection) and item not in barcode_colls:
            num_errors += _set_managed_or_public_access(item, managed_acl)

    return num_errors == 0


def ensure_secondary_metadata_updated(
    item: Collection | DataObject, mlwh_session: Session
) -> bool:
    """Update secondary metadata on an iRODS path, using information from the ML
    warehouse.

    Args:
        item: iRODS path to update.
        mlwh_session: An open SQL session.

    Returns:
        True if any changes were made.
    """
    expt = item.avu(Instrument.EXPERIMENT_NAME).value
    slot = item.avu(Instrument.INSTRUMENT_SLOT).value
    tag_id = (
        item.avu(Instrument.TAG_IDENTIFIER).value
        if item.has_metadata_attrs(Instrument.TAG_IDENTIFIER)
        else None
    )

    component = Component(expt, slot, tag_id)

    return annotate_results_collection(item, component, mlwh_session=mlwh_session)


def requires_managed_access(item: Collection | DataObject) -> bool:
    """Return True if the given iRODS path requires managed access control.

    Data objects containing primary sequence or genotype data should be managed.
    For ONT that means fast5, pod5, fastq, bed and bam files. Sequencing summary
    files may contain sequence data, so these are also managed.

    The main cases for unmanaged access are report files, final summary files and sample
    sheets.

    We run iRODS with permissive access controls, so permissions on collections have
    no effect. However, this function will always return True for a collection so that
    if we do enable strict access controls, the default will prevent reading.
    """
    if isinstance(item, DataObject):
        p = PurePath(item.path, item.name)

        suffixes = [suffix.casefold() for suffix in p.suffixes]
        managed = [".bam", ".bed", ".fast5", ".fastq", ".pod5"]

        if p.name.startswith("sequencing_summary") and ".txt" in p.suffixes:
            return True

        if any(suffix in managed for suffix in suffixes):
            return True

        known_safe = [
            "barcode_alignment_",
            "final_summary_",
            "output_hash_",
            "pore_",
            "report_",
            "sample_sheet_",
            "temperature_",
            "throughput_",
        ]

        name = p.name.casefold()
        for prefix in known_safe:
            if name.startswith(prefix):
                return False

    return True


def find_recent_expt(sess: Session, since: datetime) -> list[str]:
    """Find recent ONT experiments in the ML warehouse database.

    Find ONT experiments in the ML warehouse database that have been updated
    at, or since a specified date and time. If any element of the experiment (any of
    the positions in a multi-flowcell experiment, any of the multiplexed
    elements within a position) have been updated in the query window, the
    experiment name will be returned.

    Args:
        sess: An open session to the ML warehouse.
        since: A datetime.

    Returns:
        List of matching experiment name strings
    """

    rows = (
        sess.query(distinct(OseqFlowcell.experiment_name))
        .filter(OseqFlowcell.recorded_at >= since)
        .all()
    )

    return [val for val, in rows]


def find_updated_components(
    sess: Session,
    since: datetime,
    until: datetime,
    include_tags=True,
    changed_sample_ids: Optional[Iterable[str]] = None,
    changed_study_ids: Optional[Iterable[str]] = None,
) -> Generator[Component, Any, None]:
    """Return the components of runs whose ML warehouse metadata has been updated
    at or since the given date and time.

    Args:
        sess: An open SQL session.
        since: A datetime.
        until: A datetime.
        include_tags: Resolve the components to the granularity of individual tags,
          rather than as whole runs. Optional, defaults to True.
        changed_sample_ids: Optional set of Sample IDs whose content has changed
            within the time range. If provided, Sample updates are filtered to
            these IDs rather than using recorded_at.
        changed_study_ids: Optional set of Study IDs whose content has changed
            within the time range. If provided, Study updates are filtered to
            these IDs rather than using recorded_at.

    Returns:
        An generator over the matching components.
    """
    columns = [OseqFlowcell.experiment_name, OseqFlowcell.instrument_slot]

    if include_tags:
        columns.append(OseqFlowcell.tag_identifier)

    if (
        changed_sample_ids is not None
        and changed_study_ids is not None
        and not changed_sample_ids
        and not changed_study_ids
    ):
        return

    filters = [OseqFlowcell.recorded_at.between(since, until)]

    if changed_sample_ids is None:
        filters.append(Sample.recorded_at.between(since, until))
    elif changed_sample_ids:
        filters.append(getattr(Sample, SAMPLE_KEY).in_(changed_sample_ids))

    if changed_study_ids is None:
        filters.append(Study.recorded_at.between(since, until))
    elif changed_study_ids:
        filters.append(getattr(Study, STUDY_KEY).in_(changed_study_ids))

    query = (
        sess.query(*columns)
        .distinct()
        .join(OseqFlowcell.sample)
        .join(OseqFlowcell.study)
        .filter(or_(*filters))
        .group_by(*columns)
    )

    order = [asc(OseqFlowcell.experiment_name), asc(OseqFlowcell.instrument_slot)]
    if include_tags:
        order.append(asc(OseqFlowcell.tag_identifier))
    query = query.order_by(*order)

    for cols in query.yield_per(SQL_CHUNK_SIZE):
        yield Component(*cols)


def find_flowcells_by_component(
    sess: Session, component: Component
) -> list[Type[OseqFlowcell]]:
    """Return the flowcells for this component.

    Args:
        sess: An open SQL session.
        component: An ONT run component.

    Returns:
        The OseqFlowcells for the component.
    """
    query = (
        sess.query(OseqFlowcell)
        .distinct()
        .filter(OseqFlowcell.experiment_name == component.experiment_name)
    )

    if component.instrument_slot is not None:
        query = query.filter(OseqFlowcell.instrument_slot == component.instrument_slot)

    if component.tag_identifier is not None:
        query = query.filter(OseqFlowcell.tag_identifier.like())

    return query.order_by(
        asc(OseqFlowcell.experiment_name),
        asc(OseqFlowcell.instrument_slot),
        asc(OseqFlowcell.tag_identifier),
        asc(OseqFlowcell.tag2_identifier),
    ).all()


def find_run_collections(
    since: datetime, until: datetime, zone: str = None
) -> list[Collection]:
    """Find ONT run collections in iRODS by their metadata and creation time.

    Args:
        since: The earliest creation date of the collections to find.
        until: The latest creation date of the collections to find.
        zone: The federated iRODS zone in which to find collections. Optional,
            defaults to "seq". Use None to search the local zone.

    Returns:
        Paths of collections created between these times.
    """
    args = []
    if zone is not None:
        args.extend(["-z", shlex.quote(zone)])

    # Note: tab separation, creation time, then path
    args.append("%s\t%s")

    # Put the timestamp output first because it will not contain tabs, while the iRODS
    # path technically could contain tabs.
    query = (
        "select COLL_CREATE_TIME, COLL_NAME where "
        f"META_COLL_ATTR_NAME = '{Instrument.EXPERIMENT_NAME}' and "
        f"META_COLL_ATTR_NAME = '{Instrument.INSTRUMENT_SLOT}'"
    )

    # iquest mixes logging and data in its output
    ignore1 = f"Zone is {zone}" if zone is not None else "Zone is"
    ignore2 = "CAT_NO_ROWS_FOUND"

    paths = []
    for line in iquest(*args, query).splitlines():
        if line.startswith(ignore1) or line.startswith(ignore2):
            continue
        created, path = line.split("\t", 1)
        if int(since.timestamp()) <= int(created) <= int(until.timestamp()):
            paths.append(path)

    return [Collection(p) for p in paths]


def ont_tag_identifier(tag_index: int) -> str:
    """Return an ONT tag identifier in tag set EXP-NBD104, given a tag index."""
    return f"NB{tag_index:02d}"


def is_multiplexed(flowcells: list[type[OseqFlowcell]]) -> bool:
    """Return true if the flowcells represent a multiplexed run.

    Args:
        flowcells: Flowcell records to consider.

    Returns:
        True if the run is multiplexed.
    """
    if not flowcells:
        raise ValueError("Cannot determine multiplexing from an empty flowcell list")

    return len(flowcells) > 1


def tag_index_from_id(tag_identifier: str) -> int:
    """Return the barcode tag index given a barcode tag identifier."""
    match = TAG_IDENTIFIER_REGEX.search(tag_identifier)
    if match:
        return int(match.group(TAG_IDENTIFIER_GROUP))

    raise ValueError(
        f"Invalid ONT tag identifier '{tag_identifier}'. "
        f"Expected a value matching {TAG_IDENTIFIER_REGEX}"
    )


def barcode_name_from_id(tag_identifier: str) -> str:
    """Return the barcode name given a barcode tag identifier.

    The name is used most often for directory naming in ONT experiment results."""
    match = TAG_IDENTIFIER_REGEX.search(tag_identifier)
    if match:
        return f"barcode{match.group(TAG_IDENTIFIER_GROUP) :0>2}"

    raise ValueError(
        f"Invalid ONT tag identifier '{tag_identifier}'. "
        f"Expected a value matching {TAG_IDENTIFIER_REGEX}"
    )


def barcode_collections(coll: Collection, *tag_identifier) -> list[Collection]:
    """Return the barcode-specific sub-collections that exist under the specified
    collection basecalled and deplexed on-instrument or offline.

    The arrangement of these collections mirrors the directory structure created by the
    guppy/dorado basecaller. E.g. for tag identifier NB01:

        <coll>/fast5_pass/barcode01
        ...
        <coll>/fast5_fail/barcode01
        ...
        <coll>/fastq_pass/barcode01
        ...
        <coll>/fastq_fail/barcode01

    ...or for rebasecalled runs:

        <coll>/pass/barcode01
        ...
        <coll>/pass/barcode02
        ...

    ...or for old re-basecalled runs (up until June 2024):

        <coll>/barcode01
        ...
        <coll>/barcode02
        ...

    If collection paths contain duplicated barcode folder names,
    it will raise a ValueError.
        E.g. <coll>/pass/barcode01/.../barcode01

    Args:
        coll: A collection to search.
        *tag_identifier: One or more tag identifiers. Only barcode collections for
           these identifiers will be returned.

    Returns:
        A sorted list of existing collections.

    Raises:
        ValueError: Duplicated barcode folder names are found in a path
    """
    bcolls = []
    barcode_folders = [barcode_name_from_id(tag_id) for tag_id in tag_identifier]
    sub_colls = [
        item
        for item in coll.contents(recurse=True)
        if item.rods_type == Collection and item.path.name in barcode_folders
    ]

    parents = set()
    for sc in sub_colls:
        duplicated = re.findall(r"(barcode\d+)", str(sc.path))
        if len(duplicated) > 1:
            msg = (
                f"Incorrect barcode folder path {sc.path}. "
                f"Contains multiple barcode folders {duplicated}"
            )
            log.error(msg)
            raise ValueError(msg)
        parents.add(str(sc.path.parent))

    for parent in parents:
        for tag_id in tag_identifier:
            bpath = PurePath(parent, barcode_name_from_id(tag_id))
            bcoll = Collection(bpath)
            if bcoll.exists():
                bcolls.append(bcoll)
            else:
                # LIMS says there is a tag identifier, but there is no sub-collection,
                # so possibly this was not deplexed on-instrument for some reason e.g.
                # a non-standard tag set was used
                log.warn("No barcode sub-collection", path=bcoll, tag_identifier=tag_id)
    bcolls.sort()

    return bcolls


def is_minknow_report(obj: DataObject, suffix=None) -> bool:
    """Return True if the data object is a MinKNOW run report.

    Args:
        obj: iRODS path to check.
        suffix: Optional suffix to check. If supplied, will only return True if the
            object has this suffix. If omitted, will return True if the object is any
            MinKNOW report.

    Returns:
        True if the object is a MinKNOW report.
    """
    if suffix is not None:
        valid_suffixes = [".html", ".json", ".md"]
        suffix = suffix.casefold()

        if suffix not in valid_suffixes:
            raise ValueError(
                f"Invalid suffix '{suffix}'; expected one of {valid_suffixes}"
            )

    if obj.rods_type != DataObject or not obj.name.casefold().startswith("report"):
        return False

    if suffix is None:
        return True

    return suffix in PurePath(obj.name).suffixes


def _do_secondary_metadata_and_perms_update(
    item: Collection | DataObject, flowcells
) -> bool:
    """Update metadata and permissions using sample/study information obtained from
    flowcell records in the ML warehouse.

    Args:
        item: iRODS path to update.
        flowcells: ML warehouse flowcell records.

    Returns:
        True if changes were made.
    """
    zone = infer_zone(item)
    is_collection = isinstance(item, Collection)

    meta_update = cons_update = perm_update = False

    if managed_access := requires_managed_access(item):
        log.debug("Requires managed access", path=item)
    else:
        log.debug("Does not require managed access", path=item)

    if consent_withdrawn := has_consent_withdrawn_metadata(item):
        log.info("Consent withdrawn", path=item)
        cons_update |= ensure_consent_withdrawn(item, recurse=is_collection)

    metadata = []
    acl = []
    for fc in flowcells:
        metadata.extend(make_sample_metadata(fc.sample))
        metadata.extend(make_study_metadata(fc.study))

        if managed_access:
            acl.extend(make_sample_acl(fc.sample, fc.study, zone=zone))
        else:
            acl.extend(make_public_read_acl(zone=zone))

    meta_update |= update_metadata(item, metadata)

    item_acl = [] if consent_withdrawn else acl
    perm_update |= update_permissions(item, item_acl)

    if is_collection:
        for it in item.iter_contents(recurse=True):
            if isinstance(it, DataObject):
                obj_acl = [] if has_consent_withdrawn_metadata(it) else acl
                perm_update |= update_permissions(it, obj_acl)

    return any([meta_update, cons_update, perm_update])


def _set_managed_or_public_access(coll: Collection, managed_acl: list[AC]) -> int:
    """Set the permissions of any run-scoped files.

    Run-scoped files are those whose contents refer to the entire run, regardless of
    multiplexing. E.g. POD5 raw data and report files.

    This function sets the managed ACL on all data objects that require managed access,
    even if that ACL is empty and would therefore deny access.  On other data objects
    it sets the most restrictive permission available that allows customers to read
    non-sensitive run reports. For single-study runs this is the managed ACL, while
    for multi-study runs this is public:read. It is up to the caller to pass the
    appropriate ACL for these cases.

      Args:
          coll: A collection directly containing data objects to be managed.

      Returns:
          The number of errors encountered.
    """
    num_errors = 0
    public_acl = make_public_read_acl()

    for item in coll.contents():
        try:
            if not item.exists():
                log.warn("File missing", path=item)
                continue

            if has_consent_withdrawn_metadata(item):
                log.info("Consent withdrawn", path=item)
                ensure_consent_withdrawn(item)
                continue

            if isinstance(item, DataObject):
                if requires_managed_access(item):
                    # We must use the managed ACL where required, even if it is empty
                    update_permissions(item, managed_acl)
                else:
                    # We used the managed ACL if provided, but fall back to public:read
                    update_permissions(item, managed_acl or public_acl)
        except RodsError as e:
            log.error(e.message, code=e.code)
            num_errors += 1

    return num_errors
