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

from datetime import datetime, timezone
from pathlib import Path, PurePath

from partisan.irods import (
    AC,
    AVU,
    Collection,
    DataObject,
    Permission,
    RodsItem,
    format_timestamp,
)
from pytest import mark as m, param, raises

from helpers import (
    EARLY,
    LATEST,
    history_in_meta,
    tests_have_admin,
)
from npg_irods import ont
from npg_irods.metadata.common import SeqConcept
from npg_irods.metadata.lims import (
    TrackedSample,
    TrackedStudy,
    ensure_consent_withdrawn,
)
from npg_irods.ont import (
    Component,
    Instrument,
    annotate_results_collection,
    apply_metadata,
    barcode_collections,
    barcode_name_from_id,
    ensure_secondary_metadata_updated,
    find_flowcells_by_component,
    is_multiplexed,
    ont_tag_identifier,
    requires_managed_access,
    tag_index_from_id,
)


class TestONTFindUpdates:
    @tests_have_admin
    @m.context("When an ONT metadata are added and no time window is specified")
    @m.it("Finds all collections, including re-basecalls")
    def test_find_all(self, ont_synthetic_irods, ont_synthetic_mlwh):
        num_simple_expts = 5
        num_multiplexed_expts = 3
        num_slots = 5
        num_rebasecalled_multiplexed_expts = 2
        num_rebasecalled_slots = 1

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh
        )
        num_expected = (
            (num_simple_expts * num_slots)
            + (num_multiplexed_expts * num_slots)
            + (num_rebasecalled_multiplexed_expts * num_rebasecalled_slots)
        )

        assert num_found == num_expected, f"Found {num_expected} collections"
        assert num_updated == num_expected
        assert num_errors == 0

    @m.context("When an ONT metadata are added and a time window is specified")
    @m.it("Finds collections by iRODS creation time")
    def test_find_recent_creations(
        self, ont_synthetic_irods, ont_synthetic_mlwh, monkeypatch
    ):
        older = Collection(
            ont_synthetic_irods
            / "simple_experiment_001/20190904_1514_G100000_flowcell011_69126024"
        )
        newer = Collection(
            ont_synthetic_irods
            / "simple_experiment_002/20190904_1514_G100000_flowcell011_69126024"
        )

        monkeypatch.setattr(
            ont,
            name="iquest",
            value=lambda *args: (
                f"{int(EARLY.timestamp())}\t{older.path}\n"
                f"{int(LATEST.timestamp())}\t{newer.path}"
            ),
        )

        assert AVU(TrackedSample.NAME, "name1") not in older.metadata()
        assert AVU(TrackedSample.NAME, "name2") not in newer.metadata()

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh, since=LATEST, until=LATEST
        )

        assert num_found == 1
        assert num_updated == 1
        assert num_errors == 0
        assert AVU(TrackedSample.NAME, "name1") not in older.metadata()
        assert AVU(TrackedSample.NAME, "name2") in newer.metadata()


class TestONTMetadataCreation(object):
    @tests_have_admin
    @m.context(
        "When an ONT experiment collection is annotated and "
        "the experiment is single-sample"
    )
    @m.it(
        "Adds sample and study metadata to the run-folder collection and "
        "sets permissions for managed and unmanaged data"
    )
    def test_add_new_sample_metadata(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        zone = "testZone"
        expt = "simple_experiment_001"
        slot = 1
        comp = Component(experiment_name=expt, instrument_slot=slot)

        assert annotate_results_collection(
            ont_simple_experiment_001_slot_1, comp, mlwh_session=ont_synthetic_mlwh
        )

        coll = Collection(ont_simple_experiment_001_slot_1)
        for avu in [
            AVU(TrackedSample.ACCESSION_NUMBER, "ACC1"),
            AVU(TrackedSample.COMMON_NAME, "common_name1"),
            AVU(TrackedSample.DONOR_ID, "donor_id1"),
            AVU(TrackedSample.ID, "id_sample_lims1"),
            AVU(TrackedSample.LIMS, "LIMS_01"),
            AVU(TrackedSample.NAME, "name1"),
            AVU(TrackedSample.SUPPLIER_NAME, "supplier_name1"),
            AVU(TrackedSample.PUBLIC_NAME, "public_name1"),
            AVU(TrackedSample.UUID, "62429892-0ab6-11ee-b5ba-fa163eac3001"),
            AVU(TrackedStudy.ID, "2000"),
            AVU(TrackedStudy.NAME, "Study Y"),
        ]:
            assert avu in coll.metadata(), f"{avu} is in {coll} metadata"

        expected_acl = [
            AC("irods", Permission.OWN, zone=zone),
            AC("ss_2000", Permission.READ, zone=zone),
        ]
        assert coll.acl() == expected_acl, f"ACL of {coll} is { expected_acl}"
        for item in coll.contents(recurse=True):
            assert item.acl() == expected_acl, f"ACL of {item} is {expected_acl}"

    @tests_have_admin
    @m.context(
        "When an ONT experiment collection is annotated and "
        "the experiment is multiplexed"
    )
    @m.it(
        "Annotates barcode metadata and permissions and "
        "sets permissions for managed and unmanaged data"
    )
    @m.parametrize(
        "ont_multi_study_run, expected_study_ids",
        [
            param(False, ("2000",) * 12, id="single-study"),
            param(True, ("2000",) * 6 + ("3000",) * 6, id="multi-study"),
        ],
    )
    def test_add_new_plex_sample_metadata(
        self,
        ont_multiplexed_experiment_001_slot_1: Collection,
        ont_synthetic_mlwh,
        ont_multi_study_run,
        expected_study_ids,
    ):
        zone = "testZone"
        expt = "multiplexed_experiment_001"
        slot = 1
        comp = Component(experiment_name=expt, instrument_slot=slot)

        flowcells = find_flowcells_by_component(ont_synthetic_mlwh, comp)
        assert is_multiplexed(flowcells)

        coll = Collection(ont_multiplexed_experiment_001_slot_1)
        assert annotate_results_collection(coll, comp, mlwh_session=ont_synthetic_mlwh)

        study_names = {"2000": "Study Y", "3000": "Study Z"}
        for sub_coll in ["fastq_fail", "fastq_pass"]:
            for tag_index, study_id in enumerate(expected_study_ids, start=1):
                tag_id = ont_tag_identifier(tag_index)
                bc_coll = Collection(
                    coll.path / sub_coll / barcode_name_from_id(tag_id)
                )
                metadata = bc_coll.metadata()

                for avu in [
                    AVU(SeqConcept.TAG_INDEX, tag_index),
                    AVU(TrackedSample.ACCESSION_NUMBER, f"ACC{tag_index}"),
                    AVU(TrackedSample.COMMON_NAME, f"common_name{tag_index}"),
                    AVU(TrackedSample.DONOR_ID, f"donor_id{tag_index}"),
                    AVU(TrackedSample.ID, f"id_sample_lims{tag_index}"),
                    AVU(TrackedSample.LIMS, "LIMS_01"),
                    AVU(TrackedSample.NAME, f"name{tag_index}"),
                    AVU(TrackedSample.PUBLIC_NAME, f"public_name{tag_index}"),
                    AVU(TrackedSample.SUPPLIER_NAME, f"supplier_name{tag_index}"),
                    AVU(
                        TrackedSample.UUID,
                        f"62429892-0ab6-11ee-b5ba-fa163eac3{tag_index:0>3}",
                    ),
                    AVU(TrackedStudy.ID, study_id),
                    AVU(TrackedStudy.NAME, study_names[study_id]),
                ]:
                    assert avu in metadata, f"{avu} is in {bc_coll} metadata"

                expected_study_acl = [
                    AC("irods", Permission.OWN, zone=zone),
                    AC(f"ss_{study_id}", Permission.READ, zone=zone),
                ]

                assert bc_coll.acl() == expected_study_acl
                for item in bc_coll.contents(recurse=True, acl=True):
                    assert item.acl() == expected_study_acl

        expected_managed_acl = [AC("irods", Permission.OWN, zone=zone)]
        expected_unmanaged_acl = [AC("irods", Permission.OWN, zone=zone)]

        # For managed, run-scoped data in a single-study run, the managed ACL is
        # specified by the study as normal, but for multi-study it should be empty
        # (aside from super-users) because the ACLs conflict.
        #
        # For a single-study run we can still use the managed ACL for unmanaged
        # run-scoped files because there is no ACL conflict. Otherwise, we fall back
        # to public:read because unmanaged data are not sensitive.
        if not ont_multi_study_run:
            expected_managed_acl.append(AC(f"ss_2000", Permission.READ, zone=zone))
            expected_unmanaged_acl.append(AC(f"ss_2000", Permission.READ, zone=zone))
        else:
            expected_unmanaged_acl.append(AC("public", Permission.READ, zone=zone))

        # Collect managed and unmanaged run-scoped data objects. Tests use FAST5, but
        # applies equally to POD5 by the same mechanism.
        managed_objs: list[RodsItem] = []
        for sub_coll in ["fast5_fail", "fast5_pass"]:
            for item in Collection(coll.path / sub_coll).contents(acl=True):
                managed_objs.append(item)

        unmanaged_suffixes = {".csv", ".html", ".md", ".json", ".txt"}
        unmanaged_objs: list[RodsItem] = []
        for item in coll.contents(recurse=True, acl=True):
            if isinstance(item, DataObject):
                path = PurePath(item)
                if ".txt" in path.suffixes and path.name.startswith(
                    "sequencing_summary"
                ):
                    managed_objs.append(item)
                else:
                    for suffix in path.suffixes:
                        if suffix in unmanaged_suffixes:
                            unmanaged_objs.append(item)

        assert sorted(
            [PurePath(obj).relative_to(coll).as_posix() for obj in managed_objs]
        ) == [
            "fast5_fail/multiplexed_experiment_001_1.fast5",
            "fast5_fail/multiplexed_experiment_001_2.fast5",
            "fast5_fail/multiplexed_experiment_001_3.fast5",
            "fast5_pass/multiplexed_experiment_001_1.fast5",
            "fast5_pass/multiplexed_experiment_001_2.fast5",
            "fast5_pass/multiplexed_experiment_001_3.fast5",
            "sequencing_summary_69126024.txt.gz",
        ], "Managed data objects incorrect"

        for obj in managed_objs:
            assert (
                obj.acl() == expected_managed_acl
            ), f"Run-scoped object managed object '{obj}' ACL was not '{expected_managed_acl}"

        assert sorted(
            [PurePath(obj).relative_to(coll).as_posix() for obj in unmanaged_objs]
        ) == [
            "final_summary_flowcell101_69126024.txt.gz",
            "other_reports/pore_scan_data_69126024.csv.gz",
            "other_reports/temperature_adjust_data_69126024.csv.gz",
            "pore_activity_69126024.csv.gz",
            "report_flowcell101_69126024.html",
            "report_flowcell101_69126024.json.gz",
            "report_flowcell101_69126024.md",
            "sample_sheet_69126024.csv.gz",
            "throughput_69126024.csv.gz",
        ], "Unmanaged data objects incorrect"

        for path in unmanaged_objs:
            assert (
                path.acl() == expected_unmanaged_acl
            ), f"Run-scoped object unmanaged object '{path}' ACL was not '{expected_unmanaged_acl}"

    @tests_have_admin
    @m.context(
        "When ONT experiment collections of re-basecalled data are annotated and "
        "experiments are multiplexed"
    )
    @m.it("Adds tag_index, sample and study metadata to barcode<0n> sub-collections")
    def test_add_new_plex_metadata_on_rebasecalled(
        self, ont_synthetic_irods, ont_synthetic_mlwh, ont_smallset_barcodes
    ):
        zone = "testZone"
        slot = 1
        max_num_barcodes = len(ont_smallset_barcodes)

        subpath = PurePath(
            "dorado",
            "7.2.13",
            "sup",
            "simplex",
            "normal",
            "default",
        )
        testdata = {
            "old_rebasecalled_multiplexed_experiment_001": PurePath(
                "old_rebasecalled_multiplexed_experiment_001",
                "20190904_1514_GA10000_flowcell201_b4a1fd79",
                subpath,
            ),
            "rebasecalled_multiplexed_experiment_001": PurePath(
                "rebasecalled_multiplexed_experiment_001",
                "20190904_1514_GA10000_flowcell301_08c179cd",
                subpath,
                "pass",
            ),
        }

        for expt, rel_path in testdata.items():
            path = ont_synthetic_irods / rel_path

            c = Component(experiment_name=expt, instrument_slot=slot)

            assert annotate_results_collection(path, c, mlwh_session=ont_synthetic_mlwh)

            for tag_index in range(1, max_num_barcodes + 1):
                tag_identifier = ont_tag_identifier(tag_index)
                bc_path = path / barcode_name_from_id(tag_identifier)
                bc_coll = Collection(bc_path)
                metadata = bc_coll.metadata()

                for avu in [
                    AVU(SeqConcept.TAG_INDEX, tag_index_from_id(tag_identifier)),
                    AVU(TrackedSample.ACCESSION_NUMBER, f"ACC{tag_index}"),
                    AVU(TrackedSample.COMMON_NAME, f"common_name{tag_index}"),
                    AVU(TrackedSample.DONOR_ID, f"donor_id{tag_index}"),
                    AVU(TrackedSample.ID, f"id_sample_lims{tag_index}"),
                    AVU(TrackedSample.LIMS, "LIMS_01"),
                    AVU(TrackedSample.NAME, f"name{tag_index}"),
                    AVU(TrackedSample.PUBLIC_NAME, f"public_name{tag_index}"),
                    AVU(TrackedSample.SUPPLIER_NAME, f"supplier_name{tag_index}"),
                    AVU(
                        TrackedSample.UUID,
                        f"62429892-0ab6-11ee-b5ba-fa163eac3{tag_index:0>3}",
                    ),
                    AVU(TrackedStudy.ID, "3000"),
                    AVU(TrackedStudy.NAME, "Study Z"),
                ]:
                    assert avu in metadata, f"{avu} is in {bc_coll} metadata"

                expected_acl = [
                    AC("irods", Permission.OWN, zone=zone),
                    AC("ss_3000", Permission.READ, zone=zone),
                ]

                assert bc_coll.acl() == expected_acl
                for item in bc_coll.contents(recurse=True):
                    assert item.acl() == expected_acl


class TestONTMetadataUpdate(object):
    @m.context("When ONT metadata are applied and the metadata are absent")
    @m.it("Adds the metadata")
    def test_updates_absent_metadata(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        coll = ont_simple_experiment_001_slot_1

        assert AVU(TrackedSample.NAME, "name1") not in coll.metadata()

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh
        )

        assert AVU(TrackedSample.NAME, "name1") in coll.metadata()
        assert num_found == 1
        assert num_updated == 1
        assert num_errors == 0

    @m.context("When ONT metadata are applied and correct metadata are already present")
    @m.it("Leaves the metadata unchanged")
    def test_updates_present_metadata(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        coll = ont_simple_experiment_001_slot_1

        coll.add_metadata(AVU(TrackedSample.NAME, "name1"))

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh
        )

        assert AVU(TrackedSample.NAME, "name1") in coll.metadata()
        assert num_found == 1
        assert num_updated == 1
        assert num_errors == 0

    @m.context("When ONT metadata are applied and incorrect metadata are present")
    @m.it("Changes the metadata and adds history metadata")
    def test_updates_changed_metadata(
        self, ont_simple_experiment_001_slot_1, ont_synthetic_mlwh
    ):
        coll = ont_simple_experiment_001_slot_1
        coll.add_metadata(AVU(TrackedSample.NAME, "name0"))

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh
        )

        assert AVU(TrackedSample.NAME, "name1") in coll.metadata()
        assert AVU(TrackedSample.NAME, "name0") not in coll.metadata()
        assert history_in_meta(
            AVU.history(AVU(TrackedSample.NAME, "name0")), coll.metadata()
        )
        assert num_found == 1
        assert num_updated == 1
        assert num_errors == 0

    @m.context(
        "When ONT metadata are applied and "
        "an attribute has multiple incorrect values"
    )
    @m.it("Groups those values in the history metadata")
    def test_updates_multiple_metadata(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        coll = ont_simple_experiment_001_slot_1
        coll.add_metadata(AVU(TrackedStudy.NAME, "Study A"))
        coll.add_metadata(AVU(TrackedStudy.NAME, "Study B"))

        num_found, num_updated, num_errors = apply_metadata(
            mlwh_session=ont_synthetic_mlwh
        )

        assert AVU(TrackedStudy.NAME, "Study Y") in coll.metadata()
        assert AVU(TrackedStudy.NAME, "Study A") not in coll.metadata()
        assert AVU(TrackedStudy.NAME, "Study B") not in coll.metadata()
        assert history_in_meta(
            AVU(
                f"{TrackedStudy.NAME}_history",
                f"[{format_timestamp(datetime.now(timezone.utc))}] Study A,Study B",
            ),
            coll.metadata(),
        )
        assert num_found == 1
        assert num_updated == 1
        assert num_errors == 0

    @m.context(
        "When ONT metadata are updated and "
        "an iRODS path has metadata identifying its run component"
    )
    @m.it("Updates the metadata")
    def test_updates_annotated_collection(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        coll = ont_simple_experiment_001_slot_1

        assert AVU(TrackedSample.NAME, "name1") not in coll.metadata()
        assert ensure_secondary_metadata_updated(coll, mlwh_session=ont_synthetic_mlwh)
        assert AVU(TrackedSample.NAME, "name1") in coll.metadata()

    @m.context(
        "When re-basecalled ONT metadata are updated and "
        "an iRODS path has metadata identifying its run component"
    )
    @m.it("Updates the metadata")
    def test_updates_rebasecalled_annotated_collection(
        self, ont_synthetic_irods, ont_synthetic_mlwh, ont_smallset_barcodes
    ):
        slot = 1
        max_num_barcodes = len(ont_smallset_barcodes)
        subpath = PurePath(
            "dorado",
            "7.2.13",
            "sup",
            "simplex",
            "normal",
            "default",
        )
        testdata = {
            "old_rebasecalled_multiplexed_experiment_001": {
                "runfolder": PurePath(
                    "old_rebasecalled_multiplexed_experiment_001",
                    "20190904_1514_GA10000_flowcell201_b4a1fd79",
                    subpath,
                ),
                "subfolder": "",
            },
            "rebasecalled_multiplexed_experiment_001": {
                "runfolder": PurePath(
                    "rebasecalled_multiplexed_experiment_001",
                    "20190904_1514_GA10000_flowcell301_08c179cd",
                    subpath,
                ),
                "subfolder": "pass",
            },
        }

        for expt in testdata.keys():
            path = ont_synthetic_irods / testdata[expt]["runfolder"]
            coll = Collection(path)
            coll.add_metadata(
                AVU(Instrument.EXPERIMENT_NAME, expt),
                AVU(Instrument.INSTRUMENT_SLOT, slot),
            )

            samples_paths = []
            for tag_index in range(1, max_num_barcodes + 1):
                tag_identifier = ont_tag_identifier(tag_index)
                bc_path = (
                    path
                    / testdata[expt]["subfolder"]
                    / barcode_name_from_id(tag_identifier)
                )
                bc_coll = Collection(bc_path)
                samples_paths.append((f"name{tag_index}", bc_coll))

            for sample_name, _ in samples_paths:
                assert AVU(TrackedSample.NAME, sample_name) not in coll.metadata()
            for sample_name, bc_coll in samples_paths:
                assert AVU(TrackedSample.NAME, sample_name) not in bc_coll.metadata()
            assert ensure_secondary_metadata_updated(
                coll, mlwh_session=ont_synthetic_mlwh
            )
            for sample_name, bc_coll in samples_paths:
                assert AVU(TrackedSample.NAME, sample_name) in bc_coll.metadata()


class TestONTPermissionsUpdate:
    @m.context(
        "When checking whether ONT data objects require managed access and "
        "the file name has a managed sequence-data suffix"
    )
    @m.it("Requires managed access")
    @m.parametrize(
        "name",
        [
            "reads.bam",
            "regions.bed",
            "reads.fast5",
            "reads.fastq",
            "reads.fastq.gz",
            "signals.pod5",
            "SIGNALS.FAST5",
        ],
    )
    def test_requires_managed_access_for_sequence_data_suffixes(
        self, test_root_dir: Path, empty_collection_path: PurePath, name: str
    ):
        obj = DataObject(empty_collection_path / name).put(
            test_root_dir / "data/simple/data_object/lorem.txt", verify_checksum=True
        )
        assert requires_managed_access(obj)

    @m.context(
        "When checking whether ONT data objects require managed access and "
        "the file is a sequencing summary"
    )
    @m.it("Requires managed access")
    @m.parametrize(
        "name",
        [
            "sequencing_summary.txt",
            "sequencing_summary_123456.txt",
            "sequencing_summary.txt.gz",
            "sequencing_summary_123456.txt.gz",
        ],
    )
    def test_requires_managed_access_for_sequencing_summary(
        self, test_root_dir: Path, empty_collection_path: PurePath, name: str
    ):
        for obj_name in [name, name + ".gz"]:
            obj = DataObject(empty_collection_path / obj_name).put(
                test_root_dir / "data/simple/data_object/lorem.txt",
                verify_checksum=True,
            )
        assert requires_managed_access(obj)

    @m.context(
        "When checking whether ONT data objects require managed access and "
        "the file name has a known safe prefix"
    )
    @m.it("Does not require managed access")
    @m.parametrize(
        "name",
        [
            "barcode_alignment_flowcell011_69126024.tsv",
            "barcode_alignment_summary.txt",
            "final_summary_flowcell011_69126024.txt",
            "output_hash_report.txt",
            "pore_scan_data_flowcell011_69126024.csv",
            "report_flowcell011_69126024.md",
            "sample_sheet_flowcell011_69126024.csv",
            "temperature_adjust_data_flowcell011_69126024.csv",
            "throughput_flowcell011_69126024.csv",
        ],
    )
    def test_requires_managed_access_false_for_known_safe_prefixes(
        self, test_root_dir: Path, empty_collection_path: PurePath, name: str
    ):
        for obj_name in [name, name + ".gz"]:
            obj = DataObject(empty_collection_path / obj_name).put(
                test_root_dir / "data/simple/data_object/lorem.txt",
                verify_checksum=True,
            )
        assert not requires_managed_access(obj)

    @m.context(
        "When ONT permissions are updated and "
        "the experiment is single-sample, and "
        "permissions are absent"
    )
    @m.it("Adds study-specific permissions")
    def test_updates_absent_study_permissions(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        zone = "testZone"
        coll = ont_simple_experiment_001_slot_1

        assert coll.permissions() == [AC("irods", Permission.OWN, zone=zone)]
        assert ensure_secondary_metadata_updated(coll, mlwh_session=ont_synthetic_mlwh)
        assert coll.permissions() == [
            AC("irods", Permission.OWN, zone=zone),
            AC("ss_2000", Permission.READ, zone=zone),
        ]

    @m.context(
        "When ONT permissions are updated and "
        "data are single-sample, and "
        "permissions are already present"
    )
    @m.it("Leaves the permissions unchanged")
    def test_updates_present_study_permissions(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        zone = "testZone"
        coll = ont_simple_experiment_001_slot_1

        expected_acl = [
            AC("irods", Permission.OWN, zone=zone),
            AC("ss_2000", Permission.READ, zone=zone),
        ]
        coll.add_permissions(*expected_acl)

        assert coll.permissions() == expected_acl
        assert ensure_secondary_metadata_updated(coll, mlwh_session=ont_synthetic_mlwh)
        assert coll.permissions() == expected_acl

    @m.context(
        "When ONT permissions are updated and "
        "the experiment is single-sample, and "
        "incorrect permissions are present"
    )
    @m.it("Updated the permissions")
    def test_updates_changed_study_permissions(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        zone = "testZone"
        coll = ont_simple_experiment_001_slot_1

        coll.add_permissions(AC("ss_1000", Permission.READ, zone=zone), recurse=True)

        assert coll.permissions() == [
            AC("irods", Permission.OWN, zone=zone),
            AC("ss_1000", Permission.READ, zone=zone),
        ]
        assert ensure_secondary_metadata_updated(coll, mlwh_session=ont_synthetic_mlwh)
        assert coll.permissions() == [
            AC("irods", Permission.OWN, zone=zone),
            AC("ss_2000", Permission.READ, zone=zone),
        ]

    @m.context(
        "When ONT permissions are updated and "
        "the experiment is single-sample, and "
        "data have had consent withdrawn"
    )
    @m.it("Does not restore access permissions")
    def test_retains_sample_consent_withdrawn(
        self, ont_simple_experiment_001_slot_1: Collection, ont_synthetic_mlwh
    ):
        zone = "testZone"
        expt = "multiplexed_experiment_001"
        slot = 1
        coll = ont_simple_experiment_001_slot_1

        comp = Component(experiment_name=expt, instrument_slot=slot)
        expected_acl = [AC("irods", Permission.OWN, zone=zone)]

        assert ensure_consent_withdrawn(coll)
        assert coll.acl() == expected_acl

        assert annotate_results_collection(coll, comp, mlwh_session=ont_synthetic_mlwh)

        assert coll.acl() == expected_acl, f"ACL of {coll} is {expected_acl}"
        for item in coll.contents(acl=True, recurse=True):
            assert item.acl() == expected_acl, f"ACL of {item} is {expected_acl}"

    @m.context(
        "When ONT permissions are updated and "
        "the experiment is multiplexed, and "
        "data have had consent withdrawn"
    )
    @m.it("Does not restore access permissions")
    @m.parametrize(
        "ont_multi_study_run, expected_study_ids",
        [
            param(False, ("2000",) * 12, id="single-study"),
            param(True, ("2000",) * 6 + ("3000",) * 6, id="multi-study"),
        ],
    )
    def test_retains_sample_consent_withdrawn_mx(
        self,
        ont_multiplexed_experiment_001_slot_1: Collection,
        ont_synthetic_mlwh,
        ont_multi_study_run,
        expected_study_ids,
    ):
        zone = "testZone"
        expt = "multiplexed_experiment_001"
        slot = 1
        coll = ont_multiplexed_experiment_001_slot_1

        comp = Component(experiment_name=expt, instrument_slot=slot)

        managed_post_acl = [AC("irods", Permission.OWN, zone=zone)]

        # For a managed run-scoped data in a single-study run the managed ACL is as
        # normal, but for multi-study is empty (aside from super-users).
        # For a single-study run we can still use the managed ACL for unmanaged
        # run-scoped files. Otherwise, we fall back to public:read.
        if not ont_multi_study_run:
            unmanaged_post_acl = [
                AC("irods", Permission.OWN, zone=zone),
                AC(f"ss_2000", Permission.READ, zone=zone),
            ]
        else:
            unmanaged_post_acl = [
                AC("irods", Permission.OWN, zone=zone),
                AC("public", Permission.READ, zone=zone),
            ]

        # Apply standard annotation
        assert annotate_results_collection(coll, comp, mlwh_session=ont_synthetic_mlwh)

        managed_objs = []
        unmanaged_objs = []
        for item in coll.contents(recurse=True):
            if isinstance(item, DataObject):
                if requires_managed_access(item):
                    managed_objs.append(item)
                else:
                    unmanaged_objs.append(item)

        assert len(managed_objs) == 80
        assert len(unmanaged_objs) == 10

        # Withdraw consent for managed data objects
        for obj in managed_objs:
            assert ensure_consent_withdrawn(obj), f"Consent not withdrawn for '{obj}'"

        for obj in managed_objs:
            assert (
                obj.acl() == managed_post_acl
            ), f"Run-scoped object '{obj}' ACL was not '{managed_post_acl}"
        for path in unmanaged_objs:
            assert (
                path.acl() == unmanaged_post_acl
            ), f"Run-scoped object '{path}' ACL was not '{unmanaged_post_acl}"

        # This is the key step; re-apply annotation and it should not revert the consent
        # withdrawn status
        assert annotate_results_collection(coll, comp, mlwh_session=ont_synthetic_mlwh)

        for obj in managed_objs:
            assert (
                obj.acl() == managed_post_acl
            ), f"Run-scoped object '{obj}' ACL was not '{managed_post_acl}"
        for path in unmanaged_objs:
            assert (
                path.acl() == unmanaged_post_acl
            ), f"Run-scoped object '{path}' ACL was not '{unmanaged_post_acl}"


class TestBarcodeRelatedFunctions(object):
    @m.context(
        "When re-basecalled ONT runs are multiplexed and "
        "barcodes lie arbitrary levels down in the output folder"
    )
    @m.it("Finds the correct number of barcode collections")
    @m.parametrize("sub_path", ["", "pass", "x/pass", "x/y/pass"])
    def test_barcode_collections_under_deep_folder(
        self, empty_collection_path: PurePath, sub_path: str
    ):
        expt = "multiplexed_folder_experiment_001"
        path = (
            empty_collection_path / expt / "20190904_1514_GA10000_flowcell401_ba641ab1"
        )

        num_expected_bc_colls = 5
        tag_identifiers = [
            ont_tag_identifier(tag_index)
            for tag_index in range(1, num_expected_bc_colls + 1)
        ]
        for tag_identifier in tag_identifiers:
            bc_path = path / sub_path / barcode_name_from_id(tag_identifier)
            Collection(bc_path).create(parents=True)

        bc_colls = barcode_collections(Collection(path), *tag_identifiers)
        assert len(bc_colls) == num_expected_bc_colls

    @m.context(
        "When re-basecalled ONT runs are multiplexed and "
        "the barcode folder is duplicated under a barcode collection"
    )
    @m.it("Raises an exception for duplicated barcode folders")
    def test_barcode_collections_duplicates(self, empty_collection_path: PurePath):
        expt = "multiplexed_folder_experiment_003"
        path = (
            empty_collection_path / expt / "20190904_1514_GA10000_flowcell403_de531cf1"
        )

        tag_identifiers = [ont_tag_identifier(tag_index) for tag_index in range(1, 6)]
        for tag_identifier in tag_identifiers:
            barcode_name = barcode_name_from_id(tag_identifier)
            bpath = path / barcode_name / barcode_name
            Collection(bpath).create(parents=True)

        with raises(ValueError):
            barcode_collections(Collection(path), *tag_identifiers)

    @m.context(
        "When re-basecalled ONT runs are multiplexed and "
        "some barcode folders are missing, although they were used in the lab"
    )
    @m.it("Continues with no error")
    def test_barcode_collections_missing_folders(self, empty_collection_path: PurePath):
        expt = "multiplexed_folder_experiment_004"
        path = (
            empty_collection_path / expt / "20190904_1514_GA10000_flowcell404_fg345hil"
        )

        num_expected_bc_colls = 3
        num_total_tags = 5
        expected_tag_identifiers = [
            ont_tag_identifier(tag_index) for tag_index in range(1, num_total_tags + 1)
        ]
        actual_tag_identifiers = [
            ont_tag_identifier(tag_index) for tag_index in [1, 3, 5]
        ]
        for tag_identifier in actual_tag_identifiers:
            bpath = path / "pass" / barcode_name_from_id(tag_identifier)
            Collection(bpath).create(parents=True)

        bc_colls = barcode_collections(Collection(path), *expected_tag_identifiers)
        assert len(bc_colls) == num_expected_bc_colls
