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

import re
from pathlib import Path, PurePath
from typing import Any, Generator

import pytest
from npgmlwarehouse.db.schema import OseqFlowcell, Sample, Study
from partisan.irods import AVU, Collection
from sqlalchemy.orm import Session

from helpers import (
    BEGIN,
    CREATED,
    EARLY,
    LATE,
    LATEST,
    consume,
)
from npg_irods.metadata.ont import Instrument

from npg_irods.ont import ont_tag_identifier

# Counts of test fixture experiments
NUM_SIMPLE_EXPTS = 5
NUM_MULTIPLEXED_EXPTS = 3
NUM_INSTRUMENT_SLOTS = 5
NUM_MULTIPLEXED_REBASECALLED_EXPTS = 1
NUM_MULTIPLEXED_REBASECALLED_SLOTS = 1
MAX_NUM_BARCODES_MULTIPLEXED_EXPTS = 4


def initialize_mlwh_ont_synthetic(
    session: Session, ont_barcodes: list[str], *, mixed_studies: bool = False
):
    """Insert ML warehouse test data for all synthetic simple and multiplexed
    ONT experiments.

    Standard multiplexed runs use Study Y. With mixed_studies enabled,
    multiplexed_experiment_001 slot 1 uses Study Z for barcodes NB07 to NB12.

    Even-numbered experiments were done EARLY. Odd-numbered experiments were done LATE
    if they were on an even instrument position, or LATEST if they were on an odd
    instrument position.

    This is a superset of the experiments represented by the files in
    ./tests/data/ont/synthetic
    """
    instrument_name = "instrument_01"
    default_timestamps = {
        "created": CREATED,
        "last_updated": BEGIN,
        "recorded_at": BEGIN,
    }

    study_x = Study(
        id_lims="LIMS_01",
        id_study_lims="1000",
        uuid_study_lims="92429892-0ab6-11ee-b5ba-fa163eac3af0",
        name="Study X",
        **default_timestamps,
    )
    study_y = Study(
        id_lims="LIMS_01",
        id_study_lims="2000",
        uuid_study_lims="92429892-0ab6-11ee-b5ba-fa163eac3af1",
        name="Study Y",
        **default_timestamps,
    )
    study_z = Study(
        id_lims="LIMS_01",
        id_study_lims="3000",
        uuid_study_lims="92429892-0ab6-11ee-b5ba-fa163eac3af2",
        name="Study Z",
        **default_timestamps,
    )
    session.add_all([study_x, study_y, study_z])

    def make_sample(n):
        return Sample(
            accession_number=f"ACC{n}",
            common_name=f"common_name{n}",
            donor_id=f"donor_id{n}",
            id_lims="LIMS_01",
            id_sample_lims=f"id_sample_lims{n}",
            name=f"name{n}",
            public_name=f"public_name{n}",
            supplier_name=f"supplier_name{n}",
            uuid_sample_lims=f"62429892-0ab6-11ee-b5ba-fa163eac3{n:0>3}",
            **default_timestamps,
        )

    def make_simple_flowcell(_expt_num: int, _slot: int, _sample_idx: int):
        """Make a non-multiplexed flowcell given an experiment number, instrument slot
        and sample index."""
        # All the even experiments have the early datetime
        # All the odd experiments have the late datetime
        when = EARLY if _expt_num % 2 == 0 else LATE

        return OseqFlowcell(
            sample=samples[sample_idx],
            study=study_y,
            instrument_name=instrument_name,
            instrument_slot=_slot,
            experiment_name=f"simple_experiment_{_expt_num:0>3}",
            id_lims=f"Example LIMS ID {_sample_idx}",
            id_flowcell_lims=f"flowcell{_slot + 10:0>3}",
            last_updated=when,
            recorded_at=when,
        )

    num_samples = 200
    samples = [make_sample(n) for n in range(1, num_samples + 1)]
    session.add_all(samples)

    flowcells = []

    sample_idx = 0
    for expt in range(1, NUM_SIMPLE_EXPTS + 1):
        for slot in range(1, NUM_INSTRUMENT_SLOTS + 1):
            flowcells.append(make_simple_flowcell(expt, slot, sample_idx))
        sample_idx += 1

    def make_mplex_flowcell(
        _expt_name: str,
        _expt_num: int,
        _slot: int,
        _tag_id: str,
        _tag_seq: str,
        _fc_start: int,
        _sample_idx: int,
        _study: Study,
    ):
        """Make a multiplexed flowcell row for a barcode, sample and study."""
        when = EARLY  # All the even experiments have the early datetime
        if _expt_num % 2 == 1:
            when = LATE  # All the odd experiments have the late datetime
            if _slot % 2 == 1:
                when = LATEST  # Or latest if they have an odd instrument position

        return OseqFlowcell(
            sample=samples[_sample_idx],
            study=_study,
            instrument_name=instrument_name,
            instrument_slot=_slot,
            experiment_name=f"{_expt_name}_{_expt_num:0>3}",
            id_lims=f"Example LIMS ID {sample_idx}",
            id_flowcell_lims=f"flowcell{_slot + _fc_start:0>3}",
            tag_set_id_lims="Example LIMS tag set ID",
            tag_set_name="EXP-NBD104",
            tag_sequence=_tag_seq,
            tag_identifier=_tag_id,
            last_updated=when,
            recorded_at=when,
        )

    for expt in range(1, NUM_MULTIPLEXED_EXPTS + 1):
        for slot in range(1, NUM_INSTRUMENT_SLOTS + 1):
            mixed_run = mixed_studies and expt == 1 and slot == 1
            for barcode_idx, barcode in enumerate(ont_barcodes):
                # The tag_id format and tag_set_name  are taken from the Guppy barcode
                # arrangement file barcode_arrs_nb12.toml distributed with Guppy and
                # MinKNOW.
                tag_id = ont_tag_identifier(barcode_idx + 1)
                study = study_z if mixed_run and barcode_idx >= 6 else study_y
                flowcells.append(
                    make_mplex_flowcell(
                        "multiplexed_experiment",
                        expt,
                        slot,
                        tag_id,
                        barcode,
                        100,
                        barcode_idx,
                        study,
                    )
                )

    for expt in range(1, NUM_MULTIPLEXED_REBASECALLED_EXPTS + 1):
        for slot in range(1, NUM_MULTIPLEXED_REBASECALLED_SLOTS + 1):
            for barcode_idx, barcode in enumerate(
                ont_barcodes[:MAX_NUM_BARCODES_MULTIPLEXED_EXPTS]
            ):
                tag_id = ont_tag_identifier(barcode_idx + 1)
                flowcells.extend(
                    [
                        make_mplex_flowcell(
                            "old_rebasecalled_multiplexed_experiment",
                            expt,
                            slot,
                            tag_id,
                            barcode,
                            200,
                            barcode_idx,
                            study_z,
                        ),
                        make_mplex_flowcell(
                            "rebasecalled_multiplexed_experiment",
                            expt,
                            slot,
                            tag_id,
                            barcode,
                            300,
                            barcode_idx,
                            study_z,
                        ),
                    ]
                )

    session.add_all(flowcells)  # Simple and multiplexed
    session.commit()


@pytest.fixture(scope="function")
def ont_barcodes() -> list[str]:
    return [
        "CACAAAGACACCGACAACTTTCTT",
        "ACAGACGACTACAAACGGAATCGA",
        "CCTGGTAACTGGGACACAAGACTC",
        "TAGGGAAACACGATAGAATCCGAA",
        "AAGGTTACACAAACCCTGGACAAG",
        "GACTACTTTCTGCCTTTGCGAGAA",
        "AAGGATTCATTCCCACGGTAACAC",
        "ACGTAACTTGGTTTGTTCCCTGAA",
        "AACCAAGACTCGCTGTGCCTAGTT",
        "GAGAGGACAAAGGTTTCAACGCTT",
        "TCCATTCCCTCCGATAGATGAAAC",
        "TCCGATTCTGCTTCTTTCTACCTG",
    ]


@pytest.fixture(scope="function")
def ont_smallset_barcodes(ont_barcodes) -> list[str]:
    return ont_barcodes[:MAX_NUM_BARCODES_MULTIPLEXED_EXPTS]


@pytest.fixture(scope="function")
def ont_multi_study_run() -> bool:
    """A fixture flag to indicate whether an instrument run contains data from multiple
    studies. Defults to False."""
    return False


@pytest.fixture(scope="function")
def ont_synthetic_mlwh(
    mlwh_session, ont_barcodes, ont_multi_study_run: bool
) -> Generator[Session, Any, None]:
    """Populate the ML warehouse with synthetic ONT records."""
    initialize_mlwh_ont_synthetic(
        mlwh_session, ont_barcodes, mixed_studies=ont_multi_study_run
    )
    yield mlwh_session


@pytest.fixture(scope="function")
def ont_synthetic_irods(test_root_dir: Path, tmp_irods_collection_path: PurePath):
    """A fixture providing a synthetic set of files and metadata based on output
    from an ONT GridION instrument, modified to represent the way simple and
    multiplexed experiments are laid out. The file contents are dummy values."""
    expt_root = tmp_irods_collection_path / "synthetic"

    # We have synthetic data only for simple_experiment_001,
    # multiplexed_experiment_001, rebasecalled_multiplexed_experiment_001
    # and old_rebasecalled_multiplexed_experiment_001
    expt_coll = Collection(expt_root)
    consume(
        expt_coll.put(
            test_root_dir / "data/ont/synthetic", recurse=True, verify_checksum=True
        )
    )

    for expt in range(1, NUM_SIMPLE_EXPTS + 1):
        for slot in range(1, NUM_INSTRUMENT_SLOTS + 1):
            expt_name = f"simple_experiment_{expt:0>3}"
            flowcell_id = f"flowcell{slot + 10:0>3}"
            sample_id = f"simple_sample_{expt:0>3}"
            run_folder = f"20190904_1514_G{slot}00000_{flowcell_id}_69126024"

            coll = Collection(expt_root / expt_name / run_folder)
            coll.create(parents=True, exist_ok=True)
            meta = [
                AVU(Instrument.EXPERIMENT_NAME, expt_name),
                AVU(Instrument.INSTRUMENT_SLOT, f"{slot}"),
                AVU(Instrument.SAMPLE_ID, sample_id),
                AVU(Instrument.FLOWCELL_ID, flowcell_id),
            ]
            coll.add_metadata(*meta)

    for expt in range(1, NUM_MULTIPLEXED_EXPTS + 1):
        for slot in range(1, NUM_INSTRUMENT_SLOTS + 1):
            expt_name = f"multiplexed_experiment_{expt:0>3}"
            flowcell_id = f"flowcell{slot + 100:0>3}"
            sample_id = f"multi_rb_sample_{expt:0>3}"
            run_folder = f"20190904_1514_GA{slot}0000_{flowcell_id}_cf751ba1"

            coll = Collection(expt_root / expt_name / run_folder)
            coll.create(parents=True, exist_ok=True)
            meta = [
                AVU(Instrument.EXPERIMENT_NAME, expt_name),
                AVU(Instrument.INSTRUMENT_SLOT, f"{slot}"),
                AVU(Instrument.SAMPLE_ID, sample_id),
                AVU(Instrument.FLOWCELL_ID, flowcell_id),
            ]
            coll.add_metadata(*meta)

    for expt in range(1, NUM_MULTIPLEXED_REBASECALLED_EXPTS + 1):
        for slot in range(1, NUM_MULTIPLEXED_REBASECALLED_SLOTS + 1):
            expt_name = f"old_rebasecalled_multiplexed_experiment_{expt:0>3}"
            flowcell_id = f"flowcell{slot + 200:0>3}"
            sample_id = f"multi_rb_sample_{expt:0>3}"
            run_folder = f"20190904_1514_GA{slot}0000_{flowcell_id}_b4a1fd79"
            path = PurePath(
                expt_root,
                expt_name,
                run_folder,
                "dorado",
                "7.2.13",
                "sup",
                "simplex",
                "normal",
                "default",
            )
            coll = Collection(path)
            coll.create(parents=True, exist_ok=True)
            meta = [
                AVU(Instrument.EXPERIMENT_NAME, expt_name),
                AVU(Instrument.SAMPLE_ID, sample_id),
                AVU(Instrument.INSTRUMENT_SLOT, f"{slot}"),
                AVU(Instrument.FLOWCELL_ID, flowcell_id),
            ]
            coll.add_metadata(*meta)

    for expt in range(1, NUM_MULTIPLEXED_REBASECALLED_EXPTS + 1):
        for slot in range(1, NUM_MULTIPLEXED_REBASECALLED_SLOTS + 1):
            expt_name = f"rebasecalled_multiplexed_experiment_{expt:0>3}"
            flowcell_id = f"flowcell{slot + 300:0>3}"
            sample_id = f"multi_rb_sample_{expt:0>3}"
            run_folder = f"20190904_1514_GA{slot}0000_{flowcell_id}_08c179cd"
            path = PurePath(
                expt_root,
                expt_name,
                run_folder,
                "dorado",
                "7.2.13",
                "sup",
                "simplex",
                "normal",
                "default",
            )
            coll = Collection(path)
            coll.create(parents=True, exist_ok=True)
            meta = [
                AVU(Instrument.EXPERIMENT_NAME, expt_name),
                AVU(Instrument.INSTRUMENT_SLOT, f"{slot}"),
                AVU(Instrument.SAMPLE_ID, sample_id),
            ]
            coll.add_metadata(*meta)

    try:
        yield expt_root
    finally:
        expt_coll.remove(recurse=True)


@pytest.fixture(scope="function")
def ont_simple_experiment_001_slot_1(
    test_root_dir: Path, tmp_irods_collection_path: PurePath
):
    """A reduced fixture containing only simple_experiment_001 slot 1."""
    expt_root = tmp_irods_collection_path / "synthetic"
    root_coll = Collection(expt_root)
    expt_name = "simple_experiment_001"

    expt_coll = Collection(expt_root / expt_name)
    flowcell_id = "flowcell011"
    sample_id = "simple_sample_001"
    run_folder = "20190904_1514_G100000_flowcell011_69126024"

    root_coll.create(parents=True, exist_ok=True)
    consume(
        expt_coll.put(
            test_root_dir / "data/ont/synthetic/simple_experiment_001",
            recurse=True,
            verify_checksum=True,
        )
    )

    run_coll = Collection(expt_root / expt_name / run_folder)
    run_coll.create(parents=True, exist_ok=True)
    run_coll.add_metadata(
        AVU(Instrument.EXPERIMENT_NAME, expt_name),
        AVU(Instrument.INSTRUMENT_SLOT, "1"),
        AVU(Instrument.SAMPLE_ID, sample_id),
        AVU(Instrument.FLOWCELL_ID, flowcell_id),
    )

    try:
        yield run_coll
    finally:
        root_coll.remove(recurse=True)


@pytest.fixture(scope="function")
def ont_multiplexed_experiment_001_slot_1(
    test_root_dir: Path, tmp_irods_collection_path: PurePath
):
    """Upload multiplexed_experiment_001 slot 1 with run and barcode metadata."""
    expt_root = tmp_irods_collection_path / "synthetic"
    root_coll = Collection(expt_root)
    expt_name = "multiplexed_experiment_001"

    expt_coll = Collection(expt_root / expt_name)
    flowcell_id = "flowcell101"
    sample_id = "multi_rb_sample_001"
    run_folder = "20190904_1514_GA10000_flowcell101_cf751ba1"

    root_coll.create(parents=True, exist_ok=True)
    consume(
        expt_coll.put(
            test_root_dir / "data/ont/synthetic/multiplexed_experiment_001",
            recurse=True,
            verify_checksum=True,
        )
    )

    run_coll = Collection(expt_root / expt_name / run_folder)
    run_metadata = (
        AVU(Instrument.EXPERIMENT_NAME, expt_name),
        AVU(Instrument.INSTRUMENT_SLOT, "1"),
        AVU(Instrument.FLOWCELL_ID, flowcell_id),
    )

    try:
        run_coll.add_metadata(*run_metadata, AVU(Instrument.SAMPLE_ID, sample_id))
        for item in run_coll.contents(recurse=True):
            if isinstance(item, Collection) and re.fullmatch(
                r"barcode[0-9]{2}", item.path.name
            ):
                barcode_sample_id = f"{sample_id}_{item.path.name}"
                item.add_metadata(
                    *run_metadata, AVU(Instrument.SAMPLE_ID, barcode_sample_id)
                )
        yield run_coll
    finally:
        root_coll.remove(recurse=True)
