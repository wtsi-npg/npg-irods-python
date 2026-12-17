# -*- coding: utf-8 -*-
#
# Copyright © 2026 Genome Research Ltd. All rights reserved.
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

import json
import os

from partisan.irods import DataObject
from pytest import mark as m

from npg_irods.mlwh_locations.writer import LocationWriter, PACBIO


@m.describe("Ml Warehouse Locations file writer")
class TestWriteMlwhJson:
    @m.context("When no locations are provided")
    @m.it("Returns False and does not write")
    def test_write_mlwh_json_no_location(self, tmp_path):
        path = str(tmp_path / "empty.json")
        writer = LocationWriter(PACBIO, path=path)
        assert not writer.write()
        assert not os.path.exists(path)

    @m.context("When provided with a correct set of locations")
    @m.context(
        "When there are no objects where both root collection and id_product are the same"
    )
    @m.it("Returns True and writes the correct file")
    def test_write_mlwh_json_distinct(self, tmp_path):
        expected_path = "tests/data/pacbio/no_duplicates.json"
        actual_path = str(tmp_path / "no_duplicates.json")
        writer = LocationWriter(PACBIO, path=actual_path)
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/A01/test.bam"), "abcdef123456"
        )
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/A01/test2.bam"), "ghijkl78901"
        )
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/B01/test2.bam"), "mnopq234567"
        )
        assert writer.write()
        with open(actual_path) as actual, open(expected_path) as expected:
            assert json.load(actual) == json.load(expected)

    @m.context("When provided with a correct set of locations")
    @m.context(
        "When some entries share both their root collection and their id_product"
    )
    @m.it("Returns True and writes the correct file")
    def test_write_mlwh_json_secondary(self, tmp_path):
        expected_path = "tests/data/pacbio/duplicates.json"
        actual_path = str(tmp_path / "duplicates.json")
        writer = LocationWriter(PACBIO, path=actual_path)
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/A01/test.bam"), "abcdef123456"
        )
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/B01/test2.bam"), "ghijkl78901"
        )
        writer.add_product(
            DataObject("/testZone/home/irods/pacbio/run/B01/extra.bam"), "ghijkl78901"
        )
        assert writer.write()
        with open(actual_path) as actual, open(expected_path) as expected:
            assert json.load(actual) == json.load(expected)
