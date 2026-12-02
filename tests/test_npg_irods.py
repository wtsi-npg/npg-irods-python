import argparse

from pytest import raises

from npg_irods import parse_timedelta_from_hours


def test_parse_timedelta_from_hours():
    with raises(argparse.ArgumentTypeError):
        parse_timedelta_from_hours("a")
