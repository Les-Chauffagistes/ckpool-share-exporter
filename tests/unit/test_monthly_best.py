from datetime import date

from ckpool_share_exporter.dao.MonthlyBest import monthly_best_records
from ckpool_share_exporter.models import MonthlyBest
from ckpool_share_exporter.dao.MonthlyBest import current_month, new_server_best
from ckpool_share_exporter.models import ServerBest
from datetime import UTC, datetime


def test_monthly_best_records_include_best_workername_and_are_sorted():
    diffs = {
        ("user-b", date(2026, 10, 1)): MonthlyBest("user-b.rig2", 30.0),
        ("user-a", date(2026, 9, 1)): MonthlyBest("user-a.rig1", 20.0),
    }

    assert monthly_best_records(diffs) == [
        (date(2026, 9, 1), "user-a", 20.0, "user-a.rig1"),
        (date(2026, 10, 1), "user-b", 30.0, "user-b.rig2"),
    ]


# --- new_server_best -----------------------------------------------------------


OCT = date(2026, 10, 1)
NOV = date(2026, 11, 1)


def test_current_month_is_the_first_day_of_the_utc_month():
    assert current_month(datetime(2026, 11, 30, 23, 59, tzinfo = UTC)) == NOV


def test_first_share_of_the_month_is_a_server_best_without_previous():
    diffs = {("user-a", NOV): MonthlyBest("user-a.rig", 5.0)}

    assert new_server_best(diffs, NOV, None) == ServerBest(NOV, "user-a", "user-a.rig", 5.0, None)


def test_only_the_best_address_of_the_sharelog_is_announced():
    diffs = {
        ("user-a", NOV): MonthlyBest("user-a.rig", 50.0),
        ("user-b", NOV): MonthlyBest("user-b.rig", 80.0),
    }

    assert new_server_best(diffs, NOV, 40.0) == ServerBest(NOV, "user-b", "user-b.rig", 80.0, 40.0)


def test_beating_an_address_record_but_not_the_server_one_announces_nothing():
    diffs = {("user-a", NOV): MonthlyBest("user-a.rig", 50.0)}

    assert new_server_best(diffs, NOV, 60.0) is None


def test_equal_to_the_server_best_announces_nothing():
    diffs = {("user-a", NOV): MonthlyBest("user-a.rig", 60.0)}

    assert new_server_best(diffs, NOV, 60.0) is None


def test_other_months_are_ignored():
    diffs = {
        ("user-a", OCT): MonthlyBest("user-a.rig", 1000.0),
        ("user-b", NOV): MonthlyBest("user-b.rig", 10.0),
    }

    assert new_server_best(diffs, NOV, 1.0) == ServerBest(NOV, "user-b", "user-b.rig", 10.0, 1.0)
    assert new_server_best({("user-a", OCT): MonthlyBest("user-a.rig", 1000.0)}, NOV, None) is None


def test_tie_inside_the_sharelog_picks_the_smallest_address():
    diffs = {
        ("user-b", NOV): MonthlyBest("user-b.rig", 80.0),
        ("user-a", NOV): MonthlyBest("user-a.rig", 80.0),
    }

    assert new_server_best(diffs, NOV, None).user == "user-a"
