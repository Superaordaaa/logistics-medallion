import datetime as dt
from decimal import Decimal

import pytest

from migration.reconcile import ReconciliationError, compare

COLS = ["id", "amount", "at"]
NAIVE = dt.datetime(2026, 12, 1, 8)
AWARE = NAIVE.replace(tzinfo=dt.timezone.utc)


def diff(pg, bq):
    return compare("t", COLS, ["id"], pg, bq)


def test_engine_formatting_is_not_a_difference():
    assert diff([("a", Decimal("1.50"), NAIVE)], [("a", 1.5, AWARE)]) == []


def test_row_order_is_ignored():
    a, b = ("a", 1, None), ("b", 2, None)
    assert diff([a, b], [b, a]) == []


def test_changed_value_is_reported_with_its_column():
    found = diff([("a", Decimal("1.50"), NAIVE)], [("a", Decimal("1.51"), AWARE)])
    assert len(found) == 1 and "amount" in found[0]


def test_null_is_not_zero():
    assert len(diff([("a", None, NAIVE)], [("a", 0, NAIVE)])) == 1


def test_missing_rows_on_both_sides():
    assert len(diff([("a", 1, None)], [("b", 1, None)])) == 2


def test_duplicate_key_fails():
    with pytest.raises(ReconciliationError, match="dobel"):
        diff([("a", 1, None)], [("a", 1, None), ("a", 1, None)])
