import csv
import datetime as dt

from generator import generate_data as g


def test_deterministic_per_date():
    d = dt.date(2026, 12, 10)
    assert g.shipments(d) == g.shipments(d)


def test_different_dates_differ():
    assert g.shipments(dt.date(2026, 12, 10)) != g.shipments(dt.date(2026, 12, 11))


def test_contains_resent_rows_and_duplicates():
    rows = g.shipments(dt.date(2026, 12, 10), lookback_days=3)
    ids = [r["shipment_id"] for r in rows]
    order_dates = {r["order_date"] for r in rows}
    assert len(order_dates) == 4                 # D-3..D dikirim ulang
    assert len(ids) > len(set(ids))              # ada duplikat persis


def test_status_values_after_normalisation():
    rows = g.shipments(dt.date(2026, 12, 10))
    statuses = {r["status"].strip().upper() for r in rows}
    assert statuses <= {"CREATED", "IN_TRANSIT", "DELIVERED", "CANCELLED"}


def test_shipment_fk_within_master_data():
    d = dt.date(2026, 12, 10)
    customers = {c["customer_id"] for c in g.master_customers(d)}
    trucks = {t["truck_id"] for t in g.master_trucks(d)}
    routes = {r["route_id"] for r in g.master_routes(d)}
    for r in g.shipments(d):
        assert r["customer_id"] in customers
        assert r["truck_id"] in trucks
        assert r["route_id"] in routes


def test_delivered_has_delivered_at_and_positive_costs():
    for r in g.shipments(dt.date(2026, 12, 10)):
        if r["status"].strip().upper() == "DELIVERED":
            assert r["delivered_at"]
        assert int(r["revenue"]) > 0 and int(r["fuel_cost"]) > 0


def test_generate_batch_writes_files(tmp_path):
    paths = g.generate_batch("2026-12-10", str(tmp_path))
    assert set(paths) == {"customers", "trucks", "routes", "shipments"}
    with open(paths["routes"], newline="") as f:
        assert len(list(csv.DictReader(f))) == len(g.ROUTES)


def test_customer_changes_apply_from_effective_date():
    before = {c["customer_id"]: c for c in g.master_customers(dt.date(2026, 10, 14))}
    after = {c["customer_id"]: c for c in g.master_customers(dt.date(2026, 10, 15))}
    assert before["C005"]["tier"] == "C" and after["C005"]["tier"] == "B"
    latest = {c["customer_id"]: c for c in g.master_customers(dt.date(2026, 12, 10))}
    assert latest["C005"]["tier"] == "A"


def test_shipment_revenue_uses_tier_at_order_date():
    # C005: tier C sebelum 15 Okt, B sesudahnya -> tarif per km beda
    def rate(order_date):
        for r in g._shipments_for_order_date(order_date, order_date):
            if r["customer_id"] == "C005":
                km = next(x[3] for x in g.ROUTES if x[0] == r["route_id"])
                return int(r["revenue"]) / (km * (1 + int(r["weight_kg"]) / 40000))
        return None
    assert round(rate(dt.date(2026, 10, 10))) == g.TIER_RATE_PER_KM["C"]
    assert round(rate(dt.date(2026, 10, 20))) == g.TIER_RATE_PER_KM["B"]
