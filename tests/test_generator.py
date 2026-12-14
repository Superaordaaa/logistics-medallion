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
