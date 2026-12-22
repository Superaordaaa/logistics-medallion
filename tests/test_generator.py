import csv
import datetime as dt

from generator import generate_data as g
from generator import telemetry as tel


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


def test_delivered_has_delivered_at_and_costs_only_when_carried():
    for r in g.shipments(dt.date(2026, 12, 10)):
        status = r["status"].strip().upper()
        if status == "DELIVERED":
            assert r["delivered_at"]
        assert int(r["revenue"]) > 0
        assert (int(r["fuel_cost"]) > 0) == (status != "CANCELLED")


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
    # C005: tier C sebelum 15 Okt, B sesudahnya -> tarif per km beda. Tier diambil dari tanggal order, bukan tanggal jalan.
    rates = {}
    for d in range(1, 31):
        for n in range(1, 31):
            trip = g.trip_shipments(n, dt.date(2026, 10, d))
            load = sum(x["weight_kg"] for x in trip if not x["cancelled"])
            for x in trip:
                if x["customer_id"] == "C005" and not x["cancelled"]:
                    km = next(r[3] for r in g.ROUTES if r[0] == x["route_id"])
                    fare = km * (1 + load / 40000) * x["weight_kg"] / load
                    rates[x["created_at"].date()] = round(x["revenue"] / fare)
    assert {v for k, v in rates.items() if k < dt.date(2026, 10, 15)} == {g.TIER_RATE_PER_KM["C"]}
    assert {v for k, v in rates.items() if k >= dt.date(2026, 10, 15)} == {g.TIER_RATE_PER_KM["B"]}


# --- Konsistensi dengan telemetri (utang data Fase 5a) ---

DAYS = [dt.date(2026, 12, 1) + dt.timedelta(days=d) for d in range(4)]


def test_shipments_follow_telemetry_trips():
    for day in DAYS:
        for n in range(1, 31):
            truck = f"T{n:03d}"
            trip = tel.trip_window(truck, day)
            rows = g.trip_shipments(n, day)
            if trip is None or not trip.outbound:
                assert rows == []                       # truk libur / arah pulang: tidak membawa shipment
                continue
            assert rows, f"{truck} {day}: perjalanan berangkat tanpa muatan"
            for x in rows:
                assert (x["truck_id"], x["route_id"]) == (truck, trip.route_id)
                assert (x["pickup_at"], x["delivered_at"]) == (trip.depart_at, trip.arrive_at)
                assert x["created_at"] < x["pickup_at"]


def test_trip_load_within_capacity_and_costs_add_up():
    for day in DAYS:
        for n in range(1, 31):
            carried = [x for x in g.trip_shipments(n, day) if not x["cancelled"]]
            if not carried:
                continue
            assert sum(x["weight_kg"] for x in carried) <= g.truck_capacity_kg(n)
            km = next(r[3] for r in g.ROUTES if r[0] == carried[0]["route_id"])
            toll = next(r[4] for r in g.ROUTES if r[0] == carried[0]["route_id"])
            assert sum(x["toll_cost"] for x in carried) == toll
            # tarif trip dibagi per porsi berat: kalau semua tier sama, total revenue = 1x tarif perjalanan
            load = sum(x["weight_kg"] for x in carried)
            fare = km * (1 + load / 40000)
            assert sum(x["revenue"] for x in carried) <= fare * max(g.TIER_RATE_PER_KM.values()) + len(carried)
            fuel = sum(x["fuel_cost"] for x in carried)
            assert 0.95 * km / g.KM_PER_LITER * g.DIESEL_PRICE - 1 <= fuel <= 1.1 * km / g.KM_PER_LITER * g.DIESEL_PRICE + 1


def test_capacity_matches_master_trucks():
    caps = {t["truck_id"]: int(t["capacity_ton"]) * 1000 for t in g.master_trucks(dt.date(2026, 12, 1))}
    assert all(g.truck_capacity_kg(n) == caps[f"T{n:03d}"] for n in range(1, 31))


def test_blank_toll_only_on_single_shipment_trips():
    for day in DAYS:
        for r in g.shipments(day):
            if r["toll_cost"] == "":
                siblings = g.trip_shipments(int(r["truck_id"][1:]), dt.date.fromisoformat(r["pickup_at"][:10]))
                assert len([x for x in siblings if not x["cancelled"]]) == 1
