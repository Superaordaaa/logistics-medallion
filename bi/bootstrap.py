"""Bikin dashboard "Direct Margin" di Superset lewat REST API, dari gold.mart_direct_margin_daily.

Idempotent: database, dataset, chart, dan dashboard dicari dulu berdasarkan nama; kalau sudah ada, di-update.
Jalankan dari host setelah `docker compose --profile bi up -d --build superset`:

    python bi/bootstrap.py

Env (opsional): SUPERSET_URL (default http://localhost:8088), SUPERSET_USER / SUPERSET_PASSWORD (admin/admin),
DWH_PG_* untuk koneksi dari container Superset ke Postgres (default host `postgres`, port internal 5432).

Rasio (margin %, late rate, rata-rata transit) didefinisikan sebagai metric SUM/SUM di dataset. Kolom rasio per
baris di mart tidak dipakai langsung, karena AVG atas rasio salah begitu datanya di-group per segment/route/hari.
Ekspresi metric ditulis portable (tanpa `::cast`) supaya tetap jalan setelah pindah ke BigQuery.
"""
from __future__ import annotations

import json
import os
import sys

import requests

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
USER = os.environ.get("SUPERSET_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_PASSWORD", "admin")

DB_NAME = "dwh (Postgres lokal)"
DB_URI = "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
    u=os.environ.get("DWH_PG_USER", "dwh"),
    p=os.environ.get("DWH_PG_PASSWORD", "dwh"),
    h=os.environ.get("DWH_PG_HOST", "postgres"),
    port=os.environ.get("DWH_PG_PORT", "5432"),
    db=os.environ.get("DWH_PG_DB", "dwh"),
)
SCHEMA, TABLE = "gold", "mart_direct_margin_daily"
DASH_TITLE, DASH_SLUG = "Direct Margin Harian", "direct-margin"

METRICS = [
    # metric_name, expression, label, d3format
    ("revenue_total", "SUM(revenue)", "Revenue", ",.0f"),
    ("direct_margin_total", "SUM(direct_margin)", "Direct margin", ",.0f"),
    ("shipments_total", "SUM(shipments)", "Shipments", ",d"),
    ("margin_pct", "SUM(direct_margin) / NULLIF(SUM(revenue), 0)", "Margin %", ".1%"),
    ("late_rate", "1.0 * SUM(late_shipments) / NULLIF(SUM(shipments), 0)", "Late rate", ".1%"),
    ("avg_transit_hours",
     "SUM(avg_transit_hours * shipments) / NULLIF(SUM(shipments), 0)", "Rata-rata transit (jam)", ".1f"),
]

COMMON = {"time_range": "No filter", "adhoc_filters": []}


def big_number(metric: str, fmt: str) -> dict:
    return {"viz_type": "big_number_total", "metric": metric, "y_axis_format": fmt, **COMMON}


def bar_by(col: str, metric: str, orientation: str = "vertical") -> dict:
    return {
        "viz_type": "echarts_timeseries_bar", "x_axis": col, "metrics": [metric], "groupby": [],
        "orientation": orientation, "y_axis_format": ".0%", "show_value": True, "show_legend": False,
        "x_axis_sort": col, "x_axis_sort_asc": True, "row_limit": 100, **COMMON,
    }


DESCRIPTIONS = {
    "Revenue vs direct margin per hari": (
        "Hanya shipment DELIVERED, per order_date. 1-2 hari terakhir selalu lebih rendah karena "
        "sebagian shipment masih IN_TRANSIT; angkanya naik sendiri di batch berikutnya."),
    "Late rate": "Shipment yang transit-nya > 1,3x waktu dasar rute.",
}

# (judul chart, params, lebar di grid 12 kolom, baris)
CHARTS = [
    ("Revenue", big_number("revenue_total", "SMART_NUMBER"), 3, 1),
    ("Direct margin", big_number("direct_margin_total", "SMART_NUMBER"), 3, 1),
    ("Margin %", big_number("margin_pct", ".1%"), 3, 1),
    ("Late rate", big_number("late_rate", ".1%"), 3, 1),
    ("Revenue vs direct margin per hari", {
        "viz_type": "echarts_timeseries_line", "x_axis": "order_date", "time_grain_sqla": "P1D",
        "metrics": ["revenue_total", "direct_margin_total"], "groupby": [], "y_axis_format": "SMART_NUMBER",
        "show_legend": True, "row_limit": 10000, **COMMON,
    }, 6, 2),
    ("Margin % per segment", bar_by("segment", "margin_pct", "horizontal"), 3, 2),
    ("Margin % per tier", bar_by("tier", "margin_pct"), 3, 2),
    ("Kinerja per rute", {
        "viz_type": "table", "query_mode": "aggregate", "groupby": ["route_name"],
        "metrics": ["shipments_total", "revenue_total", "direct_margin_total", "margin_pct",
                    "late_rate", "avg_transit_hours"],
        "timeseries_limit_metric": "direct_margin_total", "order_desc": True, "row_limit": 100,
        "include_search": False, "show_cell_bars": False, **COMMON,
    }, 12, 3),
]


class Api:
    def __init__(self) -> None:
        self.s = requests.Session()
        r = self.s.post(f"{URL}/api/v1/security/login",
                        json={"username": USER, "password": PASSWORD, "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{URL}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": URL})

    def call(self, method: str, path: str, **kw) -> dict:
        r = self.s.request(method, f"{URL}/api/v1/{path}", **kw)
        if r.status_code >= 400:
            sys.exit(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
        return r.json() if r.content else {}

    def find(self, resource: str, col: str, value: str) -> int | None:
        q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
        res = self.call("GET", f"{resource}/", params={"q": q})["result"]
        return res[0]["id"] if res else None

    def upsert(self, resource: str, col: str, value: str, body: dict) -> int:
        found = self.find(resource, col, value)
        if found:
            self.call("PUT", f"{resource}/{found}", json=body)
            return found
        return self.call("POST", f"{resource}/", json=body)["id"]


def main() -> None:
    api = Api()

    db_id = api.upsert("database", "database_name", DB_NAME,
                       {"database_name": DB_NAME, "sqlalchemy_uri": DB_URI, "expose_in_sqllab": True})
    print(f"database  {db_id}  {DB_NAME}")

    ds_id = api.find("dataset", "table_name", TABLE)
    if not ds_id:
        ds_id = api.call("POST", "dataset/", json={"database": db_id, "schema": SCHEMA, "table_name": TABLE})["id"]
    api.call("PUT", f"dataset/{ds_id}/refresh")
    current = api.call("GET", f"dataset/{ds_id}")["result"]
    existing = {m["metric_name"]: m["id"] for m in current["metrics"]}
    metrics = [{**({"id": existing[n]} if n in existing else {}),
                "metric_name": n, "expression": e, "verbose_name": label, "d3format": fmt}
               for n, e, label, fmt in METRICS]
    # metric bawaan Superset (count) dipertahankan supaya chart lain yang mungkin memakainya tidak rusak
    ours = {m[0] for m in METRICS}
    metrics += [{"id": m["id"], "metric_name": m["metric_name"], "expression": m["expression"]}
                for m in current["metrics"] if m["metric_name"] not in ours]
    api.call("PUT", f"dataset/{ds_id}?override_columns=false",
             json={"main_dttm_col": "order_date", "metrics": metrics})
    print(f"dataset   {ds_id}  {SCHEMA}.{TABLE}  ({len(METRICS)} metric)")

    dash_id = api.find("dashboard", "slug", DASH_SLUG) or api.call(
        "POST", "dashboard/", json={"dashboard_title": DASH_TITLE, "slug": DASH_SLUG})["id"]

    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASH_TITLE}},
    }
    heights = {1: 25, 2: 50, 3: 55}
    for title, params, width, row in CHARTS:
        params = {**params, "datasource": f"{ds_id}__table"}
        chart_id = api.upsert("chart", "slice_name", title, {
            "slice_name": title, "viz_type": params["viz_type"], "datasource_id": ds_id,
            "datasource_type": "table", "params": json.dumps(params), "dashboards": [dash_id],
            "description": DESCRIPTIONS.get(title),
        })
        row_key = f"ROW-{row}"
        if row_key not in layout:
            layout[row_key] = {"type": "ROW", "id": row_key, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                               "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            layout["GRID_ID"]["children"].append(row_key)
        chart_key = f"CHART-{chart_id}"
        layout[row_key]["children"].append(chart_key)
        layout[chart_key] = {"type": "CHART", "id": chart_key, "children": [],
                             "parents": ["ROOT_ID", "GRID_ID", row_key],
                             "meta": {"chartId": chart_id, "width": width, "height": heights[row],
                                      "sliceName": title}}
        print(f"chart     {chart_id}  {title}")

    api.call("PUT", f"dashboard/{dash_id}", json={
        "dashboard_title": DASH_TITLE, "slug": DASH_SLUG, "published": True,
        "position_json": json.dumps(layout),
        "json_metadata": json.dumps({"refresh_frequency": 0, "color_scheme": "supersetColors"}),
    })
    print(f"dashboard {dash_id}  {URL}/superset/dashboard/{DASH_SLUG}/")


if __name__ == "__main__":
    main()
