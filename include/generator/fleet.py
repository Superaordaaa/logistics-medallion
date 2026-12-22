"""Data armada yang dipakai bersama oleh generator shipment dan generator telemetri."""

# route_id, origin, destination, distance_km, toll_idr, base_hours
ROUTES = [
    ("R01", "Jakarta", "Surabaya", 780, 950000, 14),
    ("R02", "Jakarta", "Bandung", 150, 180000, 4),
    ("R03", "Jakarta", "Semarang", 450, 520000, 8),
    ("R04", "Jakarta", "Yogyakarta", 560, 610000, 10),
    ("R05", "Surabaya", "Malang", 95, 60000, 2.5),
    ("R06", "Jakarta", "Merak", 120, 110000, 3),
    ("R07", "Cikarang", "Cirebon", 190, 230000, 4),
    ("R08", "Semarang", "Solo", 100, 90000, 2),
]
