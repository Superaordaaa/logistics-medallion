import collections
import datetime as dt

from streaming.events import build_schedule

DAY = dt.date(2026, 12, 1)


def _schedule():
    return build_schedule(DAY, dt.time(0), dt.time(23, 59, 59), trucks=["T001", "T002", "T003"])


def test_schedule_is_sorted_and_counts_match_stats():
    sched, stats = _schedule()
    assert [s for s, _ in sched] == sorted(s for s, _ in sched)
    ids = collections.Counter(ev["event_id"] for _, ev in sched)
    assert len(ids) == stats.events                      # event unik
    assert sum(ids.values()) == stats.events + stats.duplicates
    assert sum(n - 1 for n in ids.values()) == stats.duplicates
    assert stats.late_big > 0 and stats.late_small > 0 and stats.duplicates > 0


def test_lateness_matches_category():
    sched, stats = _schedule()
    late_big = set(stats.late_big_ids)
    first_send = {}
    for send_at, ev in sched:
        first_send.setdefault(ev["event_id"], (send_at, ev))
    delays = {eid: (s - dt.datetime.fromisoformat(ev["event_ts"])).total_seconds()
              for eid, (s, ev) in first_send.items()}
    assert all(11 * 60 <= delays[eid] <= 20 * 60 for eid in late_big)
    # selain telat banyak, tidak ada yang melewati watermark 10 menit
    assert all(d <= 5 * 60 for eid, d in delays.items() if eid not in late_big)
    assert sum(1 for d in delays.values() if 60 <= d <= 300) == stats.late_small


def test_deterministic():
    a, sa = _schedule()
    b, sb = _schedule()
    assert a == b and sa.as_dict() == sb.as_dict()
