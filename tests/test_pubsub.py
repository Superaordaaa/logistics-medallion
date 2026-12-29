import datetime as dt
import json
from types import SimpleNamespace

from streaming import pubsub

DAY, START, END = dt.date(2026, 12, 21), dt.time(5), dt.time(5, 10)


class FakeFuture:
    def result(self, timeout=None):
        return "id"


class FakePublisher:
    def __init__(self):
        self.sent = []

    def publish(self, topic, data, **attrs):
        self.sent.append((topic, json.loads(data), attrs))
        return FakeFuture()


class FakeSubscriber:
    """Mengembalikan pesan dalam potongan, diselingi pull kosong (pull sinkron memang bisa kosong sesekali)."""

    def __init__(self, payloads, per_pull=700):
        self.batches = [payloads[i:i + per_pull] for i in range(0, len(payloads), per_pull)]
        self.batches.insert(1, [])
        self.acked, self.log = [], []

    def pull(self, request, timeout=None):
        msgs = self.batches.pop(0) if self.batches else []
        self.log.append("pull")
        return SimpleNamespace(received_messages=[
            SimpleNamespace(ack_id=f"a{m['event_id']}{i}", message=SimpleNamespace(data=json.dumps(m).encode()))
            for i, m in enumerate(msgs)])

    def acknowledge(self, request):
        self.log.append("ack")
        self.acked += request["ack_ids"]


def test_publish_sends_whole_schedule_with_sent_at():
    pub = FakePublisher()
    n = pubsub.publish(DAY, START, END, "projects/p/topics/t", publisher=pub)
    assert n == len(pub.sent) > 0
    topic, first, attrs = pub.sent[0]
    assert topic == "projects/p/topics/t" and attrs == {"truck_id": first["truck_id"]}
    assert {"event_id", "event_ts", "sent_at"} <= set(first)
    assert all(m["sent_at"] >= m["event_ts"] for _, m, _ in pub.sent)   # telat boleh, lebih awal tidak


def test_pull_writes_sorted_chunks_before_ack():
    msgs = pubsub.schedule_messages(DAY, START, END)
    shuffled = list(reversed(msgs))                    # urutan pull tidak dijamin
    sub, files = FakeSubscriber(shuffled), {}

    def upload(uri, text):
        assert "ack" not in sub.log                    # belum ada ack sebelum semua file terunggah
        files[uri] = [json.loads(line) for line in text.splitlines()]

    n, nfiles = pubsub.pull_to_files("projects/p/subscriptions/s", "gs://b/stream/raw", "run1",
                                     subscriber=sub, upload=upload)
    assert n == len(msgs) and nfiles == len(files) == -(-len(msgs) // pubsub.CHUNK)
    assert sorted(files)[0] == "gs://b/stream/raw/run1-00000.json"
    flat = [m for uri in sorted(files) for m in files[uri]]
    assert [m["sent_at"] for m in flat] == sorted(m["sent_at"] for m in msgs)
    assert len(sub.acked) == len(msgs)


def test_pull_with_nothing_waiting_writes_nothing():
    sub = FakeSubscriber([])
    assert pubsub.pull_to_files("s", "gs://b/raw", "r", subscriber=sub, upload=lambda u, t: 1 / 0) == (0, 0)
    assert sub.acked == []
