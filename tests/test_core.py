import pytest
from distributed_failure_cap.core import (Node, cap_write, heal_and_converge,
    resolve_lww, drift_can_steal_a_write, OutboxStore, IdempotentConsumer,
    dual_write_failure_demo)

def partitioned_pair():
    a, b = Node("node-a"), Node("node-b")
    b.reachable = False
    return a, b

def test_cp_refuses_write_during_partition():
    a, b = partitioned_pair()
    r = cap_write([a, b], "stock:oats", 10, mode="CP")
    assert r["accepted"] is False
    assert "stock:oats" not in a.data

def test_ap_accepts_write_during_partition():
    a, b = partitioned_pair()
    r = cap_write([a, b], "stock:oats", 10, mode="AP")
    assert r["accepted"] is True and r["diverged"] is True
    assert a.data["stock:oats"][0] == 10
    assert "stock:oats" not in b.data

def test_cp_write_succeeds_without_partition():
    a, b = Node("node-a"), Node("node-b")
    r = cap_write([a, b], "stock:oats", 10, mode="CP")
    assert r["accepted"] is True and r["diverged"] is False
    assert a.data["stock:oats"] == b.data["stock:oats"]

def test_ap_write_no_reachable_replica_refused():
    a = Node("node-a"); a.reachable = False
    assert cap_write([a], "k", 1, mode="AP")["accepted"] is False

def test_bad_mode_rejected():
    with pytest.raises(ValueError):
        cap_write([Node("a")], "k", 1, mode="CA")

def test_heal_converges_replicas():
    a, b = Node("node-a"), Node("node-b")
    cap_write([a], "stock:oats", 10, mode="AP", true_time_ms=1000)
    cap_write([b], "stock:oats", 7, mode="AP", true_time_ms=1200)
    winner = heal_and_converge([a, b], "stock:oats")
    assert winner[0] == 7
    assert a.data["stock:oats"] == b.data["stock:oats"]

def test_heal_with_no_writes_returns_none():
    assert heal_and_converge([Node("a")], "missing") is None

def test_lww_picks_latest_timestamp():
    winner = resolve_lww([(10, 1000, "node-a"), (7, 1200, "node-b")])
    assert winner[0] == 7

def test_lww_tie_break_is_deterministic():
    candidates = [(10, 1000, "node-a"), (7, 1000, "node-b")]
    assert resolve_lww(candidates) == resolve_lww(list(reversed(candidates)))

def test_clock_drift_steals_write():
    demo = drift_can_steal_a_write()
    assert demo["drift_stole_write"] is True
    assert demo["winner_node"] == "node-a"
    assert demo["real_latest_value"] == 7

def test_dual_write_can_be_inconsistent():
    demo = dual_write_failure_demo()
    assert demo["inconsistent"] is True
    assert demo["in_database"] is True and demo["published"] == []

def test_outbox_writes_order_and_event_together():
    store = OutboxStore()
    event = store.place_order("NH-2001", "oats", 3)
    assert store.orders["NH-2001"] == {"item": "oats", "qty": 3}
    assert store.outbox == [event]

def test_outbox_duplicate_order_rejected():
    store = OutboxStore()
    store.place_order("NH-2001", "oats", 3)
    with pytest.raises(ValueError):
        store.place_order("NH-2001", "oats", 1)

def test_relay_publishes_and_drains():
    store = OutboxStore()
    store.place_order("NH-2001", "oats", 3)
    store.place_order("NH-2002", "honey", 2)
    published = []
    result = store.relay(published.append)
    assert [e["order_id"] for e in published] == ["NH-2001", "NH-2002"]
    assert result["pending"] == 0 and store.outbox == []

def test_relay_crash_resends_at_least_once():
    store = OutboxStore()
    store.place_order("NH-2001", "oats", 3)
    published = []
    first = store.relay(published.append, crash_after_publish=True)
    assert first["crashed"] is True and first["pending"] == 1
    store.relay(published.append)
    assert len(published) == 2  # same event delivered twice

def test_consumer_dedupes_redelivery():
    store = OutboxStore()
    store.place_order("NH-2001", "oats", 3)
    consumer = IdempotentConsumer()
    store.relay(consumer.handle, crash_after_publish=True)
    store.relay(consumer.handle)
    assert consumer.stock_reserved == {"oats": 3}

def test_consumer_reports_duplicate():
    consumer = IdempotentConsumer()
    event = {"event_id": 1, "item": "oats", "qty": 3}
    assert consumer.handle(event) == "applied"
    assert consumer.handle(event) == "duplicate-ignored"

def test_event_ids_are_unique_and_rising():
    store = OutboxStore()
    ids = [store.place_order(f"NH-{i}", "oats", 1)["event_id"] for i in range(3)]
    assert ids == [1, 2, 3]

def test_node_clock_offset_applies():
    node = Node("node-a", clock_offset_ms=250)
    assert node.local_time(1000) == 1250

def test_end_to_end_outbox_flow():
    store = OutboxStore()
    consumer = IdempotentConsumer()
    store.place_order("NH-2001", "oats", 3)
    store.place_order("NH-2002", "oats", 2)
    store.relay(consumer.handle, crash_after_publish=True)
    store.relay(consumer.handle)
    assert consumer.stock_reserved == {"oats": 5}
    assert store.outbox == []
