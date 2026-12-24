import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from distributed_failure_cap.core import Node, cap_write, drift_can_steal_a_write, OutboxStore, IdempotentConsumer
a, b = Node("node-a"), Node("node-b")
b.reachable = False
assert cap_write([a, b], "k", 1, mode="CP")["accepted"] is False
assert cap_write([a, b], "k", 1, mode="AP")["accepted"] is True
assert drift_can_steal_a_write()["drift_stole_write"] is True
store, consumer = OutboxStore(), IdempotentConsumer()
store.place_order("NH-2001", "oats", 3)
store.relay(consumer.handle, crash_after_publish=True)
store.relay(consumer.handle)
assert consumer.stock_reserved == {"oats": 3}
print("PASS distributed failure gate: CAP choice, outbox dedupe, drift LWW verified")
