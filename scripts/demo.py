import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from distributed_failure_cap.core import (Node, cap_write, heal_and_converge,
    drift_can_steal_a_write, OutboxStore, IdempotentConsumer, dual_write_failure_demo)
a, b = Node("node-a"), Node("node-b")
b.reachable = False
print("partition: node-b unreachable")
print("CP write:", cap_write([a, b], "stock:oats", 10, mode="CP"))
print("AP write:", cap_write([a, b], "stock:oats", 10, mode="AP"))
b.reachable = True
cap_write([b], "stock:oats", 7, mode="AP", true_time_ms=1200)
print("after heal, converged winner:", heal_and_converge([a, b], "stock:oats"))
print("clock drift demo:", drift_can_steal_a_write())
print("dual-write failure:", dual_write_failure_demo())
store = OutboxStore()
consumer = IdempotentConsumer()
store.place_order("NH-2001", "oats", 3)
print("relay with crash after publish:", store.relay(consumer.handle, crash_after_publish=True))
print("relay again:", store.relay(consumer.handle))
print(f"consumer reserved={consumer.stock_reserved} (event applied once, delivered twice)")
print("Note: in-process simulation; no network or broker involved.")
