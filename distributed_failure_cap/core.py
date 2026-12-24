"""CAP under partition, transactional outbox, LWW under clock drift.

Fictional NorthHarvest inventory, in-process simulation only.
"""


class Node:
    def __init__(self, name, clock_offset_ms=0):
        self.name = name
        self.clock_offset_ms = clock_offset_ms
        self.data = {}          # key -> (value, timestamp_ms, node_name)
        self.reachable = True

    def local_time(self, true_time_ms):
        return true_time_ms + self.clock_offset_ms


def cap_write(nodes, key, value, mode, true_time_ms=1000):
    """Write during a partition. `nodes` lists every replica; some may be
    unreachable. CP refuses unless all replicas ack; AP accepts locally
    and lets replicas diverge until the partition heals."""
    if mode not in ("CP", "AP"):
        raise ValueError("mode must be CP or AP")
    reachable = [n for n in nodes if n.reachable]
    if mode == "CP" and len(reachable) < len(nodes):
        return {"accepted": False,
                "reason": "partition: cannot reach all replicas, refusing write",
                "written_to": []}
    if not reachable:
        return {"accepted": False, "reason": "no reachable replica",
                "written_to": []}
    origin = reachable[0]
    entry = (value, origin.local_time(true_time_ms), origin.name)
    for node in reachable:
        node.data[key] = entry
    return {"accepted": True, "reason": "written",
            "written_to": [n.name for n in reachable],
            "diverged": len(reachable) < len(nodes)}


def heal_and_converge(nodes, key):
    """After the partition heals, LWW picks one winner for every replica."""
    candidates = [n.data[key] for n in nodes if key in n.data]
    if not candidates:
        return None
    winner = resolve_lww(candidates)
    for node in nodes:
        node.data[key] = winner
    return winner


def resolve_lww(candidates):
    """Last-write-wins by (timestamp, node name): deterministic tie-break."""
    return max(candidates, key=lambda entry: (entry[1], entry[2]))


def drift_can_steal_a_write():
    """A fast clock makes an older real write look newer and win LWW."""
    # Node A writes at true time 1000 with a clock 500ms fast.
    # Node B writes later, at true time 1200, with an accurate clock.
    a = Node("node-a", clock_offset_ms=500)
    b = Node("node-b", clock_offset_ms=0)
    cap_write([a], "stock:oats", 10, mode="AP", true_time_ms=1000)
    cap_write([b], "stock:oats", 7, mode="AP", true_time_ms=1200)
    winner = resolve_lww([a.data["stock:oats"], b.data["stock:oats"]])
    return {"winner_value": winner[0], "winner_node": winner[2],
            "real_latest_value": 7, "drift_stole_write": winner[0] != 7}


class OutboxStore:
    """Business row + outbox event written in one atomic step.

    The relay publishes events afterwards; consumers dedupe by event id,
    so a relay retry after a crash does not double-apply.
    """

    def __init__(self):
        self.orders = {}
        self.outbox = []        # events not yet confirmed published
        self._next_event = 1

    def place_order(self, order_id, item, qty):
        if order_id in self.orders:
            raise ValueError(f"duplicate order {order_id}")
        self.orders[order_id] = {"item": item, "qty": qty}
        event = {"event_id": self._next_event, "type": "order_placed",
                 "order_id": order_id, "item": item, "qty": qty}
        self._next_event += 1
        self.outbox.append(event)
        return event

    def relay(self, publish, crash_after_publish=False):
        """Publish pending events; remove each only after publish returns.

        With crash_after_publish, the first event is published but not
        marked sent, so the next relay sends it again (at-least-once).
        """
        sent = []
        for event in list(self.outbox):
            publish(event)
            sent.append(event["event_id"])
            if crash_after_publish:
                return {"sent": sent, "crashed": True,
                        "pending": len(self.outbox)}
            self.outbox.remove(event)
        return {"sent": sent, "crashed": False, "pending": len(self.outbox)}


class IdempotentConsumer:
    def __init__(self):
        self.applied_event_ids = set()
        self.stock_reserved = {}

    def handle(self, event):
        if event["event_id"] in self.applied_event_ids:
            return "duplicate-ignored"
        self.applied_event_ids.add(event["event_id"])
        item = event["item"]
        self.stock_reserved[item] = self.stock_reserved.get(item, 0) + event["qty"]
        return "applied"


def dual_write_failure_demo():
    """Writing the database and the broker separately can half-fail."""
    database, published = {}, []

    def dual_write(order_id, crash_between):
        database[order_id] = "placed"
        if crash_between:
            return "crashed after database write, before publish"
        published.append(order_id)
        return "ok"

    outcome = dual_write("NH-2001", crash_between=True)
    return {"outcome": outcome, "in_database": "NH-2001" in database,
            "published": published,
            "inconsistent": "NH-2001" in database and not published}
