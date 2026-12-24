# Jagadish-system-design-deep-distributed-failure-cap-lab

By Aventure Cloud

## Distributed Failure: CAP, Outbox, and Clock Drift

A partition simulation showing the CP versus AP choice for fictional NorthHarvest inventory, the dual-write problem fixed with a transactional outbox and idempotent relay, and last-write-wins conflict resolution under clock drift with a deterministic tie-break.

All data is fictional (NorthHarvest) and offline. Standard library only;
no keys, no live services.

## Run it

```bash
python3 scripts/demo.py
python3 scripts/eval_gate.py
uv run --with pytest python -m pytest -q
```

The demo prints the real behaviour of the code. The evaluation gate checks
that behaviour and prints PASS only when every check holds.

## Layout

- `distributed_failure_cap/core.py` — the implementation
- `tests/test_core.py` — the test suite
- `scripts/demo.py` — runnable demonstration
- `scripts/eval_gate.py` — evaluation gate

## Honest limits

A deterministic in-process simulation: nodes are dictionaries, partitions and clock offsets are supplied numbers, and no network, database, or message broker is involved. CAP is modelled at the level of one key during one partition.
