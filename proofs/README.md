# Formal Verification Proofs

This directory contains Z3 SMT-LIB2 deductive proofs covering the core invariants of `hdhr-proxy`. Every theorem asserts its **negation** inside a `(push) ... (check-sat) ... (pop)` block, so a valid proof returns **`unsat`**.

| File | Theorems | Properties Proved |
|---|---|---|
| `ring_buffer.smt2` | `P1`–`P5` | Slot index bounds, non-overwrite uniqueness across live window `[oldest, w)`, exact overrun detection (`r < oldest ⇒ w - r > cap`), resync safety window, monotonic sequence progression |
| `tuner_mux.smt2` | `M1`–`M5` | Bounded capacity (`active + grace ≤ max_tuners`), grace-eviction and reuse conservation, `(subscribers == 0) ⇔ has_grace` biconditional, no false rejection when a grace slot exists, full drain to `0` |
| `ts_framer.smt2` | `T1`–`T3` | Exact 188-byte packet alignment, bounded carry (`< 188` synced, `< 376` unsynced), exact byte conservation (`carry_in + input = emitted + dropped + carry_out`) |

## Reproducing

Run all SMT proofs directly:

```bash
for f in proofs/*.smt2; do
  echo "=== $f ==="
  z3 "$f"
done
```

Or run the full verification gate (format, clippy, unit/model-check/proptest/E2E tests, and all Z3 proofs):

```bash
./scripts/verify.sh
```
