# Formal Verification Proofs

This directory contains Z3 SMT-LIB2 deductive proofs covering the core invariants of `hdhr-proxy`. Every theorem asserts its **negation** inside a `(push) ... (check-sat) ... (pop)` block, so a valid proof returns **`unsat`**.

| File | Checks | Properties Proved |
|---|---:|---|
| `ring_buffer.smt2` | `5` (`P1`–`P5`) | Slot index bounds, non-overwrite uniqueness across live window `[oldest, w)`, exact overrun detection (`r < oldest ⇒ w - r > cap`), resync safety window (`r_next ∈ [oldest, w)` when `w > 0`), monotonic sequence progression |
| `tuner_mux.smt2` | `6` (`M1`–`M5`) | Capacity/non-negativity across all `subscribe()` branches, slot conservation on grace reuse/eviction, `(subscribers == 0) ⇔ has_grace` biconditional, `decision == Full ⇔ (!in_pool ∧ active == max_t ∧ grace == 0)`, and drain-to-zero transition |
| `ts_framer.smt2` | `5` (`T1`–`T4`) | Exact 188-byte alignment for emitted chunks and `pending_out`, bounded carry (`< 188` synced, `< 376` unsynced), exact byte conservation (`carry_in + pending_in + input = emitted + pending_out + dropped + carry_out`), and clean `flush()` alignment |

Note: `ring_buffer.rs` computes `(seq % (capacity as u64)) as usize` so slot indexing matches the SMT unbounded-integer modulus even on 32-bit targets.

## Reproducing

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
