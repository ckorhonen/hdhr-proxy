; ============================================================================
; Formal verification of hdhr-proxy TsFramer invariants (Z3 SMT-LIB2)
; Models packet extraction independently of final sync state (so a call may
; emit valid packets AND lose sync on trailing garbage), derives unsynced carry
; bounds from the actual trimming expression, and proves exact byte conservation.
; Every check asserts its negation and MUST return `unsat`.
; ============================================================================
(set-logic QF_NIA)

(declare-const TS Int)
(declare-const chunk_pkts Int)
(declare-const chunk_bytes Int)
(declare-const carry_in Int)
(declare-const pending_in_pkts Int)
(declare-const pending_in Int)
(declare-const input_len Int)
(declare-const total Int)
(declare-const loop_dropped Int)
(declare-const complete_in_pkts Int)
(declare-const raw_carry Int)
(declare-const trim_dropped Int)
(declare-const total_dropped Int)
(declare-const total_pending_pkts Int)
(declare-const emitted_chunks Int)
(declare-const emitted_pkts Int)
(declare-const emitted_bytes Int)
(declare-const pending_out_pkts Int)
(declare-const pending_out Int)
(declare-const carry_out Int)
(declare-const synced Bool)

(assert (= TS 188))
(assert (>= chunk_pkts 1))
(assert (= chunk_bytes (* chunk_pkts TS)))
(assert (>= carry_in 0))
(assert (>= pending_in_pkts 0))
(assert (= pending_in (* pending_in_pkts TS)))
(assert (>= input_len 0))
(assert (= total (+ carry_in input_len)))

; Framing loop partitions `total` into extracted complete packets, loop-dropped bytes,
; and post-loop `raw_carry` regardless of whether sync was subsequently lost.
(assert (>= complete_in_pkts 0))
(assert (>= loop_dropped 0))
(assert (>= raw_carry 0))
(assert (= total (+ (* complete_in_pkts TS) loop_dropped raw_carry)))

; Post-loop carry trimming rule matching TsFramer::push:
; - when synced: the while loop ran until raw_carry < TS, and trim_dropped = 0
; - when unsynced: trim_dropped = max(0, raw_carry - (2*TS - 1))
(assert (=> synced (and (< raw_carry TS) (= trim_dropped 0))))
(assert (=> (not synced)
            (= trim_dropped (ite (>= raw_carry (* 2 TS))
                                 (- raw_carry (- (* 2 TS) 1))
                                 0))))
(assert (= carry_out (- raw_carry trim_dropped)))
(assert (= total_dropped (+ loop_dropped trim_dropped)))

; Chunking in packet units (Euclidean decomposition over chunk_pkts >= 1):
(assert (= total_pending_pkts (+ pending_in_pkts complete_in_pkts)))
(assert (>= emitted_chunks 0))
(assert (>= pending_out_pkts 0))
(assert (< pending_out_pkts chunk_pkts))
(assert (= emitted_pkts (* emitted_chunks chunk_pkts)))
(assert (= total_pending_pkts (+ emitted_pkts pending_out_pkts)))
(assert (= emitted_bytes (* emitted_pkts TS)))
(assert (= pending_out (* pending_out_pkts TS)))

; T1: Both emitted_bytes and pending_out remain exact multiples of 188 bytes,
; and pending_out is strictly less than chunk_bytes.
(push)
(assert (not (and (= (mod emitted_bytes TS) 0)
                  (= (mod pending_out TS) 0)
                  (>= pending_out 0)
                  (< pending_out chunk_bytes))))
(check-sat) ; expect unsat
(pop)

; T2a: When synced, carry_out is strictly less than 188 bytes.
(push)
(assert synced)
(assert (not (and (>= carry_out 0) (< carry_out TS))))
(check-sat) ; expect unsat
(pop)

; T2b: Derived (not assumed) from trim_dropped: when unsynced, carry_out is in [0, 376).
(push)
(assert (not synced))
(assert (not (and (>= carry_out 0) (< carry_out (* 2 TS)))))
(check-sat) ; expect unsat
(pop)

; T3: Exact byte conservation covering synced, unsynced, and emit-then-lose-sync transitions:
; carry_in + pending_in + input_len == emitted_bytes + pending_out + total_dropped + carry_out.
(push)
(assert (not (= (+ carry_in pending_in input_len)
                (+ emitted_bytes pending_out total_dropped carry_out))))
(check-sat) ; expect unsat
(pop)

; T4: flush() drains pending_out into aligned emitted bytes with zero remainder.
(push)
(declare-const flushed_bytes Int)
(declare-const pending_after_flush Int)
(assert (= flushed_bytes pending_out))
(assert (= pending_after_flush 0))
(assert (not (and (= (mod flushed_bytes TS) 0)
                  (= (+ flushed_bytes pending_after_flush) pending_out))))
(check-sat) ; expect unsat
(pop)
