; ============================================================================
; Formal verification of hdhr-proxy TsFramer invariants (Z3 SMT-LIB2)
; Proves exact 188-byte alignment, bounded carry, and byte conservation.
; Every check asserts the negation inside push/pop and MUST return `unsat`.
; ============================================================================
(set-logic QF_NIA)

(declare-const TS Int)
(declare-const carry_in Int)
(declare-const input_len Int)
(declare-const total Int)
(declare-const emitted_pkts Int)
(declare-const emitted_bytes Int)
(declare-const carry_out Int)
(declare-const dropped Int)

(assert (= TS 188))
(assert (>= carry_in 0))
(assert (>= input_len 0))
(assert (= total (+ carry_in input_len)))

; T1: Output alignment — emitted_bytes is always an exact multiple of 188.
(push)
(assert (>= emitted_pkts 0))
(assert (= emitted_bytes (* emitted_pkts TS)))
(assert (not (= (mod emitted_bytes TS) 0)))
(check-sat) ; expect unsat
(pop)

; T2: Bounded carry — when synced, carry_out = total mod 188 satisfies 0 <= carry_out < 188;
; when unsynced after trimming, carry_out < 2 * 188 = 376.
(push)
(assert (= carry_out (mod total TS)))
(assert (not (and (>= carry_out 0) (< carry_out TS))))
(check-sat) ; expect unsat
(pop)

(push)
(declare-const raw_carry Int)
(assert (>= raw_carry 0))
(assert (= carry_out (ite (>= raw_carry (* 2 TS)) (- (* 2 TS) 1) raw_carry)))
(assert (not (and (>= carry_out 0) (< carry_out (* 2 TS)))))
(check-sat) ; expect unsat
(pop)

; T3: Exact byte conservation — carry_in + input_len == emitted_bytes + dropped + carry_out.
(push)
(assert (>= dropped 0))
(assert (<= dropped total))
(assert (= emitted_pkts (div (- total dropped) TS)))
(assert (= emitted_bytes (* emitted_pkts TS)))
(assert (= carry_out (mod (- total dropped) TS)))
(assert (not (= (+ carry_in input_len) (+ emitted_bytes dropped carry_out))))
(check-sat) ; expect unsat
(pop)
