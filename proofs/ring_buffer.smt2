; ============================================================================
; Formal verification of hdhr-proxy RingBuffer invariants (Z3 SMT-LIB2)
; Every theorem asserts the negation of the invariant inside push/pop and MUST
; return `unsat`.
; ============================================================================
(set-logic QF_NIA)

(declare-const cap Int)
(declare-const w Int)
(declare-const r Int)
(declare-const prebuf Int)
(declare-const oldest Int)
(declare-const r_next Int)
(declare-const w_next Int)
(declare-const seq Int)

; Base domain constraints
(assert (>= cap 4))
(assert (>= w 0))
(assert (>= r 0))
(assert (>= prebuf 0))
(assert (<= prebuf cap))

; oldest = max(0, w - cap)
(assert (= oldest (ite (>= w cap) (- w cap) 0)))

; P1: Slot index bounds — (mod seq cap) is always in [0, cap)
(push)
(assert (>= seq 0))
(assert (not (and (>= (mod seq cap) 0) (< (mod seq cap) cap))))
(check-sat) ; expect unsat
(pop)

; P2: Non-overwrite safety window — if two distinct sequences s1 != s2 both lie
; inside the live window [oldest, w), they map to DISTINCT ring slots.
(push)
(declare-const s1 Int)
(declare-const s2 Int)
(assert (>= s1 oldest))
(assert (< s1 w))
(assert (>= s2 oldest))
(assert (< s2 w))
(assert (not (= s1 s2)))
(assert (= (mod s1 cap) (mod s2 cap)))
(check-sat) ; expect unsat
(pop)

; P3: Exact overrun detection — if r < oldest, then w - r > cap (data overwritten).
(push)
(assert (< r oldest))
(assert (not (> (- w r) cap)))
(check-sat) ; expect unsat
(pop)

; P4: Resync safety — after overrun recovery using back = max(1, prebuf) <= cap,
; r_next = max(oldest, max(0, w - back)) lies strictly in [oldest, w) when w > 0.
(push)
(declare-const back Int)
(declare-const target Int)
(assert (> w 0))
(assert (= back (ite (>= prebuf 1) prebuf 1)))
(assert (= target (ite (>= w back) (- w back) 0)))
(assert (= r_next (ite (>= target oldest) target oldest)))
(assert (not (and (>= r_next oldest) (< r_next w) (>= r_next 0))))
(check-sat) ; expect unsat
(pop)

; P5: Sequence monotonicity — push strictly advances w, and reading advances r
; without overshooting w.
(push)
(assert (= w_next (+ w 1)))
(assert (< r w))
(assert (>= r oldest))
(assert (= r_next (+ r 1)))
(assert (not (and (> w_next w) (<= r_next w) (> r_next r))))
(check-sat) ; expect unsat
(pop)
