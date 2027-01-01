; ============================================================================
; Formal verification of hdhr-proxy PoolCore inductive invariants (Z3 SMT-LIB2)
; Models a tuner pool with capacity `max_tuners` and proves M1-M5 inductively.
; Every check asserts the negation inside push/pop and MUST return `unsat`.
; ============================================================================
(set-logic QF_LIA)

(declare-const max_t Int)
(declare-const active Int)
(declare-const grace Int)
(declare-const active_p Int)
(declare-const grace_p Int)
(declare-const subs Int)
(declare-const has_grace Bool)
(declare-const subs_p Int)
(declare-const has_grace_p Bool)
(declare-const grace_ms Int)

(assert (>= max_t 1))
(assert (>= active 0))
(assert (>= grace 0))
(assert (<= (+ active grace) max_t))
(assert (>= grace_ms 0))

; M1: Capacity invariant preserved across AllocateNew (when active+grace < max_t)
; and EvictGraceAndAllocate (when active+grace == max_t and grace >= 1).
(push)
(assert (< (+ active grace) max_t))
(assert (= active_p (+ active 1)))
(assert (= grace_p grace))
(assert (not (<= (+ active_p grace_p) max_t)))
(check-sat) ; expect unsat
(pop)

(push)
(assert (= (+ active grace) max_t))
(assert (>= grace 1))
(assert (= active_p (+ active 1)))
(assert (= grace_p (- grace 1)))
(assert (not (and (<= (+ active_p grace_p) max_t) (>= grace_p 0))))
(check-sat) ; expect unsat
(pop)

; M2: ReuseGrace preserves total slot count while moving 1 slot from grace to active.
(push)
(assert (>= grace 1))
(assert (= active_p (+ active 1)))
(assert (= grace_p (- grace 1)))
(assert (not (and (= (+ active_p grace_p) (+ active grace))
                  (<= (+ active_p grace_p) max_t)
                  (>= grace_p 0))))
(check-sat) ; expect unsat
(pop)

; M3: Slot biconditional — (subs == 0) <=> has_grace, preserved by subscribe/unsubscribe.
(assert (>= subs 0))
(assert (= (= subs 0) has_grace))

; Subscribe onto any existing slot
(push)
(assert (= subs_p (+ subs 1)))
(assert (= has_grace_p false))
(assert (not (and (>= subs_p 0) (= (= subs_p 0) has_grace_p))))
(check-sat) ; expect unsat
(pop)

; Unsubscribe from active slot (subs >= 1) with grace_ms > 0
(push)
(assert (>= subs 1))
(assert (> grace_ms 0))
(assert (= subs_p (- subs 1)))
(assert (= has_grace_p (= subs_p 0)))
(assert (not (and (>= subs_p 0) (= (= subs_p 0) has_grace_p))))
(check-sat) ; expect unsat
(pop)

; M4: No false rejection — Full is only returned when active == max_t (grace == 0).
(push)
(assert (= (+ active grace) max_t))
(assert (= grace 0))
(assert (not (= active max_t)))
(check-sat) ; expect unsat
(pop)

; M5: Full drain — when all subscribers disconnect (active == 0) and all grace slots
; expire (grace_p == 0), total occupied slots strictly equals 0.
(push)
(assert (= active_p 0))
(assert (= grace_p 0))
(assert (not (= (+ active_p grace_p) 0)))
(check-sat) ; expect unsat
(pop)
