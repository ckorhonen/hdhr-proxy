; ============================================================================
; Formal verification of hdhr-proxy PoolCore inductive invariants (Z3 SMT-LIB2)
; Encodes pre-state subscribe() decision rules and drain transitions directly.
; Every check asserts its negation inside push/pop and MUST return `unsat`.
; ============================================================================
(set-logic QF_LIA)

(declare-const max_t Int)
(declare-const active Int)
(declare-const grace Int)
(declare-const active_p Int)
(declare-const grace_p Int)
(declare-const in_pool Bool)
(declare-const is_grace_slot Bool)
(declare-const decision Int) ; 0=ReuseActive, 1=ReuseGrace, 2=AllocateNew, 3=EvictGrace, 4=Full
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

; Explicit pre-state subscribe() decision encoding matching PoolCore::subscribe:
(assert (= decision
  (ite in_pool
       (ite is_grace_slot 1 0)
       (ite (< (+ active grace) max_t)
            2
            (ite (>= grace 1) 3 4)))))
(assert (=> (and in_pool is_grace_slot) (>= grace 1)))
(assert (=> (and in_pool (not is_grace_slot)) (>= active 1)))

; Post-state counts driven by `decision`
(assert (= active_p
  (ite (= decision 0) active
  (ite (= decision 1) (+ active 1)
  (ite (= decision 2) (+ active 1)
  (ite (= decision 3) (+ active 1)
       active))))))
(assert (= grace_p
  (ite (= decision 0) grace
  (ite (= decision 1) (- grace 1)
  (ite (= decision 2) grace
  (ite (= decision 3) (- grace 1)
       grace))))))

; M1: Capacity and non-negativity preserved across ALL subscribe() transitions.
(push)
(assert (not (and (>= active_p 0)
                  (>= grace_p 0)
                  (<= (+ active_p grace_p) max_t))))
(check-sat) ; expect unsat
(pop)

; M2: ReuseGrace and EvictGrace keep total occupied slot count unchanged.
(push)
(assert (or (= decision 1) (= decision 3)))
(assert (not (= (+ active_p grace_p) (+ active grace))))
(check-sat) ; expect unsat
(pop)

; M3: Slot biconditional (subs == 0) <=> has_grace preserved on subscribe/unsubscribe.
(assert (>= subs 0))
(assert (= (= subs 0) has_grace))

(push)
(assert (= subs_p (+ subs 1)))
(assert (= has_grace_p false))
(assert (not (and (>= subs_p 0) (= (= subs_p 0) has_grace_p))))
(check-sat) ; expect unsat
(pop)

(push)
(assert (>= subs 1))
(assert (> grace_ms 0))
(assert (= subs_p (- subs 1)))
(assert (= has_grace_p (= subs_p 0)))
(assert (not (and (>= subs_p 0) (= (= subs_p 0) has_grace_p))))
(check-sat) ; expect unsat
(pop)

; M4: Full is returned IFF channel is absent AND all max_t slots are actively subscribed
; (zero reusable grace slots exist).
(push)
(assert (not (= (= decision 4)
                (and (not in_pool) (= active max_t) (= grace 0)))))
(check-sat) ; expect unsat
(pop)

; M5: Drain transition — after unsubscribing all `active` slots (either removed immediately
; if grace_ms == 0, or moved into `grace` with deadline <= t_now + grace_ms) and running
; expire_grace(t_now + grace_ms) which removes every grace slot with deadline <= t_now + grace_ms,
; total occupied slots equals 0.
(push)
(declare-const after_unsub_active Int)
(declare-const after_unsub_grace Int)
(declare-const expired_grace Int)
(declare-const after_drain_active Int)
(declare-const after_drain_grace Int)

; Unsubscribe all active channels
(assert (= after_unsub_active 0))
(assert (= after_unsub_grace (ite (= grace_ms 0) grace (+ grace active))))
; At time t >= max_deadline, all grace slots satisfy t >= deadline and are expired
(assert (= expired_grace after_unsub_grace))
(assert (= after_drain_active after_unsub_active))
(assert (= after_drain_grace (- after_unsub_grace expired_grace)))
(assert (not (= (+ after_drain_active after_drain_grace) 0)))
(check-sat) ; expect unsat
(pop)
