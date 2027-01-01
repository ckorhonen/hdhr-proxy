//! Exhaustive explicit-state BFS model checker over the real `PoolCore` state machine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use hdhr_proxy::mux::{PoolCore, SubscribeDecision, UnsubscribeDecision};

const MAX_TUNERS: usize = 2;
const CHANNELS: [&str; 3] = ["2.1", "4.1", "7.1"];
const MAX_SUBS_PER_CHANNEL: usize = 3;
const GRACE_MS: u64 = 2;
const MAX_TIME: u64 = 6;

/// Canonical state key ignoring monotonic generation numbers (which only grow)
/// while checking exact generation uniqueness via `PoolCore::check_invariants()`.
type CanonState = (u64, BTreeMap<String, (usize, Option<u64>)>);

fn canonicalize(now_ms: u64, core: &PoolCore) -> CanonState {
    let map = core
        .slots()
        .iter()
        .map(|(ch, s)| (ch.clone(), (s.subscribers, s.grace_deadline_ms)))
        .collect();
    (now_ms, map)
}

#[test]
fn exhaustive_bfs_pool_core_invariants_and_liveness() {
    let init = PoolCore::new(MAX_TUNERS);
    init.check_invariants().unwrap();

    let mut visited: BTreeSet<CanonState> = BTreeSet::new();
    let mut queue: VecDeque<(u64, PoolCore)> = VecDeque::new();
    let mut transitions: usize = 0;

    visited.insert(canonicalize(0, &init));
    queue.push_back((0, init));

    while let Some((now_ms, core)) = queue.pop_front() {
        core.check_invariants().expect("invariant must hold");

        // Verify liveness: from every reachable state, draining all subscribers and
        // advancing time past any grace deadline MUST empty the pool completely.
        {
            let mut drained = core.clone();
            let chs: Vec<String> = drained.slots().keys().cloned().collect();
            for ch in chs {
                while let Some(s) = drained.slots().get(&ch) {
                    if s.subscribers == 0 {
                        break;
                    }
                    drained.unsubscribe(&ch, now_ms, GRACE_MS);
                }
            }
            drained.expire_grace(now_ms.saturating_add(GRACE_MS));
            drained.check_invariants().unwrap();
            assert_eq!(
                drained.slot_count(),
                0,
                "liveness violated: pool did not drain to 0"
            );
        }

        // Action 1: subscribe on each channel (bounded per-channel subscribers).
        for ch in CHANNELS {
            let cur_subs = core.slots().get(ch).map(|s| s.subscribers).unwrap_or(0);
            if cur_subs >= MAX_SUBS_PER_CHANNEL {
                continue;
            }
            let mut next = core.clone();
            let dec = next.subscribe(ch, now_ms);
            transitions += 1;
            next.check_invariants().unwrap();

            // M4: Full may only happen when active_count == MAX_TUNERS (zero grace slots).
            if dec == SubscribeDecision::Full {
                assert_eq!(core.active_count(), MAX_TUNERS);
                assert_eq!(core.grace_count(), 0);
            }
            // If a grace slot existed on a full pool, it must have been reused or evicted.
            if core.slot_count() == MAX_TUNERS && core.grace_count() > 0 {
                assert_ne!(dec, SubscribeDecision::Full);
            }

            let key = canonicalize(now_ms, &next);
            if visited.insert(key) {
                queue.push_back((now_ms, next));
            }
        }

        // Action 2: unsubscribe on each active channel.
        for ch in CHANNELS {
            let cur_subs = core.slots().get(ch).map(|s| s.subscribers).unwrap_or(0);
            if cur_subs == 0 {
                continue;
            }
            let mut next = core.clone();
            let dec = next.unsubscribe(ch, now_ms, GRACE_MS);
            transitions += 1;
            next.check_invariants().unwrap();
            assert_ne!(dec, UnsubscribeDecision::NotFound);
            let key = canonicalize(now_ms, &next);
            if visited.insert(key) {
                queue.push_back((now_ms, next));
            }
        }

        // Action 3: advance clock & expire grace slots.
        if now_ms < MAX_TIME {
            let mut next = core.clone();
            let next_t = now_ms + 1;
            next.expire_grace(next_t);
            transitions += 1;
            next.check_invariants().unwrap();
            let key = canonicalize(next_t, &next);
            if visited.insert(key) {
                queue.push_back((next_t, next));
            }
        }

        // Action 4: simulate upstream failure on each occupied slot, AND verify stale-generation
        // safety both while occupied and after removal + reallocation of the same channel.
        let occupied: Vec<(String, u64)> = core
            .slots()
            .iter()
            .map(|(ch, s)| (ch.clone(), s.generation))
            .collect();
        for (ch, gen) in occupied {
            // (a) Stale generation while channel is STILL occupied must be a strict no-op.
            let mut stale_live = core.clone();
            assert!(!stale_live.upstream_failed(&ch, gen.wrapping_add(1)));
            assert_eq!(
                stale_live, core,
                "stale upstream_failed mutated an occupied slot"
            );

            // (b) Current generation removes the slot.
            let mut next = core.clone();
            assert!(next.upstream_failed(&ch, gen));
            transitions += 1;
            next.check_invariants().unwrap();

            // (c) Reallocating the same channel assigns a fresh generation; delayed failure
            // from the original generation must leave the new slot completely intact.
            let mut realloc = next.clone();
            if let SubscribeDecision::AllocateNew { generation: gen2 }
            | SubscribeDecision::EvictGraceAndAllocate {
                generation: gen2, ..
            } = realloc.subscribe(&ch, now_ms)
            {
                assert_ne!(gen2, gen);
                let snapshot = realloc.clone();
                assert!(!realloc.upstream_failed(&ch, gen));
                assert_eq!(
                    realloc, snapshot,
                    "delayed stale failure disturbed reallocated slot"
                );
                realloc.check_invariants().unwrap();
            }

            let key = canonicalize(now_ms, &next);
            if visited.insert(key) {
                queue.push_back((now_ms, next));
            }
        }

        // Verify clear() always yields a valid empty pool.
        let mut cleared = core.clone();
        cleared.clear();
        cleared.check_invariants().unwrap();
        assert_eq!(cleared.slot_count(), 0);
    }

    println!(
        "BFS model check passed: {} unique reachable states, {} transitions verified",
        visited.len(),
        transitions
    );
    assert!(visited.len() > 500, "unexpectedly small state space");
}
