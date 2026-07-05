//! G3 (at-most-once folds), G4 (idempotent resubmission), G5 (conflicts
//! and invalid ops never touch state).

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use proptest::prelude::*;
use topofold::*;

/// `Part` variant that records every fold call in a shared log.
#[derive(Clone, Debug)]
struct CountingPart {
    id: u64,
    unit_cost: u64,
    log: Arc<Mutex<Vec<u64>>>,
}

impl Node for CountingPart {
    type Edge = u32;
    type Agg = u64;
    fn fold(&self, children: &[(&u32, &u64)]) -> u64 {
        self.log.lock().unwrap().push(self.id);
        self.unit_cost.saturating_add(
            children
                .iter()
                .map(|(m, a)| (**a).saturating_mul(u64::from(**m)))
                .fold(0u64, u64::saturating_add),
        )
    }
}

fn to_counting_op(seed: &OpSeed, log: &Arc<Mutex<Vec<u64>>>) -> Op<CountingPart> {
    match *seed {
        OpSeed::Add { id, cost } => Op::AddNode {
            id: NodeId(id),
            payload: CountingPart {
                id,
                unit_cost: cost,
                log: log.clone(),
            },
        },
        OpSeed::Remove { id } => Op::RemoveNode { id: NodeId(id) },
        OpSeed::Link {
            parent,
            child,
            mult,
        } => Op::AddEdge {
            parent: NodeId(parent),
            child: NodeId(child),
            edge: mult,
        },
        OpSeed::Unlink { parent, child } => Op::RemoveEdge {
            parent: NodeId(parent),
            child: NodeId(child),
        },
        OpSeed::Update { id, cost } => Op::UpdatePayload {
            id: NodeId(id),
            payload: CountingPart {
                id,
                unit_cost: cost,
                log: log.clone(),
            },
        },
    }
}

fn to_counting_ops(seeds: &[OpSeed], log: &Arc<Mutex<Vec<u64>>>) -> Vec<Op<CountingPart>> {
    seeds.iter().map(|s| to_counting_op(s, log)).collect()
}

proptest! {
    /// G3: per commit, each node folds at most once, the receipt's
    /// `recomputed` equals the real call count, and failed commits run
    /// zero folds — a rejected multi-op command asserting zero folds is
    /// exactly the strengthened G5/G3 point: partial application is never
    /// observable, even when only the last op in the batch fails.
    #[test]
    fn g3_fold_at_most_once_per_commit(
        cmds in arb_command_seeds()
    ) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let dag = Dag::<CountingPart>::new();
        for (i, seeds) in cmds.iter().enumerate() {
            let v = dag.snapshot().version();
            let result = dag.commit(Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: to_counting_ops(seeds, &log),
            });
            let calls: Vec<u64> = std::mem::take(&mut *log.lock().unwrap());
            match result {
                Ok(receipt) => {
                    prop_assert_eq!(calls.len(), receipt.recomputed);
                    let unique: std::collections::BTreeSet<_> = calls.iter().collect();
                    prop_assert_eq!(unique.len(), calls.len(), "a node folded twice");
                }
                Err(_) => prop_assert!(calls.is_empty(), "rejected commit ran folds"),
            }
        }
    }

    /// G4: immediately resubmitting every applied command (same id, same
    /// expected_version) yields the original receipt flagged as
    /// deduplicated, and the final state matches a clean run.
    #[test]
    fn g4_resubmission_is_idempotent(
        cmds in arb_command_seeds()
    ) {
        let clean = Dag::<Part>::new();
        drive(&clean, &cmds, 0);

        let noisy = Dag::<Part>::new();
        for (i, seeds) in cmds.iter().enumerate() {
            let v = noisy.snapshot().version();
            let make = || Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: to_ops(seeds),
            };
            let first = noisy.commit(make());
            let second = noisy.commit(make());
            if let Ok(r1) = &first {
                let r2 = second.unwrap();
                prop_assert!(r2.deduplicated);
                prop_assert_eq!((r2.version, r2.recomputed), (r1.version, r1.recomputed));
            }
        }
        assert_same_state(&clean.snapshot(), &noisy.snapshot());
    }

    /// G5: a conflicting or invalid commit returns the untouched snapshot,
    /// proven by pointer identity.
    #[test]
    fn g5_rejected_commits_leave_state_untouched(
        cmds in arb_command_seeds()
    ) {
        let dag = Dag::<Part>::new();
        drive(&dag, &cmds, 0);
        let before = dag.snapshot();

        let stale = dag.commit(Command {
            id: CommandId(1_000_000),
            expected_version: Version(before.version().0 + 1),
            ops: to_ops(&cmds[0]),
        });
        prop_assert_eq!(stale, Err(CommitError::Conflict { current: before.version() }));
        prop_assert!(Arc::ptr_eq(&before, &dag.snapshot()));

        let invalid = dag.commit(Command {
            id: CommandId(1_000_001),
            expected_version: before.version(),
            ops: vec![Op::RemoveNode { id: NodeId(99) }],
        });
        prop_assert_eq!(invalid, Err(CommitError::UnknownNode(NodeId(99))));
        prop_assert!(Arc::ptr_eq(&before, &dag.snapshot()));
    }
}
