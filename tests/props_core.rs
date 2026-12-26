//! Full-recompute oracle comparison, acyclicity, and determinism of
//! committed state.

mod common;

use common::*;
use proptest::prelude::*;
use topofold::*;

fn arb_link_or_unlink(nodes: u64) -> impl Strategy<Value = OpSeed> {
    let pair = move || (0..nodes, 0..nodes);
    prop_oneof![
        6 => pair().prop_map(|(a, b)| OpSeed::Link { parent: a.min(b), child: a.max(b), mult: 1 }),
        1 => pair().prop_map(|(parent, child)| OpSeed::Link { parent, child, mult: 1 }),
        2 => pair().prop_map(|(a, b)| OpSeed::Unlink { parent: a.min(b), child: a.max(b) }),
    ]
}

proptest! {
    /// Oracle: after every commit, incremental aggregates equal a full
    /// recomputation from scratch.
    #[test]
    fn oracle_incremental_equals_full_recompute(
        cmds in arb_command_seeds()
    ) {
        let dag = Dag::<Part>::new();
        for (i, seeds) in cmds.iter().enumerate() {
            let v = dag.snapshot().version();
            let _ = dag.commit(Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: to_ops(seeds),
            });
            assert_matches_oracle(&dag.snapshot());
        }
    }

    /// No committed state contains a cycle: a cycle would make Kahn's
    /// order shorter than the node count.
    #[test]
    fn g1_committed_state_is_always_acyclic(
        cmds in arb_command_seeds()
    ) {
        let dag = Dag::<Part>::new();
        for (i, seeds) in cmds.iter().enumerate() {
            let v = dag.snapshot().version();
            let _ = dag.commit(Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: to_ops(seeds),
            });
            let s = dag.snapshot();
            prop_assert_eq!(s.topo_iter().count(), s.len());
        }
    }

    /// The same command sequence always produces the same state.
    #[test]
    fn g2_same_sequence_same_state(
        cmds in arb_command_seeds()
    ) {
        let a = Dag::<Part>::new();
        let b = Dag::<Part>::new();
        drive(&a, &cmds, 0);
        drive(&b, &cmds, 0);
        assert_same_state(&a.snapshot(), &b.snapshot());
    }

    /// A batch gives the same first error, or the same state, as its ops
    /// committed one at a time.
    #[test]
    fn a_batch_equals_its_ops_one_by_one(
        links in proptest::collection::vec(arb_link_or_unlink(6), 1..40),
        stray in proptest::option::of((0usize..40, arb_seed_in(0, 7))),
    ) {
        let mut seeds: Vec<OpSeed> = (0..6).map(|id| OpSeed::Add { id, cost: 1 }).collect();
        let mut edges = std::collections::BTreeSet::new();
        seeds.extend(links.into_iter().filter(|seed| match *seed {
            OpSeed::Link { parent, child, .. } => edges.insert((parent, child)),
            OpSeed::Unlink { parent, child } => edges.remove(&(parent, child)),
            _ => true,
        }));
        if let Some((at, seed)) = stray {
            seeds.insert(at.min(seeds.len()), seed);
        }
        let single = Dag::<Part>::new();
        let one_by_one = seeds.iter().enumerate().try_for_each(|(i, seed)| {
            single.commit(Command {
                id: CommandId(i as u128),
                expected_version: Version(i as u64),
                ops: vec![to_op(seed)],
            }).map(|_| ())
        });
        let batch = Dag::<Part>::new();
        let at_once = batch.commit(Command {
            id: CommandId(0),
            expected_version: Version(0),
            ops: to_ops(&seeds),
        }).map(|_| ());
        prop_assert_eq!(&at_once, &one_by_one);
        if at_once.is_ok() {
            assert_same_state(&batch.snapshot(), &single.snapshot());
        }
    }
}
