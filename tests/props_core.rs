//! Oracle, G1 (acyclicity) and G2 (determinism).

mod common;

use common::*;
use proptest::prelude::*;
use topofold::*;

proptest! {
    /// Oracle: after every commit, incremental aggregates equal a full
    /// recomputation from scratch.
    #[test]
    fn oracle_incremental_equals_full_recompute(
        seeds in proptest::collection::vec(arb_seed(), 1..40)
    ) {
        let dag = Dag::<Part>::new();
        for (i, seed) in seeds.iter().enumerate() {
            let v = dag.snapshot().version();
            let _ = dag.commit(Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: vec![to_op(seed)],
            });
            assert_matches_oracle(&dag.snapshot());
        }
    }

    /// G1: no committed state contains a cycle. A cycle would make Kahn's
    /// order shorter than the node count.
    #[test]
    fn g1_committed_state_is_always_acyclic(
        seeds in proptest::collection::vec(arb_seed(), 1..40)
    ) {
        let dag = Dag::<Part>::new();
        for (i, seed) in seeds.iter().enumerate() {
            let v = dag.snapshot().version();
            let _ = dag.commit(Command {
                id: CommandId(i as u128),
                expected_version: v,
                ops: vec![to_op(seed)],
            });
            let s = dag.snapshot();
            prop_assert_eq!(s.topo_iter().count(), s.len());
        }
    }

    /// G2: the same command sequence always produces the same state.
    #[test]
    fn g2_same_sequence_same_state(
        seeds in proptest::collection::vec(arb_seed(), 1..40)
    ) {
        let a = Dag::<Part>::new();
        let b = Dag::<Part>::new();
        drive(&a, &seeds, 0);
        drive(&b, &seeds, 0);
        assert_same_state(&a.snapshot(), &b.snapshot());
    }
}
