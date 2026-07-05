//! Full-recompute oracle comparison, acyclicity, and determinism of
//! committed state.

mod common;

use common::*;
use proptest::prelude::*;
use topofold::*;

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
}
