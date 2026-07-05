//! G7: independent command groups converge regardless of interleaving,
//! with conflicts resolved by the documented retry pattern (same
//! CommandId, refreshed expected_version).

mod common;

use common::*;
use proptest::prelude::*;
use topofold::*;

/// First attempt deliberately uses a stale version so the Conflict/retry
/// path is exercised; retries keep the same CommandId. Bounded so a
/// regression that keeps conflicting fails loudly instead of hanging CI.
fn submit_retrying(dag: &Dag<Part>, id: CommandId, op: Op<Part>) {
    let stale = Version(dag.snapshot().version().0.saturating_sub(1));
    let mut result = dag.commit(Command {
        id,
        expected_version: stale,
        ops: vec![op.clone()],
    });
    for _ in 0..8 {
        match result {
            Err(CommitError::Conflict { current }) => {
                result = dag.commit(Command {
                    id,
                    expected_version: current,
                    ops: vec![op.clone()],
                });
            }
            _ => return,
        }
    }
    panic!("commit {id:?} still conflicting after 8 retries");
}

/// Interleaves group A and group B alternately, in the given group order.
fn run_interleaved(a: &[OpSeed], b: &[OpSeed], a_first: bool) -> Dag<Part> {
    let dag = Dag::<Part>::new();
    let ops_a: Vec<(CommandId, Op<Part>)> = a
        .iter()
        .enumerate()
        .map(|(i, s)| (CommandId(1_000 + i as u128), to_op(s)))
        .collect();
    let ops_b: Vec<(CommandId, Op<Part>)> = b
        .iter()
        .enumerate()
        .map(|(i, s)| (CommandId(2_000 + i as u128), to_op(s)))
        .collect();

    let (first, second) = if a_first {
        (&ops_a, &ops_b)
    } else {
        (&ops_b, &ops_a)
    };
    let mut fi = first.iter();
    let mut si = second.iter();
    loop {
        match (fi.next(), si.next()) {
            (None, None) => break,
            (f, s) => {
                if let Some((id, op)) = f {
                    submit_retrying(&dag, *id, op.clone());
                }
                if let Some((id, op)) = s {
                    submit_retrying(&dag, *id, op.clone());
                }
            }
        }
    }
    dag
}

proptest! {
    /// G7: two independent groups (disjoint id partitions, so no op in one
    /// can change the outcome of the other) reach the same final state in
    /// either interleaving order.
    #[test]
    fn g7_independent_groups_converge(
        a in proptest::collection::vec(arb_seed_in(0, 4), 1..15),
        b in proptest::collection::vec(arb_seed_in(4, 8), 1..15),
    ) {
        let ab = run_interleaved(&a, &b, true);
        let ba = run_interleaved(&a, &b, false);
        assert_same_state(&ab.snapshot(), &ba.snapshot());
        assert_matches_oracle(&ab.snapshot());
    }
}
