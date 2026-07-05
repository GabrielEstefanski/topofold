//! Feature flags with dependencies as one instance of the generic fold:
//! a flag is effectively on only when it is enabled and every dependency
//! is effectively on.

use topofold::*;

#[derive(Clone)]
struct Flag {
    enabled: bool,
}

impl Node for Flag {
    /// Dependency edges carry no data.
    type Edge = ();
    /// Whether the flag is effectively on.
    type Agg = bool;

    fn fold(&self, children: &[(&(), &bool)]) -> bool {
        self.enabled && children.iter().all(|(_, on)| **on)
    }
}

fn main() {
    let dag = Dag::new();
    let (checkout_v2, payments_api, new_ui, design_tokens) =
        (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

    dag.commit(Command {
        id: CommandId(1),
        expected_version: Version(0),
        ops: vec![
            Op::AddNode {
                id: checkout_v2,
                payload: Flag { enabled: true },
            },
            Op::AddNode {
                id: payments_api,
                payload: Flag { enabled: true },
            },
            Op::AddNode {
                id: new_ui,
                payload: Flag { enabled: true },
            },
            Op::AddNode {
                id: design_tokens,
                payload: Flag { enabled: true },
            },
            Op::AddEdge {
                parent: checkout_v2,
                child: payments_api,
                edge: (),
            },
            Op::AddEdge {
                parent: checkout_v2,
                child: new_ui,
                edge: (),
            },
            Op::AddEdge {
                parent: new_ui,
                child: design_tokens,
                edge: (),
            },
        ],
    })
    .expect("initial flag commit");

    let s = dag.snapshot();
    println!(
        "checkout_v2 effective: {}",
        s.agg(checkout_v2).expect("checkout_v2 exists")
    );

    // A dependency deep in the tree flips off: one commit, and checkout_v2
    // already reflects it.
    let receipt = dag
        .commit(Command {
            id: CommandId(2),
            expected_version: s.version(),
            ops: vec![Op::UpdatePayload {
                id: design_tokens,
                payload: Flag { enabled: false },
            }],
        })
        .expect("design_tokens disable");

    let s = dag.snapshot();
    println!(
        "after disabling design_tokens ({} folds): checkout_v2 effective = {}",
        receipt.recomputed,
        s.agg(checkout_v2).expect("checkout_v2 exists")
    );

    // A commit built against the version before the disable above is stale
    // the moment it lands, even though its ops are otherwise valid.
    match dag.commit(Command {
        id: CommandId(3),
        expected_version: Version(1),
        ops: vec![Op::UpdatePayload {
            id: payments_api,
            payload: Flag { enabled: false },
        }],
    }) {
        Ok(_) => panic!("expected a stale commit to conflict"),
        Err(CommitError::Conflict { current }) => {
            println!("conflict detected: stale commit rejected, current version is {current:?}");
        }
        Err(e) => panic!("unexpected error: {e:?}"),
    }
}
