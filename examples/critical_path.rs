//! Pipeline critical path as one instance of the generic fold: a task's
//! completion time is its own duration plus the slowest dependency chain.

use topofold::*;

#[derive(Clone)]
struct Task {
    minutes: u64,
}

impl Node for Task {
    /// Prerequisite edges carry no data.
    type Edge = ();
    /// Minutes until this task can be done, dependencies included.
    type Agg = u64;

    fn fold(&self, children: &[(&(), &u64)]) -> u64 {
        self.minutes + children.iter().map(|(_, t)| **t).max().unwrap_or(0)
    }
}

fn main() {
    let dag = Dag::new();
    let (deploy, integration_tests, package, compile) =
        (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

    dag.commit(Command {
        id: CommandId(1),
        expected_version: Version(0),
        ops: vec![
            Op::AddNode {
                id: deploy,
                payload: Task { minutes: 5 },
            },
            Op::AddNode {
                id: integration_tests,
                payload: Task { minutes: 20 },
            },
            Op::AddNode {
                id: package,
                payload: Task { minutes: 8 },
            },
            Op::AddNode {
                id: compile,
                payload: Task { minutes: 10 },
            },
            Op::AddEdge {
                parent: deploy,
                child: integration_tests,
                edge: (),
            },
            Op::AddEdge {
                parent: deploy,
                child: package,
                edge: (),
            },
            Op::AddEdge {
                parent: integration_tests,
                child: compile,
                edge: (),
            },
            Op::AddEdge {
                parent: package,
                child: compile,
                edge: (),
            },
        ],
    })
    .expect("initial pipeline commit");

    let s = dag.snapshot();
    println!(
        "deploy completes at {} minutes",
        s.agg(deploy).expect("deploy exists")
    );

    // Integration tests get faster: one commit, and deploy's critical path
    // is already consistent.
    let receipt = dag
        .commit(Command {
            id: CommandId(2),
            expected_version: s.version(),
            ops: vec![Op::UpdatePayload {
                id: integration_tests,
                payload: Task { minutes: 12 },
            }],
        })
        .expect("integration_tests speedup");

    let s = dag.snapshot();
    println!(
        "after the speedup ({} folds): deploy completes at {} minutes",
        receipt.recomputed,
        s.agg(deploy).expect("deploy exists")
    );
}
