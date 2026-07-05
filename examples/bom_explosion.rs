//! Multi-level BOM explosion as one instance of the generic fold: the
//! aggregate of a node is the total quantity of each leaf part needed to
//! build one unit of it.

use std::collections::BTreeMap;

use topofold::*;

#[derive(Clone)]
struct Part(&'static str);

impl Node for Part {
    /// Quantity of the child needed per unit of the parent.
    type Edge = u32;
    /// Leaf part name -> total quantity per unit of this node.
    type Agg = BTreeMap<&'static str, u64>;

    fn fold(&self, children: &[(&u32, &Self::Agg)]) -> Self::Agg {
        if children.is_empty() {
            return BTreeMap::from([(self.0, 1)]);
        }
        let mut total = BTreeMap::new();
        for (mult, child) in children {
            for (part, qty) in *child {
                *total.entry(*part).or_insert(0) += u64::from(**mult) * qty;
            }
        }
        total
    }
}

fn main() {
    let dag = Dag::new();
    let (bike, wheel, frame, spoke, rim) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));

    dag.commit(Command {
        id: CommandId(1),
        expected_version: Version(0),
        ops: vec![
            Op::AddNode {
                id: bike,
                payload: Part("bike"),
            },
            Op::AddNode {
                id: wheel,
                payload: Part("wheel"),
            },
            Op::AddNode {
                id: frame,
                payload: Part("frame"),
            },
            Op::AddNode {
                id: spoke,
                payload: Part("spoke"),
            },
            Op::AddNode {
                id: rim,
                payload: Part("rim"),
            },
            Op::AddEdge {
                parent: bike,
                child: wheel,
                edge: 2,
            },
            Op::AddEdge {
                parent: bike,
                child: frame,
                edge: 1,
            },
            Op::AddEdge {
                parent: wheel,
                child: spoke,
                edge: 32,
            },
            Op::AddEdge {
                parent: wheel,
                child: rim,
                edge: 1,
            },
        ],
    })
    .expect("initial BOM commit");

    let s = dag.snapshot();
    println!(
        "one bike explodes into {:?}",
        s.agg(bike).expect("bike exists")
    );

    // A change deep in the tree: wheels now take 36 spokes. One commit,
    // and the rollup at the root is already consistent.
    let receipt = dag
        .commit(Command {
            id: CommandId(2),
            expected_version: s.version(),
            ops: vec![
                Op::RemoveEdge {
                    parent: wheel,
                    child: spoke,
                },
                Op::AddEdge {
                    parent: wheel,
                    child: spoke,
                    edge: 36,
                },
            ],
        })
        .expect("spoke count update");

    let s = dag.snapshot();
    println!(
        "after the change ({} folds): {:?}",
        receipt.recomputed,
        s.agg(bike).expect("bike exists")
    );
}
