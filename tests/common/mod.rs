//! Shared generators and oracles for the property suites.

// Each property binary compiles this module and uses only part of it.
#![allow(dead_code)]

use proptest::prelude::*;
use topofold::*;

#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Part {
    pub unit_cost: u64,
}

impl Node for Part {
    type Edge = u32;
    type Agg = u64;
    fn fold(&self, children: &[(&u32, &u64)]) -> u64 {
        // Saturating arithmetic keeps generated deep graphs deterministic
        // without overflow panics.
        self.unit_cost.saturating_add(
            children
                .iter()
                .map(|(m, a)| (**a).saturating_mul(u64::from(**m)))
                .fold(0u64, u64::saturating_add),
        )
    }
}

#[derive(Clone, Debug)]
pub enum OpSeed {
    Add { id: u64, cost: u64 },
    Remove { id: u64 },
    Link { parent: u64, child: u64, mult: u32 },
    Unlink { parent: u64, child: u64 },
    Update { id: u64, cost: u64 },
}

/// Seeds over the id range `lo..hi`. Invalid ops (duplicates, unknown
/// nodes, cycles) are intentionally generated: rejected commands must
/// leave no trace, and the properties assert exactly that.
///
/// Keep ranges small: `Part::fold` saturates, and near `u64::MAX` two
/// different miscomputations could clamp equal and blunt the oracle.
pub fn arb_seed_in(lo: u64, hi: u64) -> impl Strategy<Value = OpSeed> {
    prop_oneof![
        (lo..hi, 0..100u64).prop_map(|(id, cost)| OpSeed::Add { id, cost }),
        (lo..hi).prop_map(|id| OpSeed::Remove { id }),
        (lo..hi, lo..hi, 1..4u32).prop_map(|(parent, child, mult)| OpSeed::Link {
            parent,
            child,
            mult
        }),
        (lo..hi, lo..hi).prop_map(|(parent, child)| OpSeed::Unlink { parent, child }),
        (lo..hi, 0..100u64).prop_map(|(id, cost)| OpSeed::Update { id, cost }),
    ]
}

pub fn arb_seed() -> impl Strategy<Value = OpSeed> {
    arb_seed_in(0, 8)
}

/// Commands of 1..5 ops each, so partial application is observable when a
/// command is rejected mid-batch.
pub fn arb_command_seeds() -> impl Strategy<Value = Vec<Vec<OpSeed>>> {
    proptest::collection::vec(proptest::collection::vec(arb_seed(), 1..5), 1..25)
}

pub fn to_ops(seeds: &[OpSeed]) -> Vec<Op<Part>> {
    seeds.iter().map(to_op).collect()
}

pub fn to_op(seed: &OpSeed) -> Op<Part> {
    match *seed {
        OpSeed::Add { id, cost } => Op::AddNode {
            id: NodeId(id),
            payload: Part { unit_cost: cost },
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
            payload: Part { unit_cost: cost },
        },
    }
}

/// Submits one command per inner `Vec` at the current version. Rejections
/// are expected and ignored.
pub fn drive(dag: &Dag<Part>, commands: &[Vec<OpSeed>], id_base: u128) {
    for (i, seeds) in commands.iter().enumerate() {
        let v = dag.snapshot().version();
        let _ = dag.commit(Command {
            id: CommandId(id_base + i as u128),
            expected_version: v,
            ops: to_ops(seeds),
        });
    }
}

/// The oracle: recomputes every aggregate from scratch and compares.
pub fn assert_matches_oracle(s: &Snapshot<Part>) {
    let order: Vec<NodeId> = s.topo_iter().collect();
    let mut oracle = std::collections::BTreeMap::new();
    for &n in order.iter().rev() {
        let child_values: Vec<(u32, u64)> = s.children(n).map(|(c, &e)| (e, oracle[&c])).collect();
        let view: Vec<(&u32, &u64)> = child_values.iter().map(|(e, a)| (e, a)).collect();
        oracle.insert(n, s.payload(n).unwrap().fold(&view));
    }
    for &n in &order {
        assert_eq!(
            s.agg(n),
            Some(&oracle[&n]),
            "incremental agg diverged at {n:?}"
        );
    }
}

/// Full structural and aggregate equality of two snapshots.
pub fn assert_same_state(a: &Snapshot<Part>, b: &Snapshot<Part>) {
    let na: Vec<NodeId> = a.nodes().collect();
    let nb: Vec<NodeId> = b.nodes().collect();
    assert_eq!(na, nb, "node sets differ");
    for &n in &na {
        assert_eq!(a.payload(n), b.payload(n), "payload differs at {n:?}");
        assert_eq!(a.agg(n), b.agg(n), "agg differs at {n:?}");
        let ca: Vec<(NodeId, u32)> = a.children(n).map(|(c, &e)| (c, e)).collect();
        let cb: Vec<(NodeId, u32)> = b.children(n).map(|(c, &e)| (c, e)).collect();
        assert_eq!(ca, cb, "children differ at {n:?}");
    }
}
