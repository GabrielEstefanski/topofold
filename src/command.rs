//! Versioned, idempotent mutation commands.

use crate::{CommandId, Node, NodeId, Version};

/// One mutation. Ops apply in order against the working state, so later
/// ops may reference nodes created earlier in the same command.
#[derive(Debug, Clone)]
pub enum Op<N: Node> {
    /// Inserts a new node. The id is client-supplied.
    AddNode { id: NodeId, payload: N },
    /// Removes a node. Fails with `NodeHasEdges` unless all incident
    /// edges were removed first, possibly earlier in the same command.
    RemoveNode { id: NodeId },
    /// Connects `parent -> child`. Fails if it would create a cycle.
    AddEdge { parent: NodeId, child: NodeId, edge: N::Edge },
    /// Disconnects `parent -> child`.
    RemoveEdge { parent: NodeId, child: NodeId },
    /// Replaces a node's payload and marks the node dirty.
    UpdatePayload { id: NodeId, payload: N },
}

/// A batch of ops applied atomically at `expected_version`.
///
/// `id` is an idempotency key: resubmitting an applied command returns the
/// original [`Receipt`] without reapplying. The client must ensure one id
/// always denotes the same semantic command.
#[derive(Debug, Clone)]
pub struct Command<N: Node> {
    pub id: CommandId,
    pub expected_version: Version,
    pub ops: Vec<Op<N>>,
}

/// Proof of an applied command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    /// Version produced by the commit.
    pub version: Version,
    /// Number of fold calls the commit triggered.
    pub recomputed: usize,
    /// True when replayed from the applied log instead of applied.
    pub deduplicated: bool,
}
