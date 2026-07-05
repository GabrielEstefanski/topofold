//! Versioned, idempotent mutation commands.

use std::fmt;

use crate::{CommandId, Node, NodeId, Version};

/// One mutation. Ops apply in order against the working state, so later
/// ops may reference nodes created earlier in the same command.
#[derive(Clone)]
pub enum Op<N: Node> {
    /// Inserts a new node. The id is client-supplied.
    AddNode { id: NodeId, payload: N },
    /// Removes a node. Fails with `NodeHasEdges` unless all incident
    /// edges were removed first, possibly earlier in the same command.
    RemoveNode { id: NodeId },
    /// Connects `parent -> child`. Fails if it would create a cycle.
    AddEdge {
        parent: NodeId,
        child: NodeId,
        edge: N::Edge,
    },
    /// Disconnects `parent -> child`.
    RemoveEdge { parent: NodeId, child: NodeId },
    /// Replaces a node's payload and marks the node dirty.
    UpdatePayload { id: NodeId, payload: N },
}

impl<N: Node> fmt::Debug for Op<N>
where
    N: fmt::Debug,
    N::Edge: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AddNode { id, payload } => f
                .debug_struct("AddNode")
                .field("id", id)
                .field("payload", payload)
                .finish(),
            Self::RemoveNode { id } => f.debug_struct("RemoveNode").field("id", id).finish(),
            Self::AddEdge {
                parent,
                child,
                edge,
            } => f
                .debug_struct("AddEdge")
                .field("parent", parent)
                .field("child", child)
                .field("edge", edge)
                .finish(),
            Self::RemoveEdge { parent, child } => f
                .debug_struct("RemoveEdge")
                .field("parent", parent)
                .field("child", child)
                .finish(),
            Self::UpdatePayload { id, payload } => f
                .debug_struct("UpdatePayload")
                .field("id", id)
                .field("payload", payload)
                .finish(),
        }
    }
}

/// A batch of ops applied atomically at `expected_version`.
///
/// `id` is an idempotency key: resubmitting an applied command returns the
/// original [`Receipt`] without reapplying. The client must ensure one id
/// always denotes the same semantic command.
#[derive(Clone)]
pub struct Command<N: Node> {
    pub id: CommandId,
    pub expected_version: Version,
    pub ops: Vec<Op<N>>,
}

impl<N: Node> fmt::Debug for Command<N>
where
    N: fmt::Debug,
    N::Edge: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Command")
            .field("id", &self.id)
            .field("expected_version", &self.expected_version)
            .field("ops", &self.ops)
            .finish()
    }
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
