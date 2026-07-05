//! Versioned, idempotent mutation commands.

use std::fmt;

use crate::{CommandId, Node, NodeId, Version};

/// One mutation. Ops apply in order against the working state, so later
/// ops may reference nodes created earlier in the same command.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize, N::Edge: serde::Serialize",
        deserialize = "N: serde::de::DeserializeOwned, N::Edge: serde::de::DeserializeOwned"
    ))
)]
#[derive(Clone)]
pub enum Op<N: Node> {
    /// Inserts a new node. The id is client-supplied.
    AddNode {
        /// The new node's id.
        id: NodeId,
        /// The new node's payload.
        payload: N,
    },
    /// Removes a node. Fails with `NodeHasEdges` unless all incident
    /// edges were removed first, possibly earlier in the same command.
    RemoveNode {
        /// The node to remove.
        id: NodeId,
    },
    /// Connects `parent -> child`. Fails if it would create a cycle.
    AddEdge {
        /// The edge's source node.
        parent: NodeId,
        /// The edge's target node.
        child: NodeId,
        /// The edge's payload.
        edge: N::Edge,
    },
    /// Disconnects `parent -> child`.
    RemoveEdge {
        /// The edge's source node.
        parent: NodeId,
        /// The edge's target node.
        child: NodeId,
    },
    /// Replaces a node's payload and marks the node dirty.
    UpdatePayload {
        /// The node whose payload is replaced.
        id: NodeId,
        /// The replacement payload.
        payload: N,
    },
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
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "N: serde::Serialize, N::Edge: serde::Serialize",
        deserialize = "N: serde::de::DeserializeOwned, N::Edge: serde::de::DeserializeOwned"
    ))
)]
#[derive(Clone)]
pub struct Command<N: Node> {
    /// Idempotency key; see the struct docs.
    pub id: CommandId,
    /// Version this command was built against.
    pub expected_version: Version,
    /// Mutations applied in order.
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
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    /// Version produced by the commit.
    pub version: Version,
    /// Number of fold calls the commit triggered.
    pub recomputed: usize,
    /// True when replayed from the applied log instead of applied.
    pub deduplicated: bool,
}
