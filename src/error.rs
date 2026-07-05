//! Commit rejection reasons.

use std::fmt;

use crate::{NodeId, Version};

/// Why a commit was rejected. A failed commit never modifies state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitError {
    /// `expected_version` does not match the current version.
    Conflict {
        /// The version the DAG was at when the commit was rejected.
        current: Version,
    },
    /// `AddNode` with an id that already exists.
    DuplicateNode(NodeId),
    /// A referenced node does not exist.
    UnknownNode(NodeId),
    /// `AddEdge` between already-connected nodes.
    DuplicateEdge {
        /// The edge's source node.
        parent: NodeId,
        /// The edge's target node.
        child: NodeId,
    },
    /// `RemoveEdge` on an edge that does not exist.
    UnknownEdge {
        /// The edge's source node.
        parent: NodeId,
        /// The edge's target node.
        child: NodeId,
    },
    /// `RemoveNode` on a node that still has incident edges.
    NodeHasEdges(NodeId),
    /// `AddEdge` would create a cycle (self-loops included).
    CycleDetected {
        /// The edge's source node.
        parent: NodeId,
        /// The edge's target node.
        child: NodeId,
    },
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict { current } => {
                write!(f, "stale expected version, current is {current:?}")
            }
            Self::DuplicateNode(id) => write!(f, "node {id:?} already exists"),
            Self::UnknownNode(id) => write!(f, "node {id:?} does not exist"),
            Self::DuplicateEdge { parent, child } => {
                write!(f, "edge {parent:?} -> {child:?} already exists")
            }
            Self::UnknownEdge { parent, child } => {
                write!(f, "edge {parent:?} -> {child:?} does not exist")
            }
            Self::NodeHasEdges(id) => write!(f, "node {id:?} still has incident edges"),
            Self::CycleDetected { parent, child } => {
                write!(f, "edge {parent:?} -> {child:?} would create a cycle")
            }
        }
    }
}

impl std::error::Error for CommitError {}
