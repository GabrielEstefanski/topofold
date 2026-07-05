//! Incremental fold propagation over a DAG.
//!
//! State lives in immutable [`Snapshot`]s; writers submit versioned,
//! idempotent [`Command`]s through [`Dag::commit`]. Each guarantee
//! (acyclicity, deterministic order, at-most-once folds, idempotency,
//! conflict detection, read isolation, confluence) is an executable
//! property; see the repository README for the proof table.

#![forbid(unsafe_code)]

mod id;

pub use id::{CommandId, NodeId, Version};
