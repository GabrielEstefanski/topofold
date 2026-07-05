//! Incremental fold propagation over a DAG.
//!
//! State lives in immutable [`Snapshot`]s; writers submit versioned,
//! idempotent [`Command`]s through [`Dag::commit`]. Each guarantee
//! (acyclicity, deterministic order, at-most-once folds, idempotency,
//! conflict detection, read isolation, confluence) is an executable
//! property; see the repository README for the proof table.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod command;
mod dag;
mod error;
mod id;
mod node;
mod state;
mod sync;

pub use command::{Command, Op, Receipt};
pub use dag::Dag;
pub use error::CommitError;
pub use id::{CommandId, NodeId, Version};
pub use node::Node;
pub use state::Snapshot;
