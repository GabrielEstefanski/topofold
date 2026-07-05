//! Incremental fold propagation over a DAG.
//!
//! State lives in immutable [`Snapshot`]s; writers submit versioned,
//! idempotent [`Command`]s through [`Dag::commit`]. Each guarantee
//! (acyclicity, deterministic order, at-most-once folds, idempotency,
//! conflict detection, read isolation, confluence) is an executable
//! property; see the repository README for the proof table.
//!
//! Persistence is opt-in: the `serde` feature adds serialization for the
//! public types, and the `persist` feature adds a write-ahead command log
//! with deterministic replay (see [`log`]).
//!
//! # Example
//!
//! ```
//! use topofold::*;
//!
//! #[derive(Clone)]
//! struct Cost(u64);
//!
//! impl Node for Cost {
//!     type Edge = u32; // multiplicity
//!     type Agg = u64;  // rolled-up cost
//!     fn fold(&self, children: &[(&u32, &u64)]) -> u64 {
//!         self.0 + children.iter().map(|(m, a)| u64::from(**m) * **a).sum::<u64>()
//!     }
//! }
//!
//! let dag = Dag::new();
//! dag.commit(Command {
//!     id: CommandId(1),
//!     expected_version: Version(0),
//!     ops: vec![
//!         Op::AddNode { id: NodeId(1), payload: Cost(10) },
//!         Op::AddNode { id: NodeId(2), payload: Cost(3) },
//!         Op::AddEdge { parent: NodeId(1), child: NodeId(2), edge: 2 },
//!     ],
//! }).unwrap();
//!
//! assert_eq!(dag.snapshot().agg(NodeId(1)), Some(&16)); // 10 + 2 * 3
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod command;
mod dag;
mod error;
mod id;
mod node;
mod state;
mod sync;

#[cfg(feature = "persist")]
pub mod log;

pub use command::{Command, Op, Receipt};
pub use dag::Dag;
pub use error::CommitError;
pub use id::{CommandId, NodeId, Version};
pub use node::Node;
pub use state::Snapshot;
