//! Write-ahead persistence: an append-only JSON Lines command log,
//! deterministic replay, and standalone snapshot save/load.
//!
//! One process, one writer per store; see [`FileLog`] for the exact
//! durability contract.

mod persist;
mod store;

pub use persist::{PersistError, PersistedDag, ReplayReport, TornTail};
pub use store::{FileLog, LogStore, MemLog};
