//! std vs loom synchronization primitives. The loom variants are only
//! compiled under `RUSTFLAGS="--cfg loom"` (the dedicated CI job).

#[cfg(loom)]
pub(crate) use loom::sync::{Arc, Mutex, RwLock};
#[cfg(not(loom))]
pub(crate) use std::sync::{Arc, Mutex, RwLock};
