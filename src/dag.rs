//! The shared handle and the commit pipeline.

use std::collections::HashMap;

use crate::sync::{Arc, Mutex, RwLock};
use crate::{Command, CommandId, CommitError, Node, Receipt, Snapshot, Version};

/// A thread-safe handle to a versioned DAG.
///
/// Cloning is cheap and every clone addresses the same DAG. Readers take
/// immutable snapshots and never block behind commits; writers serialize.
/// A panic while the writer lock is held (e.g. inside a user [`Node::fold`]
/// called during [`Dag::commit`]) poisons that lock, so subsequent commits
/// panic too; [`Dag::snapshot`] reads a separate lock and keeps serving the
/// last published snapshot regardless.
#[derive(Clone)]
pub struct Dag<N: Node> {
    inner: Arc<Inner<N>>,
}

struct Inner<N: Node> {
    current: RwLock<Arc<Snapshot<N>>>,
    writer: Mutex<AppliedLog>,
}

struct AppliedLog {
    applied: HashMap<CommandId, Receipt>,
}

impl<N: Node> Dag<N> {
    /// An empty DAG at version 0.
    pub fn new() -> Self {
        Dag {
            inner: Arc::new(Inner {
                current: RwLock::new(Arc::new(Snapshot::empty())),
                writer: Mutex::new(AppliedLog {
                    applied: HashMap::new(),
                }),
            }),
        }
    }

    /// The current snapshot. The returned value never changes; call again
    /// to observe later versions.
    pub fn snapshot(&self) -> Arc<Snapshot<N>> {
        self.inner.current.read().unwrap().clone()
    }

    /// Applies `cmd` atomically and publishes the next version.
    ///
    /// Pipeline: idempotency check first (a resubmitted applied command
    /// returns its original receipt with `deduplicated: true`, even if the
    /// version has advanced), then version check, op validation, cycle
    /// check, propagation, and a single atomic publish. Every successful
    /// commit advances the version by one, even with empty `ops`.
    ///
    /// # Errors
    ///
    /// Any [`CommitError`]; the state is untouched on error.
    pub fn commit(&self, cmd: Command<N>) -> Result<Receipt, CommitError> {
        let Command {
            id,
            expected_version,
            ops,
        } = cmd;
        let mut log = self.inner.writer.lock().unwrap();
        if let Some(receipt) = log.applied.get(&id) {
            return Ok(Receipt {
                deduplicated: true,
                ..receipt.clone()
            });
        }
        let base = self.snapshot();
        if expected_version != base.version() {
            return Err(CommitError::Conflict {
                current: base.version(),
            });
        }
        let (next, recomputed) = base.apply(ops)?;
        let receipt = Receipt {
            version: next.version(),
            recomputed,
            deduplicated: false,
        };
        // Pointer swap happens before the log append; a panic between the
        // two is fail-stop via lock poisoning, so no torn state is ever
        // observable.
        *self.inner.current.write().unwrap() = Arc::new(next);
        log.applied.insert(id, receipt.clone());
        Ok(receipt)
    }

    /// Wraps an existing snapshot in a fresh handle.
    ///
    /// The applied-command log starts empty, exactly as after a full
    /// [`Dag::prune_applied`]: a stale retry of an old command fails the
    /// version check instead of deduplicating.
    pub fn from_snapshot(snapshot: Snapshot<N>) -> Self {
        Dag {
            inner: Arc::new(Inner {
                current: RwLock::new(Arc::new(snapshot)),
                writer: Mutex::new(AppliedLog {
                    applied: HashMap::new(),
                }),
            }),
        }
    }

    /// Drops applied-log entries whose commit produced a version older
    /// than `before`, shrinking the deduplication window.
    ///
    /// A pruned command id resubmitted later is treated as a new command,
    /// so its stale `expected_version` fails with `Conflict` instead of
    /// being deduplicated.
    pub fn prune_applied(&self, before: Version) {
        let mut log = self.inner.writer.lock().unwrap();
        log.applied.retain(|_, r| r.version >= before);
    }
}

impl<N: Node> Default for Dag<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NodeId, Op};

    #[derive(Clone, Debug, PartialEq)]
    struct P(u64);

    impl Node for P {
        type Edge = u32;
        type Agg = u64;
        fn fold(&self, children: &[(&u32, &u64)]) -> u64 {
            self.0
                + children
                    .iter()
                    .map(|(m, a)| u64::from(**m) * **a)
                    .sum::<u64>()
        }
    }

    fn cmd(id: u128, v: u64, ops: Vec<Op<P>>) -> Command<P> {
        Command {
            id: CommandId(id),
            expected_version: Version(v),
            ops,
        }
    }

    fn seeded() -> Dag<P> {
        let dag = Dag::new();
        dag.commit(cmd(
            1,
            0,
            vec![
                Op::AddNode {
                    id: NodeId(1),
                    payload: P(10),
                },
                Op::AddNode {
                    id: NodeId(2),
                    payload: P(1),
                },
                Op::AddEdge {
                    parent: NodeId(1),
                    child: NodeId(2),
                    edge: 2,
                },
            ],
        ))
        .unwrap();
        dag
    }

    #[test]
    fn commit_publishes_new_snapshot() {
        let dag = seeded();
        let s = dag.snapshot();
        assert_eq!(s.version(), Version(1));
        assert_eq!(s.agg(NodeId(1)), Some(&12));
    }

    #[test]
    fn stale_version_conflicts_and_leaves_state_untouched() {
        let dag = seeded();
        let before = dag.snapshot();
        let err = dag
            .commit(cmd(
                2,
                0,
                vec![Op::UpdatePayload {
                    id: NodeId(2),
                    payload: P(5),
                }],
            ))
            .unwrap_err();
        assert_eq!(
            err,
            CommitError::Conflict {
                current: Version(1)
            }
        );
        assert!(Arc::ptr_eq(&before, &dag.snapshot()));
    }

    #[test]
    fn invalid_op_leaves_state_untouched() {
        let dag = seeded();
        let before = dag.snapshot();
        let err = dag
            .commit(cmd(2, 1, vec![Op::RemoveNode { id: NodeId(1) }]))
            .unwrap_err();
        assert_eq!(err, CommitError::NodeHasEdges(NodeId(1)));
        assert!(Arc::ptr_eq(&before, &dag.snapshot()));
    }

    #[test]
    fn resubmit_returns_original_receipt_even_after_version_advanced() {
        let dag = seeded();
        let r1 = dag
            .commit(cmd(
                2,
                1,
                vec![Op::UpdatePayload {
                    id: NodeId(2),
                    payload: P(5),
                }],
            ))
            .unwrap();
        // Another writer moves the version forward.
        dag.commit(cmd(
            3,
            2,
            vec![Op::UpdatePayload {
                id: NodeId(2),
                payload: P(7),
            }],
        ))
        .unwrap();
        // Retry of command 2 with its old expected_version: dedup wins
        // over the version check.
        let r2 = dag
            .commit(cmd(
                2,
                1,
                vec![Op::UpdatePayload {
                    id: NodeId(2),
                    payload: P(5),
                }],
            ))
            .unwrap();
        assert!(r2.deduplicated);
        assert_eq!((r2.version, r2.recomputed), (r1.version, r1.recomputed));
        assert_eq!(dag.snapshot().agg(NodeId(2)), Some(&7));
    }

    #[test]
    fn pruned_id_degrades_to_conflict_never_reapplies() {
        let dag = seeded();
        dag.commit(cmd(
            2,
            1,
            vec![Op::UpdatePayload {
                id: NodeId(2),
                payload: P(5),
            }],
        ))
        .unwrap();
        dag.prune_applied(Version(3));
        let err = dag
            .commit(cmd(
                2,
                1,
                vec![Op::UpdatePayload {
                    id: NodeId(2),
                    payload: P(5),
                }],
            ))
            .unwrap_err();
        assert_eq!(
            err,
            CommitError::Conflict {
                current: Version(2)
            }
        );
        assert_eq!(dag.snapshot().agg(NodeId(2)), Some(&5));
    }

    #[test]
    fn empty_command_still_bumps_version() {
        let dag = seeded();
        let r = dag.commit(cmd(2, 1, vec![])).unwrap();
        assert_eq!((r.version, r.recomputed), (Version(2), 0));
    }
}
