//! The write-ahead handle and log replay.

use std::fmt;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::log::store::{Header, LogStore, LOG_FORMAT_VERSION};
use crate::sync::{Arc, Mutex};
use crate::{Command, CommitError, Dag, Node, Receipt, Snapshot};

/// Why a persistence operation failed.
#[derive(Debug)]
pub enum PersistError {
    /// The store failed; nothing was submitted to the engine.
    Io(std::io::Error),
    /// The engine rejected the command; the log line remains (WAL).
    Commit(CommitError),
    /// The command could not be serialized; nothing was written.
    Serde(serde_json::Error),
    /// A newline-terminated line failed to parse. Terminated garbage
    /// cannot come from a torn write, so this is never repaired.
    Corrupt {
        /// Zero-based file line (the header is line 0).
        line: usize,
    },
    /// The header parsed but names a format this build does not know.
    UnsupportedFormat {
        /// The `topofold_log` value found in the header.
        found: u64,
    },
    /// A snapshot file did not describe a valid DAG.
    InvalidSnapshot,
}

impl fmt::Display for PersistError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "log store error: {e}"),
            Self::Commit(e) => write!(f, "engine rejected the command: {e}"),
            Self::Serde(e) => write!(f, "serialization error: {e}"),
            Self::Corrupt { line } => write!(f, "log line {line} is corrupt"),
            Self::UnsupportedFormat { found } => {
                write!(f, "log format {found} is not supported by this build")
            }
            Self::InvalidSnapshot => write!(f, "snapshot file does not describe a valid DAG"),
        }
    }
}

impl std::error::Error for PersistError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Commit(e) => Some(e),
            Self::Serde(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for PersistError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for PersistError {
    fn from(e: serde_json::Error) -> Self {
        Self::Serde(e)
    }
}

impl From<CommitError> for PersistError {
    fn from(e: CommitError) -> Self {
        Self::Commit(e)
    }
}

/// The final newline-less fragment dropped by [`PersistedDag::open`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TornTail {
    /// Zero-based file line index of the fragment.
    pub line: usize,
    /// Byte offset where the fragment began; the store was truncated here.
    pub offset: u64,
}

/// What a replay did. Sizes are proportional to the log, which
/// [`PersistedDag::open`] already holds in memory.
#[derive(Debug, Default)]
pub struct ReplayReport {
    /// Commands the replay applied.
    pub applied: usize,
    /// File line index and error for every command the replay rejected.
    pub rejections: Vec<(usize, CommitError)>,
    /// The dropped torn tail, if the log ended mid-write.
    pub torn_tail: Option<TornTail>,
}

/// A [`Dag`] whose commits are write-ahead logged to a [`LogStore`].
///
/// `commit` serializes, durably appends, then submits, all under one
/// writer mutex, so log order equals apply order. Readers use
/// [`PersistedDag::snapshot`] and never touch the store.
///
/// `N` and `N::Edge` must survive a JSON round-trip: non-finite floats do
/// not (`serde_json` writes them as `null`, which fails to deserialize),
/// and a command carrying one is acknowledged but poisons replay.
///
/// A panic inside a commit poisons the handle's mutexes; later commits
/// panic too, while [`PersistedDag::snapshot`] keeps serving the last
/// good state.
pub struct PersistedDag<N: Node, S: LogStore> {
    dag: Dag<N>,
    store: Mutex<S>,
}

impl<N, S> PersistedDag<N, S>
where
    N: Node + Serialize + DeserializeOwned,
    N::Edge: Serialize + DeserializeOwned,
    S: LogStore,
{
    /// Replays `store` and returns the live handle plus what happened.
    ///
    /// Replay resubmits every logged command through the normal pipeline;
    /// determinism reproduces the original state, receipts, and
    /// rejections. Cost is O(n) in log lines and the whole log is read
    /// into memory; bounding replay time is the caller's job (save a
    /// snapshot, start a fresh log, [`Dag::from_snapshot`]) — but note
    /// that call returns a plain [`Dag`], not a `PersistedDag`: this
    /// version has no way to attach the resumed handle back onto a log,
    /// so the caller must reintroduce persistence itself. Checkpointing
    /// a `PersistedDag` straight onto a snapshot is future work.
    ///
    /// A final newline-less fragment is a torn write: reported, truncated,
    /// never applied. An empty store is initialized with a header.
    ///
    /// # Errors
    ///
    /// `Io` from the store, `Corrupt` for a terminated unparseable line,
    /// `UnsupportedFormat` for an unknown header version.
    pub fn open(mut store: S) -> Result<(Self, ReplayReport), PersistError> {
        let bytes = store.read_all()?;
        let dag = Dag::new();
        let mut report = ReplayReport::default();

        if bytes.is_empty() {
            append_header(&mut store)?;
            return Ok((
                Self {
                    dag,
                    store: Mutex::new(store),
                },
                report,
            ));
        }

        let mut pos = 0usize;
        let mut line_idx = 0usize;
        while pos < bytes.len() {
            match bytes[pos..].iter().position(|&b| b == b'\n') {
                None => {
                    // Torn write: a partial append is always a prefix, so
                    // it never contains the newline.
                    report.torn_tail = Some(TornTail {
                        line: line_idx,
                        offset: pos as u64,
                    });
                    store.truncate(pos as u64)?;
                    if pos == 0 {
                        // The first-ever append tore: store is empty now.
                        append_header(&mut store)?;
                    }
                    break;
                }
                Some(rel) => {
                    let end = pos + rel;
                    let text = &bytes[pos..end];
                    if line_idx == 0 {
                        match serde_json::from_slice::<Header>(text) {
                            Ok(h) if h.topofold_log == LOG_FORMAT_VERSION => {}
                            Ok(h) => {
                                return Err(PersistError::UnsupportedFormat {
                                    found: h.topofold_log,
                                })
                            }
                            Err(_) => return Err(PersistError::Corrupt { line: 0 }),
                        }
                    } else {
                        match serde_json::from_slice::<Command<N>>(text) {
                            // A duplicate line (WAL retry) replays as a
                            // dedup hit; only first applications count.
                            Ok(cmd) => match dag.commit(cmd) {
                                Ok(r) if !r.deduplicated => report.applied += 1,
                                Ok(_) => {}
                                Err(e) => report.rejections.push((line_idx, e)),
                            },
                            Err(_) => return Err(PersistError::Corrupt { line: line_idx }),
                        }
                    }
                    pos = end + 1;
                    line_idx += 1;
                }
            }
        }

        Ok((
            Self {
                dag,
                store: Mutex::new(store),
            },
            report,
        ))
    }

    /// The current snapshot; never blocks behind commits or the store.
    pub fn snapshot(&self) -> Arc<Snapshot<N>> {
        self.dag.snapshot()
    }

    /// Consumes the handle and returns the store, e.g. to inspect or copy
    /// the log. Absent under loom (loom mutexes cannot be unwrapped here).
    #[cfg(not(loom))]
    pub fn into_store(self) -> S {
        self.store.into_inner().unwrap()
    }

    /// Write-ahead commit: serialize, durably append, then submit.
    ///
    /// Under one writer mutex, so the log order equals the apply order.
    /// A serialization error writes nothing; a store error submits
    /// nothing; an engine rejection leaves the appended line in the log
    /// and replay re-rejects it deterministically. Resubmitting an
    /// applied `CommandId` appends a duplicate line and returns the
    /// original receipt, exactly like [`Dag::commit`].
    ///
    /// # Errors
    ///
    /// `Serde`, `Io`, or `Commit` per the stage that failed.
    pub fn commit(&self, cmd: Command<N>) -> Result<Receipt, PersistError> {
        let mut store = self.store.lock().unwrap();
        let mut line = serde_json::to_vec(&cmd)?;
        line.push(b'\n');
        store.append(&line)?;
        Ok(self.dag.commit(cmd)?)
    }
}

fn append_header<S: LogStore>(store: &mut S) -> Result<(), PersistError> {
    let mut line = serde_json::to_vec(&Header {
        topofold_log: LOG_FORMAT_VERSION,
    })?;
    line.push(b'\n');
    store.append(&line)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::MemLog;
    use crate::{NodeId, Op, Version};

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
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

    fn open(bytes: &[u8]) -> Result<(PersistedDag<P, MemLog>, ReplayReport), PersistError> {
        PersistedDag::open(MemLog::from_bytes(bytes.to_vec()))
    }

    const HEADER: &str = "{\"topofold_log\":1}\n";

    fn cmd(id: u128, v: u64, ops: Vec<Op<P>>) -> Command<P> {
        Command {
            id: crate::CommandId(id),
            expected_version: Version(v),
            ops,
        }
    }

    #[test]
    fn empty_store_gets_a_header() {
        let (pd, report) = open(b"").unwrap();
        assert!(report.torn_tail.is_none());
        assert_eq!(pd.snapshot().version(), Version(0));
        let mut store = pd.into_store();
        assert_eq!(store.read_all().unwrap(), HEADER.as_bytes());
    }

    #[test]
    fn replay_applies_and_records_rejections() {
        let cmd =
            "{\"id\":1,\"expected_version\":0,\"ops\":[{\"AddNode\":{\"id\":1,\"payload\":5}}]}\n";
        let stale =
            "{\"id\":2,\"expected_version\":0,\"ops\":[{\"AddNode\":{\"id\":2,\"payload\":6}}]}\n";
        // Line 1 applies, line 2 conflicts (stale version), line 3 is a
        // WAL retry of line 1: replay deduplicates it, applied stays 1.
        let log = format!("{HEADER}{cmd}{stale}{cmd}");
        let (pd, report) = open(log.as_bytes()).unwrap();
        assert_eq!(report.applied, 1);
        assert_eq!(report.rejections.len(), 1);
        assert_eq!(report.rejections[0].0, 2);
        assert!(matches!(
            report.rejections[0].1,
            CommitError::Conflict { .. }
        ));
        assert_eq!(pd.snapshot().agg(NodeId(1)), Some(&5));
    }

    #[test]
    fn torn_tail_is_dropped_and_truncated() {
        let cmd =
            "{\"id\":1,\"expected_version\":0,\"ops\":[{\"AddNode\":{\"id\":1,\"payload\":5}}]}\n";
        let log = format!("{HEADER}{cmd}{{\"id\":2,\"expected");
        let (pd, report) = open(log.as_bytes()).unwrap();
        let tail = report.torn_tail.expect("tail must be reported");
        assert_eq!(tail.line, 2);
        assert_eq!(tail.offset as usize, HEADER.len() + cmd.len());
        assert_eq!(report.applied, 1);
        let mut store = pd.into_store();
        assert_eq!(store.read_all().unwrap().len(), HEADER.len() + cmd.len());
    }

    #[test]
    fn terminated_garbage_is_corrupt_not_torn() {
        let cmd = "{\"id\":1,\"expected_version\":0,\"ops\":[]}\n";
        let log = format!("{HEADER}{cmd}not json\n");
        assert!(matches!(
            open(log.as_bytes()),
            Err(PersistError::Corrupt { line: 2 })
        ));
    }

    #[test]
    fn empty_terminated_line_is_corrupt_not_skipped() {
        let cmd = "{\"id\":1,\"expected_version\":0,\"ops\":[]}\n";
        let log = format!("{HEADER}{cmd}\n{cmd}");
        assert!(matches!(
            open(log.as_bytes()),
            Err(PersistError::Corrupt { line: 2 })
        ));
    }

    #[test]
    fn header_rules() {
        assert!(matches!(
            open(b"garbage\n"),
            Err(PersistError::Corrupt { line: 0 })
        ));
        assert!(matches!(
            open(b"{\"topofold_log\":9}\n"),
            Err(PersistError::UnsupportedFormat { found: 9 })
        ));
        // Extra fields with the known version are forward-compatible.
        assert!(open(b"{\"topofold_log\":1,\"note\":\"x\"}\n").is_ok());
        // A newline-less first fragment is a torn first write: reset.
        let (pd, report) = open(b"{\"topofold_l").unwrap();
        assert!(report.torn_tail.is_some());
        assert!(pd.snapshot().is_empty());
        let mut store = pd.into_store();
        assert_eq!(store.read_all().unwrap(), HEADER.as_bytes());
    }

    #[test]
    fn commit_appends_before_engine_and_survives_reopen() {
        let (pd, _) = open(b"").unwrap();
        pd.commit(cmd(
            1,
            0,
            vec![Op::AddNode {
                id: NodeId(1),
                payload: P(5),
            }],
        ))
        .unwrap();
        let r = pd.commit(cmd(
            2,
            1,
            vec![Op::UpdatePayload {
                id: NodeId(1),
                payload: P(7),
            }],
        ));
        assert!(r.is_ok());
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();
        let (pd2, report) = PersistedDag::<P, _>::open(MemLog::from_bytes(bytes)).unwrap();
        assert_eq!(report.applied, 2);
        assert_eq!(pd2.snapshot().agg(NodeId(1)), Some(&7));
    }

    #[test]
    fn rejected_commits_stay_in_the_log_and_replay_rejects_again() {
        let (pd, _) = open(b"").unwrap();
        pd.commit(cmd(
            1,
            0,
            vec![Op::AddNode {
                id: NodeId(1),
                payload: P(5),
            }],
        ))
        .unwrap();
        let err = pd.commit(cmd(2, 0, vec![Op::RemoveNode { id: NodeId(1) }]));
        assert!(matches!(
            err,
            Err(PersistError::Commit(CommitError::Conflict { .. }))
        ));
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();
        assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 3); // header + 2 lines
        let (_, report) = PersistedDag::<P, _>::open(MemLog::from_bytes(bytes)).unwrap();
        assert_eq!(report.applied, 1);
        assert_eq!(report.rejections.len(), 1);
    }

    #[test]
    fn dedup_retry_appends_a_duplicate_line_and_still_dedups() {
        let (pd, _) = open(b"").unwrap();
        let make = || {
            cmd(
                1,
                0,
                vec![Op::AddNode {
                    id: NodeId(1),
                    payload: P(5),
                }],
            )
        };
        let r1 = pd.commit(make()).unwrap();
        let r2 = pd.commit(make()).unwrap();
        assert!(r2.deduplicated);
        assert_eq!((r2.version, r2.recomputed), (r1.version, r1.recomputed));
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();
        assert_eq!(bytes.iter().filter(|&&b| b == b'\n').count(), 3); // header + 2 identical lines
        let (pd2, report) = PersistedDag::<P, _>::open(MemLog::from_bytes(bytes)).unwrap();
        assert_eq!(report.applied, 1); // second line deduplicated on replay too
        assert_eq!(report.rejections.len(), 0);
        assert_eq!(pd2.snapshot().version(), Version(1));
    }
}
