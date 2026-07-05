//! Durability and replay properties of the write-ahead log.

#![cfg(feature = "persist")]

mod common;

use std::io;

use common::*;
use proptest::prelude::*;
use topofold::log::{load_snapshot, save_snapshot, LogStore, MemLog, PersistError, PersistedDag};
use topofold::*;

/// Wraps a store and fails the Nth append with an injected IO error, so
/// properties can exercise the failure path MemLog never takes.
struct FaultyLog<S: LogStore> {
    inner: S,
    fail_at: Option<usize>,
    appends: usize,
}

impl<S: LogStore> LogStore for FaultyLog<S> {
    fn append(&mut self, line: &[u8]) -> io::Result<()> {
        let n = self.appends;
        self.appends += 1;
        if Some(n) == self.fail_at {
            return Err(io::Error::other("injected fault"));
        }
        self.inner.append(line)
    }

    fn read_all(&mut self) -> io::Result<Vec<u8>> {
        self.inner.read_all()
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.inner.truncate(len)
    }
}

type Outcome = (Command<Part>, Result<Receipt, CommitError>);

/// Drives one command per seed group, returning every command with its
/// outcome. IO faults assert state stability inline.
fn drive_persisted<S: LogStore>(pd: &PersistedDag<Part, S>, cmds: &[Vec<OpSeed>]) -> Vec<Outcome> {
    let mut outcomes = Vec::new();
    for (i, seeds) in cmds.iter().enumerate() {
        let v = pd.snapshot().version();
        let cmd = Command {
            id: CommandId(i as u128),
            expected_version: v,
            ops: to_ops(seeds),
        };
        match pd.commit(cmd.clone()) {
            Ok(r) => outcomes.push((cmd, Ok(r))),
            Err(PersistError::Commit(e)) => outcomes.push((cmd, Err(e))),
            Err(PersistError::Io(_)) => {
                assert_eq!(
                    pd.snapshot().version(),
                    v,
                    "IO fault must not reach the engine"
                );
            }
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }
    outcomes
}

/// Like `drive_persisted`, but the noise byte makes some submissions a
/// verbatim retry of the previous command or a stale-version attempt, so
/// the log contains duplicate lines and version conflicts.
fn drive_noisy(
    pd: &PersistedDag<Part, MemLog>,
    cmds: &[(Vec<OpSeed>, u8)],
) -> Vec<(Command<Part>, Result<Receipt, CommitError>)> {
    let mut outcomes: Vec<(Command<Part>, Result<Receipt, CommitError>)> = Vec::new();
    for (i, (seeds, noise)) in cmds.iter().enumerate() {
        let cmd = match noise % 4 {
            1 if !outcomes.is_empty() => outcomes.last().unwrap().0.clone(),
            2 => Command {
                id: CommandId(500_000 + i as u128),
                expected_version: Version(pd.snapshot().version().0.saturating_sub(1)),
                ops: to_ops(seeds),
            },
            _ => Command {
                id: CommandId(i as u128),
                expected_version: pd.snapshot().version(),
                ops: to_ops(seeds),
            },
        };
        let res = match pd.commit(cmd.clone()) {
            Ok(r) => Ok(r),
            Err(PersistError::Commit(e)) => Err(e),
            Err(e) => panic!("unexpected error: {e:?}"),
        };
        outcomes.push((cmd, res));
    }
    outcomes
}

/// Commands plus a fault index bounded by the appends they can produce
/// (one header + one append per command), so every generated fault fires.
fn arb_cmds_and_fault() -> impl Strategy<Value = (Vec<Vec<OpSeed>>, Option<usize>)> {
    arb_command_seeds().prop_flat_map(|cmds| {
        let max_appends = cmds.len() + 1;
        (Just(cmds), proptest::option::of(0..max_appends))
    })
}

proptest! {
    /// P1: every acknowledged command is a complete line in the log, and
    /// an append failure never reaches the engine.
    #[test]
    fn p1_acknowledged_commands_are_durable(
        (cmds, fail_at) in arb_cmds_and_fault(),
    ) {
        let store = FaultyLog { inner: MemLog::new(), fail_at, appends: 0 };
        let Ok((pd, _)) = PersistedDag::<Part, _>::open(store) else {
            return Ok(()); // the header append hit the fault: nothing acknowledged
        };
        let outcomes = drive_persisted(&pd, &cmds);
        let acknowledged: Vec<Vec<u8>> = outcomes
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(c, _)| serde_json::to_vec(c).unwrap())
            .collect();
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();
        let lines: Vec<&[u8]> = bytes.split(|&b| b == b'\n').collect();
        for line in &acknowledged {
            prop_assert!(
                lines.contains(&line.as_slice()),
                "acknowledged command missing from the log"
            );
        }
    }

    /// P2: reopening the log reproduces the state, the applied count, the
    /// rejection sequence, and (via dedup) every original receipt.
    #[test]
    fn p2_replay_reproduces_state_and_receipts(
        cmds in proptest::collection::vec(
            (proptest::collection::vec(arb_seed(), 1..5), proptest::prelude::any::<u8>()),
            1..25,
        )
    ) {
        let (pd, _) = PersistedDag::<Part, _>::open(MemLog::new()).unwrap();
        let outcomes = drive_noisy(&pd, &cmds);
        let live = pd.snapshot();
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();

        let (pd2, report) = PersistedDag::<Part, _>::open(MemLog::from_bytes(bytes)).unwrap();
        assert_same_state(&live, &pd2.snapshot());
        prop_assert_eq!(
            report.applied,
            outcomes
                .iter()
                .filter(|(_, r)| matches!(r, Ok(rec) if !rec.deduplicated))
                .count()
        );
        let expected: Vec<&CommitError> =
            outcomes.iter().filter_map(|(_, r)| r.as_ref().err()).collect();
        let got: Vec<&CommitError> = report.rejections.iter().map(|(_, e)| e).collect();
        prop_assert_eq!(got, expected);
        prop_assert!(report.torn_tail.is_none());

        for (cmd, res) in &outcomes {
            if let Ok(original) = res {
                let replayed = pd2.commit(cmd.clone()).unwrap();
                prop_assert!(replayed.deduplicated);
                prop_assert_eq!(
                    (replayed.version, replayed.recomputed),
                    (original.version, original.recomputed)
                );
            }
        }
    }

    /// P4: a CommandId applied before the "crash" is deduplicated after
    /// replay, returning the original receipt without reapplying.
    #[test]
    fn p4_dedup_survives_restart(cmds in arb_command_seeds()) {
        let (pd, _) = PersistedDag::<Part, _>::open(MemLog::new()).unwrap();
        let outcomes = drive_persisted(&pd, &cmds);
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();
        let (pd2, _) = PersistedDag::<Part, _>::open(MemLog::from_bytes(bytes)).unwrap();

        for (cmd, res) in &outcomes {
            if let Ok(original) = res {
                let replayed = pd2.commit(cmd.clone()).unwrap();
                prop_assert!(replayed.deduplicated);
                prop_assert_eq!(
                    (replayed.version, replayed.recomputed),
                    (original.version, original.recomputed)
                );
            }
        }
    }

    /// P3: truncating the log at any byte replays exactly the longest
    /// prefix of complete lines; the fragment is reported, never applied.
    #[test]
    fn p3_any_truncation_replays_longest_prefix(
        cmds in arb_command_seeds(),
        cut in 0.0f64..1.0,
    ) {
        let (pd, _) = PersistedDag::<Part, _>::open(MemLog::new()).unwrap();
        drive_persisted(&pd, &cmds);
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();

        let t = ((bytes.len() as f64) * cut) as usize;
        let truncated = bytes[..t].to_vec();
        let ends_clean = t == 0 || truncated.last() == Some(&b'\n');

        let (pd2, report) = PersistedDag::<Part, _>::open(MemLog::from_bytes(truncated))
            .expect("truncation can only produce a torn tail, never Corrupt");
        prop_assert_eq!(report.torn_tail.is_some(), !ends_clean);

        // Reference: replay of the complete lines within the cut.
        let clean_len = bytes[..t]
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or(0, |i| i + 1);
        let (pd3, _) =
            PersistedDag::<Part, _>::open(MemLog::from_bytes(bytes[..clean_len].to_vec()))
                .unwrap();
        assert_same_state(&pd2.snapshot(), &pd3.snapshot());
    }

    /// P5: save then load equals the original, aggregates recomputed.
    #[test]
    fn p5_snapshot_round_trip(cmds in arb_command_seeds()) {
        let dag = Dag::<Part>::new();
        drive(&dag, &cmds, 0);
        let snap = dag.snapshot();

        let mut buf = Vec::new();
        save_snapshot(&snap, &mut buf).unwrap();
        let loaded: Snapshot<Part> = load_snapshot(&buf[..]).unwrap();

        assert_same_state(&snap, &loaded);
        prop_assert_eq!(loaded.version(), snap.version());

        // A handle over the loaded snapshot keeps working.
        let resumed = Dag::from_snapshot(loaded);
        let v = resumed.snapshot().version();
        let _ = resumed.commit(Command {
            id: CommandId(999_999),
            expected_version: v,
            ops: vec![],
        });
        prop_assert_eq!(resumed.snapshot().version(), Version(v.0 + 1));
    }

    /// P6: header integrity. Terminated garbage is Corrupt, an unknown
    /// version is UnsupportedFormat, extra fields are accepted, and a
    /// newline-less first fragment resets to a fresh headered log.
    #[test]
    fn p6_header_integrity(
        garbage in "[^\n]{0,60}",
        version in 0u64..10,
    ) {
        // Version handling.
        let hdr = format!("{{\"topofold_log\":{version}}}\n");
        let res = PersistedDag::<Part, _>::open(MemLog::from_bytes(hdr.into_bytes()));
        if version == 1 {
            prop_assert!(res.is_ok());
        } else {
            match res {
                Err(PersistError::UnsupportedFormat { found }) if found == version => {}
                _ => prop_assert!(false, "expected UnsupportedFormat with matching version"),
            }
        }

        // Terminated garbage: skip inputs that accidentally form a valid header.
        let is_valid_header = serde_json::from_str::<serde_json::Value>(&garbage)
            .ok()
            .and_then(|v| v.get("topofold_log").and_then(|n| n.as_u64()))
            .is_some();
        prop_assume!(!is_valid_header);
        let line = format!("{garbage}\n");
        match PersistedDag::<Part, _>::open(MemLog::from_bytes(line.into_bytes())) {
            Err(PersistError::Corrupt { line: 0 }) => {}
            _ => prop_assert!(false, "expected Corrupt at line 0"),
        }

        // Extra fields with the known version are forward-compatible.
        let extra = b"{\"topofold_log\":1,\"note\":\"x\"}\n".to_vec();
        prop_assert!(PersistedDag::<Part, _>::open(MemLog::from_bytes(extra)).is_ok());

        // Torn first fragment: tolerated, reset to a fresh headered log.
        prop_assume!(!garbage.is_empty());
        let (pd, report) =
            PersistedDag::<Part, _>::open(MemLog::from_bytes(garbage.clone().into_bytes()))
                .unwrap();
        prop_assert!(report.torn_tail.is_some());
        prop_assert!(pd.snapshot().is_empty());
    }
}
