//! Durability and replay properties of the write-ahead log.

#![cfg(feature = "persist")]

mod common;

use std::io;

use common::*;
use proptest::prelude::*;
use topofold::log::{LogStore, MemLog, PersistError, PersistedDag};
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
    fn p2_replay_reproduces_state_and_receipts(cmds in arb_command_seeds()) {
        let (pd, _) = PersistedDag::<Part, _>::open(MemLog::new()).unwrap();
        let outcomes = drive_persisted(&pd, &cmds);
        let live = pd.snapshot();
        let mut store = pd.into_store();
        let bytes = store.read_all().unwrap();

        let (pd2, report) = PersistedDag::<Part, _>::open(MemLog::from_bytes(bytes)).unwrap();
        assert_same_state(&live, &pd2.snapshot());
        prop_assert_eq!(report.applied, outcomes.iter().filter(|(_, r)| r.is_ok()).count());
        let expected: Vec<&CommitError> =
            outcomes.iter().filter_map(|(_, r)| r.as_ref().err()).collect();
        let got: Vec<&CommitError> = report.rejections.iter().map(|(_, e)| e).collect();
        prop_assert_eq!(got, expected);
        prop_assert!(report.torn_tail.is_none());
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
}
