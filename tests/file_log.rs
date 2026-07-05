//! FileLog end-to-end: real files, real fsync path, torn tail on disk.

#![cfg(feature = "persist")]

mod common;

use common::*;
use std::io::Write;
use topofold::log::{FileLog, PersistedDag};
use topofold::*;

fn add(id: u64, cost: u64) -> Op<Part> {
    Op::AddNode {
        id: NodeId(id),
        payload: Part { unit_cost: cost },
    }
}

#[test]
fn state_survives_process_style_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cmd.log");
    {
        let (pd, _) = PersistedDag::<Part, _>::open(FileLog::open(&path).unwrap()).unwrap();
        pd.commit(Command {
            id: CommandId(1),
            expected_version: Version(0),
            ops: vec![
                add(1, 10),
                add(2, 3),
                Op::AddEdge {
                    parent: NodeId(1),
                    child: NodeId(2),
                    edge: 2,
                },
            ],
        })
        .unwrap();
    }
    let (pd, report) = PersistedDag::<Part, _>::open(FileLog::open(&path).unwrap()).unwrap();
    assert_eq!(report.applied, 1);
    assert_eq!(pd.snapshot().agg(NodeId(1)), Some(&16));
}

#[test]
fn torn_tail_on_disk_is_truncated_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cmd.log");
    {
        let (pd, _) = PersistedDag::<Part, _>::open(FileLog::open(&path).unwrap()).unwrap();
        pd.commit(Command {
            id: CommandId(1),
            expected_version: Version(0),
            ops: vec![add(1, 10)],
        })
        .unwrap();
    }
    let clean_len = std::fs::metadata(&path).unwrap().len();
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(b"{\"id\":2,\"expected_ver").unwrap(); // simulated torn write
    }
    let (pd, report) = PersistedDag::<Part, _>::open(FileLog::open(&path).unwrap()).unwrap();
    assert!(report.torn_tail.is_some());
    assert_eq!(pd.snapshot().agg(NodeId(1)), Some(&10));
    assert_eq!(std::fs::metadata(&path).unwrap().len(), clean_len);
}
