//! Model check: the log line order always matches the apply order, so a
//! replay of whatever the log contains reproduces the live state.

#![cfg(all(loom, feature = "persist"))]

use std::io;

use loom::thread;
use topofold::log::{LogStore, MemLog, PersistedDag};
use topofold::*;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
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

/// Store handle the test can keep after moving the twin into the DAG.
#[derive(Clone)]
struct SharedLog(loom::sync::Arc<loom::sync::Mutex<MemLog>>);

impl LogStore for SharedLog {
    fn append(&mut self, line: &[u8]) -> io::Result<()> {
        self.0.lock().unwrap().append(line)
    }
    fn read_all(&mut self) -> io::Result<Vec<u8>> {
        self.0.lock().unwrap().read_all()
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.0.lock().unwrap().truncate(len)
    }
}

fn update(id: u128, node: u64, cost: u64) -> Command<P> {
    Command {
        id: CommandId(id),
        expected_version: Version(1),
        ops: vec![Op::UpdatePayload {
            id: NodeId(node),
            payload: P(cost),
        }],
    }
}

#[test]
fn replaying_the_log_always_reproduces_the_live_state() {
    loom::model(|| {
        let mut probe = SharedLog(loom::sync::Arc::new(loom::sync::Mutex::new(MemLog::new())));
        let (pd, _) = PersistedDag::<P, _>::open(probe.clone()).unwrap();
        pd.commit(Command {
            id: CommandId(0),
            expected_version: Version(0),
            ops: vec![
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
        })
        .unwrap();

        let pd = loom::sync::Arc::new(pd);
        let a = pd.clone();
        let b = pd.clone();
        let t1 = thread::spawn(move || {
            let _ = a.commit(update(1, 2, 5));
        });
        let t2 = thread::spawn(move || {
            let _ = b.commit(update(2, 2, 7));
        });
        t1.join().unwrap();
        t2.join().unwrap();

        let live = pd.snapshot();
        let bytes = probe.read_all().unwrap();
        let (replayed, _) = PersistedDag::<P, _>::open(MemLog::from_bytes(bytes)).unwrap();
        let replayed = replayed.snapshot();
        assert_eq!(live.version(), replayed.version());
        assert_eq!(live.agg(NodeId(1)), replayed.agg(NodeId(1)));
        assert_eq!(live.agg(NodeId(2)), replayed.agg(NodeId(2)));
    });
}
