//! Concurrency model checking. Compiled only under RUSTFLAGS="--cfg loom";
//! the whole library then uses loom's Arc/Mutex/RwLock via src/sync.rs.

#![cfg(loom)]

use loom::thread;
use topofold::*;

#[derive(Clone)]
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

/// node 1 --(x2)--> node 2; agg(1) = 10 + 2 * agg(2).
fn seeded() -> Dag<P> {
    let dag = Dag::new();
    dag.commit(Command {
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
    dag
}

fn update(cmd: u128, cost: u64) -> Command<P> {
    Command {
        id: CommandId(cmd),
        expected_version: Version(1),
        ops: vec![Op::UpdatePayload {
            id: NodeId(2),
            payload: P(cost),
        }],
    }
}

#[test]
fn writers_with_same_expected_version_exactly_one_wins() {
    loom::model(|| {
        let dag = seeded();
        let d1 = dag.clone();
        let d2 = dag.clone();
        let t1 = thread::spawn(move || d1.commit(update(1, 5)));
        let t2 = thread::spawn(move || d2.commit(update(2, 7)));
        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        assert!(r1.is_ok() ^ r2.is_ok(), "exactly one writer must win");
        let s = dag.snapshot();
        assert_eq!(s.version(), Version(2));
        let winner_cost = if r1.is_ok() { 5 } else { 7 };
        assert_eq!(s.agg(NodeId(1)), Some(&(10 + 2 * winner_cost)));
    });
}

#[test]
fn reader_never_observes_torn_state() {
    loom::model(|| {
        let dag = seeded();
        let writer = dag.clone();
        let t = thread::spawn(move || {
            writer.commit(update(1, 5)).unwrap();
        });
        let s = dag.snapshot();
        match s.version() {
            Version(1) => assert_eq!(s.agg(NodeId(1)), Some(&12)),
            Version(2) => assert_eq!(s.agg(NodeId(1)), Some(&20)),
            v => panic!("impossible version {v:?}"),
        }
        t.join().unwrap();
    });
}

#[test]
fn duplicate_command_raced_applies_once() {
    loom::model(|| {
        let dag = seeded();
        let d1 = dag.clone();
        let d2 = dag.clone();
        let t1 = thread::spawn(move || d1.commit(update(7, 5)));
        let t2 = thread::spawn(move || d2.commit(update(7, 5)));
        let r1 = t1.join().unwrap().unwrap();
        let r2 = t2.join().unwrap().unwrap();
        assert_eq!(
            usize::from(r1.deduplicated) + usize::from(r2.deduplicated),
            1,
            "exactly one submission must be the applied one"
        );
        assert_eq!(dag.snapshot().version(), Version(2));
        assert_eq!(dag.snapshot().agg(NodeId(1)), Some(&20));
    });
}
