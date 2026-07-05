# topofold

[![ci](https://github.com/GabrielEstefanski/topofold/actions/workflows/ci.yml/badge.svg)](https://github.com/GabrielEstefanski/topofold/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/topofold.svg)](https://crates.io/crates/topofold)
[![docs.rs](https://img.shields.io/docsrs/topofold)](https://docs.rs/topofold)
[![license](https://img.shields.io/crates/l/topofold.svg)](#license)

Incremental fold propagation over a DAG, with optimistic concurrent
editing and idempotent, retry-safe commands. Small by design: no unsafe
code, no runtime dependencies.

The library maintains one aggregate per node, defined by a user-supplied
fold over the node's payload and its children. Commits are versioned
command batches: stale versions are rejected, replayed commands are
deduplicated, and every state transition is atomic.

## Quick start

```rust
use topofold::*;

#[derive(Clone)]
struct Cost(u64);

impl Node for Cost {
    type Edge = u32; // multiplicity
    type Agg = u64;  // rolled-up cost
    fn fold(&self, children: &[(&u32, &u64)]) -> u64 {
        self.0 + children.iter().map(|(m, a)| u64::from(**m) * **a).sum::<u64>()
    }
}

let dag = Dag::new();
dag.commit(Command {
    id: CommandId(1),
    expected_version: Version(0),
    ops: vec![
        Op::AddNode { id: NodeId(1), payload: Cost(10) },
        Op::AddNode { id: NodeId(2), payload: Cost(3) },
        Op::AddEdge { parent: NodeId(1), child: NodeId(2), edge: 2 },
    ],
}).unwrap();

assert_eq!(dag.snapshot().agg(NodeId(1)), Some(&16)); // 10 + 2 * 3
```

The same snippet is the crate-level doctest, so CI compiles and runs it.

## Persistence (feature `persist`)

Write-ahead command log in JSON Lines: `commit` serializes, appends with
fsync, then applies; reopening replays the log deterministically.

- One process, one writer per store: there is no file locking.
- Replay is O(n) in log lines; bound it by saving a snapshot, starting a
  fresh log, and `Dag::from_snapshot`.
- Rejected commands stay in the log and are re-rejected on replay.

## Guarantees

Every guarantee is an executable property. CI runs all of them on every
push; nothing below is claimed without a test behind it.

| # | Guarantee | Property | Where |
| -- | --------- | -------- | ----- |
| G1 | No committed state contains a cycle | topo order covers all nodes after arbitrary command sequences | `tests/props_core.rs` (test job) |
| G2 | Deterministic propagation order | same sequence, same state, bit for bit | `tests/props_core.rs` (test job) |
| G3 | Folds run at most once per commit, only when an input changed | fold-call log equals `Receipt::recomputed`, no duplicates | `tests/props_commands.rs` (test job) |
| G4 | Commands are idempotent under retry | resubmission returns the original receipt, state unchanged | `tests/props_commands.rs` (test job) |
| G5 | Rejected commits never touch state | multi-op commands rejected atomically, snapshot pointer identity across rejections | `tests/props_commands.rs` (test job) |
| G6 | Readers are isolated from in-flight commits | loom model checking of the commit/read handoff | `tests/loom.rs` (loom job) |
| G7 | Independent commands converge in any order | interleavings with conflict retries reach equal states | `tests/props_confluence.rs` (test job) |
| P1 | Acknowledged commits are durable (WAL: fsync before the engine) | acknowledged lines always present, IO faults never reach the engine | `tests/props_persist.rs` (test job, persist) |
| P2 | Replay reproduces state, receipts and rejections | full comparison after reopen | `tests/props_persist.rs` (test job, persist) |
| P3 | A torn tail is detected and dropped, never half-applied | truncation at arbitrary bytes | `tests/props_persist.rs` (test job, persist) |
| P4 | Deduplication survives restart | original receipts returned after replay | `tests/props_persist.rs` (test job, persist) |
| P5 | Snapshot save/load round-trips exactly | structural equality, recomputed aggregates | `tests/props_persist.rs` (test job, persist) |
| P6 | Log header integrity, versioned format | malformed/wrong-version/torn headers | `tests/props_persist.rs` (test job, persist) |

Plus the oracle property: incremental aggregates always equal a full
recomputation from scratch (`tests/props_core.rs`).

## Examples

Each example is a small instance of the generic trait:

```sh
cargo run --example bom_explosion   # multi-level quantity rollup
cargo run --example feature_flags   # effective-flag cascade, conflict detection
cargo run --example critical_path   # slowest-chain rollup
```

## Non-goals

- Async: the core is a synchronous in-memory engine.
- Benchmarks or performance claims: correctness only; commits clone
  state O(n), documented and accepted.
- Structural sharing: same reason.
- Automatic conflict merge: conflicts are detected and reported, merging
  is the caller's policy decision.
- Undo/history: the applied-command log exists for deduplication, not
  auditing; `prune_applied` shrinks it and only weakens dedup ergonomics,
  never safety (a pruned retry fails the version check).
- Cycle-tolerant modes, `no_std`, MSRV policy, fine-grained locking,
  logging/tracing integration, file locking / multi-process stores, log
  compaction (checkpoint truncation is the v0.3 candidate), replay
  diagnostics beyond `ReplayReport`.

## License

MIT OR Apache-2.0
