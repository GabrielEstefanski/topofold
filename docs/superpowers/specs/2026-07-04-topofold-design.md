# topofold: design spec

Date: 2026-07-04
Status: approved for planning

## What

A small Rust library for propagating changes through a DAG of user-defined
nodes: multi-level aggregation (fold in topological order), optimistic
concurrent editing with conflict detection, and retry-safe (idempotent)
commands. Every guarantee is an executable property in CI.

Provisional name: `topofold`. Alternatives if taken on crates.io: `dagprop`,
`rippledag`.

## Why

There is no small, well-validated Rust crate that solves cascade propagation
with explicit, tested guarantees. Graph crates (`petgraph`, `daggy`) give
structure, not propagation semantics. The deliverable is a public repo where
each guarantee maps to a property test and a CI job.

Clean-room constraint: generic DAG modeling only. No employer-specific
concepts anywhere (code, docs, tests, examples). BOM appears only as one
example instance of the generic trait.

## Scope decisions (settled)

- Time box: ~2 weeks part-time (20-30h), 10 sessions of 2-3h.
- Concurrency pillar: optimistic version-based conflict detection only.
  No automatic merge.
- Execution model: thread-safe shared structure. Readers take immutable
  snapshots; writers serialize through a commit path. Loom tests the
  commit/read handoff.
- Propagation semantics: generic aggregation via user trait, not fixed
  quantity rollup.
- Project motto: proven correctness, not speed. Optimization is out of
  scope for v1 (see non-goals). Early cutoff is in scope as a semantic
  guarantee (G3), not as a performance feature.

## Guarantees (the product)

Each row becomes a property test and a line in the README proof table
(guarantee -> property -> test file -> CI job).

| # | Guarantee | Proof |
| -- | --------- | ----- |
| G1 | Acyclicity: no committed state contains a cycle; a commit that would introduce one fails atomically | proptest: arbitrary command sequences, invariant checked after every commit |
| G2 | Deterministic order: recomputation in topological order with stable tie-break (node id); same state + same delta produces identical results | proptest: apply twice, compare |
| G3 | At-most-once with early cutoff: per commit, each affected node's fold runs at most once, and only if some child's aggregate changed | fold-call counter + proptest |
| G4 | Command idempotency: every command carries a client-supplied `CommandId`; resubmitting an applied command returns the original receipt without reapplying | proptest: random duplication in sequences, identical final state |
| G5 | Conflict detection, never corruption: commit with stale `expected_version` fails with `Conflict` and state is untouched (no partial application) | proptest: snapshot compare around rejected commits |
| G6 | Read isolation: a held snapshot never mutates; readers never observe intermediate propagation state | loom: interleavings of commit/read handoff |
| G7 | Confluence: independent commands applied in any order, with retries interleaved, converge to the same state | proptest: permutations of the same sequence |

Oracle property (the most valuable single test): incremental aggregates equal
a full recomputation from scratch, for any generated DAG and command sequence.

G7, operational definition (to prevent over-reading the claim):

- It applies to independent commands over the same initial state.
  Independent means the affected node/edge sets do not overlap in a way
  that changes each other's outcome.
- Version conflicts may occur during execution; the property test retries
  rejected commands with a refreshed `expected_version` (same `CommandId`,
  see the retry pattern in the commit pipeline) and evaluates convergence
  of the final states.

## Public API

Small by design.

```rust
pub trait Node: Clone + Send + Sync + 'static {
    type Edge: Clone + Send + Sync;            // e.g. multiplicity: u32
    type Agg: Clone + PartialEq + Send + Sync; // e.g. effective quantity
    fn fold(&self, children: &[(&Self::Edge, &Self::Agg)]) -> Self::Agg;
}

pub struct Dag<N: Node> { /* shared handle, cheap to clone across threads */ }

impl<N: Node> Dag<N> {
    pub fn snapshot(&self) -> Arc<Snapshot<N>>;
    pub fn commit(&self, cmd: Command<N>) -> Result<Receipt, CommitError>;
    pub fn prune_applied(&self, before: Version);
}

pub struct Command<N: Node> {
    pub id: CommandId,             // client-supplied, powers G4
    pub expected_version: Version, // powers G5
    pub ops: Vec<Op<N>>,           // AddNode, RemoveNode, AddEdge, RemoveEdge, UpdatePayload
}

pub struct Receipt {
    pub version: Version,
    pub recomputed: usize,
    pub deduplicated: bool,
}

impl<N: Node> Snapshot<N> {
    pub fn version(&self) -> Version;
    pub fn agg(&self, node: NodeId) -> Option<&N::Agg>;
    pub fn topo_iter(&self) -> impl Iterator<Item = NodeId>;
    pub fn descendants(&self, root: NodeId) -> impl Iterator<Item = NodeId>;
}
```

Identity and ordering rules (they back G2 and G4):

- `NodeId` is client-supplied in `AddNode`, not generated by the library.
  Retrying a creation command is then naturally idempotent and references
  in the same command batch are unambiguous.
- `fold` receives children sorted by ascending `NodeId`. Determinism (G2)
  requires a defined order; this is it.

`UpdatePayload` semantics:

- The payload is part of the node's state and is an input to `fold`:
  `self` in `fold(&self, children)` is the current (already updated)
  payload. The docs state this rule explicitly.
- `UpdatePayload` always marks the node itself dirty, even if the fold
  implementation happens to ignore the payload.

`CommandId` policy (idempotency-key semantics):

- If a `CommandId` is already in the applied log, the library does not
  compare the incoming ops against the original command. It returns the
  original receipt with `deduplicated: true`. The client is responsible
  for ensuring one `CommandId` always denotes the same semantic command.
- The applied log records applied commands only. A command rejected with
  `Conflict` is not logged; the intended retry pattern is to resubmit the
  same `CommandId` with a refreshed `expected_version`.

Multi-level BOM explosion lives in `examples/bom_explosion.rs` as a trait
instance (payload = part, edge = multiplicity, fold = quantity rollup),
roughly 40 lines. The core does not know what a BOM is.

Observability is limited to the `Receipt` (resulting version, fold count,
dedup flag): result auditability, not runtime tracing. No logging, metrics,
or tracing integration in v1.

## Commit pipeline

Stages; shared state is touched only in the last step.

1. Dedup check first: if `cmd.id` is in the applied log, return the original
   receipt with `deduplicated: true`. This happens before the version check,
   so a retry of an applied command succeeds even after the version advanced.
2. Version check: `expected_version` mismatch returns `Conflict { current }`.
3. Op validation against the snapshot: unknown node, duplicate id, orphan edge.
4. Cycle check for new edges (DFS restricted to the affected region).
5. Build the new state in private memory: clone node/edge maps, apply ops.
   Full O(n) clone per commit, documented limitation (no structural sharing).
6. Propagation, defined precisely (backs G3 and the oracle property):
   - The initial dirty set contains nodes whose payload changed
     (`UpdatePayload`, `AddNode`) and nodes whose child set changed
     (the parent side of every added or removed edge; parents of a
     removed node).
   - Recomputation walks the ancestors of the dirty set within the
     affected subgraph, in stable topological order (ties broken by
     ascending `NodeId`).
   - Each node is recomputed at most once per commit.
   - Early cutoff: if a node's recomputed `Agg` equals the previous one,
     its ancestors are not propagated through that path.
7. Atomic pointer swap + append `(cmd.id -> receipt)` to the applied log.

Failure at any stage before step 7 leaves state untouched. G5 atomicity holds
by construction (no rollback path, no partially visible state).

Concurrency: one commit `Mutex` serializes writers; the snapshot pointer sits
behind `RwLock<Arc<Snapshot>>` with `cfg(loom)` aliases for loom primitives.
Readers hold the lock only to clone the `Arc`, never while reading data.
No `unsafe` anywhere (stated in README).

Known limitation: the applied-command log grows unboundedly; mitigated by the
explicit `prune_applied(before_version)`. Pruning semantics, documented:

- `prune_applied` shrinks the deduplication window. A pruned `CommandId`
  that gets resubmitted is treated as a new, normal command.
- Safety is preserved even then: the original command advanced the version,
  so a stale retry carrying the original `expected_version` fails with
  `Conflict` instead of reapplying. The version check is the second line
  of defense; pruning degrades ergonomics (original receipt becomes a
  `Conflict` error), never safety.

## Testing

- proptest: sized random DAG generator + command sequences mixing valid,
  invalid, duplicated, and stale-version commands. Shrinking-friendly.
  Regressions persisted in `proptest-regressions/` and committed.
  Covers G1-G5, G7, and the oracle property.
- loom (3 tests, bounded preemptions):
  1. Two writers, same `expected_version`: exactly one `Ok`, one `Conflict`,
     consistent final state.
  2. Reader takes a snapshot during a commit: sees old or new state in full,
     never torn (G6).
  3. Same `CommandId` submitted from two threads: applied once (G4 under race).
- CI (GitHub Actions): `fmt` + `clippy -D warnings`; `cargo test` (includes
  proptest); loom in a separate job (`--release`, `LOOM_MAX_PREEMPTIONS=3`);
  `cargo doc` with warnings denied.

## Documentation conventions

- Rustdoc on every public item (traits, structs, enums, methods): a one-line
  summary plus the contract, meaning invariants, `# Errors` variants, and
  panic conditions if any. `# Examples` only where it clarifies usage.
- No narration of the obvious, no process comments, no AI-flavored filler.
  Internal comments only for non-obvious constraints the code cannot express.
- README: proof table (guarantee -> test -> CI job), non-goals list, example.
  No marketing adjectives; claims are backed by tests or deleted.

## Non-goals (v1)

Published in the README, each with one line of why: persistence, serde,
async, benchmarks or any performance claim, structural sharing, automatic
conflict merge, undo/history, cycle-tolerant modes, `no_std`, MSRV policy,
fine-grained per-node locking, logging/tracing integration.

Operational rule: any item exceeding 2x its estimate gets cut via the
pre-agreed fallback list: loom 3 tests -> 1; G7 full permutations -> adjacent
pairs; BOM example trimmed. Decided now so it is not renegotiated mid-build.

## Schedule (10 sessions, 2-3h each)

| Sessions | Deliverable |
| -------- | ----------- |
| 1-2 | Scaffolding, core types, snapshot, op validation, cycle check, unit tests |
| 3-4 | Propagation (topo + cutoff), oracle property |
| 5-6 | Command layer: version, conflict, dedup; proptests G1-G5, G7 |
| 7-8 | Concurrency layer, `cfg(loom)` shims, 3 loom tests (G6) |
| 9-10 | CI, README proof table, `examples/bom_explosion.rs`, rustdoc pass |

Stretch, only if time remains: publish `v0.1.0` on crates.io.

Definition of done: public repo with green CI, README proof table, BOM
example running. Nothing else counts as done.
