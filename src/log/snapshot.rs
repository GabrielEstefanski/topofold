//! Standalone snapshot save and load. Deliberately unconnected to the
//! command log in this version: bounding replay time is done by saving a
//! snapshot, starting a fresh log, and [`crate::Dag::from_snapshot`].

use std::io;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::log::persist::PersistError;
use crate::{Node, NodeId, Op, Snapshot, Version};

pub(crate) const SNAPSHOT_FORMAT_VERSION: u64 = 1;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(bound(
    serialize = "N: serde::Serialize, N::Edge: serde::Serialize",
    deserialize = "N: serde::de::DeserializeOwned, N::Edge: serde::de::DeserializeOwned"
))]
struct SnapshotFile<N: Node> {
    format: u64,
    version: Version,
    nodes: Vec<(NodeId, N)>,
    edges: Vec<(NodeId, NodeId, N::Edge)>,
}

/// Serializes `snapshot` as one JSON document.
///
/// Aggregates are not stored: load recomputes them, so the file is
/// canonical (deterministic folds produce identical aggregates).
///
/// # Errors
///
/// `Serde` on serialization failure (IO errors surface through it).
pub fn save_snapshot<N, W>(snapshot: &Snapshot<N>, writer: W) -> Result<(), PersistError>
where
    N: Node + Serialize,
    N::Edge: Serialize,
    W: io::Write,
{
    let file = SnapshotFile::<N> {
        format: SNAPSHOT_FORMAT_VERSION,
        version: snapshot.version(),
        nodes: snapshot
            .nodes()
            .map(|id| {
                (
                    id,
                    snapshot.payload(id).expect("listed node exists").clone(),
                )
            })
            .collect(),
        edges: snapshot
            .nodes()
            .flat_map(|p| snapshot.children(p).map(move |(c, e)| (p, c, e.clone())))
            .collect(),
    };
    serde_json::to_writer(writer, &file).map_err(PersistError::Serde)
}

/// Loads a snapshot written by [`save_snapshot`], revalidating the DAG
/// (references, cycles) and recomputing every aggregate.
///
/// The stored version is trusted as an opaque optimistic-concurrency
/// token, not revalidated against the replayed ops: a file claiming
/// `u64::MAX` loads fine but makes the next commit panic on version
/// overflow.
///
/// # Errors
///
/// `Serde` for unreadable input, `UnsupportedFormat` for an unknown
/// format number, `InvalidSnapshot` when the content is not a valid DAG.
pub fn load_snapshot<N, R>(reader: R) -> Result<Snapshot<N>, PersistError>
where
    N: Node + DeserializeOwned,
    N::Edge: DeserializeOwned,
    R: io::Read,
{
    let file: SnapshotFile<N> = serde_json::from_reader(reader)?;
    if file.format != SNAPSHOT_FORMAT_VERSION {
        return Err(PersistError::UnsupportedFormat { found: file.format });
    }
    let mut ops: Vec<Op<N>> = Vec::with_capacity(file.nodes.len() + file.edges.len());
    for (id, payload) in file.nodes {
        ops.push(Op::AddNode { id, payload });
    }
    for (parent, child, edge) in file.edges {
        ops.push(Op::AddEdge {
            parent,
            child,
            edge,
        });
    }
    let (mut snapshot, _) = Snapshot::empty()
        .apply(ops)
        .map_err(|_| PersistError::InvalidSnapshot)?;
    snapshot.set_version(file.version);
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn corrupt_snapshot_is_rejected_not_repaired() {
        // An edge referencing a missing node must fail as InvalidSnapshot.
        let json = "{\"format\":1,\"version\":3,\"nodes\":[[1,5]],\"edges\":[[1,2,1]]}";
        assert!(matches!(
            load_snapshot::<P, _>(json.as_bytes()),
            Err(PersistError::InvalidSnapshot)
        ));
    }

    #[test]
    fn unknown_snapshot_format_is_rejected() {
        let json = "{\"format\":9,\"version\":0,\"nodes\":[],\"edges\":[]}";
        assert!(matches!(
            load_snapshot::<P, _>(json.as_bytes()),
            Err(PersistError::UnsupportedFormat { found: 9 })
        ));
    }
}
