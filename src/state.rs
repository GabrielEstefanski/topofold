//! Immutable snapshots and the working state used to build the next one.

use std::collections::{BTreeMap, BTreeSet};

use crate::{CommitError, Node, NodeId, Op, Version};

/// An immutable view of the DAG at one version.
///
/// A held snapshot never changes; commits publish new snapshots instead.
pub struct Snapshot<N: Node> {
    version: Version,
    nodes: BTreeMap<NodeId, N>,
    children: BTreeMap<NodeId, BTreeMap<NodeId, N::Edge>>,
    parents: BTreeMap<NodeId, BTreeSet<NodeId>>,
    aggs: BTreeMap<NodeId, N::Agg>,
}

impl<N: Node> Snapshot<N> {
    pub(crate) fn empty() -> Self {
        Snapshot {
            version: Version(0),
            nodes: BTreeMap::new(),
            children: BTreeMap::new(),
            parents: BTreeMap::new(),
            aggs: BTreeMap::new(),
        }
    }

    /// Applies `ops` in order and returns the next snapshot plus the
    /// number of fold calls. `self` is never modified; any error leaves
    /// no observable effect.
    pub(crate) fn apply(&self, ops: Vec<Op<N>>) -> Result<(Self, usize), CommitError> {
        let mut w = Working {
            nodes: self.nodes.clone(),
            children: self.children.clone(),
            parents: self.parents.clone(),
            aggs: self.aggs.clone(),
            dirty: BTreeSet::new(),
        };
        for op in ops {
            w.apply_op(op)?;
        }
        let recomputed = w.propagate();
        Ok((
            Snapshot {
                version: Version(self.version.0.checked_add(1).expect("version overflow")),
                nodes: w.nodes,
                children: w.children,
                parents: w.parents,
                aggs: w.aggs,
            },
            recomputed,
        ))
    }

    /// The version this snapshot represents.
    pub fn version(&self) -> Version {
        self.version
    }

    #[cfg(feature = "persist")]
    pub(crate) fn set_version(&mut self, version: Version) {
        self.version = version;
    }

    /// The node's current aggregate, or `None` if the node does not exist.
    pub fn agg(&self, id: NodeId) -> Option<&N::Agg> {
        self.aggs.get(&id)
    }

    /// The node's payload, or `None` if the node does not exist.
    pub fn payload(&self, id: NodeId) -> Option<&N> {
        self.nodes.get(&id)
    }

    /// Whether the node exists in this snapshot.
    pub fn contains(&self, id: NodeId) -> bool {
        self.nodes.contains_key(&id)
    }

    /// Number of nodes.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether the DAG has no nodes.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// All node ids in ascending order.
    pub fn nodes(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.keys().copied()
    }

    /// The node's children with edge data, ascending by child id.
    /// Empty for unknown nodes.
    pub fn children(&self, id: NodeId) -> impl Iterator<Item = (NodeId, &N::Edge)> + '_ {
        self.children
            .get(&id)
            .into_iter()
            .flat_map(|m| m.iter().map(|(&c, e)| (c, e)))
    }

    /// Topological order: every node appears after all of its parents,
    /// ties broken by ascending id.
    ///
    /// The order is materialized eagerly (O(n) upfront), not computed
    /// lazily as the iterator is consumed.
    pub fn topo_iter(&self) -> impl Iterator<Item = NodeId> {
        let mut indegree: BTreeMap<NodeId, usize> = self
            .nodes
            .keys()
            .map(|&n| (n, self.parents[&n].len()))
            .collect();
        let mut ready: BTreeSet<NodeId> = indegree
            .iter()
            .filter(|(_, &d)| d == 0)
            .map(|(&n, _)| n)
            .collect();
        let mut out = Vec::with_capacity(self.nodes.len());
        while let Some(n) = ready.pop_first() {
            out.push(n);
            for &c in self.children[&n].keys() {
                let d = indegree.get_mut(&c).unwrap();
                *d -= 1;
                if *d == 0 {
                    ready.insert(c);
                }
            }
        }
        out.into_iter()
    }

    /// Nodes reachable from `root` via child edges, ascending by id.
    /// Excludes `root`; empty for unknown nodes.
    ///
    /// The result set is materialized eagerly (O(n) upfront), not computed
    /// lazily as the iterator is consumed.
    pub fn descendants(&self, root: NodeId) -> impl Iterator<Item = NodeId> {
        let mut seen = BTreeSet::new();
        if self.nodes.contains_key(&root) {
            let mut stack = vec![root];
            while let Some(n) = stack.pop() {
                for &c in self.children[&n].keys() {
                    if seen.insert(c) {
                        stack.push(c);
                    }
                }
            }
        }
        seen.into_iter()
    }
}

struct Working<N: Node> {
    nodes: BTreeMap<NodeId, N>,
    children: BTreeMap<NodeId, BTreeMap<NodeId, N::Edge>>,
    parents: BTreeMap<NodeId, BTreeSet<NodeId>>,
    aggs: BTreeMap<NodeId, N::Agg>,
    dirty: BTreeSet<NodeId>,
}

impl<N: Node> Working<N> {
    fn apply_op(&mut self, op: Op<N>) -> Result<(), CommitError> {
        match op {
            Op::AddNode { id, payload } => {
                if self.nodes.contains_key(&id) {
                    return Err(CommitError::DuplicateNode(id));
                }
                self.nodes.insert(id, payload);
                self.children.insert(id, BTreeMap::new());
                self.parents.insert(id, BTreeSet::new());
                self.dirty.insert(id);
            }
            Op::RemoveNode { id } => {
                if !self.nodes.contains_key(&id) {
                    return Err(CommitError::UnknownNode(id));
                }
                if !self.children[&id].is_empty() || !self.parents[&id].is_empty() {
                    return Err(CommitError::NodeHasEdges(id));
                }
                self.nodes.remove(&id);
                self.children.remove(&id);
                self.parents.remove(&id);
                self.aggs.remove(&id);
                self.dirty.remove(&id);
            }
            Op::AddEdge {
                parent,
                child,
                edge,
            } => {
                if !self.nodes.contains_key(&parent) {
                    return Err(CommitError::UnknownNode(parent));
                }
                if !self.nodes.contains_key(&child) {
                    return Err(CommitError::UnknownNode(child));
                }
                if self.children[&parent].contains_key(&child) {
                    return Err(CommitError::DuplicateEdge { parent, child });
                }
                if parent == child || self.reaches(child, parent) {
                    return Err(CommitError::CycleDetected { parent, child });
                }
                self.children.get_mut(&parent).unwrap().insert(child, edge);
                self.parents.get_mut(&child).unwrap().insert(parent);
                self.dirty.insert(parent);
            }
            Op::RemoveEdge { parent, child } => {
                let had = self
                    .children
                    .get_mut(&parent)
                    .is_some_and(|m| m.remove(&child).is_some());
                if !had {
                    return Err(CommitError::UnknownEdge { parent, child });
                }
                self.parents.get_mut(&child).unwrap().remove(&parent);
                self.dirty.insert(parent);
            }
            Op::UpdatePayload { id, payload } => {
                if !self.nodes.contains_key(&id) {
                    return Err(CommitError::UnknownNode(id));
                }
                self.nodes.insert(id, payload);
                self.dirty.insert(id);
            }
        }
        Ok(())
    }

    fn reaches(&self, from: NodeId, target: NodeId) -> bool {
        let mut seen = BTreeSet::new();
        let mut stack = vec![from];
        while let Some(n) = stack.pop() {
            if n == target {
                return true;
            }
            for &c in self.children[&n].keys() {
                if seen.insert(c) {
                    stack.push(c);
                }
            }
        }
        false
    }

    /// Recomputes aggregates for the ancestor closure of the dirty set.
    ///
    /// Stable topological order (children first, ties by ascending id);
    /// each node folds at most once, and only if it is dirty or a child's
    /// aggregate changed; an unchanged result stops propagation upward
    /// through that node. Returns the number of fold calls.
    fn propagate(&mut self) -> usize {
        let mut affected = BTreeSet::new();
        let mut stack: Vec<NodeId> = self.dirty.iter().copied().collect();
        while let Some(n) = stack.pop() {
            if affected.insert(n) {
                stack.extend(self.parents[&n].iter().copied());
            }
        }

        let mut indegree: BTreeMap<NodeId, usize> = affected
            .iter()
            .map(|&n| {
                (
                    n,
                    self.children[&n]
                        .keys()
                        .filter(|c| affected.contains(c))
                        .count(),
                )
            })
            .collect();
        let mut ready: BTreeSet<NodeId> = indegree
            .iter()
            .filter(|(_, &d)| d == 0)
            .map(|(&n, _)| n)
            .collect();

        let mut changed = BTreeSet::new();
        let mut recomputed = 0;
        while let Some(n) = ready.pop_first() {
            let needs =
                self.dirty.contains(&n) || self.children[&n].keys().any(|c| changed.contains(c));
            if needs {
                let child_view: Vec<(&N::Edge, &N::Agg)> = self.children[&n]
                    .iter()
                    .map(|(c, e)| (e, &self.aggs[c]))
                    .collect();
                let new = self.nodes[&n].fold(&child_view);
                recomputed += 1;
                if self.aggs.get(&n) != Some(&new) {
                    self.aggs.insert(n, new);
                    changed.insert(n);
                }
            }
            for &p in &self.parents[&n] {
                if let Some(d) = indegree.get_mut(&p) {
                    *d -= 1;
                    if *d == 0 {
                        ready.insert(p);
                    }
                }
            }
        }
        recomputed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn add(id: u64) -> Op<P> {
        Op::AddNode {
            id: NodeId(id),
            payload: P(id),
        }
    }

    fn link(p: u64, c: u64) -> Op<P> {
        Op::AddEdge {
            parent: NodeId(p),
            child: NodeId(c),
            edge: 1,
        }
    }

    #[test]
    fn apply_builds_nodes_and_edges() {
        let (s, _) = Snapshot::empty()
            .apply(vec![add(1), add(2), link(1, 2)])
            .unwrap();
        assert_eq!(s.version, Version(1));
        assert_eq!(s.nodes.len(), 2);
        assert!(s.children[&NodeId(1)].contains_key(&NodeId(2)));
        assert!(s.parents[&NodeId(2)].contains(&NodeId(1)));
    }

    #[test]
    fn duplicate_node_rejected() {
        let err = Snapshot::<P>::empty()
            .apply(vec![add(1), add(1)])
            .err()
            .unwrap();
        assert_eq!(err, CommitError::DuplicateNode(NodeId(1)));
    }

    #[test]
    fn unknown_node_rejected() {
        let err = Snapshot::<P>::empty()
            .apply(vec![Op::UpdatePayload {
                id: NodeId(9),
                payload: P(0),
            }])
            .err()
            .unwrap();
        assert_eq!(err, CommitError::UnknownNode(NodeId(9)));
    }

    #[test]
    fn remove_node_with_edges_rejected() {
        let err = Snapshot::empty()
            .apply(vec![
                add(1),
                add(2),
                link(1, 2),
                Op::RemoveNode { id: NodeId(2) },
            ])
            .err()
            .unwrap();
        assert_eq!(err, CommitError::NodeHasEdges(NodeId(2)));
    }

    #[test]
    fn remove_edge_then_node_in_same_command_ok() {
        let ops = vec![
            add(1),
            add(2),
            link(1, 2),
            Op::RemoveEdge {
                parent: NodeId(1),
                child: NodeId(2),
            },
            Op::RemoveNode { id: NodeId(2) },
        ];
        let (s, _) = Snapshot::empty().apply(ops).unwrap();
        assert_eq!(s.nodes.len(), 1);
    }

    #[test]
    fn duplicate_and_unknown_edges_rejected() {
        let base = Snapshot::empty()
            .apply(vec![add(1), add(2), link(1, 2)])
            .unwrap()
            .0;
        assert_eq!(
            base.apply(vec![link(1, 2)]).err().unwrap(),
            CommitError::DuplicateEdge {
                parent: NodeId(1),
                child: NodeId(2)
            }
        );
        assert_eq!(
            base.apply(vec![Op::RemoveEdge {
                parent: NodeId(2),
                child: NodeId(1)
            }])
            .err()
            .unwrap(),
            CommitError::UnknownEdge {
                parent: NodeId(2),
                child: NodeId(1)
            }
        );
    }

    #[test]
    fn cycles_rejected() {
        let base = Snapshot::empty()
            .apply(vec![add(1), add(2), add(3), link(1, 2), link(2, 3)])
            .unwrap()
            .0;
        assert_eq!(
            base.apply(vec![link(3, 1)]).err().unwrap(),
            CommitError::CycleDetected {
                parent: NodeId(3),
                child: NodeId(1)
            }
        );
        assert_eq!(
            base.apply(vec![link(1, 1)]).err().unwrap(),
            CommitError::CycleDetected {
                parent: NodeId(1),
                child: NodeId(1)
            }
        );
    }

    fn agg(s: &Snapshot<P>, id: u64) -> u64 {
        *s.aggs.get(&NodeId(id)).unwrap()
    }

    #[test]
    fn new_nodes_get_aggregates() {
        let (s, n) = Snapshot::empty()
            .apply(vec![add(1), add(2), link(1, 2)])
            .unwrap();
        assert_eq!(agg(&s, 2), 2);
        assert_eq!(agg(&s, 1), 1 + 2);
        assert_eq!(n, 2);
    }

    #[test]
    fn diamond_folds_each_node_once() {
        // 1 -> 2 -> 4 and 1 -> 3 -> 4: updating 4 recomputes 4, 2, 3, 1.
        let base = Snapshot::empty()
            .apply(vec![
                add(1),
                add(2),
                add(3),
                add(4),
                link(1, 2),
                link(1, 3),
                link(2, 4),
                link(3, 4),
            ])
            .unwrap()
            .0;
        let (s, n) = base
            .apply(vec![Op::UpdatePayload {
                id: NodeId(4),
                payload: P(40),
            }])
            .unwrap();
        assert_eq!(n, 4);
        assert_eq!(agg(&s, 4), 40);
        assert_eq!(agg(&s, 2), 2 + 40);
        assert_eq!(agg(&s, 1), 1 + (2 + 40) + (3 + 40));
    }

    #[test]
    fn unchanged_aggregate_cuts_propagation() {
        let base = Snapshot::empty()
            .apply(vec![add(1), add(2), link(1, 2)])
            .unwrap()
            .0;
        // Same payload value: node 2 is dirty and folds, but its aggregate
        // is unchanged, so node 1 must not fold.
        let (s, n) = base
            .apply(vec![Op::UpdatePayload {
                id: NodeId(2),
                payload: P(2),
            }])
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(agg(&s, 1), 1 + 2);
    }

    #[test]
    fn untouched_region_not_recomputed() {
        let base = Snapshot::empty()
            .apply(vec![add(1), add(2), add(3), link(1, 2)])
            .unwrap()
            .0;
        let (_, n) = base
            .apply(vec![Op::UpdatePayload {
                id: NodeId(3),
                payload: P(30),
            }])
            .unwrap();
        assert_eq!(n, 1);
    }

    #[test]
    fn read_api_exposes_state() {
        let (s, _) = Snapshot::empty()
            .apply(vec![
                add(3),
                add(1),
                add(2),
                link(1, 2),
                link(1, 3),
                link(2, 3),
            ])
            .unwrap();
        assert_eq!(s.version(), Version(1));
        assert!(s.contains(NodeId(2)) && !s.contains(NodeId(9)));
        assert_eq!(s.len(), 3);
        assert_eq!(s.payload(NodeId(3)), Some(&P(3)));
        assert_eq!(
            s.nodes().collect::<Vec<_>>(),
            vec![NodeId(1), NodeId(2), NodeId(3)]
        );
        assert_eq!(
            s.children(NodeId(1)).map(|(c, _)| c).collect::<Vec<_>>(),
            vec![NodeId(2), NodeId(3)]
        );
        assert_eq!(s.children(NodeId(9)).count(), 0);
        assert_eq!(
            s.topo_iter().collect::<Vec<_>>(),
            vec![NodeId(1), NodeId(2), NodeId(3)]
        );
        assert_eq!(
            s.descendants(NodeId(1)).collect::<Vec<_>>(),
            vec![NodeId(2), NodeId(3)]
        );
        assert_eq!(s.descendants(NodeId(3)).count(), 0);
    }

    #[derive(Clone, Debug)]
    struct OrderProbe(u64);

    impl Node for OrderProbe {
        type Edge = ();
        type Agg = Vec<u64>;
        fn fold(&self, children: &[(&(), &Vec<u64>)]) -> Vec<u64> {
            let mut out: Vec<u64> = children
                .iter()
                .flat_map(|(_, a)| a.iter().copied())
                .collect();
            out.push(self.0);
            out
        }
    }

    #[test]
    fn fold_receives_children_in_ascending_id_order() {
        let ops = vec![
            Op::AddNode {
                id: NodeId(10),
                payload: OrderProbe(10),
            },
            Op::AddNode {
                id: NodeId(3),
                payload: OrderProbe(3),
            },
            Op::AddNode {
                id: NodeId(7),
                payload: OrderProbe(7),
            },
            Op::AddNode {
                id: NodeId(1),
                payload: OrderProbe(1),
            },
            Op::AddEdge {
                parent: NodeId(10),
                child: NodeId(7),
                edge: (),
            },
            Op::AddEdge {
                parent: NodeId(10),
                child: NodeId(1),
                edge: (),
            },
            Op::AddEdge {
                parent: NodeId(10),
                child: NodeId(3),
                edge: (),
            },
        ];
        let (s, _) = Snapshot::empty().apply(ops).unwrap();
        assert_eq!(s.agg(NodeId(10)), Some(&vec![1, 3, 7, 10]));
    }
}
