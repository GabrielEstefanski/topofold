//! The user-implemented aggregation contract.

/// A node payload plus the aggregation over its children.
///
/// Contract:
/// - `fold` receives children sorted by ascending [`crate::NodeId`].
/// - `self` is the current payload; after an `UpdatePayload` op it is
///   already the updated value.
/// - `fold` must be deterministic: equal payload and children produce an
///   equal aggregate.
pub trait Node: Clone + Send + Sync + 'static {
    /// Data on a parent-to-child edge, e.g. a multiplicity.
    type Edge: Clone + Send + Sync + 'static;
    /// Aggregate rolled up from children, e.g. an effective quantity.
    type Agg: Clone + PartialEq + Send + Sync + 'static;
    /// Computes this node's aggregate from its payload and its children's
    /// edges and aggregates.
    fn fold(&self, children: &[(&Self::Edge, &Self::Agg)]) -> Self::Agg;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Cost(u64);

    impl Node for Cost {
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
    fn fold_combines_payload_and_children() {
        let agg = Cost(10).fold(&[(&2, &3), (&1, &4)]);
        assert_eq!(agg, 10 + 2 * 3 + 4);
    }
}
