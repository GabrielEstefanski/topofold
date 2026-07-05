//! Serialization round-trips for the public types.

#![cfg(feature = "serde")]

mod common;

use common::*;
use topofold::*;

#[test]
fn ids_serialize_as_bare_numbers() {
    assert_eq!(serde_json::to_string(&NodeId(7)).unwrap(), "7");
    assert_eq!(serde_json::to_string(&Version(3)).unwrap(), "3");
    assert_eq!(serde_json::to_string(&CommandId(9)).unwrap(), "9");
}

#[test]
fn command_round_trips_through_json() {
    let cmd = Command::<Part> {
        id: CommandId(1),
        expected_version: Version(0),
        ops: vec![
            Op::AddNode {
                id: NodeId(1),
                payload: Part { unit_cost: 10 },
            },
            Op::AddEdge {
                parent: NodeId(1),
                child: NodeId(1),
                edge: 2,
            },
        ],
    };
    let json = serde_json::to_string(&cmd).unwrap();
    let back: Command<Part> = serde_json::from_str(&json).unwrap();
    assert_eq!(serde_json::to_string(&back).unwrap(), json);
}

#[test]
fn ops_are_externally_tagged() {
    let op: Op<Part> = Op::AddNode {
        id: NodeId(1),
        payload: Part { unit_cost: 10 },
    };
    assert_eq!(
        serde_json::to_string(&op).unwrap(),
        "{\"AddNode\":{\"id\":1,\"payload\":{\"unit_cost\":10}}}"
    );
    let edge: Op<Part> = Op::AddEdge {
        parent: NodeId(1),
        child: NodeId(2),
        edge: 3,
    };
    assert_eq!(
        serde_json::to_string(&edge).unwrap(),
        "{\"AddEdge\":{\"parent\":1,\"child\":2,\"edge\":3}}"
    );
}

#[test]
fn receipt_field_names_are_stable() {
    let r = Receipt {
        version: Version(4),
        recomputed: 2,
        deduplicated: true,
    };
    assert_eq!(
        serde_json::to_string(&r).unwrap(),
        "{\"version\":4,\"recomputed\":2,\"deduplicated\":true}"
    );
}

#[test]
fn receipt_round_trips_through_json() {
    let r = Receipt {
        version: Version(4),
        recomputed: 2,
        deduplicated: true,
    };
    let json = serde_json::to_string(&r).unwrap();
    assert_eq!(serde_json::from_str::<Receipt>(&json).unwrap(), r);
}
