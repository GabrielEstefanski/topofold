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
fn receipt_round_trips_through_json() {
    let r = Receipt {
        version: Version(4),
        recomputed: 2,
        deduplicated: true,
    };
    let json = serde_json::to_string(&r).unwrap();
    assert_eq!(serde_json::from_str::<Receipt>(&json).unwrap(), r);
}
