//! `connections.json`（schemaVersion 1；明文，不含任何密码类字段）。

use km_core::error::KmResult;
use km_core::model::ConnectionDetail;
use serde::{Deserialize, Serialize};

use crate::json_store::{JsonStore, LoadOutcome};

pub const FILE: &str = "connections.json";

#[derive(Debug, Default, Serialize, Deserialize)]
struct ConnectionsBody {
    #[serde(default)]
    connections: Vec<ConnectionDetail>,
}

pub fn load(json: &JsonStore) -> LoadOutcome<Vec<ConnectionDetail>> {
    let out = json.load::<ConnectionsBody>(FILE);
    LoadOutcome {
        value: out.value.connections,
        notice: out.notice,
    }
}

pub fn save(json: &JsonStore, list: &[ConnectionDetail]) -> KmResult<()> {
    json.save(
        FILE,
        &ConnectionsBody {
            connections: list.to_vec(),
        },
    )
}
