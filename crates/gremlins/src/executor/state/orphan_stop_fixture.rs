//! Physical setup for the persisted-stop handler contract.
use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::sync::Arc;

pub(in crate::executor::ownership) fn ordinary_disk(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Arc<dyn StateStore>) {
    let key = format!("orphan-stop-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let disk = FileSystemStateStore::create(&key, &recipe(&key), false).unwrap();
    (key, Arc::new(disk))
}
