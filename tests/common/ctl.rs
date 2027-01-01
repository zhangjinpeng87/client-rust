// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
//! The module provides some utility functions to control and get information
//! from PD, using its HTTP API.

use std::collections::HashSet;

use tikv_client::Error;
use tikv_client::Key;

use super::pd_addrs;
use crate::common::Result;

async fn get_regions() -> Result<serde_json::Value> {
    let res = reqwest::get(format!("http://{}/pd/api/v1/regions", pd_addrs()[0]))
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;

    let body = res
        .text()
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    Ok(serde_json::from_str(body.as_ref()).unwrap_or_else(|err| {
        panic!("invalid body: {:?}, error: {:?}", body, err);
    }))
}

pub async fn get_region_count() -> Result<u64> {
    get_regions().await?["count"]
        .as_u64()
        .ok_or_else(|| Error::StringError("pd region count does not return an integer".to_owned()))
}

/// Splits regions, so that one begins with each of the keys, which are those that TiKV gets:
/// with the prefix of their keyspace.
pub async fn split_regions(keys: impl IntoIterator<Item = Key>) -> Result<()> {
    let hex = |key: Key| {
        let encoded: Vec<u8> = key.to_encoded().into();
        encoded
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<String>()
    };
    // PD fails to split at a key that a region begins with, such as one of an earlier run.
    let regions = get_regions().await?;
    let regions = regions["regions"].as_array().into_iter().flatten();
    let starts: HashSet<&str> = regions.filter_map(|r| r["start_key"].as_str()).collect();
    let keys = keys.into_iter().map(hex);
    let keys: Vec<String> = keys.filter(|key| !starts.contains(key.as_str())).collect();
    if keys.is_empty() {
        return Ok(());
    }
    let url = format!("http://{}/pd/api/v1/regions/split", pd_addrs()[0]);
    let request = serde_json::json!({ "split_keys": keys, "retry_limit": 10 });
    let response = reqwest::Client::new().post(url).json(&request).send().await;
    let response = response.map_err(|e| Error::StringError(e.to_string()))?;
    let done: serde_json::Value = response
        .json()
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    match done["processed-percentage"].as_u64() {
        Some(100) => Ok(()),
        _ => Err(Error::StringError(format!("PD did not split: {done}"))),
    }
}
