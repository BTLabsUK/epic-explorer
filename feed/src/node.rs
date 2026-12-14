//! The Epic node, as the feed sees it: a few read-only calls on its foreign JSON-RPC and status endpoints.
//! Field names and shapes were read from a running 4.1.2 mainnet node (see tests/fixtures).
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Total difficulty so far, per proof-of-work type ("randomx", "progpow", "cuckatoo", "cuckaroo").
pub type Totals = HashMap<String, u64>;

#[derive(Deserialize, Debug, Clone)]
pub struct Header {
    pub hash: String,
    pub height: u64,
    pub previous: String,
    pub timestamp: String,
    pub proof: String,
    pub total_difficulty: Totals,
    /// Cuckoo graph size and the secondary-proof scaling, read by the old-explorer API (compat.rs)
    #[serde(default)]
    pub edge_bits: u64,
    #[serde(default)]
    pub secondary_scaling: u64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Kernel {
    pub excess: String,
    pub features: String,
    pub fee: u64,
    pub lock_height: u64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Output {
    pub commit: String,
    pub output_type: String,
    pub mmr_index: u64,
}

#[derive(Deserialize, Debug, Clone)]
pub struct Block {
    pub header: Header,
    pub inputs: Vec<String>,
    pub outputs: Vec<Output>,
    pub kernels: Vec<Kernel>,
}

/// 0 RandomX, 1 ProgPow, 2 Cuckoo (both cuckoo variants).
pub fn algo(proof: &str) -> u8 {
    match proof {
        "RandomX" => 0,
        "ProgPow" => 1,
        _ => 2,
    }
}

/// The difficulty of one block: how much its own algorithm's total grew over the block before it.
pub fn diff_of(algo: u8, now: &Totals, prev: &Totals) -> u64 {
    let d = |k: &str| now.get(k).copied().unwrap_or(0).saturating_sub(prev.get(k).copied().unwrap_or(0));
    match algo {
        0 => d("randomx"),
        1 => d("progpow"),
        _ => d("cuckatoo") + d("cuckaroo"),
    }
}

pub fn ts_of(s: &str) -> Res<i64> {
    Ok(chrono::DateTime::parse_from_rfc3339(s)?.timestamp())
}

#[derive(Clone)]
pub struct Node {
    /// the primary node first, then the fallback (if any)
    bases: Vec<String>,
    /// index into `bases` of the node the follower reads from now
    active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// the node whose owner API (peer lists) is read with the API secret: the first one unless set otherwise
    owner: String,
    http: reqwest::Client,
}

impl Node {
    /// `list`: one or more node URLs separated by commas or spaces, the preferred node first.
    pub fn new(list: &str) -> Self {
        // a call that never answers must not stall the follower for ever
        let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(60)).build().expect("http client");
        let bases: Vec<String> = list.split(|c: char| c == ',' || c.is_whitespace()).filter(|s| !s.is_empty()).map(|s| s.trim_end_matches('/').to_string()).collect();
        assert!(!bases.is_empty(), "EPIC_NODE is empty");
        let owner = bases[0].clone();
        Node { bases, owner, active: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)), http }
    }

    /// Read the owner API (peer lists) from this node instead of the first one. The secret is only ever sent there.
    pub fn with_owner(mut self, url: &str) -> Self {
        if !url.trim().is_empty() {
            self.owner = url.trim().trim_end_matches('/').to_string();
        }
        self
    }

    fn base(&self) -> &str {
        &self.bases[self.active.load(std::sync::atomic::Ordering::Relaxed).min(self.bases.len() - 1)]
    }

    /// The tip of one node, asked on its own with a short timeout (None: down or not answering).
    async fn probe(&self, base: &str) -> Option<u64> {
        let body = json!({ "jsonrpc": "2.0", "method": "get_tip", "params": [], "id": 1 });
        let r = self.http.post(format!("{base}/v2/foreign")).timeout(std::time::Duration::from_secs(5)).json(&body).send().await.ok()?;
        let v: Value = r.error_for_status().ok()?.json().await.ok()?;
        v["result"]["Ok"]["height"].as_u64()
    }

    /// Choose the node to read from. The preferred node is used while it answers and is level with the best tip seen
    /// (at most one block behind); otherwise the next one that answers with the highest tip. With one node this does nothing.
    /// A node that is down, still syncing or stopped for its bootstrap is passed over, and taken back when level again.
    pub async fn select(&self) {
        if self.bases.len() < 2 {
            return;
        }
        let tips: Vec<Option<u64>> = futures::future::join_all(self.bases.iter().map(|b| self.probe(b))).await;
        let best = tips.iter().flatten().max().copied();
        let Some(best) = best else { return }; // nothing answers: stay where we are
        let pick = tips.iter().position(|t| matches!(t, Some(h) if *h + 1 >= best)).unwrap_or(0);
        let old = self.active.swap(pick, std::sync::atomic::Ordering::Relaxed);
        if old != pick {
            eprintln!("node: reading from {} now (tips {:?})", self.bases[pick], tips);
        }
    }

    async fn rpc<T: DeserializeOwned>(&self, method: &str, params: Value) -> Res<T> {
        let body = json!({ "jsonrpc": "2.0", "method": method, "params": params, "id": 1 });
        let v: Value = self.http.post(format!("{}/v2/foreign", self.base())).json(&body).send().await?.error_for_status()?.json().await?;
        match v.get("result").and_then(|r| r.get("Ok")) {
            Some(ok) => Ok(serde_json::from_value(ok.clone())?),
            None => Err(format!("{method}: {}", v.get("result").or(v.get("error")).unwrap_or(&Value::Null)).into()),
        }
    }

    /// How many transactions wait in the node's pool for the next block.
    pub async fn pool_size(&self) -> Res<u64> {
        self.rpc("get_pool_size", json!([])).await
    }

    pub async fn tip_height(&self) -> Res<u64> {
        let v: Value = self.rpc("get_tip", json!([])).await?;
        v["height"].as_u64().ok_or_else(|| "get_tip: no height".into())
    }

    pub async fn header(&self, height: u64) -> Res<Header> {
        self.rpc("get_header", json!([height, null, null])).await
    }

    /// Full blocks for a height range. The node keeps full blocks for about a week unless it is an archive node;
    /// ask for at most 100 at a time (1000 took 18 s on the production machine, 100 took 0.3 s).
    pub async fn blocks(&self, from: u64, to: u64) -> Res<Vec<Block>> {
        self.rpc("get_blocks", json!([from, to, null, null])).await
    }

    /// A read on the node's owner side (the peer lists), which wants the node's API secret.
    /// The secret belongs to the owner node (see with_owner): it is never sent to another one.
    pub async fn owner_get(&self, path: &str, secret: &str) -> Res<Value> {
        Ok(self.http.get(format!("{}{path}", self.owner)).basic_auth("epic", Some(secret)).send().await?.error_for_status()?.json().await?)
    }

    /// Supply, connections and sync state, straight from the node.
    pub async fn status(&self) -> Res<Value> {
        Ok(self.http.get(format!("{}/v1/status", self.base())).send().await?.error_for_status()?.json().await?)
    }
}
