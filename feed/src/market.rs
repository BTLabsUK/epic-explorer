//! Price and pools: two things the chain itself does not know. They are read from outside on a timer and kept ready,
//! so a slow or failing source never slows a page.
//!
//! Price: one call every five minutes (FEED_PRICE_URL; by default CoinGecko's market entry for epic-cash, the source the
//! wallet uses). Pools: each pool's own statistics address every minute (FEED_POOLS, "Name=url;Name=url"; the defaults
//! are the two pools listed on status.btlabs.uk, which answer in the same shape).
use crate::node::Res;
use crate::App;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const PRICE: &str = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=epic-cash";
const POOLS: &str = "IniAku=https://epic.iniaku.my.id/api/pool/stats;Epicmine=https://api.epicmine.io/pool/getstats";

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// What the explorer shows of a price answer: dollars and the change over 24 hours, in percent.
pub fn price_of(v: &Value, at: i64) -> Option<Value> {
    let m = v.as_array()?.first()?;
    Some(json!({ "usd": m["current_price"].as_f64()?, "change": m["price_change_percentage_24h"].as_f64(), "at": at }))
}

/// What the explorer shows of a pool's statistics: hashrate per algorithm (hashes a second; graphs a second for
/// Cuckoo), miners online per algorithm, workers, the last block it found and its fee.
pub fn pool_of(name: &str, v: &Value, at: i64) -> Option<Value> {
    let d = if v.get("poolStats").is_some() { v } else { v.get("data")? };
    let (s, b) = (d.get("poolStats")?, &d["poolBlocks"]);
    // some pools send figures as text
    let num = |v: &Value| v.as_f64().or_else(|| v.as_str().and_then(|t| t.trim().parse().ok()));
    let n = |k: &str| num(&s[k]).unwrap_or(0.0);
    Some(json!({
        "name": name, "at": at,
        "rx": n("hashrateRandomX"), "pp": n("hashrateProgPow"), "ck": n("hashrateCuckoo"),
        "miners": { "rx": n("onlineRandomX") as i64, "pp": n("onlineProgPow") as i64, "ck": n("onlineCuckoo") as i64 },
        "users": n("activeUsers") as i64, "workers": n("activeWorkers") as i64,
        "last": num(&b["lastFound"]).map(|x| x as i64), "fee": num(&d["poolInfo"]["fee"]),
    }))
}

async fn get(http: &reqwest::Client, url: &str) -> Res<Value> {
    Ok(http.get(url).send().await?.error_for_status()?.json().await?)
}

pub async fn run(app: Arc<App>) {
    let http = match reqwest::Client::builder().timeout(Duration::from_secs(20)).user_agent("epic-explorer-feed").build() {
        Ok(h) => h,
        Err(e) => {
            eprintln!("market: {e}");
            return;
        }
    };
    let price_url = std::env::var("FEED_PRICE_URL").unwrap_or_else(|_| PRICE.to_string());
    let pools: Vec<(String, String)> = std::env::var("FEED_POOLS").unwrap_or_else(|_| POOLS.to_string())
        .split(';').filter_map(|p| p.split_once('=')).map(|(n, u)| (n.trim().to_string(), u.trim().to_string())).collect();
    let mut last: Vec<Value> = vec![Value::Null; pools.len()];
    let mut minute = 0u64;
    loop {
        let at = now();
        if minute % 5 == 0 && !price_url.is_empty() {
            match get(&http, &price_url).await.ok().and_then(|v| price_of(&v, at)) {
                Some(p) => *app.price.write().unwrap() = p,
                None => {
                    // a price older than half an hour is not shown as current
                    let mut p = app.price.write().unwrap();
                    if at - p["at"].as_i64().unwrap_or(0) > 1800 {
                        *p = Value::Null;
                    }
                }
            }
        }
        for (i, (name, url)) in pools.iter().enumerate() {
            match get(&http, url).await.ok().and_then(|v| pool_of(name, &v, at)) {
                Some(p) => last[i] = p,
                None => {
                    // a pool that stops answering keeps its last figures for a quarter of an hour, then shows as silent
                    if at - last[i]["at"].as_i64().unwrap_or(0) > 900 {
                        last[i] = json!({ "name": name, "silent": true });
                    }
                }
            }
        }
        *app.pools.write().unwrap() = Value::Array(last.iter().filter(|p| !p.is_null()).cloned().collect());
        // the first screen carries these figures: have it rebuilt now rather than at the next block
        app.dirty.store(true, std::sync::atomic::Ordering::Relaxed);
        app.kick.notify_one();
        minute += 1;
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_pool_shapes_and_the_price_are_read() {
        let bare = json!({ "poolInfo": { "fee": 0.25 }, "poolStats": { "activeUsers": 0, "activeWorkers": 0, "hashrateRandomX": 0, "hashrateProgPow": 0, "hashrateCuckoo": 0,
            "onlineRandomX": 0, "onlineProgPow": 0, "onlineCuckoo": 0 }, "poolBlocks": { "lastFound": 3796500 } });
        let p = pool_of("Epicmine", &bare, 7).unwrap();
        assert_eq!(p["last"], 3796500);
        assert_eq!(p["fee"], 0.25);
        let wrapped = json!({ "status": true, "data": { "poolInfo": { "fee": "2" }, "poolStats": { "activeUsers": 204, "activeWorkers": "1038", "hashrateRandomX": 16168610.99,
            "hashrateProgPow": 18347143226.17, "hashrateCuckoo": 60293.12, "onlineRandomX": 661, "onlineProgPow": 295, "onlineCuckoo": 82 }, "poolBlocks": { "lastFound": 3800974 } } });
        let p = pool_of("IniAku", &wrapped, 7).unwrap();
        assert_eq!(p["miners"]["rx"], 661);
        assert_eq!(p["workers"], 1038);
        assert_eq!(p["fee"], 2.0);
        assert!(pool_of("x", &json!({ "error": 1 }), 7).is_none());
        let price = price_of(&json!([{ "current_price": 0.894248, "price_change_percentage_24h": 8.55104 }]), 7).unwrap();
        assert_eq!(price["usd"], 0.894248);
        assert!(price_of(&json!({ "status": { "error_code": 429 } }), 7).is_none());
    }
}
