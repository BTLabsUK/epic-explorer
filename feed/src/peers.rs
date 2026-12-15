//! Nodes: the peers the node is connected to now, and every peer it has met in the last `SEEN_DAYS` days.
//! The node knows them by network address. Addresses are used here only to look up a place (country, city) in an
//! offline location file, and are never stored or sent on: the explorer shows places, versions and heights.
use crate::node::Res;
use crate::App;
use axum::body::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Deserialize)]
struct Names {
    names: Option<HashMap<String, String>>,
}
#[derive(Deserialize)]
struct Country {
    iso_code: Option<String>,
    names: Option<HashMap<String, String>>,
}
#[derive(Deserialize)]
struct Loc {
    latitude: Option<f64>,
    longitude: Option<f64>,
}
#[derive(Deserialize)]
struct Rec {
    city: Option<Names>,
    country: Option<Country>,
    location: Option<Loc>,
}

pub struct Geo(maxminddb::Reader<maxminddb::Mmap>);

impl Geo {
    pub fn open(path: &str) -> Option<Geo> {
        // mapped, not read in: only the pages a lookup touches take memory (the file is 127 MB)
        // Safety: the file must not be changed in place while it is mapped. It is only ever replaced by renaming a new
        // file over it (the monthly refresh), which leaves this mapping on the old one.
        match unsafe { maxminddb::Reader::open_mmap(path) } {
            Ok(r) => Some(Geo(r)),
            Err(e) => {
                eprintln!("location file {path}: {e}");
                None
            }
        }
    }

    /// Country, its ISO numeric id (what the world map is keyed by), city and rounded coordinates.
    fn place(&self, addr: &str) -> Option<Value> {
        let ip: IpAddr = addr.parse::<SocketAddr>().map(|a| a.ip()).or_else(|_| addr.parse()).ok()?;
        let rec: Rec = self.0.lookup(ip).ok()?.decode().ok()??;
        let (lat, lon) = (rec.location.as_ref()?.latitude?, rec.location.as_ref()?.longitude?);
        let c = rec.country?;
        let en = |n: Option<HashMap<String, String>>| n.and_then(|m| m.get("en").cloned());
        let country = en(c.names)?;
        let cc = c.iso_code?;
        let cid = isocountry::CountryCode::for_alpha2(&cc).ok().map(|k| format!("{:03}", k.numeric_id()))?;
        let city = rec.city.and_then(|x| en(x.names)).filter(|s| !s.is_empty()).unwrap_or_else(|| country.clone());
        Some(json!({ "country": country, "cid": cid, "cc": cc.to_lowercase(), "city": city, "lat": (lat * 100.0).round() / 100.0, "lon": (lon * 100.0).round() / 100.0 }))
    }
}

fn version(agent: &str) -> &str {
    let v = agent.trim().trim_start_matches("MW/Epic").trim();
    if v.is_empty() { "unknown" } else { v }
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// Rows for the connected list. Returns the rows and how many peers had no known place.
fn connected(geo: &Geo, peers: &[Value]) -> (Vec<Value>, usize) {
    let mut rows = Vec::new();
    for p in peers {
        let Some(mut row) = p["addr"].as_str().and_then(|a| geo.place(a)) else { continue };
        row["ver"] = json!(version(p["user_agent"].as_str().unwrap_or("")));
        row["height"] = json!(p["height"].as_u64().unwrap_or(0));
        row["dir"] = json!(p["direction"].as_str().unwrap_or(""));
        rows.push(row);
    }
    let lost = peers.len() - rows.len();
    (rows, lost)
}

/// How far back the seen list reaches, in days (also the length of its daily trend).
pub const SEEN_DAYS: i64 = 90;

/// Rows for the seen list: every peer the node last reached within `SEEN_DAYS` days.
fn seen(geo: &Geo, peers: &[Value], at: i64) -> (Vec<Value>, usize, usize) {
    let (mut rows, mut lost, mut day) = (Vec::new(), 0, 0);
    for p in peers {
        let last = p["last_connected"].as_i64().unwrap_or(0);
        if at - last > SEEN_DAYS * 86400 {
            continue;
        }
        if at - last <= 86400 {
            day += 1;
        }
        let Some(mut row) = p["addr"].as_str().and_then(|a| geo.place(a)) else {
            lost += 1;
            continue;
        };
        row["ver"] = json!(version(p["user_agent"].as_str().unwrap_or("")));
        row["hrs"] = json!(((at - last).max(0) as f64 / 360.0).round() / 10.0);
        rows.push(row);
    }
    (rows, lost, day)
}

/// Keeps `/api/nodes` fresh: the connected list every minute, the long list every six hours.
pub async fn run(app: Arc<App>, secret: String, geo: Geo, db_path: String) {
    let db = match crate::db::Db::open(&db_path) {
        Ok(d) => std::sync::Mutex::new(d),
        Err(e) => {
            eprintln!("nodes: {e}");
            return;
        }
    };
    let (mut long, mut long_at, mut long_lost): (Vec<Value>, i64, usize) = (Vec::new(), 0, 0);
    let mut last_point = 0i64;
    loop {
        let at = now();
        let r: Res<()> = async {
            if at - long_at >= 6 * 3600 {
                let all = app.node.owner_get("/v1/peers/all", &secret).await?;
                let (rows, lost, day) = seen(&geo, all.as_array().map(|a| a.as_slice()).unwrap_or(&[]), at);
                db.lock().unwrap().count_seen(at / 86400, day as i64)?;
                (long, long_at, long_lost) = (rows, at, lost);
            }
            let live = app.node.owner_get("/v1/peers/connected", &secret).await?;
            let (rows, lost) = connected(&geo, live.as_array().map(|a| a.as_slice()).unwrap_or(&[]));
            let total = rows.len() + lost;
            let (trend, days) = {
                let db = db.lock().unwrap();
                if at - last_point >= 1800 {
                    db.count_connected(at, total as i64)?;
                    last_point = at;
                }
                (db.connected_trend(at - 86400)?, db.seen_trend(at / 86400 - (SEEN_DAYS - 1))?)
            };
            let body = json!({
                "connected": { "updated": at, "tip": app.tip.load(std::sync::atomic::Ordering::Relaxed), "count": total, "unplaced": lost, "rows": rows, "trend": trend },
                "seen": { "updated": long_at, "count": long.len() + long_lost, "unplaced": long_lost, "rows": long, "trend": days },
            });
            *app.nodes.write().unwrap() = Bytes::from(serde_json::to_vec(&body)?);
            Ok(())
        }
        .await;
        if let Err(e) = r {
            eprintln!("nodes: {e}");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::version;

    #[test]
    fn versions_read_from_user_agents() {
        assert_eq!(version("MW/Epic 4.1.2"), "4.1.2");
        assert_eq!(version(""), "unknown");
    }
}
