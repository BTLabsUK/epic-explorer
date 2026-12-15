//! Nodes: the peers the node is connected to now, and every peer it has met in the last `SEEN_DAYS` days.
//! The node knows them by network address. Addresses are used here only to look up a place (country, city) in an
//! offline location file and to tell readings apart in memory; they are never stored or sent on: the explorer shows
//! places, versions and heights.
use crate::node::Res;
use crate::App;
use axum::body::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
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

/// A peer of the node's list as the seen list needs it.
struct Met {
    last: i64,
    ver: String,
    place: Option<Value>,
}

/// The seen list across readings. The node forgets a peer some two weeks after it last reached it; the feed then keeps
/// that peer itself (place, version, time; no address) until `SEEN_DAYS` have passed. Addresses are held in memory only:
/// the last reading's, to see which peers left the node's list and which are new to it, and those of peers kept in this
/// run, to drop a kept row when the node knows the peer again. Rows kept before a restart have no address: a peer new to
/// the node's list drops one with its place and version. For the first reading after a restart, "new" comes from how
/// many peers the node knew per place and version at the last reading (kept in `meta`, no addresses).
#[derive(Default)]
struct Memory {
    read: bool,
    prev: HashMap<String, Met>,
    kept: HashMap<String, (i64, i64)>,
}

fn seen_row(place: &Value, ver: &str, last: i64, at: i64) -> Value {
    let mut row = place.clone();
    row["ver"] = json!(ver);
    row["hrs"] = json!(((at - last).max(0) as f64 / 360.0).round() / 10.0);
    row
}

/// Place and version of a peer: all a row kept before a restart can be matched by.
fn key(ver: &str, place: Option<&Value>) -> String {
    format!("{ver} {}", place.map(|p| p.to_string()).unwrap_or_default())
}

/// Rows for the seen list: every peer the node last reached within `SEEN_DAYS` days, from the node's list and from the
/// feed's own kept peers. Returns the rows, how many had no known place and how many were reached in the last 24 h.
fn seen(geo: &Geo, peers: &[Value], at: i64, db: &crate::db::Db, mem: &mut Memory) -> Res<(Vec<Value>, usize, usize)> {
    let mut met = HashMap::new();
    for p in peers {
        let Some(addr) = p["addr"].as_str() else { continue };
        let last = p["last_connected"].as_i64().unwrap_or(0);
        met.insert(addr.to_string(), Met { last, ver: version(p["user_agent"].as_str().unwrap_or("")).to_string(), place: geo.place(addr) });
    }
    settle(met, at, db, mem)
}

/// The seen list from one reading of the node's list (by address).
fn settle(met: HashMap<String, Met>, at: i64, db: &crate::db::Db, mem: &mut Memory) -> Res<(Vec<Value>, usize, usize)> {
    // an empty list is a node that is starting or failed, not every peer gone: nothing is kept, dropped or counted
    if met.is_empty() {
        return Err("the node's peer list is empty".into());
    }
    let since = at - SEEN_DAYS * 86400;
    // peers the node has forgotten since the last reading
    // (an error leaves `prev` as it was, so the next try still sees what left; rows kept so far are in `kept`)
    for (addr, m) in &mem.prev {
        if m.last >= since && !met.contains_key(addr) && !mem.kept.contains_key(addr) {
            let id = db.keep_seen(m.last, &m.ver, m.place.as_ref())?;
            mem.kept.insert(addr.clone(), (id, m.last));
        }
    }
    // peers new to the node's list, per place and version
    let mut counts: HashMap<String, usize> = HashMap::new();
    for m in met.values() {
        *counts.entry(key(&m.ver, m.place.as_ref())).or_default() += 1;
    }
    let mut fresh: HashMap<String, usize> = HashMap::new();
    if mem.read {
        for (a, m) in &met {
            if !mem.prev.contains_key(a) && !mem.kept.contains_key(a) {
                *fresh.entry(key(&m.ver, m.place.as_ref())).or_default() += 1;
            }
        }
    } else if let Some(before) = db.meta("seen_prev")?.and_then(|s| serde_json::from_str::<HashMap<String, usize>>(&s).ok()) {
        // (no counts, or unreadable ones: nothing is known to be new, nothing is dropped)
        for (k, n) in &counts {
            let b = before.get(k).copied().unwrap_or(0);
            if *n > b {
                fresh.insert(k.clone(), n - b);
            }
        }
    }
    // kept rows the node knows again: by address when kept in this run, else by place and version
    let mut kept = db.seen_kept(since)?;
    let mine: HashMap<i64, &String> = mem.kept.iter().map(|(a, (id, _))| (*id, a)).collect();
    let mut drop = HashSet::new();
    for (id, _, ver, place) in &kept {
        let back = match mine.get(id) {
            Some(a) => met.contains_key(*a),
            None => fresh.get_mut(&key(ver, place.as_ref())).filter(|n| **n > 0).map(|n| *n -= 1).is_some(),
        };
        if back {
            drop.insert(*id);
        }
    }
    db.settle_seen(&drop.iter().copied().collect::<Vec<_>>(), &serde_json::to_string(&counts)?)?;
    kept.retain(|(id, ..)| !drop.contains(id));
    mem.kept.retain(|a, (_, last)| *last >= since && !met.contains_key(a));
    let (mut rows, mut lost, mut day) = (Vec::new(), 0, 0);
    for m in met.values().filter(|m| m.last >= since) {
        if at - m.last <= 86400 {
            day += 1;
        }
        match &m.place {
            Some(pl) => rows.push(seen_row(pl, &m.ver, m.last, at)),
            None => lost += 1,
        }
    }
    mem.prev = met;
    mem.read = true;
    for (_, last, ver, place) in kept {
        match place {
            Some(pl) => rows.push(seen_row(&pl, &ver, last, at)),
            None => lost += 1,
        }
    }
    Ok((rows, lost, day))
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
    let mut mem = Memory::default();
    loop {
        let at = now();
        let r: Res<()> = async {
            if at - long_at >= 6 * 3600 {
                let all = app.node.owner_get("/v1/peers/all", &secret).await?;
                let db = db.lock().unwrap();
                // a failed seen reading is tried again in a minute; the connected list goes on meanwhile
                match seen(&geo, all.as_array().map(|a| a.as_slice()).unwrap_or(&[]), at, &db, &mut mem) {
                    Ok((rows, lost, day)) => {
                        db.count_seen(at / 86400, day as i64)?;
                        (long, long_at, long_lost) = (rows, at, lost);
                    }
                    Err(e) => eprintln!("nodes: seen list: {e}"),
                }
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
    use super::*;
    use crate::db::Db;

    const DAY: i64 = 86400;
    const T: i64 = 1_800_000_000;

    #[test]
    fn versions_read_from_user_agents() {
        assert_eq!(version("MW/Epic 4.1.2"), "4.1.2");
        assert_eq!(version(""), "unknown");
    }

    /// How many nodes the seen list counts after a reading of (address, last reached, city).
    fn count(db: &Db, mem: &mut Memory, at: i64, list: &[(&str, i64, &str)]) -> usize {
        let met = list.iter().map(|&(a, last, city)| (a.to_string(), Met { last, ver: "4.1.2".into(), place: Some(json!({ "city": city })) })).collect();
        let (rows, lost, _) = settle(met, at, db, mem).unwrap();
        rows.len() + lost
    }

    // a and c share a place and a version; the node forgets a, the feed keeps it, the feed restarts
    fn forget_and_restart(db: &Db) -> Memory {
        let mut mem = Memory::default();
        assert_eq!(count(db, &mut mem, T, &[("a", T, "Oslo"), ("b", T, "Lima"), ("c", T, "Oslo")]), 3);
        assert_eq!(count(db, &mut mem, T + 20 * DAY, &[("b", T + 20 * DAY, "Lima"), ("c", T + 20 * DAY, "Oslo")]), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 1);
        Memory::default()
    }

    #[test]
    fn a_node_kept_before_a_restart_is_counted_once_when_it_comes_back() {
        let db = Db::memory().unwrap();
        let mut mem = forget_and_restart(&db);
        // c, known all along with the same place and version, does not stand for a
        assert_eq!(count(&db, &mut mem, T + 21 * DAY, &[("b", T + 21 * DAY, "Lima"), ("c", T + 21 * DAY, "Oslo")]), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 1);
        assert_eq!(count(&db, &mut mem, T + 22 * DAY, &[("a", T + 22 * DAY, "Oslo"), ("b", T + 22 * DAY, "Lima"), ("c", T + 22 * DAY, "Oslo")]), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 0);
    }

    #[test]
    fn a_node_that_comes_back_while_the_feed_is_down_is_counted_once() {
        let db = Db::memory().unwrap();
        let mut mem = forget_and_restart(&db);
        let all = [("a", T + 21 * DAY, "Oslo"), ("b", T + 21 * DAY, "Lima"), ("c", T + 21 * DAY, "Oslo")];
        assert_eq!(count(&db, &mut mem, T + 21 * DAY, &all), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 0);
        // and in the same run: a leaves, is kept, comes back
        assert_eq!(count(&db, &mut mem, T + 40 * DAY, &all[1..]), 3);
        assert_eq!(count(&db, &mut mem, T + 41 * DAY, &all), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 0);
    }

    #[test]
    fn an_empty_reading_or_unreadable_counts_drop_no_kept_node() {
        let db = Db::memory().unwrap();
        let mut mem = forget_and_restart(&db);
        // the node answers with no peers: the reading fails, the counts of the last good one stay
        assert!(settle(HashMap::new(), T + 21 * DAY, &db, &mut mem).is_err());
        let all = [("b", T + 22 * DAY, "Lima"), ("c", T + 22 * DAY, "Oslo")];
        assert_eq!(count(&db, &mut mem, T + 22 * DAY, &all), 3);
        assert_eq!(db.seen_kept(0).unwrap().len(), 1);
        // unreadable counts after a restart: nothing counts as new
        db.set_meta("seen_prev", "not json").unwrap();
        let mut mem = Memory::default();
        assert_eq!(count(&db, &mut mem, T + 23 * DAY, &[("b", T + 23 * DAY, "Lima"), ("c", T + 23 * DAY, "Oslo"), ("d", T + 23 * DAY, "Oslo")]), 4);
        assert_eq!(db.seen_kept(0).unwrap().len(), 1);
    }
}
