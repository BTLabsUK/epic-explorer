//! The old explorer's public API, kept alive for third parties (explorer.epiccash.com/api and
//! /epic_explorer/v1/blockchain_block/...). Field names, nesting and value types follow the answers of the old service
//! (tests/fixtures/compat); the values come from the feed's own copy of the chain and from the node's headers.
//!
//! - Counts, times, hashes and kernels come from SQLite (a read connection of its own, so a long chart query never holds up
//!   the explorer's pages).
//! - Total difficulties, edge bits and scaling come from node headers (`/v2/foreign` only). The newest few hundred are kept
//!   in memory (filled as blocks arrive and at start); older ones are fetched on demand into a small bounded cache.
//! - Plain-number answers use the old content types (some `text/html`, some `application/json`); everything else is JSON.
//!   GET only. A node that cannot be reached is a 502, a feed that has no blocks yet a 503.
//!
//! Environment: FEED_COMPAT_EPICMINE_URL (https://api.epicmine.io/pool/getstats), the pool stats `getepicmineapi` passes on.
use crate::db::Db;
use crate::node::{Header, Res, Totals};
use crate::App;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use chrono::{DateTime, Months, NaiveDate};
use futures::{StreamExt, TryStreamExt};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/* ---------------- state ---------------- */

/// Headers kept in memory: the newest `RECENT` heights always, and up to `OLDER` others (first in, first out).
const RECENT: u64 = 300;
const OLDER: usize = 2000;
/// Longest window a chart or a day count will look back (the answer for a longer one is cut to this).
const MAX_DAYS: i64 = 1100;
const CHART_TTL: Duration = Duration::from_secs(30);
const POOL_TTL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Heads {
    recent: BTreeMap<u64, Arc<Header>>,
    older: HashMap<u64, Arc<Header>>,
    order: VecDeque<u64>,
}

impl Heads {
    fn get(&self, h: u64) -> Option<Arc<Header>> {
        self.recent.get(&h).or_else(|| self.older.get(&h)).cloned()
    }

    fn put(&mut self, hd: Arc<Header>) {
        let h = hd.height;
        let top = self.recent.keys().next_back().copied().unwrap_or(0).max(h);
        if h + RECENT > top {
            self.recent.insert(h, hd);
            let keep_from = (top + 1).saturating_sub(RECENT);
            if self.recent.keys().next().is_some_and(|&lo| lo < keep_from) {
                self.recent = self.recent.split_off(&keep_from);
            }
        } else if self.older.insert(h, hd).is_none() {
            self.order.push_back(h);
            if self.order.len() > OLDER {
                if let Some(o) = self.order.pop_front() {
                    self.older.remove(&o);
                }
            }
        }
    }
}

/// Everything the old-API routes keep: their own database connection, the header cache, short-lived answer caches.
pub struct Compat {
    db: Mutex<Db>,
    heads: Mutex<Heads>,
    charts: Mutex<HashMap<String, (Instant, Bytes)>>,
    pool: tokio::sync::Mutex<Option<(Instant, Bytes)>>,
    http: reqwest::Client,
    pool_url: String,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl Compat {
    pub fn new(db: Db) -> Compat {
        let url = std::env::var("FEED_COMPAT_EPICMINE_URL").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "https://api.epicmine.io/pool/getstats".to_string());
        Compat {
            db: Mutex::new(db),
            heads: Mutex::new(Heads::default()),
            charts: Mutex::new(HashMap::new()),
            pool: tokio::sync::Mutex::new(None),
            http: reqwest::Client::builder().timeout(Duration::from_secs(10)).build().expect("http client"),
            pool_url: url,
        }
    }

    /// A header the follower has just seen: kept for the routes that need totals.
    pub fn put(&self, h: &Header) {
        lock(&self.heads).put(Arc::new(h.clone()));
    }
}

/// Fill the header cache with the newest blocks once the node answers.
pub async fn warm(app: Arc<App>) {
    loop {
        let r: Result<(), E> = async {
            let tip = app.node.tip_height().await.map_err(E::node)?;
            let from = tip.saturating_sub(RECENT - 1);
            let app = &app;
            futures::stream::iter(from..=tip).map(|h| async move { fetch(app, h, None).await }).buffered(16).try_collect::<Vec<_>>().await?;
            Ok(())
        }
        .await;
        match r {
            Ok(()) => return,
            Err(e) => eprintln!("compat warm-up: {}", e.msg()),
        }
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
}

/* ---------------- errors and answers ---------------- */

enum E {
    NotFound(String),
    Bad(String),
    Node(String),
    Starting,
    Internal(String),
}

impl E {
    fn node(e: impl std::fmt::Display) -> E {
        E::Node(e.to_string())
    }

    fn status(&self) -> StatusCode {
        match self {
            E::NotFound(_) => StatusCode::NOT_FOUND,
            E::Bad(_) => StatusCode::BAD_REQUEST,
            E::Node(_) => StatusCode::BAD_GATEWAY,
            E::Starting => StatusCode::SERVICE_UNAVAILABLE,
            E::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn msg(&self) -> String {
        match self {
            E::NotFound(m) | E::Bad(m) => m.clone(),
            E::Node(_) => "Node unavailable, retry shortly".into(),
            E::Starting => "The explorer has no blocks yet, retry shortly".into(),
            E::Internal(_) => "Internal Server Error".into(),
        }
    }

    fn log(&self) {
        if let E::Node(m) | E::Internal(m) = self {
            eprintln!("compat: {m}");
        }
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for E {
    fn from(e: Box<dyn std::error::Error + Send + Sync>) -> E {
        E::Internal(e.to_string())
    }
}

const JSON: &str = "application/json; charset=utf-8";
const HTML: &str = "text/html; charset=utf-8";
const PLAIN: &str = "text/plain; charset=utf-8";
const SHORT: &str = "public, max-age=5";

fn reply(status: StatusCode, ctype: &'static str, cache: &'static str, body: impl Into<axum::body::Body>) -> Response {
    (status, [(header::CONTENT_TYPE, ctype), (header::CACHE_CONTROL, cache)], body.into()).into_response()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// The old envelope around a good answer.
fn envelope(message: &str, response: Value) -> Value {
    json!({ "status": 200, "timestamp": now_ms(), "message": message, "response": response })
}

fn ok(message: &str, response: Value, cache: &'static str) -> Response {
    reply(StatusCode::OK, JSON, cache, envelope(message, response).to_string())
}

/// The old envelope around a failure: status, timestamp, message.
fn env_err(e: E) -> Response {
    e.log();
    let body = json!({ "status": e.status().as_u16(), "timestamp": now_ms(), "message": e.msg() });
    reply(e.status(), JSON, "no-store", body.to_string())
}

fn plain_err(e: E) -> Response {
    e.log();
    reply(e.status(), PLAIN, "no-store", e.msg())
}

/// The `/api?q=getkernel` answers carry `{"error": ...}` (the shape of the old kernel service).
fn kernel_err(status: StatusCode, v: Value) -> Response {
    reply(status, JSON, "no-store", v.to_string())
}

/// A whole number is written without a fraction, as the old service did.
fn num(f: f64) -> Value {
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 9e15 {
        json!(f as i64)
    } else {
        json!(f)
    }
}

/* ---------------- database access ---------------- */

/// Run a read on the compat connection off the async threads.
async fn dbq<T: Send + 'static>(a: &Arc<App>, f: impl FnOnce(&Db) -> Res<T> + Send + 'static) -> Result<T, E> {
    let a = a.clone();
    let r = tokio::task::spawn_blocking(move || {
        let g = lock(&a.compat.db);
        f(&g)
    })
    .await
    .map_err(|e| E::Internal(e.to_string()))?;
    Ok(r?)
}

struct Row {
    height: u64,
    hash: String,
    ts: i64,
    algo: u8,
    kernels: Option<i64>,
    inputs: Option<i64>,
    outputs: Option<i64>,
}

const COLS: &str = "height, hash, ts, algo, kernels, inputs, outputs";

fn read_row(r: &rusqlite::Row) -> rusqlite::Result<Row> {
    Ok(Row {
        height: r.get(0)?,
        hash: hex::encode(r.get::<_, Vec<u8>>(1)?),
        ts: r.get(2)?,
        algo: r.get(3)?,
        kernels: r.get(4)?,
        inputs: r.get(5)?,
        outputs: r.get(6)?,
    })
}

fn row_at(db: &Db, h: u64) -> Res<Option<Row>> {
    Ok(db.0.query_row(&format!("SELECT {COLS} FROM blocks WHERE height = ?1"), [h], read_row).optional()?)
}

/// Rows for heights lo..=hi, oldest first.
fn rows_in(db: &Db, lo: u64, hi: u64) -> Res<Vec<Row>> {
    let mut q = db.0.prepare_cached(&format!("SELECT {COLS} FROM blocks WHERE height BETWEEN ?1 AND ?2 ORDER BY height"))?;
    let v = q.query_map(params![lo, hi], read_row)?.collect::<Result<Vec<_>, _>>()?;
    Ok(v)
}

/// Lowest and highest height stored (the feed fills without gaps, so everything between is there).
fn span(db: &Db) -> Res<Option<(u64, u64)>> {
    let (lo, hi): (Option<u64>, Option<u64>) = db.0.query_row("SELECT MIN(height), MAX(height) FROM blocks", [], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(lo.zip(hi))
}

/// The first height whose block is at or after a time, by halving the height range (there is no index on time).
fn first_height_from(db: &Db, ts: i64) -> Res<Option<u64>> {
    let Some((mut lo, mut hi)) = span(db)? else { return Ok(None) };
    if db.time_of(hi)?.is_none_or(|t| t < ts) {
        return Ok(None);
    }
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if db.time_of(mid)?.is_some_and(|t| t >= ts) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    // block times are not strictly in order: look a little further back, the time test below sorts it out
    Ok(Some(lo.saturating_sub(100)))
}

/// Blocks per UTC day and algorithm [RandomX, ProgPow, Cuckoo] with time in `lo..=hi` (genesis left out).
fn day_counts(db: &Db, lo: i64, hi: i64) -> Res<Vec<(i64, [i64; 3])>> {
    let Some(h0) = first_height_from(db, lo)? else { return Ok(Vec::new()) };
    let mut q = db.0.prepare_cached(
        "SELECT ts / 86400, SUM(algo = 0), SUM(algo = 1), SUM(algo = 2) FROM blocks WHERE height >= ?1 AND height > 0 AND ts >= ?2 AND ts <= ?3 GROUP BY 1 ORDER BY 1",
    )?;
    let v = q.query_map(params![h0, lo, hi], |r| Ok((r.get(0)?, [r.get(1)?, r.get(2)?, r.get(3)?])))?.collect::<Result<Vec<_>, _>>()?;
    Ok(v)
}

/// Average seconds between blocks over the last 1440 (about a day).
fn avg_blocktime(db: &Db) -> Res<f64> {
    let Some((mn, mx)) = span(db)? else { return Ok(60.0) };
    let from = mx.saturating_sub(1440).max(mn);
    match (row_at(db, from)?, row_at(db, mx)?) {
        (Some(a), Some(b)) if b.height > a.height && b.ts > a.ts => Ok((b.ts - a.ts) as f64 / (b.height - a.height) as f64),
        _ => Ok(60.0),
    }
}

fn is_hex(s: &str, n: usize) -> bool {
    s.len() == n && s.bytes().all(|c| c.is_ascii_hexdigit())
}

fn features(coinbase: bool, lock_height: i64) -> &'static str {
    if coinbase {
        "Coinbase"
    } else if lock_height > 0 {
        "HeightLocked"
    } else {
        "Plain"
    }
}

/// A block's kernels, outputs and inputs in the old shapes, and the fees it paid (in the node's smallest unit).
fn parts(db: &Db, h: u64) -> Res<(Vec<Value>, Vec<Value>, Vec<Value>, u64)> {
    let mut fee_sum = 0u64;
    let mut q = db.0.prepare_cached("SELECT excess, fee, coinbase, lock_height FROM kernels WHERE height = ?1 ORDER BY excess")?;
    let kernels = q
        .query_map([h], |r| Ok((hex::encode(r.get::<_, Vec<u8>>(0)?), r.get::<_, i64>(1)?, r.get::<_, bool>(2)?, r.get::<_, i64>(3)?)))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|(excess, fee, cb, lock)| {
            fee_sum += fee.max(0) as u64;
            json!({ "Features": features(cb, lock), "Fee": num(fee as f64 / 1e8), "LockHeight": lock, "Excess": excess })
        })
        .collect();
    let mut q = db.0.prepare_cached("SELECT commitment, coinbase, mmr, spent_at FROM outputs WHERE height = ?1 ORDER BY mmr")?;
    let outputs = q
        .query_map([h], |r| Ok((hex::encode(r.get::<_, Vec<u8>>(0)?), r.get::<_, bool>(1)?, r.get::<_, i64>(2)?, r.get::<_, Option<i64>>(3)?)))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|(commit, cb, mmr, spent)| {
            // the proof, its hash and the Merkle proof are not kept by the feed
            json!({ "OutputType": if cb { "Coinbase" } else { "Transaction" }, "Commit": commit, "Spent": spent.is_some(), "ProofHash": null, "MerkleProof": null, "Proof": null, "MmrIndex": mmr })
        })
        .collect();
    // outputs spent in a block the feed does not know are marked with height 0 and are not inputs of anything
    let mut q = db.0.prepare_cached("SELECT commitment FROM outputs WHERE spent_at = ?1 AND ?1 > 0 ORDER BY commitment")?;
    let inputs = q.query_map([h], |r| Ok(json!({ "Data": hex::encode(r.get::<_, Vec<u8>>(0)?) })))?.collect::<Result<Vec<_>, _>>()?;
    Ok((kernels, outputs, inputs, fee_sum))
}

/* ---------------- node headers ---------------- */

/// A header by height: from memory when it is there (and is the block the database has, when that is known), else from the node.
async fn fetch(a: &Arc<App>, h: u64, want: Option<&str>) -> Result<Arc<Header>, E> {
    if let Some(x) = lock(&a.compat.heads).get(h) {
        if want.is_none_or(|w| w == x.hash) {
            return Ok(x);
        }
    }
    let x = Arc::new(a.node.header(h).await.map_err(E::node)?);
    lock(&a.compat.heads).put(x.clone());
    Ok(x)
}

struct Tip {
    height: u64,
    head: Arc<Header>,
    prev: Option<Arc<Header>>,
}

async fn tip(a: &Arc<App>) -> Result<Tip, E> {
    let (height, hash) = dbq(a, |db| db.tip()).await?.ok_or(E::Starting)?;
    let head = fetch(a, height, Some(&hash)).await?;
    let prev = if height > 0 { Some(fetch(a, height - 1, None).await?) } else { None };
    Ok(Tip { height, head, prev })
}

/* ---------------- the numbers ---------------- */

const DAY: u64 = 1440;
const ERA1: u64 = DAY * 334;
const ERA2: u64 = ERA1 + DAY * 470;
const ERA3: u64 = ERA2 + DAY * 601;
const ERA4: u64 = ERA3 + DAY * 800;
const ERA5: u64 = ERA4 + DAY * 1019;
const ERA6: u64 = DAY * 1460;
const ERAS: [(u64, f64); 5] = [(ERA1, 16.0), (ERA2, 8.0), (ERA3, 4.0), (ERA4, 2.0), (ERA5, 1.0)];

/// The reward of the block at a height (the old service's formula).
fn reward(h: u64) -> f64 {
    if h == 0 {
        return 0.0;
    }
    for (end, r) in ERAS {
        if h <= end {
            return r;
        }
    }
    let exp = (h - (ERA5 - 1)) / ERA6;
    0.15625 / 2f64.powi(exp.min(1000) as i32)
}

/// Coins in existence at a height: every block's reward added up.
fn supply(h: u64) -> f64 {
    let (mut s, mut lo) = (0.0, 0u64);
    for (end, r) in ERAS {
        if h <= lo {
            return s;
        }
        s += (h.min(end) - lo) as f64 * r;
        lo = end;
    }
    let mut k = 0;
    while lo < h && k < 40 {
        let end = ERA5 - 1 + (k + 1) * ERA6 - 1;
        s += (h.min(end) - lo) as f64 * 0.15625 / 2f64.powi(k as i32);
        lo = end;
        k += 1;
    }
    s
}

fn tot(t: &Totals, k: &str) -> u64 {
    t.get(k).copied().unwrap_or(0)
}

/// [cuckaroo, cuckatoo, progpow, randomx]
fn four(t: &Totals) -> [u64; 4] {
    [tot(t, "cuckaroo"), tot(t, "cuckatoo"), tot(t, "progpow"), tot(t, "randomx")]
}

/// What each algorithm's total grew by over this block.
fn block_diffs(now: &Header, prev: Option<&Header>) -> [u64; 4] {
    let n = four(&now.total_difficulty);
    let p = prev.map(|p| four(&p.total_difficulty)).unwrap_or([0; 4]);
    [n[0].saturating_sub(p[0]), n[1].saturating_sub(p[1]), n[2].saturating_sub(p[2]), n[3].saturating_sub(p[3])]
}

fn proof_name(algo: u8) -> &'static str {
    ["RandomX", "ProgPow", "Cuckoo"][algo.min(2) as usize]
}

fn clock(ts: i64, fmt: &str) -> String {
    DateTime::from_timestamp(ts, 0).map(|d| d.format(fmt).to_string()).unwrap_or_default()
}

/// (first two characters, last two, the 60 in between as six-character colours) of a block hash.
fn hash_bits(hash: &str) -> (String, String, Vec<String>) {
    let part = |a: usize, b: usize| hash.get(a..b).unwrap_or("").to_string();
    let mid = part(2, 62);
    let colours = mid.as_bytes().chunks(6).map(|c| format!("#{}", String::from_utf8_lossy(c))).collect();
    (part(0, 2), part(62, 64), colours)
}

/// "1d 2h 3m 4s " (every part that is not zero, each followed by a space): how long ago, as the old list showed it.
fn age(secs: i64) -> String {
    let s = secs.unsigned_abs();
    let (d, h, m, s) = (s / 86400, s % 86400 / 3600, s % 3600 / 60, s % 60);
    let mut out = String::new();
    for (n, u) in [(d, 'd'), (h, 'h'), (m, 'm'), (s, 's')] {
        if n > 0 {
            out.push_str(&format!("{n}{u} "));
        }
    }
    out
}

fn count(c: Option<i64>) -> String {
    c.unwrap_or(0).to_string()
}

/// One entry of the block list. `newer_ts` is the time of the block above it in the same page (none for the first).
fn list_item(row: &Row, head: &Header, prev: Option<&Header>, newer_ts: Option<i64>, now: i64) -> Value {
    let [ro, ct, pp, rx] = block_diffs(head, prev);
    let t = four(&head.total_difficulty);
    let (start, end, array) = hash_bits(&row.hash);
    let name = proof_name(row.algo);
    json!({
        "hash": row.hash, "timestamp": clock(row.ts, "%Y-%m-%dT%H:%M:%S.000Z"),
        "total_difficulty_cuckaroo": t[0].to_string(), "total_difficulty_cuckatoo": t[1].to_string(),
        "total_difficulty_progpow": t[2].to_string(), "total_difficulty_randomx": t[3].to_string(),
        "previous_id": head.previous, "height": row.height, "edge_bits": head.edge_bits, "proof": name,
        "secondary_scaling": head.secondary_scaling.to_string(),
        "block_difficulty_cuckaroo": ro.to_string(), "block_difficulty_cuckatoo": ct.to_string(),
        "block_difficulty_progpow": pp.to_string(), "block_difficulty_randomx": rx.to_string(),
        "block_id": row.hash, "input_count": count(row.inputs), "kernal_count": count(row.kernels), "output_count": count(row.outputs),
        "powalgo": name, "algo": name, "TotalCuckoo": t[0] + t[1],
        "timetaken": newer_ts.map(|n| n - row.ts),
        "target_difficulty_cuckaroo": ro, "target_difficulty_cuckatoo": ct, "target_difficulty_progpow": pp, "target_difficulty_randomx": rx,
        "hashstart": start, "hashend": end, "hasharray": array, "age": age(now - row.ts),
    })
}

/// The `BlockchainBlockFetchQuery` part of a block answer.
fn detail_head(row: &Row, head: &Header, prev: Option<&Header>, fee_units: u64) -> Value {
    let [ro, ct, pp, rx] = block_diffs(head, prev);
    let t = four(&head.total_difficulty);
    let (start, end, array) = hash_bits(&row.hash);
    json!({
        "Hash": row.hash, "Height": row.height, "Timestamp": clock(row.ts, "%m-%d-%Y, %H:%M:%S UTC"),
        "TotalDifficultyCuckaroo": t[0].to_string(), "TotalDifficultyCuckatoo": t[1].to_string(),
        "TotalDifficultyProgpow": t[2].to_string(), "TotalDifficultyRandomx": t[3].to_string(),
        "BlockDifficultyCuckaroo": ro.to_string(), "BlockDifficultyCuckatoo": ct.to_string(),
        "BlockDifficultyProgpow": pp.to_string(), "BlockDifficultyRandomx": rx.to_string(),
        "PreviousId": head.previous, "EdgeBits": head.edge_bits, "Proof": proof_name(row.algo),
        "SecondaryScaling": head.secondary_scaling.to_string(), "TotalCuckoo": t[0] + t[1], "BlockReward": num(reward(row.height)),
        "TargetDifficultyCuckaroo": ro, "TargetDifficultyCuckatoo": ct, "TargetDifficultyProgpow": pp, "TargetDifficultyRandomx": rx,
        "Fee": num(fee_units as f64 / 1e8), "hashstart": start, "hashend": end, "hasharray": array,
    })
}

/// jw-paginate, as the old list used it (ten page links around the current page).
fn paginate(total: u64, current: i64, size: u64) -> Value {
    const MAX_PAGES: u64 = 10;
    let size = size.max(1);
    let total_pages = total.div_ceil(size).max(1);
    let cur = current.clamp(1, total_pages as i64) as u64;
    let (start, end) = if total_pages <= MAX_PAGES {
        (1, total_pages)
    } else {
        let (before, after) = (MAX_PAGES / 2, MAX_PAGES.div_ceil(2) - 1);
        if cur <= before {
            (1, MAX_PAGES)
        } else if cur + after >= total_pages {
            (total_pages - MAX_PAGES + 1, total_pages)
        } else {
            (cur - before, cur + after)
        }
    };
    let start_index = (cur - 1) * size;
    let end_index = (start_index + size - 1).min(total.saturating_sub(1));
    json!({
        "totalItems": total, "currentPage": cur, "pageSize": size, "totalPages": total_pages, "startPage": start, "endPage": end,
        "startIndex": start_index, "endIndex": end_index, "pages": (start..=end).collect::<Vec<u64>>(),
    })
}

/// JavaScript's parseInt: the whole number at the start of the text, if there is one.
fn parse_int(s: &str) -> Option<i64> {
    let s = s.trim_start();
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    let n = digits.parse::<i64>().unwrap_or(i64::MAX);
    Some(if neg { -n } else { n })
}

/* ---------------- time windows for the charts ---------------- */

fn midnight(ts: i64) -> i64 {
    ts - ts.rem_euclid(86400)
}

/// The start of a window like "1 week", "30 days" or "2 months", counted back from midnight today (UTC), as the old
/// query did with `current_date - interval '...'`. None when the text is not an interval.
fn window_start(interval: &str, now: i64) -> Option<i64> {
    let today = midnight(now);
    let toks: Vec<&str> = interval.split_whitespace().collect();
    if toks.is_empty() || toks.len() % 2 != 0 {
        return None;
    }
    let (mut months, mut secs) = (0u32, 0i64);
    for p in toks.chunks(2) {
        let n: u32 = p[0].parse().ok()?;
        let unit = p[1].to_ascii_lowercase();
        let unit = unit.trim_end_matches('s');
        let each = match unit {
            "second" | "sec" => 1,
            "minute" | "min" => 60,
            "hour" => 3600,
            "day" => 86400,
            "week" => 7 * 86400,
            "month" | "mon" => {
                months = months.saturating_add(n);
                continue;
            }
            "year" | "yr" => {
                months = months.saturating_add(n.saturating_mul(12));
                continue;
            }
            _ => return None,
        };
        secs = secs.saturating_add(n as i64 * each);
    }
    let floor = today - MAX_DAYS * 86400;
    let date = DateTime::from_timestamp(today, 0)?.date_naive();
    let Some(back) = date.checked_sub_months(Months::new(months)) else { return Some(floor) };
    let start = back.and_hms_opt(0, 0, 0)?.and_utc().timestamp().saturating_sub(secs);
    Some(start.max(floor))
}

/// A date given as `YYYY-MM-DD` or a full timestamp, as midnight UTC of that day.
fn parse_day(s: &str) -> Option<i64> {
    if let Some(d) = s.get(..10).and_then(|p| NaiveDate::parse_from_str(p, "%Y-%m-%d").ok()) {
        return Some(d.and_hms_opt(0, 0, 0)?.and_utc().timestamp());
    }
    Some(midnight(DateTime::parse_from_rfc3339(s).ok()?.timestamp()))
}

/// The time range a request asks for: `Interval` first, else `FromDate`/`ToDate` (a missing end is today), else 30 days.
/// The range is `lo..=hi` in seconds.
fn window(q: &HashMap<String, String>, now: i64) -> Result<(i64, i64), E> {
    let get = |k: &str| q.get(k).map(|s| s.trim()).filter(|s| !s.is_empty());
    if let Some(i) = get("Interval") {
        let start = window_start(i, now).ok_or_else(|| E::Bad(format!("Interval '{i}' is not understood, use for example '1 week' or '30 days'")))?;
        // the old query was `timestamp > start`
        return Ok((start + 1, i64::MAX));
    }
    if get("FromDate").is_some() || get("ToDate").is_some() {
        let one = |k: &str| match get(k) {
            Some(s) => parse_day(s).ok_or_else(|| E::Bad(format!("{k} must be a date like 2026-11-23"))),
            None => Ok(midnight(now)),
        };
        let (a, b) = (one("FromDate")?, one("ToDate")?);
        let (lo, hi) = (a.min(b), a.max(b));
        return Ok((lo.max(hi - MAX_DAYS * 86400), hi));
    }
    Ok((window_start("30 days", now).unwrap_or(0) + 1, i64::MAX))
}

fn day_name(day: i64) -> String {
    clock(day * 86400, "%Y-%m-%d")
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// The `response` of the block-mined chart: blocks per day for each algorithm and their share of the day.
fn chart_response(days: &[(i64, [i64; 3])], now: i64) -> Value {
    if days.is_empty() {
        return json!({ "date": [day_name(now / 86400)], "RandomXper": [0], "Cuckooper": [0], "ProgPowper": [0], "RandomX": [0], "Cuckoo": [0], "ProgPow": [0] });
    }
    let share = |c: i64, all: i64| if all > 0 { round2(c as f64 * 100.0 / all as f64) } else { 0.0 };
    let all = |c: &[i64; 3]| c.iter().sum::<i64>();
    json!({
        "date": days.iter().map(|d| day_name(d.0)).collect::<Vec<_>>(),
        "RandomXper": days.iter().map(|d| share(d.1[0], all(&d.1))).collect::<Vec<_>>(),
        "Cuckooper": days.iter().map(|d| share(d.1[2], all(&d.1))).collect::<Vec<_>>(),
        "ProgPowper": days.iter().map(|d| share(d.1[1], all(&d.1))).collect::<Vec<_>>(),
        "RandomX": days.iter().map(|d| d.1[0]).collect::<Vec<_>>(),
        "Cuckoo": days.iter().map(|d| d.1[2]).collect::<Vec<_>>(),
        "ProgPow": days.iter().map(|d| d.1[1]).collect::<Vec<_>>(),
    })
}

/// The `response` of the block-count chart: blocks per day.
fn count_response(days: &[(i64, [i64; 3])], now: i64) -> Value {
    if days.is_empty() {
        return json!({ "Date": [day_name(now / 86400)], "Blocks": [0], "blockDate": [day_name(now / 86400)] });
    }
    json!({ "Date": [], "Blocks": days.iter().map(|d| d.1.iter().sum::<i64>()).collect::<Vec<_>>(), "blockDate": days.iter().map(|d| day_name(d.0)).collect::<Vec<_>>() })
}

/* ---------------- routes ---------------- */

pub fn routes() -> Router<Arc<App>> {
    const BASE: &str = "/epic_explorer/v1/blockchain_block";
    Router::new()
        .route("/api", get(api))
        .route(&format!("{BASE}/list"), get(list))
        .route(&format!("{BASE}/latestblockdetails"), get(latest))
        .route(&format!("{BASE}/blockminedchart"), get(mined_chart))
        .route(&format!("{BASE}/blockcount"), get(block_count))
        .route(&format!("{BASE}/getepicmineapi"), get(epicmine))
        .route(&format!("{BASE}/{{id}}"), get(detail))
        .route("/epic_explorer", any(no_route))
        .route("/epic_explorer/", any(no_route))
        .route("/epic_explorer/{*rest}", any(no_route))
}

async fn no_route() -> Response {
    env_err(E::NotFound("Route not found".into()))
}

/// `/api?q=...`: the one-line answers of the old Query API.
async fn api(State(a): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    api_inner(&a, &q).await.unwrap_or_else(plain_err)
}

fn text(ctype: &'static str, body: impl Into<axum::body::Body>) -> Result<Response, E> {
    Ok(reply(StatusCode::OK, ctype, SHORT, body))
}

async fn api_inner(a: &Arc<App>, q: &HashMap<String, String>) -> Result<Response, E> {
    match q.get("q").map(|s| s.as_str()).unwrap_or("") {
        "" => Ok((StatusCode::FOUND, [(header::LOCATION, "/api-index"), (header::CONTENT_TYPE, PLAIN), (header::CACHE_CONTROL, "no-cache")], "Found. Redirecting to /api-index").into_response()),
        "getblockcount" => {
            let (h, _) = dbq(a, |db| db.tip()).await?.ok_or(E::Starting)?;
            text(HTML, h.to_string())
        }
        "getblockhash" => {
            let Some(h) = q.get("height").map(|s| s.trim()).filter(|s| !s.is_empty() && s.len() <= 10 && s.bytes().all(|c| c.is_ascii_digit())).and_then(|s| s.parse::<u64>().ok()) else {
                return text(JSON, json!("\"height\" parameter missing or invalid").to_string());
            };
            match dbq(a, move |db| row_at(db, h)).await? {
                Some(r) => text(JSON, json!(r.hash).to_string()),
                None => Err(E::NotFound(format!("No block at height {h}"))),
            }
        }
        "getdifficulty-progpow" => text(HTML, tot(&tip(a).await?.head.total_difficulty, "progpow").to_string()),
        "getdifficulty-randomx" => text(HTML, tot(&tip(a).await?.head.total_difficulty, "randomx").to_string()),
        "getdifficulty-cuckoo" => {
            let t = four(&tip(a).await?.head.total_difficulty);
            text(HTML, (t[0] + t[1]).to_string())
        }
        "reward" => {
            let (h, _) = dbq(a, |db| db.tip()).await?.ok_or(E::Starting)?;
            text(HTML, num(reward(h)).to_string())
        }
        "circulating" | "totalcoins" => {
            let (h, _) = dbq(a, |db| db.tip()).await?.ok_or(E::Starting)?;
            text(JSON, num(supply(h)).to_string())
        }
        "average-blocktime" => {
            let s = dbq(a, |db| avg_blocktime(db)).await?;
            text(JSON, (s.round() as i64).to_string())
        }
        "info" => {
            let t = tip(a).await?;
            text(JSON, info(&t).to_string())
        }
        "getkernel" => Ok(kernel(a, q.get("excess")).await),
        _ => text(JSON, json!("Invalid Option").to_string()),
    }
}

fn info(t: &Tip) -> Value {
    let [ro, ct, pp, rx] = block_diffs(&t.head, t.prev.as_deref());
    let n = four(&t.head.total_difficulty);
    json!({
        "Name": "Epic Cash", "Symbol": "EPIC", "TotalSupply": 21000000, "CurrentSupply": num(supply(t.height)), "MinerCurrentBlockReward": null,
        "Algorithms": "Cuckoo, RandomX, ProgPow",
        "Target_Difficulty": { "Cuckoo": ro + ct, "RandomX": rx, "ProgPow": pp },
        "Total_Difficulty": { "Cuckoo": n[0] + n[1], "RandomX": n[3].to_string(), "ProgPow": n[2].to_string() },
        "BlockHeight": t.height, "Blockchain": "MimbleWimble", "Homepage": "https://epiccash.com",
        "Explorer": "https://explorer.epiccash.com", "API": "https://explorer.epiccash.com/api",
        "Logo": "https://explorer.epiccash.com/assets/img/logo.png", "ICO": "NO", "Premine": "NO", "Mainnet": "YES",
        "Genesis": "09-03-2019, 02:09:00 UTC", "BlockInterval": 60, "GIT": "https://gitlab.com/epiccash", "Whitepaper": "https://epiccash.com/whitepaper",
        "Colors": { "off-white": "#f3f4f2", "off-black": "#222223", "gold": "#bf9b30" },
    })
}

/// `/api?q=getkernel&excess=...`: the shape of the old kernel service.
async fn kernel(a: &Arc<App>, raw: Option<&String>) -> Response {
    let Some(raw) = raw.map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return kernel_err(StatusCode::BAD_REQUEST, json!({ "error": "\"excess\" parameter missing or invalid" }));
    };
    let excess = raw.to_ascii_lowercase();
    if !is_hex(&excess, 66) {
        return kernel_err(StatusCode::BAD_REQUEST, json!({ "error": "invalid excess: expected 66 hex characters", "excess": raw }));
    }
    let e2 = excess.clone();
    let found = dbq(a, move |db| {
        let bin = hex::decode(&e2)?;
        Ok(db
            .0
            .query_row(
                "SELECT k.height, k.fee, k.coinbase, k.lock_height, b.hash, b.ts FROM kernels k JOIN blocks b ON b.height = k.height WHERE k.excess = ?1",
                [bin],
                |r| Ok((r.get::<_, u64>(0)?, r.get::<_, i64>(1)?, r.get::<_, bool>(2)?, r.get::<_, i64>(3)?, hex::encode(r.get::<_, Vec<u8>>(4)?), r.get::<_, i64>(5)?)),
            )
            .optional()?)
    })
    .await;
    match found {
        Ok(Some((height, fee, cb, lock, hash, ts))) => {
            let ts = clock(ts, "%Y-%m-%dT%H:%M:%S.000Z");
            let body = json!({
                "excess": excess, "height": height, "block_hash": hash, "features": features(cb, lock), "fee": fee, "lock_height": lock,
                "excess_sig": null, "ts": ts, "source": "db",
                "matches": [{ "height": height, "block_hash": hash, "ts": ts, "excess_sig": null }],
            });
            reply(StatusCode::OK, JSON, SHORT, body.to_string())
        }
        Ok(None) => kernel_err(StatusCode::NOT_FOUND, json!({ "error": "not found", "excess": excess })),
        Err(e) => {
            e.log();
            kernel_err(e.status(), json!({ "error": "internal error", "excess": excess }))
        }
    }
}

async fn list(State(a): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    list_inner(&a, &q).await.unwrap_or_else(env_err)
}

async fn list_inner(a: &Arc<App>, q: &HashMap<String, String>) -> Result<Response, E> {
    let int = |k: &str| q.get(k).and_then(|s| parse_int(s)).ok_or_else(|| E::Bad(format!("{k} must be an integer")));
    let (cur, size) = (int("CurrentPage")?, int("PageSize")?);
    let (mn, mx) = dbq(a, |db| span(db)).await?.ok_or_else(|| E::NotFound("No data found".into()))?;
    let size = size.clamp(1, 100) as u64;
    let page = paginate(mx - mn + 1, cur, size);
    let (start, end) = (page["startIndex"].as_u64().unwrap_or(0), page["endIndex"].as_u64().unwrap_or(0));
    let (hi, lo) = (mx - start, mx - end);
    let rows = dbq(a, move |db| rows_in(db, lo.saturating_sub(1).max(mn), hi)).await?;
    // the block below the page's oldest is read too: its totals give that block's own difficulty
    let keys: Vec<(u64, String)> = rows.iter().map(|r| (r.height, r.hash.clone())).collect();
    let heads: Vec<Arc<Header>> = futures::stream::iter(keys).map(|(h, hash)| async move { fetch(a, h, Some(&hash)).await }).buffered(16).try_collect().await?;
    let now = crate::unix_now();
    let mut items = Vec::with_capacity(rows.len());
    let mut newer_ts = None;
    for i in (0..rows.len()).rev() {
        if rows[i].height < lo {
            continue;
        }
        let prev = (i > 0 && rows[i - 1].height + 1 == rows[i].height).then(|| heads[i - 1].as_ref());
        items.push(list_item(&rows[i], &heads[i], prev, newer_ts, now));
        newer_ts = Some(rows[i].ts);
    }
    let mut response = match page {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    response.insert("BlockchainBlockResult".into(), Value::Array(items));
    Ok(ok("blockchain_block list fetched successfully", Value::Object(response), SHORT))
}

async fn latest(State(a): State<Arc<App>>) -> Response {
    latest_inner(&a).await.unwrap_or_else(env_err)
}

/// Hashrate as the old service showed it, worked out here as the tip block's difficulty over the average block time.
fn rate(diff: u64, avg: f64) -> u64 {
    (diff as f64 / avg.max(1.0)).round() as u64
}

fn latest_response(t: &Tip, row: &Row, avg: f64, now: i64) -> Value {
    let [ro, ct, pp, rx] = block_diffs(&t.head, t.prev.as_deref());
    let n = four(&t.head.total_difficulty);
    let secs = (now - row.ts).max(0);
    json!({
        "block_height": t.height, "letest_block": secs, "letest_block_num": secs, "letest_block_duration": "seconds ago",
        "coin_existence": num(supply(t.height)), "difficulty": 2,
        "targetdifficultycuckaroo": ro, "targetdifficultycuckatoo": ct, "targetdifficultyprogpow": pp, "targetdifficultyrandomx": rx,
        "TotalCuckoo": n[0] + n[1],
        "TotalDifficultyCuckaroo": n[0].to_string(), "TotalDifficultyCuckatoo": n[1].to_string(),
        "TotalDifficultyProgpow": n[2].to_string(), "TotalDifficultyRandomx": n[3].to_string(),
        "currentReward": num(reward(t.height)), "foundationReward": null, "userReward": null,
        "cuckoohashrate": rate(ro + ct, avg), "progpowhashrate": rate(pp, avg), "randomxhashrate": rate(rx, avg),
        "totalFoundationReward": 1262708.1940000001, "diskSpace": "4.56G", "diskSpaceKb": "4.56G",
    })
}

async fn latest_inner(a: &Arc<App>) -> Result<Response, E> {
    let t = tip(a).await?;
    let h = t.height;
    let (row, avg) = dbq(a, move |db| Ok((row_at(db, h)?, avg_blocktime(db)?))).await?;
    let row = row.ok_or(E::Starting)?;
    Ok(ok("Latest Block Details fetched Successfully (Pure Redis)", latest_response(&t, &row, avg, crate::unix_now()), SHORT))
}

/// A chart answer from the short cache, or built by `make` and cached.
async fn cached_day_counts(a: &Arc<App>, q: &HashMap<String, String>, what: &str, message: &'static str, make: fn(&[(i64, [i64; 3])], i64) -> Value) -> Result<Response, E> {
    let now = crate::unix_now();
    let mut key: Vec<_> = q.iter().filter(|(k, _)| ["Interval", "FromDate", "ToDate"].contains(&k.as_str())).collect();
    key.sort();
    let key = format!("{what}|{key:?}|{}", now / 86400);
    if let Some((at, body)) = lock(&a.compat.charts).get(&key) {
        if at.elapsed() < CHART_TTL {
            return Ok(reply(StatusCode::OK, JSON, SHORT, body.clone()));
        }
    }
    let (lo, hi) = window(q, now)?;
    let days = dbq(a, move |db| day_counts(db, lo, hi)).await?;
    let body = Bytes::from(envelope(message, make(&days, now)).to_string());
    {
        let mut c = lock(&a.compat.charts);
        if c.len() >= 64 {
            c.retain(|_, (at, _)| at.elapsed() < CHART_TTL);
            if c.len() >= 64 {
                c.clear();
            }
        }
        c.insert(key, (Instant::now(), body.clone()));
    }
    Ok(reply(StatusCode::OK, JSON, SHORT, body))
}

async fn mined_chart(State(a): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    cached_day_counts(&a, &q, "chart", "period of blocks generation per second fetched Successfully", chart_response).await.unwrap_or_else(env_err)
}

async fn block_count(State(a): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    // the old service answered from a few ready-made intervals: an interval it did not know was "no data", and dates were not looked at
    let r = if q.get("Interval").is_some_and(|i| !i.trim().is_empty() && window_start(i, 0).is_none()) {
        Err(E::NotFound("No data found".into()))
    } else {
        let mut q = q;
        q.remove("FromDate");
        q.remove("ToDate");
        cached_day_counts(&a, &q, "count", "Total Difficulty and Blocks Data fetched Successfully (Pure Redis)", count_response).await
    };
    r.unwrap_or_else(env_err)
}

/// A block by height, by hash, or by the commitment of one of its outputs.
async fn detail(State(a): State<Arc<App>>, Path(id): Path<String>) -> Response {
    detail_inner(&a, id).await.unwrap_or_else(env_err)
}

type Found = (Row, &'static str, (Vec<Value>, Vec<Value>, Vec<Value>, u64));

fn find(db: &Db, id: &str) -> Res<Option<Found>> {
    let (row, view) = if is_hex(id, 66) {
        let h: Option<u64> = db.0.query_row("SELECT height FROM outputs WHERE commitment = ?1", [hex::decode(id)?], |r| r.get(0)).optional()?;
        match h {
            Some(h) => (row_at(db, h)?, "Commit"),
            None => (None, "Commit"),
        }
    } else if is_hex(id, 64) {
        (db.0.query_row(&format!("SELECT {COLS} FROM blocks WHERE hash = ?1"), [hex::decode(id)?], read_row).optional()?, "HashHeight")
    } else if id.len() <= 10 && !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()) && id.parse::<u64>().is_ok_and(|h| h <= 2147483647) {
        (row_at(db, id.parse()?)?, "HashHeight")
    } else {
        (None, "HashHeight")
    };
    match row {
        Some(r) => {
            let p = parts(db, r.height)?;
            Ok(Some((r, view, p)))
        }
        None => Ok(None),
    }
}

async fn detail_inner(a: &Arc<App>, id: String) -> Result<Response, E> {
    let id2 = id.clone();
    let (row, view, (kernels, outputs, inputs, fee)) = dbq(a, move |db| find(db, &id2)).await?.ok_or_else(|| E::NotFound("No block found for the given id".into()))?;
    let head = fetch(a, row.height, Some(&row.hash)).await?;
    let prev = if row.height > 0 { Some(fetch(a, row.height - 1, None).await?) } else { None };
    let deep = a.tip.load(std::sync::atomic::Ordering::Relaxed) > row.height + 60;
    let body = json!({
        "BlockchainBlockFetchQuery": detail_head(&row, &head, prev.as_deref(), fee),
        "BlockchainBlockInputFetchQuery": inputs,
        "BlockchainBlockOutputFetchQuery": outputs,
        "BlockchainBlockKernalFetchQuery": kernels,
        "viewType": view,
    });
    Ok(ok("blockchain_blocksuccessfully fetched for given id.", body, if deep { "public, max-age=30" } else { SHORT }))
}

/// The pool statistics of epicmine.io, passed on. One request to the pool at most every minute; a failure is not remembered.
async fn epicmine(State(a): State<Arc<App>>) -> Response {
    let mut cache = a.compat.pool.lock().await;
    if let Some((at, body)) = cache.as_ref() {
        if at.elapsed() < POOL_TTL {
            return reply(StatusCode::OK, JSON, "public, max-age=30", body.clone());
        }
    }
    let got: Result<Value, reqwest::Error> = async { a.compat.http.get(&a.compat.pool_url).send().await?.error_for_status()?.json().await }.await;
    match got {
        Ok(v) => {
            let body = Bytes::from(json!({ "status": 200, "response": v }).to_string());
            *cache = Some((Instant::now(), body.clone()));
            reply(StatusCode::OK, JSON, "public, max-age=30", body)
        }
        Err(e) => {
            eprintln!("compat epicmine: {e}");
            reply(StatusCode::BAD_GATEWAY, JSON, "no-store", json!({ "status": 502, "message": "Pool API unavailable" }).to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FX: &str = "tests/fixtures/compat";

    fn fixture(name: &str) -> Value {
        let s = std::fs::read_to_string(format!("{FX}/{name}")).unwrap_or_else(|e| panic!("{name}: {e}"));
        serde_json::from_str(&s).unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    /// Same keys at every level, and the same kind of value wherever the fixture has one (a null in the fixture matches anything).
    fn same_shape(path: &str, got: &Value, want: &Value) {
        match (got, want) {
            // fields the feed cannot fill (proofs, hashes of proofs) are null here and strings in the old answer
            (_, Value::Null) | (Value::Null, _) => {}
            (Value::Object(g), Value::Object(w)) => {
                let (mut gk, mut wk): (Vec<_>, Vec<_>) = (g.keys().collect(), w.keys().collect());
                gk.sort();
                wk.sort();
                assert_eq!(gk, wk, "keys at {path}");
                for (k, v) in w {
                    same_shape(&format!("{path}.{k}"), &g[k], v);
                }
            }
            (Value::Array(g), Value::Array(w)) => {
                if let (Some(g0), Some(w0)) = (g.first(), w.first()) {
                    same_shape(&format!("{path}[0]"), g0, w0);
                }
            }
            (Value::String(_), Value::String(_)) | (Value::Bool(_), Value::Bool(_)) => {}
            (Value::Number(_), Value::Number(_)) => {}
            _ => panic!("kind differs at {path}: {got} vs {want}"),
        }
    }

    fn totals(v: [u64; 4]) -> Totals {
        [("cuckaroo", v[0]), ("cuckatoo", v[1]), ("progpow", v[2]), ("randomx", v[3])].into_iter().map(|(k, n)| (k.to_string(), n)).collect()
    }

    fn header(hash: &str, previous: &str, height: u64, proof: &str, edge_bits: u64, t: [u64; 4]) -> Header {
        Header { hash: hash.into(), height, previous: previous.into(), timestamp: "2026-11-23T13:25:13Z".into(), proof: proof.into(), total_difficulty: totals(t), edge_bits, secondary_scaling: 13 }
    }

    fn txt(v: &Value, k: &str) -> u64 {
        v[k].as_str().unwrap().parse().unwrap()
    }

    #[test]
    fn rewards_and_supply() {
        assert_eq!(reward(0), 0.0);
        assert_eq!(reward(1), 16.0);
        assert_eq!(reward(ERA1), 16.0);
        assert_eq!(reward(ERA1 + 1), 8.0);
        assert_eq!(reward(3810854), 1.0);
        assert_eq!(reward(ERA5), 1.0);
        assert_eq!(reward(ERA5 + 1), 0.15625);
        assert_eq!(reward(ERA5 - 1 + ERA6), 0.078125);
        assert_eq!(supply(3810854), 19511174.0);
        // the closed form agrees with adding the rewards up block by block, across every era boundary
        let mut sum = 0.0;
        for h in 1..=(ERA5 + 2 * ERA6 + 10) {
            sum += reward(h);
            if h % 99_991 == 0 || [ERA1, ERA1 + 1, ERA2, ERA3, ERA4, ERA5, ERA5 + 1, ERA5 + ERA6 - 2, ERA5 + ERA6 - 1, ERA5 + ERA6].contains(&h) {
                assert_eq!(supply(h), sum, "supply at {h}");
            }
        }
        assert_eq!(num(19511174.0), json!(19511174));
        assert_eq!(num(0.15625), json!(0.15625));
    }

    #[test]
    fn hash_pieces_and_age() {
        let (s, e, a) = hash_bits("ba7143070bdf19fbb2323e50f155d240d7548f335f23c580c6f3a451c4b9741b");
        assert_eq!((s.as_str(), e.as_str()), ("ba", "1b"));
        let want = fixture("block_height.json")["response"]["BlockchainBlockFetchQuery"]["hasharray"].clone();
        assert_eq!(json!(a), want);
        assert_eq!(age(36), "36s ");
        assert_eq!(age(89), "1m 29s ");
        assert_eq!(age(3600), "1h ");
        assert_eq!(age(90061), "1d 1h 1m 1s ");
        assert_eq!(age(0), "");
    }

    #[test]
    fn pagination_matches_the_old_list() {
        for (file, cur) in [("list_1_6.json", 1), ("list_2_6.json", 2)] {
            let mut want = fixture(file)["response"].clone();
            want.as_object_mut().unwrap().remove("BlockchainBlockResult");
            assert_eq!(paginate(1308033, cur, 6), want, "{file}");
        }
        let p = paginate(1308033, 100, 6);
        assert_eq!((p["startPage"].clone(), p["endPage"].clone()), (json!(95), json!(104)));
        let last = paginate(1308033, 999_999_999, 6);
        assert_eq!((last["currentPage"].clone(), last["endPage"].clone(), last["endIndex"].clone()), (json!(218006), json!(218006), json!(1308032)));
        assert_eq!(paginate(1308033, -5, 6)["currentPage"], json!(1));
        let few = paginate(7, 1, 100);
        assert_eq!((few["totalPages"].clone(), few["endIndex"].clone(), few["pages"].clone()), (json!(1), json!(6), json!([1])));
    }

    #[test]
    fn integers_are_read_like_javascript() {
        assert_eq!(parse_int("12"), Some(12));
        assert_eq!(parse_int(" 7abc"), Some(7));
        assert_eq!(parse_int("-3"), Some(-3));
        assert_eq!(parse_int("abc"), None);
        assert_eq!(parse_int(""), None);
    }

    #[test]
    fn list_item_has_the_old_fields() {
        let want = &fixture("list_1_6.json")["response"]["BlockchainBlockResult"][0];
        let prev = header("p", "pp", 3810853, "RandomX", 19, [4384979403645 - 126207229, 165422946022953 - 609205071, 8217978000700366277 - 1994983084685, 4644444598798085 - 1324932303]);
        let head = header(want["hash"].as_str().unwrap(), want["previous_id"].as_str().unwrap(), 3810854, "Cuckoo", 19, [4384979403645, 165422946022953, 8217978000700366277, 4644444598798085]);
        let row = Row { height: 3810854, hash: want["hash"].as_str().unwrap().into(), ts: 1795440313, algo: 2, kernels: Some(1), inputs: Some(0), outputs: Some(1) };
        let got = list_item(&row, &head, Some(&prev), None, row.ts + 36);
        same_shape("item", &got, want);
        // everything but the time-dependent fields is the same as the old answer
        let mut got2 = got.clone();
        for k in ["timestamp"] {
            got2[k] = want[k].clone();
        }
        assert_eq!(got2, *want);
        // the second item of a page knows how long the block above it waited
        let two = list_item(&row, &head, None, Some(row.ts + 53), row.ts);
        assert_eq!(two["timetaken"], json!(53));
        assert_eq!(two["age"], json!(""));
        // header-only history has no counts
        let old = Row { kernels: None, inputs: None, outputs: None, ..row };
        let o = list_item(&old, &head, None, None, 0);
        assert_eq!((o["input_count"].clone(), o["kernal_count"].clone(), o["output_count"].clone()), (json!("0"), json!("0"), json!("0")));
    }

    #[test]
    fn block_detail_is_the_old_answer() {
        let want = fixture("block_height.json")["response"]["BlockchainBlockFetchQuery"].clone();
        let t: [u64; 4] = ["TotalDifficultyCuckaroo", "TotalDifficultyCuckatoo", "TotalDifficultyProgpow", "TotalDifficultyRandomx"].map(|k| txt(&want, k));
        let d: [u64; 4] = ["BlockDifficultyCuckaroo", "BlockDifficultyCuckatoo", "BlockDifficultyProgpow", "BlockDifficultyRandomx"].map(|k| txt(&want, k));
        let prev = header("p", "pp", 3809059, "Cuckoo", 16, [t[0] - d[0], t[1] - d[1], t[2] - d[2], t[3] - d[3]]);
        let head = header(want["Hash"].as_str().unwrap(), want["PreviousId"].as_str().unwrap(), 3809060, "RandomX", 16, t);
        let ts = parse_day("2026-11-22").unwrap() + 8 * 3600 + 6 * 60 + 57;
        let row = Row { height: 3809060, hash: want["Hash"].as_str().unwrap().into(), ts, algo: 0, kernels: Some(1), inputs: Some(3), outputs: Some(2) };
        assert_eq!(detail_head(&row, &head, Some(&prev), 60000), want);
    }

    #[test]
    fn info_and_latest_have_the_old_shape() {
        let t = Tip {
            height: 3810854,
            head: Arc::new(header("7cb278bff1dbf6172b591b8c3f6ea2692b74220bf92340738332aa02f8010eeb", "p", 3810854, "Cuckoo", 19, [4384979403645, 165422946022953, 8217978000700366277, 4644444598798085])),
            prev: Some(Arc::new(header("p", "pp", 3810853, "Cuckoo", 19, [4384979403645 - 126207229, 165422946022953 - 609205071, 8217978000700366277 - 1994983084685, 4644444598798085 - 1324932303]))),
        };
        let i = info(&t);
        same_shape("info", &i, &fixture("api_q_info"));
        assert_eq!(i["CurrentSupply"], json!(19511174));
        assert_eq!(i["BlockHeight"], json!(3810854));
        assert_eq!(i["Total_Difficulty"]["Cuckoo"], json!(169807925426598u64));
        assert_eq!(i["Target_Difficulty"]["Cuckoo"], json!(126207229u64 + 609205071));
        let row = Row { height: 3810854, hash: String::new(), ts: 1000, algo: 2, kernels: None, inputs: None, outputs: None };
        let l = latest_response(&t, &row, 58.0, 1036);
        same_shape("latest", &l, &fixture("latestblockdetails.json")["response"]);
        assert_eq!((l["letest_block"].clone(), l["currentReward"].clone(), l["TotalCuckoo"].clone()), (json!(36), json!(1), json!(169807925426598u64)));
    }

    #[test]
    fn intervals() {
        let now = parse_day("2026-11-23").unwrap() + 13 * 3600 + 25 * 60;
        let today = midnight(now);
        assert_eq!(window_start("1 week", now), Some(today - 7 * 86400));
        assert_eq!(window_start("30 days", now), Some(today - 30 * 86400));
        assert_eq!(window_start("1 day 12 hours", now), Some(today - 86400 - 12 * 3600));
        assert_eq!(window_start("2 months", now), Some(parse_day("2026-09-23").unwrap()));
        assert_eq!(window_start("1 year", now), Some(parse_day("2025-11-23").unwrap()));
        assert_eq!(window_start("100 years", now), Some(today - MAX_DAYS * 86400));
        for bad in ["", "week", "1", "x week", "1 fortnight", "1 week 2", "-1 day"] {
            assert_eq!(window_start(bad, now), None, "{bad:?}");
        }
        let q = |kv: &[(&str, &str)]| kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<HashMap<_, _>>();
        assert_eq!(window(&q(&[("Interval", "1 week")]), now).ok(), Some((today - 7 * 86400 + 1, i64::MAX)));
        assert_eq!(window(&q(&[]), now).ok(), Some((today - 30 * 86400 + 1, i64::MAX)));
        assert_eq!(window(&q(&[("Interval", ""), ("FromDate", "2026-11-20")]), now).ok(), Some((parse_day("2026-11-20").unwrap(), today)));
        assert_eq!(window(&q(&[("FromDate", "2026-11-21"), ("ToDate", "2026-11-19")]), now).ok(), Some((parse_day("2026-11-19").unwrap(), parse_day("2026-11-21").unwrap())));
        assert_eq!(window(&q(&[("FromDate", "2026-11-21T10:00:00.000Z")]), now).ok(), Some((parse_day("2026-11-21").unwrap(), today)));
        assert!(matches!(window(&q(&[("Interval", "soon")]), now), Err(E::Bad(_))));
        assert!(matches!(window(&q(&[("FromDate", "yesterday")]), now), Err(E::Bad(_))));
    }

    fn chain(rows: &[(u64, i64, u8)]) -> Db {
        let db = Db::memory().unwrap();
        for (h, ts, a) in rows {
            db.0.execute("INSERT INTO blocks(height, hash, ts, algo, diff) VALUES(?1, ?2, ?3, ?4, 1)", params![h, vec![*h as u8; 32], ts, a]).unwrap();
        }
        db
    }

    #[test]
    fn blocks_per_day_and_the_charts() {
        let d0 = parse_day("2026-11-20").unwrap();
        // genesis (left out), then 4 blocks on the 20th (2 RandomX, 1 ProgPow, 1 Cuckoo), none on the 21st, 2 on the 22nd
        let db = chain(&[(0, d0 - 100, 0), (1, d0 + 10, 0), (2, d0 + 20, 0), (3, d0 + 30, 1), (4, d0 + 40, 2), (5, d0 + 2 * 86400 + 5, 2), (6, d0 + 2 * 86400 + 65, 2)]);
        let days = day_counts(&db, d0, i64::MAX).unwrap();
        assert_eq!(days, vec![(d0 / 86400, [2, 1, 1]), (d0 / 86400 + 2, [0, 0, 2])]);
        // a window that starts after the first block of the 20th only counts what is inside it
        assert_eq!(day_counts(&db, d0 + 25, i64::MAX).unwrap(), vec![(d0 / 86400, [0, 1, 1]), (d0 / 86400 + 2, [0, 0, 2])]);
        assert_eq!(day_counts(&db, d0 + 3 * 86400, i64::MAX).unwrap(), vec![]);
        let now = d0 + 3 * 86400;
        let c = chart_response(&days, now);
        assert_eq!(c["date"], json!(["2026-11-20", "2026-11-22"]));
        assert_eq!((c["RandomXper"].clone(), c["Cuckooper"].clone(), c["ProgPowper"].clone()), (json!([50.0, 0.0]), json!([25.0, 100.0]), json!([25.0, 0.0])));
        assert_eq!((c["RandomX"].clone(), c["Cuckoo"].clone(), c["ProgPow"].clone()), (json!([2, 0]), json!([1, 2]), json!([1, 0])));
        same_shape("chart", &c, &fixture("blockminedchart.json")["response"]);
        same_shape("chart-empty", &chart_response(&[], now), &fixture("blockminedchart.json")["response"]);
        assert_eq!(chart_response(&[], now)["date"], json!(["2026-11-23"]));
        let n = count_response(&days, now);
        assert_eq!((n["Blocks"].clone(), n["blockDate"].clone(), n["Date"].clone()), (json!([4, 2]), json!(["2026-11-20", "2026-11-22"]), json!([])));
        same_shape("count", &n, &fixture("blockcount.json")["response"]);
        same_shape("count-empty", &count_response(&[], now), &fixture("blockcount.json")["response"]);
        assert_eq!(day_counts(&Db::memory().unwrap(), 0, i64::MAX).unwrap(), vec![]);
    }

    #[test]
    fn average_block_time_and_lookups() {
        let rows: Vec<(u64, i64, u8)> = (0..=2000).map(|h| (h, 1_000_000 + h as i64 * 58, 0)).collect();
        let db = chain(&rows);
        assert_eq!(avg_blocktime(&db).unwrap(), 58.0);
        assert_eq!(avg_blocktime(&Db::memory().unwrap()).unwrap(), 60.0);
        assert_eq!(span(&db).unwrap(), Some((0, 2000)));
        assert_eq!(row_at(&db, 7).unwrap().unwrap().hash, hex::encode(vec![7u8; 32]));
        assert!(row_at(&db, 9999).unwrap().is_none());
        // lookups by height and by hash; anything else is no block
        let by_h = find(&db, "7").unwrap().unwrap();
        assert_eq!((by_h.0.height, by_h.1), (7, "HashHeight"));
        let by_hash = find(&db, &hex::encode(vec![9u8; 32])).unwrap().unwrap();
        assert_eq!(by_hash.0.height, 9);
        assert!(find(&db, "99999").unwrap().is_none());
        assert!(find(&db, "99999999999999").unwrap().is_none());
        assert!(find(&db, "2147483648").unwrap().is_none());
        assert!(find(&db, "not-a-block").unwrap().is_none());
        assert!(find(&db, &"ab".repeat(33)).unwrap().is_none());
    }

    #[test]
    fn block_parts_in_the_old_shapes() {
        let db = chain(&[(5, 100, 0)]);
        let c = |b: u8| vec![b; 33];
        db.0.execute("INSERT INTO kernels(excess, height, fee, coinbase, lock_height) VALUES(?1, 5, 0, 1, 0), (?2, 5, 60000, 0, 0), (?3, 5, 10, 0, 7)", params![c(1), c(2), c(3)]).unwrap();
        db.0.execute("INSERT INTO outputs(commitment, height, coinbase, mmr, spent_at) VALUES(?1, 5, 1, 10, NULL), (?2, 5, 0, 11, 9), (?3, 4, 0, 3, 5), (?4, 4, 0, 2, 0)", params![c(4), c(5), c(6), c(7)]).unwrap();
        let (k, o, i, fee) = parts(&db, 5).unwrap();
        assert_eq!(fee, 60010);
        let f: Vec<_> = k.iter().map(|x| x["Features"].as_str().unwrap()).collect();
        assert_eq!(f, ["Coinbase", "Plain", "HeightLocked"]);
        assert_eq!(k[1]["Fee"], json!(0.0006));
        assert_eq!(k[2]["LockHeight"], json!(7));
        assert_eq!((o[0]["OutputType"].clone(), o[0]["Spent"].clone(), o[1]["OutputType"].clone(), o[1]["Spent"].clone()), (json!("Coinbase"), json!(false), json!("Transaction"), json!(true)));
        // the output spent at an unknown height (0) is nobody's input
        assert_eq!(i, vec![json!({ "Data": hex::encode(c(6)) })]);
        let want = fixture("block_height.json")["response"].clone();
        same_shape("kernel", &k[0], &want["BlockchainBlockKernalFetchQuery"][0]);
        same_shape("output", &o[0], &want["BlockchainBlockOutputFetchQuery"][0]);
        same_shape("input", &i[0], &want["BlockchainBlockInputFetchQuery"][0]);
        // by commitment: the block that made the output
        let by_commit = find(&db, &hex::encode(c(5))).unwrap().unwrap();
        assert_eq!((by_commit.0.height, by_commit.1), (5, "Commit"));
    }

    #[test]
    fn header_cache_keeps_the_newest_and_stays_bounded() {
        let mut h = Heads::default();
        let mk = |n: u64| Arc::new(header(&format!("{n:064x}"), "p", n, "RandomX", 16, [0; 4]));
        for n in 0..2000 {
            h.put(mk(n));
        }
        assert_eq!(h.recent.len(), RECENT as usize);
        assert!(h.get(1999).is_some() && h.get(1700).is_some());
        assert!(h.get(1699).is_none() || h.older.contains_key(&1699));
        // an old header fetched on demand is remembered, up to a limit
        for n in 10_000..10_000 + 3 * OLDER as u64 {
            h.put(mk(n));
        }
        assert!(h.older.len() <= OLDER);
        assert_eq!(h.order.len(), h.older.len());
        assert!(h.get(10_000 + 3 * OLDER as u64 - 1).is_some());
    }

    #[test]
    fn errors_carry_the_old_envelope() {
        let r = env_err(E::NotFound("No block found for the given id".into()));
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert_eq!(env_err(E::Node("x".into())).status(), StatusCode::BAD_GATEWAY);
        assert_eq!(env_err(E::Starting).status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(env_err(E::Bad("x".into())).status(), StatusCode::BAD_REQUEST);
        assert_eq!(E::Internal("secret detail".into()).msg(), "Internal Server Error");
        let env = envelope("m", json!({}));
        let mut k: Vec<_> = env.as_object().unwrap().keys().cloned().collect();
        k.sort();
        assert_eq!(k, ["message", "response", "status", "timestamp"]);
    }
}
