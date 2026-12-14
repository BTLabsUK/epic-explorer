//! epic-feed: sits beside an Epic node, keeps its own compact copy of the chain and serves the explorer.
//!
//! - The node tells it about each accepted block (POST /hook/block, set as `block_accepted_url` in the node's
//!   `[server.webhook_config]`); a tip check every 30 seconds is the safety net.
//! - Everything a page needs is worked out once per block: the first screen (`/api/snapshot`) is kept ready in memory,
//!   and open pages get one event per block (`/api/live`).
//! - Blocks, kernels and outputs are answered by key from SQLite; deep blocks are marked cacheable for ever.
//! - The light explorer (`/light`, see light.rs) is the same data as pages of plain characters, without any script.
//!
//! Settings (environment): EPIC_NODE (http://127.0.0.1:3413; several URLs separated by commas: the first is preferred, the others
//! take over while it is down or behind, see Node::select), FEED_NODE_CHECK_SECS (5: how often the nodes are compared), FEED_OWNER_NODE (the first EPIC_NODE: the node whose peer lists the Nodes page reads, with FEED_NODE_SECRET_FILE), FEED_DB (feed.db), FEED_LISTEN (127.0.0.1:8080),
//! FEED_KEEP (10000: how many blocks back the node still has in full), FEED_PAR (16: header reads at once),
//! FEED_PAUSE_MS (0: rest after each batch, to go easy on the node), FEED_START (0: first height of an empty database, for trials),
//! FEED_COMPAT_EPICMINE_URL (https://api.epicmine.io/pool/getstats: the pool statistics the old explorer's getepicmineapi route passes on).
mod compat;
mod db;
mod light;
mod market;
mod node;
mod peers;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use db::Db;
use futures::{StreamExt, TryStreamExt};
use node::{algo, diff_of, Node, Res, Totals};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Notify};
use tokio_stream::wrappers::BroadcastStream;

pub struct App {
    pub node: Node,
    read: Mutex<Db>,
    snap: RwLock<Bytes>,
    daily: RwLock<Bytes>,
    /// the daily series as it was last built, kept so that its last day can be brought up to date with each block
    daily_all: Mutex<Value>,
    recent: RwLock<Bytes>,
    pub nodes: RwLock<Bytes>,
    pub price: RwLock<Value>,
    pub pools: RwLock<Value>,
    /// set when price or pool figures changed, so the ready-made first screen is rebuilt without waiting for a block
    pub dirty: std::sync::atomic::AtomicBool,
    /// when the follower last reached the node and was level with it (unix seconds), for the health check
    last_ok: AtomicI64,
    has_nodes: bool,
    daily_day: AtomicI64,
    pub tip: AtomicU64,
    live: broadcast::Sender<String>,
    /// transactions waiting in the node's pool, and the channel that tells open pages when that number changes
    waiting: AtomicU64,
    waiting_tx: broadcast::Sender<u64>,
    pub kick: Notify,
    /// the old explorer's API (compat.rs): its own database connection and header cache
    pub compat: compat::Compat,
    keep: u64,
    start: u64,
    par: usize,
    pause: u64,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

#[tokio::main]
async fn main() -> Res<()> {
    let path = env("FEED_DB", "feed.db");
    let listen = env("FEED_LISTEN", "127.0.0.1:8080");
    let writer = Arc::new(Mutex::new(Db::open(&path)?));
    // the last price and pool figures are kept across a restart, so a page loaded right after one still has them
    let saved = |k: &str| writer.lock().unwrap().meta(k).ok().flatten().and_then(|s| serde_json::from_str::<Value>(&s).ok()).unwrap_or(Value::Null);
    let (price0, pools0) = (saved("price"), saved("pools"));
    // the Nodes page needs the node's API secret (for its peer lists) and a location file; without either it is left out
    let secret = std::env::var("FEED_NODE_SECRET_FILE").ok().and_then(|f| std::fs::read_to_string(f).ok()).map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let geo = std::env::var("FEED_GEO").ok().and_then(|f| peers::Geo::open(&f));
    let has_nodes = secret.is_some() && geo.is_some();
    let app = Arc::new(App {
        node: Node::new(&env("EPIC_NODE", "http://127.0.0.1:3413")).with_owner(&env("FEED_OWNER_NODE", "")),
        read: Mutex::new(Db::open(&path)?),
        snap: RwLock::new(Bytes::from_static(b"{}")),
        daily: RwLock::new(Bytes::from_static(b"{}")),
        daily_all: Mutex::new(Value::Null),
        recent: RwLock::new(Bytes::from_static(b"{}")),
        nodes: RwLock::new(Bytes::from_static(b"{}")),
        price: RwLock::new(price0),
        pools: RwLock::new(pools0),
        dirty: std::sync::atomic::AtomicBool::new(false),
        last_ok: AtomicI64::new(0),
        has_nodes,
        daily_day: AtomicI64::new(-1),
        tip: AtomicU64::new(0),
        live: broadcast::channel(64).0,
        waiting: AtomicU64::new(0),
        waiting_tx: broadcast::channel(16).0,
        kick: Notify::new(),
        compat: compat::Compat::new(Db::open(&path)?),
        keep: env("FEED_KEEP", "10000").parse()?,
        start: env("FEED_START", "0").parse()?,
        par: env("FEED_PAR", "16").parse()?,
        pause: env("FEED_PAUSE_MS", "0").parse()?,
    });
    tokio::spawn(choose_node(app.clone(), env("FEED_NODE_CHECK_SECS", "5").parse().unwrap_or(5)));
    tokio::spawn(ingest(app.clone(), writer));
    tokio::spawn(market::run(app.clone()));
    tokio::spawn(waiting(app.clone()));
    tokio::spawn(compat::warm(app.clone()));
    if let (Some(secret), Some(geo)) = (secret, geo) {
        tokio::spawn(peers::run(app.clone(), secret, geo, path.clone()));
    }
    let router = Router::new()
        .route("/api/snapshot", get(snapshot))
        .route("/api/live", get(live))
        .route("/api/series/daily", get(daily))
        .route("/api/series/recent", get(recent))
        .route("/api/blocks", get(blocks))
        .route("/api/nodes", get(nodes))
        .route("/api/health", get(health))
        .route("/api/block/{id}", get(block))
        .route("/api/kernel/{id}", get(kernel))
        .route("/api/output/{id}", get(output))
        .route("/hook/block", post(hook))
        .merge(light::routes())
        .merge(compat::routes())
        .layer(axum::middleware::map_response(open))
        .with_state(app);
    eprintln!("epic-feed listening on {listen}, database {path}");
    axum::serve(tokio::net::TcpListener::bind(&listen).await?, router).await?;
    Ok(())
}

/* ---------------- ingest: follow the node ---------------- */

/// With more than one node in EPIC_NODE: keep choosing the one to read from.
async fn choose_node(app: Arc<App>, secs: u64) {
    loop {
        app.node.select().await;
        tokio::time::sleep(Duration::from_secs(secs.max(1))).await;
    }
}

async fn ingest(app: Arc<App>, w: Arc<Mutex<Db>>) {
    loop {
        match step(&app, &w).await {
            Ok(added) => {
                app.last_ok.store(unix_now(), Ordering::Relaxed);
                if let Err(e) = publish(&app, &w, added).await {
                    eprintln!("publish: {e}");
                }
            }
            Err(e) => eprintln!("ingest: {e}"),
        }
        tokio::select! { _ = tokio::time::sleep(Duration::from_secs(30)) => {}, _ = app.kick.notified() => {} }
    }
}

/// Bring the copy up to the node's tip. Returns how many blocks were added.
async fn step(app: &App, w: &Mutex<Db>) -> Res<u64> {
    let tip = app.node.tip_height().await?;
    let stored = w.lock().unwrap().tip()?;
    let (mut next, mut prev_tot, mut prev_hash): (u64, Totals, String) = match stored {
        None if app.start == 0 => (0, Totals::new(), String::new()),
        None => {
            // a trial fill from a later height: the block before it gives the totals and the hash to continue from
            let p = app.node.header(app.start - 1).await?;
            (app.start, p.total_difficulty, p.hash)
        }
        Some((h, _)) if h > tip => return Ok(0), // the node is behind us (it is syncing): wait
        Some((h, hash)) => {
            let on_node = app.node.header(h).await?;
            if on_node.hash != hash {
                // our newest block is no longer on the node's chain: step back one and look again
                eprintln!("reorg at {h}: stepping back");
                w.lock().unwrap().rollback_above(h.saturating_sub(1))?;
                return Box::pin(step(app, w)).await;
            }
            (h + 1, on_node.total_difficulty, hash)
        }
    };
    let (first, started) = (next, Instant::now());
    while next <= tip {
        let old = tip - next > app.keep;
        let to = (next + if old { 1999 } else { 99 }).min(tip);
        // only a block the node no longer has in full may be stored from its header; any other failure is retried
        let full = if old {
            None
        } else {
            match app.node.blocks(next, to).await {
                Ok(b) => Some(b),
                Err(e) if e.to_string().contains("NotFound") => None,
                Err(e) => return Err(e),
            }
        };
        match full {
            Some(blocks) => {
                let db = w.lock().unwrap();
                let tx = db.0.unchecked_transaction()?;
                for b in &blocks {
                    if !prev_hash.is_empty() && b.header.previous != prev_hash {
                        return Err(format!("block {} does not follow our tip (reorg), will retry", b.header.height).into());
                    }
                    db.put_block(b, diff_of(algo(&b.header.proof), &b.header.total_difficulty, &prev_tot))?;
                    if tip - b.header.height < 400 {
                        app.compat.put(&b.header);
                    }
                    prev_tot = b.header.total_difficulty.clone();
                    prev_hash = b.header.hash.clone();
                }
                tx.commit()?;
            }
            None => {
                // headers only: either too old for the node to have the full block, or the range call failed
                let node = &app.node;
                let hs: Vec<node::Header> = futures::stream::iter(next..=to).map(|i| async move { node.header(i).await }).buffered(app.par.max(1)).try_collect().await?;
                let db = w.lock().unwrap();
                let tx = db.0.unchecked_transaction()?;
                for h in &hs {
                    db.put_header(h, diff_of(algo(&h.proof), &h.total_difficulty, &prev_tot))?;
                    if tip - h.height < 400 {
                        app.compat.put(h);
                    }
                    prev_tot = h.total_difficulty.clone();
                    prev_hash = h.hash.clone();
                }
                tx.commit()?;
            }
        }
        next = to + 1;
        if app.pause > 0 {
            tokio::time::sleep(Duration::from_millis(app.pause)).await;
        }
        if (next - first) % 100_000 < 2000 && next - first > 2000 {
            let rate = (next - first) as f64 / started.elapsed().as_secs_f64();
            eprintln!("filled to {next} of {tip} ({rate:.0} blocks a second)");
        }
    }
    Ok(next - first)
}

/// After new blocks: refresh the ready-made first screen and the series, and tell open pages. The daily series is built whole
/// when the day turns; in between only its last day, the one still running, is counted again.
async fn publish(app: &App, w: &Mutex<Db>, added: u64) -> Res<()> {
    let have = app.tip.load(Ordering::Relaxed) > 0;
    if added == 0 && have && !app.dirty.swap(false, Ordering::Relaxed) {
        return Ok(());
    }
    let status = app.node.status().await.unwrap_or(Value::Null);
    let db = w.lock().unwrap();
    let latest = db.latest(120)?;
    let Some(top) = latest.first() else { return Ok(()) };
    let (height, ts) = (top["h"].as_u64().unwrap_or(0), top["ts"].as_i64().unwrap_or(0));
    let snap = json!({
        "height": height, "hash": top["hash"], "ts": ts,
        "supply": status["supply"], "max_supply": status["max_supply"], "halving_in": status["blocks_to_next_halving"], "peers": status["connections"],
        "day": db.day_stats(ts)?, "latest": latest, "nodes": app.has_nodes,
        "price": app.price.read().unwrap().clone(), "pools": app.pools.read().unwrap().clone(),
    });
    *app.snap.write().unwrap() = Bytes::from(serde_json::to_vec(&snap)?);
    db.set_meta("price", &snap["price"].to_string())?;
    db.set_meta("pools", &snap["pools"].to_string())?;
    app.tip.store(height, Ordering::Relaxed);
    {
        let day = ts / 86400;
        let turned = app.daily_day.swap(day, Ordering::Relaxed) != day;
        let mut all = app.daily_all.lock().unwrap();
        if turned || !db.refresh_day(&mut all, day)? {
            let t = Instant::now();
            *all = db.series(86400, 0)?;
            eprintln!("daily series rebuilt in {:.2} s", t.elapsed().as_secs_f64());
        }
        *app.daily.write().unwrap() = Bytes::from(serde_json::to_vec(&*all)?);
    }
    // hourly points for the last two weeks, for the short chart ranges
    *app.recent.write().unwrap() = Bytes::from(serde_json::to_vec(&db.series(3600, ts - 14 * 86400)?)?);
    // open pages get the new blocks one by one; after a long fill they just reload the snapshot
    if have && added <= 20 {
        for b in latest.iter().take(added as usize).rev() {
            let _ = app.live.send(b.to_string());
        }
    }
    Ok(())
}

/* ---------------- what the explorer asks ---------------- */

const FOREVER: &str = "public, max-age=31536000, immutable";

fn json_bytes(body: Bytes, cache: &'static str) -> Response {
    ([(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, cache)], body).into_response()
}

fn answer(r: Res<Option<Value>>, cache: &'static str) -> Response {
    match r {
        Ok(Some(v)) => json_bytes(Bytes::from(v.to_string()), cache),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn snapshot(State(a): State<Arc<App>>) -> Response {
    json_bytes(a.snap.read().unwrap().clone(), "no-cache")
}

async fn daily(State(a): State<Arc<App>>) -> Response {
    json_bytes(a.daily.read().unwrap().clone(), "public, max-age=300")
}

fn unix_now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// For monitoring: 200 while the feed is level with the node (it checks at least every 30 seconds), 503 once it has
/// not managed that for three minutes: the node is down, or the feed is stuck.
async fn health(State(a): State<Arc<App>>) -> Response {
    let (age, height) = (unix_now() - a.last_ok.load(Ordering::Relaxed), a.tip.load(Ordering::Relaxed));
    let ok = age < 180 && height > 0;
    let body = json!({ "ok": ok, "height": height, "seconds_since_level_with_node": age }).to_string();
    (if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, [(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, "no-store")], body).into_response()
}

/// Connected peers and nodes seen in 30 days, by place: no network addresses.
async fn nodes(State(a): State<Arc<App>>) -> Response {
    json_bytes(a.nodes.read().unwrap().clone(), "public, max-age=30")
}

async fn recent(State(a): State<Arc<App>>) -> Response {
    json_bytes(a.recent.read().unwrap().clone(), "public, max-age=30")
}

/// The data is public and read-only, so any page may read it.
async fn open(mut r: Response) -> Response {
    r.headers_mut().insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    r
}

/// A page of blocks, newest first: `?before=<height>&n=<up to 100>&algo=rx|pp|ck`. `next` is the height to pass as
/// `before` for the following page.
async fn blocks(State(a): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    let before = q.get("before").and_then(|v| v.parse().ok());
    let algo = q.get("algo").and_then(|v| ["rx", "pp", "ck"].iter().position(|k| k == v)).map(|i| i as u8);
    let n = q.get("n").and_then(|v| v.parse().ok()).unwrap_or(25usize).min(100);
    let r = a.read.lock().unwrap().list(before, algo, n).map(|rows| Some(json!({ "next": rows.last().and_then(|b| b["h"].as_u64()), "rows": rows })));
    answer(r, "public, max-age=5")
}

/// A block by height or by hash. Once it is 60 blocks deep it cannot change, so it may be cached for ever.
async fn block(State(a): State<Arc<App>>, Path(id): Path<String>) -> Response {
    let mut deep = false;
    let r = (|| -> Res<Option<Value>> {
        let db = a.read.lock().unwrap();
        let h = if id.len() <= 9 && id.bytes().all(|c| c.is_ascii_digit()) {
            id.parse()?
        } else {
            match db.height_of_hash(&id)? {
                Some(h) => h,
                None => return Ok(None),
            }
        };
        deep = a.tip.load(Ordering::Relaxed) > h + 60;
        db.block(h)
    })();
    answer(r, if deep { FOREVER } else { "public, max-age=5" })
}

async fn kernel(State(a): State<Arc<App>>, Path(id): Path<String>) -> Response {
    answer(a.read.lock().unwrap().kernel(&id), "public, max-age=60")
}

async fn output(State(a): State<Arc<App>>, Path(id): Path<String>) -> Response {
    answer(a.read.lock().unwrap().output(&id), "public, max-age=5")
}

/// Transactions waiting for the next block: the node's pool size, asked every five seconds. Pages hear of it only
/// when the number changes. A node that does not answer leaves the last number standing.
async fn waiting(app: Arc<App>) {
    loop {
        if let Ok(n) = app.node.pool_size().await {
            if app.waiting.swap(n, Ordering::Relaxed) != n {
                let _ = app.waiting_tx.send(n);
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// For every open page: one event per new block ("block"), and the number of waiting transactions ("pool") when
/// the page connects and whenever it changes.
async fn live(State(a): State<Arc<App>>) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let pool = |n: u64| -> Result<Event, Infallible> { Ok(Event::default().event("pool").data(n.to_string())) };
    let first = futures::stream::once(std::future::ready(pool(a.waiting.load(Ordering::Relaxed))));
    let blocks = BroadcastStream::new(a.live.subscribe()).filter_map(|m| async move { m.ok().map(|d| Ok(Event::default().event("block").data(d))) });
    let pools = BroadcastStream::new(a.waiting_tx.subscribe()).filter_map(move |m| async move { m.ok().map(pool) });
    Sse::new(first.chain(futures::stream::select(blocks, pools))).keep_alive(KeepAlive::default())
}

/// The node calls this when it accepts a block. The body is not trusted or parsed: it only wakes the follower,
/// which then reads the block from the node itself.
async fn hook(State(a): State<Arc<App>>) -> StatusCode {
    a.kick.notify_one();
    StatusCode::NO_CONTENT
}
