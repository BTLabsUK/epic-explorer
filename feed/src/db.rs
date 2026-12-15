//! The feed's own copy of the chain: one SQLite file, compact rows, every lookup by key.
//! Old blocks come from headers only (the node drops full blocks after about a week), so their kernel, input, output and
//! fee columns are NULL; blocks seen while the feed runs carry everything.
use crate::node::{algo, ts_of, Block, Header, Res};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS blocks(
  height INTEGER PRIMARY KEY, hash BLOB NOT NULL, ts INTEGER NOT NULL, algo INTEGER NOT NULL, diff INTEGER NOT NULL,
  kernels INTEGER, inputs INTEGER, outputs INTEGER, fees INTEGER);
CREATE INDEX IF NOT EXISTS blocks_hash ON blocks(hash);
CREATE TABLE IF NOT EXISTS kernels(
  excess BLOB PRIMARY KEY, height INTEGER NOT NULL, fee INTEGER NOT NULL, coinbase INTEGER NOT NULL, lock_height INTEGER NOT NULL) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS kernels_height ON kernels(height);
CREATE TABLE IF NOT EXISTS outputs(
  commitment BLOB PRIMARY KEY, height INTEGER NOT NULL, coinbase INTEGER NOT NULL, mmr INTEGER NOT NULL, spent_at INTEGER) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS outputs_height ON outputs(height);
CREATE INDEX IF NOT EXISTS outputs_spent ON outputs(spent_at) WHERE spent_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS peer_counts(ts INTEGER PRIMARY KEY, connected INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS seen_days(day INTEGER PRIMARY KEY, n INTEGER NOT NULL);
-- nodes the node has forgotten but the feed still counts as seen: place, version and time only, no address or other id
CREATE TABLE IF NOT EXISTS seen_nodes(id INTEGER PRIMARY KEY, last INTEGER NOT NULL, ver TEXT NOT NULL, place TEXT);
CREATE INDEX IF NOT EXISTS seen_nodes_last ON seen_nodes(last);
CREATE TABLE IF NOT EXISTS days_ext(day INTEGER PRIMARY KEY, tx INTEGER, inputs INTEGER, outputs INTEGER, avg_fee REAL, source TEXT NOT NULL);
";

pub struct Db(pub Connection);

/// One block row, with the time of the block before it as the last column.
const ROW: &str = "SELECT b.height, b.hash, b.ts, b.algo, b.diff, b.kernels, b.inputs, b.outputs, b.fees, (SELECT p.ts FROM blocks p WHERE p.height = b.height - 1) FROM blocks b";

fn unhex(s: &str) -> Res<Vec<u8>> {
    Ok(hex::decode(s)?)
}

impl Db {
    pub fn open(path: &str) -> Res<Db> {
        let c = Connection::open(path)?;
        c.pragma_update(None, "journal_mode", "WAL")?;
        c.pragma_update(None, "synchronous", "NORMAL")?;
        c.busy_timeout(std::time::Duration::from_secs(10))?;
        c.execute_batch(SCHEMA)?;
        Ok(Db(c))
    }

    pub fn memory() -> Res<Db> {
        let c = Connection::open_in_memory()?;
        c.execute_batch(SCHEMA)?;
        Ok(Db(c))
    }

    /// How many peers the node was connected to at a moment (kept for two days).
    pub fn count_connected(&self, ts: i64, n: i64) -> Res<()> {
        self.0.execute("INSERT OR REPLACE INTO peer_counts(ts, connected) VALUES(?1, ?2)", params![ts, n])?;
        self.0.execute("DELETE FROM peer_counts WHERE ts < ?1", [ts - 2 * 86400])?;
        Ok(())
    }

    pub fn connected_trend(&self, since: i64) -> Res<Vec<i64>> {
        let mut q = self.0.prepare_cached("SELECT connected FROM peer_counts WHERE ts >= ?1 ORDER BY ts")?;
        let v = q.query_map([since], |r| r.get(0))?.collect::<Result<Vec<i64>, _>>()?;
        Ok(v)
    }

    /// How many nodes were seen within a day, one figure per day (the largest reading of that day).
    pub fn count_seen(&self, day: i64, n: i64) -> Res<()> {
        self.0.execute("INSERT INTO seen_days(day, n) VALUES(?1, ?2) ON CONFLICT(day) DO UPDATE SET n = MAX(n, excluded.n)", params![day, n])?;
        Ok(())
    }

    pub fn seen_trend(&self, since_day: i64) -> Res<Vec<i64>> {
        let mut q = self.0.prepare_cached("SELECT n FROM seen_days WHERE day >= ?1 ORDER BY day")?;
        let v = q.query_map([since_day], |r| r.get(0))?.collect::<Result<Vec<i64>, _>>()?;
        Ok(v)
    }

    /// Keeps a node the node has forgotten: when it last reached it, its version and its place (None: no known place).
    pub fn keep_seen(&self, last: i64, ver: &str, place: Option<&Value>) -> Res<i64> {
        self.0.execute("INSERT INTO seen_nodes(last, ver, place) VALUES(?1, ?2, ?3)", params![last, ver, place.map(|p| p.to_string())])?;
        Ok(self.0.last_insert_rowid())
    }

    /// In one go: drops kept nodes the node knows again, and notes how many peers the node knew per place and version
    /// (`counts`, JSON), which tells after a restart which peers are new to the node's list.
    pub fn settle_seen(&self, drop: &[i64], counts: &str) -> Res<()> {
        let t = self.0.unchecked_transaction()?;
        for id in drop {
            t.execute("DELETE FROM seen_nodes WHERE id = ?1", [id])?;
        }
        t.execute("INSERT INTO meta(k, v) VALUES('seen_prev', ?1) ON CONFLICT(k) DO UPDATE SET v = excluded.v", [counts])?;
        t.commit()?;
        Ok(())
    }

    /// Kept nodes last reached at or after `since`, after deleting the older ones: (id, last, version, place).
    pub fn seen_kept(&self, since: i64) -> Res<Vec<(i64, i64, String, Option<Value>)>> {
        self.0.execute("DELETE FROM seen_nodes WHERE last < ?1", [since])?;
        let mut q = self.0.prepare_cached("SELECT id, last, ver, place FROM seen_nodes ORDER BY last DESC")?;
        let v = q
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?, r.get::<_, Option<String>>(3)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(v.into_iter().map(|(id, last, ver, p)| (id, last, ver, p.and_then(|s| serde_json::from_str(&s).ok()))).collect())
    }

    /// Height and hash of the newest block stored.
    pub fn tip(&self) -> Res<Option<(u64, String)>> {
        Ok(self.0.query_row("SELECT height, hash FROM blocks ORDER BY height DESC LIMIT 1", [], |r| Ok((r.get::<_, u64>(0)?, hex::encode(r.get::<_, Vec<u8>>(1)?)))).optional()?)
    }

    pub fn meta(&self, k: &str) -> Res<Option<String>> {
        Ok(self.0.query_row("SELECT v FROM meta WHERE k = ?1", [k], |r| r.get(0)).optional()?)
    }

    pub fn set_meta(&self, k: &str, v: &str) -> Res<()> {
        self.0.execute("INSERT INTO meta(k, v) VALUES(?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v", params![k, v])?;
        Ok(())
    }

    /// A block known by its header only.
    pub fn put_header(&self, h: &Header, diff: u64) -> Res<()> {
        self.0.execute(
            "INSERT OR REPLACE INTO blocks(height, hash, ts, algo, diff) VALUES(?1, ?2, ?3, ?4, ?5)",
            params![h.height, unhex(&h.hash)?, ts_of(&h.timestamp)?, algo(&h.proof), diff as i64],
        )?;
        Ok(())
    }

    /// A full block: its row, its kernels and outputs, and the outputs it spends.
    pub fn put_block(&self, b: &Block, diff: u64) -> Res<()> {
        let h = &b.header;
        let fees: u64 = b.kernels.iter().map(|k| k.fee).sum();
        self.0.execute(
            "INSERT OR REPLACE INTO blocks(height, hash, ts, algo, diff, kernels, inputs, outputs, fees) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![h.height, unhex(&h.hash)?, ts_of(&h.timestamp)?, algo(&h.proof), diff as i64, b.kernels.len(), b.inputs.len(), b.outputs.len(), fees as i64],
        )?;
        let mut k = self.0.prepare_cached("INSERT OR REPLACE INTO kernels(excess, height, fee, coinbase, lock_height) VALUES(?1, ?2, ?3, ?4, ?5)")?;
        for x in &b.kernels {
            k.execute(params![unhex(&x.excess)?, h.height, x.fee as i64, x.features == "Coinbase", x.lock_height])?;
        }
        let mut o = self.0.prepare_cached("INSERT OR REPLACE INTO outputs(commitment, height, coinbase, mmr) VALUES(?1, ?2, ?3, ?4)")?;
        for x in &b.outputs {
            o.execute(params![unhex(&x.commit)?, h.height, x.output_type == "Coinbase", x.mmr_index])?;
        }
        let mut s = self.0.prepare_cached("UPDATE outputs SET spent_at = ?2 WHERE commitment = ?1")?;
        for c in &b.inputs {
            s.execute(params![unhex(c)?, h.height])?;
        }
        Ok(())
    }

    /// Forget everything above a height (a reorg): the blocks, what they created and what they spent.
    pub fn rollback_above(&self, height: u64) -> Res<()> {
        self.0.execute("UPDATE outputs SET spent_at = NULL WHERE spent_at > ?1", [height])?;
        self.0.execute("DELETE FROM outputs WHERE height > ?1", [height])?;
        self.0.execute("DELETE FROM kernels WHERE height > ?1", [height])?;
        self.0.execute("DELETE FROM blocks WHERE height > ?1", [height])?;
        Ok(())
    }

    fn row(r: &rusqlite::Row, prev_ts: Option<i64>) -> rusqlite::Result<Value> {
        let ts: i64 = r.get(2)?;
        let name = ["rx", "pp", "ck"][r.get::<_, usize>(3)?.min(2)];
        Ok(json!({
            "h": r.get::<_, u64>(0)?, "hash": hex::encode(r.get::<_, Vec<u8>>(1)?), "ts": ts, "algo": name,
            "diff": r.get::<_, i64>(4)?, "dt": prev_ts.map(|p| ts - p),
            "kernels": r.get::<_, Option<i64>>(5)?, "inputs": r.get::<_, Option<i64>>(6)?, "outputs": r.get::<_, Option<i64>>(7)?, "fees": r.get::<_, Option<i64>>(8)?,
        }))
    }

    /// Blocks newest first, each with the seconds it took after the block before it. `before` pages down the chain,
    /// `algo` keeps one algorithm.
    pub fn list(&self, before: Option<u64>, algo: Option<u8>, n: usize) -> Res<Vec<Value>> {
        let mut q = self.0.prepare_cached(&format!("{ROW} WHERE (?1 IS NULL OR b.height < ?1) AND (?2 IS NULL OR b.algo = ?2) ORDER BY b.height DESC LIMIT ?3"))?;
        let rows = q.query_map(params![before, algo, n], |r| Self::row(r, r.get(9)?))?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// The blocks just above a height, newest first: the way back up the chain from a page of older blocks.
    pub fn list_after(&self, after: u64, algo: Option<u8>, n: usize) -> Res<Vec<Value>> {
        let mut q = self.0.prepare_cached(&format!("{ROW} WHERE b.height > ?1 AND (?2 IS NULL OR b.algo = ?2) ORDER BY b.height ASC LIMIT ?3"))?;
        let mut rows = q.query_map(params![after, algo, n], |r| Self::row(r, r.get(9)?))?.collect::<Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    /// When a block was found.
    pub fn time_of(&self, height: u64) -> Res<Option<i64>> {
        Ok(self.0.query_row("SELECT ts FROM blocks WHERE height = ?1", [height], |r| r.get(0)).optional()?)
    }

    /// Average difficulty and number of blocks for each algorithm over the 24 hours before `now`.
    pub fn day_diffs(&self, now: i64) -> Res<[(f64, i64); 3]> {
        let mut out = [(0.0, 0); 3];
        let mut q = self.0.prepare_cached("SELECT algo, AVG(diff), COUNT(*) FROM blocks WHERE ts > ?1 GROUP BY algo")?;
        let mut rows = q.query([now - 86400])?;
        while let Some(r) = rows.next()? {
            let k: usize = r.get(0)?;
            if k < 3 {
                out[k] = (r.get(1)?, r.get(2)?);
            }
        }
        Ok(out)
    }

    pub fn latest(&self, n: usize) -> Res<Vec<Value>> {
        self.list(None, None, n)
    }

    pub fn height_of_hash(&self, hash: &str) -> Res<Option<u64>> {
        Ok(self.0.query_row("SELECT height FROM blocks WHERE hash = ?1", [unhex(hash)?], |r| r.get(0)).optional()?)
    }

    /// One block with its kernels and outputs (empty lists when only its header is known).
    pub fn block(&self, height: u64) -> Res<Option<Value>> {
        let b = self.0.query_row(&format!("{ROW} WHERE b.height = ?1"), [height], |r| Self::row(r, r.get(9)?)).optional()?;
        let Some(mut b) = b else { return Ok(None) };
        let mut q = self.0.prepare_cached("SELECT excess, fee, coinbase, lock_height FROM kernels WHERE height = ?1")?;
        let ks: Vec<Value> = q.query_map([height], |r| Ok(json!({ "excess": hex::encode(r.get::<_, Vec<u8>>(0)?), "fee": r.get::<_, i64>(1)?, "coinbase": r.get::<_, bool>(2)?, "lock_height": r.get::<_, i64>(3)? })))?.collect::<Result<_, _>>()?;
        let mut q = self.0.prepare_cached("SELECT commitment, coinbase, mmr, spent_at FROM outputs WHERE height = ?1")?;
        let os: Vec<Value> = q.query_map([height], |r| Ok(json!({ "commit": hex::encode(r.get::<_, Vec<u8>>(0)?), "coinbase": r.get::<_, bool>(1)?, "mmr": r.get::<_, i64>(2)?, "spent_at": r.get::<_, Option<i64>>(3)? })))?.collect::<Result<_, _>>()?;
        // imported history marks an output that was spent in a block it does not know with height 0: those are not
        // inputs of the first block (there are several hundred thousand of them)
        let mut q = self.0.prepare_cached("SELECT commitment FROM outputs WHERE spent_at = ?1 AND ?1 > 0")?;
        let ins: Vec<Value> = q.query_map([height], |r| Ok(json!(hex::encode(r.get::<_, Vec<u8>>(0)?))))?.collect::<Result<_, _>>()?;
        b["kernel_list"] = json!(ks);
        b["output_list"] = json!(os);
        b["input_list"] = json!(ins);
        Ok(Some(b))
    }

    pub fn kernel(&self, excess: &str) -> Res<Option<Value>> {
        Ok(self.0.query_row("SELECT height, fee, coinbase, lock_height FROM kernels WHERE excess = ?1", [unhex(excess)?], |r| {
            Ok(json!({ "excess": excess, "height": r.get::<_, i64>(0)?, "fee": r.get::<_, i64>(1)?, "coinbase": r.get::<_, bool>(2)?, "lock_height": r.get::<_, i64>(3)? }))
        }).optional()?)
    }

    pub fn output(&self, commit: &str) -> Res<Option<Value>> {
        Ok(self.0.query_row("SELECT height, coinbase, mmr, spent_at FROM outputs WHERE commitment = ?1", [unhex(commit)?], |r| {
            Ok(json!({ "commit": commit, "height": r.get::<_, i64>(0)?, "coinbase": r.get::<_, bool>(1)?, "mmr": r.get::<_, i64>(2)?, "spent_at": r.get::<_, Option<i64>>(3)? }))
        }).optional()?)
    }

    /// One row per time bucket (a day, an hour), as columns (what the charts take): blocks and average difficulty per
    /// algorithm, average block time, and kernels and fees where full blocks are known.
    pub fn series(&self, bucket: i64, since: i64) -> Res<Value> {
        self.series_above(bucket, since, -1)
    }

    /// The same, from the blocks above a height only: a short walk by height instead of a pass over the whole chain.
    pub fn series_above(&self, bucket: i64, since: i64, above: i64) -> Res<Value> {
        let mut q = self.0.prepare_cached(
            "SELECT ts / ?1 AS d, COUNT(*), (MAX(ts) - MIN(ts)) * 1.0 / MAX(COUNT(*) - 1, 1),
               SUM(algo = 0), SUM(algo = 1), SUM(algo = 2),
               AVG(CASE WHEN algo = 0 THEN diff END), AVG(CASE WHEN algo = 1 THEN diff END), AVG(CASE WHEN algo = 2 THEN diff END),
               SUM(kernels), SUM(fees), COUNT(kernels), MAX(height)
             FROM blocks WHERE height > ?3 AND ts >= ?2 GROUP BY d ORDER BY d",
        )?;
        let mut cols: Vec<Vec<Value>> = vec![Vec::new(); 13];
        let mut rows = q.query([bucket, since, above])?;
        while let Some(r) = rows.next()? {
            cols[0].push(json!(r.get::<_, i64>(0)? * bucket));
            cols[1].push(json!(r.get::<_, i64>(1)?));
            cols[2].push(json!(r.get::<_, f64>(2)?));
            for i in 3..6 {
                cols[i].push(json!(r.get::<_, i64>(i)?));
            }
            for i in 6..9 {
                cols[i].push(json!(r.get::<_, Option<f64>>(i)?));
            }
            cols[9].push(json!(r.get::<_, Option<i64>>(9)?));
            cols[10].push(json!(r.get::<_, Option<i64>>(10)?));
            cols[11].push(json!(r.get::<_, i64>(11)?));
            cols[12].push(json!(r.get::<_, i64>(12)?));
        }
        let names = ["t", "blocks", "block_time", "blocks_rx", "blocks_pp", "blocks_ck", "diff_rx", "diff_pp", "diff_ck", "kernels", "fees", "full", "height"];
        let mut out: serde_json::Map<String, Value> = names.iter().zip(cols).map(|(k, v)| (k.to_string(), Value::Array(v))).collect();
        if bucket == 86400 {
            // days the node could not give in full, imported once from another explorer into the history table: transactions
            // and the average fee per day. Kept in their own columns so the page can tell them from the feed's own figures.
            let mut ext: std::collections::HashMap<i64, (Option<i64>, Option<f64>)> = std::collections::HashMap::new();
            let mut source = Value::Null;
            let mut q = self.0.prepare_cached("SELECT day, tx, avg_fee, source FROM days_ext")?;
            let mut rows = q.query([])?;
            while let Some(r) = rows.next()? {
                ext.insert(r.get(0)?, (r.get(1)?, r.get(2)?));
                source = json!(r.get::<_, String>(3)?);
            }
            if !ext.is_empty() {
                let days: Vec<i64> = out["t"].as_array().map(|a| a.iter().map(|t| t.as_i64().unwrap_or(0) / 86400).collect()).unwrap_or_default();
                out.insert("ext_tx".into(), days.iter().map(|d| json!(ext.get(d).and_then(|e| e.0))).collect());
                out.insert("ext_avg_fee".into(), days.iter().map(|d| json!(ext.get(d).and_then(|e| e.1))).collect());
                out.insert("ext_source".into(), source);
            }
        }
        Ok(Value::Object(out))
    }

    /// Bring the last day of a ready daily series up to date with the blocks that have come since it was built. The day that
    /// is still running changes with every block; the days before it do not, so only that one is counted again. False when
    /// the series does not end on `day` (a new day has begun, or there is no series yet): the caller then builds it whole.
    pub fn refresh_day(&self, all: &mut Value, day: i64) -> Res<bool> {
        let start = day * 86400;
        let (n, above) = match (all["t"].as_array(), all["height"].as_array()) {
            (Some(t), Some(h)) if t.len() >= 2 && h.len() == t.len() && t[t.len() - 1].as_i64() == Some(start) => match h[t.len() - 2].as_i64() {
                Some(above) => (t.len(), above),
                None => return Ok(false),
            },
            _ => return Ok(false),
        };
        let today = self.series_above(86400, start, above)?;
        if today["t"].as_array().map(|t| t.len()) != Some(1) || today["t"][0].as_i64() != Some(start) {
            return Ok(false);
        }
        let (Some(all), Some(today)) = (all.as_object_mut(), today.as_object()) else { return Ok(false) };
        for (k, v) in today {
            if let (Some(col), Some(x)) = (all.get_mut(k).and_then(Value::as_array_mut), v.as_array().and_then(|a| a.first())) {
                if col.len() == n {
                    col[n - 1] = x.clone();
                }
            }
        }
        Ok(true)
    }

    /// Headline numbers for the last 24 hours before `now`.
    pub fn day_stats(&self, now: i64) -> Res<Value> {
        Ok(self.0.query_row(
            "SELECT COUNT(*), (MAX(ts) - MIN(ts)) * 1.0 / MAX(COUNT(*) - 1, 1), SUM(algo = 0), SUM(algo = 1), SUM(algo = 2),
                    SUM(kernels) - COUNT(kernels), SUM(fees) FROM blocks WHERE ts > ?1",
            [now - 86400],
            |r| Ok(json!({ "blocks": r.get::<_, i64>(0)?, "block_time": r.get::<_, Option<f64>>(1)?, "rx": r.get::<_, Option<i64>>(2)?, "pp": r.get::<_, Option<i64>>(3)?,
                           "ck": r.get::<_, Option<i64>>(4)?, "tx": r.get::<_, Option<i64>>(5)?, "fees": r.get::<_, Option<i64>>(6)? })),
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::{diff_of, Totals};

    fn block() -> Block {
        serde_json::from_str(include_str!("../tests/fixtures/block.json")).unwrap()
    }

    #[test]
    fn a_real_block_goes_in_and_comes_back_by_every_key() {
        let db = Db::memory().unwrap();
        let b = block();
        db.put_block(&b, 12345).unwrap();
        let (h, hash) = db.tip().unwrap().unwrap();
        assert_eq!(h, b.header.height);
        assert_eq!(hash, b.header.hash);
        assert_eq!(db.height_of_hash(&b.header.hash).unwrap(), Some(h));
        let v = db.block(h).unwrap().unwrap();
        assert_eq!(v["kernel_list"].as_array().unwrap().len(), b.kernels.len());
        assert_eq!(v["output_list"].as_array().unwrap().len(), b.outputs.len());
        assert_eq!(v["algo"], "rx");
        let k = db.kernel(&b.kernels[0].excess).unwrap().unwrap();
        assert_eq!(k["height"], h);
        assert_eq!(k["coinbase"], true);
        let o = db.output(&b.outputs[0].commit).unwrap().unwrap();
        assert_eq!(o["spent_at"], Value::Null);
    }

    #[test]
    fn spending_and_rolling_back() {
        let db = Db::memory().unwrap();
        let b = block();
        db.put_block(&b, 1).unwrap();
        let mut next = b.clone();
        next.header.height += 1;
        next.header.hash = "ab".repeat(32);
        next.inputs = vec![b.outputs[0].commit.clone()];
        next.outputs.clear();
        next.kernels.clear();
        db.put_block(&next, 1).unwrap();
        assert_eq!(db.output(&b.outputs[0].commit).unwrap().unwrap()["spent_at"], next.header.height);
        assert_eq!(db.block(next.header.height).unwrap().unwrap()["input_list"].as_array().unwrap().len(), 1);
        db.rollback_above(b.header.height).unwrap();
        assert_eq!(db.tip().unwrap().unwrap().0, b.header.height);
        assert_eq!(db.output(&b.outputs[0].commit).unwrap().unwrap()["spent_at"], Value::Null);
    }

    #[test]
    fn an_old_header_and_block_difficulty() {
        let h: Header = serde_json::from_str(include_str!("../tests/fixtures/header_1000.json")).unwrap();
        assert_eq!(h.height, 1000);
        assert_eq!(algo(&h.proof), 1);
        let mut prev: Totals = h.total_difficulty.clone();
        *prev.get_mut("progpow").unwrap() -= 777;
        assert_eq!(diff_of(1, &h.total_difficulty, &prev), 777);
        assert_eq!(diff_of(0, &h.total_difficulty, &prev), 0);
        let db = Db::memory().unwrap();
        db.put_header(&h, 777).unwrap();
        let v = db.block(1000).unwrap().unwrap();
        assert_eq!(v["kernels"], Value::Null);
        assert_eq!(v["ts"], 1567514429);
        assert_eq!(db.series(86400, 0).unwrap()["blocks"][0], 1);
        assert_eq!(db.list(Some(1001), Some(1), 5).unwrap().len(), 1);
        assert_eq!(db.list(Some(1000), None, 5).unwrap().len(), 0);
    }

    /// The day that is still running must keep up with its blocks: it used to stay as it was at the first block after midnight
    /// (one block, a block time of 0 s, no transactions) until the next day began.
    #[test]
    fn the_running_day_keeps_up() {
        let h: Header = serde_json::from_str(include_str!("../tests/fixtures/header_1000.json")).unwrap();
        let db = Db::memory().unwrap();
        let put = |height: u64, stamp: &str| {
            let mut x = h.clone();
            x.height = height;
            x.hash = format!("{height:064x}");
            x.timestamp = stamp.to_string();
            db.put_header(&x, 5).unwrap();
        };
        put(10, "2026-11-18T23:58:00+00:00");
        put(11, "2026-11-18T23:59:00+00:00");
        put(12, "2026-11-19T00:00:10+00:00");
        let day = ts_of("2026-11-19T00:00:10+00:00").unwrap() / 86400;
        let mut all = db.series(86400, 0).unwrap();
        assert_eq!(all["blocks"], json!([2, 1]));
        assert_eq!(all["block_time"][1], 0.0);
        put(13, "2026-11-19T00:01:10+00:00");
        put(14, "2026-11-19T00:02:20+00:00");
        assert!(db.refresh_day(&mut all, day).unwrap());
        assert_eq!(all["blocks"], json!([2, 3]));
        assert_eq!(all["block_time"][1], 65.0);
        assert_eq!(all["height"], json!([11, 14]));
        assert_eq!(all, db.series(86400, 0).unwrap());
        // the next day has begun: nothing to bring up to date, the caller builds the series again
        put(15, "2026-11-20T00:00:05+00:00");
        assert!(!db.refresh_day(&mut all, day + 1).unwrap());
        assert!(!db.refresh_day(&mut json!({}), day).unwrap());
    }
}
