# epic-explorer

A block explorer for [Epic Cash](https://epiccash.com). It runs the official explorer at
[explorer.epiccash.com](https://explorer.epiccash.com).

| Path | What it holds |
|---|---|
| `feed/` | `epic-feed`, a Rust service. It follows an Epic node into SQLite and serves the JSON API, the `/light` pages and the previous explorer's API |
| `web/index.html` | The page: one static file with no build step |
| `pools/epicpool-adapter.py` | An optional adapter that converts the epicpool.io and MineFleet pool APIs to the shape the feed reads |

## Build

Requires Rust 1.85 or newer (edition 2024).

```
cd feed
cargo build --release --locked
cargo test
```

The binary is `feed/target/release/epic-feed`. SQLite is bundled. The only system library it needs is OpenSSL, for
outgoing HTTPS. The binary runs on systems with the same glibc it was built against, or a newer one.

## Run

1. Run an Epic node (4.x) with its foreign API reachable from the feed.
2. Start the feed:

   ```
   EPIC_NODE=http://127.0.0.1:3413 FEED_DB=feed.db FEED_LISTEN=127.0.0.1:8080 feed/target/release/epic-feed
   ```

   An empty database fills from the node's headers first. To try it quickly, set `FEED_START` to a recent height.
3. Optional: tell the feed about each new block. In the node's `epic-server.toml`, under
   `[server.webhook_config]`, set `block_accepted_url = "http://127.0.0.1:8080/hook/block"`. Without it the feed checks
   the tip every 30 seconds.
4. Serve `web/index.html` and route `/api`, `/epic_explorer/` and `/light` to the feed on the same site, behind
   any reverse proxy. Keep `/hook/` off the public site.

## Configuration

The feed reads its settings from environment variables. `.env.example` lists all of them with their defaults. The main
ones:

| Variable | Default | Meaning |
|---|---|---|
| `EPIC_NODE` | `http://127.0.0.1:3413` | Node URLs, comma-separated. The feed reads from the first one while it answers and is within 1 block of the best tip, and from the next one otherwise. It switches back by itself |
| `FEED_DB` | `feed.db` | SQLite database file |
| `FEED_LISTEN` | `127.0.0.1:8080` | Listen address |
| `FEED_NODE_SECRET_FILE`, `FEED_GEO` | unset | The Nodes page needs both: see below |
| `FEED_POOLS` | two public pools | Pools for the Mining page, as `Name=URL;Name=URL`. Each URL answers in the IniAku `/api/pool/stats` shape |
| `FEED_PRICE_URL` | CoinGecko | Price source |
| `FEED_SITE_OFFICIAL` | empty | Set to `1` only on the Epic Cash project's own explorer |
| `FEED_MADE_BY_NAME`, `FEED_MADE_BY_URL` | BT Labs | The "Made by" line of the light pages. An empty name removes the line |

### The page

`web/index.html` reads its settings from one `<script>` line near the end of the body:

- `window.EPIC_API`: the feed's address. An empty string means the same site. When it is not set, the page shows
  sample data. While testing, `?api=<url>` overrides it.
- `window.EPIC_SITE`:
  - `official`: `true` only on the Epic Cash project's own explorer.
  - `madeBy`: `{ name, url }` for the footer. `null` removes the line.
  - `market`: where the price in the top bar links to.
- `window.EPIC_MINING_API`: where the Mining page reads pool statistics (`/api/v1/mining.json`,
  `/api/v1/mining/history.json`) and pool icons (`/api/v1/icons.json?kind=pool`). It defaults to the Epic status page.
  When that address does not answer, the page shows the pools the feed reports.

### The Nodes page

The Nodes page counts the node's peers by place and shows them on a map. It does not show network addresses. It needs
two things:

- The node's API secret, for the peer lists of the owner API. Set `api_secret_path` in the node's config, then point
  `FEED_NODE_SECRET_FILE` to the node's `.api_secret`. The feed sends the secret only to `FEED_OWNER_NODE`, which
  defaults to the first `EPIC_NODE`.
- A location database. Download the free **DB-IP IP to City Lite** database in MMDB format from
  [db-ip.com](https://db-ip.com/db/download/ip-to-city-lite), unpack it, and point `FEED_GEO` to the `.mmdb` file. It is
  published under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), and the page credits DB-IP as the licence
  asks. DB-IP updates it monthly. To update it, rename the new file over the old one (never write to the file in
  place) and restart the feed.

### Pools

The feed reads each pool in `FEED_POOLS` once a minute. A pool whose API has another shape can go through
`pools/epicpool-adapter.py` (Python 3, standard library only). It serves epicpool.io at `/api/pool/stats` and MineFleet
at `/minefleet/api/pool/stats` on `ADAPTER_LISTEN` (default `127.0.0.1:8081`). It caches each pool for a minute. When a
pool fails, it serves the last good answer for up to an hour.

## API

All routes answer GET.

| Route | Answer |
|---|---|
| `/api/snapshot` | Everything the first screen needs: tip, latest blocks, difficulty, supply, price, pools |
| `/api/live` | Server-sent events: one per new block (`block`), and the number of waiting transactions (`pool`) |
| `/api/series/daily` | Daily series over the whole chain: blocks, block time, difficulty per algorithm, transactions, fees |
| `/api/series/recent` | The same series over recent blocks |
| `/api/blocks?before=&algo=rx\|pp\|ck&n=` | A page of blocks, newest first (`n` up to 100) |
| `/api/block/{height or hash}` | One block with its kernels, inputs and outputs |
| `/api/kernel/{excess}` | A kernel and its block |
| `/api/output/{commitment}` | An output and its block |
| `/api/nodes` | Connected peers and nodes seen in 90 days, by place (when the Nodes page is set up) |
| `/api/health` | 200 while the feed has been level with its node within the last 3 minutes, 503 otherwise |

The `/light` pages show the same data as plain text pages with no script: `/light`, `/light/blocks`,
`/light/block/{id}`, `/light/kernel/{id}`, `/light/output/{id}`, `/light/search`, `/light/charts`, `/light/mining` and
`/light/nodes`.

### Routes of the previous explorer

The previous explorer's API still answers, for services that call it. Field names, nesting and value types follow the
old answers. `feed/tests/fixtures/compat` holds captures of the old answers, and the tests check the feed's answers
against them.

- `/api?q=` with `getblockcount`, `getblockhash` (`&height=`), `getdifficulty`, `getdifficulty-randomx`,
  `getdifficulty-progpow`, `getdifficulty-cuckoo`, `reward`, `circulating`, `totalcoins`, `average-blocktime`, `info`
  and `getkernel` (`&excess=`)
- `/epic_explorer/v1/blockchain_block/list`, `/latestblockdetails`, `/blockminedchart`, `/blockcount`, `/{id}` and
  `/getepicmineapi`

Differences from the old explorer: `Fee` is the true value, the output proof fields are null, and the `miningpools`
route is gone. The old page addresses (`/blockdetail/<id>`, `/kernel/<excess>`, `/chart…`) can be redirected to the page
by the reverse proxy.

## Third-party code and data

- Rust crates: see `feed/Cargo.lock`. All of them use permissive licences (MIT, Apache-2.0, ISC, BSD, Zlib,
  Unicode-3.0).
- The page loads these from jsDelivr at run time: [uPlot](https://github.com/leeoniya/uPlot) (MIT),
  [d3-geo and d3-array](https://d3js.org) (ISC), [topojson-client](https://github.com/topojson/topojson-client) (ISC),
  [MapLibre GL JS](https://maplibre.org) (BSD-3-Clause) and [flag-icons](https://github.com/lipis/flag-icons) (MIT).
  It loads the Geist and Archivo fonts from Google Fonts (SIL OFL 1.1).
- The country outlines embedded in the page come from [Natural Earth](https://www.naturalearthdata.com) (public
  domain).
- Node locations come from [DB-IP](https://db-ip.com) (CC BY 4.0). The database is not part of this repository.
- The Epic Cash name, wordmark and coin symbol belong to the Epic Cash project.

## Licence

Apache-2.0, see `LICENSE`. Copyright 2026 BT Labs Ltd.
