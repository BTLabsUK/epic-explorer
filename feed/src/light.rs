//! The light explorer: every page as 66 columns of plain characters. No script, nothing from another host.
//!
//! One renderer, three outputs: plain text (curl and the like), plain HTML (text browsers), and HTML with a little
//! CSS that keeps the wheel turning and the seconds counting. A kernel or an output is 66 characters long, which
//! sets the width of the page. Pages are drawn from the same ready-made snapshot and the same database as the API.
use crate::App;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

const W: usize = 66;
const BASE: &str = "/light";

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Text,
    Plain,
    Rich,
}

/// A run of characters on a line, and what a browser adds to it.
#[derive(Clone, Debug)]
enum P {
    T(String),
    /// a run in one of the page's few colours
    C(&'static str, String),
    /// a link: address, colour ("" for none), text
    A(String, &'static str, String),
    /// markup for the full page, and the characters that stand for it everywhere else
    Raw(String, String),
    /// a one-field form on a line of its own: address, field name, hint, value, button, field width in characters (0 fills the line)
    Form(String, &'static str, &'static str, String, &'static str, usize),
}

type Line = Vec<P>;

fn t(s: impl Into<String>) -> P {
    P::T(s.into())
}

fn c(cls: &'static str, s: impl Into<String>) -> P {
    P::C(cls, s.into())
}

fn a(href: impl Into<String>, cls: &'static str, s: impl Into<String>) -> P {
    P::A(href.into(), cls, s.into())
}

fn vis(l: &[P]) -> usize {
    l.iter()
        .map(|p| match p {
            P::T(s) | P::C(_, s) | P::A(_, _, s) | P::Raw(_, s) => s.chars().count(),
            P::Form(..) => 0,
        })
        .sum()
}

fn pad(l: &mut Line, col: usize) {
    let n = vis(l);
    if n < col {
        l.push(t(" ".repeat(col - n)));
    }
}

/// Pieces set at the left edge, and pieces set against the right edge.
fn sides(mut left: Line, right: Line) -> Line {
    let n = vis(&left) + vis(&right);
    left.push(t(" ".repeat(if n < W { W - n } else { 1 })));
    left.extend(right);
    left
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

fn int(n: i64) -> String {
    let s = n.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    if n < 0 { format!("-{out}") } else { out }
}

fn dur(s: i64) -> String {
    if s < 60 {
        format!("{s} s")
    } else if s < 3600 {
        format!("{}:{:02}", s / 60, s % 60)
    } else if s < 86400 {
        format!("{} h {:02} min", s / 3600, s % 3600 / 60)
    } else {
        format!("{} d {} h", s / 86400, s % 86400 / 3600)
    }
}

fn utc(ts: i64, f: &str) -> String {
    chrono::DateTime::from_timestamp(ts, 0).map(|d| d.format(f).to_string()).unwrap_or_default()
}

/// An amount the chain holds in units of a hundred-millionth, as EPIC.
fn epic(n: i64) -> String {
    let s = format!("{:.8}", n as f64 / 1e8);
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

/// Names from outside (countries, pools, versions) in the page's 7-bit alphabet, cut to a width.
fn ascii(s: &str, width: usize) -> String {
    s.chars()
        .map(|ch| match ch {
            ' '..='~' => ch,
            'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => 'a',
            'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' => 'A',
            'ç' => 'c',
            'Ç' => 'C',
            'è' | 'é' | 'ê' | 'ë' => 'e',
            'È' | 'É' | 'Ê' | 'Ë' => 'E',
            'ì' | 'í' | 'î' | 'ï' => 'i',
            'ñ' => 'n',
            'ò' | 'ó' | 'ô' | 'õ' | 'ö' | 'ø' => 'o',
            'Ö' | 'Ø' => 'O',
            'ù' | 'ú' | 'û' | 'ü' => 'u',
            'Ü' => 'U',
            '’' => '\'',
            _ => '?',
        })
        .take(width)
        .collect()
}

fn name(k: &str) -> &'static str {
    match k {
        "rx" => "RandomX",
        "pp" => "ProgPow",
        _ => "Cuckoo",
    }
}

fn cls(k: &str) -> &'static str {
    match k {
        "rx" => "rx",
        "pp" => "pp",
        _ => "ck",
    }
}

/// The reward of a block, from the node's schedule.
fn reward(h: i64) -> f64 {
    match h {
        ..=480_960 => 16.0,
        ..=1_157_760 => 8.0,
        ..=2_023_200 => 4.0,
        ..=3_175_200 => 2.0,
        ..=4_642_560 => 1.0,
        _ => 0.15625 / 2f64.powi(((h - 4_642_561) / 2_102_400) as i32),
    }
}

/// Hashrate from difficulty and the average block time, in the unit each algorithm is quoted in:
/// RandomX in MH/s, ProgPow in GH/s, Cuckoo in graphs a second (42 edges a proof, graph weight 7936).
fn hashrate(k: &str, diff: f64, block_time: f64) -> f64 {
    let s = if block_time > 0.0 { block_time } else { 60.0 };
    match k {
        "rx" => diff / s / 1e6,
        "pp" => diff / s / 1e9,
        _ => diff * 42.0 / s / 7936.0,
    }
}

fn rate(k: &str, v: f64) -> String {
    match k {
        "rx" => format!("{v:.1} MH/s"),
        "pp" => format!("{v:.1} GH/s"),
        _ => format!("{} Gps", int(v.round() as i64)),
    }
}

/* ---------------- a page ---------------- */

struct Page {
    title: String,
    here: &'static str,
    lines: Vec<Line>,
    /// seconds after which a browser asks again (0: never)
    refresh: u32,
    /// custom properties for the animations, and what is laid over the first block of lines
    vars: String,
    over: String,
    status: StatusCode,
    cache: &'static str,
}

impl Page {
    fn new(title: &str, here: &'static str) -> Page {
        Page { title: title.to_string(), here, lines: Vec::new(), refresh: 0, vars: String::new(), over: String::new(), status: StatusCode::OK, cache: "public, max-age=20" }
    }

    fn push(&mut self, l: Line) {
        self.lines.push(l);
    }

    fn blank(&mut self) {
        self.lines.push(Line::new());
    }

    /// a label in the dim colour and its value, the label column 15 wide
    fn fact(&mut self, label: &str, value: Line) {
        let mut l = vec![c("d", format!("{label:<15}"))];
        l.extend(value);
        self.lines.push(l);
    }
}

const NAV: [(&str, &str); 4] = [("blocks", "/blocks"), ("charts", "/charts"), ("mining", "/mining"), ("nodes", "/nodes")];

fn head(here: &str) -> Line {
    let mut right = Line::new();
    for (i, (name, path)) in NAV.iter().enumerate() {
        if i > 0 {
            right.push(t("  "));
        }
        right.push(a(format!("{BASE}{path}"), if *name == here { "h" } else { "" }, *name));
    }
    sides(vec![a(BASE, "h", "EPIC CASH")], right)
}

const CSS: &str = "\
:root{color-scheme:dark}\
body{margin:0;padding:20px 12px 48px;background:#0a0b0d;color:#aeaba2;font:min(16px,calc((100vw - 24px)/40.5))/1.25 ui-monospace,\"Cascadia Mono\",\"DejaVu Sans Mono\",\"Liberation Mono\",Menlo,Consolas,monospace}\
pre,form{width:66ch;margin:0 auto;font:inherit;position:relative}\
form{margin:1.25em auto;display:flex;gap:2ch}\
input{flex:1;min-width:0;font:inherit;color:#e9e4d6;background:none;border:0;border-bottom:1px solid #3d3b36;border-radius:0;padding:0;outline:0}\
input:focus{border-color:#a07d3c}\
input::placeholder{color:#55524b;opacity:1}\
button{font:inherit;color:inherit;background:none;border:0;padding:0;cursor:pointer}\
a,button{text-decoration:underline;text-decoration-color:#4a4740;text-underline-offset:2px}\
a{color:inherit}\
a:hover,a:focus-visible,button:hover{color:#e9e4d6;text-decoration-color:#a07d3c}\
.d{color:#55524b}.b{color:#a07d3c}.h{color:#e9e4d6}.rx{color:#6f9bd8}.pp{color:#d99a5b}.ck{color:#7fb98a}\
a.d{text-decoration-color:#2b2a27}a.h{text-decoration:none}\
i{font-style:normal;position:relative;color:#55524b}\
i b{position:absolute;left:0;top:0;font-weight:400;background:#0a0b0d;color:#7a6234;visibility:hidden;animation:on 1ms linear forwards;animation-delay:calc((var(--i) - var(--e))*1s)}\
i b+b{color:#a07d3c;animation-delay:calc((var(--i) - var(--e) + 60)*1s)}\
i b+b+b{color:#e0b058;animation-delay:calc((var(--i) - var(--e) + 120)*1s)}\
i.q b{color:#a07d3c}\
@keyframes on{to{visibility:visible}}\
.f{position:absolute;left:0;top:0;color:#55524b;pointer-events:none;visibility:hidden;animation:f 2s linear infinite;animation-delay:calc(var(--p) + var(--k)*.5s)}\
@keyframes f{0%{visibility:visible}25%,to{visibility:hidden}}\
.r{display:inline-block;height:1.25em;overflow:hidden;vertical-align:top}\
.r b{display:block;font-weight:400;animation:r 10s steps(10) infinite;animation-delay:calc(var(--o)*-1s)}\
.r.s b{animation-duration:60s;animation-timing-function:steps(6)}\
.r.m b{animation-duration:600s}\
@keyframes r{to{transform:translateY(-100%)}}\
@media (prefers-reduced-motion:reduce){.f{animation:none}.f:first-of-type{visibility:visible}}";

fn put_line(out: &mut String, l: &[P], m: Mode) {
    let from = out.len();
    for p in l {
        match (p, m) {
            (P::Form(..), _) => {}
            (P::T(s) | P::C(_, s) | P::A(_, _, s) | P::Raw(_, s), Mode::Text) => out.push_str(s),
            (P::T(s), _) => out.push_str(&esc(s)),
            (P::C(k, s), Mode::Rich) => {
                let _ = write!(out, "<span class={k}>{}</span>", esc(s));
            }
            (P::C(_, s), _) => out.push_str(&esc(s)),
            (P::A(h, k, s), Mode::Rich) if !k.is_empty() => {
                let _ = write!(out, "<a class={k} href=\"{}\">{}</a>", esc(h), esc(s));
            }
            (P::A(h, _, s), _) => {
                let _ = write!(out, "<a href=\"{}\">{}</a>", esc(h), esc(s));
            }
            (P::Raw(h, _), Mode::Rich) => out.push_str(h),
            (P::Raw(_, s), _) => out.push_str(&esc(s)),
        }
    }
    if m == Mode::Text {
        let keep = out[from..].trim_end().len();
        out.truncate(from + keep);
    }
    out.push('\n');
}

fn is_form(l: &Line) -> bool {
    matches!(l.first(), Some(P::Form(..)))
}

/// What the site says about itself, set per site by whoever deploys it and read once.
/// FEED_SITE_OFFICIAL=1 on the Epic Cash project's own address (explorer.epiccash.com): the pages call themselves the
/// official explorer. FEED_MADE_BY_NAME and FEED_MADE_BY_URL: who made the site, at the foot of every page; BT Labs and
/// https://btlabs.uk when unset, no line when the name is set empty, plain text when the address is.
struct Site {
    official: bool,
    by: Option<(String, String)>,
}

fn site() -> &'static Site {
    static SITE: OnceLock<Site> = OnceLock::new();
    SITE.get_or_init(|| {
        let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string()).trim().to_string();
        let official = matches!(var("FEED_SITE_OFFICIAL", "").as_str(), "1" | "true" | "yes");
        let (name, url) = (var("FEED_MADE_BY_NAME", "BT Labs"), var("FEED_MADE_BY_URL", "https://btlabs.uk"));
        // the line has to fit the page beside the official note, in plain characters
        let by = (!name.is_empty() && name.is_ascii() && name.len() <= 30).then_some((name, url));
        Site { official, by }
    })
}

fn render(mut p: Page, m: Mode, now: i64) -> String {
    // every page ends the same way: the way to the full site, and when this page was drawn; then what the site is and who made it
    p.blank();
    p.push(sides(vec![a("/", "d", "full site")], vec![c("d", utc(now, "%Y-%m-%d %H:%M:%S UTC"))]));
    let s = site();
    let by = match &s.by {
        Some((name, url)) if !url.is_empty() => vec![c("d", "made by "), a(url.clone(), "d", name.clone())],
        Some((name, _)) => vec![c("d", format!("made by {name}"))],
        None => Line::new(),
    };
    let note = if s.official { vec![c("d", "official Epic Cash explorer")] } else { Line::new() };
    if !note.is_empty() || !by.is_empty() {
        p.push(sides(note, by));
    }
    if s.official {
        p.title = p.title.replace("Epic Cash Explorer", "Official Epic Cash Explorer");
    }
    let search = vec![P::Form(format!("{BASE}/search"), "q", "height, hash, kernel, output", String::new(), "search", 0)];
    let mut lines = vec![head(p.here), Line::new(), search, Line::new()];
    lines.append(&mut p.lines);
    let mut out = String::new();
    if m == Mode::Text {
        for l in lines.iter().filter(|l| !is_form(l)) {
            put_line(&mut out, l, m);
        }
        // a form leaves two blank lines behind in plain text: keep one
        while out.contains("\n\n\n") {
            out = out.replace("\n\n\n", "\n\n");
        }
        return out;
    }
    let _ = write!(out, "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{}</title>", esc(&p.title));
    if p.refresh > 0 {
        let _ = write!(out, "<meta http-equiv=\"refresh\" content=\"{}\">", p.refresh);
    }
    out.push_str("<meta name=\"referrer\" content=\"no-referrer\"><link rel=\"icon\" href=\"data:,\">");
    if m == Mode::Rich {
        let _ = write!(out, "<style>{CSS}</style>");
    }
    let _ = write!(out, "</head><body{}>\n", if m == Mode::Rich && !p.vars.is_empty() { format!(" style=\"{}\"", p.vars) } else { String::new() });
    // runs of lines become <pre> blocks, with the forms between them; blank lines beside a form are its margin
    let mut i = 0;
    let mut first = true;
    while i < lines.len() {
        if let Some(P::Form(action, field, hint, value, button, size)) = lines[i].first() {
            let width = if *size > 0 { format!(" style=\"flex:0 0 {size}ch\"") } else { String::new() };
            let _ = write!(
                out,
                "<form action=\"{}\"><input name=\"{field}\" aria-label=\"{hint}\" placeholder=\"{hint}\" value=\"{}\" autocomplete=\"off\" autocapitalize=\"off\" spellcheck=\"false\"{width}><button>{button}</button></form>\n",
                esc(action),
                esc(value)
            );
            i += 1;
            continue;
        }
        let mut j = i;
        while j < lines.len() && !is_form(&lines[j]) {
            j += 1;
        }
        let (mut from, mut to) = (i, j);
        while from < to && lines[from].is_empty() {
            from += 1;
        }
        while to > from && lines[to - 1].is_empty() {
            to -= 1;
        }
        if from < to {
            out.push_str("<pre>");
            for l in &lines[from..to] {
                put_line(&mut out, l, m);
            }
            out.truncate(out.len() - 1);
            // the header is the first block; what is laid over the page belongs to the block after it
            if m == Mode::Rich && !first && !p.over.is_empty() {
                out.push_str(&std::mem::take(&mut p.over));
            }
            out.push_str("</pre>\n");
            first = false;
        }
        i = j;
    }
    out.push_str("</body></html>\n");
    out
}

/* ---------------- the wheel ---------------- */

const WH: usize = 27;
const CX: i64 = 26;
const CY: i64 = 13;
const SHADE: [char; 4] = ['.', 'o', '#', '@'];
const CLS: [&str; 7] = ["", "d", "b", "h", "rx", "pp", "ck"];

#[derive(Clone, Copy)]
struct Cell {
    ch: u8,
    cls: u8,
    /// for one of the sixty cells: which second it stands for
    tm: i16,
}

type Grid = Vec<[Cell; W]>;

/// Row units from the centre and degrees clockwise from the top, as column and row: a character is twice as tall as wide.
fn at(r: f64, th: f64) -> (i64, i64) {
    let a = th.to_radians();
    ((CX as f64 + 2.0 * r * a.sin()).round() as i64, (CY as f64 - r * a.cos()).round() as i64)
}

/// The character that points outwards at an angle.
fn radial(th: f64) -> u8 {
    let a = th.to_radians();
    let (s, c) = (a.sin(), a.cos());
    if s.abs() < 1e-9 {
        return b'|';
    }
    let k = (c / (2.0 * s)).abs();
    if k > 1.5 {
        b'|'
    } else if k < 0.3 {
        b'-'
    } else if (s > 0.0) == (c > 0.0) {
        b'/'
    } else {
        b'\\'
    }
}

fn set(g: &mut Grid, x: i64, y: i64, ch: u8, cls: u8) {
    if x >= 0 && (x as usize) < W && y >= 0 && (y as usize) < WH {
        g[y as usize][x as usize] = Cell { ch, cls, tm: -1 };
    }
}

fn stamp(g: &mut Grid, x: i64, y: i64, rows: &[&str], cls: u8) {
    for (j, s) in rows.iter().enumerate() {
        for (i, ch) in s.bytes().enumerate() {
            if ch != b' ' {
                set(g, x + i as i64, y + j as i64, ch, cls);
            }
        }
    }
}

/// Where the sixty teeth stand, a quarter of a tooth further on with each frame.
fn teeth(frame: usize) -> Vec<(i64, i64, u8)> {
    (0..60).map(|i| { let th = 6.0 * i as f64 + 1.5 * frame as f64; let (x, y) = at(12.0, th); (x, y, radial(th)) }).collect()
}

/// A cell that sets at a second after the block. On the ring it gets heavier with every further minute the block is overdue.
fn timed(sec: i64, elapsed: i64, ring: bool) -> P {
    if ring {
        let lap = elapsed / 60 + if elapsed % 60 >= sec { 1 } else { 0 };
        P::Raw(format!("<i style=--i:{sec}>.<b>o</b><b>#</b><b>@</b></i>"), SHADE[lap.min(3) as usize].to_string())
    } else {
        P::Raw(format!("<i class=q style=--i:{sec}>.<b>=</b></i>"), if elapsed >= sec { "=" } else { "." }.to_string())
    }
}

struct Wheel {
    rows: Vec<Line>,
    frames: Vec<String>,
}

fn wheel(elapsed: i64, algo: &str, m: Mode) -> Wheel {
    let mut g: Grid = vec![[Cell { ch: b' ', cls: 0, tm: -1 }; W]; WH];
    // sixty cells, one for each second since the last block
    for i in 0..60 {
        let (x, y) = at(10.3, 6.0 * i as f64 + 3.0);
        set(&mut g, x, y, b'.', 1);
        g[y as usize][x as usize].tm = i as i16 + 1;
    }
    // the flywheel: six spokes
    for k in 4..9 {
        set(&mut g, CX + 2 + k, CY - k, b'/', 1);
        set(&mut g, CX - 2 - k, CY - k, b'\\', 1);
        set(&mut g, CX + 2 + k, CY + k, b'\\', 1);
        set(&mut g, CX - 2 - k, CY + k, b'/', 1);
    }
    for x in 9..19 {
        set(&mut g, CX + x - 1, CY, b'-', 1);
        set(&mut g, CX - x, CY, b'-', 1);
    }
    // the hub: the mark, and the block where the chain once stood still
    stamp(&mut g, CX - 8, CY - 3, &["   .--------.", "  /          \\", " /            \\", "(              )", " \\            /", "  \\          /", "   '--------'"], 0);
    stamp(&mut g, CX - 2, CY - 1, &["=====", "===", "====="], 2);
    stamp(&mut g, CX - 3, CY + 2, &["861142"], 1);
    // three pinions, one for each algorithm; the one that found the last block is lit
    for (th, k, r) in [(40.0, "rx", 14.3), (65.0, "ck", 14.9), (90.0, "pp", 15.2)] {
        let (x, y) = at(r, th);
        let on = k == algo;
        let label = if on { format!("=[ {} ]=", k.to_uppercase()) } else { format!("-( {} )-", k.to_uppercase()) };
        stamp(&mut g, x - 4, y - 1, &["  \\  /", label.as_str(), "  /  \\"], if on { CLS.iter().position(|c| *c == k).unwrap_or(2) as u8 } else { 1 });
    }
    // what the machine runs on
    stamp(&mut g, 50, 21, &["y^2 = x^3 + 7", "", "C = r*G + v*H", "", "s*G = R + e*P"], 1);
    // the ring's teeth: four frames a browser flips through, the first one for everything else
    let frame = |g: &Grid, k: usize| -> Vec<(i64, i64, u8)> {
        teeth(k).into_iter().filter(|(x, y, _)| *x >= 0 && (*x as usize) < W && *y >= 0 && (*y as usize) < WH && g[*y as usize][*x as usize].ch == b' ').collect()
    };
    let mut frames = Vec::new();
    if m == Mode::Rich {
        for k in 0..4 {
            let mut rows = vec![vec![b' '; W]; WH];
            for (x, y, ch) in frame(&g, k) {
                rows[y as usize][x as usize] = ch;
            }
            frames.push(rows.iter().map(|r| String::from_utf8_lossy(r).trim_end().to_string()).collect::<Vec<_>>().join("\n"));
        }
    } else {
        for (x, y, ch) in frame(&g, 0) {
            set(&mut g, x, y, ch, 1);
        }
    }
    let rows = g
        .iter()
        .map(|row| {
            let end = row.iter().rposition(|c| c.ch != b' ').map(|i| i + 1).unwrap_or(0);
            let (mut l, mut i) = (Line::new(), 0);
            while i < end {
                let cell = row[i];
                if cell.tm >= 0 {
                    l.push(timed(cell.tm as i64, elapsed, true));
                    i += 1;
                    continue;
                }
                // a run of one colour; spaces ride along with whatever run they fall in
                let (mut j, mut s) = (i, String::new());
                let colour = row[i..end].iter().take_while(|c| c.tm < 0).find(|c| c.ch != b' ').map(|c| c.cls).unwrap_or(0);
                while j < end && row[j].tm < 0 && (row[j].ch == b' ' || row[j].cls == colour) {
                    s.push(row[j].ch as char);
                    j += 1;
                }
                l.push(if colour == 0 { t(s) } else { c(CLS[colour as usize], s) });
                i = j;
            }
            l
        })
        .collect();
    Wheel { rows, frames }
}

/* ---------------- the height ---------------- */

const DIGITS: [[&str; 5]; 10] = [
    [" ##### ", "##   ##", "##   ##", "##   ##", " ##### "],
    ["  ###  ", "   ##  ", "   ##  ", "   ##  ", " ######"],
    ["###### ", "     ##", " ##### ", "##     ", "#######"],
    ["###### ", "     ##", "  #### ", "     ##", "###### "],
    ["##   ##", "##   ##", "#######", "     ##", "     ##"],
    ["#######", "##     ", "###### ", "     ##", "###### "],
    [" ##### ", "##     ", "###### ", "##   ##", " ##### "],
    ["#######", "    ## ", "   ##  ", "  ##   ", "  ##   "],
    [" ##### ", "##   ##", " ##### ", "##   ##", " ##### "],
    [" ##### ", "##   ##", " ######", "     ##", " ##### "],
];
const COMMA: [&str; 5] = ["  ", "  ", "  ", "##", "# "];

fn big(n: i64) -> Vec<Line> {
    let s = int(n);
    let rows: Vec<String> = (0..5).map(|i| s.chars().map(|ch| if ch == ',' { COMMA[i] } else { DIGITS[ch as usize - '0' as usize][i] }).collect::<Vec<_>>().join(" ")).collect();
    let left = W.saturating_sub(rows[0].len()) / 2;
    rows.into_iter().map(|r| vec![t(" ".repeat(left)), c("h", r.trim_end())]).collect()
}

/* ---------------- the block line ---------------- */

/// Minutes and seconds since the last block. In a browser every digit is a reel that turns in its own time.
fn clock(elapsed: i64) -> P {
    let text = format!("{}:{:02}", elapsed / 60, elapsed % 60);
    let reel = |cls: &str, n: i64, off: i64| format!("<span class=\"r{cls}\" style=--o:{off}><b>{}</b></span>", (0..n).map(|d| d.to_string()).collect::<Vec<_>>().join("\n"));
    let mins = elapsed / 60;
    let lead = if mins >= 10 { (mins / 10).to_string() } else { String::new() };
    P::Raw(format!("{lead}{}:{}{}", reel(" m", 10, elapsed % 600), reel(" s", 6, elapsed % 60), reel("", 10, elapsed % 10)), text)
}

/// One row inside a tile: the pieces centred in 13 columns, between the tile's two edges.
fn tile(row: &mut Line, edge: &'static str, colour: &'static str, inner: Line) {
    let n = vis(&inner);
    let left = 13usize.saturating_sub(n) / 2;
    row.push(c(colour, edge));
    row.push(t(" ".repeat(left)));
    row.extend(inner);
    row.push(t(" ".repeat(13usize.saturating_sub(n + left))));
    row.push(c(colour, edge));
}

fn strip(next: i64, elapsed: i64, waiting: u64, latest: &[Value]) -> Vec<Line> {
    let mut rows: Vec<Line> = vec![Line::new(); 5];
    // the next block: a dashed tile that counts
    rows[0].push(c("b", ". - - - - - - ."));
    rows[4].push(c("b", "' - - - - - - '"));
    tile(&mut rows[1], ":", "b", vec![c("h", int(next))]);
    tile(&mut rows[2], ":", "b", vec![clock(elapsed), t(format!("  {waiting} tx"))]);
    tile(&mut rows[3], ":", "b", (0..11).map(|k| timed(((k + 1) * 60 + 10) / 11, elapsed, false)).collect());
    for b in latest.iter().take(3) {
        let k = b["algo"].as_str().unwrap_or("rx");
        for r in rows.iter_mut() {
            r.push(t("  "));
        }
        rows[0].push(c("d", "+-------------+"));
        rows[4].push(c("d", "+-------------+"));
        tile(&mut rows[1], "|", "d", vec![a(format!("{BASE}/block/{}", b["h"]), "", int(b["h"].as_i64().unwrap_or(0)))]);
        tile(&mut rows[2], "|", "d", vec![c(cls(k), name(k))]);
        let took = b["dt"].as_i64().map(dur).unwrap_or_default();
        tile(&mut rows[3], "|", "d", vec![t(match b["kernels"].as_i64() { Some(n) => format!("{} tx  {took}", (n - 1).max(0)), None => took })]);
    }
    rows
}

/// Three label-and-value pairs across the page.
fn row3(cols: Vec<Line>) -> Line {
    let mut l = Line::new();
    for (i, col) in cols.into_iter().enumerate() {
        pad(&mut l, i * 22);
        l.extend(col);
    }
    l
}

fn pair(label: &str, value: String) -> Line {
    vec![c("d", format!("{label} ")), t(value)]
}

/* ---------------- pages ---------------- */

fn home(snap: &Value, waiting: u64, now_ms: i64, m: Mode) -> Page {
    let now = now_ms / 1000;
    let mut p = Page::new("Epic Cash Explorer", "");
    p.cache = "no-cache";
    let Some(height) = snap["height"].as_i64() else {
        p.push(vec![c("d", "no data yet")]);
        p.refresh = 10;
        return p;
    };
    let elapsed = (now - snap["ts"].as_i64().unwrap_or(now)).max(0);
    let latest = snap["latest"].as_array().cloned().unwrap_or_default();
    let algo = latest.first().and_then(|b| b["algo"].as_str()).unwrap_or("rx").to_string();
    let w = wheel(elapsed, &algo, m);
    p.lines.extend(w.rows);
    for (k, f) in w.frames.iter().enumerate() {
        let _ = write!(p.over, "<span class=f style=--k:{k}>{f}</span>");
    }
    p.vars = format!("--e:{elapsed};--p:-{}ms", now_ms.rem_euclid(2000));
    p.refresh = 30;
    p.blank();
    p.lines.extend(big(height));
    p.blank();
    p.lines.extend(strip(height + 1, elapsed, waiting, &latest));
    p.blank();
    for b in latest.iter().take(3) {
        p.push(vec![t(" "), a(format!("{BASE}/block/{}", b["h"]), "d", b["hash"].as_str().unwrap_or(""))]);
    }
    p.blank();
    let d = &snap["day"];
    let mut top = vec![pair("supply", int(snap["supply"].as_i64().unwrap_or(0))), pair("block time", format!("{:.1} s", d["block_time"].as_f64().unwrap_or(0.0)))];
    if let Some(usd) = snap["price"]["usd"].as_f64() {
        top.push(pair("price", format!("${usd:.2}")));
    }
    p.push(row3(top));
    p.push(row3(vec![
        pair("blocks, 24 h", int(d["blocks"].as_i64().unwrap_or(0))),
        pair("tx, 24 h", int(d["tx"].as_i64().unwrap_or(0))),
        pair("fees, 24 h", epic(d["fees"].as_i64().unwrap_or(0))),
    ]));
    p
}

fn blocks_page(rows: &[Value], algo: Option<&str>, newer: bool) -> Page {
    let mut p = Page::new("Blocks · Epic Cash Explorer", "blocks");
    let q = |extra: String| match (algo, extra.is_empty()) {
        (Some(k), true) => format!("{BASE}/blocks?algo={k}"),
        (Some(k), false) => format!("{BASE}/blocks?algo={k}&{extra}"),
        (None, true) => format!("{BASE}/blocks"),
        (None, false) => format!("{BASE}/blocks?{extra}"),
    };
    let mut tabs = vec![a(format!("{BASE}/blocks"), if algo.is_none() { "h" } else { "" }, "all")];
    for k in ["rx", "pp", "ck"] {
        tabs.push(t("  "));
        tabs.push(a(format!("{BASE}/blocks?algo={k}"), if algo == Some(k) { "h" } else { "" }, name(k)));
    }
    p.push(sides(vec![c("h", "blocks")], tabs));
    p.blank();
    p.push(vec![c("d", format!("{:>9}  {:<15}  {:<7}  {:>4}  {:>6}  {}", "height", "time, UTC", "", "tx", "took", "hash"))]);
    for b in rows {
        let k = b["algo"].as_str().unwrap_or("rx");
        let h = b["h"].as_i64().unwrap_or(0);
        let tx = b["kernels"].as_i64().map(|n| (n - 1).max(0).to_string()).unwrap_or_else(|| "-".into());
        let took = b["dt"].as_i64().map(dur).unwrap_or_else(|| "-".into());
        let hash = b["hash"].as_str().unwrap_or("");
        p.push(vec![
            t(" ".repeat(9usize.saturating_sub(int(h).len()))),
            a(format!("{BASE}/block/{h}"), "", int(h)),
            t(format!("  {:<15}  ", utc(b["ts"].as_i64().unwrap_or(0), "%d %b %H:%M:%S"))),
            c(cls(k), format!("{:<7}", name(k))),
            t(format!("  {tx:>4}  {took:>6}  ")),
            c("d", hash.get(..15).unwrap_or(hash).to_string()),
        ]);
    }
    if rows.is_empty() {
        p.push(vec![c("d", "no blocks")]);
    }
    p.blank();
    let (first, last) = (rows.first().and_then(|b| b["h"].as_i64()), rows.last().and_then(|b| b["h"].as_i64()));
    let mut turn = Line::new();
    if newer {
        turn.push(a(q(String::new()), "", "newest"));
        turn.push(t("  "));
        turn.push(a(q(format!("after={}", first.unwrap_or(0))), "", "newer"));
        turn.push(t("  "));
    }
    if last.is_some_and(|h| h > 0) {
        turn.push(a(q(format!("before={}", last.unwrap_or(0))), "", "older"));
    }
    p.push(sides(Line::new(), turn));
    p
}

/// How many kernels, inputs or outputs of one block a page lists.
const LIST: usize = 300;

fn block_page(b: &Value, tip: i64) -> Page {
    let h = b["h"].as_i64().unwrap_or(0);
    let k = b["algo"].as_str().unwrap_or("rx");
    let mut p = Page::new(&format!("Block {} · Epic Cash Explorer", int(h)), "blocks");
    let mut turn = Line::new();
    if h > 0 {
        turn.push(a(format!("{BASE}/block/{}", h - 1), "", format!("< {}", int(h - 1))));
    }
    if h < tip {
        turn.push(t("   "));
        turn.push(a(format!("{BASE}/block/{}", h + 1), "", format!("{} >", int(h + 1))));
    }
    p.push(sides(vec![c("h", format!("block {}", int(h)))], turn));
    p.blank();
    p.push(vec![t(" "), c("h", b["hash"].as_str().unwrap_or(""))]);
    p.blank();
    let ts = b["ts"].as_i64().unwrap_or(0);
    p.fact("time", vec![t(utc(ts, "%Y-%m-%d %H:%M:%S UTC"))]);
    if let Some(dt) = b["dt"].as_i64() {
        p.fact("took", vec![t(dur(dt))]);
    }
    p.fact("algorithm", vec![c(cls(k), name(k))]);
    p.fact("difficulty", vec![t(int(b["diff"].as_i64().unwrap_or(0)))]);
    p.fact("confirmations", vec![t(int((tip - h + 1).max(0)))]);
    if let Some(f) = b["fees"].as_i64() {
        p.fact("fees", vec![t(format!("{} EPIC", epic(f)))]);
    }
    if h == 861_142 {
        // the day the chain stood still
        p.blank();
        p.push(vec![c("b", "__/\\__/\\_______________ 26 d 12 h 30 min ______________/\\__/\\___")]);
        p.blank();
        p.push(vec![c("h", "Yes, it happened.")]);
        p.blank();
        for s in ["No block was found for 26 days, 12 hours and 30 minutes, from", "12 March to 7 April 2021. It is the longest silence in the", "chain's history. This is the block that ended it."] {
            p.push(vec![t(s)]);
        }
        p.blank();
        p.push(vec![c("h", int((tip - 861_142).max(0))), t(" blocks since.")]);
    }
    if b["kernels"].is_null() {
        return p;
    }
    let empty = Vec::new();
    let list = |key: &str| b[key].as_array().unwrap_or(&empty).clone();
    let (ks, ins, outs) = (list("kernel_list"), list("input_list"), list("output_list"));
    // a few blocks hold thousands of inputs: a page shows the first of each list and says how many are left
    let rest = |p: &mut Page, n: usize| {
        if n > LIST {
            p.push(vec![c("d", format!("{} more: ", int((n - LIST) as i64))), a(format!("/api/block/{h}"), "d", format!("/api/block/{h}"))]);
        }
    };
    p.blank();
    p.push(vec![c("h", "kernels "), c("d", ks.len().to_string())]);
    for x in ks.iter().take(LIST) {
        let id = x["excess"].as_str().unwrap_or("");
        p.push(vec![a(format!("{BASE}/kernel/{id}"), "", id)]);
        let lock = x["lock_height"].as_i64().unwrap_or(0);
        let mut note = if x["coinbase"].as_bool().unwrap_or(false) { "coinbase".to_string() } else { format!("fee {} EPIC", epic(x["fee"].as_i64().unwrap_or(0))) };
        if lock > 0 {
            let _ = write!(note, ", locked until {}", int(lock));
        }
        p.push(vec![c("d", format!("  {note}"))]);
    }
    rest(&mut p, ks.len());
    p.blank();
    p.push(vec![c("h", "inputs "), c("d", ins.len().to_string())]);
    for x in ins.iter().take(LIST) {
        let id = x.as_str().unwrap_or("");
        p.push(vec![a(format!("{BASE}/output/{id}"), "", id)]);
    }
    rest(&mut p, ins.len());
    p.blank();
    p.push(vec![c("h", "outputs "), c("d", outs.len().to_string())]);
    for x in outs.iter().take(LIST) {
        let id = x["commit"].as_str().unwrap_or("");
        p.push(vec![a(format!("{BASE}/output/{id}"), "", id)]);
        let mut note = vec![c("d", format!("  {}, ", if x["coinbase"].as_bool().unwrap_or(false) { "coinbase" } else { "transaction" }))];
        match x["spent_at"].as_i64() {
            // imported history knows some outputs as spent without the block that spent them
            Some(0) => note.push(c("d", "spent")),
            Some(s) => {
                note.push(c("d", "spent in "));
                note.push(a(format!("{BASE}/block/{s}"), "d", int(s)));
            }
            None => note.push(c("d", "unspent")),
        }
        p.push(note);
    }
    rest(&mut p, outs.len());
    p
}

fn kernel_page(k: &Value) -> Page {
    let mut p = Page::new("Kernel · Epic Cash Explorer", "");
    p.cache = "public, max-age=60";
    p.push(vec![c("h", "kernel")]);
    p.blank();
    p.push(vec![c("h", k["excess"].as_str().unwrap_or(""))]);
    p.blank();
    let h = k["height"].as_i64().unwrap_or(0);
    p.fact("block", vec![a(format!("{BASE}/block/{h}"), "", int(h))]);
    if let Some(ts) = k["ts"].as_i64() {
        p.fact("time", vec![t(utc(ts, "%Y-%m-%d %H:%M:%S UTC"))]);
    }
    p.fact("type", vec![t(if k["coinbase"].as_bool().unwrap_or(false) { "coinbase" } else { "transaction" })]);
    p.fact("fee", vec![t(format!("{} EPIC", epic(k["fee"].as_i64().unwrap_or(0))))]);
    let lock = k["lock_height"].as_i64().unwrap_or(0);
    if lock > 0 {
        p.fact("locked until", vec![t(int(lock))]);
    }
    p
}

fn output_page(o: &Value) -> Page {
    let mut p = Page::new("Output · Epic Cash Explorer", "");
    p.push(vec![c("h", "output")]);
    p.blank();
    p.push(vec![c("h", o["commit"].as_str().unwrap_or(""))]);
    p.blank();
    let h = o["height"].as_i64().unwrap_or(0);
    p.fact("block", vec![a(format!("{BASE}/block/{h}"), "", int(h))]);
    if let Some(ts) = o["ts"].as_i64() {
        p.fact("time", vec![t(utc(ts, "%Y-%m-%d %H:%M:%S UTC"))]);
    }
    p.fact("type", vec![t(if o["coinbase"].as_bool().unwrap_or(false) { "coinbase" } else { "transaction" })]);
    match o["spent_at"].as_i64() {
        Some(0) => p.fact("status", vec![t("spent")]),
        Some(s) => p.fact("status", vec![t("spent in "), a(format!("{BASE}/block/{s}"), "", int(s))]),
        None => p.fact("status", vec![t("unspent")]),
    }
    p
}

fn missing(what: &str) -> Page {
    let mut p = Page::new("Not found · Epic Cash Explorer", "");
    p.status = StatusCode::NOT_FOUND;
    p.cache = "no-store";
    p.push(vec![c("h", "not found")]);
    if !what.is_empty() {
        p.blank();
        for part in what.as_bytes().chunks(W).take(4) {
            p.push(vec![c("d", String::from_utf8_lossy(part).to_string())]);
        }
    }
    p
}

/* ---------------- charts ---------------- */

const PLOT: usize = 54;
const ROWS: usize = 6;

/// A filled outline, two steps to a row: `.` for a half row, `:` for a whole one. The lowest value still shows as a half row.
fn chart(p: &mut Page, title: &str, colour: &'static str, ts: &[i64], ys: &[Option<f64>], show: &dyn Fn(f64) -> String) {
    let n = ys.len().min(ts.len());
    let cols = n.min(PLOT);
    if cols < 2 {
        return;
    }
    // every column is the average of its share of the points
    let v: Vec<Option<f64>> = (0..cols)
        .map(|i| {
            let (from, to) = (i * n / cols, ((i + 1) * n / cols).max(i * n / cols + 1));
            let got: Vec<f64> = ys[from..to.min(n)].iter().flatten().copied().collect();
            if got.is_empty() { None } else { Some(got.iter().sum::<f64>() / got.len() as f64) }
        })
        .collect();
    let known: Vec<f64> = v.iter().flatten().copied().collect();
    if known.is_empty() {
        return;
    }
    let (lo, hi) = known.iter().fold((f64::MAX, f64::MIN), |(l, h), x| (l.min(*x), h.max(*x)));
    let span = if hi > lo { hi - lo } else { 1.0 };
    let steps = ROWS * 2;
    let mut g = vec![vec![b' '; cols]; ROWS];
    for (i, y) in v.iter().enumerate() {
        if let Some(y) = y {
            let lv = 1 + (((y - lo) / span) * (steps - 1) as f64).round() as usize;
            for r in 0..ROWS {
                let below = (ROWS - 1 - r) * 2;
                g[r][i] = if lv >= below + 2 { b':' } else if lv == below + 1 { b'.' } else { b' ' };
            }
        }
    }
    // the figure beside the title is the last column drawn, so it always lies between the two labels
    let last = v.iter().rev().flatten().next().copied().unwrap_or(0.0);
    p.push(sides(vec![c(colour, title.to_string())], vec![t(show(last))]));
    for (r, row) in g.iter().enumerate() {
        let label = if r == 0 { show(hi) } else if r == ROWS - 1 { show(lo) } else { String::new() };
        p.push(vec![c("d", format!("{label:>11} ")), c(colour, String::from_utf8_lossy(row).trim_end().to_string())]);
    }
    let (from, to) = (utc(ts[0], "%d %b %Y"), utc(ts[n - 1], "%d %b %Y"));
    p.push(vec![t(" ".repeat(12)), c("d", format!("{from}{}{to}", " ".repeat(cols.saturating_sub(from.len() + to.len()))))]);
    p.blank();
}

fn charts_page(daily: &Value, range: &str) -> Page {
    let mut p = Page::new("Charts · Epic Cash Explorer", "charts");
    p.cache = "public, max-age=300";
    let mut tabs = Line::new();
    for (key, label) in [("30", "30 d"), ("90", "90 d"), ("365", "1 y"), ("all", "all")] {
        if !tabs.is_empty() {
            tabs.push(t("  "));
        }
        tabs.push(a(format!("{BASE}/charts?r={key}"), if key == range { "h" } else { "" }, label));
    }
    p.push(sides(vec![c("h", "charts")], tabs));
    p.blank();
    let col = |k: &str| -> Vec<Option<f64>> { daily[k].as_array().map(|a| a.iter().map(|v| v.as_f64()).collect()).unwrap_or_default() };
    let ts: Vec<i64> = daily["t"].as_array().map(|a| a.iter().map(|v| v.as_i64().unwrap_or(0)).collect()).unwrap_or_default();
    // the day still running is left out: its counts are not whole yet
    let n = ts.len().saturating_sub(1);
    let from = match range.parse::<usize>() {
        Ok(days) => n.saturating_sub(days),
        Err(_) => 0,
    };
    if n < 2 {
        p.push(vec![c("d", "no data yet")]);
        return p;
    }
    let bt = col("block_time");
    let cut = |v: Vec<Option<f64>>| -> Vec<Option<f64>> { v.into_iter().take(n).skip(from).collect() };
    let ts = &ts[from..n];
    for k in ["rx", "pp", "ck"] {
        let hr: Vec<Option<f64>> = col(&format!("diff_{k}")).iter().zip(&bt).map(|(d, s)| d.map(|d| hashrate(k, d, s.unwrap_or(60.0)))).collect();
        chart(&mut p, &format!("{} hashrate", name(k)), cls(k), ts, &cut(hr), &|v| rate(k, v));
    }
    chart(&mut p, "block time", "h", ts, &cut(bt.clone()), &|v| format!("{v:.1} s"));
    // transactions: the feed's own count where it has every block of the day in full, else the imported figure
    let (blocks, full, kernels, ext) = (col("blocks"), col("full"), col("kernels"), col("ext_tx"));
    let tx: Vec<Option<f64>> = (0..blocks.len())
        .map(|i| match (blocks[i], full.get(i).copied().flatten(), kernels.get(i).copied().flatten()) {
            (Some(b), Some(f), Some(k)) if f >= b && b > 0.0 => Some(k - f),
            _ => ext.get(i).copied().flatten(),
        })
        .collect();
    chart(&mut p, "transactions a day", "h", ts, &cut(tx), &|v| int(v.round() as i64));
    chart(&mut p, "blocks a day", "h", ts, &cut(blocks), &|v| int(v.round() as i64));
    p
}

/* ---------------- mining ---------------- */

/// Watts per unit of hashrate at the wall (RandomX per kH/s, ProgPow per MH/s), and what a household pays for a
/// kWh in US cents: the same figures as the full site's Mining page.
const DRAW: [(&str, f64, &str); 2] = [("rx", 8.0, "W/kH/s"), ("pp", 6.5, "W/MH/s")];
const REGIONS: [(&str, f64); 3] = [("EU", 32.0), ("US", 18.0), ("Asia", 8.5)];

fn mining_page(snap: &Value, diffs: &[(f64, i64); 3], cents: Option<f64>) -> Page {
    let mut p = Page::new("Mining · Epic Cash Explorer", "mining");
    p.cache = "public, max-age=60";
    let d = &snap["day"];
    let bt = d["block_time"].as_f64().unwrap_or(60.0);
    let total: i64 = diffs.iter().map(|x| x.1).sum();
    p.push(sides(vec![c("h", "mining")], vec![c("d", "24 h")]));
    p.blank();
    p.push(vec![c("d", format!("{:<10}{:>14}{:>20}{:>10}{:>10}", "", "hashrate", "difficulty", "blocks", "share"))]);
    let keys = ["rx", "pp", "ck"];
    let mut hr = [0.0f64; 3];
    for (i, k) in keys.iter().enumerate() {
        hr[i] = hashrate(k, diffs[i].0, bt);
        let share = if total > 0 { 100.0 * diffs[i].1 as f64 / total as f64 } else { 0.0 };
        p.push(vec![c(cls(k), format!("{:<10}", name(k))), t(format!("{:>14}{:>20}{:>10}{:>9.1}%", rate(k, hr[i]), int(diffs[i].0.round() as i64), int(diffs[i].1), share))]);
    }
    let pools = snap["pools"].as_array().cloned().unwrap_or_default();
    if !pools.is_empty() {
        p.blank();
        p.push(vec![c("h", format!("{:<10}", "pools")), c("d", format!("{:>14}{:>13}{:>12}{:>9}{:>8}", "RandomX", "ProgPow", "Cuckoo", "workers", "fee"))]);
        for x in &pools {
            let f = |k: &str, unit: f64| x[k].as_f64().filter(|v| *v > 0.0).map(|v| rate(k, v / unit)).unwrap_or_else(|| "-".into());
            let fee = x["fee"].as_f64().map(|v| format!("{v}%")).unwrap_or_else(|| "-".into());
            p.push(vec![t(format!("{:<10}{:>14}{:>13}{:>12}{:>9}{:>8}", ascii(x["name"].as_str().unwrap_or(""), 9), f("rx", 1e6), f("pp", 1e9), f("ck", 1.0), int(x["workers"].as_i64().unwrap_or(0)), fee))]);
        }
    }
    // electricity per EPIC: an algorithm's power for a day, at a power price, over the coins it mined in that day
    let r = reward(snap["height"].as_i64().unwrap_or(0) + 1);
    let kw = [hr[0] * DRAW[0].1, hr[1] * DRAW[1].1];
    let coins = [diffs[0].1.max(1) as f64 * r, diffs[1].1.max(1) as f64 * r];
    let cost = |cents: f64| -> [f64; 3] {
        let usd = cents / 100.0;
        [kw[0] * 24.0 * usd / coins[0], kw[1] * 24.0 * usd / coins[1], (kw[0] + kw[1]) * 24.0 * usd / (coins[0] + coins[1])]
    };
    p.blank();
    p.push(vec![c("h", format!("{:<24}", "electricity per EPIC")), c("d", format!("{:>14}{:>14}{:>14}", "RandomX", "ProgPow", "both"))]);
    let mut rows: Vec<(String, f64)> = REGIONS.iter().map(|(n, c)| (n.to_string(), *c)).collect();
    if let Some(v) = cents {
        rows.push(("entered".to_string(), v));
    }
    for (label, cents) in rows {
        let v = cost(cents);
        p.push(vec![t(format!("{:<8}", label)), c("d", format!("{:<16}", format!("{cents} c/kWh"))), t(format!("{:>14}{:>14}{:>14}", format!("${:.2}", v[0]), format!("${:.2}", v[1]), format!("${:.2}", v[2])))]);
    }
    p.push(vec![c("d", format!("{:<24}{:>14}{:>14}", "power", format!("{} kW", int(kw[0].round() as i64)), format!("{} kW", int(kw[1].round() as i64))))]);
    p.push(vec![c("d", format!("{:<24}{}", "assumed draw", DRAW.iter().map(|(k, w, unit)| format!("{} {w} {unit}", name(k))).collect::<Vec<_>>().join(", ")))]);
    if let Some(usd) = snap["price"]["usd"].as_f64() {
        p.push(vec![c("d", format!("{:<24}{:>42}", "price of 1 EPIC", format!("${usd:.2}")))]);
    }
    p.blank();
    p.push(vec![P::Form(format!("{BASE}/mining"), "c", "c/kWh", cents.map(|v| v.to_string()).unwrap_or_default(), "work out", 10)]);
    p
}

/* ---------------- nodes ---------------- */

/// The most common values of one field, with how many rows carry each.
fn tally(rows: &[Value], key: &str) -> Vec<(String, usize)> {
    let mut m: HashMap<String, usize> = HashMap::new();
    for r in rows {
        *m.entry(r[key].as_str().unwrap_or("unknown").to_string()).or_default() += 1;
    }
    let mut v: Vec<_> = m.into_iter().collect();
    v.sort_by(|x, y| y.1.cmp(&x.1).then(x.0.cmp(&y.0)));
    v
}

/// Version numbers compare part by part, so 4.1.10 is newer than 4.1.9.
fn version_key(v: &str) -> Vec<u32> {
    v.split('.').map(|s| s.parse().unwrap_or(0)).collect()
}

fn nodes_page(nodes: &Value, list: &str) -> Page {
    let mut p = Page::new("Nodes · Epic Cash Explorer", "nodes");
    p.cache = "public, max-age=30";
    let seen = list == "seen";
    p.push(sides(
        vec![c("h", "nodes")],
        vec![a(format!("{BASE}/nodes"), if seen { "" } else { "h" }, "connected"), t("  "), a(format!("{BASE}/nodes?l=seen"), if seen { "h" } else { "" }, "seen, 30 days")],
    ));
    p.blank();
    let set = &nodes[if seen { "seen" } else { "connected" }];
    let rows = set["rows"].as_array().cloned().unwrap_or_default();
    let count = set["count"].as_i64().unwrap_or(0);
    if count == 0 {
        p.push(vec![c("d", "no data yet")]);
        return p;
    }
    let (versions, countries) = (tally(&rows, "ver"), tally(&rows, "country"));
    let newest = versions.iter().filter(|v| v.0 != "unknown").max_by_key(|v| version_key(&v.0)).cloned().unwrap_or_default();
    let pc = |n: usize| if rows.is_empty() { 0.0 } else { 100.0 * n as f64 / rows.len() as f64 };
    let first = if seen {
        let day = rows.iter().filter(|r| r["hrs"].as_f64().unwrap_or(1e9) <= 24.0).count();
        vec![pair("seen", int(count)), pair("in the last 24 h", int(day as i64)), pair("countries", countries.len().to_string())]
    } else {
        // a peer that has not said its height yet is not counted as behind
        let tip = set["tip"].as_i64().unwrap_or(0);
        let level = rows.iter().filter(|r| r["height"].as_i64().map_or(true, |h| h == 0 || tip - h <= 2)).count();
        vec![pair("connected", int(count)), pair("at the tip", int(level as i64)), pair("countries", countries.len().to_string())]
    };
    p.push(row3(first));
    p.push(row3(vec![pair("newest version", ascii(&newest.0, 10)), pair("on it", format!("{} ({:.0}%)", newest.1, pc(newest.1)))]));
    p.blank();
    p.push(vec![c("h", format!("{:<34}", "versions")), c("h", "countries")]);
    let top = versions.first().map(|v| v.1).unwrap_or(1).max(countries.first().map(|v| v.1).unwrap_or(1));
    let bar = |n: usize| "#".repeat(((n * 10) as f64 / top as f64).ceil() as usize);
    for i in 0..versions.len().max(countries.len()).min(14) {
        let mut l = Line::new();
        if let Some((v, n)) = versions.get(i) {
            l.push(t(format!("{:<10}{:>5}  ", ascii(v, 10), n)));
            l.push(c("b", bar(*n)));
        }
        pad(&mut l, 34);
        if let Some((v, n)) = countries.get(i) {
            l.push(t(format!("{:<15}{:>5}  ", ascii(v, 15), n)));
            l.push(c("b", bar(*n)));
        }
        p.push(l);
    }
    p
}

/* ---------------- what a browser, or curl, asks ---------------- */

fn mode(h: &HeaderMap, q: &HashMap<String, String>) -> Mode {
    match q.get("as").map(String::as_str) {
        Some("text") => return Mode::Text,
        Some("plain") => return Mode::Plain,
        Some("page") => return Mode::Rich,
        _ => {}
    }
    let ua = h.get(header::USER_AGENT).and_then(|v| v.to_str().ok()).unwrap_or("").to_ascii_lowercase();
    if ua.is_empty() || ["curl/", "wget/", "httpie/", "libfetch", "powershell"].iter().any(|k| ua.contains(k)) {
        Mode::Text
    } else if ["lynx", "w3m", "links ", "elinks"].iter().any(|k| ua.contains(k)) {
        Mode::Plain
    } else {
        Mode::Rich
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

fn respond(p: Page, m: Mode) -> Response {
    let (status, cache) = (p.status, p.cache);
    let kind = if m == Mode::Text { "text/plain; charset=utf-8" } else { "text/html; charset=utf-8" };
    let body = render(p, m, now_ms() / 1000);
    (
        status,
        [
            (header::CONTENT_TYPE, kind),
            (header::CACHE_CONTROL, cache),
            (header::VARY, "User-Agent"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            // the promise of the light pages, kept by the browser: no script, and nothing from anywhere else
            (header::CONTENT_SECURITY_POLICY, "default-src 'none'; style-src 'unsafe-inline'; img-src data:; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"),
        ],
        body,
    )
        .into_response()
}

fn snap_of(a: &App) -> Value {
    serde_json::from_slice(&a.snap.read().unwrap()).unwrap_or(Value::Null)
}

type Q = Query<HashMap<String, String>>;

async fn home_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    respond(home(&snap_of(&a), a.waiting.load(Ordering::Relaxed), now_ms(), m), m)
}

async fn blocks_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let algo = q.get("algo").map(String::as_str).filter(|k| ["rx", "pp", "ck"].contains(k));
    let code = algo.and_then(|k| ["rx", "pp", "ck"].iter().position(|x| *x == k)).map(|i| i as u8);
    let found = {
        let db = a.read.lock().unwrap();
        let rows = match q.get("after").and_then(|v| v.parse::<u64>().ok()) {
            Some(after) => db.list_after(after, code, 30),
            None => db.list(q.get("before").and_then(|v| v.parse().ok()), code, 30),
        };
        // the way back up is offered only when there is something above this page
        rows.map(|rows| {
            let newer = rows.first().and_then(|b| b["h"].as_u64()).is_some_and(|h| db.list_after(h, code, 1).is_ok_and(|v| !v.is_empty()));
            (rows, newer)
        })
    };
    match found {
        Ok((rows, newer)) => respond(blocks_page(&rows, algo, newer), m),
        Err(_) => respond(missing(""), m),
    }
}

/// A block by height or by hash.
async fn block_h(State(a): State<Arc<App>>, h: HeaderMap, Path(id): Path<String>, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let found = {
        let db = a.read.lock().unwrap();
        let height = if id.len() <= 9 && id.bytes().all(|c| c.is_ascii_digit()) { id.parse::<u64>().ok() } else { db.height_of_hash(&id).ok().flatten() };
        height.and_then(|h| db.block(h).ok().flatten())
    };
    match found {
        Some(b) => respond(block_page(&b, a.tip.load(Ordering::Relaxed) as i64), m),
        None => respond(missing(&id), m),
    }
}

async fn kernel_h(State(a): State<Arc<App>>, h: HeaderMap, Path(id): Path<String>, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let found = {
        let db = a.read.lock().unwrap();
        db.kernel(&id.to_ascii_lowercase()).ok().flatten().map(|mut k| {
            k["ts"] = db.time_of(k["height"].as_u64().unwrap_or(0)).ok().flatten().map(Value::from).unwrap_or(Value::Null);
            k
        })
    };
    match found {
        Some(k) => respond(kernel_page(&k), m),
        None => respond(missing(&id), m),
    }
}

async fn output_h(State(a): State<Arc<App>>, h: HeaderMap, Path(id): Path<String>, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let found = {
        let db = a.read.lock().unwrap();
        db.output(&id.to_ascii_lowercase()).ok().flatten().map(|mut o| {
            o["ts"] = db.time_of(o["height"].as_u64().unwrap_or(0)).ok().flatten().map(Value::from).unwrap_or(Value::Null);
            o
        })
    };
    match found {
        Some(o) => respond(output_page(&o), m),
        None => respond(missing(&id), m),
    }
}

/// One field for everything: a height, a block hash, a kernel or an output. The answer is the page itself.
async fn search_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let raw: String = q.get("q").map(|s| s.trim().chars().filter(|c| *c != ',' && !c.is_whitespace()).collect()).unwrap_or_default();
    let go = |path: String| (StatusCode::SEE_OTHER, [(header::LOCATION, path), (header::CACHE_CONTROL, "no-store".to_string())]).into_response();
    if raw.is_empty() {
        return go(BASE.to_string());
    }
    let id = raw.to_ascii_lowercase();
    if id.len() <= 9 && id.bytes().all(|c| c.is_ascii_digit()) {
        return go(format!("{BASE}/block/{id}"));
    }
    if id.bytes().all(|c| c.is_ascii_hexdigit()) {
        let db = a.read.lock().unwrap();
        if id.len() == 64 {
            if let Ok(Some(h)) = db.height_of_hash(&id) {
                return go(format!("{BASE}/block/{h}"));
            }
        }
        if id.len() == 66 {
            if let Ok(Some(_)) = db.kernel(&id) {
                return go(format!("{BASE}/kernel/{id}"));
            }
            if let Ok(Some(_)) = db.output(&id) {
                return go(format!("{BASE}/output/{id}"));
            }
        }
    }
    respond(missing(&raw), m)
}

async fn charts_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let range = q.get("r").map(String::as_str).filter(|r| ["30", "90", "365", "all"].contains(r)).unwrap_or("90");
    let daily: Value = serde_json::from_slice(&a.daily.read().unwrap()).unwrap_or(Value::Null);
    respond(charts_page(&daily, range), m)
}

async fn mining_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let snap = snap_of(&a);
    let diffs = a.read.lock().unwrap().day_diffs(snap["ts"].as_i64().unwrap_or(0)).unwrap_or([(0.0, 0); 3]);
    let cents = q.get("c").and_then(|v| v.trim().replace(',', ".").parse::<f64>().ok()).filter(|v| v.is_finite() && *v > 0.0 && *v < 1000.0);
    respond(mining_page(&snap, &diffs, cents), m)
}

async fn nodes_h(State(a): State<Arc<App>>, h: HeaderMap, Query(q): Q) -> Response {
    let m = mode(&h, &q);
    let nodes: Value = serde_json::from_slice(&a.nodes.read().unwrap()).unwrap_or(Value::Null);
    respond(nodes_page(&nodes, q.get("l").map(String::as_str).unwrap_or("")), m)
}

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/light", get(home_h))
        .route("/light/", get(home_h))
        .route("/light/blocks", get(blocks_h))
        .route("/light/block/{id}", get(block_h))
        .route("/light/kernel/{id}", get(kernel_h))
        .route("/light/output/{id}", get(output_h))
        .route("/light/search", get(search_h))
        .route("/light/charts", get(charts_h))
        .route("/light/mining", get(mining_h))
        .route("/light/nodes", get(nodes_h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sixty_cells_each_have_a_place_of_their_own() {
        let mut seen = std::collections::HashSet::new();
        for i in 0..60 {
            assert!(seen.insert(at(10.3, 6.0 * i as f64 + 3.0)), "cell {i} lands on another");
        }
    }

    #[test]
    fn numbers_read_as_on_the_full_site() {
        assert_eq!(int(3_801_610), "3,801,610");
        assert_eq!(int(999), "999");
        assert_eq!(epic(369_700_000), "3.697");
        assert_eq!(epic(0), "0");
        assert_eq!(dur(58), "58 s");
        assert_eq!(dur(157), "2:37");
        assert_eq!(reward(3_801_610), 1.0);
        assert_eq!(reward(861_142), 8.0);
    }

    #[test]
    fn no_line_is_wider_than_the_page_and_all_of_it_is_ascii() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/light");
        let read = |f: &str| -> Value { std::fs::read_to_string(dir.join(f)).ok().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or(Value::Null) };
        let snap = read("snapshot.json");
        if snap.is_null() {
            return; // no samples: save a running feed's /api/snapshot and block answers into tests/fixtures/light to run this
        }
        let now_ms = (snap["ts"].as_i64().unwrap() + 157) * 1000 + 700;
        let tip = snap["height"].as_i64().unwrap();
        let rows = snap["latest"].as_array().unwrap()[..30].to_vec();
        let diffs = [(1.3e9, 727), (1.2e12, 726), (5.8e8, 61)];
        let out = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/light");
        std::fs::create_dir_all(&out).unwrap();
        let pages: Vec<(&str, Box<dyn Fn(Mode) -> Page + '_>)> = vec![
            ("home", Box::new(|m| home(&snap, 3, now_ms, m))),
            ("blocks", Box::new(|_| blocks_page(&rows, None, true))),
            ("block", Box::new(|_| block_page(&read("block.json"), tip))),
            ("scar", Box::new(|_| block_page(&read("block-861142.json"), tip))),
            ("kernel", Box::new(|_| kernel_page(&read("kernel.json")))),
            ("output", Box::new(|_| output_page(&read("output.json")))),
            ("charts", Box::new(|_| charts_page(&read("daily.json"), "90"))),
            ("charts-all", Box::new(|_| charts_page(&read("daily.json"), "all"))),
            ("mining", Box::new(|_| mining_page(&snap, &diffs, Some(12.5)))),
            ("nodes", Box::new(|_| nodes_page(&read("nodes.json"), ""))),
            ("nodes-seen", Box::new(|_| nodes_page(&read("nodes.json"), "seen"))),
            ("missing", Box::new(|_| missing("<script>alert(1)</script>"))),
        ];
        for (name, make) in &pages {
            let text = render(make(Mode::Text), Mode::Text, now_ms / 1000);
            for l in text.lines() {
                assert!(l.chars().count() <= W, "{name}: {} columns: {l}", l.chars().count());
                assert!(l.is_ascii(), "{name}: not ASCII: {l}");
            }
            std::fs::write(out.join(format!("{name}.txt")), &text).unwrap();
            let html = render(make(Mode::Rich), Mode::Rich, now_ms / 1000);
            assert!(!html.contains("<script"), "{name}: a script tag");
            std::fs::write(out.join(format!("{name}.html")), &html).unwrap();
            std::fs::write(out.join(format!("{name}.plain.html")), render(make(Mode::Plain), Mode::Plain, now_ms / 1000)).unwrap();
        }
    }
}
