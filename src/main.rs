use serde_json::Value;
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

const DEFAULT_REDIS: &str = "127.0.0.1:6390";

struct Member {
    name: &'static str,
    /// Session folders; the newest session of all of them is the member's present one.
    dirs: &'static [&'static str],
}
const MEMBERS: &[Member] = &[
    Member { name: "ARIADNE", dirs: &[".pi/agent/sessions/--C--herakles-.herakles--"] },
    Member { name: "BENCHMARK", dirs: &[".omp/agent/sessions/--C--habitat-members-BENCHMARK--", ".omp/agent/sessions/--C--benchmark-bootstrap-omp--"] },
    Member { name: "HABITAT", dirs: &[".pi/agent/sessions/--C--habitat--"] },
    Member { name: "CELL", dirs: &[".pi/agent/sessions/--C--habitat-members-CELL--"] },
    Member { name: "RAMANUJAN", dirs: &[".pi/agent/sessions/--C--habitat-members-RAMANUJAN--"] },
    Member { name: "BOYD", dirs: &[".omp/agent/sessions/--C--habitat--"] },
    Member { name: "DEMING", dirs: &[".omp/profiles/habitat-shared-ruler/agent/sessions/--C--habitat-members-SHARED-RULER-work--"] },
    Member { name: "KAHNEMAN", dirs: &[".omp/profiles/habitat-score-command/agent/sessions/--C--habitat-members-SCORE-COMMAND-work--"] },
    Member { name: "LAMPORT", dirs: &[".omp/profiles/habitat-small-files/agent/sessions/--C--habitat-members-SMALL-FILES-hrk--"] },
    Member { name: "CODD", dirs: &[".omp/profiles/habitat-free-model/agent/sessions/--C--habitat-members-FREE-MODEL-work--", ".pi/agent/sessions/--C--filmbench-rok-CODD--"] },
    Member { name: "ENGELBART", dirs: &[".omp/profiles/habitat-team-page/agent/sessions/--C--habitat-members-TEAM-PAGE-key--", ".pi/agent/sessions/--C--filmbench-rok-ENGELBART--"] },
    Member { name: "NEON-INDEPENDENT", dirs: &[".omp/profiles/habitat-neon-independent/agent/sessions/--C--filmbench-neon-independent--"] },
    Member { name: "TORRANCE", dirs: &[".omp/profiles/habitat-torrance/agent/sessions/--C--filmbench-neon-TORRANCE--"] },
    Member { name: "BRESSON", dirs: &[".omp/profiles/habitat-bresson/agent/sessions/--C--filmbench-neon-BRESSON--"] },
    Member { name: "PIRANESI", dirs: &[".omp/profiles/habitat-piranesi/agent/sessions/--C--filmbench-neon-PIRANESI--"] },
    Member { name: "NOETHER", dirs: &[".omp/profiles/habitat-noether/agent/sessions/--C--filmbench-neon-NOETHER--"] },
];

fn stream_key(member: &str) -> String {
    format!("hrk:cot:{member}")
}
fn cursor_key(member: &str) -> String {
    format!("hrk:cot:cursor:{member}")
}
fn sha256_hex(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    let out = h.finalize();
    let mut s = String::with_capacity(64);
    for b in out {
        use std::fmt::Write as _;
        let _ = write!(s, "{b:02x}");
    }
    s
}

#[derive(Debug)]
enum Resp {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Resp>>),
}

fn read_line(r: &mut BufReader<TcpStream>) -> Result<String, String> {
    let mut line = String::new();
    let n = r.read_line(&mut line).map_err(|e| format!("redis read: {e}"))?;
    if n == 0 {
        return Err("redis closed".into());
    }
    while line.ends_with('\n') || line.ends_with('\r') {
        line.pop();
    }
    Ok(line)
}
fn read_resp(r: &mut BufReader<TcpStream>) -> Result<Resp, String> {
    let line = read_line(r)?;
    let mut ch = line.chars();
    let kind = ch.next().ok_or("empty redis line")?;
    let rest = ch.as_str().to_string();
    match kind {
        '+' => Ok(Resp::Simple(rest)),
        '-' => Ok(Resp::Error(rest)),
        ':' => Ok(Resp::Integer(rest.parse::<i64>().map_err(|e| e.to_string())?)),
        '$' => {
            let len: i64 = rest.parse::<i64>().map_err(|e: std::num::ParseIntError| e.to_string())?;
            if len < 0 {
                return Ok(Resp::Bulk(None));
            }
            let mut buf = vec![0u8; len as usize + 2];
            r.read_exact(&mut buf).map_err(|e| format!("redis bulk: {e}"))?;
            buf.truncate(len as usize);
            Ok(Resp::Bulk(Some(buf)))
        }
        '*' => {
            let len: i64 = rest.parse::<i64>().map_err(|e: std::num::ParseIntError| e.to_string())?;
            if len < 0 {
                return Ok(Resp::Array(None));
            }
            let mut items = Vec::with_capacity(len as usize);
            for _ in 0..len {
                items.push(read_resp(r)?);
            }
            Ok(Resp::Array(Some(items)))
        }
        _ => Err(format!("unknown redis reply: {line}")),
    }
}
fn encode(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(&format!("${}\r\n", a.len()).into_bytes());
        out.extend_from_slice(a.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out
}

struct Redis {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}
impl Redis {
    fn connect(addr: &str) -> Result<Self, String> {
        let stream = TcpStream::connect(addr).map_err(|e| format!("redis connect {addr}: {e}"))?;
        stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
        stream.set_write_timeout(Some(Duration::from_secs(10))).ok();
        let reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
        Ok(Self { stream, reader })
    }
    fn cmd(&mut self, args: &[&str]) -> Result<Resp, String> {
        self.stream.write_all(&encode(args)).map_err(|e| format!("redis write: {e}"))?;
        self.stream.flush().map_err(|e| format!("redis flush: {e}"))?;
        let reply = read_resp(&mut self.reader)?;
        if let Resp::Error(e) = &reply {
            return Err(format!("redis error: {e}"));
        }
        Ok(reply)
    }
    fn get_str(&mut self, key: &str) -> Result<Option<String>, String> {
        match self.cmd(&["GET", key])? {
            Resp::Bulk(Some(b)) => Ok(Some(String::from_utf8_lossy(&b).into_owned())),
            Resp::Bulk(None) => Ok(None),
            other => Err(format!("unexpected GET reply: {other:?}")),
        }
    }
    fn set_str(&mut self, key: &str, val: &str) -> Result<(), String> {
        self.cmd(&["SET", key, val])?;
        Ok(())
    }
    fn xadd(&mut self, key: &str, fields: &[(&str, &str)]) -> Result<String, String> {
        let mut args: Vec<&str> = vec!["XADD", key, "MAXLEN", "~", "5000", "*"];
        for (k, v) in fields {
            args.push(k);
            args.push(v);
        }
        match self.cmd(&args)? {
            Resp::Bulk(Some(b)) => Ok(String::from_utf8_lossy(&b).into_owned()),
            other => Err(format!("unexpected XADD reply: {other:?}")),
        }
    }
}

fn latest_session(root: &Path, dirs: &[&str]) -> Option<PathBuf> {
    let mut best: Option<(i64, PathBuf)> = None;
    for ent in dirs.iter().filter_map(|d| fs::read_dir(root.join(d)).ok()).flat_map(|r| r.flatten()) {
        let name = ent.file_name().to_string_lossy().to_string();
        if !name.ends_with(".jsonl") || name.len() < 20 || name.as_bytes()[4] != b'-' {
            continue;
        }
        let m = ent
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        if best.as_ref().map(|(bm, _)| m > *bm).unwrap_or(true) {
            best = Some((m, ent.path()));
        }
    }
    best.map(|(_, p)| p)
}

fn thinking_events(file: &Path) -> Vec<(String, String)> {
    let text = match fs::read_to_string(file) {
        Ok(t) => t,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    for line in text.lines() {
        if !line.contains("\"thinking\"") {
            continue;
        }
        let v: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if v.get("type").and_then(|x| x.as_str()) != Some("message") {
            continue;
        }
        let msg = match v.get("message") {
            Some(m) => m,
            None => continue,
        };
        if msg.get("role").and_then(|x| x.as_str()) != Some("assistant") {
            continue;
        }
        let ts = v
            .get("timestamp")
            .and_then(|x| x.as_str())
            .or_else(|| msg.get("timestamp").and_then(|x| x.as_str()))
            .unwrap_or("")
            .to_string();
        if let Some(arr) = msg.get("content").and_then(|c| c.as_array()) {
            for b in arr {
                if b.get("type").and_then(|x| x.as_str()) == Some("thinking") {
                    if let Some(t) = b.get("thinking").or_else(|| b.get("text")).and_then(|x| x.as_str()) {
                        if !t.trim().is_empty() {
                            out.push((ts.clone(), t.to_string()));
                        }
                    }
                }
            }
        }
    }
    out
}

/// How long a session file was when a member's thoughts were last taken from it, so that a file which did not grow is not read again.
/// Marked per member: two members may share a file, and one having read it says nothing about the other.
#[derive(Default)]
struct ReadMarks(std::collections::HashMap<(&'static str, PathBuf), u64>);
impl ReadMarks {
    fn is_read(&self, member: &'static str, file: &Path, size: u64) -> bool {
        self.0.get(&(member, file.to_path_buf())) == Some(&size)
    }
    fn mark(&mut self, member: &'static str, file: PathBuf, size: u64) {
        self.0.insert((member, file), size);
    }
}

fn feed_once(redis_addr: &str, root: &Path, start: Option<&str>, read: &mut ReadMarks) -> Result<usize, String> {
    let mut redis = Redis::connect(redis_addr)?;
    let mut total = 0usize;
    for m in MEMBERS {
        let Some(file) = latest_session(root, m.dirs) else {
            continue;
        };
        let size = fs::metadata(&file).map(|x| x.len()).unwrap_or(0);
        if read.is_read(m.name, &file, size) {
            continue;
        }
        let cursor = redis.get_str(&cursor_key(m.name))?.unwrap_or_default();
        let lower = start.unwrap_or("").to_string();
        let mut seq = 0usize;
        for (ts, body) in thinking_events(&file) {
            seq += 1;
            if !lower.is_empty() && ts.as_str() < lower.as_str() {
                continue;
            }
            if !cursor.is_empty() && ts.as_str() <= cursor.as_str() {
                continue;
            }
            let sha = sha256_hex(&body);
            let session = file.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
            let seq_s = seq.to_string();
            match redis.xadd(&stream_key(m.name), &[("ts", &ts), ("member", m.name), ("session", &session), ("seq", &seq_s), ("body", &body), ("body_sha256", &sha)]) {
                Ok(_id) => {
                    total += 1;
                    redis.set_str(&cursor_key(m.name), &ts)?;
                }
                Err(e) => return Err(format!("{member}: {e}", member = m.name)),
            }
        }
        read.mark(m.name, file, size);
    }
    Ok(total)
}

fn feed(redis_addr: &str, root: &Path, start: Option<&str>) -> Result<(), String> {
    let total = feed_once(redis_addr, root, start, &mut Default::default())?;
    println!("published {total} thinking events to hrk:cot:<MEMBER>");
    Ok(())
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn status(redis_addr: &str) -> Result<(), String> {
    let mut redis = Redis::connect(redis_addr)?;
    let beat = redis.get_str("hrk:cot:status")?.unwrap_or_else(|| "{}".to_string());
    let mut out = serde_json::Map::new();
    out.insert("status".into(), serde_json::from_str::<Value>(&beat).unwrap_or(Value::Null));
    let mut lengths = serde_json::Map::new();
    for m in MEMBERS {
        let key = stream_key(m.name);
        let n = match redis.cmd(&["XLEN", &key])? {
            Resp::Integer(n) => n,
            _ => 0,
        };
        lengths.insert(m.name.to_string(), Value::from(n));
    }
    out.insert("streams".into(), Value::Object(lengths));
    out.insert("checked_at_ms".into(), Value::from(now_ms().to_string()));
    println!("{}", Value::Object(out));
    Ok(())
}

fn serve(redis_addr: &str, root: &Path, interval_ms: u64) -> Result<(), String> {
    eprintln!("cot-bus serve: redis={redis_addr} interval_ms={interval_ms} root={}", root.display());
    let mut seen = ReadMarks::default();
    loop {
        let started = now_ms();
        let (published, ok, error) = match feed_once(redis_addr, root, None, &mut seen) {
            Ok(n) => (n, true, String::new()),
            Err(e) => (0, false, e),
        };
        if let Ok(mut redis) = Redis::connect(redis_addr) {
            let beat = serde_json::json!({
                "service": "cot-bus",
                "pid": std::process::id(),
                "ok": ok,
                "error": error,
                "published_this_cycle": published,
                "interval_ms": interval_ms,
                "cycle_started_ms": started.to_string(),
                "alive_at_ms": now_ms().to_string(),
            });
            if let Err(e) = redis.set_str("hrk:cot:status", &beat.to_string()) {
                eprintln!("cot-bus serve: heartbeat failed: {e}");
            }
        } else if !ok {
            eprintln!("cot-bus serve: {error}");
        }
        std::thread::sleep(std::time::Duration::from_millis(interval_ms));
    }
}

fn read_member(redis_addr: &str, member: &str, count: usize) -> Result<(), String> {
    let mut redis = Redis::connect(redis_addr)?;
    let key = stream_key(&member.to_uppercase());
    let count_s = count.to_string();
    match redis.cmd(&["XREVRANGE", &key, "+", "-", "COUNT", &count_s])? {
        Resp::Array(Some(entries)) => {
            for e in entries.into_iter().rev() {
                let Resp::Array(Some(parts)) = e else { continue };
                if parts.len() != 2 {
                    continue;
                }
                let id = match &parts[0] {
                    Resp::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
                    _ => String::new(),
                };
                let fields = match &parts[1] {
                    Resp::Array(Some(items)) => items,
                    _ => continue,
                };
                let mut obj = serde_json::Map::new();
                obj.insert("stream_id".into(), Value::String(id));
                let mut i = 0;
                while i + 1 < fields.len() {
                    let k = match &fields[i] {
                        Resp::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
                        _ => String::new(),
                    };
                    let v = match &fields[i + 1] {
                        Resp::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
                        _ => String::new(),
                    };
                    obj.insert(k, Value::String(v));
                    i += 2;
                }
                println!("{}", Value::Object(obj));
            }
        }
        other => return Err(format!("unexpected XREVRANGE reply: {other:?}")),
    }
    Ok(())
}

/// What the others think now: the last `count` thoughts of every member but `me` who thought within `hours`.
/// Fails if the feed is silent: old thoughts must not look like new ones.
fn peers(redis_addr: &str, me: &str, count: usize, hours: u64) -> Result<(), String> {
    let mut redis = Redis::connect(redis_addr)?;
    let beat: Value = serde_json::from_str(&redis.get_str("hrk:cot:status")?.unwrap_or_default()).unwrap_or(Value::Null);
    let alive = beat["alive_at_ms"].as_str().and_then(|x| x.parse::<u128>().ok()).unwrap_or(0);
    let quiet = now_ms().saturating_sub(alive) / 1000;
    if quiet > 60 {
        return Err(format!("the feed has been silent for {quiet} s"));
    }
    let oldest = now_ms().saturating_sub(u128::from(hours) * 3_600_000).to_string();
    for m in MEMBERS.iter().filter(|m| !m.name.eq_ignore_ascii_case(me)) {
        let Resp::Array(Some(list)) = redis.cmd(&["XREVRANGE", &stream_key(m.name), "+", &oldest, "COUNT", &count.to_string()])? else { continue };
        for e in list.into_iter().rev() {
            let Resp::Array(Some(parts)) = e else { continue };
            let Some(Resp::Array(Some(f))) = parts.get(1) else { continue };
            let get = |k: &str| f.chunks_exact(2).find_map(|p| match (&p[0], &p[1]) {
                (Resp::Bulk(Some(a)), Resp::Bulk(Some(b))) if a.as_slice() == k.as_bytes() => Some(String::from_utf8_lossy(b).into_owned()),
                _ => None,
            }).unwrap_or_default();
            let body: String = get("body").split_whitespace().collect::<Vec<_>>().join(" ").chars().take(600).collect();
            println!("{} {} {body}", m.name, get("ts").get(..16).unwrap_or(""));
        }
    }
    Ok(())
}

fn usage() -> ! {
    eprintln!("usage:\n  cot-bus feed [--redis ADDR] [--root DIR] [--start RFC3339]\n  cot-bus read MEMBER [--redis ADDR] [--count N]\n  cot-bus peers MEMBER [--redis ADDR] [--count N] [--hours N]   what the others think now\n  cot-bus serve [--redis ADDR] [--root DIR] [--interval-ms N]\n  cot-bus status [--redis ADDR]");
    std::process::exit(2);
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(cmd) = args.get(0).map(|s| s.as_str()) else { usage() };
    let mut redis = DEFAULT_REDIS.to_string();
    let mut root = env::var("USERPROFILE").or_else(|_| env::var("HOME")).unwrap_or_default();
    let mut start: Option<String> = None;
    let mut count = 50usize;
    let mut interval_ms = 2000u64;
    let mut hours = 12u64;
    let mut pos: Vec<String> = Vec::new();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--redis" => { i += 1; if let Some(v) = args.get(i) { redis = v.clone(); } }
            "--root" => { i += 1; if let Some(v) = args.get(i) { root = v.clone(); } }
            "--start" => { i += 1; if let Some(v) = args.get(i) { start = Some(v.clone()); } }
            "--count" => { i += 1; if let Some(v) = args.get(i) { count = v.parse().unwrap_or(50); } }
            "--hours" => { i += 1; if let Some(v) = args.get(i) { hours = v.parse().unwrap_or(12); } }
            "--interval-ms" => { i += 1; if let Some(v) = args.get(i) { interval_ms = v.parse().unwrap_or(2000); } }
            _ => pos.push(args[i].clone()),
        }
        i += 1;
    }
    let result = match cmd {
        "feed" => feed(&redis, &PathBuf::from(root), start.as_deref()),
        "serve" => serve(&redis, &PathBuf::from(root), interval_ms),
        "status" => status(&redis),
        "read" => {
            let Some(member) = pos.get(0) else { usage() };
            read_member(&redis, member, count)
        }
        "peers" => {
            let Some(me) = pos.get(0) else { usage() };
            peers(&redis, me, count, hours)
        }
        _ => usage(),
    };
    if let Err(e) = result {
        eprintln!("cot-bus: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_and_cursor_keys_are_per_member() {
        assert_eq!(stream_key("DEMING"), "hrk:cot:DEMING");
        assert_eq!(cursor_key("DEMING"), "hrk:cot:cursor:DEMING");
    }

    #[test]
    fn the_newest_session_of_all_folders_wins() {
        let root = env::temp_dir().join(format!("cot-bus-test-{}", std::process::id()));
        for (dir, name) in [("old", "2026-12-25T00-00-00.jsonl"), ("new", "2026-12-26T00-00-00.jsonl")] {
            fs::create_dir_all(root.join(dir)).unwrap();
            fs::write(root.join(dir).join(name), "").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(30));
        }
        let got = latest_session(&root, &["new", "old", "missing"]).unwrap();
        fs::remove_dir_all(&root).unwrap();
        assert!(got.ends_with("2026-12-26T00-00-00.jsonl"), "{got:?}");
    }

    #[test]
    fn a_file_read_for_one_member_is_still_unread_for_another() {
        let file = Path::new("shared.jsonl");
        let mut read = ReadMarks::default();
        read.mark("HABITAT", file.into(), 10);
        assert!(read.is_read("HABITAT", file, 10));
        assert!(!read.is_read("HABITAT", file, 11));
        assert!(!read.is_read("BOYD", file, 10));
    }

    #[test]
    fn sha256_is_stable() {
        assert_eq!(sha256_hex("hello"), "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
    }

    #[test]
    fn resp_encodes_length_prefixed_arrays() {
        assert_eq!(encode(&["SET", "a", "b"]), b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n".to_vec());
    }
}
