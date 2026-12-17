//! What the status dashboard reads: each transfer's stage, a log of recent
//! events (kept on disk so it survives a restart), a short speed history and
//! the health of put.io, the *arrs and the download disk.
//!
//! Everything here is off the download hot path. The download workers keep
//! writing their lock-free byte counters in [`crate::state::StateManager`];
//! this module only reads them, from a sampler every few seconds and when a
//! snapshot is asked for. Locks are plain mutexes held for a copy, never
//! across an await.

use crate::services::putio::PutIOTransfer;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};

/// Where a transfer is, as the dashboard shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Sent to put.io, not started there yet.
    Queued,
    /// put.io is downloading it.
    OnPutio,
    /// Being pulled to local disk.
    Syncing,
    /// On local disk, waiting for the *arr to import it.
    AwaitingImport,
    /// The *arr imported it.
    Imported,
    /// Imported; put.io is still seeding it.
    Seeding,
    /// The local pull failed and waits for a retry.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Added,
    PutioDone,
    SyncStarted,
    CrcOk,
    CrcMismatch,
    SyncDone,
    SyncFailed,
    Imported,
    Deleted,
    Removed,
    ArrDown,
    ArrUp,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Unix time, seconds.
    pub at: i64,
    pub kind: EventKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Bytes involved (a transfer's or a file's size), when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// How long it took, seconds, when known (an import: since it was added).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_s: Option<u64>,
}

impl Event {
    pub fn new(kind: EventKind) -> Self {
        Self {
            at: now_unix(),
            kind,
            hash: None,
            name: None,
            detail: None,
            size: None,
            duration_s: None,
        }
    }
    pub fn hash(mut self, hash: &str) -> Self {
        self.hash = Some(hash.to_string());
        self
    }
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_string());
        self
    }
    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
    pub fn size(mut self, size: u64) -> Self {
        self.size = Some(size);
        self
    }
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// CRC32 check state of one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CrcState {
    Pending,
    Ok,
    Mismatch,
    /// put.io gave no checksum, or verify_downloads is off.
    Skipped,
}

#[derive(Debug, Clone, Serialize)]
pub struct FileProgress {
    pub name: String,
    pub size: Option<u64>,
    /// Ranged downloads only: chunks finished and in total.
    pub chunks_done: Option<u64>,
    pub chunks_total: Option<u64>,
    pub crc: CrcState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crc_value: Option<String>,
}

#[derive(Debug, Clone)]
struct StageInfo {
    stage: Stage,
    name: Option<String>,
    category: Option<String>,
    added_at: i64,
    since: i64,
    /// Seen not finished on put.io, so a later "finished" is a real change.
    seen_on_putio: bool,
    putio_done: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct PutioHealth {
    pub ok: bool,
    pub disk_free: Option<u64>,
    pub disk_size: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DiskHealth {
    pub path: String,
    pub free: Option<u64>,
    pub total: Option<u64>,
}

/// One speed sample: total put.io and local bytes per second.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct SpeedSample {
    pub cloud: f64,
    pub local: f64,
}

/// The dashboard's state. One per process, in [`crate::AppData`].
pub struct StatusTracker {
    cap: usize,
    events: Mutex<VecDeque<Event>>,
    stages: Mutex<HashMap<String, StageInfo>>,
    /// Per transfer hash, per local path.
    files: Mutex<HashMap<String, HashMap<String, FileProgress>>>,
    listing: Mutex<Vec<PutIOTransfer>>,
    speeds: Mutex<VecDeque<SpeedSample>>,
    /// Speed samples taken since start, so a stream can send only new ones.
    speed_total: std::sync::atomic::AtomicU64,
    /// Smoothed local rate per transfer hash, bytes per second.
    rates: Mutex<HashMap<String, f64>>,
    arr_health: Mutex<HashMap<String, bool>>,
    putio_health: Mutex<Option<PutioHealth>>,
    disk: Mutex<DiskHealth>,
    /// Appends events to the history file, off the caller's task.
    writer: Option<mpsc::UnboundedSender<Event>>,
    /// Live events for connected dashboards. A send with nobody listening
    /// costs nothing and never blocks.
    live: broadcast::Sender<Event>,
}

/// Seconds between speed samples, and how many are kept (30 minutes).
pub const SPEED_STEP: Duration = Duration::from_secs(5);
pub const SPEED_POINTS: usize = 360;

impl StatusTracker {
    /// A tracker keeping `cap` events, in memory only.
    pub fn in_memory(cap: usize) -> Self {
        let (live, _) = broadcast::channel(64);
        Self {
            cap: cap.max(1),
            events: Mutex::new(VecDeque::new()),
            stages: Mutex::new(HashMap::new()),
            files: Mutex::new(HashMap::new()),
            listing: Mutex::new(Vec::new()),
            speeds: Mutex::new(VecDeque::new()),
            speed_total: std::sync::atomic::AtomicU64::new(0),
            rates: Mutex::new(HashMap::new()),
            arr_health: Mutex::new(HashMap::new()),
            putio_health: Mutex::new(None),
            disk: Mutex::new(DiskHealth::default()),
            writer: None,
            live,
        }
    }

    /// A tracker that loads its events from `path` and appends new ones to
    /// it. Must be called inside a tokio runtime (it starts the writer).
    pub fn with_history(cap: usize, path: PathBuf, download_dir: &str) -> Self {
        let mut t = Self::in_memory(cap);
        t.disk.lock().unwrap().path = download_dir.to_string();
        match load_history(&path, t.cap) {
            Ok(events) => *t.events.lock().unwrap() = events,
            Err(e) => log::warn!("dashboard: could not read {}: {}", path.display(), e),
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let lines = t.events.lock().unwrap().len();
        tokio::spawn(history_writer(path, t.cap, lines, rx));
        t.writer = Some(tx);
        t
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.live.subscribe()
    }

    /// Records an event: kept in memory, appended to the history file and
    /// sent to connected dashboards.
    pub fn record(&self, event: Event) {
        {
            let mut events = self.events.lock().unwrap();
            events.push_back(event.clone());
            while events.len() > self.cap {
                events.pop_front();
            }
        }
        if let Some(w) = &self.writer {
            let _ = w.send(event.clone());
        }
        let _ = self.live.send(event);
    }

    /// The most recent events, newest first.
    pub fn recent_events(&self, n: usize) -> Vec<Event> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .rev()
            .take(n)
            .cloned()
            .collect()
    }

    /// A new transfer the *arr added.
    pub fn added(&self, hash: &str, name: &str, category: &str) {
        let now = now_unix();
        self.stages.lock().unwrap().insert(
            hash.to_string(),
            StageInfo {
                stage: Stage::Queued,
                name: Some(name.to_string()),
                category: Some(category.to_string()),
                added_at: now,
                since: now,
                seen_on_putio: false,
                putio_done: false,
            },
        );
        self.record(
            Event::new(EventKind::Added)
                .hash(hash)
                .name(name)
                .detail(category),
        );
    }

    /// Moves a transfer to `stage`, creating its entry if needed.
    pub fn set_stage(&self, hash: &str, name: &str, stage: Stage) {
        let now = now_unix();
        let mut stages = self.stages.lock().unwrap();
        let info = stages.entry(hash.to_string()).or_insert_with(|| StageInfo {
            stage,
            name: Some(name.to_string()),
            category: None,
            added_at: now,
            since: now,
            seen_on_putio: false,
            putio_done: true,
        });
        if info.stage != stage {
            info.stage = stage;
            info.since = now;
        }
        if matches!(stage, Stage::Syncing | Stage::AwaitingImport) {
            info.putio_done = true;
        }
    }

    /// When the transfer was added, if this process saw it.
    pub fn added_at(&self, hash: &str) -> Option<i64> {
        self.stages.lock().unwrap().get(hash).map(|s| s.added_at)
    }

    pub fn file_started(&self, hash: &str, path: &str, size: Option<u64>) {
        let name = Path::new(path)
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.to_string());
        self.files
            .lock()
            .unwrap()
            .entry(hash.to_string())
            .or_default()
            .insert(
                path.to_string(),
                FileProgress {
                    name,
                    size,
                    chunks_done: None,
                    chunks_total: None,
                    crc: CrcState::Pending,
                    crc_value: None,
                },
            );
    }

    pub fn file_chunks(&self, hash: &str, path: &str, done: u64, total: u64) {
        if let Some(f) = self
            .files
            .lock()
            .unwrap()
            .get_mut(hash)
            .and_then(|m| m.get_mut(path))
        {
            f.chunks_done = Some(done);
            f.chunks_total = Some(total);
        }
    }

    pub fn file_chunk_done(&self, hash: &str, path: &str) {
        if let Some(f) = self
            .files
            .lock()
            .unwrap()
            .get_mut(hash)
            .and_then(|m| m.get_mut(path))
        {
            f.chunks_done = Some(f.chunks_done.unwrap_or(0) + 1);
        }
    }

    pub fn file_crc(&self, hash: &str, path: &str, crc: CrcState, value: Option<&str>) {
        if let Some(f) = self
            .files
            .lock()
            .unwrap()
            .get_mut(hash)
            .and_then(|m| m.get_mut(path))
        {
            f.crc = crc;
            f.crc_value = value.map(str::to_string);
            if crc == CrcState::Mismatch {
                f.chunks_done = Some(0);
            }
        }
    }

    pub fn files_of(&self, hash: &str) -> Vec<FileProgress> {
        let mut v: Vec<FileProgress> = self
            .files
            .lock()
            .unwrap()
            .get(hash)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }

    /// Takes the latest put.io transfer listing: keeps it for snapshots,
    /// notes put.io finishing a transfer, and forgets transfers that left
    /// put.io (unless just added, which put.io may not list yet).
    pub fn observe_listing(&self, transfers: &[PutIOTransfer]) {
        let now = now_unix();
        let mut finished = vec![];
        {
            let mut stages = self.stages.lock().unwrap();
            for t in transfers {
                let Some(hash) = &t.hash else { continue };
                let Some(info) = stages.get_mut(hash) else {
                    continue;
                };
                let done = putio_finished(t);
                if !done {
                    info.seen_on_putio = true;
                    if info.stage == Stage::Queued && t.status.to_uppercase() != "IN_QUEUE" {
                        info.stage = Stage::OnPutio;
                        info.since = now;
                    }
                } else if !info.putio_done {
                    info.putio_done = true;
                    if info.seen_on_putio {
                        finished.push((hash.clone(), t.name.clone(), t.size));
                    }
                }
            }
            let present: std::collections::HashSet<&str> =
                transfers.iter().filter_map(|t| t.hash.as_deref()).collect();
            stages.retain(|h, s| present.contains(h.as_str()) || now - s.added_at < 600);
            let keep: std::collections::HashSet<String> = stages.keys().cloned().collect();
            self.files.lock().unwrap().retain(|h, _| keep.contains(h));
        }
        for (hash, name, size) in finished {
            let mut e = Event::new(EventKind::PutioDone).hash(&hash);
            if let Some(n) = name {
                e = e.name(&n);
            }
            if let Some(s) = size.filter(|s| *s > 0) {
                e = e.size(s as u64);
            }
            self.record(e);
        }
        *self.listing.lock().unwrap() = transfers.to_vec();
    }

    pub fn listing(&self) -> Vec<PutIOTransfer> {
        self.listing.lock().unwrap().clone()
    }

    pub fn stage_of(&self, hash: &str) -> Option<(Stage, Option<String>, Option<String>)> {
        self.stages
            .lock()
            .unwrap()
            .get(hash)
            .map(|s| (s.stage, s.name.clone(), s.category.clone()))
    }

    /// Hashes this process tracks a stage for.
    pub fn tracked(&self) -> Vec<String> {
        self.stages.lock().unwrap().keys().cloned().collect()
    }

    /// Records whether an *arr answered, with an event when that changes.
    pub fn arr_answered(&self, name: &str, ok: bool) {
        let before = self.arr_health.lock().unwrap().insert(name.to_string(), ok);
        match (before, ok) {
            (Some(true), false) | (None, false) => self.record(
                Event::new(EventKind::ArrDown)
                    .name(name)
                    .detail("unreachable, retrying"),
            ),
            (Some(false), true) => self.record(Event::new(EventKind::ArrUp).name(name)),
            _ => {}
        }
    }

    pub fn arr_health(&self) -> HashMap<String, bool> {
        self.arr_health.lock().unwrap().clone()
    }

    pub fn set_putio_health(&self, h: PutioHealth) {
        *self.putio_health.lock().unwrap() = Some(h);
    }

    pub fn putio_health(&self) -> Option<PutioHealth> {
        *self.putio_health.lock().unwrap()
    }

    pub fn set_disk(&self, free: Option<u64>, total: Option<u64>) {
        let mut d = self.disk.lock().unwrap();
        d.free = free;
        d.total = total;
    }

    pub fn disk(&self) -> DiskHealth {
        self.disk.lock().unwrap().clone()
    }

    pub fn push_speed(&self, s: SpeedSample) {
        let mut v = self.speeds.lock().unwrap();
        v.push_back(s);
        while v.len() > SPEED_POINTS {
            v.pop_front();
        }
        self.speed_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// The kept samples, oldest first, and how many were ever taken.
    pub fn speed_history(&self) -> (Vec<SpeedSample>, u64) {
        let v = self.speeds.lock().unwrap();
        (
            v.iter().copied().collect(),
            self.speed_total.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub fn set_rates(&self, rates: HashMap<String, f64>) {
        *self.rates.lock().unwrap() = rates;
    }

    pub fn rate_of(&self, hash: &str) -> Option<f64> {
        self.rates.lock().unwrap().get(hash).copied()
    }
}

/// Whether put.io has finished downloading a transfer.
pub fn putio_finished(t: &PutIOTransfer) -> bool {
    t.finished_at.is_some()
        || matches!(
            t.status.to_uppercase().as_str(),
            "SEEDING" | "COMPLETED" | "STOPPED"
        )
}

/// The last `cap` events in the history file. A line that doesn't parse (a
/// write cut off by a crash, a newer format) is skipped.
fn load_history(path: &Path, cap: usize) -> std::io::Result<VecDeque<Event>> {
    let f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(VecDeque::new()),
        Err(e) => return Err(e),
    };
    let mut events = VecDeque::new();
    for line in std::io::BufReader::new(f).lines() {
        let line = line?;
        if let Ok(e) = serde_json::from_str::<Event>(&line) {
            events.push_back(e);
            if events.len() > cap {
                events.pop_front();
            }
        }
    }
    Ok(events)
}

/// Appends each event to the history file. Once the file holds twice `cap`
/// lines it is rewritten with the last `cap`, through a temporary file and a
/// rename, so a crash never leaves it half written.
async fn history_writer(
    path: PathBuf,
    cap: usize,
    mut lines: usize,
    mut rx: mpsc::UnboundedReceiver<Event>,
) {
    while let Some(event) = rx.recv().await {
        let p = path.clone();
        let result = tokio::task::spawn_blocking(move || -> std::io::Result<usize> {
            append_event(&p, &event)?;
            Ok(1)
        })
        .await;
        match result {
            Ok(Ok(n)) => lines += n,
            Ok(Err(e)) => log::warn!("dashboard: could not write {}: {}", path.display(), e),
            Err(_) => {}
        }
        if lines >= cap * 2 {
            let p = path.clone();
            match tokio::task::spawn_blocking(move || compact_history(&p, cap)).await {
                Ok(Ok(n)) => lines = n,
                Ok(Err(e)) => log::warn!("dashboard: could not trim {}: {}", path.display(), e),
                Err(_) => {}
            }
        }
    }
}

fn append_event(path: &Path, event: &Event) -> std::io::Result<()> {
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    let mut line = serde_json::to_string(event).map_err(std::io::Error::other)?;
    line.push('\n');
    f.write_all(line.as_bytes())
}

/// Rewrites the history file with its last `cap` events; returns how many.
fn compact_history(path: &Path, cap: usize) -> std::io::Result<usize> {
    let events = load_history(path, cap)?;
    let tmp = path.with_extension("jsonl.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        for e in &events {
            let mut line = serde_json::to_string(e).map_err(std::io::Error::other)?;
            line.push('\n');
            f.write_all(line.as_bytes())?;
        }
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(events.len())
}

/// Bytes per second each transfer gained since the last sample, from its
/// local byte counter. A transfer missing from either sample is left out, and
/// a counter that went down (a file started over) counts as no progress.
pub fn local_deltas(
    prev: &HashMap<String, u64>,
    now: &HashMap<String, u64>,
    secs: f64,
) -> HashMap<String, f64> {
    if secs <= 0.0 {
        return HashMap::new();
    }
    now.iter()
        .filter_map(|(h, n)| {
            prev.get(h)
                .map(|p| (h.clone(), n.saturating_sub(*p) as f64 / secs))
        })
        .collect()
}

/// Moves a smoothed rate towards a new measurement.
pub fn smooth(old: Option<f64>, new: f64) -> f64 {
    const ALPHA: f64 = 0.4;
    match old {
        None => new,
        Some(o) => o + ALPHA * (new - o),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_file(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("putsync-status-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("history.jsonl")
    }

    #[test]
    fn event_log_keeps_only_the_newest() {
        let t = StatusTracker::in_memory(3);
        for i in 0..5 {
            t.record(Event::new(EventKind::Added).name(&format!("t{i}")));
        }
        let names: Vec<_> = t
            .recent_events(10)
            .into_iter()
            .map(|e| e.name.unwrap())
            .collect();
        assert_eq!(names, vec!["t4", "t3", "t2"]);
    }

    #[test]
    fn history_loads_the_last_events_and_skips_bad_lines() {
        let path = temp_file("load");
        let mut text = String::new();
        for i in 0..5 {
            text.push_str(
                &serde_json::to_string(&Event::new(EventKind::Imported).name(&format!("t{i}")))
                    .unwrap(),
            );
            text.push('\n');
        }
        text.push_str("{\"at\": 1, \"kind\": \"no_such_kind\"}\n{broken\n");
        std::fs::write(&path, text).unwrap();
        let events = load_history(&path, 3).unwrap();
        let names: Vec<_> = events.into_iter().map(|e| e.name.unwrap()).collect();
        assert_eq!(names, vec!["t2", "t3", "t4"]);
    }

    #[test]
    fn missing_history_is_empty() {
        let path = temp_file("missing");
        assert!(load_history(&path, 10).unwrap().is_empty());
    }

    #[test]
    fn compacting_keeps_the_last_cap_events() {
        let path = temp_file("compact");
        for i in 0..10 {
            append_event(&path, &Event::new(EventKind::Added).name(&format!("t{i}"))).unwrap();
        }
        assert_eq!(compact_history(&path, 4).unwrap(), 4);
        let names: Vec<_> = load_history(&path, 100)
            .unwrap()
            .into_iter()
            .map(|e| e.name.unwrap())
            .collect();
        assert_eq!(names, vec!["t6", "t7", "t8", "t9"]);
    }

    #[tokio::test]
    async fn events_are_written_to_the_history_file_and_survive_a_restart() {
        let path = temp_file("restart");
        {
            let t = StatusTracker::with_history(2, path.clone(), "/downloads");
            for i in 0..5 {
                t.record(Event::new(EventKind::Added).name(&format!("t{i}")));
            }
            // Let the writer drain: wait until the last event is on disk.
            for _ in 0..250 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let saved = load_history(&path, 100).unwrap();
                if saved.back().and_then(|e| e.name.as_deref()) == Some("t4") {
                    break;
                }
            }
        }
        let t = StatusTracker::with_history(2, path.clone(), "/downloads");
        let names: Vec<_> = t
            .recent_events(10)
            .into_iter()
            .map(|e| e.name.unwrap())
            .collect();
        assert_eq!(names, vec!["t4", "t3"]);
        // The file was trimmed once it reached twice the cap.
        assert!(load_history(&path, 100).unwrap().len() < 5);
    }

    #[test]
    fn events_serialize_compactly() {
        let e = Event {
            at: 10,
            ..Event::new(EventKind::CrcMismatch)
        }
        .hash("ab")
        .detail("x.mkv");
        assert_eq!(
            serde_json::to_string(&e).unwrap(),
            r#"{"at":10,"kind":"crc_mismatch","hash":"ab","detail":"x.mkv"}"#
        );
    }

    fn transfer(hash: &str, status: &str, finished: bool) -> PutIOTransfer {
        serde_json::from_value(serde_json::json!({
            "id": 1, "hash": hash, "name": "Some.Show", "size": 100,
            "status": status, "userfile_exists": false,
            "finished_at": if finished { Some("2026-12-17T10:00:00") } else { None },
        }))
        .unwrap()
    }

    #[test]
    fn putio_finishing_a_transfer_is_an_event_once() {
        let t = StatusTracker::in_memory(10);
        t.added("h1", "Some.Show", "tv");
        t.observe_listing(&[transfer("h1", "DOWNLOADING", false)]);
        assert_eq!(t.stage_of("h1").unwrap().0, Stage::OnPutio);
        t.observe_listing(&[transfer("h1", "COMPLETED", true)]);
        t.observe_listing(&[transfer("h1", "COMPLETED", true)]);
        let done = t
            .recent_events(10)
            .into_iter()
            .filter(|e| e.kind == EventKind::PutioDone)
            .count();
        assert_eq!(done, 1);
    }

    #[test]
    fn a_transfer_already_done_at_start_is_no_event() {
        let t = StatusTracker::in_memory(10);
        t.set_stage("h1", "Some.Show", Stage::AwaitingImport);
        t.observe_listing(&[transfer("h1", "COMPLETED", true)]);
        assert!(t
            .recent_events(10)
            .iter()
            .all(|e| e.kind != EventKind::PutioDone));
    }

    #[test]
    fn transfers_gone_from_putio_are_forgotten() {
        let t = StatusTracker::in_memory(10);
        t.set_stage("old", "Old", Stage::Seeding);
        // Pretend it was added long ago.
        t.stages.lock().unwrap().get_mut("old").unwrap().added_at -= 3600;
        t.file_started("old", "/d/old.mkv", Some(1));
        t.added("new", "New", "tv");
        t.observe_listing(&[]);
        assert!(t.stage_of("old").is_none());
        assert!(t.files_of("old").is_empty());
        assert!(
            t.stage_of("new").is_some(),
            "just added, put.io may not list it yet"
        );
    }

    #[test]
    fn arr_health_changes_are_events() {
        let t = StatusTracker::in_memory(10);
        t.arr_answered("sonarr", true);
        t.arr_answered("sonarr", true);
        t.arr_answered("sonarr", false);
        t.arr_answered("sonarr", false);
        t.arr_answered("sonarr", true);
        let kinds: Vec<_> = t.recent_events(10).into_iter().map(|e| e.kind).collect();
        assert_eq!(kinds, vec![EventKind::ArrUp, EventKind::ArrDown]);
    }

    #[test]
    fn file_progress_tracks_chunks_and_crc() {
        let t = StatusTracker::in_memory(10);
        t.file_started("h", "/d/Show/ep.mkv", Some(300));
        t.file_chunks("h", "/d/Show/ep.mkv", 1, 3);
        t.file_chunk_done("h", "/d/Show/ep.mkv");
        t.file_crc("h", "/d/Show/ep.mkv", CrcState::Ok, Some("a41f09c2"));
        let f = &t.files_of("h")[0];
        assert_eq!(f.name, "ep.mkv");
        assert_eq!((f.chunks_done, f.chunks_total), (Some(2), Some(3)));
        assert_eq!(f.crc, CrcState::Ok);
    }

    #[test]
    fn local_rates_come_from_counter_deltas() {
        let prev = HashMap::from([("a".to_string(), 100u64), ("b".to_string(), 500)]);
        let now = HashMap::from([
            ("a".to_string(), 600u64),
            ("b".to_string(), 0),
            ("c".to_string(), 50),
        ]);
        let d = local_deltas(&prev, &now, 5.0);
        assert_eq!(d.get("a"), Some(&100.0));
        assert_eq!(
            d.get("b"),
            Some(&0.0),
            "a counter that went down is no progress"
        );
        assert!(!d.contains_key("c"), "needs two samples");
    }

    #[test]
    fn speed_history_is_bounded() {
        let t = StatusTracker::in_memory(10);
        for _ in 0..SPEED_POINTS + 20 {
            t.push_speed(SpeedSample::default());
        }
        let (points, total) = t.speed_history();
        assert_eq!(points.len(), SPEED_POINTS);
        assert_eq!(total, SPEED_POINTS as u64 + 20);
    }
}
