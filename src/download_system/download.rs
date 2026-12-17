use super::transfer::{DownloadTarget, TargetType};
use crate::{
    state::StateManager,
    status::{CrcState, Event, EventKind},
    AppData,
};
use actix_web::web::Data;
use anyhow::{bail, Context, Result};
use async_channel::{Receiver, Sender};
use colored::*;
use file_owner::PathExt;
use futures::StreamExt;
use log::{error, info, warn};
use nix::unistd::Uid;
use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{fs, path::Path};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

/// How long to wait for a download request to start returning a response (the
/// connect + response-headers phase). Bounds it so a server that accepts the
/// connection but then stalls can't hang the worker; the retry loop resumes.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// How long to wait for the next chunk of a download stream before treating it
/// as stalled (and erroring so the retry loop resumes).
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How often a running download checks whether the *arr removed its transfer.
const REMOVED_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// The error a download stops with when the *arr removed its transfer
/// (torrent-remove) while it was queued or running (issue #52).
#[derive(Debug)]
pub struct TransferRemoved;

impl std::fmt::Display for TransferRemoved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "transfer was removed")
    }
}

impl std::error::Error for TransferRemoved {}

async fn ensure_not_removed(state: &StateManager, hash: &str) -> Result<()> {
    if state.is_removed(hash).await {
        bail!(TransferRemoved);
    }
    Ok(())
}

#[derive(Clone)]
pub struct Worker {
    _id: usize,
    app_data: Data<AppData>,
    drx: Receiver<DownloadTargetMessage>,
}

impl Worker {
    pub fn start(id: usize, app_data: Data<AppData>, drx: Receiver<DownloadTargetMessage>) {
        let s = Self {
            _id: id,
            app_data,
            drx,
        };

        let _join_handle = actix_rt::spawn(async move { s.work().await });
    }
    async fn work(&self) -> Result<()> {
        loop {
            // Wait for a DownloadTarget
            let dtm = self.drx.recv().await?;

            // Download the target. Log why a target failed here, in one place,
            // so "not all targets downloaded" is never the only clue (#51).
            let target = &dtm.download_target;
            let done_status = match download_target(&self.app_data, target).await {
                Ok(_) => DownloadDoneStatus::Success,
                Err(e) if e.is::<TransferRemoved>() => {
                    info!("{}: stopped, the transfer was removed", target);
                    DownloadDoneStatus::Failed
                }
                Err(e) => {
                    error!("{}: {}: {:#}", target, "failed".red(), e);
                    DownloadDoneStatus::Failed
                }
            };
            // Reporting status can fail if the orchestration worker that queued
            // this target is gone. Don't let that take this worker down too —
            // log and keep serving other downloads (issue #34).
            if let Err(e) = dtm.tx.send(done_status).await {
                warn!("download worker: could not report status (receiver gone): {e}");
            }
        }
    }
}

async fn download_target(app_data: &Data<AppData>, target: &DownloadTarget) -> Result<()> {
    ensure_not_removed(&app_data.state, &target.transfer_hash).await?;
    match target.target_type {
        TargetType::Directory => {
            // create_dir_all, not create_dir: the category folder may not exist
            // yet on a first grab, and a file target of the same transfer may
            // create this folder at the same moment. Either used to fail the
            // folder, and so the transfer, which then sat at 99% (#51).
            let created = create_dir_all_owned(Path::new(&target.to), app_data.config.uid)
                .context("could not create directory")?;
            if created {
                info!("{}: directory created", target);
            }
        }
        TargetType::File => {
            // Shared per-transfer counter of bytes pulled to local disk, so the
            // *arr can show second-stage progress (issue #5).
            let counter = app_data
                .state
                .local_byte_counter(&target.transfer_hash)
                .await;
            // Delete file if already exists
            if !Path::new(&target.to).exists() {
                info!("{}: download {}", target, "started".yellow());
                // A failure is logged by the worker, with its cause.
                fetch(target, app_data, &counter).await?;
                info!("{}: download {}", target, "succeeded".green());
            } else {
                // Already fully downloaded (e.g. a resumed run after the files
                // were pulled but not yet imported): still count its bytes so the
                // aggregate progress across the transfer's files stays accurate.
                if let Ok(m) = fs::metadata(&target.to) {
                    counter.fetch_add(m.len(), Ordering::Relaxed);
                }
                info!("{}: already exists", target);
            }
        }
    }
    Ok(())
}

/// Creates `dir` and any missing parents, like `create_dir_all`, and returns
/// whether `dir` had to be created. When running as root, each folder created
/// here is handed to `uid`, so a category folder made on the way isn't left
/// owned by root.
fn create_dir_all_owned(dir: &Path, uid: u32) -> Result<bool> {
    let missing: Vec<&Path> = dir.ancestors().take_while(|d| !d.exists()).collect();
    if missing.is_empty() {
        return Ok(false);
    }
    fs::create_dir_all(dir)?;
    if Uid::effective().is_root() {
        for d in missing {
            d.set_owner(uid)?;
        }
    }
    Ok(true)
}

async fn fetch(target: &DownloadTarget, app_data: &AppData, counter: &AtomicU64) -> Result<()> {
    let state = &app_data.state;
    let hash = target.transfer_hash.as_str();
    let tmp_path = format!("{}.downloading", target.to);
    app_data.status.file_started(hash, &target.to, target.size);

    // Make sure the destination directory exists. A File target can be processed
    // before its parent Directory target, and external cleanup may have removed
    // an emptied folder, so create it here rather than failing with "No such
    // file or directory" (which the retry loop below would otherwise spin on).
    if let Some(parent) = Path::new(&tmp_path).parent() {
        create_dir_all_owned(parent, app_data.config.uid).context("could not create directory")?;
    }

    // A file that fails its check is downloaded once more from scratch before
    // the target fails.
    let mut verify_attempt = 0;
    loop {
        verify_attempt += 1;
        // Bytes of *this file* currently reflected in the shared transfer
        // counter, so a restart from scratch can take them back off.
        let mut counted: u64 = 0;
        let result = match ranged_plan(target, &app_data.config) {
            Some(chunk) => {
                match fetch_ranged(target, &tmp_path, app_data, counter, &mut counted, chunk).await
                {
                    Err(e) if e.is::<NoRangeSupport>() => {
                        warn!("{}: server ignored Range, using one connection", target);
                        discard_partial(&tmp_path, counter, &mut counted);
                        fetch_single(target, &tmp_path, app_data, counter, &mut counted).await
                    }
                    other => other,
                }
            }
            None => fetch_single(target, &tmp_path, app_data, counter, &mut counted).await,
        };
        result?;

        if !app_data.config.verify_downloads || target.crc32.is_none() {
            app_data
                .status
                .file_crc(hash, &target.to, CrcState::Skipped, None);
        }
        if !app_data.config.verify_downloads {
            break;
        }
        match verify(&tmp_path, target.size, target.crc32.as_deref()).await {
            Ok(()) => {
                if let Some(crc) = target.crc32.as_deref() {
                    app_data
                        .status
                        .file_crc(hash, &target.to, CrcState::Ok, Some(crc));
                    app_data.status.record(
                        Event::new(EventKind::CrcOk)
                            .hash(hash)
                            .detail(file_name(&target.to)),
                    );
                }
                break;
            }
            Err(e) if verify_attempt < 2 => {
                app_data
                    .status
                    .file_crc(hash, &target.to, CrcState::Mismatch, None);
                app_data.status.record(
                    Event::new(EventKind::CrcMismatch)
                        .hash(hash)
                        .detail(format!("{}: {}, downloading again", file_name(&target.to), e)),
                );
                warn!(
                    "{}: {} ({}), downloading again",
                    target,
                    "check failed".red(),
                    e
                );
                discard_partial(&tmp_path, counter, &mut counted);
            }
            Err(e) => {
                app_data
                    .status
                    .file_crc(hash, &target.to, CrcState::Mismatch, None);
                app_data.status.record(
                    Event::new(EventKind::CrcMismatch)
                        .hash(hash)
                        .detail(format!("{}: {}, giving up for now", file_name(&target.to), e)),
                );
                discard_partial(&tmp_path, counter, &mut counted);
                bail!("check failed twice: {}", e);
            }
        }
    }

    // Don't put the file in place for a transfer removed meanwhile: its local
    // copy may just have been deleted (#52).
    ensure_not_removed(state, hash).await?;

    if Uid::effective().is_root() {
        tmp_path.clone().set_owner(app_data.config.uid)?;
    }

    fs::rename(&tmp_path, &target.to)?;
    let _ = fs::remove_file(chunks_path(&tmp_path));

    Ok(())
}

/// The last part of a path, for messages.
fn file_name(path: &str) -> String {
    Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.to_string())
}

/// Deletes a partial file and its chunk list, and takes its bytes back off
/// the transfer's progress counter.
fn discard_partial(tmp_path: &str, counter: &AtomicU64, counted: &mut u64) {
    let _ = fs::remove_file(tmp_path);
    let _ = fs::remove_file(chunks_path(tmp_path));
    if *counted > 0 {
        counter.fetch_sub(*counted, Ordering::Relaxed);
        *counted = 0;
    }
}

/// The chunk size to split `target` into, or None to use one connection.
fn ranged_plan(target: &DownloadTarget, config: &crate::Config) -> Option<u64> {
    const MIB: u64 = 1024 * 1024;
    let size = target.size?;
    if config.connections_per_file < 2 || config.chunk_size_mb == 0 {
        return None;
    }
    if size < config.chunked_download_threshold_mb.max(1) * MIB {
        return None;
    }
    let chunk = config.chunk_size_mb * MIB;
    (size > chunk).then_some(chunk)
}

/// Downloads `target` on one connection, resuming partial data with Range
/// requests across up to 20 attempts.
async fn fetch_single(
    target: &DownloadTarget,
    tmp_path: &str,
    app_data: &AppData,
    counter: &AtomicU64,
    counted: &mut u64,
) -> Result<()> {
    // A single stream can stall (put.io stops sending mid-download). Rather than
    // restarting the whole file, retry and resume from the bytes already on disk
    // using a Range request. put.io serves `206 Partial Content`, so each retry
    // picks up where the previous one stopped until the file is complete.
    const MAX_ATTEMPTS: u32 = 20;
    let mut attempt = 0;
    loop {
        attempt += 1;
        ensure_not_removed(&app_data.state, &target.transfer_hash).await?;
        match fetch_attempt(target, tmp_path, app_data, counter, counted).await {
            Ok(()) => return Ok(()),
            Err(e) if e.is::<TransferRemoved>() => return Err(e),
            Err(e) if attempt < MAX_ATTEMPTS => {
                warn!(
                    "{}: download attempt {} failed ({}), resuming",
                    target, attempt, e
                );
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            Err(e) => bail!("download failed after {} attempts: {}", attempt, e),
        }
    }
}

/// The error a ranged download stops with when the server answers a Range
/// request with the whole file, so the caller falls back to one connection.
#[derive(Debug)]
struct NoRangeSupport;

impl std::fmt::Display for NoRangeSupport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "server does not support Range requests")
    }
}

impl std::error::Error for NoRangeSupport {}

/// Where a split download records which of its chunks are complete, one index
/// per line, so a restart only fetches the rest.
fn chunks_path(tmp_path: &str) -> String {
    format!("{tmp_path}.chunks")
}

fn read_done_chunks(tmp_path: &str, size: u64) -> HashSet<u64> {
    // Chunks only count if the partial file is still there at full length.
    let full = fs::metadata(tmp_path)
        .map(|m| m.len() == size)
        .unwrap_or(false);
    if !full {
        return HashSet::new();
    }
    fs::read_to_string(chunks_path(tmp_path))
        .map(|s| s.lines().filter_map(|l| l.trim().parse().ok()).collect())
        .unwrap_or_default()
}

/// Downloads `target` as ranges of `chunk` bytes over
/// `connections_per_file` parallel connections, each writing into its place
/// in a preallocated file. Finished chunks survive a restart.
async fn fetch_ranged(
    target: &DownloadTarget,
    tmp_path: &str,
    app_data: &AppData,
    counter: &AtomicU64,
    counted: &mut u64,
    chunk: u64,
) -> Result<()> {
    let size = target.size.context("ranged download needs a size")?;
    let n_chunks = size.div_ceil(chunk);
    let done = read_done_chunks(tmp_path, size);
    if done.is_empty() {
        let f = fs::File::create(tmp_path)?;
        f.set_len(size)?;
        let _ = fs::remove_file(chunks_path(tmp_path));
    }
    let already: u64 = done.iter().map(|i| chunk_len(*i, chunk, size)).sum();
    app_data.status.file_chunks(
        &target.transfer_hash,
        &target.to,
        done.len() as u64,
        n_chunks,
    );
    if already > 0 {
        counter.fetch_add(already, Ordering::Relaxed);
        *counted += already;
        info!(
            "{}: resuming, {} of {} chunks already done",
            target,
            done.len(),
            n_chunks
        );
    }

    let log = Mutex::new(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(chunks_path(tmp_path))?,
    );
    let counted_here = AtomicU64::new(0);
    let pending: Vec<u64> = (0..n_chunks).filter(|i| !done.contains(i)).collect();
    let results: Vec<Result<()>> = futures::stream::iter(pending)
        .map(|i| {
            let log = &log;
            let counted_here = &counted_here;
            async move {
                fetch_chunk(
                    target,
                    tmp_path,
                    app_data,
                    counter,
                    counted_here,
                    i,
                    chunk,
                    size,
                )
                .await?;
                app_data
                    .status
                    .file_chunk_done(&target.transfer_hash, &target.to);
                let mut f = log.lock().await;
                f.write_all(format!("{i}\n").as_bytes())?;
                Ok(())
            }
        })
        .buffer_unordered(app_data.config.connections_per_file)
        .collect()
        .await;
    *counted += counted_here.load(Ordering::Relaxed);
    for r in results {
        r?;
    }
    Ok(())
}

fn chunk_len(i: u64, chunk: u64, size: u64) -> u64 {
    let start = i * chunk;
    chunk.min(size.saturating_sub(start))
}

/// Fetches chunk `i` into its place, retrying from the chunk's start.
#[allow(clippy::too_many_arguments)]
async fn fetch_chunk(
    target: &DownloadTarget,
    tmp_path: &str,
    app_data: &AppData,
    counter: &AtomicU64,
    counted: &AtomicU64,
    i: u64,
    chunk: u64,
    size: u64,
) -> Result<()> {
    const MAX_ATTEMPTS: u32 = 10;
    let start = i * chunk;
    let end = start + chunk_len(i, chunk, size) - 1;
    let mut attempt = 0;
    loop {
        attempt += 1;
        ensure_not_removed(&app_data.state, &target.transfer_hash).await?;
        let mut written = 0u64;
        let r = fetch_chunk_attempt(
            target,
            tmp_path,
            app_data,
            start,
            end,
            &mut written,
            counter,
        )
        .await;
        match r {
            Ok(()) => {
                counted.fetch_add(written, Ordering::Relaxed);
                return Ok(());
            }
            Err(e) => {
                // Undo this attempt's bytes; the retry writes the chunk again.
                counter.fetch_sub(written, Ordering::Relaxed);
                if e.is::<TransferRemoved>() || e.is::<NoRangeSupport>() || attempt >= MAX_ATTEMPTS
                {
                    return Err(e);
                }
                warn!(
                    "{}: chunk {} attempt {} failed ({}), retrying",
                    target, i, attempt, e
                );
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

async fn fetch_chunk_attempt(
    target: &DownloadTarget,
    tmp_path: &str,
    app_data: &AppData,
    start: u64,
    end: u64,
    written: &mut u64,
    counter: &AtomicU64,
) -> Result<()> {
    let url = target.from.clone().context("No URL found")?;
    let req = app_data
        .http
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"));
    let response = match tokio::time::timeout(REQUEST_TIMEOUT, req.send()).await {
        Ok(r) => r?,
        Err(_) => bail!(
            "timed out after {:?} waiting for response headers",
            REQUEST_TIMEOUT
        ),
    };
    let status = response.status();
    if status == reqwest::StatusCode::OK {
        bail!(NoRangeSupport);
    }
    if status != reqwest::StatusCode::PARTIAL_CONTENT {
        bail!("HTTP {}", status);
    }
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(tmp_path)
        .await?;
    file.seek(std::io::SeekFrom::Start(start)).await?;
    let expected = end - start + 1;
    let mut stream = response.bytes_stream();
    let mut last_removed_check = Instant::now();
    loop {
        if last_removed_check.elapsed() >= REMOVED_CHECK_INTERVAL {
            ensure_not_removed(&app_data.state, &target.transfer_hash).await?;
            last_removed_check = Instant::now();
        }
        match tokio::time::timeout(STREAM_IDLE_TIMEOUT, stream.next()).await {
            Ok(Some(item)) => {
                let bytes = item?;
                if *written + bytes.len() as u64 > expected {
                    bail!("server sent more than the requested range");
                }
                if let Some(l) = &app_data.limiter {
                    l.acquire(bytes.len()).await;
                }
                file.write_all(&bytes).await?;
                let n = bytes.len() as u64;
                *written += n;
                counter.fetch_add(n, Ordering::Relaxed);
            }
            Ok(None) => break,
            Err(_) => bail!("stalled: no data received for {:?}", STREAM_IDLE_TIMEOUT),
        }
    }
    file.flush().await?;
    if *written != expected {
        bail!("range ended early: got {} of {} bytes", written, expected);
    }
    Ok(())
}

/// Checks a downloaded file against put.io's size and CRC32, when known.
async fn verify(path: &str, size: Option<u64>, crc32: Option<&str>) -> Result<()> {
    let len = tokio::fs::metadata(path).await?.len();
    if let Some(size) = size {
        if len != size {
            bail!("size is {} bytes, put.io says {}", len, size);
        }
    }
    let Some(expected) = crc32.and_then(|c| u32::from_str_radix(c.trim(), 16).ok()) else {
        return Ok(());
    };
    let path = path.to_string();
    let actual = tokio::task::spawn_blocking(move || -> Result<u32> {
        use std::io::Read;
        let mut f = fs::File::open(&path)?;
        let mut h = crc32fast::Hasher::new();
        let mut buf = vec![0u8; 1 << 20];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            h.update(&buf[..n]);
        }
        Ok(h.finalize())
    })
    .await??;
    if actual != expected {
        bail!("CRC32 is {:08x}, put.io says {:08x}", actual, expected);
    }
    Ok(())
}

/// Downloads `target` into `tmp_path`, resuming from whatever is already on disk
/// via a Range request. Returns Ok only when the stream finished cleanly; a
/// stall (no data for 60s) or a non-success status returns an error so the
/// caller can retry and resume.
async fn fetch_attempt(
    target: &DownloadTarget,
    tmp_path: &str,
    app_data: &AppData,
    counter: &AtomicU64,
    counted: &mut u64,
) -> Result<()> {
    let client = &app_data.http;
    let existing = tokio::fs::metadata(tmp_path)
        .await
        .map(|m| m.len())
        .unwrap_or(0);

    let url = target.from.clone().context("No URL found")?;
    let mut req = client.get(url);
    if existing > 0 {
        req = req.header(reqwest::header::RANGE, format!("bytes={}-", existing));
    }
    // Bound the request itself, not just the connect. put.io can accept the
    // connection and then stall before sending response headers; without this
    // timeout `send()` blocks forever, parking the download worker (and, via the
    // blocked done channel, every orchestration worker) until the whole process
    // stops pulling. On timeout we error so the retry loop can resume (issue #32).
    let response = match tokio::time::timeout(REQUEST_TIMEOUT, req.send()).await {
        Ok(r) => r?,
        Err(_) => bail!(
            "timed out after {:?} waiting for response headers from {}",
            REQUEST_TIMEOUT,
            target.from.as_deref().unwrap_or("<no url>")
        ),
    };
    let status = response.status();
    if !(status.is_success() || status == reqwest::StatusCode::PARTIAL_CONTENT) {
        bail!("HTTP {}", status);
    }

    // If the server honored the Range request (206), append to the partial file;
    // otherwise it returned the whole file (200), so start it over.
    let resumed = status == reqwest::StatusCode::PARTIAL_CONTENT && existing > 0;
    let mut tmp_file = if resumed {
        // Count the bytes already on disk exactly once (they aren't re-streamed).
        if *counted < existing {
            counter.fetch_add(existing - *counted, Ordering::Relaxed);
            *counted = existing;
        }
        tokio::fs::OpenOptions::new()
            .append(true)
            .open(tmp_path)
            .await?
    } else {
        // Starting over from scratch: the file is about to be truncated, so drop
        // whatever this file previously added to the counter before re-counting
        // the re-downloaded bytes below.
        if *counted > 0 {
            counter.fetch_sub(*counted, Ordering::Relaxed);
            *counted = 0;
        }
        tokio::fs::File::create(tmp_path).await?
    };

    let mut byte_stream = response.bytes_stream();
    let mut last_removed_check = Instant::now();
    loop {
        // Stop pulling a large file soon after the *arr removes its transfer,
        // rather than finishing a download nobody wants (#52).
        if last_removed_check.elapsed() >= REMOVED_CHECK_INTERVAL {
            ensure_not_removed(&app_data.state, &target.transfer_hash).await?;
            last_removed_check = Instant::now();
        }
        match tokio::time::timeout(STREAM_IDLE_TIMEOUT, byte_stream.next()).await {
            Ok(Some(item)) => {
                let chunk = item?;
                if let Some(l) = &app_data.limiter {
                    l.acquire(chunk.len()).await;
                }
                tokio::io::copy(&mut chunk.as_ref(), &mut tmp_file).await?;
                // Lock-free running total for progress reporting (issue #5).
                let n = chunk.len() as u64;
                counter.fetch_add(n, Ordering::Relaxed);
                *counted += n;
            }
            Ok(None) => break,
            Err(_) => bail!("stalled: no data received for {:?}", STREAM_IDLE_TIMEOUT),
        }
    }
    tmp_file.flush().await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct DownloadTargetMessage {
    pub download_target: DownloadTarget,
    pub tx: Sender<DownloadDoneStatus>,
}

#[derive(Debug, Clone)]
pub enum DownloadDoneStatus {
    Success,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::app_data_in;
    use std::path::PathBuf;

    fn temp_base(test: &str) -> PathBuf {
        let base = std::env::temp_dir().join(format!("putioarr-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        base
    }

    fn folder_target(to: &Path) -> DownloadTarget {
        DownloadTarget {
            from: None,
            to: to.to_string_lossy().into_owned(),
            target_type: TargetType::Directory,
            top_level: true,
            transfer_hash: "abcd".repeat(10),
            media_type: None,
            size: None,
            crc32: None,
        }
    }

    #[actix_rt::test]
    async fn folder_is_created_when_the_category_folder_does_not_exist_yet() {
        // Issue #51: <download_directory>/radarr didn't exist on the first grab.
        let base = temp_base("missing-category");
        let app_data = app_data_in(base.to_str().unwrap());
        let folder = base.join("radarr").join("Some.Movie.2024");

        download_target(&app_data, &folder_target(&folder))
            .await
            .unwrap();
        assert!(folder.is_dir());

        // Already there (e.g. a file target of the same transfer made it
        // first): still a success.
        download_target(&app_data, &folder_target(&folder))
            .await
            .unwrap();
        fs::remove_dir_all(&base).unwrap();
    }

    #[actix_rt::test]
    async fn targets_of_a_removed_transfer_are_skipped() {
        let base = temp_base("removed");
        let app_data = app_data_in(base.to_str().unwrap());
        let folder = base.join("radarr").join("Some.Movie.2024");
        let target = folder_target(&folder);
        app_data.state.mark_removed(&target.transfer_hash).await;

        let err = download_target(&app_data, &target).await.unwrap_err();
        assert!(err.is::<TransferRemoved>());
        assert!(!folder.exists());
        fs::remove_dir_all(&base).unwrap();
    }

    /// A tiny HTTP server for `body` that honours single Range requests
    /// unless `ignore_range`, and counts the requests it serves.
    async fn serve(
        body: Vec<u8>,
        ignore_range: bool,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;
        let body = Arc::new(body);
        let hits = Arc::new(AtomicUsize::new(0));
        let (b, h) = (body.clone(), hits.clone());
        let server = HttpServer::new(move || {
            let b = b.clone();
            let h = h.clone();
            App::new().default_service(web::to(move |req: HttpRequest| {
                let b = b.clone();
                let h = h.clone();
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    let range = req
                        .headers()
                        .get("range")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("bytes="))
                        .map(|v| v.to_string());
                    match range {
                        Some(r) if !ignore_range => {
                            let (a, z) = r.split_once('-').unwrap();
                            let a: usize = a.parse().unwrap();
                            let z: usize = if z.is_empty() {
                                b.len() - 1
                            } else {
                                z.parse().unwrap()
                            };
                            HttpResponse::PartialContent()
                                .insert_header((
                                    "content-range",
                                    format!("bytes {a}-{z}/{}", b.len()),
                                ))
                                .body(b[a..=z].to_vec())
                        }
                        _ => HttpResponse::Ok().body(b.as_ref().clone()),
                    }
                }
            }))
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let addr = server.addrs()[0];
        actix_rt::spawn(server.run());
        (format!("http://{addr}/file"), hits)
    }

    fn body(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    fn crc(b: &[u8]) -> String {
        format!("{:08x}", crc32fast::hash(b))
    }

    const SPLIT: &str =
        "connections_per_file = 3\nchunk_size_mb = 1\nchunked_download_threshold_mb = 1";

    fn file_target(url: &str, to: &Path, size: usize, crc32: Option<String>) -> DownloadTarget {
        DownloadTarget {
            from: Some(url.to_string()),
            to: to.to_string_lossy().into_owned(),
            target_type: TargetType::File,
            top_level: true,
            transfer_hash: "abcd".repeat(10),
            media_type: None,
            size: Some(size as u64),
            crc32,
        }
    }

    #[actix_rt::test]
    async fn large_file_is_fetched_in_parallel_ranges_and_verified() {
        let base = temp_base("ranged");
        let data = body(3 * 1024 * 1024 + 123);
        let (url, hits) = serve(data.clone(), false).await;
        let app_data = crate::test_support::app_data_full(base.to_str().unwrap(), SPLIT, "");
        let to = base.join("movie.mkv");
        let target = file_target(&url, &to, data.len(), Some(crc(&data)));
        download_target(&app_data, &target).await.unwrap();
        assert_eq!(fs::read(&to).unwrap(), data);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            4,
            "one request per 1 MiB chunk"
        );
        assert!(!Path::new(&chunks_path(&format!("{}.downloading", to.display()))).exists());
        let counter = app_data
            .state
            .local_byte_counter(&target.transfer_hash)
            .await;
        assert_eq!(counter.load(Ordering::Relaxed), data.len() as u64);
        fs::remove_dir_all(&base).unwrap();
    }

    #[actix_rt::test]
    async fn finished_chunks_are_not_fetched_again() {
        let base = temp_base("resume");
        let data = body(3 * 1024 * 1024);
        let (url, hits) = serve(data.clone(), false).await;
        let app_data = crate::test_support::app_data_full(base.to_str().unwrap(), SPLIT, "");
        let to = base.join("movie.mkv");
        let tmp = format!("{}.downloading", to.display());
        // A previous run finished chunk 1 before stopping.
        let mut partial = vec![0u8; data.len()];
        partial[1024 * 1024..2 * 1024 * 1024].copy_from_slice(&data[1024 * 1024..2 * 1024 * 1024]);
        fs::write(&tmp, &partial).unwrap();
        fs::write(chunks_path(&tmp), "1\n").unwrap();
        let target = file_target(&url, &to, data.len(), Some(crc(&data)));
        download_target(&app_data, &target).await.unwrap();
        assert_eq!(fs::read(&to).unwrap(), data);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        fs::remove_dir_all(&base).unwrap();
    }

    #[actix_rt::test]
    async fn server_without_range_support_falls_back_to_one_connection() {
        let base = temp_base("norange");
        let data = body(2 * 1024 * 1024 + 7);
        let (url, _) = serve(data.clone(), true).await;
        let app_data = crate::test_support::app_data_full(base.to_str().unwrap(), SPLIT, "");
        let to = base.join("movie.mkv");
        let target = file_target(&url, &to, data.len(), Some(crc(&data)));
        download_target(&app_data, &target).await.unwrap();
        assert_eq!(fs::read(&to).unwrap(), data);
        fs::remove_dir_all(&base).unwrap();
    }

    #[actix_rt::test]
    async fn crc_mismatch_downloads_again_then_fails() {
        let base = temp_base("badcrc");
        let data = body(10_000);
        let (url, hits) = serve(data.clone(), false).await;
        let app_data = app_data_in(base.to_str().unwrap());
        let to = base.join("movie.mkv");
        let target = file_target(&url, &to, data.len(), Some("deadbeef".to_string()));
        let err = download_target(&app_data, &target).await.unwrap_err();
        assert!(format!("{err:#}").contains("CRC32"), "{err:#}");
        assert_eq!(hits.load(Ordering::SeqCst), 2, "downloaded twice");
        assert!(!to.exists());
        assert!(!Path::new(&format!("{}.downloading", to.display())).exists());
        let counter = app_data
            .state
            .local_byte_counter(&target.transfer_hash)
            .await;
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        fs::remove_dir_all(&base).unwrap();
    }

    #[actix_rt::test]
    async fn small_file_uses_one_connection_and_passes_its_check() {
        let base = temp_base("small");
        let data = body(50_000);
        let (url, hits) = serve(data.clone(), false).await;
        let app_data = crate::test_support::app_data_full(base.to_str().unwrap(), SPLIT, "");
        let to = base.join("ep.mkv");
        let target = file_target(&url, &to, data.len(), Some(crc(&data)));
        download_target(&app_data, &target).await.unwrap();
        assert_eq!(fs::read(&to).unwrap(), data);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn create_dir_all_owned_reports_whether_it_created_the_folder() {
        let base = temp_base("create-owned");
        let dir = base.join("a").join("b");
        assert!(create_dir_all_owned(&dir, 1000).unwrap());
        assert!(dir.is_dir());
        assert!(!create_dir_all_owned(&dir, 1000).unwrap());
        fs::remove_dir_all(&base).unwrap();
    }
}
