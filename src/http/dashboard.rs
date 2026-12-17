//! The dashboard's JSON API and the background tasks that feed it.
//!
//! `GET /api/v1/status` returns one [`Snapshot`]. It is built from data
//! already in memory (the latest put.io listing the producer fetched, the
//! byte counters, the event log), so it makes no call to put.io or an *arr.

use crate::{
    http::{handlers::split_progress, routes::validate_user},
    services::putio,
    status::{
        local_deltas, putio_finished, smooth, DiskHealth, Event, FileProgress, PutioHealth,
        SpeedSample, Stage, SPEED_STEP,
    },
    AppData,
};
use actix_web::{get, http::header, web, HttpRequest, HttpResponse};
use serde::Serialize;
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub version: &'static str,
    pub now: i64,
    pub health: Health,
    pub speeds: Speeds,
    pub transfers: Vec<TransferStatus>,
    /// Imports in the last 24 hours, newest first.
    pub recent: Vec<Event>,
    /// The latest events, newest first.
    pub events: Vec<Event>,
    pub settings: Settings,
}

#[derive(Debug, Serialize)]
pub struct Health {
    pub putio: Option<PutioHealth>,
    pub arrs: Vec<ArrHealth>,
    pub download_dir: DiskHealth,
}

#[derive(Debug, Serialize)]
pub struct ArrHealth {
    pub name: String,
    /// None until putsync has asked it something.
    pub ok: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct Speeds {
    pub cloud_bps: f64,
    pub local_bps: f64,
    pub history: History,
}

#[derive(Debug, Serialize)]
pub struct History {
    pub step_s: u64,
    /// Samples taken since start; the lists hold the last ones.
    pub total: u64,
    pub cloud: Vec<f64>,
    pub local: Vec<f64>,
}

#[derive(Debug, Serialize)]
pub struct Settings {
    pub connections_per_file: usize,
    pub chunk_size_mb: u64,
    pub max_download_mbps: Option<f64>,
    pub verify_downloads: bool,
}

#[derive(Debug, Serialize)]
pub struct TransferStatus {
    pub hash: String,
    pub name: String,
    pub category: Option<String>,
    pub stage: Stage,
    pub size: i64,
    /// Bytes put.io has, and bytes on local disk.
    pub cloud_done: i64,
    pub local_done: i64,
    /// The bar's share for the put.io leg; the local leg gets the rest.
    pub cloud_weight: f64,
    /// Same number the *arr shows.
    pub percent: f64,
    pub cloud_bps: Option<f64>,
    pub local_bps: Option<f64>,
    pub eta_s: Option<i64>,
    pub added_at: Option<i64>,
    pub error: Option<String>,
    pub files: Vec<FileProgress>,
}

/// Builds the dashboard's snapshot from what is in memory.
pub async fn snapshot(app_data: &AppData) -> Snapshot {
    let tracker = &app_data.status;
    let state = &app_data.state;
    let listing = tracker.listing();
    let w = state
        .speeds()
        .await
        .cloud_weight(app_data.config.cloud_progress_weight);

    let mut transfers = vec![];
    for t in &listing {
        let Some(hash) = t.hash.clone() else { continue };
        let managed = state.get_transfer(&hash).await;
        let tracked = tracker.stage_of(&hash);
        if managed.is_none() && tracked.is_none() && !app_data.config.download_unmanaged {
            continue;
        }
        let size = t.size.unwrap_or(0).max(0);
        let finished = putio_finished(t);
        let local_complete = state.is_local_complete(t.id).await;
        let cloud_done = if finished {
            size
        } else {
            t.downloaded.unwrap_or(0).clamp(0, size)
        };
        let stage = match &tracked {
            Some((s, _, _)) => *s,
            None if local_complete => Stage::AwaitingImport,
            None if finished => Stage::Syncing,
            None if t.status.eq_ignore_ascii_case("IN_QUEUE") => Stage::Queued,
            None => Stage::OnPutio,
        };
        // After a restart, a transfer found already imported has no local
        // state, but its files were synced: show it as complete.
        let local_complete = local_complete
            || matches!(
                stage,
                Stage::AwaitingImport | Stage::Imported | Stage::Seeding
            );
        let local_done = if local_complete {
            size
        } else {
            state
                .local_bytes_downloaded(&hash)
                .await
                .unwrap_or(0)
                .min(size as u64) as i64
        };
        let done = if local_complete {
            size
        } else {
            split_progress(size, w, cloud_done, local_done)
                .max(state.reported_done(&hash).await.unwrap_or(0))
        };
        let percent = if size > 0 {
            (done as f64 * 1000.0 / size as f64).round() / 10.0
        } else {
            0.0
        };
        let local_bps = match stage {
            Stage::Syncing => tracker.rate_of(&hash),
            _ => None,
        };
        let cloud_bps = (!finished)
            .then_some(t.down_speed)
            .flatten()
            .filter(|s| *s > 0)
            .map(|s| s as f64);
        let eta_s = match stage {
            Stage::Syncing => local_bps
                .filter(|r| *r >= 1.0)
                .map(|r| ((size - local_done).max(0) as f64 / r).ceil() as i64),
            Stage::OnPutio | Stage::Queued => t.estimated_time.filter(|e| *e >= 0),
            _ => None,
        };
        let name = match state.get_file_name(t.file_id.unwrap_or(-1)).await {
            Some(n) => n,
            None => t
                .name
                .clone()
                .or_else(|| tracked.as_ref().and_then(|x| x.1.clone()))
                .unwrap_or_else(|| hash.clone()),
        };
        let category = managed
            .map(|m| m.source_category)
            .or_else(|| tracked.and_then(|x| x.2));
        transfers.push(TransferStatus {
            files: tracker.files_of(&hash),
            added_at: tracker.added_at(&hash),
            hash,
            name,
            category,
            stage,
            size,
            cloud_done,
            local_done,
            cloud_weight: (w * 1000.0).round() / 1000.0,
            percent,
            cloud_bps,
            local_bps,
            eta_s,
            error: t.error_message.clone().filter(|m| !m.is_empty()),
        });
    }
    // Active work first, then by name.
    transfers.sort_by(|a, b| {
        stage_order(a.stage)
            .cmp(&stage_order(b.stage))
            .then_with(|| a.name.cmp(&b.name))
    });

    let (history, total) = tracker.speed_history();
    let last = history.last().copied().unwrap_or_default();
    let now = crate::status::now_unix();
    let events = tracker.recent_events(app_data.config.dashboard.history_events);
    let recent = events
        .iter()
        .filter(|e| e.kind == crate::status::EventKind::Imported && now - e.at < 24 * 3600)
        .take(20)
        .cloned()
        .collect();
    let arr_health = tracker.arr_health();
    let arrs = app_data
        .config
        .all_arrs()
        .into_iter()
        .map(|(name, _, _)| ArrHealth {
            ok: arr_health.get(&name).copied(),
            name,
        })
        .collect();

    Snapshot {
        version: crate::VERSION,
        now,
        health: Health {
            putio: tracker.putio_health(),
            arrs,
            download_dir: tracker.disk(),
        },
        speeds: Speeds {
            cloud_bps: last.cloud,
            local_bps: last.local,
            history: History {
                step_s: SPEED_STEP.as_secs(),
                total,
                cloud: history.iter().map(|s| s.cloud.round()).collect(),
                local: history.iter().map(|s| s.local.round()).collect(),
            },
        },
        transfers,
        recent,
        events: events.into_iter().take(50).collect(),
        settings: Settings {
            connections_per_file: app_data.config.connections_per_file,
            chunk_size_mb: app_data.config.chunk_size_mb,
            max_download_mbps: app_data.config.max_download_mbps,
            verify_downloads: app_data.config.verify_downloads,
        },
    }
}

fn stage_order(s: Stage) -> u8 {
    match s {
        Stage::Syncing => 0,
        Stage::OnPutio => 1,
        Stage::Queued => 2,
        Stage::Failed => 3,
        Stage::AwaitingImport => 4,
        Stage::Imported => 5,
        Stage::Seeding => 6,
    }
}

/// The answer to a dashboard request without valid credentials: 401 with a
/// Basic challenge, so a browser asks for the username and password.
pub(crate) fn unauthorized() -> HttpResponse {
    HttpResponse::Unauthorized()
        .insert_header((header::WWW_AUTHENTICATE, "Basic realm=\"putsync\""))
        .finish()
}

#[get("/api/v1/status")]
pub(crate) async fn status(req: HttpRequest, app_data: web::Data<AppData>) -> HttpResponse {
    if !app_data.config.dashboard.enabled {
        return HttpResponse::NotFound().finish();
    }
    if validate_user(req, &app_data).await.is_err() {
        return unauthorized();
    }
    HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(snapshot(&app_data).await)
}

/// Starts the dashboard's background tasks: the speed sampler and the health
/// check. Both are cheap: the sampler reads counters already in memory, and
/// the health check makes one put.io call and one statvfs a minute.
pub fn start(app_data: web::Data<AppData>) {
    if !app_data.config.dashboard.enabled {
        return;
    }
    let a = app_data.clone();
    actix_rt::spawn(async move { sample_speeds(a).await });
    actix_rt::spawn(async move { check_health(app_data).await });
}

async fn sample_speeds(app_data: web::Data<AppData>) {
    let mut prev = app_data.state.all_local_bytes().await;
    let mut prev_at = Instant::now();
    let mut rates: HashMap<String, f64> = HashMap::new();
    loop {
        tokio::time::sleep(SPEED_STEP).await;
        let now = app_data.state.all_local_bytes().await;
        let secs = prev_at.elapsed().as_secs_f64();
        prev_at = Instant::now();
        let deltas = local_deltas(&prev, &now, secs);
        let local: f64 = deltas.values().sum();
        rates = deltas
            .into_iter()
            .map(|(h, r)| {
                let old = rates.get(&h).copied();
                (h, smooth(old, r))
            })
            .collect();
        app_data.status.set_rates(rates.clone());
        prev = now;
        let cloud: f64 = app_data
            .status
            .listing()
            .iter()
            .filter(|t| !putio_finished(t))
            .filter_map(|t| t.down_speed)
            .filter(|s| *s > 0)
            .map(|s| s as f64)
            .sum();
        app_data.status.push_speed(SpeedSample { cloud, local });
    }
}

async fn check_health(app_data: web::Data<AppData>) {
    loop {
        let health = match putio::account_info(&app_data.config.putio.api_key).await {
            Ok(r) => {
                let disk = r.info.and_then(|i| i.disk);
                PutioHealth {
                    ok: true,
                    disk_free: disk.and_then(|d| d.avail).map(|v| v.max(0) as u64),
                    disk_size: disk.and_then(|d| d.size).map(|v| v.max(0) as u64),
                }
            }
            Err(e) => {
                log::debug!("dashboard: put.io account check failed: {e}");
                PutioHealth {
                    ok: false,
                    ..Default::default()
                }
            }
        };
        app_data.status.set_putio_health(health);
        let dir = app_data.config.download_directory.clone();
        let disk =
            tokio::task::spawn_blocking(move || nix::sys::statvfs::statvfs(dir.as_str())).await;
        match disk {
            // The statvfs field types differ between platforms.
            #[allow(clippy::unnecessary_cast)]
            Ok(Ok(s)) => {
                let frag = s.fragment_size() as u64;
                app_data.status.set_disk(
                    Some(s.blocks_available() as u64 * frag),
                    Some(s.blocks() as u64 * frag),
                );
            }
            _ => app_data.status.set_disk(None, None),
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::{EventKind, Stage};
    use crate::test_support::app_data_with;
    use actix_web::{test, App};
    use base64::Engine;

    fn listing(json: serde_json::Value) -> Vec<crate::services::putio::PutIOTransfer> {
        serde_json::from_value(json).unwrap()
    }

    fn basic(user: &str, pass: &str) -> String {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
        )
    }

    #[actix_web::test]
    async fn status_needs_the_rpc_login() {
        let app_data = app_data_with("/tmp/putsync-dash", "");
        let app = test::init_service(App::new().app_data(app_data).service(status)).await;
        let resp = test::call_service(
            &app,
            test::TestRequest::get().uri("/api/v1/status").to_request(),
        )
        .await;
        assert_eq!(resp.status(), 401);
        assert!(resp.headers().get("www-authenticate").is_some());
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/status")
                .insert_header(("authorization", basic("u", "wrong")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 401);
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/status")
                .insert_header(("authorization", basic("u", "p")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 200);
    }

    #[actix_web::test]
    async fn disabled_dashboard_is_not_found() {
        let app_data = crate::test_support::app_data_full(
            "/tmp/putsync-dash",
            "",
            "[dashboard]\nenabled = false",
        );
        let app = test::init_service(App::new().app_data(app_data).service(status)).await;
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/status")
                .insert_header(("authorization", basic("u", "p")))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 404);
    }

    #[actix_web::test]
    async fn snapshot_shows_both_legs_of_each_transfer() {
        let app_data = app_data_with("/tmp/putsync-dash", "");
        let s = &app_data.state;
        let st = &app_data.status;
        // One on put.io, half done; one put.io-done and syncing, 40% local.
        s.add_transfer("aaa".into(), "tv".into(), "/tmp/putsync-dash/tv".into())
            .await
            .ok();
        s.add_transfer(
            "bbb".into(),
            "movies".into(),
            "/tmp/putsync-dash/movies".into(),
        )
        .await
        .ok();
        st.added("aaa", "Show.S01E01", "tv");
        st.set_stage("bbb", "Movie.2024", Stage::Syncing);
        s.local_byte_counter("bbb")
            .await
            .fetch_add(400, std::sync::atomic::Ordering::Relaxed);
        st.observe_listing(&listing(serde_json::json!([
            {"id": 1, "hash": "aaa", "name": "Show.S01E01", "size": 1000, "downloaded": 500,
             "status": "DOWNLOADING", "userfile_exists": false, "down_speed": 5000, "estimated_time": 30},
            {"id": 2, "hash": "bbb", "name": "Movie.2024", "size": 1000, "downloaded": 1000,
             "status": "COMPLETED", "finished_at": "x", "userfile_exists": true, "file_id": 9},
            {"id": 3, "hash": "zzz", "name": "Not.Ours", "size": 10, "status": "DOWNLOADING",
             "userfile_exists": false}
        ])));
        let snap = snapshot(&app_data).await;
        assert_eq!(snap.transfers.len(), 2, "unmanaged transfers are left out");
        let syncing = &snap.transfers[0];
        assert_eq!(syncing.hash, "bbb");
        assert_eq!(syncing.stage, Stage::Syncing);
        assert_eq!((syncing.cloud_done, syncing.local_done), (1000, 400));
        // 0.2 put.io + 0.8 * 0.4 local = 52%
        assert_eq!(syncing.percent, 52.0);
        assert_eq!(syncing.category.as_deref(), Some("movies"));
        let on_putio = &snap.transfers[1];
        assert_eq!(on_putio.stage, Stage::OnPutio);
        assert_eq!(on_putio.percent, 10.0);
        assert_eq!(on_putio.cloud_bps, Some(5000.0));
        assert_eq!(on_putio.eta_s, Some(30));
        assert!(snap.events.iter().any(|e| e.kind == EventKind::Added));
    }

    #[actix_web::test]
    async fn a_seeding_transfer_found_after_a_restart_shows_100_percent() {
        let app_data = app_data_with("/tmp/putsync-dash-seed", "");
        // No local byte counter: putsync restarted after the import.
        app_data
            .status
            .set_stage("ccc", "Show.S02E01", Stage::Seeding);
        app_data.status.observe_listing(&listing(serde_json::json!([
            {"id": 4, "hash": "ccc", "name": "Show.S02E01", "size": 1000, "downloaded": 1000,
             "status": "SEEDING", "finished_at": "x", "userfile_exists": true, "file_id": 9}
        ])));
        let snap = snapshot(&app_data).await;
        let t = &snap.transfers[0];
        assert_eq!((t.stage, t.local_done, t.percent), (Stage::Seeding, 1000, 100.0));
    }

    #[actix_web::test]
    async fn recent_lists_only_imports() {
        let app_data = app_data_with("/tmp/putsync-dash", "");
        app_data
            .status
            .record(crate::status::Event::new(EventKind::Imported).name("A"));
        app_data
            .status
            .record(crate::status::Event::new(EventKind::Deleted).name("A"));
        let snap = snapshot(&app_data).await;
        assert_eq!(snap.recent.len(), 1);
        assert_eq!(snap.events.len(), 2);
    }
}
