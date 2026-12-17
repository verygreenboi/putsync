//! The dashboard page and its live stream.
//!
//! The page is three static files built into the binary. `GET /` sends the
//! HTML with the first snapshot inlined, so it shows data before any request
//! of its own. `GET /api/v1/events` is a Server-Sent Events stream: a full
//! snapshot first, then every two seconds only what changed, plus each event
//! as it happens. Snapshots are built only while a browser is connected.

use crate::{
    http::{
        dashboard::{snapshot, unauthorized},
        routes::validate_user,
    },
    AppData,
};
use actix_web::{
    get,
    http::header,
    web::{self, Bytes},
    HttpRequest, HttpResponse,
};
use futures::future::{select, Either};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::io::Write;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::broadcast;

const INDEX: &str = include_str!("../../web/index.html");
const CSS: &str = include_str!("../../web/app.css");
const JS: &str = include_str!("../../web/app.js");
const SNAPSHOT_MARK: &str = "<!--SNAPSHOT-->";

/// How often a connected page gets an update.
const TICK: Duration = Duration::from_secs(2);

async fn allowed(req: HttpRequest, app_data: &web::Data<AppData>) -> Option<HttpResponse> {
    if !app_data.config.dashboard.enabled {
        return Some(HttpResponse::NotFound().finish());
    }
    if validate_user(req, app_data).await.is_err() {
        return Some(unauthorized());
    }
    None
}

/// JSON that is safe inside a `<script>` element: no `</script>` or `<!--`
/// can end it early.
fn script_safe(json: &str) -> String {
    json.replace('<', "\\u003c")
}

#[get("/")]
pub(crate) async fn index(req: HttpRequest, app_data: web::Data<AppData>) -> HttpResponse {
    if let Some(r) = allowed(req.clone(), &app_data).await {
        return r;
    }
    let snap = serde_json::to_string(&snapshot(&app_data).await).unwrap_or_else(|_| "null".into());
    let html = INDEX.replacen(SNAPSHOT_MARK, &script_safe(&snap), 1);
    let mut resp = HttpResponse::Ok();
    resp.insert_header((header::VARY, "Accept-Encoding"));
    let body = if accepts_gzip(&req) {
        resp.insert_header((header::CONTENT_ENCODING, "gzip"));
        gzip(html.as_bytes())
    } else {
        html.into_bytes()
    };
    resp.content_type("text/html; charset=utf-8")
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .insert_header(("X-Content-Type-Options", "nosniff"))
        .insert_header(("Referrer-Policy", "no-referrer"))
        .insert_header((
            header::CONTENT_SECURITY_POLICY,
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
             connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
        ))
        .body(body)
}

fn gzip(body: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    // Writing to a Vec cannot fail.
    let _ = enc.write_all(body);
    enc.finish().unwrap_or_default()
}

fn accepts_gzip(req: &HttpRequest) -> bool {
    req.headers()
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|e| e.split(';').next().is_some_and(|e| e.trim() == "gzip"))
        })
}

/// A static file, kept with its gzip copy and ETag once first asked for.
struct Asset {
    body: &'static str,
    gz: Vec<u8>,
    etag: String,
}

impl Asset {
    fn new(body: &'static str) -> Self {
        Asset {
            body,
            gz: gzip(body.as_bytes()),
            etag: format!("\"{:08x}\"", crc32fast::hash(body.as_bytes())),
        }
    }
}

static CSS_ASSET: OnceLock<Asset> = OnceLock::new();
static JS_ASSET: OnceLock<Asset> = OnceLock::new();

/// Serve a static file with a strong ETag from its content, so a browser
/// revalidates it with a tiny request and gets 304 until putsync changes.
fn asset(req: &HttpRequest, a: &Asset, content_type: &str) -> HttpResponse {
    let matches = req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|t| t.trim() == a.etag));
    let mut resp = if matches {
        HttpResponse::NotModified()
    } else {
        HttpResponse::Ok()
    };
    resp.insert_header((header::ETAG, a.etag.clone()))
        .insert_header((header::CACHE_CONTROL, "no-cache"))
        .insert_header((header::VARY, "Accept-Encoding"))
        .insert_header(("X-Content-Type-Options", "nosniff"));
    if matches {
        return resp.finish();
    }
    resp.content_type(content_type);
    if accepts_gzip(req) {
        resp.insert_header((header::CONTENT_ENCODING, "gzip"))
            .body(a.gz.clone())
    } else {
        resp.body(a.body)
    }
}

#[get("/app.css")]
pub(crate) async fn css(req: HttpRequest, app_data: web::Data<AppData>) -> HttpResponse {
    if let Some(r) = allowed(req.clone(), &app_data).await {
        return r;
    }
    asset(
        &req,
        CSS_ASSET.get_or_init(|| Asset::new(CSS)),
        "text/css; charset=utf-8",
    )
}

#[get("/app.js")]
pub(crate) async fn js(req: HttpRequest, app_data: web::Data<AppData>) -> HttpResponse {
    if let Some(r) = allowed(req.clone(), &app_data).await {
        return r;
    }
    asset(
        &req,
        JS_ASSET.get_or_init(|| Asset::new(JS)),
        "text/javascript; charset=utf-8",
    )
}

/// What a stream sends next.
enum Wake {
    Tick,
    Event(crate::status::Event),
    /// Fell behind the event channel: send a full snapshot again.
    Lagged,
}

struct Stream {
    app_data: web::Data<AppData>,
    events: broadcast::Receiver<crate::status::Event>,
    last: Option<Value>,
}

fn sse(event: &str, data: &Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {data}\n\n"))
}

#[get("/api/v1/events")]
pub(crate) async fn events(req: HttpRequest, app_data: web::Data<AppData>) -> HttpResponse {
    if let Some(r) = allowed(req, &app_data).await {
        return r;
    }
    let state = Stream {
        events: app_data.status.subscribe(),
        app_data,
        last: None,
    };
    let body = futures::stream::unfold(state, |mut s| async move {
        let wake = if s.last.is_none() {
            Wake::Tick
        } else {
            let tick = Box::pin(tokio::time::sleep(TICK));
            let recv = Box::pin(s.events.recv());
            match select(tick, recv).await {
                Either::Left(_) => Wake::Tick,
                Either::Right((Ok(e), _)) => Wake::Event(e),
                Either::Right((Err(broadcast::error::RecvError::Lagged(_)), _)) => Wake::Lagged,
                Either::Right((Err(broadcast::error::RecvError::Closed), _)) => return None,
            }
        };
        let chunk = match wake {
            Wake::Event(e) => sse("event", &serde_json::to_value(e).unwrap_or(Value::Null)),
            w @ (Wake::Lagged | Wake::Tick) => {
                let next = serde_json::to_value(snapshot(&s.app_data).await).unwrap_or(Value::Null);
                let chunk = match &s.last {
                    Some(prev) if matches!(w, Wake::Tick) => sse("delta", &delta(prev, &next)),
                    _ => sse("status", &next),
                };
                s.last = Some(next);
                chunk
            }
        };
        Some((Ok::<_, actix_web::Error>(chunk), s))
    });
    HttpResponse::Ok()
        .content_type("text/event-stream")
        .insert_header((header::CACHE_CONTROL, "no-store"))
        // Ask reverse proxies such as nginx not to buffer the stream.
        .insert_header(("X-Accel-Buffering", "no"))
        .streaming(body)
}

/// What changed from one snapshot to the next: `now` always; `version`,
/// `health` and `settings` only when they changed (`events` and `recent` are
/// not resent: the page adds each live event itself); `transfers` as the changed ones (`upsert`),
/// the hashes gone (`remove`) and the new order when it changed; speeds as
/// the current values plus the samples taken since (`append`).
pub fn delta(prev: &Value, next: &Value) -> Value {
    let mut out = Map::new();
    out.insert("now".into(), next["now"].clone());
    for key in ["version", "health", "settings"] {
        if prev[key] != next[key] {
            out.insert(key.into(), next[key].clone());
        }
    }

    let empty = vec![];
    let old: HashMap<&str, &Value> = prev["transfers"]
        .as_array()
        .unwrap_or(&empty)
        .iter()
        .filter_map(|t| Some((t["hash"].as_str()?, t)))
        .collect();
    let new = next["transfers"].as_array().unwrap_or(&empty);
    let upsert: Vec<&Value> = new
        .iter()
        .filter(|t| {
            t["hash"]
                .as_str()
                .is_none_or(|h| old.get(h).is_none_or(|o| *o != *t))
        })
        .collect();
    let new_hashes: Vec<&str> = new.iter().filter_map(|t| t["hash"].as_str()).collect();
    let remove: Vec<&str> = old
        .keys()
        .filter(|h| !new_hashes.contains(h))
        .copied()
        .collect();
    let old_order: Vec<&str> = prev["transfers"]
        .as_array()
        .unwrap_or(&empty)
        .iter()
        .filter_map(|t| t["hash"].as_str())
        .collect();
    if !upsert.is_empty() || !remove.is_empty() || old_order != new_hashes {
        let mut t = Map::new();
        if !upsert.is_empty() {
            t.insert("upsert".into(), json!(upsert));
        }
        if !remove.is_empty() {
            t.insert("remove".into(), json!(remove));
        }
        if old_order != new_hashes {
            t.insert("order".into(), json!(new_hashes));
        }
        out.insert("transfers".into(), Value::Object(t));
    }

    let ps = &prev["speeds"];
    let ns = &next["speeds"];
    let mut speeds = Map::new();
    if ps["cloud_bps"] != ns["cloud_bps"] || ps["local_bps"] != ns["local_bps"] {
        speeds.insert("cloud_bps".into(), ns["cloud_bps"].clone());
        speeds.insert("local_bps".into(), ns["local_bps"].clone());
    }
    let total = |v: &Value| v["history"]["total"].as_u64().unwrap_or(0);
    let (pt, nt) = (total(ps), total(ns));
    if nt < pt {
        speeds.insert("history".into(), ns["history"].clone());
    } else if nt > pt {
        let n = (nt - pt) as usize;
        let tail = |key: &str| -> Value {
            let v = ns["history"][key].as_array().cloned().unwrap_or_default();
            json!(v[v.len().saturating_sub(n)..])
        };
        speeds.insert(
            "append".into(),
            json!({"cloud": tail("cloud"), "local": tail("local"), "total": nt}),
        );
    }
    if !speeds.is_empty() {
        out.insert("speeds".into(), Value::Object(speeds));
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::app_data_with;
    use actix_web::{test as atest, App};
    use base64::Engine;

    fn auth() -> (&'static str, String) {
        (
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode("u:p")
            ),
        )
    }

    fn snap(transfers: Value, total: u64, local: Vec<f64>) -> Value {
        json!({
            "version": "1", "now": total, "health": {}, "recent": [], "events": [], "settings": {},
            "transfers": transfers,
            "speeds": {"cloud_bps": 0.0, "local_bps": local.last().copied().unwrap_or(0.0),
                       "history": {"step_s": 5, "total": total, "cloud": vec![0.0; local.len()], "local": local}},
        })
    }

    #[test]
    fn delta_sends_only_what_changed() {
        let a = json!({"hash": "a", "percent": 10.0});
        let b = json!({"hash": "b", "percent": 50.0});
        let prev = snap(json!([a, b]), 2, vec![1.0, 2.0]);
        let next = snap(
            json!([{"hash": "a", "percent": 12.0}, b]),
            3,
            vec![1.0, 2.0, 3.0],
        );
        let d = delta(&prev, &next);
        assert_eq!(
            d["transfers"]["upsert"],
            json!([{"hash": "a", "percent": 12.0}])
        );
        assert!(d["transfers"].get("remove").is_none());
        assert!(d["transfers"].get("order").is_none());
        assert_eq!(d["speeds"]["append"]["local"], json!([3.0]));
        assert!(d.get("health").is_none());
        assert!(d.get("events").is_none());
    }

    #[test]
    fn delta_of_an_unchanged_snapshot_is_tiny() {
        let prev = snap(json!([{"hash": "a", "percent": 10.0}]), 2, vec![1.0, 2.0]);
        let d = delta(&prev, &prev);
        assert_eq!(d, json!({"now": 2}));
    }

    #[test]
    fn delta_reports_removed_and_reordered_transfers() {
        let prev = snap(
            json!([{"hash": "a"}, {"hash": "b"}, {"hash": "c"}]),
            1,
            vec![],
        );
        let next = snap(json!([{"hash": "c"}, {"hash": "a"}]), 1, vec![]);
        let d = delta(&prev, &next);
        assert_eq!(d["transfers"]["remove"], json!(["b"]));
        assert_eq!(d["transfers"]["order"], json!(["c", "a"]));
        assert!(d["transfers"].get("upsert").is_none());
    }

    #[test]
    fn inlined_json_cannot_end_the_script() {
        let s = script_safe(r#"{"name":"</script><script>alert(1)</script>"}"#);
        assert!(!s.contains("</"));
        assert!(!s.contains('<'));
    }

    #[actix_web::test]
    async fn page_needs_the_login_and_inlines_a_snapshot() {
        let app_data = app_data_with("/tmp/putsync-web", "");
        let app = atest::init_service(App::new().app_data(app_data).service(index)).await;
        let resp = atest::call_service(&app, atest::TestRequest::get().uri("/").to_request()).await;
        assert_eq!(resp.status(), 401);
        let resp = atest::call_service(
            &app,
            atest::TestRequest::get()
                .uri("/")
                .insert_header(auth())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 200);
        assert!(resp.headers().get("content-security-policy").is_some());
        let body = String::from_utf8(atest::read_body(resp).await.to_vec()).unwrap();
        assert!(!body.contains(SNAPSHOT_MARK));
        assert!(body.contains("\"transfers\":[]"));
    }

    #[actix_web::test]
    async fn assets_revalidate_with_their_etag() {
        let app_data = app_data_with("/tmp/putsync-web", "");
        let app = atest::init_service(App::new().app_data(app_data).service(js)).await;
        let resp = atest::call_service(
            &app,
            atest::TestRequest::get()
                .uri("/app.js")
                .insert_header(auth())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 200);
        let etag = resp
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let resp = atest::call_service(
            &app,
            atest::TestRequest::get()
                .uri("/app.js")
                .insert_header(auth())
                .insert_header(("if-none-match", etag))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 304);
    }

    #[actix_web::test]
    async fn page_and_assets_are_sent_gzipped_when_asked() {
        use std::io::Read;
        let app_data = app_data_with("/tmp/putsync-web", "");
        let app = atest::init_service(
            App::new()
                .app_data(app_data)
                .service(index)
                .service(css)
                .service(js),
        )
        .await;
        let mut wire = 0;
        for (uri, raw) in [("/", INDEX), ("/app.css", CSS), ("/app.js", JS)] {
            let resp = atest::call_service(
                &app,
                atest::TestRequest::get()
                    .uri(uri)
                    .insert_header(auth())
                    .insert_header(("accept-encoding", "br, gzip;q=0.9"))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.headers().get("content-encoding").unwrap(), "gzip");
            let body = atest::read_body(resp).await;
            wire += body.len();
            let mut out = String::new();
            flate2::read::GzDecoder::new(&body[..])
                .read_to_string(&mut out)
                .unwrap();
            if uri != "/" {
                assert_eq!(out, raw);
            } else {
                assert!(out.contains("<script src=\"app.js\">"));
            }
        }
        // The whole page, with an empty snapshot, stays well under 30 KB.
        assert!(wire < 20_000, "page is {wire} bytes on the wire");
    }

    #[actix_web::test]
    async fn the_stream_starts_with_a_full_snapshot() {
        let app_data = app_data_with("/tmp/putsync-web", "");
        let app = atest::init_service(App::new().app_data(app_data).service(events)).await;
        let resp = atest::call_service(
            &app,
            atest::TestRequest::get()
                .uri("/api/v1/events")
                .insert_header(auth())
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "text/event-stream"
        );
        let mut body = resp.into_body();
        let first = futures::future::poll_fn(|cx| {
            actix_web::body::MessageBody::poll_next(std::pin::Pin::new(&mut body), cx)
        })
        .await
        .unwrap()
        .unwrap();
        let text = String::from_utf8(first.to_vec()).unwrap();
        assert!(text.starts_with("event: status\ndata: {"), "{text}");
    }

    #[actix_web::test]
    async fn a_snapshot_of_fifty_transfers_is_quick() {
        let app_data = app_data_with("/tmp/putsync-web", "");
        let mut listing = vec![];
        for i in 0..50 {
            let hash = format!("{i:040x}");
            app_data
                .state
                .add_transfer(hash.clone(), "tv".into(), "/tmp/putsync-web/tv".into())
                .await
                .ok();
            app_data.status.set_stage(
                &hash,
                &format!("Show.S01E{i:02}"),
                crate::status::Stage::Syncing,
            );
            listing.push(
                json!({"id": i, "hash": hash, "name": format!("Show.S01E{i:02}"),
                "size": 2_000_000_000i64, "downloaded": 2_000_000_000i64, "status": "COMPLETED",
                "finished_at": "x", "userfile_exists": true}),
            );
        }
        app_data
            .status
            .observe_listing(&serde_json::from_value::<Vec<_>>(json!(listing)).unwrap());
        let start = std::time::Instant::now();
        let runs = 20;
        for _ in 0..runs {
            let s = snapshot(&app_data).await;
            assert_eq!(s.transfers.len(), 50);
        }
        let each = start.elapsed() / runs;
        // Debug build; a release build is several times faster.
        assert!(each < Duration::from_millis(20), "{each:?} per snapshot");
        eprintln!("snapshot of 50 transfers: {each:?}");
    }
}
