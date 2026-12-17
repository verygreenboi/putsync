"""End-to-end test of putsync against the compose stack (mock put.io).

Checks that:
  * Sonarr and Radarr accept putsync as a Transmission download client;
  * an item stays "downloading" with a steadily rising bar until its files are
    on local disk, and the put.io leg fills only its share of the bar;
  * large files are pulled as parallel ranges and verified by CRC32, and a
    corrupted download is fetched again;
  * Sonarr/Radarr see the item as downloading, then completed;
  * the dashboard API and page follow along, with ten browsers on the live
    stream while the downloads run;
  * torrent-remove cleans up put.io and the local copy.
Writes a progress timeline to results/timeline.csv.
"""
import base64
import csv
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import zlib

RPC = "http://127.0.0.1:19091/transmission/rpc"
STATUS = "http://127.0.0.1:19091/api/v1/status"
EVENTS = "http://127.0.0.1:19091/api/v1/events"
PAGE = "http://127.0.0.1:19091/"
MOCK = "http://127.0.0.1:18080"
ARRS = {
    "sonarr": ("http://127.0.0.1:18989", "11111111111111111111111111111111", "tvCategory", "tv"),
    "radarr": ("http://127.0.0.1:17878", "22222222222222222222222222222222", "movieCategory", "movies"),
}
DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
RESULTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
AUTH = "Basic " + base64.b64encode(b"putsync:putsync").decode()

ITEMS = [
    ("tv", "Some.Show.S01E01.1080p.WEB.x264-GRP", "a" * 40),
    ("movies", "Some.Movie.2024.1080p.BluRay.x264-CORRUPT", "b" * 40),
]

failures = []


def check(cond, msg):
    print(("  ok   " if cond else "  FAIL ") + msg, flush=True)
    if not cond:
        failures.append(msg)


def http(url, data=None, headers=None, method=None):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, r.read()


session = [""]


def rpc(method, args):
    body = json.dumps({"method": method, "arguments": args}).encode()
    for _ in range(2):
        try:
            _, out = http(RPC, body, {"Authorization": AUTH, "X-Transmission-Session-Id": session[0],
                                       "Content-Type": "application/json"})
            return json.loads(out)
        except urllib.error.HTTPError as e:
            if e.code == 409:
                session[0] = e.headers.get("X-Transmission-Session-Id", "")
                continue
            raise
    raise RuntimeError("rpc handshake failed")


def arr(name, path, data=None, method=None):
    base, key, _, _ = ARRS[name]
    body = json.dumps(data).encode() if data is not None else None
    _, out = http(base + path, body, {"X-Api-Key": key, "Content-Type": "application/json"}, method)
    return json.loads(out) if out else None


def status():
    return json.loads(http(STATUS, headers={"Authorization": AUTH})[1])


class Watcher(threading.Thread):
    """One browser on the live stream: records the size of every message."""

    def __init__(self):
        super().__init__(daemon=True)
        self.sizes = {}
        self.first = None
        self.error = None
        self.stop = False

    def run(self):
        try:
            req = urllib.request.Request(EVENTS, headers={"Authorization": AUTH})
            with urllib.request.urlopen(req, timeout=30) as r:
                kind = None
                for raw in r:
                    if self.stop:
                        return
                    line = raw.decode().rstrip("\n")
                    if line.startswith("event: "):
                        kind = line[7:]
                        self.first = self.first or kind
                    elif line.startswith("data: "):
                        json.loads(line[6:])
                        self.sizes.setdefault(kind, []).append(len(line) - 6)
        except Exception as e:  # noqa: BLE001
            self.error = repr(e)


def setup_clients():
    print("1. Sonarr and Radarr accept putsync as a Transmission client")
    for name, (_, _, cat_field, cat) in ARRS.items():
        existing = [c for c in arr(name, "/api/v3/downloadclient") if c["name"] == "putsync"]
        schema = next(s for s in arr(name, "/api/v3/downloadclient/schema") if s["implementation"] == "Transmission")
        values = {"host": "putsync", "port": 9091, "urlBase": "/transmission/", "username": "putsync",
                  "password": "putsync", cat_field: cat}
        for f in schema["fields"]:
            if f["name"] in values:
                f["value"] = values[f["name"]]
        schema.update({"name": "putsync", "enable": True, "protocol": "torrent", "priority": 1})
        if existing:
            schema["id"] = existing[0]["id"]
        try:
            arr(name, "/api/v3/downloadclient/test", schema, "POST")
            check(True, f"{name}: connection test passed")
        except urllib.error.HTTPError as e:
            check(False, f"{name}: connection test failed: {e.read()[:300]}")
        if not existing:
            arr(name, "/api/v3/downloadclient?forceSave=true", schema, "POST")


def local_path(cat, name):
    return os.path.join(DATA, "downloads", cat, name, name + ".mkv")


def crc_of(path):
    c = 0
    with open(path, "rb") as f:
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            c = zlib.crc32(b, c)
    return "%08x" % (c & 0xffffffff)


def queue_view(name):
    flag = "includeUnknownSeriesItems" if name == "sonarr" else "includeUnknownMovieItems"
    q = arr(name, f"/api/v3/queue?pageSize=50&{flag}=true")
    return {r.get("downloadId", "").lower(): r for r in q.get("records", [])}


def main():
    os.makedirs(RESULTS, exist_ok=True)
    setup_clients()

    print("2. Add one release per *arr through the Transmission API")
    for cat, name, h in ITEMS:
        magnet = f"magnet:?xt=urn:btih:{h}&dn={name}"
        r = rpc("torrent-add", {"filename": magnet, "download-dir": f"/data/downloads/{cat}"})
        check(r.get("result") == "success", f"torrent-add {name}: {r.get('result')}")

    watchers = [Watcher() for _ in range(10)]
    for w in watchers:
        w.start()

    print("3. Watch progress until both are complete")
    rows = []
    state = {h: {"last": 0, "cloud_done_at": None, "done_at": None, "early": False, "backwards": False,
                 "status_ok": True, "arr_seen_downloading": False, "arr_seen_completed": False,
                 "stages": set(), "pct_gap": 0.0, "dash_seen": False}
             for _, _, h in ITEMS}
    t0 = time.time()
    while time.time() - t0 < 600:
        got = rpc("torrent-get", {"fields": ["id", "hashString", "name", "status", "totalSize", "leftUntilDone",
                                             "isFinished", "eta", "downloadDir", "errorString"]})
        torrents = {t["hashString"].lower(): t for t in got["arguments"]["torrents"] if t.get("hashString")}
        mock = json.loads(http(MOCK + "/_log")[1])
        mock_t = {t["hash"]: t for t in mock["transfers"]}
        queues = {}
        for n in ARRS:
            try:
                queues.update(queue_view(n))
            except Exception:
                pass
        try:
            dash = {t["hash"]: t for t in status()["transfers"]}
        except Exception:
            dash = {}
        for cat, name, h in ITEMS:
            t = torrents.get(h)
            if not t:
                continue
            size = t["totalSize"] or 1
            done = size - t["leftUntilDone"]
            pct = 100.0 * done / size
            s = state[h]
            cloud = mock_t.get(h, {}).get("status")
            on_disk = os.path.exists(local_path(cat, name))
            d = dash.get(h)
            if d:
                s["dash_seen"] = True
                s["stages"].add(d["stage"])
                if t["leftUntilDone"] > 0:
                    # The dashboard is read just after the RPC, so it may be
                    # ahead, but never behind what the *arr was told.
                    s["pct_gap"] = max(s["pct_gap"], pct - d["percent"])
            if done < s["last"]:
                s["backwards"] = True
            s["last"] = done
            if cloud == "COMPLETED" and s["cloud_done_at"] is None:
                s["cloud_done_at"] = (time.time() - t0, pct)
            if t["leftUntilDone"] == 0:
                if not on_disk:
                    s["early"] = True
                if s["done_at"] is None:
                    s["done_at"] = time.time() - t0
            elif t["status"] != 4 and cloud != "IN_QUEUE":
                s["status_ok"] = False
            q = queues.get(h)
            if q:
                if q.get("status") == "downloading":
                    s["arr_seen_downloading"] = True
                if q.get("status") == "completed" or q.get("trackedDownloadState") in ("importPending", "importBlocked", "imported", "failedPending"):
                    s["arr_seen_completed"] = True
            rows.append([round(time.time() - t0, 1), name, cloud, t["status"], round(pct, 1), t["eta"],
                         on_disk, q.get("status") if q else "", q.get("timeleft", "") if q else ""])
        line = " | ".join(f"{r[1][:14]} {r[2] or '-':11} {r[4]:5.1f}% eta {r[5]}" for r in rows[-len(ITEMS):])
        print(f"  t={time.time() - t0:5.0f}s {line}", flush=True)
        if all(state[h]["done_at"] for _, _, h in ITEMS):
            break
        time.sleep(2)

    # Sonarr and Radarr poll their download clients about once a minute; ask
    # for a refresh now and watch their queues until they see the finish.
    for n in ARRS:
        arr(n, "/api/v3/command", {"name": "RefreshMonitoredDownloads"}, "POST")
    for _ in range(30):
        time.sleep(3)
        queues = {}
        for n in ARRS:
            queues.update(queue_view(n))
        for cat, name, h in ITEMS:
            q = queues.get(h)
            if q and (q.get("status") == "completed" or q.get("trackedDownloadState") in
                      ("importPending", "importBlocked", "imported", "failedPending")):
                state[h]["arr_seen_completed"] = True
                state[h]["arr_final"] = f"{q.get('status')}/{q.get('trackedDownloadState')}"
        if all(state[h]["arr_seen_completed"] for _, _, h in ITEMS):
            break

    with open(os.path.join(RESULTS, "timeline.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["seconds", "release", "putio_status", "transmission_status", "percent_reported", "eta_s",
                    "file_on_disk", "arr_queue_status", "arr_timeleft"])
        w.writerows(rows)

    print("4. Results")
    mock = json.loads(http(MOCK + "/_log")[1])
    gets = [l for l in mock["log"] if l.startswith("GET ")]
    for cat, name, h in ITEMS:
        s = state[h]
        check(s["done_at"] is not None, f"{name}: completed (after {s['done_at'] and round(s['done_at'])} s)")
        check(not s["early"], f"{name}: never reported 100% before the file was on disk")
        check(not s["backwards"], f"{name}: progress never went backwards")
        check(s["status_ok"], f"{name}: reported as downloading (status 4) until done")
        if s["cloud_done_at"]:
            check(10 <= s["cloud_done_at"][1] <= 35,
                  f"{name}: put.io leg filled {s['cloud_done_at'][1]:.0f}% of the bar (time-weighted, not 50%)")
        path = local_path(cat, name)
        if os.path.exists(path):
            check(os.path.getsize(path) == 300 * 1024 * 1024, f"{name}: local file is 300 MiB")
            tr = next(t for t in mock["transfers"] if t["hash"] == h)
            files = json.loads(http(f"{MOCK}/v2/files/list?parent_id={tr['file_id']}")[1])["files"]
            video = next(f for f in files if f["file_type"] == "VIDEO")
            check(crc_of(path) == video["crc32"], f"{name}: CRC32 matches put.io ({video['crc32']})")
            ranged = [l for l in gets if l.startswith(f"GET {video['id']} ")]
            if "CORRUPT" in name:
                check(len(ranged) > 5, f"{name}: corrupted copy was fetched again ({len(ranged)} range requests)")
            else:
                check(len(ranged) == 5, f"{name}: pulled as 5 parallel ranges of 64 MiB ({len(ranged)} requests)")
        check(not os.path.exists(os.path.join(DATA, "downloads", cat, name, "sample")),
              f"{name}: sample folder skipped")
        check(s["arr_seen_downloading"], f"{name}: *arr queue showed it downloading")
        check(s["arr_seen_completed"], f"{name}: *arr queue showed it completed ({s.get('arr_final', '')})")

    print("5. The dashboard API")
    try:
        http(STATUS)
        check(False, "status without a login is refused")
    except urllib.error.HTTPError as e:
        check(e.code == 401 and "Basic" in e.headers.get("WWW-Authenticate", ""),
              f"status without a login is refused with a Basic challenge ({e.code})")
    snap = status()
    kinds = {}
    for e in snap["events"]:
        kinds.setdefault(e.get("hash"), set()).add(e["kind"])
    for cat, name, h in ITEMS:
        s = state[h]
        check(s["dash_seen"], f"{name}: listed on the dashboard")
        check({"on_putio", "syncing"} <= s["stages"] or {"queued", "syncing"} <= s["stages"],
              f"{name}: dashboard showed it on put.io, then syncing ({sorted(s['stages'])})")
        check(s["pct_gap"] <= 1, f"{name}: dashboard percent never behind the *arr's (max {s['pct_gap']:.1f} points)")
        k = kinds.get(h, set())
        check({"added", "sync_started", "crc_ok", "sync_done"} <= k, f"{name}: events recorded ({sorted(k)})")
        if "CORRUPT" in name:
            check("crc_mismatch" in k, f"{name}: CRC mismatch shown as an event")
    check(snap["health"]["putio"] and snap["health"]["putio"]["ok"], "put.io health is ok")
    check(snap["health"]["download_dir"]["free"] is not None, "download disk free space is known")
    check(len(snap["speeds"]["history"]["local"]) > 0, "speed history is sampled")
    check(os.path.exists(os.path.join(os.path.dirname(os.path.abspath(__file__)), "config", "putsync",
                                      "history.jsonl")), "history.jsonl written next to config.toml")

    for w in watchers:
        w.stop = True
    deltas = [n for w in watchers for n in w.sizes.get("delta", [])]
    check(all(w.error is None for w in watchers), f"ten live streams stayed open ({[w.error for w in watchers if w.error][:1]})")
    check(all(w.first == "status" for w in watchers), "each stream started with a full snapshot")
    check(len(deltas) >= 10 * 20, f"streams got a delta every 2 s ({len(deltas)} in all)")
    check(deltas and max(deltas) < 2048, f"deltas stay under 2 KB (largest {max(deltas or [0])} B, "
          f"median {sorted(deltas or [0])[len(deltas) // 2]} B)")
    check(sum(len(w.sizes.get("event", [])) for w in watchers) >= 10 * 8, "live events reached every stream")
    req = urllib.request.Request(PAGE, headers={"Authorization": AUTH, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req) as r:
        page = r.read()
        check(r.headers.get("Content-Encoding") == "gzip", "page is sent gzipped")
    html = zlib.decompress(page, 16 + zlib.MAX_WBITS).decode()
    check('"transfers":[' in html and "app.js" in html, f"page inlines the first snapshot ({len(page)} B on the wire)")

    print("6. torrent-remove cleans up put.io and the local copy")
    # Sonarr and Radarr name torrents by hash in torrent-remove.
    rpc("torrent-remove", {"ids": [ITEMS[0][2]], "delete-local-data": True})
    time.sleep(5)
    mock = json.loads(http(MOCK + "/_log")[1])
    check(any(l.startswith("remove ") or l.startswith("cancel ") for l in mock["log"]), "put.io transfer removed")
    check(not os.path.exists(os.path.join(DATA, "downloads", ITEMS[0][0], ITEMS[0][1])), "local copy deleted")

    print()
    print("PASSED" if not failures else f"FAILED: {len(failures)} check(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
