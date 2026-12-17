"""A small stand-in for the put.io API, for testing putsync end to end.

Transfers added through it "download" on put.io for CLOUD_SECS seconds, then
expose one video file (plus a sample folder) whose bytes are served with Range
support, throttled to PER_CONN_MBPS per connection like a slow home line.
A release whose name contains CORRUPT gets one flipped byte the first time its
start is served, to exercise CRC32 checking.
"""
import hashlib
import json
import os
import re
import threading
import time
import urllib.parse
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CLOUD_SECS = float(os.environ.get("CLOUD_SECS", "20"))
QUEUE_SECS = float(os.environ.get("QUEUE_SECS", "3"))
FILE_MB = int(os.environ.get("FILE_MB", "300"))
PER_CONN_MBPS = float(os.environ.get("PER_CONN_MBPS", "40"))
PUBLIC = os.environ.get("PUBLIC_URL", "http://mock-putio:8080")

lock = threading.Lock()
next_id = [100]
transfers = {}   # id -> dict
files = {}       # id -> dict (folder or file)
contents = {}    # file id -> bytes
config_store = {}
served = {}      # file id -> start already served (for CORRUPT releases)
log = []


def new_id():
    with lock:
        next_id[0] += 1
        return next_id[0]


def bdecode_info_hash(data):
    """Info hash of a .torrent: SHA-1 of the bencoded info dict."""
    def parse(i):
        c = data[i:i + 1]
        if c == b"i":
            j = data.index(b"e", i)
            return j + 1
        if c in (b"l", b"d"):
            i += 1
            while data[i:i + 1] != b"e":
                i = parse(i)
            return i + 1
        colon = data.index(b":", i)
        n = int(data[i:colon])
        return colon + 1 + n

    i = 1  # skip top-level 'd'
    while data[i:i + 1] != b"e":
        colon = data.index(b":", i)
        n = int(data[i:colon])
        key = data[colon + 1:colon + 1 + n]
        vstart = colon + 1 + n
        vend = parse(vstart)
        if key == b"info":
            return hashlib.sha1(data[vstart:vend]).hexdigest(), data[vstart:vend]
        i = vend
    raise ValueError("no info dict")


def torrent_name(info):
    m = re.search(rb"4:name(\d+):", info)
    if not m:
        return "Unknown"
    n = int(m.group(1))
    start = m.end()
    return info[start:start + n].decode("utf-8", "replace")


def make_transfer(hash_, name):
    tid = new_id()
    t = {
        "id": tid, "hash": hash_.lower(), "name": name, "size": FILE_MB * 1024 * 1024,
        "downloaded": 0, "status": "IN_QUEUE", "started_at": None, "finished_at": None,
        "estimated_time": None, "error_message": None, "file_id": None,
        "userfile_exists": False, "seconds_seeding": None, "down_speed": 0,
        "_created": time.time(),
    }
    transfers[tid] = t
    log.append(f"add {name} {hash_}")
    return t


def finish_files(t):
    folder_id = new_id()
    video_id = new_id()
    sample_dir = new_id()
    sample_id = new_id()
    size = FILE_MB * 1024 * 1024
    seed = hashlib.sha256(t["hash"].encode()).digest()
    block = (seed * (1024 * 1024 // len(seed)))
    body = bytearray()
    for i in range(FILE_MB):
        body += bytes([(b + i) % 256 for b in block[:64]]) * (1024 * 1024 // 64)
    body = bytes(body)
    contents[video_id] = body
    crc = "%08x" % (zlib.crc32(body) & 0xffffffff)
    files[folder_id] = {"id": folder_id, "name": t["name"], "file_type": "FOLDER",
                        "content_type": "application/x-directory", "size": size,
                        "parent_id": 0, "crc32": None}
    files[video_id] = {"id": video_id, "name": t["name"] + ".mkv", "file_type": "VIDEO",
                       "content_type": "video/x-matroska", "size": size,
                       "parent_id": folder_id, "crc32": crc}
    files[sample_dir] = {"id": sample_dir, "name": "sample", "file_type": "FOLDER",
                         "content_type": "application/x-directory", "size": 10,
                         "parent_id": folder_id, "crc32": None}
    files[sample_id] = {"id": sample_id, "name": "sample.mkv", "file_type": "VIDEO",
                        "content_type": "video/x-matroska", "size": 10,
                        "parent_id": sample_dir, "crc32": None}
    contents[sample_id] = b"0123456789"
    t["file_id"] = folder_id
    t["userfile_exists"] = True


tick_lock = threading.Lock()


def tick(t):
    # Two requests can list the same transfer at once; without the lock both
    # build its files and the second set replaces the one being downloaded.
    with tick_lock:
        _tick(t)


def _tick(t):
    now = time.time()
    age = now - t["_created"]
    size = t["size"]
    if t["status"] in ("COMPLETED", "SEEDING", "ERROR"):
        return
    if age < QUEUE_SECS:
        t["status"] = "IN_QUEUE"
        return
    if t["started_at"] is None:
        t["started_at"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    frac = min((age - QUEUE_SECS) / CLOUD_SECS, 1.0)
    if frac < 1.0:
        t["status"] = "DOWNLOADING"
        t["downloaded"] = int(size * frac)
        t["down_speed"] = int(size / CLOUD_SECS)
        t["estimated_time"] = int(CLOUD_SECS * (1 - frac)) + 1
        t["percent_done"] = int(frac * 100)
    else:
        finish_files(t)
        t["status"] = "COMPLETED"
        t["downloaded"] = size
        t["down_speed"] = 0
        t["estimated_time"] = 0
        t["percent_done"] = 100
        t["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())


def public(t):
    tick(t)
    return {k: v for k, v in t.items() if not k.startswith("_")}


def public_file(f):
    return {k: v for k, v in f.items() if k != "parent_id"}


def parse_form(handler):
    """Fields of a multipart/form-data or urlencoded body."""
    length = int(handler.headers.get("content-length", 0))
    raw = handler.rfile.read(length)
    ctype = handler.headers.get("content-type", "")
    fields = {}
    if "multipart/form-data" in ctype:
        boundary = ctype.split("boundary=")[1].strip().strip('"').encode()
        for part in raw.split(b"--" + boundary):
            if b"\r\n\r\n" not in part:
                continue
            head, _, body = part.partition(b"\r\n\r\n")
            body = body.rstrip(b"\r\n")
            m = re.search(rb'name="([^"]+)"', head)
            if m:
                fields[m.group(1).decode()] = body
    else:
        for k, v in urllib.parse.parse_qs(raw.decode()).items():
            fields[k] = v[0].encode()
    return fields


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def send_json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        p = u.path
        if p == "/v2/account/info":
            return self.send_json({"info": {"username": "mock", "disk": {"avail": 10**12}}, "status": "OK"})
        if p == "/v2/transfers/list":
            return self.send_json({"transfers": [public(t) for t in list(transfers.values())], "status": "OK"})
        m = re.fullmatch(r"/v2/transfers/(\d+)", p)
        if m:
            t = transfers.get(int(m.group(1)))
            return self.send_json({"transfer": public(t)} if t else {"error": "not found"}, 200 if t else 404)
        if p == "/v2/files/list":
            pid = int(q.get("parent_id", ["0"])[0])
            parent = files.get(pid)
            if parent is None:
                return self.send_json({"error": "not found"}, 404)
            children = [public_file(f) for f in files.values() if f["parent_id"] == pid]
            return self.send_json({"files": children, "parent": public_file(parent), "status": "OK"})
        m = re.fullmatch(r"/v2/files/(\d+)/url", p)
        if m:
            return self.send_json({"url": f"{PUBLIC}/download/{m.group(1)}", "status": "OK"})
        m = re.fullmatch(r"/v2/config/(.+)", p)
        if m:
            return self.send_json({"value": config_store.get(m.group(1)), "status": "OK"})
        m = re.fullmatch(r"/download/(\d+)", p)
        if m:
            return self.download(int(m.group(1)))
        if p == "/_log":
            return self.send_json({"log": log, "transfers": [public(t) for t in transfers.values()]})
        self.send_json({"error": "no route " + p}, 404)

    def download(self, fid):
        body = contents.get(fid)
        if body is None:
            return self.send_json({"error": "no file"}, 404)
        rng = self.headers.get("range")
        start, end = 0, len(body) - 1
        code = 200
        if rng:
            m = re.fullmatch(r"bytes=(\d+)-(\d*)", rng.strip())
            start = int(m.group(1))
            end = int(m.group(2)) if m.group(2) else len(body) - 1
            code = 206
        with lock:
            # Corrupt the first request for the start of the file, whatever
            # order parallel ranges arrive in.
            corrupt = ("CORRUPT" in files.get(fid, {}).get("name", "") and start == 0
                       and not served.get(fid))
            if start == 0:
                served[fid] = True
        log.append(f"GET {fid} {start}-{end}")
        self.send_response(code)
        self.send_header("content-length", str(end - start + 1))
        self.send_header("accept-ranges", "bytes")
        if code == 206:
            self.send_header("content-range", f"bytes {start}-{end}/{len(body)}")
        self.end_headers()
        rate = PER_CONN_MBPS * 1_000_000 / 8
        piece = 64 * 1024
        pos = start
        t0 = time.time()
        sent = 0
        try:
            while pos <= end:
                chunk = body[pos:min(pos + piece, end + 1)]
                if corrupt and pos == start:
                    chunk = bytes([chunk[0] ^ 0xff]) + chunk[1:]
                self.wfile.write(chunk)
                pos += len(chunk)
                sent += len(chunk)
                ahead = sent / rate - (time.time() - t0)
                if ahead > 0:
                    time.sleep(ahead)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_PUT(self):
        m = re.fullmatch(r"/v2/config/(.+)", self.path)
        length = int(self.headers.get("content-length", 0))
        data = json.loads(self.rfile.read(length) or b"{}")
        if m:
            config_store[m.group(1)] = data.get("value")
        self.send_json({"status": "OK"})

    def do_POST(self):
        p = urllib.parse.urlparse(self.path).path
        form = parse_form(self)
        if p == "/v2/transfers/add":
            url = form.get("url", b"").decode()
            m = re.search(r"xt=urn:btih:([0-9a-fA-F]{40})", url)
            if not m:
                return self.send_json({"error": "bad magnet"}, 400)
            dn = urllib.parse.parse_qs(urllib.parse.urlparse(url).query).get("dn", ["Unknown"])[0]
            t = make_transfer(m.group(1), dn)
            return self.send_json({"transfer": public(t), "status": "OK"})
        if p == "/v2/files/upload":
            data = form.get("file", b"")
            h, info = bdecode_info_hash(data)
            t = make_transfer(h, torrent_name(info))
            return self.send_json({"transfer": public(t), "status": "OK"})
        if p in ("/v2/transfers/remove", "/v2/transfers/cancel"):
            for i in form.get("transfer_ids", b"").decode().split(","):
                if i.strip():
                    transfers.pop(int(i), None)
                    log.append(f"{p.rsplit('/', 1)[1]} {i}")
            return self.send_json({"status": "OK"})
        if p == "/v2/files/delete":
            for i in form.get("file_ids", b"").decode().split(","):
                if i.strip():
                    files.pop(int(i), None)
                    contents.pop(int(i), None)
                    log.append(f"delete-file {i}")
            return self.send_json({"status": "OK"})
        self.send_json({"error": "no route " + p}, 404)


if __name__ == "__main__":
    print(f"mock put.io on :8080 (file {FILE_MB} MiB, cloud {CLOUD_SECS}s, {PER_CONN_MBPS} Mbps/conn)", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
