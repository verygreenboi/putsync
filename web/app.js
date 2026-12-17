// putsync dashboard. Read-only: it shows what putsync reports and changes nothing.
//
// Data comes from the snapshot inlined in the page, then from the
// /api/v1/events stream: a full `status`, a `delta` every two seconds, and
// each `event` as it happens. Rendering is batched into one animation frame
// and patches only what changed; rows are keyed by torrent hash.
(function () {
  "use strict";

  var HISTORY_POINTS = 360;
  var MAX_EVENTS = 200;
  var STAGES = {
    queued: "Queued",
    on_putio: "On put.io",
    syncing: "Syncing",
    awaiting_import: "Waiting for import",
    imported: "Imported",
    seeding: "Seeding",
    failed: "Failed"
  };

  var $ = function (id) { return document.getElementById(id); };
  var state = null;
  var dirty = {};
  var frame = 0;
  var rows = new Map();
  var openHash = null;

  // ---------- formatting ----------

  function bytes(n) {
    if (n == null || n < 0) return "–";
    var u = ["B", "KB", "MB", "GB", "TB"], i = 0;
    while (n >= 1000 && i < u.length - 1) { n /= 1000; i++; }
    return (n >= 100 || i === 0 ? Math.round(n) : n.toFixed(1)) + " " + u[i];
  }
  function mbps(bps) {
    if (!bps) return "0";
    var v = bps / 1e6;
    return v >= 100 ? String(Math.round(v)) : v.toFixed(1);
  }
  function rate(bps) { return bps ? mbps(bps) + " MB/s" : "–"; }
  function eta(s) {
    if (s == null || s < 0) return "–";
    if (s < 60) return s + "s";
    var m = Math.round(s / 60);
    if (m < 60) return m + " min";
    var h = Math.floor(m / 60);
    return h + " h " + (m % 60) + " min";
  }
  function clock(t) {
    var d = new Date(t * 1000);
    return String(d.getHours()).padStart(2, "0") + ":" + String(d.getMinutes()).padStart(2, "0");
  }
  function when(t) {
    var d = new Date(t * 1000), now = new Date();
    if (d.toDateString() === now.toDateString()) return clock(t);
    return d.toLocaleDateString(undefined, { month: "short", day: "numeric" }) + " " + clock(t);
  }
  function ago(seconds) {
    if (seconds < 60) return "just now";
    var m = Math.round(seconds / 60);
    if (m < 60) return m + " min ago";
    var h = Math.round(m / 60);
    return h + " h ago";
  }
  function set(el, text) { if (el.textContent !== text) el.textContent = text; }
  function cls(el, name) { if (el.className !== name) el.className = name; }
  function el(tag, className, text) {
    var e = document.createElement(tag);
    if (className) e.className = className;
    if (text != null) e.textContent = text;
    return e;
  }

  function eventText(e) {
    var n = e.name || "";
    switch (e.kind) {
      case "added": return ["Added " + n, ""];
      case "putio_done": return ["put.io finished " + n, ""];
      case "sync_started": return ["Local sync started: " + n, ""];
      case "crc_ok": return ["CRC32 OK: " + (e.detail || n), "ok"];
      case "crc_mismatch": return ["CRC32 mismatch, fetching again: " + (e.detail || n), "bad"];
      case "sync_done": return ["Synced " + n + (e.size ? " (" + bytes(e.size) + ")" : ""), "ok"];
      case "sync_failed": return ["Sync failed: " + n + (e.detail ? " – " + e.detail : ""), "bad"];
      case "imported": return ["Imported " + n, "ok"];
      case "deleted": return ["Removed from put.io: " + n, ""];
      case "removed": return ["Removed " + n, ""];
      case "arr_down": return [(e.detail || "An *arr") + " is not answering", "bad"];
      case "arr_up": return [(e.detail || "An *arr") + " is back", "ok"];
      default: return [e.kind + (n ? " " + n : ""), ""];
    }
  }

  // ---------- state ----------

  function mark() {
    for (var i = 0; i < arguments.length; i++) dirty[arguments[i]] = true;
    if (!frame) frame = requestAnimationFrame(render);
  }

  function applyStatus(s) {
    if (!s || typeof s !== "object") return;
    state = s;
    state.events = s.events || [];
    state.recent = s.recent || [];
    mark("all");
  }

  function applyDelta(d) {
    if (!state) return;
    state.now = d.now;
    ["version", "health", "settings", "recent", "events"].forEach(function (k) {
      if (k in d) { state[k] = d[k]; mark(k); }
    });
    if (d.transfers) {
      var t = d.transfers;
      var byHash = new Map(state.transfers.map(function (x) { return [x.hash, x]; }));
      (t.remove || []).forEach(function (h) { byHash.delete(h); });
      (t.upsert || []).forEach(function (x) { byHash.set(x.hash, x); });
      var order = t.order || state.transfers.map(function (x) { return x.hash; });
      var list = [];
      order.forEach(function (h) { if (byHash.has(h)) { list.push(byHash.get(h)); byHash.delete(h); } });
      byHash.forEach(function (x) { list.push(x); });
      state.transfers = list;
      mark("transfers");
    }
    if (d.speeds) {
      var sp = state.speeds, ds = d.speeds;
      if ("cloud_bps" in ds) { sp.cloud_bps = ds.cloud_bps; sp.local_bps = ds.local_bps; }
      if (ds.history) sp.history = ds.history;
      if (ds.append) {
        var h = sp.history;
        h.cloud = h.cloud.concat(ds.append.cloud).slice(-HISTORY_POINTS);
        h.local = h.local.concat(ds.append.local).slice(-HISTORY_POINTS);
        h.total = ds.append.total;
      }
      mark("speeds");
    }
    mark("clock");
  }

  function applyEvent(e) {
    if (!state) return;
    state.events.unshift(e);
    if (state.events.length > MAX_EVENTS) state.events.length = MAX_EVENTS;
    if (e.kind === "imported") { state.recent.unshift(e); mark("recent"); }
    mark("events");
  }

  // ---------- rendering ----------

  function render() {
    frame = 0;
    if (!state) return;
    var all = dirty.all;
    if (all || dirty.version) set($("version"), "v" + state.version);
    if (all || dirty.health) renderHealth();
    if (all || dirty.transfers) renderTransfers();
    if (all || dirty.speeds) renderSpeeds();
    if (all || dirty.recent || dirty.clock) renderRecent();
    if (all || dirty.events) renderEvents();
    if (all || dirty.settings) renderSettings();
    if (openHash && (all || dirty.transfers || dirty.events)) renderDetail();
    set($("updated"), "Updated " + new Date(state.now * 1000).toLocaleTimeString());
    dirty = {};
  }

  function pill(text, kind) {
    var li = el("li", "pill" + (kind ? " " + kind : ""));
    li.appendChild(el("i", "dot"));
    li.appendChild(document.createTextNode(text));
    return li;
  }

  function renderHealth() {
    var h = state.health, list = [];
    if (!h.putio) list.push(pill("put.io · checking"));
    else if (!h.putio.ok) list.push(pill("put.io unreachable", "bad"));
    else list.push(pill("put.io" + (h.putio.disk_free != null ? " · " + bytes(h.putio.disk_free) + " free" : ""), "ok"));
    h.arrs.forEach(function (a) {
      var name = a.name.charAt(0).toUpperCase() + a.name.slice(1);
      list.push(a.ok == null ? pill(name) : a.ok ? pill(name, "ok") : pill(name + " not answering", "bad"));
    });
    var d = h.download_dir;
    if (d && d.free != null) {
      var pct = d.total ? Math.round((d.free / d.total) * 100) : null;
      var low = d.total ? d.free / d.total < 0.05 : false;
      list.push(pill("Disk · " + bytes(d.free) + " free" + (pct != null ? " (" + pct + "%)" : ""), low ? "warn" : "ok"));
    }
    $("health").replaceChildren.apply($("health"), list);
  }

  function makeRow(t) {
    var tr = el("tr");
    tr.tabIndex = 0;
    tr.dataset.hash = t.hash;
    var r = { tr: tr };
    var name = el("td", "c-name");
    r.name = name.appendChild(el("div", "n-main"));
    r.sub = name.appendChild(el("div", "n-sub"));
    r.err = name.appendChild(el("div", "n-err"));
    var prog = el("td", "c-prog");
    var track = prog.appendChild(el("div", "track"));
    r.cloud = track.appendChild(el("i", "leg cloud"));
    r.local = track.appendChild(el("i", "leg local"));
    r.pct = prog.appendChild(el("div", "pct mono"));
    var stage = el("td", "c-stage");
    r.stage = stage.appendChild(el("span", "chip"));
    r.speed = el("td", "c-num mono");
    r.eta = el("td", "c-num mono");
    [name, prog, stage, r.speed, r.eta].forEach(function (c) { tr.appendChild(c); });
    return r;
  }

  function legs(t, cloudEl, localEl) {
    var w = Math.min(Math.max(t.cloud_weight, 0), 1);
    var size = t.size > 0 ? t.size : 0;
    var cf = size ? Math.min(t.cloud_done / size, 1) : 0;
    var lf = size ? Math.min(t.local_done / size, 1) : 0;
    var cw = (w * 100) + "%";
    if (cloudEl.style.width !== cw) cloudEl.style.width = cw;
    if (localEl.style.left !== cw) { localEl.style.left = cw; localEl.style.width = ((1 - w) * 100) + "%"; }
    var ct = "scaleX(" + cf.toFixed(4) + ")", lt = "scaleX(" + lf.toFixed(4) + ")";
    if (cloudEl.style.transform !== ct) cloudEl.style.transform = ct;
    if (localEl.style.transform !== lt) localEl.style.transform = lt;
    return { cf: cf, lf: lf };
  }

  function stageText(t) {
    var s = STAGES[t.stage] || t.stage;
    if (t.stage === "syncing" && state.settings.connections_per_file > 1) s += " " + state.settings.connections_per_file + "×";
    return s;
  }

  function patchRow(r, t) {
    set(r.name, t.name);
    set(r.sub, [bytes(t.size), t.category].filter(Boolean).join(" · "));
    set(r.err, t.error || "");
    var f = legs(t, r.cloud, r.local);
    var pct = Math.floor(t.percent) + "%";
    if (t.stage === "on_putio" || t.stage === "queued") pct += " · put.io " + Math.floor(f.cf * 100) + "%";
    set(r.pct, pct);
    set(r.stage, stageText(t));
    cls(r.stage, "chip s-" + t.stage);
    var bps = t.stage === "syncing" ? t.local_bps : t.stage === "on_putio" ? t.cloud_bps : null;
    set(r.speed, rate(bps));
    set(r.eta, eta(t.eta_s));
  }

  function renderTransfers() {
    var tbody = $("rows"), seen = new Set();
    state.transfers.forEach(function (t, i) {
      seen.add(t.hash);
      var r = rows.get(t.hash);
      if (!r) { r = makeRow(t); rows.set(t.hash, r); }
      patchRow(r, t);
      if (tbody.children[i] !== r.tr) tbody.insertBefore(r.tr, tbody.children[i] || null);
    });
    rows.forEach(function (r, h) { if (!seen.has(h)) { r.tr.remove(); rows.delete(h); } });
    $("empty").hidden = state.transfers.length > 0;

    var active = state.transfers.filter(function (t) { return t.stage !== "imported" && t.stage !== "seeding"; });
    var onPutio = active.filter(function (t) { return t.stage === "on_putio" || t.stage === "queued"; }).length;
    var syncing = active.filter(function (t) { return t.stage === "syncing"; }).length;
    var failed = active.filter(function (t) { return t.stage === "failed"; }).length;
    set($("t-active"), String(active.length));
    var parts = [];
    if (syncing) parts.push(syncing + " syncing");
    if (onPutio) parts.push(onPutio + " on put.io");
    if (failed) parts.push(failed + " failed");
    set($("t-active-sub"), parts.length ? parts.join(", ") : "Nothing downloading");
  }

  function spark(id, values) {
    var n = values.length, max = 0, i;
    for (i = 0; i < n; i++) if (values[i] > max) max = values[i];
    var pts = [];
    if (n > 1) {
      // The window grows from 5 minutes to 30 as samples come in.
      var span = Math.max(n, 60), step = 200 / (span - 1), x0 = 200 - (n - 1) * step;
      for (i = 0; i < n; i++) {
        pts.push((x0 + i * step).toFixed(1) + "," + (max ? (27 - (values[i] / max) * 25).toFixed(1) : "27"));
      }
    }
    $(id).setAttribute("points", pts.join(" "));
  }

  function renderSpeeds() {
    var s = state.speeds;
    set($("t-local"), mbps(s.local_bps));
    set($("t-cloud"), mbps(s.cloud_bps));
    spark("sp-local", s.history.local);
    spark("sp-cloud", s.history.cloud);
  }

  function renderRecent() {
    var now = state.now, midnight = new Date();
    midnight.setHours(0, 0, 0, 0);
    var since = midnight.getTime() / 1000;
    var recent = state.recent.filter(function (e) { return now - e.at < 86400; });
    var today = recent.filter(function (e) { return e.at >= since; });
    set($("t-imp"), String(today.length));
    var total = today.reduce(function (a, e) { return a + (e.size || 0); }, 0);
    set($("t-imp-sub"), today.length ? bytes(total) + " in total" : "\u00a0");
    var items = recent.slice(0, 20).map(function (e) {
      var li = el("li");
      li.appendChild(el("span", "r-name", e.name || ""));
      var meta = [ago(now - e.at)];
      if (e.size) meta.unshift(bytes(e.size));
      if (e.duration_s) meta.push("took " + eta(e.duration_s));
      li.appendChild(el("span", "r-meta", meta.join(" · ")));
      return li;
    });
    $("recent").replaceChildren.apply($("recent"), items);
    $("recent-empty").hidden = items.length > 0;
  }

  function renderEvents() {
    var items = state.events.slice(0, 60).map(function (e) {
      var li = el("li"), tx = eventText(e);
      var time = li.appendChild(el("time", null, clock(e.at)));
      time.dateTime = new Date(e.at * 1000).toISOString();
      li.appendChild(el("span", "e-text" + (tx[1] ? " " + tx[1] : ""), tx[0]));
      return li;
    });
    $("events").replaceChildren.apply($("events"), items);
  }

  function renderSettings() {
    var s = state.settings;
    set($("settings"), [
      s.connections_per_file + " connection" + (s.connections_per_file === 1 ? "" : "s") + " per file",
      s.chunk_size_mb + " MB chunks",
      s.max_download_mbps ? "cap " + s.max_download_mbps + " MB/s" : "no speed cap",
      "CRC32 check " + (s.verify_downloads ? "on" : "off")
    ].join(" · "));
  }

  // ---------- detail ----------

  function renderDetail() {
    var t = state.transfers.find(function (x) { return x.hash === openHash; });
    if (!t) { $("detail").close(); return; }
    set($("d-name"), t.name);
    var meta = [bytes(t.size)];
    if (t.category) meta.push(t.category);
    if (t.added_at) meta.push("added " + when(t.added_at));
    set($("d-meta"), meta.join(" · "));
    set($("d-stage"), stageText(t));
    cls($("d-stage"), "chip s-" + t.stage);
    set($("d-pct"), t.percent.toFixed(1) + "%");
    set($("d-eta"), t.eta_s != null ? eta(t.eta_s) + " left" : "");
    var f = legs(t, $("d-cloud"), $("d-local"));
    set($("d-cloud-title"), f.cf >= 1 ? "put.io: done" : "put.io: " + Math.floor(f.cf * 100) + "%");
    set($("d-cloud-sub"), f.cf >= 1 ? bytes(t.size) + " ready" : rate(t.cloud_bps));
    set($("d-local-title"), "Local sync: " + Math.floor(f.lf * 100) + "%");
    set($("d-local-sub"), t.stage === "syncing"
      ? rate(t.local_bps) + " · " + state.settings.connections_per_file + " connections"
      : bytes(t.local_done) + " of " + bytes(t.size));

    var files = (t.files || []).map(function (file) {
      var li = el("li"), row = li.appendChild(el("div", "f-row"));
      row.appendChild(el("span", "f-name", file.name));
      var crc = { pending: "checking", ok: "CRC32 OK", mismatch: "CRC32 mismatch", skipped: "no check" }[file.crc] || file.crc;
      row.appendChild(el("span", "f-crc " + file.crc, (file.size ? bytes(file.size) + " · " : "") + crc));
      if (file.chunks_total) {
        // At most 40 cells; each shows the share of chunks it stands for.
        var cells = Math.min(file.chunks_total, 40), bar = li.appendChild(el("div", "f-chunks"));
        var lit = Math.round((file.chunks_done / file.chunks_total) * cells);
        for (var i = 0; i < cells; i++) bar.appendChild(el("i", i < lit ? "d" : ""));
      }
      return li;
    });
    if (!files.length) files.push(el("li", "muted small", "File list appears once put.io has the files."));
    $("d-files").replaceChildren.apply($("d-files"), files);

    var tl = state.events.filter(function (e) { return e.hash === t.hash; }).reverse().map(function (e) {
      var tx = eventText(e), li = el("li", tx[1]);
      li.appendChild(el("time", null, when(e.at)));
      li.appendChild(document.createTextNode(tx[0]));
      return li;
    });
    if (!tl.length) tl.push(el("li", "muted", "No events yet."));
    $("d-timeline").replaceChildren.apply($("d-timeline"), tl);
  }

  function openDetail(hash) {
    openHash = hash;
    renderDetail();
    var d = $("detail");
    if (!d.open) d.showModal();
  }

  $("rows").addEventListener("click", function (e) {
    var tr = e.target.closest("tr");
    if (tr) openDetail(tr.dataset.hash);
  });
  $("rows").addEventListener("keydown", function (e) {
    if (e.key !== "Enter" && e.key !== " ") return;
    var tr = e.target.closest("tr");
    if (tr) { e.preventDefault(); openDetail(tr.dataset.hash); }
  });
  $("d-close").addEventListener("click", function () { $("detail").close(); });
  $("detail").addEventListener("click", function (e) { if (e.target === this) this.close(); });
  $("detail").addEventListener("close", function () { openHash = null; });

  // ---------- connection ----------

  var source = null, poll = 0, failures = 0;

  function live(text, kind) {
    var l = $("live");
    cls(l, "live" + (kind ? " " + kind : ""));
    set(l.lastElementChild, text);
  }

  function connect() {
    if (source || poll || document.hidden) return;
    if (!window.EventSource) return startPolling();
    source = new EventSource("api/v1/events");
    source.addEventListener("status", function (m) { failures = 0; applyStatus(JSON.parse(m.data)); live("Live", "on"); });
    source.addEventListener("delta", function (m) { applyDelta(JSON.parse(m.data)); });
    source.addEventListener("event", function (m) { applyEvent(JSON.parse(m.data)); });
    source.onerror = function () {
      failures++;
      live("Reconnecting", "off");
      // A proxy that drops streams: fall back to asking every five seconds.
      if (failures >= 3 || source.readyState === EventSource.CLOSED) { disconnect(); startPolling(); }
    };
  }

  function disconnect() {
    if (source) { source.close(); source = null; }
    if (poll) { clearInterval(poll); poll = 0; }
  }

  function startPolling() {
    var get = function () {
      fetch("api/v1/status", { cache: "no-store", credentials: "same-origin" })
        .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
        .then(function (s) { applyStatus(s); live("Updating every 5 s", "on"); })
        .catch(function () { live("Offline", "off"); });
    };
    get();
    poll = setInterval(get, 5000);
  }

  // No stream while the tab is hidden; a fresh full snapshot when it returns.
  document.addEventListener("visibilitychange", function () {
    if (document.hidden) { disconnect(); live("Paused"); }
    else { failures = 0; connect(); }
  });

  try {
    var inline = $("snapshot").textContent;
    if (inline && inline.charAt(0) === "{") applyStatus(JSON.parse(inline));
  } catch (e) { /* the stream sends a full snapshot first anyway */ }
  connect();
})();
