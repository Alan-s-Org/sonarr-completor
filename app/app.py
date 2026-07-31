"""Sonarr Completor — web UI + continuous worker around engine.Engine."""
import threading, queue, time, os, traceback
from flask import Flask, jsonify, render_template, request
from engine import Config, Engine

cfg = Config()
if cfg.sonarr_key in ("", "changeme"):
    raise SystemExit("SONARR_API_KEY is not set — every Sonarr call would 401. "
                     "Set it from Sonarr > Settings > General > API Key.")
engine = Engine(cfg)
app = Flask(__name__)

jobs = queue.Queue()
pause_evt = threading.Event()      # set => loop paused (no auto sweeps)
stop_evt = threading.Event()       # set => abort current sweep
_pending = set()                   # job kinds/ids queued but not yet run (for the UI + dedup)
_pending_lock = threading.Lock()

# The dashboard is served entirely from this snapshot, refreshed on a timer by one
# background thread. /api/status and /api/shows therefore make NO upstream calls: cost is
# fixed no matter how many tabs are open, and a slow Sonarr can't pile up request threads.
_snap = {"library": {}, "shows": [], "active": 0, "ts": 0.0}
_snap_lock = threading.Lock()

if os.environ.get("START_PAUSED", "").lower() in ("1", "true", "yes"):
    pause_evt.set()


def stop_check():
    return stop_evt.is_set()


def _claim(job):
    """Register a queued job. Returns False if an identical one is already pending, so
    double-clicking Run doesn't queue N back-to-back multi-hour sweeps."""
    with _pending_lock:
        if job in _pending:
            return False
        _pending.add(job)
        return True


def snapshotter():
    while True:
        try:
            snap = engine.dashboard_snapshot()
            if snap:
                with _snap_lock:
                    _snap.update(snap, ts=time.time())
        except Exception:
            engine.log("  snapshot failed: " + traceback.format_exc().strip().splitlines()[-1])
        time.sleep(cfg.status_refresh)


def worker():
    # Seed from persisted stats so a restart doesn't immediately re-sweep. Without this
    # both timers started at 0.0, so `now - last_sweep >= loop_interval` was true on the
    # first tick and every container restart kicked off a full sweep seconds later.
    st = engine.get_state()
    last_sweep = st.get("last_sweep_ts") or 0.0
    last_trim = st.get("last_trim_ts") or 0.0
    engine.log("worker started")
    while True:
        try:
            try:
                job = jobs.get(timeout=2)
            except queue.Empty:
                job = None
            if job:
                kind, arg = job
                with _pending_lock:
                    _pending.discard(job)
                stop_evt.clear()               # only the worker clears this, never a request
                if kind == "run":
                    pause_evt.clear()
                    engine.sweep(stop_check); last_sweep = time.time()
                elif kind == "series":
                    engine.set(status="searching")
                    engine.grab_series(arg, stop_check)
                    engine.set(status="idle", activity="")
                elif kind == "trim":
                    engine.trim_packs(); last_trim = time.time()
                continue
            if pause_evt.is_set():
                engine.set(status="paused"); continue
            now = time.time()
            if now - last_trim >= cfg.trim_interval:
                engine.trim_packs()
                engine.clear_zombie_imports()   # drop importBlocked packs whose eps are all on disk (keep seeding)
                engine.enforce_public_policy()  # public torrents: never seed, delete after import
                engine.reap_failed_downloads()  # delete+blocklist import-failed EN-tracker downloads
                engine.reap_stalled_downloads() # delete+blocklist stalled/0-seed EN-tracker downloads
                engine.qb_push_bottom()         # keep our grabs at the end of the qB queue
                last_trim = time.time()
            if now - last_sweep >= cfg.loop_interval:
                stop_evt.clear()
                engine.sweep(stop_check); last_sweep = time.time()
        except Exception:
            # An escaping exception used to kill this thread outright. Flask kept serving,
            # so the dashboard stayed frozen on its last status with every button still
            # returning ok — the daemon looked alive while nothing ran until a restart.
            engine.log("!! WORKER CRASHED — recovering\n" + traceback.format_exc())
            engine.set(status="crashed", activity="worker recovered from a crash — see log")
            time.sleep(10)


_worker_thread = threading.Thread(target=worker, daemon=True)
_worker_thread.start()
threading.Thread(target=snapshotter, daemon=True).start()


@app.before_request
def block_cross_site():
    """These endpoints take no token and the container sits on the LAN, so any page the
    user happens to visit could POST /api/run and start hammering indexers. Browsers label
    such a request cross-site; non-browser clients (curl, scripts) send no label at all."""
    if request.method == "POST" and request.headers.get("Sec-Fetch-Site") in ("cross-site", "same-site"):
        return jsonify({"ok": False, "error": "cross-site request refused"}), 403


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/healthz")
def healthz():
    """Container liveness. Deliberately makes NO upstream call — a Sonarr outage must not
    get the container restarted — but does fail if the worker thread died."""
    alive = _worker_thread.is_alive()
    return jsonify({"ok": alive, "worker": "alive" if alive else "dead"}), (200 if alive else 503)


@app.route("/api/status")
def status():
    st = engine.get_state()
    st["paused"] = pause_evt.is_set()
    st["backoff"] = len(engine.attempts)
    st["loop_interval"] = cfg.loop_interval
    st["max_queue"] = cfg.max_queue
    with _snap_lock:
        st["library"] = _snap["library"]
        st["active"] = _snap["active"]
        # How old the numbers are. The UI shows "stale" past a couple of refreshes rather
        # than animating the completion gauge to 0% every time Sonarr hiccups.
        st["snapshot_age"] = round(time.time() - _snap["ts"]) if _snap["ts"] else None
    with _pending_lock:
        st["pending"] = sorted(a for k, a in _pending if k == "series")
        st["queued_jobs"] = len(_pending)
    return jsonify(st)


@app.route("/api/log")
def log():
    return jsonify({"lines": list(engine.logbuf)[-200:]})


@app.route("/api/shows")
def shows():
    with _snap_lock:
        return jsonify({"shows": _snap["shows"]})


@app.route("/api/run", methods=["POST"])
def run():
    pause_evt.clear()
    queued = _claim(("run", None))
    if queued:
        jobs.put(("run", None))
    return jsonify({"ok": True, "queued": queued})


@app.route("/api/stop", methods=["POST"])
def stop():
    pause_evt.set(); stop_evt.set()
    # Drain anything already queued. Otherwise a run job sitting behind a running trim
    # would be dequeued after the stop, clear pause_evt itself, and silently start a
    # multi-hour sweep the user thought they had just paused.
    with _pending_lock:
        _pending.clear()
    while True:
        try:
            jobs.get_nowait()
        except queue.Empty:
            break
    engine.set(status="paused", activity="")
    return jsonify({"ok": True})


@app.route("/api/trim", methods=["POST"])
def trim():
    queued = _claim(("trim", None))
    if queued:
        jobs.put(("trim", None))
    return jsonify({"ok": True, "queued": queued})


@app.route("/api/search/<int:sid>", methods=["POST"])
def search(sid):
    queued = _claim(("series", sid))
    if queued:
        jobs.put(("series", sid))
    return jsonify({"ok": True, "queued": queued})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8088")))
