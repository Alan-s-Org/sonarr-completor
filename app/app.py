"""Sonarr Completor — web UI + continuous worker around engine.Engine."""
import threading, queue, time, os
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
_started = {"sweeps": 0}

if os.environ.get("START_PAUSED", "").lower() in ("1", "true", "yes"):
    pause_evt.set()


def stop_check():
    return stop_evt.is_set()


def worker():
    last_sweep = 0.0
    last_trim = 0.0
    engine.log("worker started")
    while True:
        try:
            job = jobs.get(timeout=2)
        except queue.Empty:
            job = None
        if job:
            kind, arg = job
            stop_evt.clear()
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
            engine.clear_zombie_imports()       # drop importBlocked packs whose eps are all on disk (keep seeding)
            engine.enforce_public_policy()      # public torrents: never seed, delete after import
            engine.reap_failed_downloads()      # delete+blocklist import-failed EN-tracker downloads
            engine.reap_stalled_downloads()     # delete+blocklist stalled/0-seed EN-tracker downloads
            engine.qb_push_bottom()             # keep our grabs at the end of the qB queue
            last_trim = time.time()
        if now - last_sweep >= cfg.loop_interval:
            stop_evt.clear()
            engine.sweep(stop_check); last_sweep = time.time()
            _started["sweeps"] += 1


_worker_thread = threading.Thread(target=worker, daemon=True)
_worker_thread.start()


@app.route("/")
def index():
    return render_template("index.html", cfg=cfg)


@app.route("/api/status")
def status():
    st = engine.get_state()
    st["paused"] = pause_evt.is_set()
    st["backoff"] = len(engine.attempts)
    st["library"] = engine.library_summary()
    st["loop_interval"] = cfg.loop_interval
    st["max_queue"] = cfg.max_queue
    st["active"] = engine.active_downloads()
    return jsonify(st)


@app.route("/healthz")
def healthz():
    """Container liveness. Deliberately makes NO upstream call — a Sonarr outage must not
    get the container restarted — but does fail if the worker thread died."""
    alive = _worker_thread.is_alive()
    return jsonify({"ok": alive, "worker": "alive" if alive else "dead"}), (200 if alive else 503)


@app.route("/api/log")
def log():
    return jsonify({"lines": list(engine.logbuf)[-200:]})


@app.route("/api/shows")
def shows():
    return jsonify({"shows": engine.list_targets()})


@app.route("/api/run", methods=["POST"])
def run():
    pause_evt.clear(); stop_evt.clear(); jobs.put(("run", None))
    return jsonify({"ok": True})


@app.route("/api/stop", methods=["POST"])
def stop():
    pause_evt.set(); stop_evt.set()
    engine.set(status="paused", activity="")
    return jsonify({"ok": True})


@app.route("/api/trim", methods=["POST"])
def trim():
    jobs.put(("trim", None)); return jsonify({"ok": True})


@app.route("/api/search/<int:sid>", methods=["POST"])
def search(sid):
    jobs.put(("series", sid)); return jsonify({"ok": True})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8088")))
