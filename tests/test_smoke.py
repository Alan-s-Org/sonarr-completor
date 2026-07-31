"""Smoke test: stub every upstream HTTP call, exercise engine + Flask routes."""
import sys, os, json, tempfile, types, pathlib, threading

STATE = tempfile.mkdtemp()
os.environ.update(STATE_DIR=STATE, SEARCH_DELAY="0", GRAB_DELAY="0", QUEUE_POLL="0",
                  START_PAUSED="1", AI_TICKETS="no", SONARR_API_KEY="test-key",
                  STATUS_REFRESH="3600")   # keep the snapshot thread out of the way
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "app"))

import engine as E

CALLS = []

SERIES = [{"id": 1, "title": "Test Show", "monitored": True, "qualityProfileId": 1,
           "status": "continuing",
           "statistics": {"episodeCount": 10, "episodeFileCount": 8}}]
EPISODES = [{"id": 100 + i, "seasonNumber": 1, "episodeNumber": i, "hasFile": i <= 8,
             "monitored": True, "airDateUtc": "2020-01-01T00:00:00Z"} for i in range(1, 11)]
RELEASES = [
    {"guid": "g-single-9", "indexerId": 1, "title": "Test.Show.S01E09.MULTi.1080p.WEB.x264",
     "fullSeason": False, "seasonNumber": 1, "episodeNumbers": [9], "rejected": False,
     "quality": {"quality": {"name": "WEBDL-1080p"}}, "size": 900 * 1024 * 1024,
     "seeders": 20, "protocol": "torrent", "languages": [{"name": "French"}],
     "customFormatScore": 0, "releaseWeight": 1, "mappedSeriesId": 1,
     "infoHash": "a" * 40},
    {"guid": "g-pack", "indexerId": 1, "title": "Test.Show.S01.MULTi.1080p.WEB.x264",
     "fullSeason": True, "seasonNumber": 1, "rejected": True,
     "rejections": ["Existing file on disk"],
     "quality": {"quality": {"name": "WEBDL-1080p"}}, "size": 9 * 1024 ** 3,
     "seeders": 30, "protocol": "torrent", "languages": [{"name": "French"}],
     "customFormatScore": 0, "releaseWeight": 2, "mappedSeriesId": 1,
     "infoHash": "b" * 40},
]


def fake_son(self, path, method="GET", data=None, timeout=120, attempts=2, ttl=0):
    CALLS.append((threading.current_thread().name, "son", method, path))
    if path.startswith("/api/v3/series/"):    return SERIES[0]
    if path.startswith("/api/v3/series"):     return SERIES
    if path.startswith("/api/v3/episode"):    return EPISODES
    if path.startswith("/api/v3/qualityprofile"):
        return {"items": [{"quality": {"name": "WEBDL-1080p"}, "allowed": True}]}
    if path.startswith("/api/v3/release"):
        return {"guid": (data or {}).get("guid")} if method == "POST" else RELEASES
    if path.startswith("/api/v3/queue"):      return {"records": [], "totalRecords": 0}
    if path.startswith("/api/v3/rootfolder"): return [{"freeSpace": 12 * 10 ** 12}]
    if path.startswith("/api/v3/blocklist"):  return {"records": []}
    if path.startswith("/api/v3/diskspace"):  return []
    if path.startswith("/api/v3/parse"):      return None
    return None


def fake_qb(self, path, data=None, timeout=30, ttl=0):
    CALLS.append((threading.current_thread().name, "qb", path))
    if "torrents/info" in path:  return []
    if "torrents/files" in path: return []
    return {"success_count": 1, "added_torrent_ids": ["c" * 40]}


E.Engine.son = fake_son
E.Engine.qb = fake_qb

cfg = E.Config()
eng = E.Engine(cfg)

# --- engine paths ---
assert not hasattr(cfg, "min_free_gb"), "min_free_gb still on Config"
assert not hasattr(eng, "disk_ok"), "disk_ok still on Engine"
assert eng.list_targets() == [{"id": 1, "title": "Test Show", "missing": 2, "have": 8,
                               "want": 10, "profileId": 1, "status": "continuing"}]
lib = eng.library_summary()
assert lib["pct"] == 80.0 and lib["free_gb"] == 12000, lib

eng.sweep()
st = eng.get_state()
assert st["status"] == "idle", st
assert st["grabbed_sweep"] >= 1, st
print(f"  sweep: grabbed={st['grabbed_sweep']} fails={st['fails']} manual={st['needs_manual']}")

eng.trim_packs()
eng.clear_zombie_imports()
eng.enforce_public_policy()
eng.reap_failed_downloads()
eng.reap_stalled_downloads()
eng.qb_push_bottom()
assert eng.get_state()["status"] == "idle"

# --- flask routes ---
import app as A
A.engine.son = types.MethodType(fake_son, A.engine)
A.engine.qb = types.MethodType(fake_qb, A.engine)
c = A.app.test_client()
for route in ("/", "/healthz", "/api/status", "/api/log", "/api/shows"):
    r = c.get(route)
    assert r.status_code == 200, (route, r.status_code)
for route in ("/api/run", "/api/stop", "/api/trim", "/api/search/1"):
    r = c.post(route)
    assert r.status_code == 200, (route, r.status_code)
status = json.loads(c.get("/api/status").data)
assert "min_free_gb" not in status, "min_free_gb still in /api/status"
html = c.get("/").data.decode()
assert "min_free_gb" not in html and "disk-stop" not in html

# /api/status and /api/shows must be served from the snapshot: the request thread makes
# no upstream call at all. Counted per-thread, since the snapshot thread legitimately does.
here = threading.current_thread().name
before = [c_ for c_ in CALLS if c_[0] == here]
for _ in range(5):
    c.get("/api/status"); c.get("/api/shows")
after = [c_ for c_ in CALLS if c_[0] == here]
assert after == before, f"dashboard still hits Sonarr from the request thread: {after[len(before):]}"

# the snapshot thread is what fetches, and it must produce the same numbers
snap = A.engine.dashboard_snapshot()
assert snap["library"]["pct"] == 80.0 and len(snap["shows"]) == 1, snap

# job dedup + stop drains the queue
assert json.loads(c.post("/api/run").data)["queued"] is True
assert json.loads(c.post("/api/run").data)["queued"] is False, "duplicate sweep queued"
c.post("/api/stop")
assert A.jobs.qsize() == 0, "stop left jobs queued"
assert json.loads(c.post("/api/run").data)["queued"] is True, "stop blocked later runs"
c.post("/api/stop")

# CSRF: a cross-site POST is refused
assert c.post("/api/run", headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
assert c.post("/api/run", headers={"Sec-Fetch-Site": "same-origin"}).status_code == 200

print(f"  routes ok · {len(CALLS)} upstream calls stubbed")
print("SMOKE OK")
