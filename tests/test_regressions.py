"""Targeted regressions for the critical bugs the review found."""
import sys, os, time, threading, tempfile, pathlib
os.environ.update(STATE_DIR=tempfile.mkdtemp(), SEARCH_DELAY="0", GRAB_DELAY="0",
                  AI_TICKETS="no", SONARR_API_KEY="k", PROWLARR_API_KEY="pk")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "app"))
import engine as E

# --- 1. prowlarr_fallback must return a set, never a bool (the caller does `id not in x`)
eng = E.Engine(E.Config())
for raw in ([], None):
    out = eng.prowlarr_fallback({"id": 1, "title": "S"}, 1, [{"id": 9}], set(), lambda: False, raw)
    assert isinstance(out, set), f"returned {type(out).__name__}"
    [e for e in [{"id": 9}] if e["id"] not in out]          # the exact caller expression
print("  1 ok · prowlarr_fallback always returns a set")

# --- 2. son() must not retry a POST (a retried grab = the same release grabbed twice)
tries = {"GET": 0, "POST": 0}
class Boom(Exception): pass
def fake_open(req, timeout=0):
    tries[req.get_method()] += 1
    raise Boom("timed out")
E.urllib.request.urlopen = fake_open
E.time.sleep = lambda s: None
eng.son("/api/v3/series")
eng.son("/api/v3/release", "POST", {"guid": "g"})
assert tries["GET"] == 2, tries      # GETs still retry
assert tries["POST"] == 1, tries     # mutations never do
print(f"  2 ok · GET retried {tries['GET']}x, POST sent {tries['POST']}x")

# --- 3. _inflight expiry is thread-safe (was KeyError / dict-changed-size under load)
eng2 = E.Engine(E.Config())
eng2.cfg.inflight_grace = 0
eng2.son = lambda *a, **k: {"records": []}
errors = []
def hammer(add):
    try:
        for i in range(400):
            if add:
                with eng2.lock:
                    eng2._inflight[f"{i:040x}"] = time.time() - 99
            else:
                eng2.active_downloads()
    except Exception as e:
        errors.append(repr(e))
ts = [threading.Thread(target=hammer, args=(i == 0,)) for i in range(6)]
[t.start() for t in ts]; [t.join() for t in ts]
assert not errors, errors
print("  3 ok · 6 threads racing _inflight, no errors")

# --- 4. reaped cap drops the OLDEST, not the alphabetically-first
eng3 = E.Engine(E.Config())
for i in range(2100):
    eng3._remember_reaped(f"zzz-{i:05d}")
eng3._remember_reaped("aaa-newest")
n = eng3._norm                                   # titles are stored normalized
assert n("aaa-newest") in eng3.reaped, "newest entry evicted by an alphabetical cap"
assert n("zzz-00000") not in eng3.reaped, "oldest entry survived"
assert n("zzz-02099") in eng3.reaped, "recent entry evicted"
assert len(eng3.reaped) == 2000, len(eng3.reaped)
print(f"  4 ok · cap keeps newest {len(eng3.reaped)}, drops oldest")

# --- 5. blocklist failure must not defeat the TTL (it put an HTTP call per candidate
#        on the hot path, up to ~2min each)
eng4 = E.Engine(E.Config())
calls = {"n": 0}
def failing(*a, **k):
    calls["n"] += 1
    return {"_error": "HTTP 500"}
eng4.son = failing
for _ in range(50):
    eng4._blocklisted()
assert calls["n"] == 1, f"{calls['n']} blocklist fetches for 50 candidates"
print(f"  5 ok · 50 candidates -> {calls['n']} blocklist fetch")

# --- 6. state files are written atomically (a truncated attempts.json wipes all backoff)
eng5 = E.Engine(E.Config())
eng5.attempts = {"1:2": {"fails": 3, "last": 123.0}}
eng5._save_attempts()
p = os.path.join(eng5.cfg.state_dir, "attempts.json")
assert not os.path.exists(p + ".tmp"), "temp file left behind"
assert eng5._load_attempts() == eng5.attempts
print("  6 ok · atomic write, no temp left, round-trips")


# --- 7. a failed quality-profile fetch must skip the series, not declare every episode
#        unreachable (empty `allowed` makes usable() reject everything)
eng6 = E.Engine(E.Config())
seen = []
def son6(path, method="GET", data=None, timeout=120, attempts=2, ttl=0):
    seen.append(path)
    if path.startswith("/api/v3/series/"):
        return {"id": 1, "title": "Show", "qualityProfileId": 7}
    if path.startswith("/api/v3/qualityprofile"):
        return {"_error": "HTTP 500"}          # transient Sonarr hiccup
    raise AssertionError(f"kept going after the profile failed: {path}")
eng6.son = son6
eng6.attempts = {}            # ignore what test 6 persisted into the shared state dir
eng6.grab_series(1)
assert eng6.state["needs_manual"] == 0, "flagged NEEDS-MANUAL on a profile fetch failure"
assert eng6.attempts == {}, "burned the season into retry backoff"
assert not any("episode" in p for p in seen), seen
print("  7 ok · profile fetch failure skips the series, no backoff, no needs-manual")

print("BUGS OK")
