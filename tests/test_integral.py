"""INTEGRAL / multi-season diagnostics: the detector must catch complete-series naming
as it appears on FR trackers, ignore ordinary season packs and singles, and — critically —
never cause a grab. It is instrumentation, not a feature."""
import sys, os, json, tempfile, pathlib

STATE = tempfile.mkdtemp()
os.environ.update(STATE_DIR=STATE, SEARCH_DELAY="0", GRAB_DELAY="0", AI_TICKETS="no",
                  SONARR_API_KEY="k")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "app"))
import engine as E

RE = E.Engine.INTEGRAL_RE

SHOULD_MATCH = [
    "Show.Name.INTEGRALE.MULTi.1080p.WEB.x264-GRP",
    "Show.Name.Integrale.S01-S08.MULTi.1080p.BluRay",
    "Show Name INTÉGRALE Saisons 1 à 5 FRENCH 1080p",
    "Show.Name.Saisons.1-5.MULTi.1080p",
    "Show.Name.COMPLETE.SERIES.1080p.BluRay.x265",
    "Show.Name.Complete.Seasons.1080p",
    "Show.Name.Seasons.1-8.MULTi.2160p",
    "Coffret.Show.Name.MULTi.1080p",
    "Show.Name.S01-S03.VOSTFR.1080p",
    "Show.Name.S02-04.FRENCH.720p",
]
SHOULD_NOT_MATCH = [
    "Show.Name.S01.MULTi.1080p.WEB.x264-GRP",          # ordinary season pack
    "Show.Name.S01E05.MULTi.1080p.WEB-DL",             # single
    "Show.Name.S01E05-S01E06.VFF.1080p",               # multi-episode, one season
    "Show.Name.2019.S03.TRUEFRENCH.1080p.BluRay",
    "Show.Name.S01.1080p.BluRay.x264-GROUP",
]
for t in SHOULD_MATCH:
    assert RE.search(t), f"missed: {t}"
for t in SHOULD_NOT_MATCH:
    assert not RE.search(t), f"false positive: {t}"
print(f"  detector ok · {len(SHOULD_MATCH)} matched, {len(SHOULD_NOT_MATCH)} correctly ignored")

# --- it must record, and must not grab ---
eng = E.Engine(E.Config())
eng.son = lambda *a, **k: (_ for _ in ()).throw(AssertionError("diagnostics hit the API"))
eng._blocklisted = lambda: set()
grabs = []
eng._grab = lambda r, label: grabs.append(label)

integral = {"guid": "g1", "title": "Show.Name.INTEGRALE.S01-S08.MULTi.1080p", "fullSeason": True,
            "seasonNumber": 1, "rejected": True,
            "rejections": ["Multi-season releases are not supported"],
            "quality": {"quality": {"name": "WEBDL-1080p"}}, "size": 400 * 1024 ** 3,
            "seeders": 12, "languages": [{"name": "French"}], "customFormatScore": 0}
plain = {"guid": "g2", "title": "Show.Name.S03.MULTi.1080p", "fullSeason": True,
         "seasonNumber": 3, "rejected": False, "quality": {"quality": {"name": "WEBDL-1080p"}},
         "size": 20 * 1024 ** 3, "seeders": 40, "languages": [{"name": "French"}],
         "customFormatScore": 0}

eng._note_integral({"id": 1, "title": "Show Name"}, 3, [integral, plain], [plain],
                   {"WEBDL-1080p"})
assert not grabs, f"diagnostics grabbed something: {grabs}"
assert len(eng._integral_batch) == 1, eng._integral_batch
rec = eng._integral_batch[0]
assert rec["title"].startswith("Show.Name.INTEGRALE")
assert rec["rejections"] == ["Multi-season releases are not supported"]
assert "parsed season 1, wanted S3" in rec["droppedBecause"], rec["droppedBecause"]
assert rec["sizeGB"] == 429.5, rec["sizeGB"]
print(f"  records ok · dropped because: {rec['droppedBecause']}")

# the same release resurfacing on another season must not be logged twice
eng._note_integral({"id": 1, "title": "Show Name"}, 4, [integral], [], {"WEBDL-1080p"})
assert len(eng._integral_batch) == 1, "logged the same release twice"

eng._flush_integral()
out = json.load(open(os.path.join(STATE, "integral-candidates.json")))
assert any(r.get("title", "").startswith("Show.Name.INTEGRALE") for r in out), out
assert eng._integral_batch == []
print(f"  flush ok · {len(out)} row(s) in integral-candidates.json")

# INTEGRAL_DIAG=no disables it entirely
eng.cfg.integral_diag = False
eng._integral_seen.clear()
eng._note_integral({"id": 2, "title": "Other"}, 1, [integral], [], {"WEBDL-1080p"})
assert eng._integral_batch == [], "still recording with INTEGRAL_DIAG off"
print("  toggle ok · INTEGRAL_DIAG=no silences it")

print("INTEGRAL OK")
