"""Sonarr completion engine: interactive search, Sonarr-ranked picking (approved releases,
releaseWeight order), season-pack force-grab only when no singles exist, qB per-file
trimming. Importable; driven by app.py's worker thread."""
import json, urllib.request, urllib.parse, urllib.error, re, time, collections, threading, os

VIDEO = (".mkv", ".mp4", ".avi", ".m4v", ".ts", ".mov", ".wmv")
TIER_NAME = {0: "MULTi-VFF", 1: "VFF", 2: "MULTi-FR", 3: "FRdub", 4: "VOSTFR", 5: "VO"}


def env(k, d=None):
    v = os.environ.get(k)
    return v if v not in (None, "") else d


class Config:
    def __init__(self):
        self.sonarr_url = env("SONARR_URL", "http://10.0.1.3:8989").rstrip("/")
        self.sonarr_key = env("SONARR_API_KEY", "")
        self.qb_url     = env("QB_URL", "http://10.0.1.3:1290").rstrip("/")
        self.prowlarr_url = env("PROWLARR_URL", "http://10.0.1.3:9696").rstrip("/")
        self.prowlarr_key = env("PROWLARR_API_KEY", "")
        self.prowlarr_fallback = env("PROWLARR_FALLBACK", "yes").lower() in ("1", "yes", "true")
        self.prowlarr_max_parse = int(env("PROWLARR_MAX_PARSE", "40"))
        self.reap_failed = env("REAP_FAILED", "yes").lower() in ("1", "yes", "true")
        self.reap_stalled = env("REAP_STALLED", "yes").lower() in ("1", "yes", "true")
        self.clear_zombies = env("CLEAR_ZOMBIES", "yes").lower() in ("1", "yes", "true")
        self.ai_tickets = env("AI_TICKETS", "yes").lower() in ("1", "yes", "true")
        self.integral_diag = env("INTEGRAL_DIAG", "yes").lower() in ("1", "yes", "true")
        self.no_seed_public = env("NO_SEED_PUBLIC", "yes").lower() in ("1", "yes", "true")
        self.public_delete_grace = float(env("PUBLIC_DELETE_GRACE_MIN", "10")) * 60
        self.stall_timeout = int(env("STALL_TIMEOUT_MIN", "20")) * 60   # 0-seed grab is dead after this
        self.en_trackers = [x.strip().lower() for x in env("EN_TRACKERS", "pirate bay,nyaa").split(",") if x.strip()]
        self.gap_limit        = int(env("GAP_LIMIT", "151"))
        self.search_delay     = float(env("SEARCH_DELAY", "20"))
        self.grab_delay       = float(env("GRAB_DELAY", "4"))
        # Concurrency throttle: never have more than max_queue downloads active in the
        # Sonarr queue; only add the next grab once an import finishes and frees a slot.
        self.max_queue        = int(env("MAX_QUEUE", "5"))       # 0 disables the throttle
        self.queue_poll       = float(env("QUEUE_POLL", "30"))   # s between queue-depth checks while waiting
        self.inflight_grace   = float(env("INFLIGHT_GRACE", "180"))  # s a just-grabbed hash still holds a slot before the queue shows it
        self.loop_interval    = int(env("LOOP_INTERVAL", "3600"))
        self.trim_interval    = int(env("TRIM_INTERVAL", "120"))
        self.status_refresh   = float(env("STATUS_REFRESH", "20"))   # s between dashboard snapshots
        self.min_single = 40 * 1024 * 1024
        self.min_pack   = 80 * 1024 * 1024
        self.state_dir  = env("STATE_DIR", "/config")


class Engine:
    def __init__(self, cfg, logger=None):
        self.cfg = cfg
        self._log_cb = logger
        self.logbuf = collections.deque(maxlen=600)
        self.lock = threading.Lock()
        self.state = {
            "status": "idle",          # idle | sweeping | searching | trimming | throttled | paused
            "activity": "",
            "last_sweep": None,
            "last_trim": None,
            "last_sweep_ts": 0.0,      # epoch, so the schedule survives a restart
            "last_trim_ts": 0.0,
            "grabbed_total": 0,
            "grabbed_sweep": 0,
            "prowlarr_grabbed": 0,
            "reaped_total": 0,
            "fails": 0,
            "needs_manual": 0,
            "trimmed_total": 0,
            "integral_candidates": 0,  # INTEGRAL/multi-season releases the pack filter dropped
            "sweep_progress": "",
        }
        self._io_warned = False                  # state-dir write failures: warn once, not every save
        self._logn = 0                           # log lines since the last size check (rotation)
        self._son_cache = {}                     # path -> (ts, payload) for opt-in memoized Sonarr GETs
        self._qb_cache = {}                      # path -> (ts, payload) for opt-in memoized qB GETs
        self._load_stats()
        self.attempts = self._load_attempts()
        # normalized titles of reaped bad releases (avoid re-grab). A dict, not a set, so
        # insertion order survives — the cap has to drop the OLDEST, and sorting a set
        # would instead drop whatever happens to sort first.
        self.reaped = {t: 0.0 for t in self._read_json("reaped.json", [])}
        self._pending_bottom = set()             # infohashes of our grabs to push to the END of the qB queue
        self._inflight = {}                      # hash -> ts of grabs not yet visible in the Sonarr queue (slot accounting)
        self._blocked_warned = set()             # titles already flagged NEEDS-MANUAL for a blocked import
        self._trimmed = {}                       # downloadId -> the file set we already deprioritized
        self._tickets_filed = {k: 0.0 for k in self._read_json("tickets_filed.json", [])}
        self._nm_batch = []                      # NEEDS-MANUAL items of the current sweep
        self._integral_seen = set()              # (seriesId, normed title) already noted this sweep
        self._integral_batch = []                # INTEGRAL/multi-season candidates seen this sweep
        self._bl_cache = (0.0, set())            # (ts, {normed sourceTitles}) — Sonarr blocklist, TTL-cached

    # retry backoff: after a season returns nothing usable, wait this long before re-searching
    BACKOFF = [0, 6*3600, 24*3600, 3*86400, 7*86400]   # by fail count: now,6h,1d,3d,7d(cap)
    @classmethod
    def backoff_window(cls, fails):
        return cls.BACKOFF[min(fails, len(cls.BACKOFF) - 1)]

    # ---------- state files ----------
    def _read_json(self, name, default):
        try:
            with open(os.path.join(self.cfg.state_dir, name)) as f:
                return json.load(f)
        except Exception:
            return default

    def _write_json(self, name, obj):
        """Write via a temp file + os.replace. A kill mid-write (Unraid restart, OOM) must
        not leave a truncated state file: a half-written attempts.json parses as garbage,
        _read_json swallows it, and every retry backoff is silently lost — so the next
        sweep re-searches every season and hammers the indexers."""
        path = os.path.join(self.cfg.state_dir, name)
        tmp = path + ".tmp"
        try:
            with open(tmp, "w") as f:
                json.dump(obj, f)
            os.replace(tmp, path)
        except Exception as e:
            if not self._io_warned:            # /config read-only or full: say so once
                self._io_warned = True
                self.log(f"  !! cannot write {name}: {e} (state will not persist)")

    def _load_attempts(self):
        return self._read_json("attempts.json", {})

    def _save_attempts(self):
        self._write_json("attempts.json", self.attempts)

    def _record_attempt(self, key, got, ts):
        if got:
            self.attempts.pop(key, None)          # success -> clear backoff
        else:
            a = self.attempts.get(key, {"fails": 0})
            a["fails"] = a.get("fails", 0) + 1; a["last"] = ts
            self.attempts[key] = a
        self._save_attempts()

    @staticmethod
    def _norm(t):
        return re.sub(r"[^a-z0-9]", "", (t or "").lower())

    def _remember_reaped(self, title):
        self.reaped[self._norm(title)] = time.time()
        for k in list(self.reaped)[:max(0, len(self.reaped) - 2000)]:
            del self.reaped[k]                  # cap growth, oldest first (insertion order)

    def _save_reaped(self):
        self._write_json("reaped.json", list(self.reaped))

    # ---------- AI on-call tickets ----------
    def ticket(self, kind, summary, context=None, key=None):
        """File an issue ticket for the host's AI dispatcher (cron runs Claude Code on
        it — see user script 'AI Issue Dispatcher'). One file per open kind; a
        (kind,key) pair is only ever filed once (persisted), so a recurring condition
        doesn't re-page after being handled."""
        if not self.cfg.ai_tickets:
            return
        try:
            k = f"{kind}:{key or ''}"
            if k in self._tickets_filed:
                return
            d = os.path.join(self.cfg.state_dir, "ai-tickets")
            os.makedirs(d, exist_ok=True)
            path = os.path.join(d, f"{kind}.json")
            if os.path.exists(path):
                return                        # same kind already awaiting dispatch
            with open(path, "w") as f:
                json.dump({"app": "sonarr-completor", "kind": kind, "summary": summary,
                           "context": context or {},
                           "ts": time.strftime("%Y-%m-%dT%H:%M:%S")},
                          f, ensure_ascii=False, indent=1, default=str)
            self._tickets_filed[k] = time.time()
            for old in list(self._tickets_filed)[:max(0, len(self._tickets_filed) - 3000)]:
                del self._tickets_filed[old]    # cap growth, oldest first (insertion order)
            self._write_json("tickets_filed.json", list(self._tickets_filed))
            self.log(f"  AI-TICKET {kind}: {summary[:70]}")
        except Exception as e:
            self.log(f"  ticket() failed: {e}")

    def _blocklisted(self):
        """Normalized titles of releases blocklisted in Sonarr — fed by purgarr's stalled
        purges (BLOCK_STALLED_TORRENTS) and by Sonarr itself. Treated as an extension of
        self.reaped so we never re-grab a release purgarr just purged. TTL-cached (5 min)
        to keep it off the per-candidate hot path; on fetch failure keep the last-known set."""
        ts, cached = self._bl_cache
        if time.time() - ts < 300:
            return cached
        data = self.son("/api/v3/blocklist?page=1&pageSize=2000&sortKey=date&sortDirection=descending")
        if isinstance(data, dict) and "records" in data:
            norms = {self._norm(rec["sourceTitle"]) for rec in data["records"] if rec.get("sourceTitle")}
            self._bl_cache = (time.time(), norms)
            return norms
        # Fetch failed -> keep last-known rather than dropping protection, but ALSO stamp the
        # cache (backdated so we retry in a minute). Without this the TTL never starts and a
        # 500ing blocklist endpoint puts one 2-minute-worst-case HTTP call on the per-candidate
        # hot path — a 300-release season would then take days.
        self._bl_cache = (time.time() - 240, cached)
        return cached

    # ---------- logging / state ----------
    def log(self, msg):
        line = time.strftime("%H:%M:%S ") + msg
        self.logbuf.append(line)
        if self._log_cb:
            self._log_cb(line)
        try:
            path = os.path.join(self.cfg.state_dir, "completor.log")
            self._logn += 1
            if self._logn >= 200:   # rotate at ~5MB, keeping one generation, so months of
                self._logn = 0      # janitor chatter can't quietly fill the appdata share
                if os.path.getsize(path) > 5_000_000:
                    os.replace(path, path + ".1")
            with open(path, "a") as f:
                f.write(line + "\n")
        except Exception:
            pass

    def set(self, **kw):
        with self.lock:
            self.state.update(kw)

    def get_state(self):
        with self.lock:
            return dict(self.state)

    def _save_stats(self):
        with self.lock:
            self._write_json("stats.json", {k: self.state[k] for k in
                                            ("grabbed_total", "fails", "trimmed_total",
                                             "last_sweep", "last_trim", "last_sweep_ts",
                                             "last_trim_ts")})

    def _load_stats(self):
        self.state.update(self._read_json("stats.json", {}))

    # ---------- API ----------
    def son(self, path, method="GET", data=None, timeout=120, attempts=2, ttl=0):
        """ttl>0 memoizes a GET for that many seconds; any non-GET drops the whole memo,
        since it just changed the state the memo describes.

        Non-GETs are never retried. POST /api/v3/release is not idempotent: Sonarr fetches
        the torrent and hands it to qB synchronously, so a slow indexer can blow the 120s
        timeout on a grab Sonarr *did* process — retrying would grab the same release twice,
        burning two MAX_QUEUE slots, and the second timeout would then also mark it failed."""
        if method != "GET":
            attempts = 1
            with self.lock:
                self._son_cache.clear()
        elif ttl:
            with self.lock:
                hit = self._son_cache.get(path)
            if hit and time.time() - hit[0] < ttl:
                return hit[1]
        body = json.dumps(data).encode() if data is not None else None
        req = urllib.request.Request(self.cfg.sonarr_url + path, data=body, method=method,
                                     headers={"X-Api-Key": self.cfg.sonarr_key,
                                              "Content-Type": "application/json"})
        for a in range(attempts):
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    raw = r.read()
                out = json.loads(raw) if raw else None
                if ttl and method == "GET":
                    with self.lock:
                        self._son_cache[path] = (time.time(), out)
                return out
            except urllib.error.HTTPError as e:
                return {"_error": f"HTTP {e.code} {e.read()[:160]!r}"}
            except Exception as e:
                if a == attempts - 1: return {"_error": str(e)}
                time.sleep(4)

    def qb(self, path, data=None, timeout=30, ttl=0):
        """Same memo contract as son(): ttl>0 caches a read, any call carrying a body is a
        mutation and drops the memo."""
        if data is not None:
            with self.lock:
                self._qb_cache.clear()
        elif ttl:
            with self.lock:
                hit = self._qb_cache.get(path)
            if hit and time.time() - hit[0] < ttl:
                return hit[1]
        url = self.cfg.qb_url + path
        body = urllib.parse.urlencode(data).encode() if data else None
        headers = {"Content-Type": "application/x-www-form-urlencoded"} if body else {}
        for a in range(3):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, data=body, headers=headers), timeout=timeout) as r:
                    raw = r.read()
                try: out = json.loads(raw)
                except Exception: out = raw.decode(errors="ignore")
                if ttl and data is None:
                    with self.lock:
                        self._qb_cache[path] = (time.time(), out)
                return out
            except urllib.error.HTTPError as e:
                return {"_error": f"HTTP {e.code}", "_code": e.code}   # don't retry 4xx (avoids dup-add)
            except Exception as e:
                if a == 2: return {"_error": str(e)}
                time.sleep(2)

    # ---------- ranking ----------
    @staticmethod
    def sonarr_rank(r):
        # Sonarr's own prioritized order: /api/v3/release sets releaseWeight to the
        # release's position in Sonarr's decision-engine ranking (quality profile +
        # custom formats + language + protocol/seeders). Lower = what Sonarr would pick.
        return r.get("releaseWeight", 1 << 30)

    def pack_rank(self, r):
        # PACKS prefer French first (Sonarr's CFs miss untagged 'MULTi' releases -> cf=0,
        # letting VOSTFR outrank a French+VO MULTi), then Sonarr's own order as tiebreak.
        return (self.lang_tier(r), self.sonarr_rank(r))

    @staticmethod
    def _season_of(r):
        # Sonarr's scene-mapping-corrected season when present (title-parsed otherwise)
        ms = r.get("mappedSeasonNumber")
        return ms if ms is not None else r.get("seasonNumber")

    # rejection reasons caused by the season being PARTLY OWNED — the only ones the
    # pack force-grab is allowed to bypass (that's exactly why the completor exists).
    # "wasn't requested" = pack contains unmonitored/owned episodes; wrong-season packs
    # also carry it but those are already excluded by the _season_of == sn check.
    BYPASS_REJ = ("upgrade", "existing file", "has a file", "not monitored", "wasn't requested")

    @classmethod
    def pack_forceable(cls, r):
        # every rejection must be an already-own-part-of-it reason; anything else
        # (undersized, quality/language not wanted, min CF score, blocklisted...)
        # Sonarr would reject even for an empty season -> honor it
        return all(any(b in rej.lower() for b in cls.BYPASS_REJ)
                   for rej in (r.get("rejections") or []))

    @staticmethod
    def lang_tier(r):
        # Used ONLY for the Prowlarr fallback (no Sonarr scoring available there) and
        # for log labels. The Sonarr path picks by sonarr_rank (Sonarr's own ordering).
        t = (r.get("title") or "").upper()
        langs = [l.get("name") for l in r.get("languages", [])]
        fr_lang = "French" in langs
        multi  = bool(re.search(r"\bMULTI", t))
        vff    = bool(re.search(r"\b(TRUEFRENCH|VFF)\b", t))
        vostfr = bool(re.search(r"\b(VOSTFR|SUBFR(?:A|ENCH)?|VOST)\b", t))
        frdub  = bool(re.search(r"\b(TRUEFRENCH|VFF|VFI|VFB|VF2|VOF|FRENCH)\b", t)) or fr_lang
        if multi and vff:   return 0   # MULTi VFF — ideal (French VFF + original)
        if vff:             return 1   # VFF (France dub)
        if multi:           return 2   # MULTi (bare MULTi implies French on FR trackers)
        if frdub:           return 3   # other French dub
        if vostfr:          return 4   # original audio + French subs
        return 5                        # VO / English (last)

    def rank_key(self, r):
        return (self.lang_tier(r), 1 if r.get("fullSeason") else 0,
                -(r.get("qualityWeight") or 0), -(r.get("seeders") or 0),
                -(r.get("customFormatScore") or 0))

    def best(self, c):
        return min(c, key=self.rank_key) if c else None

    @staticmethod
    def allowed_qualities(profile):
        s = set()
        for it in profile.get("items", []):
            if it.get("quality") and it.get("allowed"): s.add(it["quality"]["name"])
            for sub in it.get("items", []):
                if sub.get("allowed") and sub.get("quality"): s.add(sub["quality"]["name"])
        return s

    def usable(self, r, allowed, minsize):
        nt = self._norm(r.get("title", ""))
        if nt in self.reaped or nt in self._blocklisted(): return False   # reaped, or blocklisted (purgarr/Sonarr)
        if ((r.get("quality") or {}).get("quality") or {}).get("name") not in allowed: return False
        if (r.get("size") or 0) < minsize: return False
        if r.get("protocol") == "torrent" and (r.get("seeders") or 0) < 1: return False
        # skip releases the Sonarr profile actively rejects (VFQ/VQ/FanSUB/FastSUB/DV = -1000);
        # grabbing them just creates wasteful orphans Sonarr won't import (minFormatScore=0).
        if (r.get("customFormatScore") or 0) < 0: return False
        rej = " ".join(r.get("rejections", [])).lower()
        return not any(b in rej for b in ("sample", "unknown", "unable to parse", "not a valid"))

    @staticmethod
    def covers(r, ep, sn):
        # must be the SAME season; absolute-number match is season-agnostic (unique per series).
        # Prefer Sonarr's mapped numbers (scene-mapping corrected); fall back to title-parsed
        # ones (Prowlarr-fallback synthetic releases only carry the plain fields).
        rs = r.get("mappedSeasonNumber") if r.get("mappedSeasonNumber") is not None else r.get("seasonNumber")
        en = r.get("mappedEpisodeNumbers") or r.get("episodeNumbers") or []
        an = r.get("mappedAbsoluteEpisodeNumbers") or r.get("absoluteEpisodeNumbers") or []
        by_se = (rs == sn) and (ep.get("episodeNumber") in en)
        by_abs = bool(ep.get("absoluteEpisodeNumber")) and ep.get("absoluteEpisodeNumber") in an
        return by_se or by_abs

    # ---------- INTEGRAL / multi-season diagnostics ----------
    # Complete-series naming as it actually appears on FR trackers. Deliberately broad:
    # this is diagnostic only — nothing is ever grabbed off the back of a match.
    # NB: scene names separate words with dots, so every gap is [\s._-]+, not \s+.
    SEP = r"[\s._-]"
    INTEGRAL_RE = re.compile(
        r"(?i)(\bint[ée]grale?\b|\bcoffret\b"
        rf"|\bcomplete?{SEP}+(?:series|seasons?)\b"                         # COMPLETE.SERIES
        rf"|\bS\d{{1,2}}{SEP}*[-–]{SEP}*S?\d{{1,2}}\b"                      # S01-S08 / S01.-.08
        rf"|\bsaisons?{SEP}*\d{{1,2}}{SEP}*(?:[-–]|à|a){SEP}*\d{{1,2}}\b"   # Saisons 1-5 / Saison.1.a.5
        rf"|\bseasons?{SEP}*\d{{1,2}}{SEP}*[-–]{SEP}*\d{{1,2}}\b)")         # Seasons 1-8

    def _note_integral(self, series, sn, rel, kept, allowed):
        """Record complete-series / multi-season releases that the pack filter discarded.

        The filter demands `fullSeason AND _season_of(r) == sn`, so an INTEGRALE spanning
        S01-S08 is invisible for every season except whichever one Sonarr parsed it as.
        Supporting those needs to know what Sonarr actually reports for them — whether it
        parses a season at all, and what it says when it rejects them — so this writes the
        raw fields to $STATE_DIR/integral-candidates.json. It grabs nothing."""
        if not self.cfg.integral_diag:
            return
        kept_guids = {r.get("guid") for r in kept}
        for r in rel:
            title = r.get("title") or ""
            if r.get("guid") in kept_guids or not self.INTEGRAL_RE.search(title):
                continue
            key = (series["id"], self._norm(title))
            if key in self._integral_seen:
                continue                      # same release resurfaces for every season
            self._integral_seen.add(key)
            why = []
            if not r.get("fullSeason"):
                why.append("not fullSeason")
            elif self._season_of(r) != sn:
                why.append(f"parsed season {self._season_of(r)}, wanted S{sn}")
            if not self.pack_forceable(r):
                why.append("rejection not bypassable")
            if not self.usable(r, allowed, self.cfg.min_pack):
                why.append("failed usable()")
            self._integral_batch.append({
                "series": series["title"], "seriesId": series["id"], "seenAtSeason": sn,
                "title": title[:250], "droppedBecause": why,
                "fullSeason": bool(r.get("fullSeason")),
                "seasonNumber": r.get("seasonNumber"),
                "mappedSeasonNumber": r.get("mappedSeasonNumber"),
                "episodeNumbers": r.get("episodeNumbers") or [],
                "rejected": bool(r.get("rejected")),
                "rejections": r.get("rejections") or [],
                "quality": ((r.get("quality") or {}).get("quality") or {}).get("name"),
                "languages": [l.get("name") for l in (r.get("languages") or [])],
                "langTier": TIER_NAME[self.lang_tier(r)],
                "sizeGB": round((r.get("size") or 0) / 1e9, 1),
                "seeders": r.get("seeders"), "indexer": r.get("indexer"),
            })
            self.log(f"  INTEGRAL? [{'; '.join(why) or 'kept-eligible'}] {title[:60]}")

    def _flush_integral(self):
        if not self._integral_batch:
            return
        prev = self._read_json("integral-candidates.json", [])
        prev = prev if isinstance(prev, list) else []
        self._write_json("integral-candidates.json",
                         ([{"sweep": time.strftime("%Y-%m-%d %H:%M")}] +
                          self._integral_batch + prev)[:300])
        self.log(f"  {len(self._integral_batch)} INTEGRAL/multi-season candidate(s) "
                 f"logged to integral-candidates.json")
        self._integral_batch = []

    # ---------- free space (display only) ----------
    def disk_free_gb(self):
        # Use root-folder free space (the library disks /data), NOT /api/v3/diskspace
        # whose min can be a small unrelated mount like /config on the ssd pool.
        roots = self.son("/api/v3/rootfolder")
        if isinstance(roots, list) and roots:
            vals = [r.get("freeSpace", 0) for r in roots if r.get("freeSpace") is not None]
            if vals:
                return min(vals) / 1e9
        ds = self.son("/api/v3/diskspace")
        if isinstance(ds, list):
            data = [d for d in ds if str(d.get("path", "")).startswith("/data")]
            if data:
                return min(d.get("freeSpace", 0) for d in data) / 1e9
        return None

    # ---------- concurrency throttle ----------
    def active_downloads(self, records=None):
        """Number of downloads currently occupying a queue slot = distinct torrents in
        the Sonarr queue (one per downloadId, so a season pack counts once) PLUS any grab
        we just issued that hasn't surfaced in the queue yet. A slot frees only when a
        download finishes importing (its record leaves the queue).

        Pass `records` to reuse a queue fetch the caller already made. _inflight is touched
        by the worker and by app.py's snapshot thread, so every read/expire of it is under
        the lock — an unguarded `del` here raced two ways: KeyError on a double-expire, and
        `RuntimeError: dictionary changed size during iteration` against a concurrent grab."""
        if records is None:
            q = self.son("/api/v3/queue?pageSize=3000", ttl=15)
            records = q.get("records", []) if isinstance(q, dict) else []
        qids = set()
        for r in records:
            dl = (r.get("downloadId") or "").lower()
            if dl:
                qids.add(dl)
        now = time.time()
        with self.lock:
            for h, ts in list(self._inflight.items()):
                if h not in qids and now - ts > self.cfg.inflight_grace:
                    self._inflight.pop(h, None)   # gone too long: imported or failed -> release the slot
            return len(qids | set(self._inflight))

    def wait_for_slot(self, stop_check=lambda: False):
        """Block until fewer than max_queue downloads are active, so the next grab is only
        added once an import frees a slot. Returns False if stopped."""
        if self.cfg.max_queue <= 0:
            return True
        st = self.get_state()
        prev, prev_act = st.get("status"), st.get("activity", "")
        waited = False
        wait_start = time.time()
        while True:
            if stop_check():
                return False
            n = self.active_downloads()
            if n >= self.cfg.max_queue:
                # a wedged queue can only shrink if the janitors run — and in the worker
                # loop they sit AFTER sweep(), which this very wait is blocking. Run ALL of
                # them, not a short-circuiting `or` chain: reap_stalled is the only one that
                # clears 0-seed torrents, which is exactly how a queue wedges hardest.
                self.enforce_public_policy()
                freed = (self.clear_zombie_imports() + self.reap_failed_downloads()
                         + self.reap_stalled_downloads())
                if freed:
                    n = self.active_downloads()
            if n < self.cfg.max_queue:
                if waited:
                    self.log(f"  queue slot free ({n}/{self.cfg.max_queue}) -> next grab")
                    self.set(status=prev, activity=prev_act)
                return True
            if not waited:
                self.log(f"  QUEUE FULL {n}/{self.cfg.max_queue} active -> waiting for an import to finish")
                waited = True
            if time.time() - wait_start > 2700:      # 45 min full despite the janitors
                q = self.son("/api/v3/queue?pageSize=50")
                snap = [{"title": r.get("title", "")[:60], "state": r.get("trackedDownloadState"),
                         "status": r.get("status")} for r in (q.get("records", []) if isinstance(q, dict) else [])][:20]
                self.ticket("wedged-queue",
                            f"queue full {n}/{self.cfg.max_queue} for >45min, janitors can't free a slot",
                            {"queue": snap},
                            key=time.strftime("%Y-%m-%d"))   # at most one page per day
                wait_start = time.time()
            self.set(status="throttled", activity=f"queue full {n}/{self.cfg.max_queue}, waiting")
            time.sleep(self.cfg.queue_poll)

    # ---------- targets ----------
    def queued_episode_ids(self):
        q = self.son("/api/v3/queue?pageSize=3000", ttl=30)   # once per series otherwise
        ids = set()
        for rec in (q.get("records", []) if isinstance(q, dict) else []):
            if rec.get("episodeId"): ids.add(rec["episodeId"])
        return ids

    def list_targets(self, series=None):
        """series with 0 < missing < gap_limit, monitored; fewest-missing first."""
        if series is None:
            series = self.son("/api/v3/series")
        if not isinstance(series, list): return []
        out = []
        for s in series:
            st = s.get("statistics", {})
            miss = st.get("episodeCount", 0) - st.get("episodeFileCount", 0)
            if s.get("monitored") and 0 < miss < self.cfg.gap_limit:
                out.append({"id": s["id"], "title": s["title"], "missing": miss,
                            "have": st.get("episodeFileCount", 0), "want": st.get("episodeCount", 0),
                            "profileId": s["qualityProfileId"], "status": s.get("status")})
        out.sort(key=lambda x: x["missing"])
        return out

    def library_summary(self, series=None, queue_total=None):
        if series is None:
            series = self.son("/api/v3/series")
        if not isinstance(series, list): return {}
        have = want = 0; incomplete = 0; missing = 0
        for s in series:
            if not s.get("monitored"): continue
            st = s.get("statistics", {})
            want += st.get("episodeCount", 0); have += st.get("episodeFileCount", 0)
            m = st.get("episodeCount", 0) - st.get("episodeFileCount", 0)
            if m > 0:
                incomplete += 1; missing += m
        pct = round(100 * have / want, 1) if want else 100.0
        if queue_total is None:
            q = self.son("/api/v3/queue?pageSize=1")
            queue_total = q.get("totalRecords", 0) if isinstance(q, dict) else 0
        return {"have": have, "want": want, "pct": pct, "incomplete": incomplete,
                "missing": missing, "queue": queue_total,
                "free_gb": round(self.disk_free_gb() or 0)}

    def dashboard_snapshot(self):
        """Everything the UI renders, from ONE pass over the Sonarr API.

        Called only by app.py's snapshot thread on a timer — never from a request thread.
        /api/status used to do this work inline, so an open dashboard cost ~84 Sonarr
        requests/minute PER TAB, each able to block for minutes if Sonarr was slow.
        Returns None if Sonarr is unreachable, so the caller can keep serving the last
        good snapshot and mark it stale instead of rendering a library that looks empty."""
        series = self.son("/api/v3/series")
        if not isinstance(series, list):
            return None
        q = self.son("/api/v3/queue?pageSize=3000")
        records = q.get("records", []) if isinstance(q, dict) else []
        total = q.get("totalRecords", len(records)) if isinstance(q, dict) else 0
        return {"library": self.library_summary(series, total),
                "shows": self.list_targets(series),
                "active": self.active_downloads(records)}

    @staticmethod
    def _infohash(r):
        for v in (r.get("infoHash"), r.get("guid"), r.get("magnetUrl"), r.get("_magnet")):
            if not v: continue
            if re.fullmatch(r"[0-9A-Fa-f]{40}", str(v)): return str(v).lower()
            m = re.search(r"btih:([0-9A-Fa-f]{40})", str(v))
            if m: return m.group(1).lower()
        return None

    # ---------- grabbing ----------
    def _grab(self, r, label):
        tier = TIER_NAME[self.lang_tier(r)]
        q = ((r.get("quality") or {}).get("quality") or {}).get("name")
        res = self.son("/api/v3/release", "POST", {"guid": r["guid"], "indexerId": r["indexerId"]})
        ok = isinstance(res, dict) and not res.get("_error")
        self.log(f"  {'GRABBED' if ok else 'FAIL'} [{label}] {tier} {q} seed={r.get('seeders')} :: {r.get('title','')[:70]}")
        h = self._infohash(r) if ok else None          # Sonarr adds async -> push to bottom on next cycle
        with self.lock:
            if ok:
                self.state["grabbed_total"] += 1; self.state["grabbed_sweep"] += 1
                if h:
                    self._pending_bottom.add(h)
                    self._inflight[h] = time.time()    # hold a queue slot until it surfaces / imports
            else:
                self.state["fails"] += 1
        return ok

    # ---------- Prowlarr fallback (when Sonarr's search finds nothing) ----------
    def prowlarr(self, path):
        req = urllib.request.Request(self.cfg.prowlarr_url + path,
                                     headers={"X-Api-Key": self.cfg.prowlarr_key})
        for a in range(2):
            try:
                with urllib.request.urlopen(req, timeout=90) as r:
                    return json.loads(r.read())
            except Exception as e:
                if a == 1: return {"_error": str(e)}
                time.sleep(3)

    def _parse_release(self, title):
        p = self.son("/api/v3/parse?title=" + urllib.parse.quote(title))
        return p if isinstance(p, dict) and not p.get("_error") else None

    def _magnet_of(self, r):
        g = r.get("guid") or ""
        if g.startswith("magnet:"): return g
        for u in (r.get("magnetUrl"), r.get("downloadUrl")):
            if u and u.startswith("magnet:"): return u
        for u in (r.get("magnetUrl"), r.get("downloadUrl")):   # Prowlarr proxy link (rewrite localhost)
            if u:
                return (u.replace("http://localhost:9696", self.cfg.prowlarr_url)
                         .replace("http://127.0.0.1:9696", self.cfg.prowlarr_url))
        return None

    def _grab_qb(self, rel, label):
        tier = TIER_NAME[self.lang_tier(rel)]
        q = ((rel.get("quality") or {}).get("quality") or {}).get("name")
        magnet = rel.get("_magnet")
        if not magnet:
            self.log(f"  FAIL(prowlarr,no-link) [{label}]"); return False
        add = {"urls": magnet, "category": "tv-sonarr"}
        if rel.get("_indexer"):
            add["tags"] = rel["_indexer"]        # record source tracker so the reaper can identify it
        res = self.qb("/api/v2/torrents/add", add)
        ok = ((isinstance(res, dict) and (res.get("success_count", 0) >= 1 or res.get("_code") == 409))
              or (isinstance(res, str) and "ok" in res.lower()))
        ids = []
        if ok:
            if isinstance(res, dict):
                ids = [h.lower() for h in (res.get("added_torrent_ids") or [])]
            if not ids:
                # qB can answer with a plain "Ok." body (the success check above accepts it)
                # or omit the id list — derive the hash from the magnet instead, otherwise the
                # grab silently holds no MAX_QUEUE slot and never gets pushed down the queue.
                h = self._infohash(rel)
                ids = [h] if h else []
            if ids:                              # qB sometimes adds stopped -> explicitly start; push to END
                self.qb("/api/v2/torrents/start", {"hashes": "|".join(ids)})
                self.qb("/api/v2/torrents/bottomPrio", {"hashes": "|".join(ids)})
        self.log(f"  {'GRABBED(prowlarr)' if ok else 'FAIL(prowlarr)'} [{label}] {tier} {q} "
                 f"seed={rel.get('seeders')} :: {rel.get('title','')[:62]}")
        with self.lock:
            if ok:
                self.state["grabbed_total"] += 1; self.state["grabbed_sweep"] += 1
                self.state["prowlarr_grabbed"] += 1
                self._pending_bottom.update(ids)
                for h in ids:
                    self._inflight[h] = time.time()   # hold a queue slot until it surfaces / imports
            else:
                self.state["fails"] += 1
        return ok

    def prowlarr_fallback(self, series, sn, need, allowed, stop_check, raw):
        # ALWAYS a set of covered episode ids — the caller does `ep["id"] not in <result>`,
        # so returning a bool here (the old `return False`) raised TypeError and killed the
        # worker thread outright. Prowlarr returning nothing is routine, not exceptional.
        if not raw: return set()
        parsed, count = [], 0
        for r in sorted(raw, key=lambda x: -(x.get("seeders") or 0)):
            if count >= self.cfg.prowlarr_max_parse: break
            t = r.get("title", "")
            nt = self._norm(t)
            if nt in self.reaped or nt in self._blocklisted(): continue   # reaped, or blocklisted (purgarr/Sonarr)
            if not re.search(rf"(?i)(^|[^0-9])S0*{sn}(E\d|[^0-9]|$)", t):
                continue                                    # coarse season pre-filter (limit parse calls)
            count += 1
            p = self._parse_release(t)
            if not p: continue
            if (p.get("series") or {}).get("id") != series["id"]:  # Sonarr can't map -> would not import
                continue
            pi = p.get("parsedEpisodeInfo") or {}
            if pi.get("seasonNumber") != sn: continue
            qobj = pi.get("quality") or {}
            if qobj.get("quality", {}).get("name") not in allowed: continue
            if r.get("protocol") == "torrent" and (r.get("seeders") or 0) < 1: continue
            magnet = self._magnet_of(r)
            if not magnet: continue
            qq = qobj.get("quality", {})
            parsed.append({"title": t, "fullSeason": bool(pi.get("fullSeason")), "seasonNumber": sn,
                           "episodeNumbers": pi.get("episodeNumbers") or [],
                           "absoluteEpisodeNumbers": pi.get("absoluteEpisodeNumbers") or [],
                           "quality": qobj, "qualityWeight": qq.get("resolution", 0) or qq.get("id", 0),
                           "seeders": r.get("seeders") or 0, "protocol": r.get("protocol"),
                           "languages": pi.get("languages") or [], "customFormatScore": 0,
                           "_magnet": magnet, "_indexer": r.get("indexer") or ""})
        covered = set()
        if not parsed: return covered
        packs = [r for r in parsed if r["fullSeason"]]
        singles = [r for r in parsed if not r["fullSeason"]]
        # same policy as the Sonarr path: singles first, pack ONLY when some episode has
        # no single. (No Sonarr scoring here — parse gives no releaseWeight — so ranking
        # falls back to the lang-tier key.)
        plan, nosingle = [], []
        for ep in need:
            sc = [r for r in singles if self.covers(r, ep, sn)]
            if sc: plan.append((ep, self.best(sc)))
            else:  nosingle.append(ep)
        if nosingle and packs:
            if not self.wait_for_slot(stop_check): return covered
            if self._grab_qb(self.best(packs),
                             f"{series['title']} S{sn} PACK[prowlarr](no single E{nosingle[0].get('episodeNumber')})"):
                covered.update(e["id"] for e in need)
                return covered   # pack covers the whole season
            time.sleep(self.cfg.grab_delay)
        done = set()   # a multi-episode release covering several eps is grabbed ONCE
        for ep, b in plan:
            if stop_check(): break
            if b["_magnet"] in done:
                covered.add(ep["id"]); continue
            if not self.wait_for_slot(stop_check): break
            if self._grab_qb(b, f"{series['title']} S{sn}E{ep.get('episodeNumber')}[prowlarr]"):
                covered.add(ep["id"]); done.add(b["_magnet"])
            time.sleep(self.cfg.grab_delay)
        return covered

    def grab_series(self, series_id, stop_check=lambda: False):
        s = self.son(f"/api/v3/series/{series_id}")
        if not isinstance(s, dict) or s.get("_error"):
            return
        # The whole selection flow is gated on this profile: usable() drops anything whose
        # quality isn't in `allowed`. A failed fetch returns {"_error": ...}, which is still
        # a dict, so allowed_qualities() quietly yielded an EMPTY set — every release then
        # looked unusable and the series was reported as having no release anywhere, with
        # every episode flagged NEEDS-MANUAL, the season pushed into escalating backoff
        # (6h/1d/3d/7d) and an AI ticket filed. Skip the series instead; next sweep retries.
        prof = self.son(f"/api/v3/qualityprofile/{s['qualityProfileId']}", ttl=300)
        allowed = self.allowed_qualities(prof) if isinstance(prof, dict) else set()
        if not allowed:
            why = prof.get("_error") if isinstance(prof, dict) else "unreadable"
            self.log(f"  SKIP {s['title']}: quality profile {s['qualityProfileId']} "
                     f"unavailable ({why or 'no allowed qualities'})")
            return
        eps = self.son(f"/api/v3/episode?seriesId={series_id}")
        if not isinstance(eps, list): return
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        inq = self.queued_episode_ids()
        seasons = {}
        for e in eps:
            sn = e.get("seasonNumber", 0)
            if sn == 0: continue
            seasons.setdefault(sn, {"own": 0, "need": []})
            if e.get("hasFile"): seasons[sn]["own"] += 1
            elif e.get("monitored") and e.get("airDateUtc") and e["airDateUtc"] < now:
                seasons[sn]["need"].append(e)
        todo = {sn: v for sn, v in seasons.items() if v["need"]}
        if not todo: return
        self.log(f"== {s['title']} (missing {sum(len(v['need']) for v in todo.values())}) ==")
        now_ts = time.time()
        prow_raw = None   # lazily fetched once per series (only if Sonarr finds nothing)
        for sn in sorted(todo):
            if stop_check(): return
            need = [e for e in todo[sn]["need"] if e["id"] not in inq]
            if not need: continue
            key = f"{series_id}:{sn}"
            a = self.attempts.get(key)
            if a and (now_ts - a.get("last", 0)) < self.backoff_window(a.get("fails", 0)):
                continue   # in retry-backoff window -> skip search (don't hammer indexers)
            self.set(activity=f"{s['title']} S{sn}")
            rel = self.son(f"/api/v3/release?seriesId={series_id}&seasonNumber={sn}", attempts=1, timeout=150)
            time.sleep(self.cfg.search_delay)
            if isinstance(rel, dict) and rel.get("_error"):
                self.log(f"  S{sn} search error: {rel['_error']}")
                self._record_attempt(key, False, now_ts)
                with self.lock: self.state["needs_manual"] += len(need)
                continue
            rel = rel or []
            # CRITICAL: only releases Sonarr itself mapped to THIS series. Indexers return
            # look-alike shows (e.g. "Monster" -> Monarch/DAHMER packs) and covers() only
            # checks numbers — without this, wrong-show releases get force-grabbed.
            rel = [r for r in rel if r.get("mappedSeriesId") == series_id]
            # only this season's packs (indexers return other seasons' packs in the results),
            # and only ones whose rejections are all bypassable (partly-owned-season reasons)
            packs = [r for r in rel if r.get("fullSeason") and self._season_of(r) == sn
                     and self.pack_forceable(r) and self.usable(r, allowed, self.cfg.min_pack)]
            # singles: only releases Sonarr APPROVES (rejected=false) — pick as Sonarr would
            singles = [r for r in rel if not r.get("fullSeason") and not r.get("rejected")
                       and self.usable(r, allowed, self.cfg.min_single)]
            apacks = [r for r in packs if not r.get("rejected")]
            self._note_integral(s, sn, rel, packs, allowed)   # diagnostic only, grabs nothing

            # --- Sonarr path: pick exactly what Sonarr would (approved, releaseWeight order).
            # ONE exception: an episode with no single release but a season pack available —
            # Sonarr rejects the pack because part of the season is already on disk, so we
            # force-grab it and let the qB trimmer skip the episodes we already have.
            got_any = False
            unmet = []
            if apacks:
                # Sonarr itself approves this pack (e.g. whole season missing) -> take it
                if not self.wait_for_slot(stop_check): return
                if self._grab(min(apacks, key=self.pack_rank),
                              f"{s['title']} S{sn} PACK ({len(need)} miss/own {todo[sn]['own']})"):
                    got_any = True
                else:
                    unmet = list(need)   # pack grab failed -> let Prowlarr try
                time.sleep(self.cfg.grab_delay)
            else:
                plan, nosingle = [], []
                for ep in need:
                    sc = [r for r in singles if self.covers(r, ep, sn)]
                    if sc: plan.append((ep, min(sc, key=self.sonarr_rank)))
                    else:  nosingle.append(ep)
                if nosingle and packs:
                    # the one bypass: no single for some episode(s) -> force the rejected pack
                    if not self.wait_for_slot(stop_check): return
                    if self._grab(min(packs, key=self.pack_rank),
                                  f"{s['title']} S{sn} PACK(no single E{nosingle[0].get('episodeNumber')})"):
                        got_any = True
                        plan, nosingle = [], []   # pack covers the whole season
                    time.sleep(self.cfg.grab_delay)
                done = set()   # a multi-episode release covering several eps is grabbed ONCE
                failed = []
                for ep, b in plan:
                    if stop_check(): return
                    if b["guid"] in done: continue
                    if not self.wait_for_slot(stop_check): return
                    if self._grab(b, f"{s['title']} S{sn}E{ep.get('episodeNumber')}"):
                        got_any = True; done.add(b["guid"])
                    else:
                        failed.append(ep)   # the grab ERRORED — the episode is still missing.
                    time.sleep(self.cfg.grab_delay)   # without this it vanished silently: no
                unmet = nosingle + failed             # Prowlarr retry, no NEEDS-MANUAL, no ticket

            # --- Prowlarr fallback for whatever Sonarr's search couldn't cover ---
            if unmet and self.cfg.prowlarr_fallback and self.cfg.prowlarr_key:
                if prow_raw is None:
                    self.set(activity=f"{s['title']} (Prowlarr search)")
                    pr = self.prowlarr("/api/v1/search?" +
                                       urllib.parse.urlencode({"query": s["title"], "type": "search"}))
                    prow_raw = pr if isinstance(pr, list) else []
                    time.sleep(self.cfg.search_delay)
                covered = self.prowlarr_fallback(s, sn, unmet, allowed, stop_check, prow_raw)
                if covered: got_any = True
                unmet = [e for e in unmet if e["id"] not in covered]

            for ep in unmet:
                with self.lock: self.state["needs_manual"] += 1
                self.log(f"  NEEDS-MANUAL {s['title']} S{sn}E{ep.get('episodeNumber')} (no release: Sonarr+Prowlarr)")
                self._nm_batch.append(f"{s['title']} S{sn}E{ep.get('episodeNumber')}")
            # stamp NOW, not now_ts: a series with many seasons can take hours (search_delay
            # + queue waits), and anchoring the backoff to the series start would let late
            # seasons come out of backoff early.
            self._record_attempt(key, got_any, time.time())

    def sweep(self, stop_check=lambda: False):
        self.set(status="sweeping", grabbed_sweep=0, needs_manual=0)
        self._integral_seen = set(); self._integral_batch = []
        self.enforce_public_policy()   # a sweep can run for hours; don't let publics seed meanwhile
        targets = self.list_targets()
        self.log(f"SWEEP start: {len(targets)} incomplete shows")
        completed = True
        for i, t in enumerate(targets, 1):
            if stop_check():
                self.log("sweep stopped"); completed = False; break
            self.set(sweep_progress=f"{i}/{len(targets)}")
            self.grab_series(t["id"], stop_check)
        self.set(last_sweep=time.strftime("%Y-%m-%d %H:%M"), last_sweep_ts=time.time(),
                 activity="", sweep_progress="")
        self._save_stats()
        if self.get_state()["status"] == "sweeping":
            self.set(status="idle")
        self.log(f"SWEEP done: grabbed {self.get_state()['grabbed_sweep']} this pass")
        self.set(integral_candidates=len(self._integral_seen))
        self._flush_integral()
        if self._nm_batch:
            items = sorted(set(self._nm_batch))
            self.ticket("no-release",
                        f"{len(items)} episode(s) with no release on Sonarr or Prowlarr",
                        {"episodes": items[:200]},
                        key="|".join(items)[:500])
            self._nm_batch = []
        return completed

    # ---------- reap failed EN-tracker downloads ----------
    def _is_en_source(self, src):
        s = (src or "").lower()
        return any(en in s for en in self.cfg.en_trackers)

    def clear_zombie_imports(self):
        """Drop 'zombie' queue records: a completed download stuck importBlocked whose
        episodes are ALL on disk already. Happens on every trimmed season pack — Sonarr
        expects the whole season from the release ('one or more episodes ... were not
        imported'), imports the missing eps, then parks the record importBlocked forever.
        Each zombie eats a MAX_QUEUE slot, so enough of them freeze all grabbing.
        Removed from the Sonarr queue ONLY — the torrent keeps seeding in qB, and a
        removed record does not reappear on the next RefreshMonitoredDownloads
        (verified live 2026-07-11). Blocked records with episodes genuinely missing are
        left alone (reap_failed handles EN trackers; the rest are flagged NEEDS-MANUAL)."""
        if not self.cfg.clear_zombies: return 0
        q = self.son("/api/v3/queue?pageSize=3000&includeEpisode=true", ttl=15)
        if not isinstance(q, dict): return 0
        bydl = collections.defaultdict(list)
        for r in q.get("records", []):
            if r.get("downloadId"): bydl[r["downloadId"]].append(r)
        cleared = 0; ep_cache = {}
        for dl, recs in bydl.items():
            if not all(r.get("status") == "completed"
                       and r.get("trackedDownloadState") in ("importBlocked", "importFailed")
                       and r.get("trackedDownloadStatus") == "warning" for r in recs):
                continue                     # still downloading / importing -> not a zombie
            title = recs[0].get("title", "")
            # the queue's embedded episode objects go stale (seen 2/24 hasFile long after
            # all 24 imported) -> confirm any hasFile=false against the live episode endpoint
            missing = False
            for r in recs:
                e = r.get("episode") or {}
                if e.get("hasFile"):
                    continue
                sid, sn, epid = r.get("seriesId"), e.get("seasonNumber"), r.get("episodeId") or e.get("id")
                if sid is None or sn is None or epid is None:
                    missing = True; break
                if (sid, sn) not in ep_cache:
                    eps = self.son(f"/api/v3/episode?seriesId={sid}&seasonNumber={sn}")
                    ep_cache[(sid, sn)] = {x["id"]: bool(x.get("hasFile"))
                                           for x in (eps if isinstance(eps, list) else [])}
                if not ep_cache[(sid, sn)].get(epid):
                    missing = True; break
            if missing:
                if title not in self._blocked_warned:
                    self._blocked_warned.add(title)
                    self.log(f"  NEEDS-MANUAL import blocked, episodes still missing: {title[:60]}")
                    msgs = [x for m in recs[0].get("statusMessages", []) for x in m.get("messages", [])]
                    self.ticket("import-blocked",
                                f"import blocked, episodes still missing: {title[:80]}",
                                {"title": title, "downloadId": dl, "seriesId": recs[0].get("seriesId"),
                                 "statusMessages": sorted(set(msgs))[:10]},
                                key=title)
                continue                     # genuinely missing something -> not ours to clear
            # deleting ONE record stops tracking the whole downloadId (all records drop)
            self.son(f"/api/v3/queue/{recs[0]['id']}?removeFromClient=false&blocklist=false", "DELETE")
            self.log(f"  CLEARED(zombie: all eps on disk, keeps seeding) {title[:55]}")
            cleared += 1
        return cleared

    def enforce_public_policy(self):
        """Public torrents (qB private=false) never seed: STOP them the moment the
        download completes, and once the download has left the Sonarr queue (imported,
        or cleared as a zombie) delete torrent + files. The library copy is a
        hardlink/copy so it survives; private-tracker torrents are never touched.
        NEVER use setShareLimits for this — qB's limit-reached action on this box is
        'remove torrent AND delete content', which nukes a not-yet-imported download
        (verified live 2026-07-11: a capped donor was deleted with its files)."""
        if not self.cfg.no_seed_public: return 0
        tors = self.qb("/api/v2/torrents/info?category=tv-sonarr", ttl=15)
        if not isinstance(tors, list): return 0
        pub = [t for t in tors if t.get("private") is False and t.get("hash")]
        if not pub: return 0
        stop = [t["hash"] for t in pub if (t.get("progress") or 0) >= 1.0
                and t.get("state") not in ("stoppedUP", "pausedUP")]
        if stop:
            self.qb("/api/v2/torrents/stop", {"hashes": "|".join(stop)})
            self.log(f"  NO-SEED stopped {len(stop)} completed public torrent(s)")
        q = self.son("/api/v3/queue?pageSize=3000", ttl=15)
        if not isinstance(q, dict): return 0
        inq = {(r.get("downloadId") or "").lower() for r in q.get("records", [])}
        now = time.time(); deleted = 0
        for t in pub:
            if (t.get("progress") or 0) < 1.0: continue      # still downloading
            if t["hash"].lower() in inq: continue            # import not finished yet
            if now - (t.get("completion_on") or now) < self.cfg.public_delete_grace:
                continue                                     # grace: let the import land
            self.qb("/api/v2/torrents/delete", {"hashes": t["hash"], "deleteFiles": "true"})
            self.log(f"  DELETED(public, import done) {t.get('name','')[:55]}")
            deleted += 1
        return deleted

    def reap_failed_downloads(self):
        """Delete + blocklist import-failed downloads from EN trackers (TPB/Nyaa), so the
        completor grabs a different release next sweep. src = Sonarr indexer or qB tag."""
        if not self.cfg.reap_failed: return 0
        q = self.son("/api/v3/queue?pageSize=2000", ttl=15)
        if not isinstance(q, dict): return 0
        reaped = 0
        seen = set()   # the queue holds one record PER EPISODE; deleting any one of them
        for r in q.get("records", []):   # stops tracking the whole download, so act once
            dl0 = r.get("downloadId")
            if dl0 and dl0 in seen:
                continue
            status = r.get("trackedDownloadStatus")
            state = r.get("trackedDownloadState")
            # import-stage failure only (not a still-downloading / stalled torrent)
            import_fail = status == "error" or state in (
                "importBlocked", "importFailed", "importPending", "failedPending", "failed")
            if not (import_fail and status in ("warning", "error")):
                continue
            src = (r.get("indexer") or "").lower()
            dl = r.get("downloadId")
            if not src and dl:                                   # Prowlarr-added -> source is in qB tag
                info = self.qb(f"/api/v2/torrents/info?hashes={dl.lower()}")
                if isinstance(info, list) and info:
                    src = (info[0].get("tags") or "").lower()
            if not self._is_en_source(src):
                continue
            if dl0: seen.add(dl0)
            self._remember_reaped(r.get("title", ""))
            self.son(f"/api/v3/queue/{r['id']}?removeFromClient=true&blocklist=true", "DELETE")
            self.log(f"  REAPED(EN import-fail) [{src.strip()[:20]}] {r.get('title','')[:55]}")
            reaped += 1
        if reaped:
            self._save_reaped()
            with self.lock: self.state["reaped_total"] += reaped
        return reaped

    def reap_stalled_downloads(self):
        """Delete + blocklist our grabs that have NO seeders and aren't progressing, so a stuck
        0-seed release doesn't sit in qB forever — the completor re-searches a seeded one next
        sweep. Complements reap_failed_downloads (which only covers the import stage). Scoped to
        EN-tracker grabs (our own) so it never touches Sonarr's native downloads."""
        if not self.cfg.reap_stalled:
            return 0
        tors = self.qb("/api/v2/torrents/info?category=tv-sonarr", ttl=15)
        if not isinstance(tors, list):
            return 0
        now = time.time()
        dead = {}
        for t in tors:
            if (t.get("progress", 0) or 0) >= 1.0:      continue   # complete
            if (t.get("num_complete", 0) or 0) > 0:     continue   # a seed exists -> can still finish
            if (t.get("dlspeed", 0) or 0) > 0:          continue   # still pulling bytes
            if (now - (t.get("added_on", 0) or now)) < self.cfg.stall_timeout: continue
            dead[(t.get("hash") or "").lower()] = t
        if not dead:
            return 0
        q = self.son("/api/v3/queue?pageSize=5000&includeUnknownSeriesItems=true", ttl=15)
        if not isinstance(q, dict):
            return 0
        reaped = 0
        seen = set()   # one record per episode; one DELETE drops them all (see reap_failed)
        for r in q.get("records", []):
            dl = (r.get("downloadId") or "").lower()
            if dl not in dead or dl in seen:
                continue
            src = (r.get("indexer") or dead[dl].get("tags") or "").lower()
            if not self._is_en_source(src):             # only our EN-tracker grabs
                continue
            seen.add(dl)
            self._remember_reaped(r.get("title", ""))
            self.son(f"/api/v3/queue/{r['id']}?removeFromClient=true&blocklist=true", "DELETE")
            self.log(f"  REAPED(stalled 0-seed) [{src.strip()[:20]}] {r.get('title','')[:55]}")
            reaped += 1
        if reaped:
            self._save_reaped()
            with self.lock:
                self.state["reaped_total"] += reaped
        return reaped

    def qb_push_bottom(self):
        """Keep our completor grabs at the END of the qB queue (below other downloads)."""
        with self.lock:
            hashes = list(self._pending_bottom)
        if not hashes: return
        self.qb("/api/v2/torrents/bottomPrio", {"hashes": "|".join(hashes)})
        # prune: drop hashes no longer actively downloading (done/imported/removed)
        info = self.qb("/api/v2/torrents/info?category=tv-sonarr", ttl=15)
        if isinstance(info, list):
            active = {t["hash"].lower() for t in info
                      if t.get("state") in ("downloading", "queuedDL", "stalledDL", "metaDL", "stoppedDL")}
            with self.lock:
                self._pending_bottom &= active

    # ---------- qB pack trim ----------
    @staticmethod
    def eps_in_name(name):
        b = name.rsplit("/", 1)[-1]
        m = re.search(r"[Ss](\d{1,3})[ ._-]?((?:[Ee]\d{1,4}){1,3})", b)
        if m:
            return int(m.group(1)), [int(x) for x in re.findall(r"[Ee](\d{1,4})", m.group(2))]
        m = re.search(r"\b(\d{1,2})x(\d{1,3})\b", b)
        if m: return int(m.group(1)), [int(m.group(2))]
        return None, []

    def trim_packs(self):
        self.set(status="trimming")
        q = self.son("/api/v3/queue?pageSize=3000&includeEpisode=true", ttl=15)
        if not isinstance(q, dict):
            self.set(status="idle"); return 0
        bytorr = collections.defaultdict(lambda: {"series": None, "seasons": set()})
        for r in q.get("records", []):
            dl = r.get("downloadId")
            if not dl: continue
            e = r.get("episode") or {}
            bytorr[dl]["series"] = r.get("seriesId")
            if e.get("seasonNumber") is not None:
                bytorr[dl]["seasons"].add(e["seasonNumber"])
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        trimmed = 0; miss_cache = {}
        for dl, info in bytorr.items():
            sid = info["series"]
            if not sid or not info["seasons"]: continue
            wanted = set()
            for sn in info["seasons"]:
                key = (sid, sn)
                if key not in miss_cache:
                    eps = self.son(f"/api/v3/episode?seriesId={sid}&seasonNumber={sn}")
                    miss_cache[key] = {e["episodeNumber"] for e in (eps if isinstance(eps, list) else [])
                                       if not e.get("hasFile") and e.get("monitored")
                                       and e.get("airDateUtc") and e["airDateUtc"] < now}
                for ep in miss_cache[key]:
                    wanted.add((sn, ep))
            if not wanted: continue
            # Trimming doesn't change the file NAMES, so without a memory the same torrent
            # matched again every 120s: a redundant files+filePrio round-trip per tick, a
            # TRIMMED log line per tick, and trimmed_total counting one pack hundreds of times.
            wkey = frozenset(wanted)
            if self._trimmed.get(dl) == wkey:
                continue
            files = self.qb(f"/api/v2/torrents/files?hash={dl.lower()}")
            if not isinstance(files, list) or len(files) < 2: continue
            skip, keep_hit = [], False
            for f in files:
                name = f.get("name", ""); is_vid = name.lower().endswith(VIDEO)
                sN, es = self.eps_in_name(name)
                fid = f.get("index", f.get("id"))
                if sN is not None and es:
                    if any((sN, e) in wanted for e in es): keep_hit = True
                    else: skip.append(fid)
                elif not is_vid:
                    skip.append(fid)
                # unparseable video -> keep (safety)
            if not keep_hit or not skip:
                self._trimmed[dl] = wkey     # nothing to do for this missing set; don't re-fetch
                continue
            res = self.qb("/api/v2/torrents/filePrio",
                          {"hash": dl.lower(), "id": "|".join(str(i) for i in skip if i is not None),
                           "priority": 0})
            if not (isinstance(res, dict) and res.get("_error")):
                self._trimmed[dl] = wkey
                trimmed += 1
                self.log(f"  TRIMMED {dl[:10]} skip {len(skip)}/{len(files)} files")
        self._trimmed = {d: v for d, v in self._trimmed.items() if d in bytorr}   # drop departed torrents
        with self.lock:
            self.state["trimmed_total"] += trimmed
            self.state["last_trim"] = time.strftime("%Y-%m-%d %H:%M")
            self.state["last_trim_ts"] = time.time()
        self._save_stats()
        if self.get_state()["status"] == "trimming":
            self.set(status="idle")
        return trimmed
