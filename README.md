# Sonarr Completor

[![build](https://github.com/n0de0ne/sonarr-completor/actions/workflows/docker.yml/badge.svg)](https://github.com/n0de0ne/sonarr-completor/actions/workflows/docker.yml)

Huntarr-style TV completion for Sonarr, packaged as a small Docker container with a web dashboard.

## What it does
- **Finds every incomplete show** (monitored, `0 < missing < GAP_LIMIT` so bottomless daily/reality shows are skipped).
- **Picks exactly what Sonarr would**: only releases Sonarr maps to the series (`mappedSeriesId`) and approves (`rejected=false`), ranked by Sonarr's own `releaseWeight` (quality profile + custom formats + language). Grabbed via `POST /release`.
- **ONE deliberate bypass:** an episode with **no single release but a season pack available** — Sonarr rejects the pack (season already partly on disk), so the completor force-grabs it and the qB trimmer skips the episodes already owned. Singles are always preferred when they exist.
- **Packs rank French-first** (`MULTi-VFF > VFF > MULTi > FRdub > VOSTFR > VO`, Sonarr order as tiebreak) because Sonarr's CFs miss untagged `MULTi` releases (cf=0), letting VOSTFR outrank a French+VO MULTi.
- **qB per-file trimming:** when a pack is grabbed to fill a partial season, sets qBittorrent file priorities so **only the missing episodes download** (qB still marks the torrent complete → Sonarr imports normally).
- **Zombie-queue janitor:** a trimmed/partial pack always ends `importBlocked` in Sonarr ("one or more episodes expected in this release were not imported") after the missing eps import — Sonarr never clears it, and each one eats a `MAX_QUEUE` slot until grabbing freezes. `clear_zombie_imports` drops those records (queue-only — the torrent keeps seeding) once **every** episode of the download is on disk; it runs on the janitor tick *and* from inside the queue-full wait, so a wedged queue self-heals. Blocked records with episodes genuinely missing are left (EN-tracker ones get reaped, the rest are logged `NEEDS-MANUAL`). Disable with `CLEAR_ZOMBIES=no`.
- **Continuous loop** (self-heals removed/failed grabs) + **concurrency throttle** (never more than `MAX_QUEUE` downloads active).
- **AI on-call tickets** (`AI_TICKETS=yes`): when something needs a brain — queue wedged >45 min despite the janitors (`wedged-queue`), an import blocked with episodes genuinely missing (`import-blocked`), episodes with no release anywhere (`no-release`, aggregated per sweep) — a deduped JSON ticket is written to `/config/ai-tickets/`. The host's **AI Issue Dispatcher** user script (cron */10) runs Claude Code headless on each ticket to diagnose/fix within guardrails and reports via Unraid notifications. Each (kind,key) pages once ever (`/config/tickets_filed.json`).

## UI — port 8088
Library completion %, episodes have/missing, incomplete-show count, download queue, free space; per-show table with **search-now**; live log; **Run / Stop / Trim** buttons. `GET /healthz` is a dependency-free liveness probe (no upstream calls).

The host depends on how you deploy — see below.

## Networking
qB has `LocalHostAuth=false` and authenticates by `AuthSubnetWhitelist` (10.0.0.0/8), so the container needs an address inside 10.0.0.0/8. Two ways to get one, both in use:
- **docker-compose** — joins the existing `br0` network with its own LAN IP `10.0.1.30`. No `ports:` mapping is needed (or present): the container is directly on the LAN, so the UI is at **http://10.0.1.30:8088**.
- **Unraid template** (`/boot/config/plugins/dockerMan/templates-user/my-sonarr-completor.xml`) — host network, sharing the server IP, so the UI is at **http://10.0.1.3:8088**.

Either way it reaches Sonarr (8989), qB (1290) and Prowlarr (9696) by API.

## Build / run
```bash
docker compose build && docker compose up -d      # from the repo root
```
After editing code, rebuild and recreate the container (Unraid: Docker tab → sonarr-completor → force update won't rebuild a local image; rebuild via the command above, then restart).

### Or pull the image CI builds
Every push to `main` publishes to GHCR, so the Unraid box can pull instead of building:
```bash
docker pull ghcr.io/n0de0ne/sonarr-completor:latest
```
Tags: `latest` (main), `sha-<short>` for a specific commit, and `1.2` / `1.2.3` if you push a
`v*` tag. In `docker-compose.yml` drop `build:` and set
`image: ghcr.io/n0de0ne/sonarr-completor:latest`; on Unraid put that in the template's
Repository field. The package is private by default — make it public, or
`docker login ghcr.io` with a PAT that has `read:packages`.

## CI — `.github/workflows/docker.yml`
Runs on a push to **any** branch (and on `v*` tags, and manually): run `tests/run.py`, then
build the image and **actually start it** — a container that boots with no `SONARR_API_KEY`
must exit non-zero, and one that boots with a key must serve `/healthz` and reach Docker
`healthy`. Only then does it publish. Layers are cached between runs, and the publish step
re-tags what the test step already built rather than rebuilding it.

Every branch publishes its own tag, so a branch build can be pulled onto the Unraid box and
tried before merging:
```bash
docker pull ghcr.io/n0de0ne/sonarr-completor:claude-remove-250gb-limit-k5yqzu
```
Slashes in a branch name become dashes. `latest` is reserved for the default branch, so
pulling `latest` never picks up a branch build. Branch tags aren't cleaned up automatically —
delete stale ones from the repo's Packages page when they pile up.

## Config (env / Unraid template fields)
Defaults in parentheses; `yes`/`no` toggles are read as `1|yes|true` = on.

**Connections** — `SONARR_URL` (`http://10.0.1.3:8989`), `SONARR_API_KEY` (**required**, the app refuses to start without it), `QB_URL` (`http://10.0.1.3:1290`), `PORT` (8088), `STATE_DIR` (`/config`).

**Sweep** — `GAP_LIMIT` (151, skip shows missing this many or more), `LOOP_INTERVAL` (3600s between sweeps), `TRIM_INTERVAL` (120s between trim/janitor passes), `START_PAUSED` (blank/1), `SEARCH_DELAY` (20s between interactive searches), `GRAB_DELAY` (4s between grabs).

**Throttle** — `MAX_QUEUE` (5 concurrent downloads; 0 disables), `QUEUE_POLL` (30s between queue-depth checks while waiting), `INFLIGHT_GRACE` (180s a just-grabbed hash holds a slot before the Sonarr queue shows it).

**Prowlarr fallback** (used only when Sonarr's own search finds nothing) — `PROWLARR_FALLBACK` (yes), `PROWLARR_URL` (`http://10.0.1.3:9696`), `PROWLARR_API_KEY` (empty — the fallback is skipped unless set), `PROWLARR_MAX_PARSE` (40 titles parsed per series).

**Janitors — these delete things, and all default to ON:**
| Var | Default | What it does when on |
|---|---|---|
| `CLEAR_ZOMBIES` | yes | Drops `importBlocked` queue records whose episodes are all on disk. Queue-only; the torrent keeps seeding. |
| `REAP_FAILED` | yes | **Deletes + blocklists** import-failed downloads from `EN_TRACKERS`. |
| `REAP_STALLED` | yes | **Deletes + blocklists** 0-seed downloads from `EN_TRACKERS` idle longer than `STALL_TIMEOUT_MIN` (20). |
| `NO_SEED_PUBLIC` | yes | Stops public (non-private) torrents on completion and **deletes torrent + files** `PUBLIC_DELETE_GRACE_MIN` (10) after they leave the Sonarr queue. The library copy survives (hardlink/copy). |
| `AI_TICKETS` | yes | Writes deduped JSON tickets to `$STATE_DIR/ai-tickets/` for the host's AI dispatcher. |
| `INTEGRAL_DIAG` | yes | Read-only. Logs complete-series/multi-season releases the pack filter drops — see below. Grabs nothing. |

`EN_TRACKERS` (`pirate bay,nyaa`) scopes both reapers — they only ever touch grabs from these trackers, never Sonarr's native downloads.

## Files
- `app/engine.py` — completion + trim engine (importable)
- `app/app.py` — Flask UI + continuous worker thread
- `app/templates/index.html` — dashboard
- `tests/` — `python3 tests/run.py` (no pytest, no dev deps)
- `Dockerfile`, `docker-compose.yml`, `requirements.txt`

## Tests
```bash
python3 tests/run.py
```
Every upstream call is stubbed, so nothing talks to Sonarr/qB/Prowlarr — safe to run
anywhere. `test_smoke.py` drives a full sweep, the janitors and every HTTP route;
`test_regressions.py` pins the bugs that used to kill the worker thread.

## INTEGRAL / multi-season releases — known gap, currently instrumented only
The pack path requires `fullSeason` **and** the release's season to equal the season being
filled. A complete-series release (`INTEGRALE`, `Saisons 1-5`, `S01-S08`, `COMPLETE SERIES`,
`Coffret`) therefore can't be picked up: Sonarr parses it as at most one season, so it is
invisible for every other season — and where Sonarr rejects it outright, the reason isn't in
`BYPASS_REJ`, so `pack_forceable` refuses it too.

`INTEGRAL_DIAG` (on by default) records each one it discards to
`$STATE_DIR/integral-candidates.json` — title, `fullSeason`, `seasonNumber`,
`mappedSeasonNumber`, Sonarr's verbatim `rejections`, size, seeders, language tier, and which
filter dropped it — plus an `INTEGRAL?` line in the log and a count in the dashboard footer.
**It grabs nothing.** The point is to see what Sonarr actually reports for these releases on
your trackers before a grab path is designed, since the answer decides the design: if Sonarr
parses a season, the fix is to widen the season match; if it rejects them as unsupported, the
release has to go to qBittorrent directly (as the Prowlarr fallback already does) — and note
that Sonarr's queue then carries no records for it, so `trim_packs` would never see it and
the whole integral would download unless it is trimmed at add time.

## Not yet (roadmap)
Multi-season/INTEGRAL grabbing (see above) · needs-manual triage queue · config UI +
exclusion list · Prowlarr indexer back-off · Radarr (movies) · history/audit graph ·
notifications · dry-run toggle.
