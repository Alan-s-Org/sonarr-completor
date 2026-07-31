# Sonarr Completor

Huntarr-style TV completion for Sonarr, packaged as a small Docker container with a web dashboard.

## What it does
- **Finds every incomplete show** (monitored, `0 < missing < GAP_LIMIT` so bottomless daily/reality shows are skipped).
- **Picks exactly what Sonarr would**: only releases Sonarr maps to the series (`mappedSeriesId`) and approves (`rejected=false`), ranked by Sonarr's own `releaseWeight` (quality profile + custom formats + language). Grabbed via `POST /release`.
- **ONE deliberate bypass:** an episode with **no single release but a season pack available** — Sonarr rejects the pack (season already partly on disk), so the completor force-grabs it and the qB trimmer skips the episodes already owned. Singles are always preferred when they exist.
- **Packs rank French-first** (`MULTi-VFF > VFF > MULTi > FRdub > VOSTFR > VO`, Sonarr order as tiebreak) because Sonarr's CFs miss untagged `MULTi` releases (cf=0), letting VOSTFR outrank a French+VO MULTi.
- **qB per-file trimming:** when a pack is grabbed to fill a partial season, sets qBittorrent file priorities so **only the missing episodes download** (qB still marks the torrent complete → Sonarr imports normally).
- **Zombie-queue janitor:** a trimmed/partial pack always ends `importBlocked` in Sonarr ("one or more episodes expected in this release were not imported") after the missing eps import — Sonarr never clears it, and each one eats a `MAX_QUEUE` slot until grabbing freezes. `clear_zombie_imports` drops those records (queue-only — the torrent keeps seeding) once **every** episode of the download is on disk; it runs on the janitor tick *and* from inside the queue-full wait, so a wedged queue self-heals. Blocked records with episodes genuinely missing are left (EN-tracker ones get reaped, the rest are logged `NEEDS-MANUAL`). Disable with `CLEAR_ZOMBIES=no`.
- **Continuous loop** (self-heals removed/failed grabs) + **disk guard** (stops sweeping below `MIN_FREE_GB`).
- **AI on-call tickets** (`AI_TICKETS=yes`): when something needs a brain — queue wedged >45 min despite the janitors (`wedged-queue`), an import blocked with episodes genuinely missing (`import-blocked`), episodes with no release anywhere (`no-release`, aggregated per sweep) — a deduped JSON ticket is written to `/config/ai-tickets/`. The host's **AI Issue Dispatcher** user script (cron */10) runs Claude Code headless on each ticket to diagnose/fix within guardrails and reports via Unraid notifications. Each (kind,key) pages once ever (`/config/tickets_filed.json`).

## UI — http://10.0.1.3:8088
Library completion %, episodes have/missing, incomplete-show count, download queue, free space; per-show table with **search-now**; live log; **Run / Stop / Trim** buttons.

## Networking
Runs on **host network** so it shares the server IP `10.0.1.3`, which is already in qB's `AuthSubnetWhitelist` (10.0.0.0/8) — needed because qB has `LocalHostAuth=false`. Reaches Sonarr (8989) and qB (1290) by API.

## Build / run
```bash
docker build -t sonarr-completor:latest /mnt/nvme/AIWorkspace/sonarr_completor
# managed via Unraid template: /boot/config/plugins/dockerMan/templates-user/my-sonarr-completor.xml
# or docker run --network host ... (see docker-compose.yml for env vars)
```
After editing code, rebuild and recreate the container (Unraid: Docker tab → sonarr-completor → force update won't rebuild a local image; rebuild via the command above then restart).

## Config (env / Unraid template fields)
`SONARR_URL`, `SONARR_API_KEY`, `QB_URL`, `GAP_LIMIT` (151),
`SEARCH_DELAY` (20s), `MIN_FREE_GB` (250), `LOOP_INTERVAL` (3600s), `TRIM_INTERVAL` (120s),
`START_PAUSED` (blank/1).

## Files
- `app/engine.py` — completion + trim engine (importable)
- `app/app.py` — Flask UI + continuous worker thread
- `app/templates/index.html` — dashboard
- `Dockerfile`, `docker-compose.yml`, `requirements.txt`

## Not yet (roadmap)
Needs-manual triage queue · config UI + exclusion list · Prowlarr indexer back-off ·
Radarr (movies) · history/audit graph · notifications · dry-run toggle.
