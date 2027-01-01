# Changelog

All notable changes to Conductor are recorded here. Versions follow
[semantic versioning](https://semver.org/); each release is a tag on `main`.

## 0.68.0 — 2027-01-01

- When a source returns a credential-suspect failure (finite black placeholder or HTTP 401/403/451) and its provider has another enabled credential with free capacity, mid-stream relocation rotates to that alternate credential on the same source before demoting the source or falling back to a lower-priority feed.
- When every source on a channel fails in the same reconnect gap and the current source is parked on a finite black placeholder (blocked by placeholder cooldown for 1–30 minutes) while another source only suffered a transient transport error, Conductor moves the slate-hold retry target once off the placeholder back onto the retryable source instead of spinning on local placeholder cooldown until the reconnect window expires.
- Live MPEG-TS pacing detects sustained sub-realtime starvation (12 or more underflow re-anchors spanning at least 15 seconds inside a 30-second rolling window) and triggers mid-stream failover (`conductor_relay_sustained_underflow_failures_total`). For transcoded streams, attribution distinguishes upstream starvation from local FFmpeg stdin backpressure so a slow local transcode restarts locally without penalizing provider health.

## 0.67.0 — 2026-12-12

- A recently degraded source (`health_score` below 0.5, with its last failure unknown or within the last 6 hours) is tried after healthy backups, both when a channel tunes and in the DVR capacity forecast. After the 6-hour cooldown it is eligible for a recovery probe again.
- Consecutive finite black-placeholder verdicts on a source back off along 1 m, 4 m, 15 m and 30 m (entries expire after 60 m) instead of retrying every minute. The strikes clear only once validated media reaches the client.
- `CONDUCTOR_TRUSTED_CIDRS` optionally restricts the unauthenticated HDHomeRun, stream, XMLTV, metrics, poster and root routes to direct TCP peers in those ranges, and `CONDUCTOR_LOGO_CIDRS` adds peers that may fetch `/logos/{filename}`. `X-Forwarded-For` is ignored, IPv4-mapped IPv6 peers are unmapped, and a malformed or empty list is rejected. Both are documented in `.env.example` and `docs/OPERATIONS.md`.

## 0.66.0 — 2026-11-26

- A pump started from `/jellyfin/auto` hands up to 1 s of its startup lead (`CONDUCTOR_LIVE_STARTUP_LEAD`) to the client as a burst: after the usual hold, the validated prefix and that second leave together at the maximum recovery rate instead of trickling out in real time. Jellyfin's player reaches its start buffer about a second sooner, and that part of the margin sits in the client's buffer. The rest of the lead (3 s by default) stays queued in Conductor, so a Plex or DVR client that joins the channel later still has that reservoir against origin stalls. The burst runs only while every subscriber on the pump came in through `/jellyfin`; a Plex or DVR subscriber attaching ends it at once, and whatever is still queued stays as Conductor's reservoir. Pumps started by Plex (`/auto`) or the DVR are unchanged. New counters: `conductor_relay_lead_bursts_total` and `conductor_relay_lead_bursts_ended_total`.

## 0.65.0 — 2026-11-26

- A Jellyfin tuner surface mirrors the HDHomeRun lineup under `/jellyfin/` (`discover.json`, `lineup.json`, `auto/v<n>`) so a Jellyfin server can tune Conductor alongside Plex without changing anything Plex reads. Stream errors there return the status with an empty body: Jellyfin copies any response body into its live buffer as media, so a readable 503 used to surface as a broken stream rather than a failed tune.
- `/jellyfin/xmltv.xml` serves the same guide with provider ids in the spelling Jellyfin's XMLTV reader parses (`themoviedb.org` `603` / `series/1400`, `imdb.com` `episode/tt…` / `series/tt…`). `/xmltv.xml` and `/epg.xml` are unchanged.

## 0.64.1 — 2026-11-21

- When an episode or movie previously captured for Sonarr or Radarr (`reconcile:*`, `torznab:*`) remains unimported (`hasFile=false`) and is explicitly unmonitored in Sonarr or Radarr, `RetentionWorker` now transitions it to the unrequested retention window (`CONDUCTOR_DVR_UNREQUESTED_RETENTION`, default `720h`) instead of retrying `ArrImport` indefinitely; captures whose episode metadata is not yet matched in Sonarr still remain preserved.
- `ExtendPPVLiveRowEnd` and `PreservePPVLiveOverrunForChannel` now clear overlapping weaker `ppv-off:` placeholder blocks inside the same channel-locked deferred transaction before committing an extended live PPV window, avoiding `epg_program_no_ppv_off_real_overlap` (`23P01`) rollbacks when a live event extends into an adjacent post-event placeholder.
- `sports.NewClient` now defaults to TheSportsDB's active public test key (`"123"`) instead of the retired `"3"` key when `CONDUCTOR_SPORTS_API_KEY` is unset.

## 0.64.0 — 2026-11-15

- A background DVR retention and import-verification worker (`RetentionWorker`) now enforces two-tier recording retention on `CONDUCTOR_DVR_OUTPUT_DIR`:
  - Recordings requested via Sonarr or Radarr (`reconcile:*`, `torznab:*`, or currently monitored in Sonarr/Radarr) remain preserved on disk until Sonarr/Radarr confirms `hasFile=true` in the permanent library, automatically re-queuing missed `DownloadedEpisodesScan` / `DownloadedMoviesScan` imports after a `6h` cooldown. Once `hasFile=true` is confirmed (and `CONDUCTOR_DVR_IMPORTED_GRACE`, default `15m`, has elapsed), the redundant staging `.ts` duplicate and empty directories are pruned and `dvr_recording` transitions to `historical`.
  - Recordings not requested via Sonarr or Radarr (manual captures, `reconcile:plex-gap`, or items removed from Sonarr/Radarr) are retained for one month (`CONDUCTOR_DVR_UNREQUESTED_RETENTION`, default `720h` / `30d`) and then automatically expired.
  - Stale `.partial` and `.superseded.<uuid>` diagnostic files with no active database dependency expire after `CONDUCTOR_DVR_DIAGNOSTIC_RETENTION` (default `24h`), while `.conductor-fs-id` volume identity markers are always preserved.
- Movie DVR output paths now include the release year (`Movies/<Title> (<Year>)/<Title> (<Year>).ts`) from Radarr's wanted metadata or the programme's original air date, and unstarted scheduled bookings upgrade their `output_path` in place when naming metadata improves.
- Daily Sonarr series (`seriesType == "daily"`) now emit broadcast air-date filenames (`TV/<Show>/Season <NN>/<Show>.<YYYY-MM-DD>.<SubTitle>.ts`) using Sonarr's local `airDate` so late-night broadcasts crossing midnight UTC parse and import cleanly.

## 0.63.0 — 2026-11-15

- EPG transport and HTTP status errors now scrub URL userinfo, sensitive query parameters, and Xtream path credentials before logging, storing source health, or firing alerts, while `/xmltv.xml` caches rendered guide bytes behind its content `ETag`.
- Torznab schedule enclosures (`/dvr/schedule.torrent`) no longer embed the raw `apikey=` parameter; downloads authenticate through constant-time scoped HMAC verification (`hmac.Equal`) and return `410 Gone` once the target airing ends.
- The stream audio-origin probe resolves offsets straddling the 2.0-second preservation/correction boundary instead of stalling until the probe byte ceiling, raises the probe ceiling from `1536 KiB` to `1920 KiB` for high-bitrate multi-audio MPEG-TS feeds, and batches timeline mutex acquisition per chunk.
- `pumpOutputClock.joinOffset` credits delivered audio deficit (`maxPTS + cadence - audioEnd`) when a replacement upstream epoch arrives A/V-aligned, preventing cascading `output_clock_unbounded_lead` restart refusals after transient audio starvation.
- DVR output directories write a durable `.conductor-fs-id` (`vol:<uuid>`) volume marker, cryptographically migrate legacy `dev:<st_dev>` owners across host reboots once a validated artifact's SHA-256 matches on the mounted volume, and store `artifact_stat_sig` for fast startup checks so imported/removed files demote cleanly to `missing`.
- The DVR reconciler counts only newly inserted bookings against `MaxPerCycle` and logs idempotent skips at `Debug`.
- Prometheus `/metrics` caches database-backed gauges for 10 seconds and consolidates canonical EPG health queries.
- The enrichment worker purges expired `tmdb_response_cache` and `tvdb_response_cache` entries plus `dvr_indexer_search_log` rows older than 30 days once per hour, and migration `0029` tunes autovacuum thresholds on high-churn tables.
- `Dockerfile.cuda` upgrades the GPU runtime base image to `nvidia/cuda:12.6.3-runtime-ubuntu24.04` (`FFmpeg 6.1`).

## 0.62.0 — 2026-11-14

- The sports poster worker now runs hourly (`CONDUCTOR_POSTER_INTERVAL`, default `1h`) and batches up to six image-generation requests per pass (`CONDUCTOR_POSTER_MAX_PER_PASS`, default `6`). Total hourly poster throughput is unchanged, while on-demand diffusion backends wake once per hour instead of every 10 minutes.

## 0.61.2 — 2026-10-30

- A recording gets until shortly after its programme starts to receive
  media, not the 9 seconds a Plex tune gets. The recorder starts before the
  programme and nobody waits on it, so a source that is refused or slow for a
  few seconds no longer loses the whole recording with "upstream did not
  start in time".
- The startup gate's probe interval counts from the end of a probe. When a
  whole-buffer probe took longer than the interval, every following read
  started another probe, which starved a recording attaching to a running
  stream until it was disconnected.
- The startup gate's ffprobe searches the whole buffered prefix for codec
  configuration. A high-bitrate, long-GOP feed joined mid-GOP carries its
  parameter sets past ffprobe's default 5 MB probe window and was refused
  with `codec_configuration_missing` on every probe.

## 0.61.1 — 2026-10-29

- A lost runtime-lock session no longer stops Conductor. The lock's session
  can end because PostgreSQL is briefly unreachable, or because a host memory
  stall times out the 1-second probe, which makes the driver close the
  connection. Conductor now wins the lock back on a new session within a
  minute, and live streams keep playing while it does. It still stops when
  another runtime holds the lock or the database stays unreachable for the
  whole minute. The probe timeout rises from 1 to 5 seconds. A re-acquire is
  logged as a warning with its cause and gap.
- The TVmaze response cache works. The client stores its search and show
  responses in the TVDb cache table under kinds that table's type did not
  allow, so every read and write failed silently and nothing was ever cached.
  Every enrichment pass re-queried TVmaze, and PostgreSQL logged about 4,000
  errors a day. Migration 0028 adds the two kinds.

## 0.61.0 — 2026-10-29

This release also carries 0.60.2, which was versioned but never published.

- Publish the exact runtime-tested container candidate, verifying its checksum,
  source metadata and image ID instead of rebuilding after the tests.

- Require both container variants to start, provision a disposable provider,
  tune and decode real synthetic video/audio, release leases and retain their
  identity and usable credentials after restart. Save runtime diagnostics on
  failure and clean up test resources.

- Clarify the contribution workflow and guide references in the public documentation.

- The commskip post-record stage now uses commskip-auto's batch API: it
  submits the recording as a one-file batch (`POST /api/v1/batches`), polls
  the batch until it finishes, and cancels it if it is still waiting after
  25 minutes so it cannot run against a file the *arr import has moved. The
  old `/api/v1/process` endpoint never existed, so the stage could not work
  before. New `CONDUCTOR_COMMSKIP_DRY_RUN` (default `true`) controls whether
  commskip only reports or actually cuts. The stage stays off unless
  `CONDUCTOR_COMMSKIP_URL` is set.
- The DVR reconciler now cancels a recording it booked from a Sonarr or Radarr
  wanted list once that list stops claiming it — the episode or movie was
  grabbed elsewhere, or unmonitored — instead of recording it anyway. Such a
  recording held a scarce provider slot for its whole window and was then
  thrown away, because the *arr will not import a copy it no longer wants.
  Only a list that was read completely is judged, only airings the guide still
  shows, only recordings more than 15 minutes from their start, and a booking
  must go unclaimed for two consecutive cycles.
- Remember a provider's black "off air" placeholder for a minute per upstream
  URL, shared by every stream pump. Retries, re-tunes and other viewers of an
  off-air channel inside that window reuse the verdict instead of sending
  another panel request, downloading the placeholder again and re-running the
  classifier. One channel left on black used to cost 10-20 provider requests
  a minute, which counts against a provider's per-client rate limit alongside
  every real stream. A channel that comes back on air is noticed within a
  minute.

## 0.60.1 — 2026-09-27

- Establish GitHub pull requests as the development workflow, with privacy checks.
- Add deployment, configuration, security, upgrade and recovery documentation.
- Require quickstart database, encryption and administration secrets and bind
  to loopback initially; provider traffic may use an explicitly configured proxy.

## v0.60.0

- `CONDUCTOR_UPSTREAM_PROXY` sends provider traffic — the panel request, the
  origin it redirects to, and the ppvsync catalogue read — through an HTTP
  proxy, so all of it leaves from one IP. Everything else (Plex, the arrs,
  the ops bot, EPG sources) stays direct. Empty keeps the direct path.

## v0.59.0

- `CONDUCTOR_LOGO_BASE_URL` moves channel logos in the XMLTV guide onto a
  separate origin, so they can be served over HTTPS. The redesigned Plex apps
  load guide images themselves and will not load plain-HTTP LAN URLs, which
  left every self-hosted logo blank. Stream and lineup URLs stay on
  `CONDUCTOR_BASE_URL`. Logos stored as absolute URLs on the base URL are
  rebased too. Changing the setting changes the guide's ETag, so Plex picks
  it up on its next fetch.

## v0.58.3 — first public release

Conductor's first published release. The project has been running in
production since early 2026; this is the point at which the tree became
public, so everything below is what the first public tag contains rather than
a list of changes against an earlier public version.

- HDHomeRun emulator: discovery, lineup and tuner endpoints that Plex pairs
  with as a network tuner.
- Credential-aware stream pool: per-credential slot budgets, transactional
  slot leasing, refcounted upstream sharing, and TCP-close, heartbeat and
  idle-sweep watchdogs for orphaned streams.
- XMLTV guide output with `xmltv_ns` and `onscreen` episode numbers,
  IMDb/TMDb/TVDB ids, repeat and premiere state, self-hosted logos and
  artwork.
- Optional enrichment from TMDb, TVDB, TheSportsDB and Schedules Direct.
- Pay-per-view slot handling: the current tile advertises the next event and
  its local kickoff, and a catalogue gap retains guide presence.
- DVR recording with passthrough (no transcode) and an optional hand-off to
  an external commercial-detection service before import.
- Admin API with Bearer-key and SSO-principal authentication, and AES-GCM
  encryption of provider credentials at rest.
