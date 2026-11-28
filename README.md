# Reddit → Telegram bot (Rust, Lightpanda)

Replacement for the RSS-based bot. It drives a real headless browser (Lightpanda, one persistent
process, one page at a time) to read `old.reddit.com` listings, then forwards posts and media to
Telegram via the Bot API.

> Build and test the Rust application with `cargo test` and `cargo build --release` before deployment.

Your existing Python implementation is untouched: this lives in its own directory.

## What changed in this revision

**Videos**
- Reddit renditions are read from the post's DASH manifest (`DASHPlaylist.mpd`) instead of blind HEAD-probing. If the best rendition is too large or fails, the next lower one is tried (before, a too-large 1080p aborted the whole post). Audio is chosen the same way and muxed with a stream copy.
- Every video is re-indexed with `-movflags +faststart` (stream copy, no re-encode), probed with `ffprobe`, and sent with **width, height, duration and a thumbnail**. Before, Telegram received a bare file and often showed wrong proportions, no length, or no preview.
- Silent clips up to 60 s go out as Telegram animations (like Reddit's own "gif" videos). `SILENT_VIDEO_AS_ANIMATION=false` keeps them as videos.
- Downloads now use the response `Content-Type` for the file type, and refuse HTML/JSON error pages served with HTTP 200 (previously such a page could be uploaded as a *document*).
- Files over Telegram's limit are a permanent failure and are dropped instead of being retried for hours.

**Galleries**
- Metadata lookup and delivery now have **separate time budgets** (`GALLERY_RESOLVE_TIMEOUT_SECS`, then `POST_DELIVERY_TIMEOUT_SECS` + 10 s per item). Before, one slow lookup could use the entire 180 s post deadline and leave nothing for uploading.
- The HTML fallback now runs after *any* JSON failure (it previously ran only after an explicit "blocked by network security" page), and it understands old.reddit gallery tiles (the old third fallback loaded an old.reddit page but looked for new-Reddit elements, so it could never succeed).
- A dead image (HTTP 4xx, wrong content, too large) is skipped instead of failing the whole gallery forever; transient errors still retry the whole post. Gallery videos hosted on v.redd.it get audio.
- A post-level timeout no longer abandons a half-finished browser page.

**Catch-up ("start from the last log")**
- The state file now stores a **checkpoint per subreddit/channel/sort**: the newest post such that it and everything older has been handled, plus the time of the last good poll. Existing state files load unchanged.
- For `new` feeds, each poll follows the listing's `after` cursor page by page until a page ends in posts already handled, the page cap `CATCHUP_MAX_PAGES` is hit, or posts older than the checkpoint (minus 3 h for late-approved posts) or `CATCHUP_MAX_AGE_HOURS` are reached. Everything unseen is delivered oldest-first. In normal operation that is still one page load per subreddit.
- This fixes the main cause of missed posts: a busy subreddit pushing more than `POST_LIMIT` posts onto the first page between polls, or the bot being offline/rate-limited. A warning is logged when the window is exhausted.
- **Crossposts** used to be dropped silently in media-only mode (their URL is the original's permalink). They are now resolved to the original's image/video/gallery/link.
- A failed fetch is retried once with a fresh browser; one page failing mid-catch-up no longer discards the pages already read; a failing post is retried with backoff and, after `MAX_DELIVERY_ATTEMPTS`, *parked* (retried slowly) but never dropped or marked seen (see Delivery guarantees).
- Mature-content/quarantine interstitials are now reported instead of looking like an empty subreddit.
- First run is unchanged: a stream with no history is seeded, not flooded (`SEND_BACKLOG_ON_FIRST_RUN`).

**Fixes driven by a production log (24-26 Nov)** - the log showed no crash or restart (continuous output, no panic/OOM); the problems were:
- Reddit blocks the gallery JSON routes ("blocked by network security") for the host's IP, and every attempt sent six of them (1,627 blocked requests). After both hosts block, JSON lookups now pause for 30 minutes and the old.reddit page is used directly.
- The `www.reddit.com` gallery pages never hydrate in Lightpanda (0 of 636 attempts) while `old.reddit.com` worked 78 % of the time (56 of 72). The HTML fallback now uses only old.reddit (twice, for transient failures).
- Lookup attempts were sometimes started with 2-3 s left in the budget and failed instantly; an attempt with under 10 s left is now skipped.
- Telegram answered `429 retry after 242` while the bot kept downloading more posts. A 429 now pauses all sending until the wait is over and re-queues the post without using up one of its attempts.
- Videos over Telegram's 50 MB bot-upload limit (seen at 57-99 MB even at the lowest rendition) are still skipped; that is a Telegram limit, not a bug (a local Bot API server raises it to 2 GB).

**Freeze protection** (a log that simply stopped after a normal "waiting for next poll" line)
- Every log line used to be written synchronously on an async worker thread (stderr and the log file under a mutex). If the host stopped draining the console, or a disk write stalled, that thread blocked forever inside `info!` and the whole bot appeared frozen right after its newest log line. Logs now go through a bounded queue to dedicated writer threads; if a sink is stuck, lines are dropped instead of blocking the bot.
- A watchdog OS thread (`WATCHDOG_SECS`, default 900) watches a progress counter that the scheduler bumps at every stage and every idle minute. If nothing moves, it appends a `WATCHDOG:` line to the log file and exits with code 70 so the panel restarts the bot. Make sure the Altare server has auto-restart on crash enabled.

**Altare**
- Optional `.env` file; `SERVER_PORT` is honoured; the health endpoint can be disabled; binaries are auto-discovered; startup prints which of Lightpanda/ffmpeg/ffprobe were found and what degrades without them; temp files go to `/home/container/tmp` and stale ones are purged; the browser is stopped between polls; Lightpanda telemetry is disabled.

> **Not verified against live services.** The Rust code could not be compiled where these changes were written, and nothing was tested against live Reddit or Telegram. Run `cargo test` first. The JavaScript extraction and the ffmpeg commands were exercised against local fixtures. Details that depend on Reddit's real markup (`data-timestamp`, the next-button link, the old.reddit gallery tiles, the crosspost URL shape) are assumptions to confirm with `fetch-test`.

## Delivery guarantees, NSFW and recovery

- **A post is marked seen only after Telegram confirms delivery.** Each delivery is journalled in the state file before it starts (`processing`), so a crash or redeploy mid-delivery leaves a retryable record instead of a lost post. Failures stay in the persisted retry queue: exponential backoff (`MAX_RETRY_BACKOFF_SECS`), then *parked* after `MAX_DELIVERY_ATTEMPTS` failures (retried every `PARKED_RETRY_SECS`, 4x that for permanent failures such as oversize files). Parked posts are never dropped; `MAX_DELIVERY_ATTEMPTS=0` disables parking. States: *pending* (waiting), *processing* (journal), *parked* (failed for now), *delivered* (seen). State writes are write-temp + fsync + rename.
- Posts are marked seen without delivery only by explicit design: first-run seeding (`SEND_BACKLOG_ON_FIRST_RUN=false`), the media-only/spoiler/NSFW filters you configured, duplicate media already sent, and the opt-in `CATCHUP_MAX_AGE_HOURS`.
- **Recovery of posts that older builds wrongly marked seen** (log lines `giving up on post; marked seen`): set `RECOVER_POST_IDS=1y51fx2,1y5hiyu,1y5iew8,1y5pvme` and restart. Each id is looked up again (`/by_id/t3_<id>`), forgotten from the seen set and queued for normal delivery; a `recovered:<id>` marker makes it a one-time action. The seen database itself is never reset.
- **NSFW is delivered by default** (`ALLOW_NSFW=true`, also when the variable is missing). NSFW is detected from old Reddit's `over18` listing marker; delivered captions get an `[NSFW]` label; logs show `nsfw=true` on `delivery started` / `delivered post`; group summaries report `nsfw_detected`, `nsfw_allowed`, `filtered_nsfw` (0 unless you disable NSFW). The browser also sends the `over18=1` cookie. **Reddit only lists NSFW posts to accounts with "show mature content" enabled**, so the account behind `REDDIT_SESSION_COOKIE` must have it on; the bot cannot see posts Reddit hides from the account. Verify with `reddit-telegram-bot fetch-test <subreddit>`: it prints `nsfw=` per post and the number marked NSFW.
- **Logs:** `group processing summary` is internally consistent (`fresh = seeded + skipped + deferred + sent + failed + unprocessed`, checked at runtime) and `cycle outcome` reports delivered / retries delivered / failed attempts split into gallery, download and Telegram causes / parked / recovered / NSFW counts / pending queue sizes. Failure lines carry post id, subreddit, media type, attempt, failure kind and reason.

**Images:** the resizer used to fail on large portrait photos because its ffmpeg filter chain mis-evaluated the pad step (`Padded dimensions cannot be smaller than input dimensions`, reproduced for 6071x8598, 5000x7000, 4000x5667). Target sizes are now computed in Rust and passed as literals; JPEGs are decoded at reduced size (`-lowres`). Measured here for a 6071x8598 image: peak RAM 147 MiB plain / 90 MiB JPEG low-res / 220 MiB for the PNG equivalent. `RESIZE_MAX_PIXELS` (default 40 MP) bounds the decode; anything the resizer cannot handle is still sent as a document.

## How it works
- `reddit_browser.rs` – spawns `lightpanda serve`, talks CDP over WebSocket, opens one target, navigates,
  runs an extraction script in the page, closes the target. Browser is recycled every `BROWSER_RECYCLE_CYCLES` cycles
  and restarted on any error/timeout.
- `reddit_parser.rs` – JSON → posts; detects "Too Many Requests"/block pages (heuristic); classifies media.
- `media_downloader.rs` – streaming, size-capped downloads to temp files (deleted on drop); Reddit DASH
  video+audio are remuxed with `ffmpeg -c copy` (no re-encode).
- `telegram.rs` – direct Bot API, streamed multipart uploads, retry on 429 (`retry_after`) / 5xx.
- `seen_store.rs` – bounded seen IDs and initialized-subreddit markers saved to one local JSON file on the host.
- `main.rs` – logs to both the Altare console and a separate rotating log file; log files never share the seen-state directory.
- `scheduler.rs` – sequential polling with a cycle-wide time budget, bounded post delivery, a small persisted retry batch per cycle, and exponential backoff on rate limit / delivery failures.
- `health.rs`, `self_ping.rs` – `/health` (200/503) and optional best-effort self-ping.

SQLite and remote state services are deliberately not used. The bot stores its bounded state in a local JSON file; it needs no GitHub token, database, or external state service.

## New options (anime-channel setup)
```
DEFAULT_CHAT_ID=@animechannel
SUBREDDITS=anime,manga,animememes,AnimeART     # many subs -> one channel
MEDIA_ONLY=true                                 # only images / GIFs / videos, except flagged NSFW posts when INCLUDE_NSFW=true
ALLOW_NSFW=true                                 # send Reddit-marked 18+ posts (default; INCLUDE_NSFW is the older name)
SPOILER_MODE=mark                               # mark | skip | ignore
```
- **Many subs, one channel:** `SUBREDDITS` (comma list; `name=@chat` overrides the channel) and/or numbered
  `SUBREDDIT_n_*` vars. Subs with the same channel/sort/media-only settings are grouped for scheduler processing
  (`GROUP_MAX_SUBS`, default 8), but Reddit is queried **separately for every subreddit** using that sub's own limit.
  This costs one page load per subreddit, but prevents a high-volume community from consuming the combined listing cap
  and hiding posts from quieter communities. `GROUP_REQUESTS=false` schedules each subreddit as its own group.
  The same image/video posted in several subs is sent to a channel once (`DEDUPE_MEDIA`).
- **Media only:** `MEDIA_ONLY=true` (global) or `SUBREDDIT_n_MEDIA_ONLY` (per sub) drops text/self posts with no external URL. Reddit-marked NSFW posts are still forwarded when `INCLUDE_NSFW=true`; external URLs that the downloader does not support are sent as the Reddit post link.
- **NSFW:** `ALLOW_NSFW=true` (default; the older `INCLUDE_NSFW` still works) keeps posts Reddit marks with its `over18`/NSFW listing marker. The browser still needs a valid `REDDIT_SESSION_COOKIE` from an account authorized to view mature content; enable the mature-content preference on Reddit and Old Reddit before copying the session cookie. This does not bypass Reddit age checks or restrictions.
- **Separate files:** seen IDs are stored at `/home/container/data/seen_posts.json`; console logs are also written to `/home/container/logs/bot.log` (with one `.log.1` backup at 5 MiB). Set `STATE_PATH` and `LOG_PATH` independently to change these locations.
- **Spoilers:** posts flagged as spoilers are sent with Telegram's spoiler overlay (`has_spoiler`) and the title in a
  spoiler tag; `skip` drops them, `ignore` treats them normally. Detection = old.reddit's spoiler stamp/flair or a
  `[spoiler]` tag in the title — selectors are **unverified** against live Reddit. Documents (oversized images) cannot be overlaid.
- **Subreddit limit:** default cap 100 (`MAX_SUBREDDITS`, max 500). Memory does not grow with the sub count (sequential,
  streamed); *time* does. No safe maximum has been measured. The scheduler enforces `CYCLE_BUDGET_SECS` (default 80% of the
  interval) across grouped Reddit fetches and post deliveries. It stops starting new work when the budget is exhausted and
  resumes round-robin next poll. One in-flight post may use up to `POST_DELIVERY_TIMEOUT_SECS` beyond that budget.
  If the cycle budget is routinely reached, raise `POLL_INTERVAL_SECS` or trim subs.
- **Timeout guards:** Lightpanda startup/CDP connection is capped at 30 s; each Reddit gallery metadata page is bounded by
  `GALLERY_LOOKUP_TIMEOUT_SECS`; media acquisition / video probing is bounded by `MEDIA_DOWNLOAD_TIMEOUT_SECS`; each
  Telegram send (including fast retries) is bounded by `TELEGRAM_TIMEOUT_SECS`; and a post is bounded by
  `POST_DELIVERY_TIMEOUT_SECS`. Defaults are 30 / 120 / 120 / 180 seconds respectively (gallery / media / Telegram / post).
  Allowed ranges are validated on startup. Fresh subreddit feeds are checked before the retry queue, and at most `RETRY_BATCH` (default 3) due
  failed posts are retried per cycle so old failures cannot monopolize polling.
- Telegram sends to one channel are spaced by `SEND_GAP_MS` (3 s) to stay under ~20 messages/minute; a busy 30-sub channel
  may therefore lag. Dirty seen-state data is written locally no more often than `STATE_FLUSH_MIN_SECS`; it is also saved on shutdown.
- **Host-local persistence:** the default Altare path is `/home/container/data/seen_posts.json`. The directory is created automatically. Keep this path on the server's persistent filesystem; do not put it under a temporary/cache directory. On a host that replaces its entire filesystem on redeploy, mount or select a persistent data directory and set `STATE_PATH` to that location.

## Migrating from the Python bot (reference repo)
- **Env vars carry over unchanged:** `TELEGRAM_BOT_TOKEN`, `SUBREDDIT_<N>_NAME/_CHAT_ID/_SORT/_LIMIT`, `SUBREDDIT_DEFAULT_SORT/_LIMIT`
  (default limit 12), `SKIP_TEXT_ONLY_POSTS` (default `true`, = `MEDIA_ONLY`), `BLUR_SPOILERS`, `MAX_MEDIA_DOWNLOAD_BYTES`, plus `INCLUDE_TITLE/_FOOTER/_REDDIT_LINK`
  (these three were hardcoded in `config.py`; now env vars). Each subreddit is fetched independently and its own
  `_LIMIT` is honoured; there is no shared combined-page limit.
- **Local state only:** existing host state is loaded from `STATE_PATH`. There is no GitHub API integration or remote backup. Back up the JSON file yourself before deleting or recreating the server. If the state file is missing, the first run seeds existing Reddit posts instead of sending the whole backlog (`SEND_BACKLOG_ON_FIRST_RUN=true` changes this).
- **Same caption layout:** title / `r/sub • u/author` / "Open on Reddit" link. Spoiler detection keeps the Python heuristics
  (title `[spoiler`/`(spoiler)`, flair) plus old.reddit's spoiler stamp. Seen-tracking is per destination channel, like `channel_seen`.
- **Tall/wide images** are padded with white to stay under Telegram's 20:1 limit (as the Pillow code did), via `ffmpeg`.
- **Intentional differences:** it reads old.reddit through a real browser instead of RSS; polls every 15 min (your spec) instead of each sub every ≥75 s;
  Lightpanda's own User-Agent is used (the Python bot sent a Chrome UA); audio is stream-copied instead of re-encoded to AAC.
- **Two bugs in the reference `main.py` as uploaded:** `extract_media_url` has `matches = re.findall(...)        for m in matches:` on one line
  (a SyntaxError, so that file won't start), and the Reddit-link fallback appends a literal `\n\n` (escaped backslashes) instead of newlines. Not carried over.

## Images as native Telegram photos
Images are sent with `sendPhoto`. If an image is over 10 MB, or Telegram rejects it (dimensions), it is downscaled once with
`ffmpeg` (longest side `PHOTO_MAX_DIM`, default 2560 px, JPEG, one image at a time) and still sent as a photo. Only if that is
impossible — undecodable file or >50 megapixels (refused to protect the 512 MB limit) —
is the original sent as a document. Very tall or wide strips are padded with white (ratio ≤19:1) instead of being rejected. Notes: a resized PNG loses transparency (flattened JPEG); resizing is the only image
processing in the bot and costs a few CPU-seconds at 0.1 CPU, only for oversized images. Untested.

## Reddit galleries
Gallery posts (`reddit.com/gallery/<id>`) are sent as photo **albums**, in gallery order, 10 per album (galleries of 11–20 images
become two albums); the title/caption sits on the first album. If a later album or item fails after earlier
items were sent, the retry resumes at the first item not confirmed sent rather than re-sending earlier items. To learn the image list the bot opens the post's
`/comments/<id>.json` document **in the same browser** (one extra page load per gallery post — still browser-based, but it is
Reddit's unofficial JSON view, not an API client; it is a separate step you may want to know about). Image URLs are rebuilt as
`i.redd.it/<media_id>.<ext>`. Oversized images are resized like normal photos; animated items are sent as separate animations
after the album. If the configured Reddit host does not return gallery JSON, the bot retries the request against the other canonical Reddit host. When both JSON routes explicitly return Reddit's `blocked by network security` page, it tries the normal public gallery HTML page and extracts the `gallery-carousel` / `shreddit-gallery-carousel` slides from the rendered DOM. This is a normal HTML-page fallback, not a disguised JSON request. The extracted URLs are still restricted to Reddit media hosts. If the HTML carousel is also unavailable, the post remains unseen and is kept in the persistent retry queue with exponential backoff; it is not marked as delivered or silently discarded. In media-only mode, it never falls back to a plain link. Outside media-only mode, the original-post link remains the fallback. When an album/item fails after earlier items were confirmed sent, the pending retry stores the next item index and resumes from that point. Untested: whether Lightpanda renders that JSON view as
readable text, and whether Reddit rate-limits these extra loads.

## Behaviour you should know
- **First run seeds, doesn't flood.** For each subreddit+channel+sort stream with no history, existing posts are
  recorded as seen and *not* sent (`SEND_BACKLOG_ON_FIRST_RUN=true` to change).
- If the local state file is corrupt or cannot be read, the bot **exits** rather than silently resetting deduplication history.
  If the state file is missing, the first run seeds existing Reddit posts instead of sending the whole backlog.
- Posts are marked seen after successful delivery or an intentional filter/first-run seed. Failed deliveries are
  stored in the local state file with per-post exponential backoff (based on the poll interval, capped at 6 hours).
  Retries survive process restarts and continue even after a post drops out of the current Reddit listing.
- Media: photo → `sendPhoto` (oversized/rejected → resized, still a photo; document only as last resort); GIF → `sendAnimation`;
  MP4 / v.redd.it → `sendVideo`. A failed or oversized media download remains unseen and enters the persistent retry queue; it is not silently marked done. Unsupported external URLs are sent as Reddit-link messages. Downloads only from `i.redd.it`, `preview.redd.it`, `v.redd.it`, `i.imgur.com` over https.
- Reddit video: renditions are read from the DASHPlaylist.mpd manifest (falling back to HEAD-probing `CMAF_*`/`DASH_*` names if it is unavailable). Untested against live Reddit.
- Reddit blocks/CAPTCHAs/login walls are reported and skipped with backoff. Old Reddit now requires a logged-in session.
  For the Lightpanda browser flow, set `REDDIT_SESSION_COOKIE` in the host's secret environment variables to the value
  of the `reddit_session` cookie from an account that can access Old Reddit. Never put the cookie in this file, a commit,
  or a chat message. The cookie is a login credential and may expire; replace it in the host settings if access stops.
  The bot does not bypass CAPTCHA or other access controls. Lightpanda sends its own User-Agent; it is not spoofed.

## Deploy on Altare
1. **Get the binary.** Building Rust on a small panel server can run out of RAM. Instead use the *Altare build* GitHub Action (Actions tab, run it, download the `reddit-telegram-bot-linux-x86_64` artifact). It is built on Debian 12 so it runs on hosts with older glibc. Upload it to `/home/container/` and make it executable.
2. **Upload helpers** next to it: the Lightpanda Linux x86_64 binary (`lightpanda`, executable) and optionally static `ffmpeg` + `ffprobe` builds. Without ffmpeg the bot still works, but videos have no audio and oversized images cannot be resized.
3. **Settings:** put them in the panel's variables, or copy `.env.example` to `/home/container/.env` and fill it in (never commit it). `TELEGRAM_BOT_TOKEN`, `DEFAULT_CHAT_ID`, `SUBREDDITS` and `REDDIT_SESSION_COOKIE` are the essentials.
4. Startup command: `./reddit-telegram-bot`.
5. Add the bot as an administrator of each target Telegram channel.
6. Check the startup log for `Lightpanda browser found`, `ffmpeg found`, `ffprobe found`, `seen state restored from host storage` (or `no local seen-state file yet`), and `file logging enabled`.
7. On the Reddit account used for the cookie, enable mature content in Reddit and [old Reddit preferences](https://old.reddit.com/prefs/) if `INCLUDE_NSFW=true`.

There is no GitHub token, GitHub state branch, or GitHub API dependency. The local JSON file is the only seen-state store. A host-side backup/export is recommended before server reinstall or deletion.

Never commit `.env`. Tokens are never logged (Telegram URLs are stripped from errors).

## Testing
```
cargo test                      # unit tests: config, parser, store, health, caption, backoff
scripts/verify.sh               # real browser/Reddit/Telegram/restart/self-ping + RSS/CPU measurements
docker run --cpus=0.1 --memory=512m ...   # approximate Render Free limits locally
```
Subcommands: `reddit-telegram-bot fetch-test <sub> [new|hot]` (browser + parser only), `media-test <chat_id> <url>`.

## Honest limitations
- Render Free spins down after ~15 min without inbound traffic. Self-pinging the public URL only helps while the instance is
  running; it cannot wake a stopped one. If it spins down, polling stops until something external hits the URL
  (e.g. an uptime monitor) — and 750 free hours/month is ~31 days × 24 h = 744 h for ONE always-on service.
- Local state is only as durable as the host's data directory. Keep `STATE_PATH` on persistent server storage and export the JSON file before reinstalling or deleting the server. A crash between sending and flushing can re-send some recent posts.
- On platforms with ephemeral container filesystems, including an unmounted Render container, state is lost when the instance is replaced. Use a persistent disk or a host with persistent storage.
- Reddit may block Render's datacenter IPs or Lightpanda's client. The compatibility of Lightpanda with `old.reddit.com` is unknown until you run `fetch-test`.
- `old.reddit.com` markup selectors (`#siteTable > div.thing`, `data-*`) are assumed from memory of the site.
- Lightpanda is AGPL-3.0; running it as an unmodified separate process for a private bot is generally fine, but check against your own use.
- Obscura and Moli were **not evaluated** (could not verify they exist/are maintained from this environment).
- At 0.1 CPU, page loads will be slow; `PAGE_TIMEOUT_SECS` defaults to 90 s. Measure it.
