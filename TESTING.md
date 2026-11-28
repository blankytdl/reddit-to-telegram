# Validation guide

Two kinds of checks exist. **Automated** ones run with `cargo test --locked` and need no network.
**Live** ones need your Reddit session cookie, a Telegram bot token and a *private test channel*
(set `DEFAULT_CHAT_ID` to it). Nothing here sends to your production channels.

> Status when this revision was written: the automated tests below were **written but not run**
> (no Rust toolchain was available), and **no live test was run**. Run them before deploying.
> The ffmpeg resize numbers in the README were measured for real; everything else is unverified.

## Automated (`cargo test --locked`)

| Spec item | Test(s) |
|---|---|
| 10 oversized image -> resize works, fallback stays | `media_downloader::resize_plan_uses_explicit_sizes_that_never_trip_the_pad_filter`, `jpeg_lowres_reduces_decoded_pixels_but_other_formats_do_not`; existing `scheduler` test `retry_as_document` cases keep the document fallback covered |
| 11 oversize video rendition -> smaller | `media_downloader::parses_dash_manifest_renditions` (ordering best-first); the fallback loop itself is live-only (see L5) |
| 12, 13 failed upload stays retryable, never seen before delivery | `scheduler::failed_posts_are_parked_not_dropped` (a failure never produces a "drop" outcome, parking only slows retries), `seen_store::parked_and_processing_records_survive_a_restart_and_are_never_seen` |
| 14 restart keeps pending retries and seen data | same store test, `seen_store::old_pending_records_without_new_fields_still_load`, existing round-trip tests, `checkpoints_survive_restart_and_old_state_files_still_load` |
| 15 no duplicates after restart | existing store tests (seen ids persisted) + live L7 |
| 16 summary counters consistent | `scheduler::group_tally_accounts_for_every_fresh_post`, `failures_are_classified_by_cause`; the runtime logs a `summary accounting mismatch` warning if the identity ever breaks |
| 7 NSFW + media-only | `scheduler::nsfw_posts_get_a_label_in_the_caption`, `config::allow_nsfw_is_the_default_and_both_names_work` (the NSFW exemption in `is_text_only_filtered` is unchanged) |
| recovery | `config::recover_post_ids_are_parsed_defensively`, `seen_store::remove_seen_forgets_ids_for_recovery` |
| gallery fallback/cooldown | `reddit_parser` gallery tests (existing) + `media_from_post_json` tests; cooldown/route logic is live-only (L3) |

## Live procedures

Run from the server (or locally with the same environment). Use a private channel.

**L1 SFW image / gallery / video (items 1-3).**
`./reddit-telegram-bot media-test <chat> <https://i.redd.it/....jpg>` (image),
`... <https://v.redd.it/<id>>` (video: the log shows `video rendition selected rendition=...`).
For a gallery, wait for a real gallery post in a followed subreddit, or use `RECOVER_POST_IDS=<gallery id>`
(see L6). Expect an album in the original order and `gallery HTML extracted` / `gallery metadata parsed`.

**L2 NSFW image / video / gallery (items 4-7).**
1. `./reddit-telegram-bot fetch-test <nsfw-subreddit> new` -> every post prints `nsfw=true|false`; the last line
   says how many were marked NSFW. If it is `0 marked NSFW` for a subreddit you know is NSFW, the account
   cannot see mature content (enable it in Reddit preferences and refresh `REDDIT_SESSION_COOKIE`).
2. `./reddit-telegram-bot media-test <chat> <image url> - nsfw` -> the Telegram caption starts with `[NSFW]`.
3. With `ALLOW_NSFW=true` (default) and `MEDIA_ONLY=true`, let the bot poll an NSFW subreddit: logs show
   `delivery started ... nsfw=true`, `delivered post ... nsfw=true`, `filtered_nsfw=0`, and `nsfw_delivered` in
   `cycle outcome`.
4. Set `ALLOW_NSFW=false` once to confirm the counter `filtered_nsfw` rises (then set it back).

**L3 Gallery fallback and blocked routes (items 8-9).**
Watch a gallery whose JSON routes are blocked (this is the normal case on blocked IPs): logs show
`Reddit blocked gallery metadata route`, then `both Reddit hosts blocked ... pausing JSON lookups`, then
`gallery HTML extracted`. For the next 30 minutes no JSON route is requested. If everything fails, the post
appears as `delivery failed; post stays queued (it is NOT marked seen)` and is retried later.

**L4 Oversized image (item 10).** `media-test` with an image larger than 10 MB or with a side over 5000 px: expect
`telegram rejected photo ... resizing and retrying as photo`, then a photo. For a PNG above `RESIZE_MAX_PIXELS`
expect `cannot resize image: ...` followed by the document upload.

**L5 Oversized video rendition (item 11).** `media-test` with a long `v.redd.it` video: expect
`video rendition ... failed (exceeds size limit ...); trying a lower one` and finally `video rendition selected`.

**L6 Recovery (item in section 1).** Put the ids in `RECOVER_POST_IDS`, restart. Expect `recovery: post re-queued`
for each, then normal `retry started` / `persisted retry delivered`. Restart again: `recovery: already done earlier`.

**L7 Persistence / no duplicates (items 14-15).** While a post is failing (set a wrong `TELEGRAM_BOT_TOKEN`
temporarily), stop and start the bot: `/home/container/data/seen_posts.json` still lists it under `pending` with
`last_error`; fix the token and it is delivered once. Restart again: it is not sent twice.

**L8 Memory (item 17).** On the host watch the process tree while a large-gallery cycle and an oversized-image
resize run (`ps -o rss,cmd -C reddit-telegram-bot,lightpanda,ffmpeg` or the panel graph). The browser is stopped
between polls (`BROWSER_IDLE_SHUTDOWN=true`); ffmpeg runs with `-threads 1`.

## Known limitations
- A crash in the milliseconds between Telegram confirming a post and the state write completing can resend that
  post once after restart (the journal prefers a possible duplicate over a lost post). A network timeout during an
  upload can also lead to one duplicate.
- NSFW posts that Reddit hides from the logged-in account are invisible to the bot.
- Reddit blocks its JSON endpoints for some IPs; galleries then depend on the old.reddit HTML page (about 78 % in
  the supplied log). The remainder stays queued and is retried.
