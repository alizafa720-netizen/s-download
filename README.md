# S Download — Video Downloader (v3)

Har platform ka **alag hissa, alag style, alag tareeqa**: TikTok, YouTube,
Instagram aur Facebook — har ek ka apna themed section (`#tiktok`,
`#youtube`, `#instagram`, `#facebook`), apni guide/tips, aur link paste
karte hi website khud usi platform par switch ho jati hai.

Paste a link → title, thumbnail, hashtags (copy buttons), then download
the MP4 in a quality that **actually exists for that video**, with each
quality's MB size shown. No accounts, no database, no cookies/login.
Public videos only.

## Files

| File | What |
|---|---|
| `server.py` | Backend (Python stdlib + yt-dlp). Serves frontend + API on `$PORT` (default 8080). |
| `public/index.html` | Single-page frontend: platform tabs/themes, premium SVG logo + favicon, mobile-first. |
| `requirements.txt` | Pinned `yt-dlp` + bgutil PO-token plugin 2.0.2. |
| `Dockerfile` | Multi-stage: builds bgutil 2.0.2 PO-token server (Node 22), then `python:3.12-slim` + ffmpeg + Node 22. One service runs everything. |
| `start.sh` | Starts PO-token provider (`POT_SERVER_CMD`), waits for `/ping`, then backend. Backend always starts. |

## API

- `GET /api/health` → `{ok, version:"3", yt_dlp, info_cache, prepared,
  prepare_active, prepare_slots, pot}` (`pot` = PO-token provider up?)
- `POST /api/info` `{"url": "...", "platform": "YouTube"?}` (platform is a
  hint only — the host decides) →
  `{platform, title, thumbnail, duration, uploader, hashtags[], qualities[],
  width, height, is_vertical, is_short, video_id, cached}`. Each quality: `{label, note, height, width, ext:"mp4", size_mb,
  format_id, has_audio}`. Qualities are deduplicated by resolution (short
  side, so portrait 1080×1920 = "1080p"), sorted high→low, and **only**
  include formats really present. Per platform: YouTube full ladder;
  TikTok actual formats (portrait/original note, no-watermark preferred);
  Instagram/Facebook actual formats with HD/SD note. `size_mb` includes
  merged audio for video-only formats; `null` = genuinely unknown
  (UI shows "size n/a" — never invented).
- `POST /api/prepare` `{"url": "...", "format_id": "..."}` →
  `{token, filename, size_mb, reused}`. The file is downloaded/merged
  server-side first, so **any error returns as JSON and is shown inside
  the website — the user never lands on a raw black error page.**
- `GET /api/file?token=...` → streams the prepared MP4 as an attachment.
  Reusable until expiry (30 min), then a friendly JSON 410.
- `GET /api/download?url=...&format_id=...` → legacy direct route, same
  prepared cache underneath.

Rules enforced server-side:

- Host allowlist only: `tiktok.com` (incl. `vm.`/`vt.`), `youtube.com`,
  `youtu.be`, `instagram.com`, `facebook.com`, `fb.watch` (+ subdomains).
- Rejects videos longer than **2 hours** or over **800 MB** (clear error).
- CORS open, so the frontend can live on Cloudflare Pages cross-origin.

## Strength / many users at once

- **Info cache** (10 min, normalized URL): repeat links answer instantly.
- **Prepared-download cache + in-flight de-duplication**: the same
  url+quality is downloaded once; everyone else reuses/waits for that
  one file instead of hammering the platform and the disk.
- **Bounded prepare concurrency** (`PREPARE_SLOTS`, default 4; short wait
  then a friendly JSON **429 "server busy"** instead of hanging).
- **Per-IP rate limit**: 30 info+prepare requests/minute.
- Keep-alive HTTP/1.1, gzip static HTML, 1 MB stream chunks, daemon
  threads + larger request queue, yt-dlp concurrent fragment downloads.

**Honest limit:** all of this makes one small/free server survive a rush
far better, but it cannot guarantee 1000 simultaneous heavy downloads at
full speed — bandwidth/CPU/disk of a single free instance are finite.
That scale needs paid, scaled-out hosting (multiple instances + queue).

## Run locally

```bash
cd s-download
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
# ffmpeg must be installed for merging video+audio
PORT=8080 .venv/bin/python server.py
# open http://localhost:8080  (try #tiktok #youtube #instagram #facebook)
```

## Deploy

### Option A — one Railway service (whole site)
1. Push this folder to GitHub; Railway → deploy repo (Dockerfile auto-detected).
2. Railway sets `$PORT`; generate a domain; check `/api/health`.

### Option B — Cloudflare Pages frontend + Railway backend (current live setup)
1. Deploy backend on Railway; note its URL.
2. In the Cloudflare copy of `public/index.html`, set the config line:
   `window.API_BASE = "https://<railway-domain>";`
3. Re-upload `public/` to the Cloudflare Pages project. CORS is open.

### Docker anywhere
```bash
docker build -t s-download .
docker run -p 8080:8080 s-download
```

## Honest limits

- **Public videos only.** Private/login/age/region-locked videos return a
  friendly per-platform error inside the site. No cookies are used.
- **Instagram / Facebook** often demand login from datacenter IPs, so some
  public posts may still fail. **YouTube** may bot-block datacenter IPs at
  times. Keep `yt-dlp` updated — extractors break often.
- **TikTok** usually offers one original quality; whatever formats exist
  are what the UI shows.
- Approx sizes can differ slightly from the final merged MP4.
- Downloads are prepared on the server first, so big files take a moment
  before the browser download starts. Caps: 2 hours / 800 MB.
- Only download your own or permitted videos; respect each platform's terms.

## Shorts-style side box (v3)

Result card is a side-box layout for **all** platforms: preview box on the
side (left on desktop, compact side-by-side on mobile — never stacked
full-width), with title, hashtags + copy, quality buttons and the big
Download MP4 button beside it in the same card. Vertical videos
(Shorts/TikTok/Reels) get a portrait **9:16** box; landscape gets **16:9**.
YouTube previews play in an embedded player on tap; other platforms keep
thumbnail + platform badge (no broken embeds).

## YouTube bot-check / PO token (v3)

YouTube sometimes flags datacenter IPs with "Sign in to confirm you're
not a bot". The backend runs a local **bgutil PO-token provider**
(Brainicism/bgutil-ytdlp-pot-provider **2.0.2**, owner-approved
2026-12-17): the Dockerfile builds the Node server from the pinned
`2.0.2` tag (`npm ci` + `npx tsc`, Node 22) into `/opt/bgutil`, and
`requirements.txt` pins the matching pip plugin
`bgutil-ytdlp-pot-provider==2.0.2` (versions must always match).
`start.sh` launches it via `POT_SERVER_CMD`
(`node /opt/bgutil/build/main.js --host 127.0.0.1 --port 4416`, localhost
only, never exposed) and waits for `/ping`; the backend starts regardless
if it fails. When the provider answers `$POT_BASE_URL/ping` (default
`http://127.0.0.1:4416`), YouTube extraction passes the provider base URL
+ `player_client=mweb,tv,web_safari,android_vr,ios` (mweb first per
upstream; override via env `YT_PLAYER_CLIENTS`) and the Node JS runtime;
`/api/health` reports `"pot": true/false`. When the provider is
absent/down, extraction proceeds as before and the friendly in-site
error is shown — never a black code page. If the PO path itself fails
with a bot check, extraction retries **once** plain (default clients, no
PO args) before erroring — max 2 YouTube calls per request. All yt-dlp
calls force IPv4 (`source_address=0.0.0.0`); env `YT_DEBUG=1` turns on
yt-dlp verbose logging to stderr for diagnosing extraction failures in
Railway logs (default off). Human pacing: YouTube attempts sleep
`YT_SLEEP_REQUESTS` seconds between extraction requests (default 1)
plus a randomized 1–3s pause before downloads — helps IP reputation
over time, does not unblock an already-flagged IP.

**Honest limit:** upstream itself notes a PO token does **not** bypass
IP-based login restrictions; on a flagged IP YouTube may still demand
sign-in/cookies. We do not use anyone's account cookies. If the block
persists, the remaining legitimate options are a cooldown or moving the
backend to a fresh egress IP/region.
