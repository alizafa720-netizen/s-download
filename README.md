# S Download — Video Downloader (v2)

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
| `requirements.txt` | Pinned `yt-dlp`. |
| `Dockerfile` | `python:3.12-slim` + ffmpeg. One service runs everything. |

## API

- `GET /api/health` → `{ok, version:"2", yt_dlp, info_cache, prepared,
  prepare_active, prepare_slots}`
- `POST /api/info` `{"url": "...", "platform": "YouTube"?}` (platform is a
  hint only — the host decides) →
  `{platform, title, thumbnail, duration, uploader, hashtags[], qualities[],
  cached}`. Each quality: `{label, note, height, width, ext:"mp4", size_mb,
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
