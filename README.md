# S Download — Video Downloader

Paste a **TikTok, YouTube, Instagram or Facebook** link → get the video's
title, thumbnail and hashtags, then download the MP4 in a quality that
**actually exists for that video**, with each quality's MB size shown.

No accounts, no database, no cookies/login. Public videos only.

## Files

| File | What |
|---|---|
| `server.py` | Backend (Python stdlib + yt-dlp). Serves frontend + API on `$PORT` (default 8080). |
| `public/index.html` | Single-page frontend (mobile-first, v2 gradient design, improved). |
| `requirements.txt` | Pinned `yt-dlp`. |
| `Dockerfile` | `python:3.12-slim` + ffmpeg. One service runs everything. |

## API

- `GET /api/health` → `{"ok": true, "yt_dlp": "<version>"}`
- `POST /api/info` `{"url": "..."}` →
  `{platform, title, thumbnail, duration, uploader, hashtags[], qualities[]}`
  where each quality is `{label, height, width, ext:"mp4", size_mb, format_id}`.
  Qualities are deduplicated by resolution, sorted high→low, and **only**
  include heights really present in the source formats (preferring MP4/AVC).
  `size_mb` includes the merged audio track for video-only formats; it is
  `null` when the size is genuinely unknown (UI shows "size n/a" — never invented).
- `GET /api/download?url=...&format_id=...` → streams the chosen quality
  merged with best audio as MP4, as an attachment named after the title.
  Temp files are deleted after the response.

Rules enforced server-side:

- Host allowlist only: `tiktok.com` (incl. `vm.`/`vt.`), `youtube.com`,
  `youtu.be`, `instagram.com`, `facebook.com`, `fb.watch` (+ subdomains).
- Rejects videos longer than **2 hours** or estimated over **800 MB**
  (clear JSON error, choose a smaller quality).
- CORS is open, so the frontend can also live on Cloudflare Pages and call
  this backend cross-origin.

## Run locally

```bash
cd s-download
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
# ffmpeg must be installed for merging video+audio
PORT=8080 .venv/bin/python server.py
# open http://localhost:8080
```

## Deploy

### Option A — one Railway service (simplest, recommended first)
The backend serves the frontend too, so a single service is the whole site.

1. Push this folder to a GitHub repo (or `railway up` from this folder).
2. Railway → New Project → Deploy from GitHub repo / Dockerfile is auto-detected.
3. Railway sets `$PORT` automatically; the server reads it.
4. Settings → Networking → Generate Domain. That URL is the live site.
5. Check `https://<your-domain>/api/health`.

### Option B — Cloudflare Pages frontend + Railway backend
1. Deploy the backend on Railway as above; note its URL.
2. In `public/index.html`, set the config line at the top of the script:
   `window.API_BASE = "https://<railway-domain>";`
3. Deploy `public/` to Cloudflare Pages (`wrangler pages deploy public`).
   CORS is already open on the backend.

### Docker anywhere
```bash
docker build -t s-download .
docker run -p 8080:8080 s-download
```

## Honest limits

- **Public videos only.** Private, login-walled, age-gated or region-locked
  videos return a friendly error. No cookies are used.
- **Instagram / Facebook** often demand login from datacenter IPs, so some
  public posts may still fail until/unless the platform allows the server.
- **YouTube** may block or rate-limit datacenter IPs (Railway etc.) at times
  ("Sign in to confirm you're not a bot"). Keeping `yt-dlp` updated helps;
  bump the pin in `requirements.txt` regularly — extractors break often.
- **TikTok** usually offers one "Original" quality; whatever formats exist
  are what the UI shows.
- Sizes marked from `filesize_approx` are estimates; the final merged MP4
  can differ slightly. Unknown sizes show "size n/a".
- Downloads are prepared on the server first (merge), so big files take a
  moment before the browser download starts. Caps: 2 hours / 800 MB.
- Only download your own or permitted videos; respect each platform's terms.
