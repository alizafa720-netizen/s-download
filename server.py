#!/usr/bin/env python3
"""S Download backend: serves the frontend + /api/info + /api/download.

Only public videos from TikTok / YouTube / Instagram / Facebook.
Quality options come ONLY from the formats that actually exist for that
video, each with its real/estimated MB size (null when unknown).
No cookies, no login, no database.
"""
import json
import os
import re
import shutil
import tempfile
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import yt_dlp
from yt_dlp.version import __version__ as YT_DLP_VERSION

BASE = Path(__file__).resolve().parent
PUBLIC = BASE / "public"
PORT = int(os.environ.get("PORT", "8080"))
MAX_DURATION = 2 * 60 * 60          # 2 hours
MAX_SIZE_MB = 800

ALLOWED_HOSTS = {
    "tiktok.com": "TikTok",
    "youtube.com": "YouTube",
    "youtu.be": "YouTube",
    "instagram.com": "Instagram",
    "facebook.com": "Facebook",
    "fb.watch": "Facebook",
}

MIME = {".html": "text/html; charset=utf-8", ".css": "text/css",
        ".js": "text/javascript", ".png": "image/png", ".jpg": "image/jpeg",
        ".svg": "image/svg+xml", ".ico": "image/x-icon",
        ".json": "application/json", ".txt": "text/plain; charset=utf-8"}


def platform_for(url):
    """Return platform name if the URL host is allowed, else None."""
    try:
        p = urllib.parse.urlparse(url.strip())
    except Exception:
        return None
    if p.scheme not in ("http", "https") or not p.hostname:
        return None
    host = p.hostname.lower()
    for base, name in ALLOWED_HOSTS.items():
        if host == base or host.endswith("." + base):
            return name
    return None


def friendly_error(exc):
    msg = str(exc).lower()
    if any(k in msg for k in ("private", "login", "sign in", "cookies",
                              "age", "members-only", "not available in your country")):
        return ("This video is private or needs login. "
                "Only public videos can be downloaded.")
    if any(k in msg for k in ("429", "403", "blocked", "bot", "captcha",
                              "too many requests", "rate")):
        return ("The platform is blocking the server right now. "
                "Please try again after some time.")
    if any(k in msg for k in ("unsupported url", "no video", "not a video",
                              "unable to extract", "404", "removed", "deleted")):
        return "No video found at this link. Please check the link and try again."
    return "Could not get this video. Please check the link and try again."


def extract(url, download=False, outtmpl=None, fmt=None):
    opts = {
        "quiet": True, "no_warnings": True, "noplaylist": True,
        "socket_timeout": 30, "retries": 2, "fragment_retries": 2,
        "nocheckcertificate": False,
    }
    if download:
        opts.update({"format": fmt, "outtmpl": outtmpl,
                     "merge_output_format": "mp4", "overwrites": True})
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=download)
    if info and info.get("entries"):        # playlist slipped through: first item
        entries = [e for e in info["entries"] if e]
        if entries:
            info = entries[0]
    return info


def fmt_size_bytes(f, duration):
    size = f.get("filesize") or f.get("filesize_approx")
    if size:
        return float(size)
    # No filesize reported (common for some YouTube formats): estimate from
    # the format's own bitrate x duration, the same basis yt-dlp uses for
    # filesize_approx. Still null if even the bitrate is unknown.
    tbr = f.get("tbr") or f.get("vbr")
    if tbr and duration:
        return tbr * 1000 / 8 * duration
    return None


def best_audio(formats, duration):
    audios = [f for f in formats
              if f.get("acodec") not in (None, "none")
              and f.get("vcodec") in (None, "none")]
    if not audios:
        return None, None
    audios.sort(key=lambda f: ((f.get("ext") == "m4a"),
                               f.get("abr") or f.get("tbr") or 0), reverse=True)
    best = audios[0]
    size = fmt_size_bytes(best, duration)
    if size is None and duration and (best.get("abr") or best.get("tbr")):
        size = (best.get("abr") or best.get("tbr")) * 1000 / 8 * duration
    return best, size


def build_qualities(info):
    formats = info.get("formats") or []
    duration = info.get("duration")
    _, audio_size = best_audio(formats, duration)

    videos = [f for f in formats if f.get("vcodec") not in (None, "none")
              and f.get("format_id")]
    # Some extractors give a single direct format on the info dict itself.
    if not videos and info.get("url"):
        videos = [{"format_id": info.get("format_id") or "best",
                   "ext": info.get("ext") or "mp4",
                   "width": info.get("width"), "height": info.get("height"),
                   "vcodec": "unknown", "acodec": "unknown",
                   "filesize": info.get("filesize"),
                   "filesize_approx": info.get("filesize_approx")}]

    def score(f):
        vcodec = (f.get("vcodec") or "").lower()
        return (
            1 if (f.get("protocol") or "https").startswith("http") else 0,  # direct https over HLS
            3 if f.get("ext") == "mp4" else 0,          # prefer mp4
            3 if vcodec.startswith(("avc", "h264")) else 0,  # prefer AVC
            1 if (f.get("filesize") or f.get("filesize_approx")) else 0,
            1 if f.get("acodec") not in (None, "none") else 0,
            f.get("fps") or 0,
            f.get("tbr") or 0,
        )

    by_key = {}
    for f in videos:
        w, h = f.get("width"), f.get("height")
        # Label by the short side so portrait 1080x1920 reads "1080p", not "1920p".
        short = min(w, h) if (w and h) else (h or w)
        key = short if short else f"orig-{f['format_id']}"
        if key not in by_key or score(f) > score(by_key[key]):
            by_key[key] = f

    qualities = []
    for key, f in by_key.items():
        w, h = f.get("width"), f.get("height")
        short = min(w, h) if (w and h) else (h or w)
        size = fmt_size_bytes(f, duration)
        if size is not None and f.get("acodec") in (None, "none"):
            # Video-only format: the download merges best audio, count it too.
            size = size + audio_size if audio_size else None
        qualities.append({
            "label": f"{short}p" if short else "Original",
            "height": h, "width": w, "ext": "mp4",
            "size_mb": round(size / 1_000_000, 1) if size else None,
            "format_id": str(f["format_id"]),
            "_sort": short or 0,
        })
    qualities.sort(key=lambda q: q["_sort"], reverse=True)
    for q in qualities:
        del q["_sort"]
    return qualities


def extract_hashtags(info):
    seen, out = set(), []

    def add(tag):
        tag = tag.strip()
        if not tag.startswith("#"):
            tag = "#" + tag
        key = tag.lower()
        if len(tag) > 1 and key not in seen:
            seen.add(key)
            out.append(tag)

    text = " ".join(str(info.get(k) or "") for k in ("title", "description"))
    for m in re.findall(r"#[\w\u0080-\uffff]+", text, flags=re.UNICODE):
        add(m)
    for tag in info.get("tags") or []:
        tag = str(tag).strip()
        if tag and " " not in tag and re.fullmatch(r"[\w\u0080-\uffff]+", tag):
            add(tag)
    return out[:30]


def info_payload(url):
    platform = platform_for(url)
    if not platform:
        raise ValueError("Only TikTok, YouTube, Instagram and Facebook links are supported.")
    info = extract(url)
    if not info:
        raise RuntimeError("no video")
    duration = info.get("duration")
    if duration and duration > MAX_DURATION:
        raise ValueError("This video is longer than 2 hours. Please choose a shorter video.")
    qualities = build_qualities(info)
    if not qualities:
        raise RuntimeError("no video formats")
    thumb = info.get("thumbnail")
    if not thumb and info.get("thumbnails"):
        thumb = info["thumbnails"][-1].get("url")
    return {
        "platform": platform,
        "title": info.get("title") or "Untitled video",
        "thumbnail": thumb,
        "duration": duration,
        "uploader": info.get("uploader") or info.get("channel") or "",
        "hashtags": extract_hashtags(info),
        "qualities": qualities,
    }


def safe_filename(title):
    name = re.sub(r"[^\w\- ]+", "", title or "video", flags=re.UNICODE).strip()
    name = re.sub(r"\s+", " ", name)[:80].strip() or "video"
    return name + ".mp4"


class Handler(BaseHTTPRequestHandler):
    server_version = "SDownload/1.0"

    def log_message(self, fmt, *args):
        print("%s %s" % (self.address_string(), fmt % args), flush=True)

    # -- helpers ---------------------------------------------------------
    def cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def send_json(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    # -- routes ----------------------------------------------------------
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/health":
            return self.send_json({"ok": True, "yt_dlp": YT_DLP_VERSION})
        if parsed.path == "/api/download":
            return self.handle_download(urllib.parse.parse_qs(parsed.query))
        return self.serve_static(parsed.path)

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path != "/api/info":
            return self.send_json({"error": "Not found."}, 404)
        try:
            length = min(int(self.headers.get("Content-Length") or 0), 65536)
            data = json.loads(self.rfile.read(length) or b"{}")
            url = str(data.get("url") or "").strip()
        except Exception:
            return self.send_json({"error": "Please paste a valid video link."}, 400)
        if not url:
            return self.send_json({"error": "Please paste a video link first."}, 400)
        try:
            return self.send_json(info_payload(url))
        except ValueError as e:
            return self.send_json({"error": str(e)}, 400)
        except Exception as e:
            print("info error:", e, flush=True)
            return self.send_json({"error": friendly_error(e)}, 502)

    def serve_static(self, path):
        rel = "index.html" if path in ("/", "") else urllib.parse.unquote(path).lstrip("/")
        target = (PUBLIC / rel).resolve()
        if PUBLIC.resolve() not in target.parents and target != PUBLIC.resolve():
            return self.send_json({"error": "Not found."}, 404)
        if not target.is_file():
            target = PUBLIC / "index.html"
        if not target.is_file():
            return self.send_json({"error": "Frontend not found."}, 404)
        body = target.read_bytes()
        self.send_response(200)
        self.cors()
        self.send_header("Content-Type", MIME.get(target.suffix, "application/octet-stream"))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def handle_download(self, qs):
        url = (qs.get("url") or [""])[0].strip()
        format_id = (qs.get("format_id") or [""])[0].strip()
        if not platform_for(url):
            return self.send_json(
                {"error": "Only TikTok, YouTube, Instagram and Facebook links are supported."}, 400)
        if not re.fullmatch(r"[\w.\-]{1,64}", format_id):
            return self.send_json({"error": "Please choose a quality first."}, 400)

        tmp = tempfile.mkdtemp(prefix="sdownload-")
        try:
            info = extract(url)  # validate caps + get title before downloading
            duration = info.get("duration")
            if duration and duration > MAX_DURATION:
                return self.send_json(
                    {"error": "This video is longer than 2 hours. Please choose a shorter video."}, 400)
            chosen = [q for q in build_qualities(info) if q["format_id"] == format_id]
            if not chosen:
                return self.send_json(
                    {"error": "That quality is not available for this video. Please fetch the link again."}, 400)
            if chosen[0]["size_mb"] and chosen[0]["size_mb"] > MAX_SIZE_MB:
                return self.send_json(
                    {"error": f"This quality is about {chosen[0]['size_mb']} MB, over the {MAX_SIZE_MB} MB limit. Please choose a smaller quality."}, 400)

            selector = f"{format_id}+bestaudio[ext=m4a]/best[ext=mp4]/best"
            extract(url, download=True,
                    outtmpl=os.path.join(tmp, "video.%(ext)s"), fmt=selector)
            files = [p for p in Path(tmp).iterdir() if p.is_file()]
            if not files:
                return self.send_json({"error": "Download failed. Please try again."}, 502)
            # Prefer the merged mp4 if several files remain.
            files.sort(key=lambda p: (p.suffix != ".mp4", -p.stat().st_size))
            file = files[0]
            size = file.stat().st_size
            if size > MAX_SIZE_MB * 1_000_000:
                return self.send_json(
                    {"error": f"This file is over the {MAX_SIZE_MB} MB limit. Please choose a smaller quality."}, 400)

            filename = safe_filename(info.get("title"))
            self.send_response(200)
            self.cors()
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Content-Length", str(size))
            self.send_header(
                "Content-Disposition",
                "attachment; filename=\"%s\"; filename*=UTF-8''%s"
                % (filename.encode("ascii", "ignore").decode() or "video.mp4",
                   urllib.parse.quote(filename)))
            self.end_headers()
            with open(file, "rb") as fh:
                shutil.copyfileobj(fh, self.wfile, length=256 * 1024)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            print("download error:", e, flush=True)
            try:
                return self.send_json({"error": friendly_error(e)}, 502)
            except Exception:
                pass
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    print(f"S Download listening on 0.0.0.0:{PORT} (yt-dlp {YT_DLP_VERSION})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
