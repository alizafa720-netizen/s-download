#!/usr/bin/env python3
"""S Download backend v17: frontend + /api/info + /api/prepare + /api/file.
v16 AUR FULL FAST: (1) visionos tez rastay par sleep nahi (naap local
~0.3s bachat, POT/fallback par human pacing waisi hi); (2) YouTube
adaptive download video+audio parallel range chunks mein (4 workers,
4MB range — ek connection par YouTube throttle karta hai, live prepare
~1.8MB/s tha), fail ho to purana yt-dlp rasta; download_from_info par
POT/sleep dobara nahi (info tayyar hai); (3) fresh info ke baad default
quality background mein pehle se tayyar (size <=60MB, ek waqt mein ek,
server busy ho to nahi) taake Download dabane par intezar kam ho;
(4) download rok (403) par ek fresh extraction retry — kuch videos par
live prepare 502/405 de raha tha.
v15 FULL FAST: YouTube pehle sirf visionos client se (JS player nahi
chahiye, PO token nahi chahiye, full quality ladder) — pehle 5 client
(mweb,tv,web_safari,android_vr,ios) bari bari chalte thay, info ~13-15s
aur sirf 360p milti thi. visionos rok jaye/kamzor ladder de to purana
POT human rasta (wahi 5 client + PO token) phir fallback clients.
v14: v13 bootstrap live fail fix — npm ke child scripts (canvas/@swc
install) `node` ko PATH mein dhoondte hain, Wispbyte par bootstrap node
PATH mein nahi tha, npm ci exit 127 par gira. Ab har bootstrap step ke
env PATH mein node bin sab se pehle, node --version self-check, aur
fail par asal error output health (pot_error) + log mein.
v13: PO-token provider isi server par khud bootstrap hota hai (Wispbyte
Python image mein node nahi hota): background thread official Node 22
tarball checksum-verify karke lata hai, bgutil 2.0.2 server setup karke
127.0.0.1:4416 par chalata hai, gir jaye to dobara uthata hai. Backend
is dauran chalta rehta hai; health mein pot_bootstrap asal haal batata
hai. Node mil jane par yt-dlp ko JS runtime bhi wahi milta hai.
v12: YouTube bot-check par alternate player-client fallback (tv,
android_vr, ios, web_safari; hadd 4 attempts/~90s), phir honest error.
v11 (200-user strong):
v11: health bilkul halka (sweep background thread mein, health log band,
locks merge), idle keep-alive timeout 60->15s (file stream par 60s hi),
TCP_NODELAY, CORS preflight cache (Max-Age), queue full par foran honest
429 + Retry-After (thread 15s nahi atakta), prepared cleanup throttled,
raw info double-deepcopy khatam, static If-Modified-Since/weak-ETag 304,
compact JSON, static gzip-9 (ek baar, cache), stream chunk 256KB.
v10: LRU info/raw cache + sliding TTL (hard 2h cap), prepared LRU touch
+ rmtree lock ke bahar, throttled expired sweep (health se bhi), static
ETag/304 + asset lambi cache (HTML no-cache), POST body pehle parho
(rate-limit/404 par keep-alive zehreela nahi hota).
v9: audit fixes — handler timeout (slow-loris), POST body length guard,
rate-table bound, prepared disk cap + orphan tmp sweep, Range resume,
waiter deadlines, clear-cache cooldown, yt-dlp max_filesize.
v8: POST /api/clear-cache — controller se info/raw/prepared cache saaf
(active prepare jobs nahi chhute), cleared counts JSON mein wapas.

Per-platform handling for TikTok / YouTube / Instagram / Facebook.
Only public videos. Quality options come ONLY from the formats that
actually exist for that video, each with its real/estimated MB size
(null when unknown). No cookies, no login, no database.

Strength features (so many users at once stay smooth on a small server):
- /api/info result cache (30 min) + in-flight coalescing — same link
  50 log ek saath bhejen to ek hi asal extraction, baaki wahi jawab
- bounded info concurrency + honest JSON 429 "busy/queue" (hang/crash
  nahi), bounded handler threads (200 page users par RAM safe)
- prepared-download cache + in-flight de-duplication — the same
  url+quality is downloaded once and reused, even under a rush
- bounded concurrency for heavy prepare jobs (friendly 429 "busy"
  instead of hanging), per-IP rate limit, keep-alive HTTP/1.1,
  gzip static files, concurrent fragment downloads in yt-dlp

Honest limit: this makes a small/free server handle a rush far better,
but no code can make one free instance serve 1000 simultaneous heavy
downloads at full speed — that needs paid, scaled-out hosting.
"""
import copy
import gzip
import tarfile
import subprocess
import platform as _platform
import hashlib
import html as html_lib
import json
import os
import re
import secrets
import socket
import shutil
import tempfile
import threading
import time
import urllib.parse
import urllib.error
import urllib.request
from collections import OrderedDict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import yt_dlp
from yt_dlp.version import __version__ as YT_DLP_VERSION

BASE = Path(__file__).resolve().parent
PUBLIC = BASE / "public"
def env_int(name, default, lo, hi):
    """Galat env value par crash/deadlock nahi: default + clamp."""
    try:
        return max(lo, min(hi, int(os.environ.get(name, default))))
    except (TypeError, ValueError):
        return default


PORT = env_int("PORT", 8080, 1, 65535)
MAX_DURATION = 2 * 60 * 60          # 2 hours
MAX_SIZE_MB = 800

INFO_CACHE_TTL = 30 * 60            # seconds; hit par renew (sliding)
INFO_CACHE_MAX_AGE = 2 * 60 * 60    # hard cap: popular link bhi 2h baad fresh
INFO_CACHE_MAX = 500
INFO_RAW_MAX = 100                  # raw yt-dlp dicts bhari hote hain (RAM)
INFO_SLOTS = env_int("INFO_SLOTS", 6, 1, 32)
INFO_WAIT = 15                      # slot ka intezar, phir honest 429
MAX_HANDLER_THREADS = env_int("MAX_HANDLER_THREADS", 96, 8, 256)
# Queue caps: itne leader slot ka intezar kar rahe hon to naye ko foran
# honest 429 (handler thread 10-15s atka kar page/health nahi rokta;
# itni lambi queue se waqt par slot milna wese bhi mushkil tha).
INFO_QUEUE_MAX = env_int("INFO_QUEUE_MAX", 48, 1, 512)
PREPARE_QUEUE_MAX = env_int("PREPARE_QUEUE_MAX", 16, 1, 512)
PREPARED_TTL = 30 * 60
PREPARE_SLOTS = env_int("PREPARE_SLOTS", 4, 1, 16)
PREPARE_WAIT = 10                   # seconds to wait for a slot before 429
RATE_LIMIT = 30                     # info+prepare requests per IP per minute
RATE_WINDOW = 60
RATE_MAX_IPS = 10000                # rate table ki hard had (memory)
INFO_WAIT_TOTAL = 180               # coalesce waiter ki kul had, phir 429
PREPARE_WAIT_TOTAL = 900            # prepare waiter ki kul had, phir 429
PREPARED_MAX_FILES = env_int("PREPARED_MAX_FILES", 24, 1, 200)
# Disk kul 1GB hai aur POT runtime (node+bgutil) ~250MB leta hai,
# is liye prepared cache ki hadd 512MB (pehle 2048 disk se zyada thi).
PREPARED_MAX_MB = env_int("PREPARED_MAX_MB", 512, 100, 20000)
CLEAR_CACHE_COOLDOWN = 10           # seconds; baar-baar clear abuse rok
MAX_BODY = 65536
VERSION = "17"
# v16 pre-prepare: fresh info ke baad default quality pehle se tayyar.
PREPREPARE = os.environ.get("PREPREPARE", "1").strip() not in (
    "0", "false", "no")
PREPREPARE_MAX_MB = env_int("PREPREPARE_MAX_MB", 60, 1, 800)
# v16 parallel range download (YouTube adaptive formats).
PARALLEL_WORKERS = env_int("PARALLEL_WORKERS", 4, 1, 8)
PARALLEL_CHUNK = 4 * 1024 * 1024
# Optional bgutil PO-token provider (separate local HTTP server). When it
# answers /ping, YouTube extraction routes through it; when it is absent
# or down, extraction proceeds exactly as before. NOTE: a PO token does
# not guarantee bypassing IP-based bot checks on flagged datacenter IPs.
POT_BASE_URL = os.environ.get("POT_BASE_URL", "http://127.0.0.1:4416").rstrip("/")
# YouTube player clients tried (in order) when the PO provider is up.
# mweb first (upstream bgutil recommends it for GVS PO tokens); the rest
# are fallbacks if mweb is bot-walled. Override on Railway via env var
# YT_PLAYER_CLIENTS="mweb,tv,..." without a code change.
YT_PLAYER_CLIENTS = [c.strip() for c in os.environ.get(
    "YT_PLAYER_CLIENTS", "mweb,tv,web_safari,android_vr,ios").split(",")
    if c.strip()]
# YT_DEBUG=1 -> yt-dlp verbose to stderr (toggle in Railway variables to
# see the real extraction error in deploy logs). Default off.
YT_DEBUG = os.environ.get("YT_DEBUG", "").strip() in ("1", "true", "yes")
# Human pacing: a real person does not fire requests back-to-back.
# Seconds slept between extraction requests (env YT_SLEEP_REQUESTS,
# default 1, 0 disables). Helps IP reputation over time; it does not
# unblock an IP YouTube has already flagged.
try:
    YT_SLEEP_REQUESTS = max(0.0, float(os.environ.get("YT_SLEEP_REQUESTS", "0.2")))
except ValueError:
    YT_SLEEP_REQUESTS = 0.2
_POT_STATE = {"ok": False, "checked": 0.0}
_POT_LOCK = threading.Lock()


def pot_available():
    """True if the local PO-token server answers /ping (cached 30s)."""
    now = time.time()
    with _POT_LOCK:
        if now - _POT_STATE["checked"] < 30:
            return _POT_STATE["ok"]
    ok = False
    try:
        req = urllib.request.Request(POT_BASE_URL + "/ping")
        with urllib.request.urlopen(req, timeout=1.5) as resp:
            ok = resp.status == 200
    except Exception:
        ok = False
    with _POT_LOCK:
        _POT_STATE.update(ok=ok, checked=now)
    return ok


def pot_cached():
    """Health ke liye: sirf aakhri maloom haal, network ping NAHI
    (health halka/fast rahe, bojh mein bhi foran jawab)."""
    with _POT_LOCK:
        return bool(_POT_STATE["ok"])


# --- PO-token provider bootstrap (v13) -----------------------------------
# Wispbyte Python image mein node nahi hota, is liye bgutil provider kabhi
# chalta hi nahi tha (pot:false) aur YouTube ko traffic bot jaisa lagta
# tha. Ab server khud, background mein, official Node tarball la kar
# (checksum SHASUMS256.txt se verify), bgutil server setup karke local
# 127.0.0.1 par chalata hai. Kuch bhi fail ho to backend waisay hi chalta
# rehta hai jaisay pehle tha; health pot_bootstrap mein asal haal deta hai.
# Koi cookie/proxy/login nahi — token isi server ki IP se banta hai.
POT_BOOTSTRAP = os.environ.get("POT_BOOTSTRAP", "1").strip() not in (
    "0", "false", "no")
BGUTIL_VERSION = "2.0.2"  # requirements.txt plugin pin se match lazmi
NODE_VERSION = "22.14.0"
_POT_BOOT = {"state": "off", "node": None, "error": None}
_POT_BOOT_LOCK = threading.Lock()


def _pot_boot_set(state, node=None, error=None):
    with _POT_BOOT_LOCK:
        _POT_BOOT["state"] = state
        if node:
            _POT_BOOT["node"] = node
        if error is not None:
            _POT_BOOT["error"] = error
        elif state in ("starting", "ready"):
            _POT_BOOT["error"] = None


def pot_bootstrap_state():
    with _POT_BOOT_LOCK:
        return _POT_BOOT["state"]


def pot_bootstrap_error():
    """Health ke liye aakhri bootstrap fail ki asal wajah (chhoti)."""
    with _POT_BOOT_LOCK:
        return _POT_BOOT["error"]


def _node_env(node, **extra):
    """Bootstrap env: node bin PATH mein sab se pehle.

    npm ke lifecycle scripts (canvas, @swc/core install) `node` ko
    PATH se uthate hain; bootstrap node PATH mein na ho to sh
    "node: not found" exit 127 deta hai (v13 live fail ki wajah)."""
    node_bin = str(Path(node).resolve().parent)
    path = os.environ.get("PATH", "")
    env = dict(os.environ,
               PATH=node_bin + (os.pathsep + path if path else ""))
    env.update(extra)
    return env


def _run_bootstrap_step(name, cmd, cwd, env, timeout=900):
    """Step chalao; fail par asal output error mein (sirf exit code nahi)."""
    try:
        return subprocess.run(cmd, cwd=cwd, env=env, check=True,
                              timeout=timeout, capture_output=True,
                              text=True)
    except subprocess.CalledProcessError as exc:
        tail = ((exc.stdout or "") + "\n" + (exc.stderr or "")).strip()
        raise RuntimeError(
            f"{name} fail exit {exc.returncode}: {tail[-1200:]}") from exc
    except subprocess.TimeoutExpired as exc:
        tail = ((exc.stdout or b"") if isinstance(exc.stdout, bytes)
                else (exc.stdout or ""))
        if isinstance(tail, bytes):
            tail = tail.decode(errors="replace")
        raise RuntimeError(
            f"{name} timeout {timeout}s: {tail.strip()[-600:]}") from exc


def js_node_path():
    """yt-dlp JS runtime ke liye node: PATH wala, warna bootstrap wala."""
    with _POT_BOOT_LOCK:
        node = _POT_BOOT["node"]
    if node and os.path.isfile(node):
        return node
    return shutil.which("node")


def _pot_runtime_dir():
    custom = os.environ.get("POT_RUNTIME_DIR", "").strip()
    candidates = [custom] if custom else []
    candidates += [str(Path(__file__).resolve().parent / ".pot-runtime"),
                   str(Path(tempfile.gettempdir()) / "s-download-pot")]
    for cand in candidates:
        try:
            Path(cand).mkdir(parents=True, exist_ok=True)
            probe = Path(cand) / ".write-probe"
            probe.write_text("ok")
            probe.unlink()
            return Path(cand)
        except Exception:
            continue
    return None


def _node_arch(machine=None):
    machine = (machine or _platform.machine()).lower()
    return {"x86_64": "x64", "amd64": "x64",
            "aarch64": "arm64", "arm64": "arm64"}.get(machine)


def _parse_shasums(text, filename):
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].lstrip("*") == filename:
            return parts[0].lower()
    return None


def _download(url, dest, timeout=300):
    req = urllib.request.Request(url, headers={"User-Agent": "s-download"})
    with urllib.request.urlopen(req, timeout=timeout) as resp, \
            open(dest, "wb") as fh:
        shutil.copyfileobj(resp, fh, 1024 * 256)


def _check_node(node):
    """node --version self-check; na chale to asal wajah error mein."""
    try:
        out = subprocess.run([node, "--version"], capture_output=True,
                             text=True, timeout=30)
    except OSError as exc:
        raise RuntimeError(f"node chal hi nahi raha ({node}): {exc}")
    if out.returncode != 0 or not out.stdout.strip().startswith("v"):
        raise RuntimeError(
            f"node --version fail exit {out.returncode}: "
            f"{(out.stdout + out.stderr).strip()[-400:]}")
    return out.stdout.strip()


def _ensure_node(runtime):
    found = shutil.which("node")
    if found:
        _check_node(found)
        return found
    cached = runtime / "node" / "bin" / "node"
    if cached.is_file():
        try:
            _check_node(str(cached))
            return str(cached)
        except RuntimeError:
            # Aadha/kharab cached node: saaf karke dobara lao.
            shutil.rmtree(runtime / "node", ignore_errors=True)
    arch = _node_arch()
    if not arch:
        raise RuntimeError(f"node ke liye arch nahi mila: {_platform.machine()}")
    name = f"node-v{NODE_VERSION}-linux-{arch}.tar.xz"
    base = f"https://nodejs.org/dist/v{NODE_VERSION}"
    sums_req = urllib.request.Request(
        f"{base}/SHASUMS256.txt", headers={"User-Agent": "s-download"})
    with urllib.request.urlopen(sums_req, timeout=60) as resp:
        expected = _parse_shasums(resp.read().decode(), name)
    if not expected:
        raise RuntimeError("node checksum list mein file nahi mili")
    tarball = runtime / name
    _download(f"{base}/{name}", tarball)
    digest = hashlib.sha256(tarball.read_bytes()).hexdigest()
    if digest != expected:
        tarball.unlink(missing_ok=True)
        raise RuntimeError("node tarball checksum match nahi hua")
    prefix = f"node-v{NODE_VERSION}-linux-{arch}/"
    keep = (prefix + "bin/node", prefix + "lib/node_modules/npm/")
    with tarfile.open(tarball, "r:xz") as tf:
        for member in tf.getmembers():
            if not (member.name == keep[0]
                    or member.name.startswith(keep[1])):
                continue
            member.name = member.name[len(prefix):]
            tf.extract(member, runtime / "node", filter="data")
    tarball.unlink(missing_ok=True)
    cached.chmod(0o755)
    if not cached.is_file():
        raise RuntimeError("node extract ke baad nahi mila")
    _check_node(str(cached))
    return str(cached)


def _ensure_bgutil(runtime, node):
    server_dir = runtime / "bgutil" / "server"
    if (server_dir / "build" / "main.js").is_file():
        return server_dir
    tarball = runtime / f"bgutil-{BGUTIL_VERSION}.tar.gz"
    _download("https://codeload.github.com/Brainicism/"
              f"bgutil-ytdlp-pot-provider/tar.gz/refs/tags/{BGUTIL_VERSION}",
              tarball)
    dest = runtime / "bgutil-src"
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    with tarfile.open(tarball, "r:gz") as tf:
        tf.extractall(dest, filter="data")
    tarball.unlink(missing_ok=True)
    roots = [d for d in dest.iterdir() if d.is_dir()]
    if not roots:
        raise RuntimeError("bgutil source khali nikla")
    src_server = roots[0] / "server"
    npm_cli = (Path(node).resolve().parent.parent
               / "lib" / "node_modules" / "npm" / "bin" / "npm-cli.js")
    if not npm_cli.is_file():
        raise RuntimeError("npm nahi mila, bgutil setup nahi ho sakta")
    env = _node_env(node, npm_config_cache=str(runtime / "npm-cache"),
                    HOME=str(runtime))
    for name, cmd in (
            ("npm ci", [node, str(npm_cli), "ci",
                        "--no-audit", "--no-fund"]),
            ("tsc build", [node, str(npm_cli), "exec", "--", "tsc"]),
            ("npm prune", [node, str(npm_cli), "prune", "--omit=dev",
                           "--no-audit", "--no-fund"])):
        _run_bootstrap_step(name, cmd, src_server, env)
    target = runtime / "bgutil"
    if target.exists():
        shutil.rmtree(target)
    shutil.move(str(roots[0]), str(target))
    shutil.rmtree(dest, ignore_errors=True)
    # Disk sirf 1GB hai: npm cache setup ke baad zaroori nahi.
    shutil.rmtree(runtime / "npm-cache", ignore_errors=True)
    if not (server_dir / "build" / "main.js").is_file():
        raise RuntimeError("bgutil build ke baad main.js nahi mila")
    return server_dir


def _pot_bootstrap_once():
    try:
        if pot_available():
            _pot_boot_set("ready", shutil.which("node"))
            return
        _pot_boot_set("starting")
        runtime = _pot_runtime_dir()
        if runtime is None:
            raise RuntimeError("runtime folder likhne ke liye nahi mila")
        node = _ensure_node(runtime)
        _pot_boot_set("starting", node)
        server_dir = _ensure_bgutil(runtime, node)
        port = urllib.parse.urlparse(POT_BASE_URL).port or 4416
        env = _node_env(node,
                        NODE_OPTIONS="--max-old-space-size=160",
                        HOME=str(runtime))
        while True:
            proc = subprocess.Popen(
                [node, "build/main.js", "--host", "127.0.0.1",
                 "--port", str(port)],
                cwd=server_dir, env=env,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            for _ in range(60):
                if pot_available():
                    _pot_boot_set("ready", node)
                    break
                if proc.poll() is not None:
                    break
                time.sleep(2)
            proc.wait()
            _pot_boot_set("starting", node)
            print("PO-token provider band ho gaya, dobara utha raha hoon",
                  flush=True)
            time.sleep(10)
    except Exception as exc:
        _pot_boot_set("failed", error=str(exc)[-1200:])
        print(f"PO-token bootstrap fail: {exc}", flush=True)
        raise


def _pot_bootstrap_worker():
    # Transient fail (network/disk) par hamesha band na rahe: 3 koshish.
    for attempt in range(3):
        try:
            _pot_bootstrap_once()
            return
        except Exception:
            if attempt == 2:
                return
            time.sleep(60)


def start_pot_bootstrap():
    if not POT_BOOTSTRAP:
        _pot_boot_set("off")
        return None
    thread = threading.Thread(target=_pot_bootstrap_worker, daemon=True,
                              name="pot-bootstrap")
    thread.start()
    return thread


def youtube_opts(opts, use_pot=True):
    """Add PO-token provider args for YouTube when the provider is up.

    Returns True if PO-token args were added (so callers can retry
    plain if the PO path itself fails with a bot check)."""
    # Human pacing on every YouTube attempt (PO and plain retry alike):
    # pause between extraction requests, and a short randomized pause
    # before each download, like a person clicking through.
    # Opt names verified against yt-dlp 2026.12.12 YoutubeDL params.
    # No custom http_headers/User-Agent: yt-dlp already sends
    # browser-like std headers and each player client sets its own;
    # a hand-set UA mismatching the client would worsen bot score.
    if YT_SLEEP_REQUESTS > 0:
        opts["sleep_interval_requests"] = YT_SLEEP_REQUESTS
    if use_pot and pot_available():
        opts["extractor_args"] = {
            "youtubepot-bgutilhttp": {"base_url": [POT_BASE_URL]},
            "youtube": {"player_client": list(YT_PLAYER_CLIENTS)},
        }
        node = js_node_path()
        if node:
            opts["js_runtimes"] = {"node": {"path": node}}
        return True
    return False


def base_opts():
    """Shared yt-dlp opts for every platform/extraction."""
    return {
        "quiet": not YT_DEBUG, "no_warnings": not YT_DEBUG,
        "verbose": YT_DEBUG, "noplaylist": True,
        "socket_timeout": 20, "retries": 3, "fragment_retries": 3,
        "http_chunk_size": 10 * 1024 * 1024,
        # Force IPv4: some datacenter IPv6 egress ranges are flagged by
        # YouTube sooner; harmless for the other platforms.
        "source_address": "0.0.0.0",
    }


def is_bot_check(exc):
    msg = str(exc).lower()
    return "not a bot" in msg or "confirm you" in msg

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
        p = urllib.parse.urlparse((url or "").strip())
    except Exception:
        return None
    if p.scheme not in ("http", "https") or not p.hostname:
        return None
    host = p.hostname.lower()
    for base, name in ALLOWED_HOSTS.items():
        if host == base or host.endswith("." + base):
            return name
    return None


def normalize_url(url):
    """Cache key: same video via share/tracking links hits the same entry."""
    try:
        p = urllib.parse.urlparse((url or "").strip())
    except Exception:
        return (url or "").strip()
    host = (p.hostname or "").lower()
    for prefix in ("www.", "m.", "vm.", "vt.", "web."):
        if host.startswith(prefix):
            host = host[len(prefix):]
            break
    path = p.path.rstrip("/") or "/"
    # Keep only the query params that identify the video itself.
    keep = {"v", "video_id", "reel", "story_fbid", "id"}
    qs = [(k, v) for k, v in urllib.parse.parse_qsl(p.query) if k in keep]
    if host == "youtu.be" and path != "/":
        return f"youtube.com/watch?v={path[1:]}"
    query = urllib.parse.urlencode(sorted(qs))
    return host + path + (("?" + query) if query else "")


def friendly_error(exc, platform=None):
    msg = str(exc).lower()
    if is_bot_check(exc):
        name = platform or "Platform"
        return (f"{name} server ko abhi rok raha hai (bot check). "
                "Thodi der baad dobara try karo.")
    login_wall = any(k in msg for k in (
        "private", "login", "sign in", "cookies", "age", "members-only",
        "not available in your country", "checkpoint", "challenge_required",
        "rate-limit reached", "empty media response"))
    if login_wall:
        if platform == "Instagram":
            return ("Instagram login maang raha hai — sirf public reel/post "
                    "download hogi. Link public hai to dobara try karo.")
        if platform == "Facebook":
            return ("Facebook login maang raha hai — sirf public video/reel "
                    "download hogi. Link public hai to dobara try karo.")
        if platform == "TikTok":
            return ("Ye TikTok video private hai ya login maang rahi hai. "
                    "Sirf public videos download hoti hain.")
        return ("This video is private or needs login. "
                "Only public videos can be downloaded.")
    if any(k in msg for k in ("429", "403", "blocked", "bot", "captcha",
                              "too many requests", "rate")):
        name = platform or "Platform"
        return (f"{name} server ko abhi rok raha hai. "
                "Thodi der baad dobara try karo.")
    if any(k in msg for k in ("unsupported url", "no video", "not a video",
                              "unable to extract", "404", "removed", "deleted")):
        return "Is link par video nahi mili. Link check karke dobara try karo."
    return "Video nahi mil saki. Link check karke dobara try karo."


# Bot-check fallback: pehla tareeqa (default/POT clients) rok jaye to
# ye client sets bari bari try hote hain. Kuch videos par ek client
# bot-walled hota hai, doosra chal jata hai. IP-based sakht rok par ye
# bhi fail ho sakta hai — guarantee nahi, sirf asal doosra mauqa hai.
# Hadd: kul 4 fallback attempts, kul ~90s; us ke baad honest error.
YT_FALLBACK_CLIENT_SETS = [["tv"], ["android_vr"], ["ios"],
                           ["web_safari"], ["mweb"]]
YT_FALLBACK_MAX = 4
YT_FALLBACK_DEADLINE = 90  # seconds, saare fallback mila kar


def _extract_once(url, platform, download, outtmpl, fmt, use_pot,
                  player_clients=None):
    """One extraction attempt. Returns (info, pot_was_used)."""
    opts = base_opts()
    opts["nocheckcertificate"] = False
    if download:
        opts.update({"format": fmt, "outtmpl": outtmpl,
                     "merge_output_format": "mp4", "overwrites": True,
                     "max_filesize": MAX_SIZE_MB * 1_000_000,
                     "concurrent_fragment_downloads": 8})
    pot_used = False
    if platform == "YouTube":
        # Prefer formats with real filesizes where YouTube offers them;
        # the quality ladder itself comes from the actual format list.
        opts["youtube_include_dash_manifest"] = True
        if player_clients:
            # Fallback attempt: sirf ye client; POT provider up ho to
            # token is client ko bhi do (tv/web_safari bhi token lete
            # hain). Retries kam taake har attempt jaldi khatam ho.
            opts["retries"] = 1
            opts["socket_timeout"] = 15
            opts["extractor_args"] = {
                "youtube": {"player_client": list(player_clients)}}
            if use_pot and pot_available():
                opts["extractor_args"]["youtubepot-bgutilhttp"] = {
                    "base_url": [POT_BASE_URL]}
                pot_used = True
            # v16: visionos tez rastay par sleep nahi — ek user ki ek
            # extraction hai, sub-requests ke beech rukna sirf der hai
            # (local naap ~0.3s). Fallback/POT par pacing waisi hi.
            if YT_SLEEP_REQUESTS > 0 and list(player_clients) != YT_FAST_CLIENTS:
                opts["sleep_interval_requests"] = YT_SLEEP_REQUESTS
            node = js_node_path()
            if node:
                opts["js_runtimes"] = {"node": {"path": node}}
        else:
            pot_used = youtube_opts(opts, use_pot=use_pot)
    with yt_dlp.YoutubeDL(opts) as ydl:
        # process=False: keep the raw format list untouched so the exact
        # quality the user picks can be downloaded later from this same
        # info dict (process_ie_result) with no second webpage extract.
        info = ydl.extract_info(url, download=False, process=False)
    if info and info.get("entries"):        # playlist slipped through: first item
        entries = [e for e in info["entries"] if e]
        if entries:
            info = entries[0]
    return info, pot_used


# v15 FULL FAST: pehle sirf visionos client. Naap (2026-12-27, local
# yt-dlp 2026.12.12): visionos akela ~3s + full ladder (2160 tak, Short
# par 1080 tak); purana 5-client POT rasta ~11s local / live info
# 11-15s aur sirf 360p (mweb waghera adaptive ladder nahi dete, aur
# yt-dlp list ke saare client bari bari chalata hai). visionos ko JS
# player bhi nahi chahiye (REQUIRE_JS_PLAYER False) aur PO token bhi
# nahi — is liye tez hai. Rok lage ya kamzor ladder aaye to purana POT
# human rasta waisay hi chalta hai, quality/speed dono ka asal farq.
YT_FAST_CLIENTS = ["visionos"]


def _ladder_top(info):
    """Info mein sab se bari asal video quality (short side), 0 agar
    koi video format hi nahi (sirf storyboard/audio)."""
    top = 0
    for f in (info or {}).get("formats") or []:
        if f.get("vcodec") in (None, "none"):
            continue
        w, h = f.get("width"), f.get("height")
        short = min(w, h) if (w and h) else (h or w)
        if short:
            top = max(top, short)
    return top


def _hard_error(exc):
    """Private/login/age/removed: doosra client bhi nahi chalega,
    waqt zaya kiye baghair wahi error do. Bot-check hard nahi hai
    (us mein 'sign in' aata hai, is liye pehle woh check)."""
    if is_bot_check(exc):
        return False
    msg = str(exc).lower()
    return any(k in msg for k in (
        "private", "login", "age", "members-only",
        "not available in your country", "removed", "deleted", "404"))


def extract(url, platform=None, download=False, outtmpl=None, fmt=None):
    if platform != "YouTube":
        info, _ = _extract_once(url, platform, download, outtmpl, fmt,
                                use_pot=True)
        return info
    weak_info = None
    last_exc = None
    # 1) Tez rasta: visionos akela, POT/JS baghair.
    try:
        info, _ = _extract_once(url, platform, download, outtmpl, fmt,
                                use_pot=False,
                                player_clients=YT_FAST_CLIENTS)
        if _ladder_top(info) > 360:
            return info
        weak_info = info  # chal to gaya, ladder kamzor hai
    except Exception as exc:
        if _hard_error(exc):
            raise
        last_exc = exc
    # 2) POT human rasta: purana 5-client + PO token (owner Short isi
    # se chali thi). Kamzor tez natija haath mein ho to behtar ladder
    # wala rakho; ye rasta fail ho to kamzor wala hi wapas do.
    try:
        info, _ = _extract_once(url, platform, download, outtmpl, fmt,
                                use_pot=True)
        if weak_info is None or _ladder_top(info) >= _ladder_top(weak_info):
            return info
        return weak_info
    except Exception as exc:
        if weak_info is not None and _ladder_top(weak_info) > 0:
            return weak_info
        if _hard_error(exc):
            raise
        last_exc = exc
    # 3) POT rasta bot-walled ho to ek plain retry (default clients).
    if pot_available():
        try:
            info, _ = _extract_once(url, platform, download, outtmpl,
                                    fmt, use_pot=False)
            return info
        except Exception as plain_exc:
            if not is_bot_check(plain_exc):
                raise
            last_exc = plain_exc
    # 4) Alternate player clients bari bari, hadd ke andar.
    deadline = time.time() + YT_FALLBACK_DEADLINE
    attempts = 0
    for clients in YT_FALLBACK_CLIENT_SETS:
        if attempts >= YT_FALLBACK_MAX or time.time() >= deadline:
            break
        attempts += 1
        try:
            info, _ = _extract_once(
                url, platform, download, outtmpl, fmt, use_pot=True,
                player_clients=clients)
            return info
        except Exception as fb_exc:
            if not is_bot_check(fb_exc):
                raise
            last_exc = fb_exc
    raise last_exc


def download_from_info(info, fmt, outtmpl, platform=None):
    """Download using an already-extracted info dict. Avoids a second
    webpage extract (faster, and far less likely to trip bot checks).
    v16: POT/sleep yahan dobara nahi — info tayyar hai, format URLs
    usi mein hain; POT args process par token ki ghair-zaroori koshish
    aur der karte thay."""
    opts = base_opts()
    opts.update({
        "format": fmt, "outtmpl": outtmpl,
        "merge_output_format": "mp4", "overwrites": True,
        # Size pehle se maloom ho to yt-dlp wahin rok de; unknown size
        # par download ke baad wala asal size check phir bhi hai.
        "max_filesize": MAX_SIZE_MB * 1_000_000,
        "concurrent_fragment_downloads": 8,
    })
    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.process_ie_result(copy.deepcopy(info), download=True)


# --- v16 parallel range download -------------------------------------
# YouTube ek connection ko throttle karta hai (live prepare ~1.8MB/s,
# local ek range 15.7MB par 32s, 2 parallel range 8.8s). Video+audio
# ke 4MB range chunks 4 workers mein parallel laao, phir ffmpeg -c copy
# merge (quality bilkul wahi, re-encode nahi). Sirf tab jab format ki
# asal URL + filesize maloom ho; kuch bhi fail ho to caller puranay
# yt-dlp rastay par jata hai. URL sirf extractor ke diye hue format se
# aata hai, user input se nahi.
def _range_download(url, headers, size, path):
    """Ek file parallel range chunks mein. Asal bytes verify."""
    if not url or not size or size <= 0:
        raise ValueError("range download: size maloom nahi")
    if size > MAX_SIZE_MB * 1_000_000:
        raise ValueError("range download: size hadd se zyada")
    chunks = [(s, min(size - 1, s + PARALLEL_CHUNK - 1))
              for s in range(0, size, PARALLEL_CHUNK)]
    with open(path, "wb") as fh:
        fh.truncate(size)
    errors = []

    def one(span):
        start, end = span
        want = end - start + 1
        last = None
        for _ in range(3):
            try:
                req = urllib.request.Request(url, headers={
                    **(headers or {}),
                    "Range": f"bytes={start}-{end}"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    if getattr(resp, "status", 200) != 206:
                        raise ValueError(
                            f"range jawab {getattr(resp, 'status', '?')}")
                    data = resp.read()
                if len(data) != want:
                    raise ValueError(
                        f"range bytes {len(data)} != {want}")
                with open(path, "r+b") as fh:
                    fh.seek(start)
                    fh.write(data)
                return
            except Exception as exc:  # retry, phir asal error upar
                last = exc
        errors.append(last)

    workers = max(1, min(PARALLEL_WORKERS, len(chunks)))
    threads = []
    # Simple bounded pool: chunks ko workers mein baant kar chalao.
    buckets = [chunks[i::workers] for i in range(workers)]

    def run(bucket):
        for span in bucket:
            one(span)
            if errors:
                return

    for bucket in buckets:
        th = threading.Thread(target=run, args=(bucket,), daemon=True)
        th.start()
        threads.append(th)
    for th in threads:
        th.join()
    if errors:
        raise errors[0]
    if os.path.getsize(path) != size:
        raise ValueError("range download: file size match nahi")


def _parallel_youtube_download(info, format_id, tmp):
    """Chosen YouTube format parallel laao + merge. File path wapas.
    Eligible na ho / fail ho to exception — caller yt-dlp par jayega."""
    formats = (info or {}).get("formats") or []
    chosen = next((f for f in formats
                   if str(f.get("format_id")) == str(format_id)), None)
    if not chosen or not chosen.get("url"):
        raise ValueError("parallel: format URL nahi")
    if not (chosen.get("url") or "").startswith(("http://", "https://")):
        raise ValueError("parallel: format URL http nahi")
    vsize = chosen.get("filesize") or chosen.get("filesize_approx")
    if not vsize:
        raise ValueError("parallel: filesize maloom nahi")
    has_audio = chosen.get("acodec") not in (None, "none")
    audio = None
    if not has_audio:
        audio, _ = best_audio(formats, info.get("duration"))
        if (not audio or not audio.get("url")
                or audio.get("ext") != "m4a"
                or not (audio.get("filesize")
                        or audio.get("filesize_approx"))):
            raise ValueError("parallel: m4a audio tayyar nahi")
    vpath = os.path.join(tmp, "video.part")
    out = os.path.join(tmp, "video.mp4")
    if audio is None:
        _range_download(chosen["url"], chosen.get("http_headers"),
                        int(vsize), vpath)
        os.replace(vpath, out)
        return out
    # Video + audio ek saath (yt-dlp bari bari lata tha).
    apath = os.path.join(tmp, "audio.part")
    errors = []

    def grab(fmt, size, path):
        try:
            _range_download(fmt["url"], fmt.get("http_headers"),
                            int(size), path)
        except Exception as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=grab, args=(chosen, vsize, vpath),
                         daemon=True),
        threading.Thread(
            target=grab,
            args=(audio,
                  audio.get("filesize") or audio.get("filesize_approx"),
                  apath),
            daemon=True),
    ]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    if errors:
        raise errors[0]
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise ValueError("parallel: ffmpeg nahi mila")
    proc = subprocess.run(
        [ffmpeg, "-y", "-v", "error", "-i", vpath, "-i", apath,
         "-c", "copy", out],
        capture_output=True, timeout=180)
    if proc.returncode != 0 or not os.path.exists(out):
        raise ValueError("parallel: merge fail "
                         + proc.stderr.decode("utf-8", "ignore")[:200])
    for p in (vpath, apath):
        try:
            os.remove(p)
        except OSError:
            pass
    return out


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


def build_qualities(info, platform=None):
    """Quality options ONLY from formats that actually exist for this video.

    YouTube: full ladder, deduped by height. TikTok: actual formats,
    portrait labelled by short side, no-watermark preferred when offered.
    Instagram/Facebook: actual formats with HD/SD note when height known.
    """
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
        note = ((f.get("format_note") or "") + " " +
                str(f.get("format_id") or "")).lower()
        watermark_penalty = -5 if "watermark" in note else 0
        return (
            watermark_penalty,
            1 if (f.get("protocol") or "https").startswith("http") else 0,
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
        has_audio = f.get("acodec") not in (None, "none")
        size = fmt_size_bytes(f, duration)
        if size is not None and not has_audio:
            # Video-only format: the download merges best audio, count it too.
            size = size + audio_size if audio_size else None
        note = ""
        if platform == "TikTok":
            note = "Portrait" if (w and h and h > w) else "Original"
        elif platform in ("Instagram", "Facebook") and short:
            note = "HD" if short >= 720 else "SD"
        qualities.append({
            "label": f"{short}p" if short else "Original",
            "note": note,
            "height": h, "width": w, "ext": "mp4",
            "size_mb": round(size / 1_000_000, 1) if size else None,
            "format_id": str(f["format_id"]),
            "has_audio": has_audio,
            "_sort": short or 0,
        })
    qualities.sort(key=lambda q: q["_sort"], reverse=True)
    if platform == "TikTok" and qualities and qualities[0]["note"] == "Portrait":
        qualities[0]["note"] = "Original • Portrait"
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


# -- info cache -----------------------------------------------------------
# LRU (OrderedDict): cap par sirf sab se purana istemal-shuda entry jata
# hai, poora dict sort nahi hota (pehle har put par sort tha). Hit par
# TTL renew hota hai taake mashhoor link har 30 min par dobara extract
# na ho, lekin hard cap INFO_CACHE_MAX_AGE ke baad fresh lazmi hai
# (purani quality/size hamesha chipki nahi rehti). Deepcopy lock ke
# BAHAR: raw dict bara hota hai, lock ke andar copy sab ko rokta tha.
INFO_CACHE = OrderedDict()   # key -> (expires, payload, created)
INFO_RAW = OrderedDict()     # key -> (expires, raw yt-dlp info, created)
INFO_CACHE_LOCK = threading.Lock()


def _cache_get(cache, key, deep=True):
    now = time.time()
    with INFO_CACHE_LOCK:
        entry = cache.get(key)
        if not entry:
            return None
        expires, value, created = entry
        if expires <= now:
            del cache[key]
            return None
        cache.move_to_end(key)
        # Sliding renew, hard age cap ke andar.
        cache[key] = (min(now + INFO_CACHE_TTL,
                          created + INFO_CACHE_MAX_AGE), value, created)
    return copy.deepcopy(value) if deep else value


def info_cache_get(key):
    return _cache_get(INFO_CACHE, key)


def _cache_put(cache, key, value, cap):
    now = time.time()
    with INFO_CACHE_LOCK:
        cache[key] = (now + INFO_CACHE_TTL, value, now)
        cache.move_to_end(key)
        while len(cache) > cap:
            cache.popitem(last=False)   # LRU: sab se purana istemal gaya


def info_cache_put(key, payload, raw=None):
    _cache_put(INFO_CACHE, key, copy.deepcopy(payload), INFO_CACHE_MAX)
    if raw is not None:
        _cache_put(INFO_RAW, key, raw, INFO_RAW_MAX)


def info_raw_get(key):
    # Deepcopy NAHI: raw dict bara hota hai aur wahid caller
    # (prepare_download -> download_from_info) istemal se pehle khud
    # deepcopy karta hai. Pehle do baar copy hoti thi (CPU+RAM zaya).
    # Caller isay mutate na kare.
    return _cache_get(INFO_RAW, key, deep=False)


_LAST_SWEEP = 0.0
_SWEEP_LOCK = threading.Lock()


def sweep_expired(force=False):
    """Expired info/raw/prepared saaf — throttled (60s) taake health/
    page burst par bojh na bane; cap pehle hi memory/disk bound rakhta
    hai, ye sirf purani cheez waqt par hatata hai. rmtree lock ke bahar."""
    global _LAST_SWEEP
    now = time.time()
    with _SWEEP_LOCK:
        if not force and now - _LAST_SWEEP < 60:
            return {"info": 0, "raw": 0, "prepared": 0}
        _LAST_SWEEP = now
    counts = {}
    with INFO_CACHE_LOCK:
        for name, cache in (("info", INFO_CACHE), ("raw", INFO_RAW)):
            dead = [k for k, v in cache.items() if v[0] <= now]
            for k in dead:
                del cache[k]
            counts[name] = len(dead)
    counts["prepared"] = cleanup_prepared(force=True)
    return counts


def sweep_expired_async():
    """Health/page request ko sweep se kabhi na roko: waqt ho gaya ho
    to ek background daemon thread saaf kar de, jawab foran jaye.
    (Pehle har 60s mein ek health request rmtree tak khud karti thi —
    controller ko wahi health slow dikhti thi.)"""
    now = time.time()
    with _SWEEP_LOCK:
        if now - _LAST_SWEEP < 60:
            return False
    threading.Thread(target=sweep_expired, daemon=True,
                     name="sweep").start()
    return True


class _OgRedirectHandler(urllib.request.HTTPRedirectHandler):
    """og fetch sirf Facebook hosts par rahe — redirect se andar ke
    address (SSRF) par nahi jaye."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        host = (urllib.parse.urlparse(newurl).hostname or "").lower()
        if not any(host == b or host.endswith("." + b)
                   for b in ("facebook.com", "fb.watch", "fbcdn.net")):
            raise urllib.error.URLError("og redirect blocked: " + host)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_OG_OPENER = urllib.request.build_opener(_OgRedirectHandler)


def facebook_og(url):
    """Facebook aksar title/thumbnail/hashtags nahi deta download ke
    bawajood. Page ke og: tags se title, description, tasveer laao."""
    out = {}
    for ua in ("facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)",
               "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": ua})
            with _OG_OPENER.open(req, timeout=8) as r:
                page = r.read(600000).decode("utf-8", "ignore")
        except Exception:
            continue
        for prop, key in (("og:title", "title"), ("og:description", "description"),
                          ("og:image", "thumbnail")):
            if key in out:
                continue
            m = (re.search(r"property=[\"']" + prop + r"[\"'][^>]*content=[\"']([^\"']*)", page)
                 or re.search(r"content=[\"']([^\"']*)[\"'][^>]*property=[\"']" + prop, page))
            if m and m.group(1).strip():
                out[key] = html_lib.unescape(m.group(1)).strip()
        if out.get("title") and out.get("thumbnail"):
            break
    return out


def payload_from_info(info, platform, url=""):
    duration = info.get("duration")
    if duration and duration > MAX_DURATION:
        raise ValueError("Ye video 2 ghantay se lambi hai. Chhoti video chuno.")
    qualities = build_qualities(info, platform)
    if not qualities:
        raise RuntimeError("no video formats")
    thumb = info.get("thumbnail")
    if not thumb and info.get("thumbnails"):
        thumb = info["thumbnails"][-1].get("url")
    width = info.get("width")
    height = info.get("height")
    if not width or not height:
        best = max(qualities, key=lambda q: (q.get("width") or 0) * (q.get("height") or 0),
                   default={})
        width = width or best.get("width")
        height = height or best.get("height")
    is_vertical = bool(width and height and height > width)
    is_short = bool(is_vertical and (
        "/shorts/" in (url or "") or platform in ("TikTok", "Instagram")
        or (duration and duration <= 180)))
    title = (info.get("title") or "").strip()
    hashtags = extract_hashtags(info)
    if platform == "Facebook" and url and (
            not thumb or not hashtags or title.lower() in ("", "facebook", "untitled video")
            or title.isdigit()):
        og = facebook_og(url)
        if og.get("thumbnail") and not thumb:
            thumb = og["thumbnail"]
        desc = (info.get("description") or og.get("description") or "").strip()
        if title.lower() in ("", "facebook", "untitled video") or title.isdigit():
            title = (og.get("title") or desc.splitlines()[0] if desc else "") or title
        if not hashtags and desc:
            hashtags = extract_hashtags({"title": title, "description": desc})
    return {
        "platform": platform,
        "title": title or "Facebook video" if platform == "Facebook" else title or "Untitled video",
        "thumbnail": thumb,
        "duration": duration,
        "uploader": info.get("uploader") or info.get("channel") or "",
        "hashtags": hashtags,
        "qualities": qualities,
        "width": width,
        "height": height,
        "is_vertical": is_vertical,
        "is_short": is_short,
        "video_id": info.get("id") or "",
    }


class BusyError(ValueError):
    """Server busy hai — handler isay honest JSON 429 banata hai."""
    pass


INFO_INFLIGHT = {}      # key -> {"event", "payload", "error"}
INFO_SEM = threading.BoundedSemaphore(INFO_SLOTS)
INFO_ACTIVE = 0
INFO_WAITING = 0        # slot queue mein kharay leader (cap INFO_QUEUE_MAX)


def info_payload(url, platform_hint=None):
    # The host decides the platform; a frontend hint never overrides it.
    platform = platform_for(url)
    if not platform:
        raise ValueError(
            "Sirf TikTok, YouTube, Instagram aur Facebook ke link chalte hain.")
    if platform_hint and platform_hint != platform:
        raise ValueError(
            f"Ye {platform} ka link hai, {platform_hint} walay hisse mein "
            f"nahi chalega. {platform} wala hissa kholo.")
    key = normalize_url(url)
    cached = info_cache_get(key)
    if cached is not None:
        cached["cached"] = True
        return cached
    # Coalescing: same link ek saath bohat log bhejen to sirf leader
    # asal extraction karta hai, baaki usi jawab ka intezar karte hain.
    while True:
        with INFO_CACHE_LOCK:
            flight = INFO_INFLIGHT.get(key)
            if flight is None:
                flight = {"event": threading.Event(), "payload": None,
                          "error": None}
                INFO_INFLIGHT[key] = flight
                leader = True
            else:
                leader = False
        if not leader:
            # Kul intezar ki had: leader kahin atak jaye to waiter
            # hamesha ke liye handler thread nahi rokta, honest 429.
            if not flight["event"].wait(timeout=INFO_WAIT_TOTAL):
                raise BusyError(
                    "Server abhi busy hai — video ki maloomat mein der "
                    "ho rahi hai. Thoda intezar karke dobara try karo.")
            if flight["payload"] is not None:
                out = copy.deepcopy(flight["payload"])
                out["cached"] = True
                return out
            if flight["error"]:
                e = flight["error"]
                raise type(e)(str(e)) if isinstance(e, ValueError) else e
            cached = info_cache_get(key)
            if cached is not None:
                cached["cached"] = True
                return cached
            continue
        global INFO_ACTIVE, INFO_WAITING
        try:
            # Double-check: leader bannay se pehle kisi aur ne cache
            # bhar diya ho to dobara extraction nahi (coalesce race).
            cached = info_cache_get(key)
            if cached is not None:
                flight["payload"] = copy.deepcopy(cached)
                cached["cached"] = True
                return cached
            with INFO_CACHE_LOCK:
                if INFO_WAITING >= INFO_QUEUE_MAX:
                    raise BusyError(
                        "Server abhi busy hai — bohat log ek saath video "
                        "dekh rahe hain. Thoda intezar karke dobara try karo.")
                INFO_WAITING += 1
            try:
                got_slot = INFO_SEM.acquire(timeout=INFO_WAIT)
            finally:
                with INFO_CACHE_LOCK:
                    INFO_WAITING -= 1
            if not got_slot:
                raise BusyError(
                    "Server abhi busy hai — bohat log ek saath video "
                    "dekh rahe hain. Thoda intezar karke dobara try karo.")
            with INFO_CACHE_LOCK:
                INFO_ACTIVE += 1
            try:
                info = extract(url, platform=platform)
            except Exception as e:
                print("info error:", platform, e, flush=True)
                raise ValueError(friendly_error(e, platform))
            finally:
                with INFO_CACHE_LOCK:
                    INFO_ACTIVE -= 1
                INFO_SEM.release()
            if not info:
                raise ValueError(friendly_error(RuntimeError("no video"), platform))
            payload = payload_from_info(info, platform, url)
            info_cache_put(key, payload, raw=info)
            flight["payload"] = copy.deepcopy(payload)
            payload = copy.deepcopy(payload)
            payload["cached"] = False
            return payload
        except BaseException as e:
            flight["error"] = e
            raise
        finally:
            with INFO_CACHE_LOCK:
                INFO_INFLIGHT.pop(key, None)
            flight["event"].set()


def safe_filename(title):
    name = re.sub(r"[^\w\- ]+", "", title or "video", flags=re.UNICODE).strip()
    name = re.sub(r"\s+", " ", name)[:80].strip() or "video"
    return name + ".mp4"


# -- prepared downloads ---------------------------------------------------
# The frontend first calls /api/prepare (errors come back as JSON and are
# shown inside the website), then /api/file streams the ready MP4. This way
# the user never lands on a raw black error/code page. A prepared file is
# reusable by everyone asking for the same url+quality until it expires.
PREPARED = {}                 # token -> entry
PREPARED_BY_KEY = {}          # (normalized_url, format_id) -> token
PREPARED_LOCK = threading.Lock()
PREPARE_SEM = threading.BoundedSemaphore(PREPARE_SLOTS)
PREPARE_ACTIVE = 0
PREPARE_WAITING = 0     # slot queue mein kharay leader (cap PREPARE_QUEUE_MAX)
PREPARE_INFLIGHT = {}         # key -> {"event": Event, "token":, "error":}


_LAST_PREPARED_CLEANUP = 0.0
_PREPARED_CLEANUP_LOCK = threading.Lock()


def cleanup_prepared(force=False):
    """Expired prepared hatao; ginti wapas. rmtree lock ke BAHAR:
    bari dir delete karte hue lock pakarna sab prepare/file rokta tha.
    Throttled (30s): har prepare/file request par poora dict scan +
    rmtree nahi — expired entry wese bhi har caller khud check karta
    hai, ye sirf disk housekeeping hai."""
    global _LAST_PREPARED_CLEANUP
    now = time.time()
    with _PREPARED_CLEANUP_LOCK:
        if not force and now - _LAST_PREPARED_CLEANUP < 30:
            return 0
        _LAST_PREPARED_CLEANUP = now
    dirs = []
    with PREPARED_LOCK:
        expired = [t for t, v in PREPARED.items() if v["expires"] < now]
        for t in expired:
            entry = PREPARED.pop(t)
            PREPARED_BY_KEY.pop(entry["key"], None)
            dirs.append(entry["dir"])
    for d in dirs:
        shutil.rmtree(d, ignore_errors=True)
    return len(dirs)


def _evict_prepared_locked(keep_token=None):
    """PREPARED_LOCK ke andar: disk/file cap se zyada ho to sab se kam
    haal mein istemal hui (LRU) prepared files hatao — mashhoor file
    jo baar-baar download ho rahi hai wo sirf purani honay par nahi
    jati. Dirs wapas; caller rmtree lock ke bahar karta hai (chalti
    stream ka open fd Linux par safe hai)."""
    total = sum(v.get("size_bytes", 0) for v in PREPARED.values())
    cap = PREPARED_MAX_MB * 1_000_000
    dirs = []
    for token in sorted(PREPARED,
                        key=lambda t: PREPARED[t].get("last_access", 0)):
        if len(PREPARED) <= PREPARED_MAX_FILES and total <= cap:
            break
        if token == keep_token:
            continue
        entry = PREPARED.pop(token)
        PREPARED_BY_KEY.pop(entry["key"], None)
        total -= entry.get("size_bytes", 0)
        dirs.append(entry["dir"])
    return dirs


def sweep_orphan_tmp(max_age=PREPARED_TTL):
    """Restart/crash ke baad bachi purani sdownload-* tmp dirs saaf
    (sirf apna prefix, sirf purani). Ginti wapas."""
    removed = 0
    cutoff = time.time() - max_age
    try:
        names = os.listdir(tempfile.gettempdir())
    except OSError:
        return 0
    for name in names:
        if not name.startswith("sdownload-"):
            continue
        path = os.path.join(tempfile.gettempdir(), name)
        try:
            if os.path.isdir(path) and os.path.getmtime(path) < cutoff:
                shutil.rmtree(path, ignore_errors=True)
                removed += 1
        except OSError:
            pass
    return removed


def clear_caches():
    """Controller ka Cache Saaf: info + raw + prepared cache khaali karo.

    Sirf cache hai — chal rahe (active/in-flight) prepare jobs aur unki
    files nahi chhuti. Prepared cache ki purani files delete hoti hain
    (wo cache hi hain; koi dobara maange to fresh banegi). Asal cleared
    counts wapas milte hain, andaza nahi."""
    with INFO_CACHE_LOCK:
        info_n = len(INFO_CACHE)
        raw_n = len(INFO_RAW)
        INFO_CACHE.clear()
        INFO_RAW.clear()
    with PREPARED_LOCK:
        prepared_n = len(PREPARED)
        dirs = [v["dir"] for v in PREPARED.values()]
        PREPARED.clear()
        PREPARED_BY_KEY.clear()
    for d in dirs:
        shutil.rmtree(d, ignore_errors=True)
    return {"info": info_n, "raw": raw_n, "prepared": prepared_n}


def selector_for(platform, format_id, has_audio):
    if platform == "YouTube" or not has_audio:
        return f"{format_id}+bestaudio[ext=m4a]/{format_id}+bestaudio/best[ext=mp4]/best"
    # TikTok / Instagram / Facebook formats are normally already muxed.
    return f"{format_id}/best[ext=mp4]/best"


def prepare_download(url, format_id):
    """Download + merge server-side. Returns (tmpdir, file, filename).
    Raises ValueError with a user-friendly message on any failure."""
    platform = platform_for(url)
    if not platform:
        raise ValueError(
            "Sirf TikTok, YouTube, Instagram aur Facebook ke link chalte hain.")
    if not re.fullmatch(r"[\w.\-]{1,64}", format_id or ""):
        raise ValueError("Pehle quality chuno.")
    tmp = tempfile.mkdtemp(prefix="sdownload-")
    try:
        key = normalize_url(url)
        payload = info_cache_get(key)
        raw = info_raw_get(key)
        if payload is None or raw is None:
            try:
                info = extract(url, platform=platform)
            except Exception as e:
                print("prepare info error:", platform, e, flush=True)
                raise ValueError(friendly_error(e, platform))
            if not info:
                raise ValueError(friendly_error(RuntimeError("no video"), platform))
            payload = payload_from_info(info, platform, url)
            info_cache_put(key, payload, raw=info)
            raw = info
        chosen = [q for q in payload["qualities"]
                  if q["format_id"] == format_id]
        if not chosen:
            raise ValueError(
                "Ye quality is video mein nahi hai. Link dobara fetch karo.")
        if chosen[0]["size_mb"] and chosen[0]["size_mb"] > MAX_SIZE_MB:
            raise ValueError(
                f"Ye quality takreeban {chosen[0]['size_mb']} MB hai, "
                f"{MAX_SIZE_MB} MB limit se zyada. Chhoti quality chuno.")
        fmt = selector_for(platform, format_id, chosen[0].get("has_audio"))

        def attempt(info):
            # v16: YouTube pehle parallel range (tez), fail ho to
            # purana yt-dlp rasta waisay hi.
            if platform == "YouTube":
                try:
                    _parallel_youtube_download(info, format_id, tmp)
                    return
                except Exception as par_exc:
                    print("parallel download fail, yt-dlp rasta:",
                          par_exc, flush=True)
                    for name in ("video.part", "audio.part",
                                 "video.mp4"):
                        try:
                            os.remove(os.path.join(tmp, name))
                        except OSError:
                            pass
            download_from_info(info, fmt,
                               os.path.join(tmp, "video.%(ext)s"),
                               platform=platform)

        try:
            attempt(raw)
        except Exception as first_exc:
            # v16: rok (403/bot) par ek fresh extraction retry — kuch
            # videos par live prepare isi par gir raha tha (502, jo
            # proxy par 405 ban kar user ko dikhta tha). Fresh URL
            # aksar chal jata hai; phir bhi fail ho to honest error.
            print("prepare download error, fresh retry:",
                  platform, first_exc, flush=True)
            try:
                fresh = extract(url, platform=platform)
                if not fresh:
                    raise first_exc
                info_cache_put(key, payload_from_info(fresh, platform, url),
                               raw=fresh)
                attempt(fresh)
            except Exception as e:
                print("prepare download error:", platform, e, flush=True)
                raise ValueError(friendly_error(e, platform))
        files = [p for p in Path(tmp).iterdir() if p.is_file()]
        if not files:
            raise ValueError("Download nahi ho saka. Dobara try karo.")
        files.sort(key=lambda p: (p.suffix != ".mp4", -p.stat().st_size))
        file = files[0]
        if file.stat().st_size > MAX_SIZE_MB * 1_000_000:
            raise ValueError(
                f"Ye file {MAX_SIZE_MB} MB limit se bari hai. "
                "Chhoti quality chuno.")
        return tmp, file, safe_filename(payload.get("title"))
    except ValueError:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    except Exception as e:
        shutil.rmtree(tmp, ignore_errors=True)
        print("prepare error:", e, flush=True)
        raise ValueError(friendly_error(e, platform))


def prepare_cached(url, format_id):
    """Reuse / de-duplicate prepared downloads; bound heavy concurrency."""
    global PREPARE_ACTIVE, PREPARE_WAITING
    cleanup_prepared()
    key = (normalize_url(url), format_id)
    while True:
        with PREPARED_LOCK:
            token = PREPARED_BY_KEY.get(key)
            entry = PREPARED.get(token) if token else None
            if entry and entry["expires"] > time.time():
                entry["last_access"] = time.time()   # LRU touch
                return token, entry, True
            flight = PREPARE_INFLIGHT.get(key)
            if flight is None:
                flight = {"event": threading.Event(), "token": None,
                          "error": None}
                PREPARE_INFLIGHT[key] = flight
                leader = True
            else:
                leader = False
        if not leader:
            # Someone else is already preparing exactly this file: wait for
            # them instead of downloading it again.
            if not flight["event"].wait(timeout=PREPARE_WAIT_TOTAL):
                raise BusyError(
                    "Server abhi busy hai — download tayyar honay mein "
                    "der ho rahi hai. Thoda intezar karke dobara try karo.")
            if flight["token"]:
                with PREPARED_LOCK:
                    entry = PREPARED.get(flight["token"])
                    if entry:
                        entry["last_access"] = time.time()
                if entry:
                    return flight["token"], entry, True
            if flight["error"]:
                # Busy waiter ko bhi 429 mile, 502 nahi.
                if flight.get("busy"):
                    raise BusyError(flight["error"])
                raise ValueError(flight["error"])
            continue  # leader vanished without a result; retry as leader

        try:
            with PREPARED_LOCK:
                if PREPARE_WAITING >= PREPARE_QUEUE_MAX:
                    raise BusyError(
                        "Server abhi busy hai — bohat log download kar rahe "
                        "hain. Thoda intezar karke dobara try karo.")
                PREPARE_WAITING += 1
            try:
                got_slot = PREPARE_SEM.acquire(timeout=PREPARE_WAIT)
            finally:
                with PREPARED_LOCK:
                    PREPARE_WAITING -= 1
            if not got_slot:
                raise BusyError(
                    "Server abhi busy hai — bohat log download kar rahe hain. "
                    "Thoda intezar karke dobara try karo.")
            with PREPARED_LOCK:
                PREPARE_ACTIVE += 1
            try:
                tmp, file, filename = prepare_download(url, format_id)
            finally:
                with PREPARED_LOCK:
                    PREPARE_ACTIVE -= 1
                PREPARE_SEM.release()
            token = secrets.token_urlsafe(24)
            size_bytes = file.stat().st_size
            entry = {"dir": tmp, "file": str(file), "filename": filename,
                     "key": key, "expires": time.time() + PREPARED_TTL,
                     "last_access": time.time(),
                     "size_bytes": size_bytes,
                     "size_mb": round(size_bytes / 1_000_000, 1)}
            with PREPARED_LOCK:
                PREPARED[token] = entry
                PREPARED_BY_KEY[key] = token
                evicted_dirs = _evict_prepared_locked(keep_token=token)
            for d in evicted_dirs:
                shutil.rmtree(d, ignore_errors=True)
            flight["token"] = token
            return token, entry, False
        except ValueError as e:
            flight["error"] = str(e)
            flight["busy"] = isinstance(e, BusyError)
            raise
        finally:
            with PREPARED_LOCK:
                PREPARE_INFLIGHT.pop(key, None)
            flight["event"].set()


# -- v16 pre-prepare -------------------------------------------------------
_PREPREPARE_SEM = threading.BoundedSemaphore(1)


def _maybe_preprepare(url, payload):
    """Fresh info ke baad default (sab se bari) quality background mein
    pehle se tayyar karo — user quality dekh/chun raha hota hai, utni
    der mein download chal raha hota hai, Download dabane par intezar
    kam. Hadd: size <= PREPREPARE_MAX_MB, ek waqt mein ek, server par
    asal prepare chal raha ho to bilkul nahi (asal user pehle).
    Fail ho to khamoshi — user ke click par aam rasta waisay hi hai."""
    if not PREPREPARE or not payload or payload.get("cached"):
        return False
    qualities = payload.get("qualities") or []
    if not qualities:
        return False
    # v17: sab se bari quality 60MB se upar ho to pehle pre-prepare
    # hota hi nahi tha aur user ko poora intezar padta tha. Ab hadd ke
    # andar sab se bari quality + us ke baad ek chhoti (<=25MB) quality
    # bari bari tayyar hoti hai — jo bhi chune, tayyar milne ka chance.
    picks = []
    for q in qualities:
        size = q.get("size_mb")
        if size and size <= PREPREPARE_MAX_MB:
            picks.append(q)
            break
    for q in qualities:
        size = q.get("size_mb")
        if (size and size <= 25 and q not in picks):
            picks.append(q)
            break
    if not picks:
        return False
    with PREPARED_LOCK:
        if PREPARE_ACTIVE > 0:
            return False
        picks = [q for q in picks
                 if (normalize_url(url), q["format_id"])
                 not in PREPARE_INFLIGHT
                 and (normalize_url(url), q["format_id"])
                 not in PREPARED_BY_KEY]
        if not picks:
            return False
    if not _PREPREPARE_SEM.acquire(blocking=False):
        return False

    def run():
        try:
            for q in picks:
                prepare_cached(url, q["format_id"])
        except Exception as exc:
            print("pre-prepare fail (khamosh):", exc, flush=True)
        finally:
            _PREPREPARE_SEM.release()

    threading.Thread(target=run, daemon=True,
                     name="pre-prepare").start()
    return True


# -- per-IP rate limit ------------------------------------------------------
RATE = {}
RATE_LOCK = threading.Lock()
_LAST_CLEAR = 0.0
_CLEAR_LOCK = threading.Lock()


def rate_ok(ip):
    now = time.time()
    with RATE_LOCK:
        hits = RATE.setdefault(ip, deque())
        while hits and hits[0] < now - RATE_WINDOW:
            hits.popleft()
        if len(hits) >= RATE_LIMIT:
            return False
        hits.append(now)
        if len(RATE) > RATE_MAX_IPS:
            # Purani (window se bahar) entries saaf; phir bhi zyada hon
            # to sab se purani hatao — table kabhi be-had nahi barhti
            # (spoofed X-Forwarded-For se bhi nahi).
            for old in [k for k, v in RATE.items()
                        if not v or v[-1] < now - RATE_WINDOW]:
                del RATE[old]
            if len(RATE) > RATE_MAX_IPS:
                for old in sorted(RATE, key=lambda k: RATE[k][-1]
                                  if RATE[k] else 0)[:len(RATE) - RATE_MAX_IPS]:
                    del RATE[old]
        return True


# -- static file cache (raw + gzipped, bounded LRU) -------------------------
STATIC_CACHE = OrderedDict()   # path -> (mtime, body, gz, etag)
STATIC_LOCK = threading.Lock()
STATIC_CACHE_MAX = 32
STATIC_CACHE_MAX_BYTES = 5 * 1024 * 1024   # bari file RAM mein nahi rakho
STATIC_EXTS = {".css", ".js", ".mjs", ".png", ".jpg", ".jpeg", ".gif",
               ".webp", ".avif", ".svg", ".ico", ".woff", ".woff2",
               ".ttf", ".otf"}


def static_bytes(target):
    st = target.stat()
    mtime = st.st_mtime
    with STATIC_LOCK:
        hit = STATIC_CACHE.get(str(target))
        if hit and hit[0] == mtime:
            STATIC_CACHE.move_to_end(str(target))
            return hit[1], hit[2], hit[3], mtime
    body = target.read_bytes()
    # gzip-9: ek baar compress, cache se baar-baar jata hai — page
    # chhota, CPU sirf pehli baar.
    gz = gzip.compress(body, compresslevel=9) if len(body) > 1024 else None
    etag = '"%x-%x"' % (int(mtime * 1000), len(body))
    if len(body) <= STATIC_CACHE_MAX_BYTES:
        with STATIC_LOCK:
            STATIC_CACHE[str(target)] = (mtime, body, gz, etag)
            STATIC_CACHE.move_to_end(str(target))
            while len(STATIC_CACHE) > STATIC_CACHE_MAX:
                STATIC_CACHE.popitem(last=False)
    return body, gz, etag, mtime


_PUBLIC_RESOLVED = {"src": None, "path": None}


def _public_resolved():
    """PUBLIC.resolve() har static request par filesystem na chhuye
    (200 user burst); PUBLIC badle (test) to dobara resolve."""
    if _PUBLIC_RESOLVED["src"] != str(PUBLIC):
        _PUBLIC_RESOLVED.update(src=str(PUBLIC), path=PUBLIC.resolve())
    return _PUBLIC_RESOLVED["path"]


class Handler(BaseHTTPRequestHandler):
    server_version = "SDownload/2.0"
    protocol_version = "HTTP/1.1"   # keep-alive; every reply sets a length
    # Idle/slow client handler thread hamesha nahi rok sakta (slow-loris
    # se threads bhar jayen to health bhi band ho jati thi). 15s: idle
    # keep-alive connection thread jald chhorta hai (pehle 60s tak
    # rokta tha — 200 user par threads idle connections mein phansay
    # rehte thay). File stream ke doran 60s (stream_file set karta
    # hai) taake slow mobile download na kate. Ye har socket
    # operation ki khamoshi ki had hai, kul download ki nahi.
    timeout = 15
    STREAM_TIMEOUT = 60

    def setup(self):
        super().setup()
        try:
            # Chhota JSON jawab Nagle+delayed-ACK par ~40ms na ruke.
            self.connection.setsockopt(socket.IPPROTO_TCP,
                                       socket.TCP_NODELAY, 1)
        except OSError:
            pass

    def log_message(self, fmt, *args):
        # Health poll + 304 revalidation har baar print+flush nahi:
        # controller har kuch second health maarta hai, print flush
        # slow disk/pipe par jawab ko bhi rok sakta hai.
        try:
            line = fmt % args
        except Exception:
            line = ""
        if "/api/health" in line or ' 304 ' in line or line.endswith(" 304"):
            return
        print("%s %s" % (self.address_string(), line), flush=True)

    def send_error(self, code, message=None, explain=None):
        # Never a raw HTML/black error page — JSON the site can display.
        try:
            self.send_json({"error": "Request nahi ho saki. Dobara try karo."},
                           code if 400 <= code < 600 else 500)
        except Exception:
            pass
        self.close_connection = True

    # -- helpers ---------------------------------------------------------
    def cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        # Preflight cache: page (pages.dev) se backend cross-origin hai,
        # warna har info/prepare se pehle ek extra OPTIONS round-trip.
        self.send_header("Access-Control-Max-Age", "86400")

    def send_json(self, obj, status=200, retry_after=None):
        body = json.dumps(obj, ensure_ascii=False,
                          separators=(",", ":")).encode()
        gz = (len(body) > 1024
              and "gzip" in (self.headers.get("Accept-Encoding") or ""))
        if gz:
            body = gzip.compress(body, compresslevel=6)
        try:
            self.send_response(status)
            self.cors()
            self.send_header("Content-Type", "application/json")
            if gz:
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Vary", "Accept-Encoding")
            self.send_header("Cache-Control", "no-store")
            if retry_after:
                # Busy/rate par client ko sach batao kab dobara aaye —
                # andha retry server ko aur dabata hai.
                self.send_header("Retry-After", str(retry_after))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def client_ip(self):
        fwd = self.headers.get("X-Forwarded-For") or ""
        if fwd:
            return fwd.split(",")[0].strip()
        return self.client_address[0]

    def do_OPTIONS(self):
        self.send_response(204)
        self.cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self):
        self.do_GET()

    # -- routes ----------------------------------------------------------
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/health":
            sweep_expired_async()   # background; health kabhi nahi rukti
            with INFO_CACHE_LOCK:
                cache_n = len(INFO_CACHE)
                info_active, info_inflight = INFO_ACTIVE, len(INFO_INFLIGHT)
                info_waiting = INFO_WAITING
            with PREPARED_LOCK:
                prepared_n = len(PREPARED)
                active = PREPARE_ACTIVE
                prepare_waiting = PREPARE_WAITING
            # Health halka hai: koi network ping / heavy kaam nahi.
            return self.send_json({
                "ok": True, "version": VERSION, "yt_dlp": YT_DLP_VERSION,
                "info_cache": cache_n, "prepared": prepared_n,
                "prepare_active": active, "prepare_slots": PREPARE_SLOTS,
                "info_active": info_active, "info_slots": INFO_SLOTS,
                "info_inflight": info_inflight,
                "info_waiting": info_waiting,
                "prepare_waiting": prepare_waiting,
                "pot": pot_cached(),
                "pot_bootstrap": pot_bootstrap_state(),
                "pot_error": pot_bootstrap_error()})
        if parsed.path == "/api/download":
            return self.handle_download(urllib.parse.parse_qs(parsed.query))
        if parsed.path == "/api/file":
            return self.handle_file(urllib.parse.parse_qs(parsed.query))
        if parsed.path.startswith("/api/"):
            return self.send_json({"error": "Not found."}, 404)
        return self.serve_static(parsed.path)

    def read_body(self):
        """POST body sakhti se: negative/hadd se bara Content-Length ya
        chunked encoding par connection band + 413 (pehle negative
        length par read(-1) EOF tak block/memory kha sakta tha, aur
        kata hua body keep-alive ko zehreela kar deta tha)."""
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            return None
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self.close_connection = True
            return None
        if length < 0 or length > MAX_BODY:
            self.close_connection = True
            return None
        return self.rfile.read(length) if length else b""

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/clear-cache":
            # Controller se cache saaf. Body parh kar phenk do (keep-alive
            # saaf rahe). Auth controller ke paas hai; yahan cooldown hai
            # taake koi baar-baar cache saaf karke server par bojh na dale.
            if self.read_body() is None:
                return self.send_json({"error": "Request bohat bari hai."}, 413)
            global _LAST_CLEAR
            now = time.time()
            with _CLEAR_LOCK:
                if now - _LAST_CLEAR < CLEAR_CACHE_COOLDOWN:
                    return self.send_json(
                        {"ok": True, "version": VERSION, "throttled": True,
                         "cleared": {"info": 0, "raw": 0, "prepared": 0}})
                _LAST_CLEAR = now
            return self.send_json({"ok": True, "version": VERSION,
                                   "cleared": clear_caches()})
        # Body PEHLE parho (bounded 64KB): rate-limit/404 par body
        # unread reh jaye to keep-alive par agli request usi body ko
        # request line samajh kar zehreeli ho jati thi.
        body = self.read_body()
        if body is None:
            return self.send_json({"error": "Request bohat bari hai."}, 413)
        if parsed.path not in ("/api/info", "/api/prepare"):
            return self.send_json({"error": "Not found."}, 404)
        if not rate_ok(self.client_ip()):
            return self.send_json(
                {"error": "Bohat zyada requests ho gayi hain. "
                          "Ek minute baad dobara try karo."}, 429, retry_after=30)
        try:
            data = json.loads(body or b"{}")
            if not isinstance(data, dict):
                raise ValueError("bad json")
            url = str(data.get("url") or "").strip()
        except Exception:
            return self.send_json({"error": "Sahi video link paste karo."}, 400)
        if not url:
            return self.send_json({"error": "Pehle video ka link paste karo."}, 400)
        if parsed.path == "/api/prepare":
            return self.handle_prepare(url, str(data.get("format_id") or "").strip())
        try:
            result = info_payload(url, data.get("platform"))
            _maybe_preprepare(url, result)
            return self.send_json(result)
        except BusyError as e:
            return self.send_json({"error": str(e), "busy": True}, 429, retry_after=10)
        except ValueError as e:
            return self.send_json({"error": str(e)}, 400)
        except Exception as e:
            print("info error:", e, flush=True)
            return self.send_json(
                {"error": friendly_error(e, platform_for(url))}, 502)

    def handle_prepare(self, url, format_id):
        try:
            token, entry, reused = prepare_cached(url, format_id)
        except BusyError as e:
            return self.send_json({"error": str(e), "busy": True}, 429, retry_after=15)
        except ValueError as e:
            return self.send_json({"error": str(e)}, 502)
        return self.send_json({
            "token": token, "filename": entry["filename"],
            "size_mb": entry["size_mb"], "reused": reused})

    def stream_file(self, file, filename):
        # Pehle open, phir size: cleanup/clear-cache beech mein file
        # hata de to saaf OSError mile (handler crash nahi), aur khuli
        # file unlink ke baad bhi stream hoti rehti hai.
        fh = open(file, "rb")
        try:
            size = os.fstat(fh.fileno()).st_size
            start, end, status = 0, size - 1, 200
            rng = (self.headers.get("Range") or "").strip()
            m = re.fullmatch(r"bytes=(\d*)-(\d*)", rng) if rng else None
            if m and (m.group(1) or m.group(2)):
                if m.group(1):
                    start = int(m.group(1))
                    end = int(m.group(2)) if m.group(2) else size - 1
                else:  # suffix: aakhri N bytes
                    start = max(0, size - int(m.group(2)))
                if start >= size or end < start:
                    self.send_response(416)
                    self.cors()
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                end = min(end, size - 1)
                status = 206
            length = end - start + 1
            self.send_response(status)
            self.cors()
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Accept-Ranges", "bytes")
            if status == 206:
                self.send_header("Content-Range",
                                 f"bytes {start}-{end}/{size}")
            self.send_header("Content-Length", str(length))
            self.send_header(
                "Content-Disposition",
                "attachment; filename=\"%s\"; filename*=UTF-8''%s"
                % (filename.encode("ascii", "ignore").decode() or "video.mp4",
                   urllib.parse.quote(filename)))
            self.end_headers()
            self._stream_started = True
            if self.command == "HEAD":
                return
            fh.seek(start)
            remaining = length
            # Stream ke doran lamba timeout (slow mobile download na
            # kate), chunk 256KB (96 thread bhi RAM mein halke).
            try:
                self.connection.settimeout(self.STREAM_TIMEOUT)
            except OSError:
                pass
            try:
                while remaining > 0:
                    chunk = fh.read(min(256 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
            finally:
                try:
                    self.connection.settimeout(self.timeout)
                except OSError:
                    pass
        finally:
            fh.close()

    def handle_file(self, qs):
        token = (qs.get("token") or [""])[0]
        cleanup_prepared()
        with PREPARED_LOCK:
            entry = PREPARED.get(token)   # reusable until expiry, not popped
            if entry:
                entry["last_access"] = time.time()   # LRU touch
        if not entry or entry["expires"] < time.time():
            return self.send_json(
                {"error": "Ye download expire ho gaya hai. "
                          "Video dobara fetch karo."}, 410)
        try:
            self.stream_file(entry["file"], entry["filename"])
        except (BrokenPipeError, ConnectionResetError):
            pass
        except OSError:
            if getattr(self, "_stream_started", False):
                return  # headers ja chuke, JSON ghusana galat hoga
            return self.send_json(
                {"error": "Ye download expire ho gaya hai. "
                          "Video dobara fetch karo."}, 410)

    def serve_static(self, path):
        rel = "index.html" if path in ("/", "") else urllib.parse.unquote(path).lstrip("/")
        try:
            target = (PUBLIC / rel).resolve()
            public_resolved = _public_resolved()
            if public_resolved not in target.parents and target != public_resolved:
                return self.send_json({"error": "Not found."}, 404)
            if not target.is_file():
                target = PUBLIC / "index.html"
            if not target.is_file():
                return self.send_json({"error": "Frontend not found."}, 404)
            body, gz, etag, mtime = static_bytes(target)
        except (OSError, ValueError):
            # Null byte / bohat lamba path / beech mein gayab file:
            # saaf 404, handler crash nahi.
            return self.send_json({"error": "Not found."}, 404)
        # HTML no-cache (naya page foran) lekin ETag se 304 revalidation:
        # 200 log dobara aayen to poora page nahi, chhota 304 jata hai.
        # Static asset (css/js/img/font) lambi cache, gate jaisi.
        is_html = target.suffix.lower() in (".html", ".htm")
        cache_ctl = ("no-cache" if is_html else
                     "public, max-age=604800, stale-while-revalidate=86400"
                     if target.suffix.lower() in STATIC_EXTS else "no-cache")
        # Revalidation: ETag (weak/list form bhi, jo proxy/browser
        # bhejte hain) ya sirf If-Modified-Since — dono par 304.
        inm = self.headers.get("If-None-Match") or ""
        etag_match = any(t.strip().removeprefix("W/") in (etag, "*")
                         for t in inm.split(",") if t.strip())
        ims_match = False
        if not inm:
            ims = self.headers.get("If-Modified-Since") or ""
            if ims:
                try:
                    from email.utils import parsedate_to_datetime
                    ims_match = parsedate_to_datetime(ims).timestamp() >= int(mtime)
                except Exception:
                    ims_match = False
        if etag_match or ims_match:
            try:
                self.send_response(304)
                self.cors()
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", cache_ctl)
                self.send_header("Content-Length", "0")
                self.end_headers()
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        use_gz = bool(gz) and "gzip" in (self.headers.get("Accept-Encoding") or "")
        payload = gz if use_gz else body
        try:
            self.send_response(200)
            self.cors()
            self.send_header("Content-Type",
                             MIME.get(target.suffix, "application/octet-stream"))
            if use_gz:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("ETag", etag)
            from email.utils import formatdate
            self.send_header("Last-Modified", formatdate(mtime, usegmt=True))
            if gz:
                # Cache gzip wala jawab bina-gzip client ko na de.
                self.send_header("Vary", "Accept-Encoding")
            self.send_header("Cache-Control", cache_ctl)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def handle_download(self, qs):
        # Legacy direct route, kept working via the same prepared cache.
        # Rate limit yahan bhi: warna POST wali had GET se bypass hoti thi.
        if not rate_ok(self.client_ip()):
            return self.send_json(
                {"error": "Bohat zyada requests ho gayi hain. "
                          "Ek minute baad dobara try karo."}, 429, retry_after=30)
        url = (qs.get("url") or [""])[0].strip()
        format_id = (qs.get("format_id") or [""])[0].strip()
        try:
            token, entry, _ = prepare_cached(url, format_id)
        except BusyError as e:
            return self.send_json({"error": str(e)}, 429, retry_after=15)
        except ValueError as e:
            return self.send_json({"error": str(e)}, 502)
        try:
            self.stream_file(entry["file"], entry["filename"])
        except (BrokenPipeError, ConnectionResetError):
            pass
        except OSError:
            if getattr(self, "_stream_started", False):
                return  # headers ja chuke, JSON ghusana galat hoga
            return self.send_json(
                {"error": "Ye download expire ho gaya hai. "
                          "Video dobara fetch karo."}, 410)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 512        # 200 logon ka burst backlog mein
    allow_reuse_address = True
    _thread_sem = threading.BoundedSemaphore(MAX_HANDLER_THREADS)

    def process_request(self, request, client_address):
        # Handler threads bounded: 200 page users par RAM/thread phatay
        # nahi; zyada connection backlog mein intezar karte hain.
        self._thread_sem.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._thread_sem.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._thread_sem.release()


if __name__ == "__main__":
    sweep_orphan_tmp()
    start_pot_bootstrap()
    print(f"S Download v{VERSION} listening on 0.0.0.0:{PORT} "
          f"(yt-dlp {YT_DLP_VERSION}, prepare slots {PREPARE_SLOTS})",
          flush=True)
    Server(("0.0.0.0", PORT), Handler).serve_forever()
