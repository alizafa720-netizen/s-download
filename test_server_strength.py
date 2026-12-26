#!/usr/bin/env python3
"""200-user strength tests: info cache/coalesce/guard/health/thread bound.
Run: python3 test_server_strength.py  (yt_dlp stubbed, no network)"""
import sys, threading, time, types, json, urllib.request

# stub yt_dlp before importing server
stub = types.ModuleType("yt_dlp")
stub.YoutubeDL = object
ver = types.ModuleType("yt_dlp.version"); ver.__version__ = "test"
stub.version = ver
sys.modules["yt_dlp"] = stub
sys.modules["yt_dlp.version"] = ver

import server

_real_extract = server.extract
fails = []
def ok(cond, label):
    print(("ok: " if cond else "FAIL: ") + label)
    if not cond: fails.append(label)

FAKE_INFO = {
    "id": "abc123", "title": "Test Video #fun", "duration": 30,
    "thumbnail": "https://img.example/t.jpg", "width": 720, "height": 1280,
    "uploader": "tester",
    "formats": [{"format_id": "22", "height": 720, "width": 720,
                 "ext": "mp4", "filesize": 5_000_000, "acodec": "aac",
                 "vcodec": "avc1", "tbr": 1000}],
}
calls = {"n": 0}
lock = threading.Lock()
def fake_extract(url, platform=None):
    with lock: calls["n"] += 1
    time.sleep(0.3)
    return dict(FAKE_INFO)
server.extract = fake_extract

URL = "https://www.youtube.com/watch?v=abc123&utm_source=share"

# 1. coalescing: 50 same-link ek saath = 1 asal extraction
results, errors = [], []
def worker():
    try: results.append(server.info_payload(URL, "YouTube"))
    except Exception as e: errors.append(e)
threads = [threading.Thread(target=worker) for _ in range(50)]
t0 = time.time()
for t in threads: t.start()
for t in threads: t.join()
ok(not errors, f"50 same-link: koi error nahi ({errors[:1]})")
ok(calls["n"] == 1, f"50 same-link = 1 extraction (asal {calls['n']})")
ok(len(results) == 50 and all(r["title"].startswith("Test") for r in results),
   "50 sab ko sahi jawab")
ok(time.time() - t0 < 3, "coalesce tez raha")

# 2. cache: dobara same link foran, extraction nahi
t0 = time.time()
r = server.info_payload("https://youtu.be/abc123", "YouTube") \
    if server.normalize_url("https://youtu.be/abc123") == server.normalize_url(URL) \
    else server.info_payload(URL, "YouTube")
ok(r["cached"] is True and calls["n"] == 1, "cache hit, nayi extraction nahi")
ok(time.time() - t0 < 0.2, "cache jawab foran")

# 3. platform isolation rule unchanged
try:
    server.info_payload(URL, "TikTok"); ok(False, "galat section block")
except ValueError:
    ok(True, "galat section block (isolation waisa hi)")

# 4. info guard: slots bharay hon to honest BusyError, hang nahi
server.INFO_CACHE.clear(); server.INFO_RAW.clear()
orig_wait = server.INFO_WAIT; server.INFO_WAIT = 0.2
acquired = [server.INFO_SEM.acquire(blocking=False)
            for _ in range(server.INFO_SLOTS)]
t0 = time.time()
try:
    server.info_payload("https://www.youtube.com/watch?v=zzz999", "YouTube")
    ok(False, "busy guard 429")
except server.BusyError as e:
    ok("busy" in str(e) and time.time() - t0 < 2,
       "busy guard: honest BusyError, hang nahi")
finally:
    for a in acquired:
        if a: server.INFO_SEM.release()
    server.INFO_WAIT = orig_wait

# 5. health halka: network ping nahi, counts sach
server._POT_STATE.update(ok=True, checked=0)
ok(server.pot_cached() is True, "health pot cached, ping nahi")
srv = server.Server(("127.0.0.1", 0), server.Handler)
port = srv.server_address[1]
th = threading.Thread(target=srv.serve_forever, daemon=True); th.start()
try:
    t0 = time.time()
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health",
                                timeout=5) as resp:
        health = json.loads(resp.read())
        cc = resp.headers.get("Cache-Control")
    ok(health["ok"] and health["version"] == server.VERSION
       and health["info_slots"] == server.INFO_SLOTS
       and "info_active" in health, f"health jawab sahi {health}")
    ok(time.time() - t0 < 1, "health foran")
    ok(cc == "no-store", "health/API no-store")
    # 200 page users: static page burst, sab 200
    codes = []
    def page():
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/",
                                        timeout=10) as resp:
                resp.read(); codes.append(resp.status)
        except Exception as e:
            codes.append(str(e))
    ts = [threading.Thread(target=page) for _ in range(200)]
    t0 = time.time()
    for t in ts: t.start()
    for t in ts: t.join()
    ok(codes.count(200) == 200,
       f"200 page users sab 200 ({codes.count(200)}/200, "
       f"{time.time()-t0:.1f}s)")

    # 5b. clear-cache v8: info/raw/prepared saaf, active job nahi chhuta
    import os, tempfile
    server.info_cache_put("k1", {"title": "x"}, raw={"id": "x"})
    server.info_cache_put("k2", {"title": "y"})
    tmpdir = tempfile.mkdtemp(prefix="sdownload-test-")
    with open(os.path.join(tmpdir, "video.mp4"), "wb") as f:
        f.write(b"fake")
    with server.PREPARED_LOCK:
        server.PREPARED["tok1"] = {"dir": tmpdir, "file": tmpdir + "/video.mp4",
                                   "filename": "video.mp4", "key": ("u", "22"),
                                   "expires": time.time() + 600, "size_mb": 0.1}
        server.PREPARED_BY_KEY[("u", "22")] = "tok1"
        server.PREPARE_INFLIGHT[("chal-raha", "22")] = {
            "event": threading.Event(), "token": None, "error": None}
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/clear-cache", data=b"{}",
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        cleared = json.loads(resp.read())
    ok(cleared["ok"] and cleared["version"] == server.VERSION
       and cleared["cleared"] == {"info": 2, "raw": 1, "prepared": 1},
       f"clear-cache counts sach {cleared}")
    ok(not server.INFO_CACHE and not server.INFO_RAW
       and not server.PREPARED and not server.PREPARED_BY_KEY,
       "cache dicts khaali")
    ok(not os.path.exists(tmpdir), "prepared cache file gayi")
    ok(("chal-raha", "22") in server.PREPARE_INFLIGHT,
       "active/in-flight job nahi chhua")
    with server.PREPARED_LOCK:
        server.PREPARE_INFLIGHT.pop(("chal-raha", "22"), None)
    # dobara clear: zero counts, error nahi
    with urllib.request.urlopen(req, timeout=5) as resp:
        again = json.loads(resp.read())
    ok(again["cleared"] == {"info": 0, "raw": 0, "prepared": 0},
       "dobara clear zero counts")
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health",
                                timeout=5) as resp:
        h2 = json.loads(resp.read())
    ok(h2["info_cache"] == 0 and h2["prepared"] == 0,
       "health mein cache zero dikha")
finally:
    srv.shutdown()

# 6. thread bound maujood
ok(server.Server.request_queue_size >= 512, "backlog 512 (burst safe)")
ok(8 <= server.MAX_HANDLER_THREADS <= 256, "handler threads bounded")


# 7. v9 audit fixes
import os, socket, tempfile
ok(server.Handler.timeout == 15 and server.Handler.STREAM_TIMEOUT == 60,
   "idle timeout 15s (thread jald chhute), stream timeout 60s")
ok(server.env_int("NAHI_HAI_XYZ", 6, 1, 32) == 6, "env_int default")
os.environ["TEST_SLOTS_X"] = "garbage"
ok(server.env_int("TEST_SLOTS_X", 6, 1, 32) == 6, "env_int garbage -> default, crash nahi")
os.environ["TEST_SLOTS_X"] = "0"
ok(server.env_int("TEST_SLOTS_X", 6, 1, 32) == 1, "env_int 0 clamp (deadlock nahi)")
del os.environ["TEST_SLOTS_X"]

# rate table hard bound: spoofed IPs se be-had nahi barhti
server.RATE.clear()
orig_cap = server.RATE_MAX_IPS; server.RATE_MAX_IPS = 50
for i in range(300):
    server.rate_ok(f"10.0.0.{i}")
ok(len(server.RATE) <= 50, f"rate table bounded ({len(server.RATE)} <= 50)")
server.RATE_MAX_IPS = orig_cap; server.RATE.clear()

# prepared disk cap: purani evict, nayi bachi
dirs = []
with server.PREPARED_LOCK:
    for i in range(5):
        d = tempfile.mkdtemp(prefix="sdownload-test-"); dirs.append(d)
        server.PREPARED[f"cap{i}"] = {"dir": d, "file": d + "/v.mp4",
            "filename": "v.mp4", "key": (f"u{i}", "22"),
            "expires": time.time() + 100 + i, "size_bytes": 600_000_000,
            "size_mb": 600.0}
        server.PREPARED_BY_KEY[(f"u{i}", "22")] = f"cap{i}"
    orig_mb = server.PREPARED_MAX_MB; server.PREPARED_MAX_MB = 2048
    evicted_dirs = server._evict_prepared_locked(keep_token="cap4")
    server.PREPARED_MAX_MB = orig_mb
    left = sorted(server.PREPARED)
for d in evicted_dirs:  # v10: rmtree lock ke bahar, caller karta hai
    import shutil; shutil.rmtree(d, ignore_errors=True)
ok(left == ["cap2", "cap3", "cap4"],  # 5x600MB > 2048 cap: 2 purani gayi
   f"prepared cap eviction purani gayi ({left})")
ok(not os.path.exists(dirs[0]), "evict shuda dir delete (lock ke bahar)")
with server.PREPARED_LOCK:
    server.PREPARED.clear(); server.PREPARED_BY_KEY.clear()
for d in dirs[1:]:
    import shutil; shutil.rmtree(d, ignore_errors=True)

# orphan tmp sweep: sirf purani apni dirs
old_dir = tempfile.mkdtemp(prefix="sdownload-")
new_dir = tempfile.mkdtemp(prefix="sdownload-")
past = time.time() - 7200
os.utime(old_dir, (past, past))
server.sweep_orphan_tmp()
ok(not os.path.exists(old_dir) and os.path.exists(new_dir),
   "orphan sweep: purani gayi, nayi bachi")
import shutil; shutil.rmtree(new_dir, ignore_errors=True)

# yt-dlp max_filesize opts mein hai
captured = {}
class FakeYDL:
    def __init__(self, opts): captured.update(opts)
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def process_ie_result(self, info, download=True): pass
orig_ydl = server.yt_dlp.YoutubeDL
server.yt_dlp.YoutubeDL = FakeYDL
try:
    server.download_from_info({"id": "x"}, "22", "/tmp/v.%(ext)s", platform="TikTok")
finally:
    server.yt_dlp.YoutubeDL = orig_ydl
ok(captured.get("max_filesize") == server.MAX_SIZE_MB * 1_000_000,
   "download opts max_filesize guard")

# og redirect SSRF guard
try:
    server._OgRedirectHandler().redirect_request(
        urllib.request.Request("https://www.facebook.com/x"), None, 302,
        "Found", {}, "http://127.0.0.1/admin")
    ok(False, "og redirect internal block")
except Exception:
    ok(True, "og redirect internal block (SSRF guard)")

# prepare waiter ko bhi BusyError (429), 502 nahi
orig_pslots = [server.PREPARE_SEM.acquire(blocking=False)
               for _ in range(server.PREPARE_SLOTS)]
orig_pwait = server.PREPARE_WAIT; server.PREPARE_WAIT = 0.3
busy_results = []
def prep_worker():
    try:
        server.prepare_cached("https://www.youtube.com/watch?v=busy1", "22")
        busy_results.append("ok")
    except server.BusyError:
        busy_results.append("busy")
    except Exception as e:
        busy_results.append(type(e).__name__)
ts = [threading.Thread(target=prep_worker) for _ in range(3)]
for t in ts: t.start()
for t in ts: t.join()
ok(busy_results == ["busy"] * 3, f"prepare leader+waiters sab BusyError {busy_results}")
server.PREPARE_WAIT = orig_pwait
for a in orig_pslots:
    if a: server.PREPARE_SEM.release()

# info waiter deadline: leader atka ho to waiter 429, hang nahi
server.INFO_CACHE.clear(); server.INFO_RAW.clear()
def slow_extract(url, platform=None):
    time.sleep(2); return dict(FAKE_INFO)
server.extract = slow_extract
orig_iwt = server.INFO_WAIT_TOTAL; server.INFO_WAIT_TOTAL = 0.4
leader = threading.Thread(target=lambda: server.info_payload(
    "https://www.youtube.com/watch?v=slow1", "YouTube"), daemon=True)
leader.start(); time.sleep(0.1)
t0 = time.time()
try:
    server.info_payload("https://www.youtube.com/watch?v=slow1", "YouTube")
    ok(False, "info waiter deadline")
except server.BusyError:
    ok(time.time() - t0 < 1.5, "info waiter deadline: honest 429, hang nahi")
server.INFO_WAIT_TOTAL = orig_iwt
leader.join(timeout=5)
server.extract = fake_extract

# HTTP level: negative Content-Length, unknown /api, null byte, Range
srv = server.Server(("127.0.0.1", 0), server.Handler)
port = srv.server_address[1]
threading.Thread(target=srv.serve_forever, daemon=True).start()
try:
    def raw(req_bytes):
        with socket.create_connection(("127.0.0.1", port), timeout=5) as sk:
            sk.sendall(req_bytes)
            data = b""
            sk.settimeout(3)
            try:
                while b"\r\n\r\n" not in data or len(data) < 200:
                    chunk = sk.recv(4096)
                    if not chunk: break
                    data += chunk
                    if b"\r\n\r\n" in data and len(data) > 150: break
            except socket.timeout:
                pass
            return data
    r = raw(b"POST /api/info HTTP/1.1\r\nHost: x\r\nContent-Length: -5\r\n\r\n")
    ok(b"413" in r.split(b"\r\n")[0], f"negative Content-Length 413 ({r[:40]})")
    r = raw(b"POST /api/info HTTP/1.1\r\nHost: x\r\nContent-Length: 999999\r\n\r\n")
    ok(b"413" in r.split(b"\r\n")[0], "oversize Content-Length 413")
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{port}/api/typo", timeout=5)
        ok(False, "unknown /api 404")
    except urllib.error.HTTPError as e:
        ok(e.code == 404 and b"error" in e.read(), "unknown /api JSON 404 (HTML nahi)")
    r = raw(b"GET /%00evil HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
    ok(b"404" in r.split(b"\r\n")[0], f"null-byte path saaf 404 ({r[:40]})")
    # Range resume
    d = tempfile.mkdtemp(prefix="sdownload-test-")
    with open(os.path.join(d, "video.mp4"), "wb") as f:
        f.write(b"0123456789" * 100)
    with server.PREPARED_LOCK:
        server.PREPARED["rangetok"] = {"dir": d, "file": d + "/video.mp4",
            "filename": "video.mp4", "key": ("r", "22"),
            "expires": time.time() + 600, "size_bytes": 1000, "size_mb": 0.0}
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/file?token=rangetok",
                                 headers={"Range": "bytes=100-199"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        body = resp.read()
        ok(resp.status == 206 and len(body) == 100
           and resp.headers.get("Content-Range") == "bytes 100-199/1000",
           "Range 206 resume sahi")
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/file?token=rangetok",
                                 headers={"Range": "bytes=5000-"})
    try:
        urllib.request.urlopen(req, timeout=5); ok(False, "Range 416")
    except urllib.error.HTTPError as e:
        ok(e.code == 416, "Range hadd se bahar 416")
    # gayab prepared file: crash nahi, 410
    os.remove(os.path.join(d, "video.mp4"))
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{port}/api/file?token=rangetok",
                               timeout=5)
        ok(False, "gayab file 410")
    except urllib.error.HTTPError as e:
        ok(e.code == 410, "gayab prepared file saaf 410 (crash nahi)")
    with server.PREPARED_LOCK:
        server.PREPARED.pop("rangetok", None)
    shutil.rmtree(d, ignore_errors=True)
    # clear-cache cooldown: doosri foran call throttled zeros
    server._LAST_CLEAR = 0
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/clear-cache",
        data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        first = json.loads(resp.read())
    with urllib.request.urlopen(req, timeout=5) as resp:
        second = json.loads(resp.read())
    ok(first["ok"] and second.get("throttled") is True
       and second["cleared"] == {"info": 0, "raw": 0, "prepared": 0},
       "clear-cache cooldown (abuse guard)")
finally:
    srv.shutdown()

# ---- v10: LRU + sliding TTL + static ETag/cache + keep-alive body ----
ok(server.VERSION == "17", "version 17")
server.INFO_CACHE.clear(); server.INFO_RAW.clear()
orig_cap = server.INFO_CACHE_MAX; server.INFO_CACHE_MAX = 3
for i in range(3):
    server.info_cache_put(f"k{i}", {"title": str(i), "qualities": []})
server.info_cache_get("k0")            # k0 haal mein istemal hua
server.info_cache_put("k3", {"title": "3", "qualities": []})
ok("k0" in server.INFO_CACHE and "k1" not in server.INFO_CACHE
   and len(server.INFO_CACHE) == 3,
   "info LRU: cap par sab se purana istemal gaya, mashhoor raha")
server.INFO_CACHE_MAX = orig_cap
# sliding renew + hard age cap
server.INFO_CACHE.clear()
server.info_cache_put("slide", {"title": "s", "qualities": []})
exp0, _, created0 = server.INFO_CACHE["slide"]
with server.INFO_CACHE_LOCK:  # expiry qareeb kar do, created purana
    server.INFO_CACHE["slide"] = (time.time() + 5, {"title": "s"}, created0)
server.info_cache_get("slide")
ok(server.INFO_CACHE["slide"][0] > time.time() + 1000,
   "sliding TTL: hit par renew (mashhoor link dobara extract nahi)")
with server.INFO_CACHE_LOCK:  # created 2h se purana: renew hard cap par ruke
    server.INFO_CACHE["slide"] = (
        time.time() + 5, {"title": "s"},
        time.time() - server.INFO_CACHE_MAX_AGE - 10)
server.info_cache_get("slide")
ok(server.INFO_CACHE["slide"][0] <= time.time() + 5,
   "hard age cap: 2h purana entry renew nahi hota, fresh lazmi")
# returned copy mutate karne se cache kharab nahi
server.INFO_CACHE.clear()
server.info_cache_put("mut", {"title": "asal", "qualities": [{"label": "720p"}]})
got = server.info_cache_get("mut"); got["title"] = "badla"
got["qualities"][0]["label"] = "badla"
ok(server.info_cache_get("mut")["title"] == "asal",
   "cache copy alag hai (mutate se asal kharab nahi)")
# sweep expired counts + throttle
server.INFO_CACHE.clear(); server.INFO_RAW.clear()
server.info_cache_put("zinda", {"title": "x"})
with server.INFO_CACHE_LOCK:
    server.INFO_CACHE["murda"] = (time.time() - 1, {"title": "y"}, time.time() - 100)
counts = server.sweep_expired(force=True)
ok(counts["info"] == 1 and "zinda" in server.INFO_CACHE
   and "murda" not in server.INFO_CACHE,
   f"sweep expired saaf, zinda raha {counts}")
ok(server.sweep_expired() == {"info": 0, "raw": 0, "prepared": 0},
   "sweep throttled (health burst par bojh nahi)")
# prepared LRU: haal mein download hui purani file, bina istemal nayi se pehle nahi jati
with server.PREPARED_LOCK:
    server.PREPARED.clear(); server.PREPARED_BY_KEY.clear()
    for tok, acc in [("purani-mashhoor", time.time()),
                     ("nayi-bekar", time.time() - 5000),
                     ("sab-se-nayi", time.time() - 4000)]:
        server.PREPARED[tok] = {"dir": "/nonexistent-" + tok,
            "file": "v.mp4", "filename": "v.mp4", "key": (tok, "22"),
            "expires": time.time() + 600, "last_access": acc,
            "size_bytes": 900_000_000, "size_mb": 900.0}
    orig_mb = server.PREPARED_MAX_MB; server.PREPARED_MAX_MB = 2048
    evicted = server._evict_prepared_locked(keep_token="sab-se-nayi")
    server.PREPARED_MAX_MB = orig_mb
    left = sorted(server.PREPARED)
ok(left == ["purani-mashhoor", "sab-se-nayi"],
   f"prepared LRU: bekar gayi, mashhoor bachi ({left})")
with server.PREPARED_LOCK:
    server.PREPARED.clear(); server.PREPARED_BY_KEY.clear()

# static ETag/304 + cache headers + POST body keep-alive (ek hi connection)
import http.client
pub = tempfile.mkdtemp(prefix="sdownload-pub-")
with open(os.path.join(pub, "index.html"), "w") as f:
    f.write("<html><body>page</body></html>" + "x" * 2000)
with open(os.path.join(pub, "app.css"), "w") as f:
    f.write("body{color:red}" + " " * 2000)
orig_public = server.PUBLIC
from pathlib import Path as _P
server.PUBLIC = _P(pub)
srv = server.Server(("127.0.0.1", 0), server.Handler)
port = srv.server_address[1]
threading.Thread(target=srv.serve_forever, daemon=True).start()
try:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", "/")
    r = conn.getresponse(); r.read()
    etag = r.getheader("ETag")
    ok(r.status == 200 and etag
       and r.getheader("Cache-Control") == "no-cache",
       "HTML no-cache + ETag")
    conn.request("GET", "/", headers={"If-None-Match": etag})
    r = conn.getresponse(); body304 = r.read()
    ok(r.status == 304 and body304 == b"",
       "HTML dobara: 304, poora page nahi gaya (200 user fast)")
    conn.request("GET", "/app.css")
    r = conn.getresponse(); r.read()
    ok("max-age=604800" in (r.getheader("Cache-Control") or ""),
       "static asset lambi cache (backend par bhi)")
    # unknown POST body ke baad wahi connection par health: zehreela nahi
    conn.request("POST", "/api/typo", body=b'{"x":1}',
                 headers={"Content-Type": "application/json"})
    r = conn.getresponse(); r.read()
    ok(r.status == 404, "unknown POST JSON 404")
    conn.request("GET", "/api/health")
    r = conn.getresponse(); health = json.loads(r.read())
    ok(r.status == 200 and health["version"] == "17",
       "keep-alive saaf: body ke baad agli request sahi")
    conn.close()
    # 200 page users dobara, ETag revalidation ke saath
    codes = []
    def page304():
        try:
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/",
                headers={"If-None-Match": etag})
            urllib.request.urlopen(req, timeout=10)
            codes.append(200)
        except urllib.error.HTTPError as e:
            codes.append(e.code)
        except Exception as e:
            codes.append(str(e))
    ts = [threading.Thread(target=page304) for _ in range(200)]
    t0 = time.time()
    for t in ts: t.start()
    for t in ts: t.join()
    ok(codes.count(304) == 200,
       f"200 page users revalidation 304 ({codes.count(304)}/200, "
       f"{time.time()-t0:.1f}s)")
finally:
    srv.shutdown()
    server.PUBLIC = orig_public
    shutil.rmtree(pub, ignore_errors=True)

# ---- v11: health halka, queue fast-fail, headers, IMS/weak-ETag ----
# queue full: foran BusyError, INFO_WAIT ka intezar nahi
server.INFO_CACHE.clear(); server.INFO_RAW.clear()
orig_qmax = server.INFO_QUEUE_MAX; server.INFO_QUEUE_MAX = 0
t0 = time.time()
try:
    server.info_payload("https://www.youtube.com/watch?v=queuefull", "YouTube")
    ok(False, "info queue full fast-fail")
except server.BusyError:
    ok(time.time() - t0 < 1, "info queue full: foran 429, thread atka nahi")
server.INFO_QUEUE_MAX = orig_qmax
ok(server.INFO_WAITING == 0, "info waiting counter wapas zero")
# prepare queue full bhi foran
orig_pqmax = server.PREPARE_QUEUE_MAX; server.PREPARE_QUEUE_MAX = 0
t0 = time.time()
try:
    server.prepare_cached("https://www.youtube.com/watch?v=queuefull", "22")
    ok(False, "prepare queue full fast-fail")
except server.BusyError:
    ok(time.time() - t0 < 1, "prepare queue full: foran 429")
server.PREPARE_QUEUE_MAX = orig_pqmax
ok(server.PREPARE_WAITING == 0, "prepare waiting counter wapas zero")
# raw info: deepcopy nahi (wahi object), payload cache copy phir bhi alag
raw_obj = {"id": "raw1", "formats": []}
server.info_cache_put("rawkey", {"title": "t", "qualities": []}, raw=raw_obj)
ok(server.info_raw_get("rawkey") is raw_obj,
   "raw get bina deepcopy (double-copy khatam)")
# prepared cleanup throttled
server._LAST_PREPARED_CLEANUP = time.time()
ok(server.cleanup_prepared() == 0, "prepared cleanup throttled (har request scan nahi)")
ok(server.cleanup_prepared(force=True) == 0, "prepared cleanup force chalti hai")
# health sweep background: expired entry health ko roke baghair saaf ho
server.INFO_CACHE.clear()
with server.INFO_CACHE_LOCK:
    server.INFO_CACHE["murda2"] = (time.time() - 1, {"title": "y"}, time.time() - 100)
server._LAST_SWEEP = 0
srv = server.Server(("127.0.0.1", 0), server.Handler)
port = srv.server_address[1]
threading.Thread(target=srv.serve_forever, daemon=True).start()
try:
    t0 = time.time()
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health",
                                timeout=5) as resp:
        raw_health = resp.read(); health = json.loads(raw_health)
    ok(time.time() - t0 < 1 and health["version"] == "17"
       and "info_waiting" in health and "prepare_waiting" in health,
       "health foran + waiting counts sach")
    ok(b'"ok":true' in raw_health, "compact JSON (fazool spaces nahi)")
    for _ in range(40):
        if "murda2" not in server.INFO_CACHE: break
        time.sleep(0.05)
    ok("murda2" not in server.INFO_CACHE,
       "sweep background mein ho gaya (health ruki nahi)")
    # CORS preflight cache + busy Retry-After
    import http.client as _hc
    conn = _hc.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("OPTIONS", "/api/info")
    r = conn.getresponse(); r.read()
    ok(r.status == 204 and r.getheader("Access-Control-Max-Age") == "86400",
       "CORS preflight Max-Age (har POST se pehle OPTIONS nahi)")
    server.INFO_QUEUE_MAX = 0
    conn.request("POST", "/api/info",
                 body=b'{"url":"https://www.youtube.com/watch?v=busyhdr"}',
                 headers={"Content-Type": "application/json"})
    r = conn.getresponse(); r.read()
    ok(r.status == 429 and r.getheader("Retry-After") == "10",
       "busy 429 + Retry-After sach")
    server.INFO_QUEUE_MAX = orig_qmax
    conn.close()
finally:
    srv.shutdown()
# static IMS + weak/list ETag + Last-Modified
pub = tempfile.mkdtemp(prefix="sdownload-pub-")
with open(os.path.join(pub, "index.html"), "w") as f:
    f.write("<html><body>page</body></html>" + "x" * 2000)
orig_public = server.PUBLIC
server.PUBLIC = _P(pub)
srv = server.Server(("127.0.0.1", 0), server.Handler)
port = srv.server_address[1]
threading.Thread(target=srv.serve_forever, daemon=True).start()
try:
    conn = _hc.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request("GET", "/")
    r = conn.getresponse(); r.read()
    etag, lastmod = r.getheader("ETag"), r.getheader("Last-Modified")
    ok(bool(lastmod), "static Last-Modified maujood")
    conn.request("GET", "/", headers={"If-Modified-Since": lastmod})
    r = conn.getresponse(); r.read()
    ok(r.status == 304, "sirf If-Modified-Since par bhi 304")
    conn.request("GET", "/", headers={"If-None-Match": 'W/' + etag})
    r = conn.getresponse(); r.read()
    ok(r.status == 304, "weak ETag (W/) par 304")
    conn.request("GET", "/", headers={"If-None-Match": '"purana", ' + etag})
    r = conn.getresponse(); r.read()
    ok(r.status == 304, "ETag list par 304")
    conn.close()
finally:
    srv.shutdown()
    server.PUBLIC = orig_public
    shutil.rmtree(pub, ignore_errors=True)

# --- YouTube bot-check fallback (v12) ---
server.extract = _real_extract
_orig_once, _orig_pot = server._extract_once, server.pot_available
BOT = Exception("Sign in to confirm you're not a bot")
try:
    server.pot_available = lambda: False
    seen = []
    def fb_once(url, platform, download, outtmpl, fmt, use_pot,
                player_clients=None):
        seen.append(player_clients)
        if player_clients == ["ios"]:
            return dict(FAKE_INFO), False
        raise BOT
    server._extract_once = fb_once
    info = server.extract(URL, platform="YouTube")
    ok(info["title"].startswith("Test"),
       "bot-check fallback: ios client se info mil gaya")
    ok(seen == [["visionos"], None, ["tv"], ["android_vr"], ["ios"]],
       f"fallback tartib sahi ({seen})")

    seen.clear()
    def always_bot(url, platform, download, outtmpl, fmt, use_pot,
                   player_clients=None):
        seen.append(player_clients)
        raise BOT
    server._extract_once = always_bot
    try:
        server.extract(URL, platform="YouTube")
        ok(False, "sab bot-walled hon to error aana chahiye")
    except Exception as e:
        ok(server.is_bot_check(e), "sab fail: honest bot-check error")
    ok(len(seen) == 2 + server.YT_FALLBACK_MAX,
       f"fallback hadd bandhi hui ({len(seen)} attempts)")

    seen.clear()
    def private_once(url, platform, download, outtmpl, fmt, use_pot,
                     player_clients=None):
        seen.append(player_clients)
        raise Exception("This video is private")
    server._extract_once = private_once
    try:
        server.extract(URL, platform="YouTube")
    except Exception:
        pass
    ok(len(seen) == 1, "private/login error par fallback nahi chalta")

    seen.clear()
    server._extract_once = always_bot
    try:
        server.extract(URL, platform="TikTok")
    except Exception:
        pass
    ok(len(seen) == 1, "YouTube ke ilawa platform par fallback nahi")
finally:
    server._extract_once, server.pot_available = _orig_once, _orig_pot

# --- PO-token bootstrap helpers (v13) ---
ok(server._node_arch("x86_64") == "x64"
   and server._node_arch("aarch64") == "arm64"
   and server._node_arch("sparc") is None,
   "pot bootstrap: arch mapping sahi, ajnabi arch par None")
sums = "abc123  node-v22.14.0-linux-x64.tar.xz\ndef456 *other.tar.xz\n"
ok(server._parse_shasums(sums, "node-v22.14.0-linux-x64.tar.xz") == "abc123"
   and server._parse_shasums(sums, "missing.tar.xz") is None,
   "pot bootstrap: SHASUMS256 parse sahi")
ok(server.BGUTIL_VERSION == "2.0.2",
   "pot bootstrap: bgutil version plugin pin se match")
orig_boot = server.POT_BOOTSTRAP
server.POT_BOOTSTRAP = False
ok(server.start_pot_bootstrap() is None
   and server.pot_bootstrap_state() == "off",
   "pot bootstrap: band rakha jaye to thread nahi uthta")
server.POT_BOOTSTRAP = orig_boot
# v14: node bin PATH mein sab se pehle (npm child scripts node dhoondte
# hain; na mile to exit 127 — v13 live fail)
env14 = server._node_env("/x/rt/node/bin/node", HOME="/x/rt")
ok(env14["PATH"].split(os.pathsep)[0] == "/x/rt/node/bin"
   and env14["HOME"] == "/x/rt",
   "pot bootstrap v14: node bin PATH mein pehle")
# v14: step fail par asal output error mein, sirf exit code nahi
try:
    server._run_bootstrap_step(
        "npm ci", [sys.executable, "-c",
                   "import sys; print('asal wajah yahan'); sys.exit(127)"],
        ".", dict(os.environ))
    ok(False, "pot bootstrap v14: fail step error deta hai")
except RuntimeError as exc:
    ok("npm ci fail exit 127" in str(exc)
       and "asal wajah yahan" in str(exc),
       "pot bootstrap v14: fail step asal output ke saath")
# v14: node self-check — chalne wala pass, kharab par wajah ke saath fail
import tempfile as _tf14, os as _os14
_fake_node = _os14.path.join(_tf14.mkdtemp(), "node")
with open(_fake_node, "w") as _fh:
    _fh.write("#!/bin/sh\necho v22.14.0\n")
_os14.chmod(_fake_node, 0o755)
ok(server._check_node(_fake_node) == "v22.14.0",
   "pot bootstrap v14: node --version self-check pass")
try:
    server._check_node("/nonexistent/node")
    ok(False, "pot bootstrap v14: ghayab node fail")
except RuntimeError as exc:
    ok("chal hi nahi raha" in str(exc),
       "pot bootstrap v14: ghayab node wajah ke saath fail")
# v14: health error state set/clear
server._pot_boot_set("failed", error="npm ci fail exit 127: node not found")
ok(server.pot_bootstrap_error().startswith("npm ci fail"),
   "pot bootstrap v14: pot_error health ke liye mehfooz")
server._pot_boot_set("ready")
ok(server.pot_bootstrap_error() is None,
   "pot bootstrap v14: ready par purana error saaf")
# fallback attempt mein POT provider up ho to token args lagte hain
captured = {}
class _FakeYDL:
    def __init__(self, opts): captured.update(opts)
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def extract_info(self, url, download=False, process=False):
        return {"id": "x", "formats": []}
orig_ydl, orig_pot = server.yt_dlp.YoutubeDL, server.pot_available
server.yt_dlp.YoutubeDL = _FakeYDL
server.pot_available = lambda: True
try:
    info, pot_used = server._extract_once(
        "https://www.youtube.com/shorts/abhXEhohduU", "YouTube",
        False, None, None, use_pot=True, player_clients=["tv"])
    ok(pot_used and captured["extractor_args"]["youtube"]["player_client"]
       == ["tv"] and "youtubepot-bgutilhttp" in captured["extractor_args"],
       "fallback client ko bhi PO token milta hai jab provider up ho")
finally:
    server.yt_dlp.YoutubeDL, server.pot_available = orig_ydl, orig_pot


# --- v15 FULL FAST: visionos pehle, POT human rasta peeche ---
server.extract = _real_extract
_orig_once15, _orig_pot15 = server._extract_once, server.pot_available
WEAK = dict(FAKE_INFO, formats=[{"format_id": "18", "height": 360,
            "width": 640, "ext": "mp4", "acodec": "aac",
            "vcodec": "avc1", "tbr": 500}])
try:
    server.pot_available = lambda: True
    seen = []
    def fast_once(url, platform, download, outtmpl, fmt, use_pot,
                  player_clients=None):
        seen.append((player_clients, use_pot))
        return dict(FAKE_INFO), False
    server._extract_once = fast_once
    info = server.extract(URL, platform="YouTube")
    ok(seen == [(["visionos"], False)] and info["title"].startswith("Test"),
       "v15: tez visionos akela, POT rasta chala hi nahi")

    seen.clear()
    def weak_then_pot(url, platform, download, outtmpl, fmt, use_pot,
                      player_clients=None):
        seen.append(player_clients)
        return (dict(WEAK), False) if player_clients else (dict(FAKE_INFO), True)
    server._extract_once = weak_then_pot
    info = server.extract(URL, platform="YouTube")
    ok(seen == [["visionos"], None]
       and server._ladder_top(info) == 720,
       "v15: kamzor 360 ladder par POT rasta, behtar quality mili")

    def weak_pot_fails(url, platform, download, outtmpl, fmt, use_pot,
                       player_clients=None):
        if player_clients:
            return dict(WEAK), False
        raise BOT
    server._extract_once = weak_pot_fails
    info = server.extract(URL, platform="YouTube")
    ok(server._ladder_top(info) == 360,
       "v15: POT fail ho to kamzor tez natija hi wapas, error nahi")

    seen.clear()
    def bot_then_pot(url, platform, download, outtmpl, fmt, use_pot,
                     player_clients=None):
        seen.append(player_clients)
        if player_clients:
            raise BOT
        return dict(WEAK), True
    server._extract_once = bot_then_pot
    info = server.extract(URL, platform="YouTube")
    ok(seen == [["visionos"], None] and server._ladder_top(info) == 360,
       "v15: visionos bot-walled to POT human rasta (owner Short wala)")
finally:
    server._extract_once, server.pot_available = _orig_once15, _orig_pot15

# --- v16 AUR FULL FAST: parallel range + pre-prepare + retry ---
import os as _os, tempfile as _tf
# range download: fake opener, asal bytes sahi jagah
_data = bytes(range(256)) * 40000  # ~10MB
class _Resp:
    status = 206
    def __init__(self, body): self._b = body
    def read(self): return self._b
    def __enter__(self): return self
    def __exit__(self, *a): return False
_orig_urlopen = server.urllib.request.urlopen
def _fake_urlopen(req, timeout=30):
    rng = req.headers.get("Range") or req.get_header("Range")
    s, e = rng.replace("bytes=", "").split("-")
    return _Resp(_data[int(s):int(e) + 1])
try:
    server.urllib.request.urlopen = _fake_urlopen
    with _tf.TemporaryDirectory() as _td:
        _p = _os.path.join(_td, "v.part")
        server._range_download("https://example.com/v", {}, len(_data), _p)
        ok(open(_p, "rb").read() == _data,
           "v16: parallel range download asal bytes sahi")
    # range jawab 200 (range ignore) = fail, kharab file nahi
    server.urllib.request.urlopen = lambda req, timeout=30: _Resp(b"x")
    try:
        with _tf.TemporaryDirectory() as _td:
            server._range_download("https://example.com/v", {}, 1000,
                                   _os.path.join(_td, "v.part"))
        ok(False, "v16: range ignore par fail")
    except Exception:
        ok(True, "v16: range ignore par fail (fallback chalega)")
finally:
    server.urllib.request.urlopen = _orig_urlopen

# parallel eligibility: filesize/URL na ho to saaf mana
try:
    server._parallel_youtube_download(
        {"formats": [{"format_id": "22", "acodec": "aac"}]}, "22", "/tmp")
    ok(False, "v16: parallel eligibility mana")
except ValueError:
    ok(True, "v16: parallel eligibility mana (URL/size nahi)")

# download_from_info: POT/sleep dobara nahi
_captured = {}
class _CapDL:
    def __init__(self, opts): _captured.update(opts)
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def process_ie_result(self, info, download=True): pass
_orig_ydl16 = server.yt_dlp.YoutubeDL
try:
    server.yt_dlp.YoutubeDL = _CapDL
    server.download_from_info({"id": "x"}, "22", "/tmp/v.%(ext)s",
                              platform="YouTube")
    ok("extractor_args" not in _captured
       and "sleep_interval_requests" not in _captured,
       "v16: download par POT/sleep dobara nahi")
finally:
    server.yt_dlp.YoutubeDL = _orig_ydl16

# pre-prepare hadd: bari file / cached / busy par nahi
ok(server._maybe_preprepare(URL, {"cached": True, "qualities": [
    {"format_id": "22", "size_mb": 10}]}) is False,
   "v16: pre-prepare cached par nahi")
ok(server._maybe_preprepare(URL, {"cached": False, "qualities": [
    {"format_id": "22", "size_mb": 999}]}) is False,
   "v16: pre-prepare bari file par nahi")
_orig_prepare_cached = server.prepare_cached
_prepared = []
try:
    server.prepare_cached = lambda u, f: _prepared.append((u, f))
    ok(server._maybe_preprepare(URL, {"cached": False, "qualities": [
        {"format_id": "22", "size_mb": 10}]}) is True,
       "v16: pre-prepare default quality shuru")
    time.sleep(0.3)
    ok(_prepared == [(URL, "22")], "v16: pre-prepare asal call hui")
finally:
    server.prepare_cached = _orig_prepare_cached

# v17: top quality hadd se bari ho to hadd ke andar wali + chhoti tayyar
_prepared2 = []
try:
    server.prepare_cached = lambda u, f: _prepared2.append((u, f))
    ok(server._maybe_preprepare(URL, {"cached": False, "qualities": [
        {"format_id": "2160", "size_mb": 240},
        {"format_id": "1080", "size_mb": 55},
        {"format_id": "720", "size_mb": 24}]}) is True,
       "v17: bari top ke bawajood pre-prepare shuru")
    time.sleep(0.4)
    ok(_prepared2 == [(URL, "1080"), (URL, "720")],
       "v17: hadd wali + chhoti quality tayyar")
finally:
    server.prepare_cached = _orig_prepare_cached

print(f"\n{'ALL PASS' if not fails else 'FAILURES: ' + str(fails)}")
sys.exit(1 if fails else 0)
