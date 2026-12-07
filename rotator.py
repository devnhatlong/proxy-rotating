"""
Proxy Rotator - local HTTP proxy that rotates through an upstream proxy list.

Usage:
  python rotator.py serve  [-f proxies.txt] [--port 8080] [--mode request|time] [--interval 60] [--random]
  python rotator.py check  [-f proxies.txt] [-n 10]

Point your app/browser at http://127.0.0.1:8080 (no auth needed).
Special URL (via the proxy): http://rotate.local/  -> force switch to next proxy (time mode).

Supported line formats in the proxy file:
  user:pass@host:port
  host:port:user:pass
  host:port
  http://user:pass@host:port
"""
import argparse
import asyncio
import base64
import concurrent.futures
import itertools
import json
import os
import random
import sys
import threading
import time
import urllib.request

import configparser

# Folder of the .exe when frozen by PyInstaller, else folder of this script.
HERE = os.path.dirname(sys.executable if getattr(sys, "frozen", False) else os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "config.ini")

DEFAULT_CONFIG = """\
; ===== Cau hinh Proxy Rotator =====
; Sua file nay bang Notepad, luu lai, roi chay lai chuong trinh.

[rotator]
; So giay giu 1 IP truoc khi doi (vd: 120 = 2 phut, 300 = 5 phut)
interval = 120

; time    = doi IP theo thoi gian (interval o tren)
; request = moi ket noi moi dung 1 IP khac
mode = time

; Port proxy local. Trong app dat proxy la 127.0.0.1:<port>
port = 8080

; 127.0.0.1 = chi may nay dung duoc
; 0.0.0.0   = may khac trong mang LAN cung dung duoc
host = 127.0.0.1

; true = chon proxy ngau nhien, false = lan luot theo thu tu trong file
random = false

; File danh sach proxy (dat cung thu muc voi chuong trinh)
file = proxies.txt
"""


def load_config():
    """Read config.ini next to the program, creating a default one if missing."""
    if not os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            f.write(DEFAULT_CONFIG)
        print(f"Da tao file cau hinh mac dinh: {CONFIG_PATH}")
    cp = configparser.ConfigParser(inline_comment_prefixes=(";", "#"))
    cp.read(CONFIG_PATH, encoding="utf-8-sig")  # -sig: tolerate BOM from Notepad
    c = cp["rotator"] if cp.has_section("rotator") else {}
    file = c.get("file", "proxies.txt")
    mode = c.get("mode", "time").strip().lower()
    if mode not in ("time", "request"):
        raise ValueError(f"mode phai la 'time' hoac 'request', dang la '{mode}'")
    return argparse.Namespace(
        cmd="serve",
        interval=max(1, int(c.get("interval", "120"))),
        mode=mode,
        port=int(c.get("port", "8080")),
        host=c.get("host", "127.0.0.1").strip(),
        random=str(c.get("random", "false")).strip().lower() in ("1", "true", "yes", "on"),
        file=file if os.path.isabs(file) else os.path.join(HERE, file),
    )


# ----------------------------------------------------------------- proxy list
class Upstream:
    __slots__ = ("host", "port", "user", "pw", "bad_until")

    def __init__(self, host, port, user=None, pw=None):
        self.host, self.port, self.user, self.pw = host, int(port), user, pw
        self.bad_until = 0.0

    def auth_header(self):
        if not self.user:
            return b""
        tok = base64.b64encode(f"{self.user}:{self.pw}".encode()).decode()
        return f"Proxy-Authorization: Basic {tok}\r\n".encode()

    def url(self):
        cred = f"{self.user}:{self.pw}@" if self.user else ""
        return f"http://{cred}{self.host}:{self.port}"

    def __str__(self):
        return f"{self.host}:{self.port}"


def parse_line(line):
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    if "://" in line:
        line = line.split("://", 1)[1]
    try:
        if "@" in line:
            cred, hp = line.rsplit("@", 1)
            user, pw = cred.split(":", 1)
            host, port = hp.rsplit(":", 1)
            return Upstream(host, port, user, pw)
        parts = line.split(":")
        if len(parts) == 4:
            return Upstream(*parts)
        if len(parts) == 2:
            return Upstream(*parts)
    except ValueError:
        pass
    return None


def load_proxies(path):
    with open(path, encoding="utf-8", errors="ignore") as f:
        items = [p for p in map(parse_line, f) if p]
    if not items:
        sys.exit(f"No valid proxies found in {path}")
    return items


class Rotator:
    def __init__(self, proxies, mode="request", interval=60, rand=False):
        self.proxies = proxies
        self.mode, self.interval, self.rand = mode, interval, rand
        self._cycle = itertools.cycle(proxies)
        self._lock = threading.Lock()
        self._current = None
        self._since = 0.0
        self.pending_lookup = False
        self.ip, self.location = "...", "dang lay vi tri..."

    def _pick(self):
        now = time.time()
        for _ in range(len(self.proxies)):
            p = random.choice(self.proxies) if self.rand else next(self._cycle)
            if p.bad_until <= now:
                return p
        return random.choice(self.proxies)  # everything marked bad -> just try something

    def get(self):
        with self._lock:
            if self.mode == "request":
                return self._pick()
            if self._current is None or time.time() - self._since >= self.interval:
                self._rotate()
            return self._current

    def _rotate(self):
        self._current = self._pick()
        self._since = time.time()
        self.ip, self.location = "...", "dang lay vi tri..."
        self.pending_lookup = True
        return self._current

    def rotate_now(self):
        with self._lock:
            return self._rotate()

    def remaining(self):
        return max(0, self.interval - (time.time() - self._since))

    def mark_bad(self, p, cooldown=120):
        p.bad_until = time.time() + cooldown
        with self._lock:
            if self._current is p:
                self._current = None


_status = ""


def log(msg):
    """Print a log line above the live status line."""
    sys.stdout.write("\r" + " " * len(_status) + "\r"
                     + time.strftime("%H:%M:%S ") + msg + "\n" + _status)
    sys.stdout.flush()


def set_status(text):
    global _status
    pad = max(0, len(_status) - len(text))
    _status = text
    sys.stdout.write("\r" + text + " " * pad)
    sys.stdout.flush()


def lookup(p, timeout=20):
    """Return ipinfo.io data as seen through proxy p."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": p.url(), "https": p.url()}))
    with opener.open("https://ipinfo.io/json", timeout=timeout) as r:
        return json.loads(r.read())


async def locate(rot, p):
    try:
        info = await asyncio.to_thread(lookup, p)
    except Exception as e:
        log(f"[fail] {p} khong dung duoc ({e}) -> doi proxy khac")
        rot.mark_bad(p)
        return
    if rot._current is p:
        rot.ip = info.get("ip", "?")
        rot.location = ", ".join(x for x in (info.get("city"), info.get("region"), info.get("country")) if x)
        log(f"[rotate] {p} -> IP {rot.ip} | {rot.location}")


async def ticker(rot):
    """Time mode: rotate on schedule and show a live countdown + location."""
    while True:
        p = rot.get()  # rotates automatically when the interval has passed
        if rot.pending_lookup:
            rot.pending_lookup = False
            asyncio.create_task(locate(rot, p))
        m, s = divmod(int(rot.remaining()), 60)
        set_status(f">> IP {rot.ip} | {rot.location} | port {p.port} | doi IP sau {m:02d}:{s:02d}")
        await asyncio.sleep(1)


# ---------------------------------------------------------------- the server
async def read_head(reader, limit=65536):
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            return None, b""
        data += chunk
        if len(data) > limit:
            raise ValueError("header too large")
    head, rest = data.split(b"\r\n\r\n", 1)
    return head, rest


async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def open_upstream(rot, target, connect):
    """Connect via an upstream proxy, retrying with other proxies on failure."""
    last_err = None
    for _ in range(3):
        p = rot.get()
        try:
            r, w = await asyncio.wait_for(asyncio.open_connection(p.host, p.port), 15)
            if connect:
                w.write(f"CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n".encode()
                        + p.auth_header() + b"\r\n")
                await w.drain()
                head, _ = await asyncio.wait_for(read_head(r), 20)
                status = head.split(b"\r\n", 1)[0] if head else b"<no reply>"
                if b" 200" not in status:
                    w.close()
                    raise ConnectionError(status.decode(errors="ignore"))
            return p, r, w
        except Exception as e:
            last_err = e
            log(f"[fail] {p} -> {target}: {e}")
            rot.mark_bad(p)
    raise ConnectionError(f"all retries failed: {last_err}")


async def handle(rot, creader, cwriter):
    try:
        head, rest = await read_head(creader)
        if not head:
            cwriter.close()
            return
        lines = head.split(b"\r\n")
        method, target, _ = lines[0].decode(errors="ignore").split(" ", 2)

        if target.rstrip("/") in ("http://rotate.local", "rotate.local"):
            p = rot.rotate_now()
            body = json.dumps({"proxy": str(p)}).encode()
            cwriter.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                          + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)
            await cwriter.drain()
            cwriter.close()
            return

        if method.upper() == "CONNECT":
            p, ur, uw = await open_upstream(rot, target, connect=True)
            cwriter.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await cwriter.drain()
            if rest:
                uw.write(rest)
        else:
            p, ur, uw = await open_upstream(rot, target, connect=False)
            kept = [l for l in lines[1:]
                    if not l.lower().startswith((b"proxy-authorization:", b"proxy-connection:"))]
            uw.write(lines[0] + b"\r\n" + b"\r\n".join(kept) + b"\r\n" + p.auth_header() + b"\r\n" + rest)
        await uw.drain()
        log(f"{method} {target} via {p}")
        await asyncio.gather(pipe(creader, uw), pipe(ur, cwriter))
    except Exception as e:
        log(f"[error] {e}")
        try:
            cwriter.write(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
            await cwriter.drain()
        except Exception:
            pass
        cwriter.close()


async def serve(args):
    proxies = load_proxies(args.file)
    rot = Rotator(proxies, args.mode, args.interval, args.random)
    server = await asyncio.start_server(lambda r, w: handle(rot, r, w), args.host, args.port)
    how = "every new connection" if args.mode == "request" else f"every {args.interval}s"
    log(f"Loaded {len(proxies)} proxies. Rotating {how} ({'random' if args.random else 'round-robin'}).")
    log(f"Local proxy listening on http://{args.host}:{args.port}  (Ctrl+C to stop)")
    if args.mode == "time":
        asyncio.create_task(ticker(rot))
    async with server:
        await server.serve_forever()


# ----------------------------------------------------------------- checker
def check_one(p, timeout=20):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": p.url(), "https": p.url()}))
    t = time.time()
    try:
        with opener.open("https://ipinfo.io/json", timeout=timeout) as r:
            info = json.loads(r.read())
        return p, True, f"{info.get('ip')}  {info.get('country')}  {info.get('city')}  ({time.time() - t:.1f}s)"
    except Exception as e:
        return p, False, str(e)


def check(args):
    proxies = load_proxies(args.file)
    sample = random.sample(proxies, min(args.n, len(proxies)))
    ok = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        for p, good, msg in ex.map(check_one, sample):
            ok += good
            print(f"{'OK ' if good else 'BAD'}  {str(p):28} {msg}")
    print(f"\n{ok}/{len(sample)} working")


def main():
    ap = argparse.ArgumentParser(description="Local rotating proxy")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run local rotating proxy")
    s.add_argument("-f", "--file", default=os.path.join(HERE, "proxies.txt"))
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--mode", choices=["request", "time"], default="request",
                   help="request = new proxy per connection; time = keep one proxy for --interval seconds")
    s.add_argument("--interval", type=int, default=60)
    s.add_argument("--random", action="store_true", help="pick randomly instead of round-robin")

    c = sub.add_parser("check", help="test random proxies from the list")
    c.add_argument("-f", "--file", default=os.path.join(HERE, "proxies.txt"))
    c.add_argument("-n", type=int, default=10)

    if len(sys.argv) == 1:
        # Double-clicked (no arguments): run from config.ini.
        try:
            args = load_config()
            if not os.path.exists(args.file):
                raise FileNotFoundError(f"Khong tim thay file proxy: {args.file}")
            asyncio.run(serve(args))
        except KeyboardInterrupt:
            pass
        except BaseException as e:
            print(f"\nLOI: {e}")
        if getattr(sys, "frozen", False):
            try:
                input("\nNhan Enter de thoat...")
            except EOFError:
                pass
        return

    args = ap.parse_args()
    if args.cmd == "serve":
        try:
            asyncio.run(serve(args))
        except KeyboardInterrupt:
            pass
    else:
        check(args)


if __name__ == "__main__":
    main()
