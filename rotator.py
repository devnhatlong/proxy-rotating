"""
Proxy Rotator - local HTTP proxy that rotates through an upstream proxy list.

Usage:
  python rotator.py                (no arguments: GUI, settings from config.ini)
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
import queue
import random
import struct
import sys
import threading
import time
import urllib.parse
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
        log(f"Da tao file cau hinh mac dinh: {CONFIG_PATH}")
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
        raise ValueError(f"No valid proxies found in {path}")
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


# -------------------------------------------------------------------- logging
_status = ""
_sink = None  # set by the GUI: callable(line) that receives every log line


def log(msg):
    """Print a log line (above the live status line in console mode)."""
    if _sink:
        _sink(time.strftime("[%m.%d %H:%M:%S] ") + msg)
        return
    if sys.stdout is None:
        return
    sys.stdout.write("\r" + " " * len(_status) + "\r"
                     + time.strftime("%H:%M:%S ") + msg + "\n" + _status)
    sys.stdout.flush()


def set_status(text):
    global _status
    if _sink or sys.stdout is None:
        return
    pad = max(0, len(_status) - len(text))
    _status = text
    sys.stdout.write("\r" + text + " " * pad)
    sys.stdout.flush()


def fmt_bytes(n):
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.2f} KB"
    return f"{n / 1024 / 1024:.2f} MB"


def fmt_dur(sec):
    if sec < 1:
        return "<1 sec"
    m, s = divmod(int(sec), 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


# ------------------------------------------------------ connection tracking
class Conn:
    """One client connection, written by the server thread and read by the GUI."""
    __slots__ = ("id", "app", "target", "proxy", "start", "end", "status", "sent", "recv")

    def __init__(self, cid, app):
        self.id, self.app = cid, app
        self.target, self.proxy = "...", ""
        self.start, self.end = time.time(), None
        self.status = "Connecting"  # Connecting | Open | Closed | Error
        self.sent = self.recv = 0

    def lifetime(self):
        return (self.end or time.time()) - self.start


CONNS = {}  # id -> Conn
_conn_ids = itertools.count(1)
_proc_cache = {}


def _pid_for_client(client_port, server_port):
    """Windows only: PID that owns the TCP connection 127.0.0.1:client_port -> :server_port."""
    import ctypes
    from ctypes import wintypes
    get_table = ctypes.windll.iphlpapi.GetExtendedTcpTable
    size = wintypes.DWORD(0)
    get_table(None, ctypes.byref(size), False, 2, 5, 0)  # AF_INET, TCP_TABLE_OWNER_PID_ALL
    for _ in range(3):
        buf = ctypes.create_string_buffer(size.value + 4096)
        size = wintypes.DWORD(len(buf))
        rc = get_table(buf, ctypes.byref(size), False, 2, 5, 0)
        if rc == 0:
            break
        if rc != 122:  # ERROR_INSUFFICIENT_BUFFER -> retry with the bigger size
            return None
    else:
        return None
    count = struct.unpack_from("I", buf, 0)[0]
    swap = lambda v: ((v & 0xFF) << 8) | ((v >> 8) & 0xFF)  # ports are big-endian in the low 16 bits
    for i in range(count):
        _state, _la, lport, _ra, rport, pid = struct.unpack_from("6I", buf, 4 + i * 24)
        if swap(lport) == client_port and swap(rport) == server_port:
            return pid
    return None


def _proc_name(pid):
    if pid in _proc_cache:
        return _proc_cache[pid]
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.windll.kernel32
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    k32.QueryFullProcessImageNameW.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                               wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD)]
    name = f"pid {pid}"
    h = k32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if h:
        try:
            buf = ctypes.create_unicode_buffer(1024)
            n = wintypes.DWORD(1024)
            if k32.QueryFullProcessImageNameW(h, 0, buf, ctypes.byref(n)):
                name = os.path.basename(buf.value)
        finally:
            k32.CloseHandle(h)
    if len(_proc_cache) > 500:
        _proc_cache.clear()
    _proc_cache[pid] = name
    return name


def app_name(peer, server_port):
    """Name of the program behind a client connection (exe name, or the peer IP for LAN clients)."""
    ip, port = peer[0], peer[1]
    if os.name != "nt" or ip not in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
        return ip
    try:
        pid = _pid_for_client(port, server_port)
        return _proc_name(pid) if pid else "?"
    except Exception:
        return "?"


def display_target(method, target):
    """host:port for both CONNECT targets and absolute http:// URLs."""
    if method.upper() == "CONNECT":
        return target
    u = urllib.parse.urlsplit(target)
    if u.hostname:
        return f"{u.hostname}:{u.port or (443 if u.scheme == 'https' else 80)}"
    return target


# ------------------------------------------------------------------ IP lookup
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


async def pipe(reader, writer, conn, field):
    """Copy reader -> writer, adding the byte count to conn.<field>."""
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            setattr(conn, field, getattr(conn, field) + len(data))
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


async def handle(rot, server_port, creader, cwriter):
    peer = cwriter.get_extra_info("peername") or ("?", 0)
    # Look the program up right away, before the client side of the socket can go away.
    app = await asyncio.to_thread(app_name, peer, server_port)
    conn = Conn(next(_conn_ids), app)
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

        conn.target = display_target(method, target)
        CONNS[conn.id] = conn
        if method.upper() == "CONNECT":
            p, ur, uw = await open_upstream(rot, target, connect=True)
            cwriter.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await cwriter.drain()
            if rest:
                uw.write(rest)
                conn.sent += len(rest)
        else:
            p, ur, uw = await open_upstream(rot, target, connect=False)
            kept = [l for l in lines[1:]
                    if not l.lower().startswith((b"proxy-authorization:", b"proxy-connection:"))]
            data = lines[0] + b"\r\n" + b"\r\n".join(kept) + b"\r\n" + p.auth_header() + b"\r\n" + rest
            uw.write(data)
            conn.sent += len(data)
        await uw.drain()
        conn.proxy, conn.status = str(p), "Open"
        log(f"{app} - {conn.target} open through proxy {p}")
        await asyncio.gather(pipe(creader, uw, conn, "sent"), pipe(ur, cwriter, conn, "recv"))
        conn.status, conn.end = "Closed", time.time()
        log(f"{app} - {conn.target} close, {conn.sent} bytes sent, {conn.recv} bytes "
            f"({fmt_bytes(conn.recv)}) received, lifetime {fmt_dur(conn.lifetime())}")
    except Exception as e:
        conn.status, conn.end = "Error", time.time()
        log(f"[error] {app} - {conn.target}: {e}")
        try:
            cwriter.write(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
            await cwriter.drain()
        except Exception:
            pass
        cwriter.close()


async def serve(args, rot=None, started=None):
    if rot is None:
        rot = Rotator(load_proxies(args.file), args.mode, args.interval, args.random)
    server = await asyncio.start_server(lambda r, w: handle(rot, args.port, r, w), args.host, args.port)
    how = "every new connection" if args.mode == "request" else f"every {args.interval}s"
    log(f"Loaded {len(rot.proxies)} proxies. Rotating {how} ({'random' if args.random else 'round-robin'}).")
    log(f"Local proxy listening on http://{args.host}:{args.port}")
    if started:
        started()
    if args.mode == "time":
        asyncio.create_task(ticker(rot))
    async with server:
        await server.serve_forever()


# ------------------------------------------------------- Windows system proxy
_INET_KEY = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings"


def get_system_proxy():
    import winreg
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _INET_KEY) as k:
        def val(name, default):
            try:
                return winreg.QueryValueEx(k, name)[0]
            except OSError:
                return default
        return val("ProxyEnable", 0), val("ProxyServer", "")


def set_system_proxy(enable, server=""):
    import ctypes
    import winreg
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _INET_KEY, 0, winreg.KEY_SET_VALUE) as k:
        winreg.SetValueEx(k, "ProxyEnable", 0, winreg.REG_DWORD, 1 if enable else 0)
        if server:
            winreg.SetValueEx(k, "ProxyServer", 0, winreg.REG_SZ, server)
    inet = ctypes.windll.wininet.InternetSetOptionW
    inet(None, 39, None, 0)  # INTERNET_OPTION_SETTINGS_CHANGED
    inet(None, 37, None, 0)  # INTERNET_OPTION_REFRESH


# ----------------------------------------------------------------------- GUI
def run_gui():
    import tkinter as tk
    from tkinter import messagebox, ttk
    from tkinter.scrolledtext import ScrolledText

    global _sink
    logq = queue.SimpleQueue()
    _sink = logq.put

    if os.name == "nt":
        try:
            import ctypes
            ctypes.windll.shcore.SetProcessDpiAwareness(1)  # crisp text on scaled displays
        except Exception:
            pass

    root = tk.Tk()
    root.title("Proxy Rotator")
    root.geometry("1100x680")
    root.minsize(760, 420)
    style = ttk.Style(root)
    if "vista" in style.theme_names():
        style.theme_use("vista")
    style.configure("Treeview", font=("Segoe UI", 9), rowheight=22)
    style.configure("Treeview.Heading", font=("Segoe UI", 9))
    style.configure("Big.TLabel", font=("Segoe UI", 11, "bold"))

    try:
        args = load_config()
        if not os.path.exists(args.file):
            raise FileNotFoundError(f"Khong tim thay file proxy: {args.file}")
        rot = Rotator(load_proxies(args.file), args.mode, args.interval, args.random)
    except Exception as e:
        messagebox.showerror("Proxy Rotator", f"LOI: {e}")
        root.destroy()
        return

    listen = f"{'127.0.0.1' if args.host in ('0.0.0.0', '') else args.host}:{args.port}"
    state = {"running": False, "error": None, "orig_proxy": None}

    # ---- top bar: current IP / location / countdown + buttons
    top = ttk.Frame(root, padding=(8, 6))
    top.pack(fill="x")
    ip_var, info_var = tk.StringVar(value="IP ..."), tk.StringVar(value="")
    ttk.Label(top, textvariable=ip_var, style="Big.TLabel").pack(side="left")
    ttk.Label(top, textvariable=info_var, foreground="#555").pack(side="left", padx=12)

    def rotate_now():
        rot.rotate_now()
        log("[rotate] doi IP thu cong")

    btn_rotate = ttk.Button(top, text="Đổi IP ngay", command=rotate_now)
    btn_rotate.pack(side="right")
    if args.mode != "time":
        btn_rotate.state(["disabled"])

    sysproxy_var = tk.BooleanVar(value=False)

    def toggle_sysproxy():
        try:
            if sysproxy_var.get():
                if state["orig_proxy"] is None:
                    state["orig_proxy"] = get_system_proxy()
                set_system_proxy(True, listen)
                log(f"Da bat proxy Windows -> {listen}. Mo lai Roblox/app de ap dung.")
            else:
                restore_sysproxy()
                log("Da tat proxy Windows.")
        except Exception as e:
            sysproxy_var.set(False)
            messagebox.showerror("Proxy Rotator", f"Khong doi duoc proxy Windows: {e}")

    def restore_sysproxy():
        if state["orig_proxy"] is not None:
            enable, server = state["orig_proxy"]
            set_system_proxy(bool(enable), server)
            state["orig_proxy"] = None

    if os.name == "nt":
        ttk.Checkbutton(top, text=f"Dùng làm proxy Windows ({listen})", variable=sysproxy_var,
                        command=toggle_sysproxy).pack(side="right", padx=10)

    # ---- filter row
    bar = ttk.Frame(root, padding=(8, 0, 8, 4))
    bar.pack(fill="x")
    ttk.Label(bar, text="Lọc:").pack(side="left")
    filter_var = tk.StringVar()
    ttk.Entry(bar, textvariable=filter_var, width=30).pack(side="left", padx=4)
    keep_var = tk.BooleanVar(value=False)
    ttk.Checkbutton(bar, text="Giữ kết nối đã đóng", variable=keep_var).pack(side="left", padx=10)

    def clear_closed():
        for cid, c in list(CONNS.items()):
            if c.status in ("Closed", "Error"):
                CONNS.pop(cid, None)

    ttk.Button(bar, text="Xóa kết nối đã đóng", command=clear_closed).pack(side="left")
    ttk.Button(bar, text="Xóa log", command=lambda: logbox.delete("1.0", "end")).pack(side="right")

    # ---- connections table + log, split vertically
    panes = ttk.PanedWindow(root, orient="vertical")
    panes.pack(fill="both", expand=True, padx=8, pady=(0, 4))

    tframe = ttk.Frame(panes)
    cols = ("app", "target", "time", "proxy", "sent", "recv")
    heads = ("Application", "Target", "Time/Status", "Proxy", "Sent", "Received")
    widths = (170, 300, 120, 220, 90, 90)
    tree = ttk.Treeview(tframe, columns=cols, show="headings", selectmode="extended")
    for c, h, w in zip(cols, heads, widths):
        tree.heading(c, text=h, anchor="w")
        tree.column(c, width=w, minwidth=50, anchor="e" if c in ("sent", "recv") else "w",
                    stretch=c in ("target", "proxy"))
    tree.tag_configure("connecting", foreground="#1a5fd0")
    tree.tag_configure("closed", foreground="#9a9a9a")
    tree.tag_configure("error", foreground="#c62828")
    vsb = ttk.Scrollbar(tframe, orient="vertical", command=tree.yview)
    tree.configure(yscrollcommand=vsb.set)
    tree.pack(side="left", fill="both", expand=True)
    vsb.pack(side="right", fill="y")
    panes.add(tframe, weight=3)

    logbox = ScrolledText(panes, height=10, font=("Consolas", 9), wrap="none")
    logbox.tag_configure("err", foreground="#c62828")
    logbox.tag_configure("rot", foreground="#2e7d32")
    panes.add(logbox, weight=2)

    status_var = tk.StringVar()
    ttk.Label(root, textvariable=status_var, relief="sunken", anchor="w",
              padding=(6, 2)).pack(fill="x", side="bottom")

    # ---- server thread
    def server_thread():
        try:
            asyncio.run(serve(args, rot, started=lambda: state.__setitem__("running", True)))
        except Exception as e:
            state["error"] = e
            log(f"[error] Khong chay duoc proxy: {e}")

    threading.Thread(target=server_thread, daemon=True).start()

    # ---- periodic refresh
    items = {}  # conn id -> tree item
    KEEP_CLOSED = 5  # seconds a closed connection stays in the table

    def row_values(c):
        if c.status == "Connecting":
            t = f"{fmt_dur(c.lifetime())} Connecting"
        elif c.status == "Open":
            t = fmt_dur(c.lifetime())
        else:
            t = f"{fmt_dur(c.lifetime())} {'Closed' if c.status == 'Closed' else 'Lỗi'}"
        return (c.app, c.target, t, c.proxy, fmt_bytes(c.sent), fmt_bytes(c.recv))

    def refresh():
        # log lines
        lines = []
        try:
            while len(lines) < 500:
                lines.append(logq.get_nowait())
        except queue.Empty:
            pass
        if lines:
            at_bottom = logbox.yview()[1] > 0.999
            for ln in lines:
                tag = "err" if ("[error]" in ln or "[fail]" in ln) else ("rot" if "[rotate]" in ln else "")
                logbox.insert("end", ln + "\n", tag)
            extra = int(logbox.index("end-1c").split(".")[0]) - 3000
            if extra > 0:
                logbox.delete("1.0", f"{extra + 1}.0")
            if at_bottom:
                logbox.see("end")

        # connections table
        now, flt = time.time(), filter_var.get().strip().lower()
        at_bottom = tree.yview()[1] > 0.999
        live = set()
        for c in list(CONNS.values()):
            if c.end and not keep_var.get() and now - c.end > KEEP_CLOSED:
                CONNS.pop(c.id, None)
                continue
            if flt and flt not in f"{c.app} {c.target} {c.proxy}".lower():
                continue
            live.add(c.id)
            tag = {"Connecting": "connecting", "Closed": "closed", "Error": "error"}.get(c.status, "")
            if c.id in items:
                tree.item(items[c.id], values=row_values(c), tags=(tag,))
            else:
                items[c.id] = tree.insert("", "end", values=row_values(c), tags=(tag,))
        for cid in list(items):
            if cid not in live:
                tree.delete(items.pop(cid))
        if len(CONNS) > 5000:  # safety cap when "keep closed" is on
            for cid in sorted(CONNS)[:1000]:
                CONNS.pop(cid, None)
        if at_bottom and items:
            tree.see(items[max(items)])

        # top bar + status bar
        if args.mode == "time" and rot._current is not None:
            m, s = divmod(int(rot.remaining()), 60)
            ip_var.set(f"IP {rot.ip}")
            info_var.set(f"{rot.location}   |   {rot._current}   |   đổi IP sau {m:02d}:{s:02d}")
        else:
            ip_var.set("Mỗi kết nối 1 IP" if args.mode == "request" else "IP ...")
            info_var.set("")
        n_open = sum(1 for c in CONNS.values() if c.status in ("Open", "Connecting"))
        if state["error"]:
            srv = f"LỖI: {state['error']}"
        elif state["running"]:
            srv = f"Đang chạy  http://{listen}"
        else:
            srv = "Đang khởi động..."
        status_var.set(f"{srv}    |    {len(rot.proxies)} proxy    |    {n_open} kết nối đang mở")
        root.after(500, refresh)

    def on_close():
        try:
            restore_sysproxy()
        except Exception:
            pass
        root.destroy()

    root.protocol("WM_DELETE_WINDOW", on_close)
    refresh()
    root.mainloop()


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

    s = sub.add_parser("serve", help="run local rotating proxy (console, no GUI)")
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
        run_gui()  # double-clicked: GUI with settings from config.ini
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
