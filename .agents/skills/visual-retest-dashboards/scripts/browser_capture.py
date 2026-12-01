"""Cross-platform, dependency-free browser automation for the dashboard visual retest.

Works with either a Chrome-like browser (CDP) or Firefox (WebDriver BiDi, with a
CLI-screenshot fallback). Only the Python standard library is used, so this module can
run inside any pixi environment, on Linux, macOS and Windows, without installing a
WebDriver, Playwright or Selenium.

The caller discovers the first usable browser and reuses it for every environment.
"""

from __future__ import annotations

import base64
import dataclasses
import html as html_lib
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"

CHROMIUM_NAMES = (
    "google-chrome",
    "google-chrome-stable",
    "chrome",
    "chromium",
    "chromium-browser",
    "brave-browser",
    "brave",
    "microsoft-edge",
    "msedge",
)
FIREFOX_NAMES = ("firefox", "firefox-esr")

# JS returns a JSON string, which is easy to read in both CDP and BiDi.
# Bokeh 3 and 4 both use shadow DOM, so count descendants of open shadow roots too.
READY_EXPRESSION = r"""JSON.stringify((function () {
  function count(root, selector) {
    let n = root.querySelectorAll(selector).length;
    for (const el of root.querySelectorAll('*')) {
      if (el.shadowRoot) n += count(el.shadowRoot, selector);
    }
    return n;
  }
  const docs = (window.Bokeh && window.Bokeh.documents) ? window.Bokeh.documents : [];
  let roots = 0;
  try { roots = docs[0] ? docs[0].roots().length : 0; } catch (e) {}
  return {
    ready: document.readyState,
    title: document.title,
    canvases: count(document, 'canvas'),
    bokehNodes: count(document, '.bk, .bk-root, .bk-embed-root'),
    bokehDocs: docs.length,
    bokehRoots: roots,
    width: document.documentElement ? document.documentElement.scrollWidth : 0,
    height: document.documentElement ? document.documentElement.scrollHeight : 0,
    text: document.body ? document.body.innerText.slice(0, 600) : ''
  };
})())"""


class CaptureError(RuntimeError):
    pass


@dataclasses.dataclass(frozen=True)
class Browser:
    name: str
    path: str
    kind: str  # "chromium" or "firefox"

    def to_json(self) -> str:
        return json.dumps(dataclasses.asdict(self))

    @classmethod
    def from_json(cls, text: str) -> Browser:
        return cls(**json.loads(text))


def _which_all() -> list[str]:
    out: list[str] = []
    # Prefer Chrome-like browsers first: CDP gives us DOM probing and explicit waits.
    for name in CHROMIUM_NAMES + FIREFOX_NAMES:
        found = shutil.which(name)
        if found and found not in out:
            out.append(found)
    return out


def _platform_paths() -> list[str]:
    home = os.path.expanduser("~")
    paths: list[str] = []
    if sys.platform == "win32":
        roots = [
            os.environ.get("ProgramFiles", r"C:\Program Files"),
            os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)"),
            os.environ.get("LOCALAPPDATA", os.path.join(home, "AppData", "Local")),
        ]
        rel = [
            r"Google\Chrome\Application\chrome.exe",
            r"Chromium\Application\chrome.exe",
            r"BraveSoftware\Brave-Browser\Application\brave.exe",
            r"Microsoft\Edge\Application\msedge.exe",
            r"Mozilla Firefox\firefox.exe",
            r"Mozilla Firefox ESR\firefox.exe",
        ]
        paths = [os.path.join(root, suffix) for root in roots for suffix in rel]
    elif sys.platform == "darwin":
        bundles = [
            "Google Chrome.app/Contents/MacOS/Google Chrome",
            "Chromium.app/Contents/MacOS/Chromium",
            "Brave Browser.app/Contents/MacOS/Brave Browser",
            "Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
            "Firefox.app/Contents/MacOS/firefox",
            "Firefox ESR.app/Contents/MacOS/firefox",
        ]
        roots = ["/Applications", os.path.join(home, "Applications")]
        paths = [os.path.join(root, b) for root in roots for b in bundles]
    else:
        paths = [
            "/opt/google/chrome/chrome",
            "/opt/google/chrome/google-chrome",
            "/opt/chromium/chromium",
            "/opt/brave.com/brave/brave",
            "/usr/lib/firefox/firefox",
            "/usr/lib/firefox-esr/firefox",
            "/usr/local/bin/chrome",
        ]
    return paths


def candidate_browsers() -> list[Browser]:
    """All browser executables that look installed, in discovery order."""
    seen: set[str] = set()
    out: list[Browser] = []
    for path in _which_all() + _platform_paths():
        if not path or not os.path.isfile(path) or not os.access(path, os.X_OK):
            continue
        real = os.path.realpath(path)
        if real in seen:
            continue
        seen.add(real)
        base = os.path.basename(path).lower()
        kind = "firefox" if "firefox" in base else "chromium"
        out.append(
            Browser(name=os.path.basename(path), path=os.path.abspath(path), kind=kind)
        )
    return out


def _no_window() -> int:
    """Avoid flashing console windows when launching browsers on Windows."""
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0


def _version_probe(browser: Browser) -> bool:
    """Reject wrappers that exist but cannot start (e.g. a broken snap shim)."""
    try:
        proc = subprocess.run(
            [browser.path, "--version"],
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=8,
            text=True,
            creationflags=_no_window(),
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    # Some Windows builds print nothing and return 0; a nonzero exit alone is not proof
    # that the browser is unusable, so only treat an explicit failure as a rejection.
    return proc.returncode == 0 or bool(proc.stdout.strip())


def find_browser(explicit: str | None = None) -> Browser:
    """Return the first installed browser that passes a headless smoke test.

    ``explicit`` is a path or command name. Stop at the first success; never test every
    browser just to compare renderers.
    """
    candidates = (
        [
            Browser(
                os.path.basename(explicit),
                os.path.abspath(explicit),
                _guess_kind(explicit),
            )
        ]
        if explicit
        else candidate_browsers()
    )
    if not candidates:
        raise CaptureError(
            "No modern browser found. Install Chrome, Chromium, Brave, Edge or Firefox "
            "and make sure it is on PATH."
        )
    failures: list[str] = []
    for browser in candidates:
        if not _version_probe(browser):
            failures.append(f"{browser.name}: --version failed")
            continue
        with tempfile.TemporaryDirectory(prefix="dashboard-retest-smoke-") as tmp:
            try:
                _smoke_test(browser, os.path.join(tmp, "smoke.png"))
            except Exception as e:  # try the next installed browser
                failures.append(f"{browser.name}: {type(e).__name__}: {e}")
                continue
        print(
            f"[browser] Using {browser.name} ({browser.kind}): {browser.path}",
            file=sys.stderr,
            flush=True,
        )
        return browser
    raise CaptureError("No usable headless browser:\n  " + "\n  ".join(failures))


def _guess_kind(path_or_name: str) -> str:
    return "firefox" if "firefox" in path_or_name.lower() else "chromium"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_for_url(url: str, timeout: float = 25) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                resp.read()
            return
        except Exception:
            time.sleep(0.25)
    raise CaptureError(f"Browser debugging endpoint did not start: {url}")


class WebSocket:
    """Tiny RFC 6455 client (masked client frames, unmasked server frames)."""

    def __init__(self, url: str, protocol: str = "cdp"):
        u = urllib.parse.urlparse(url)
        if u.scheme != "ws" or not u.hostname or not u.port:
            raise CaptureError(f"Unsupported WebSocket URL: {url}")
        self.protocol = protocol
        self.sock = socket.create_connection((u.hostname, u.port), timeout=10)
        self.buf = b""
        self._id = 0
        self.events: list[dict[str, Any]] = []
        key = base64.b64encode(os.urandom(16)).decode()
        path = u.path + (("?" + u.query) if u.query else "")
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {u.hostname}:{u.port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        while b"\r\n\r\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise CaptureError("WebSocket handshake closed")
            self.buf += chunk
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        if b" 101 " not in head:
            raise CaptureError(f"WebSocket upgrade rejected: {head[:200]!r}")

    def _recvn(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(min(65536, n - len(self.buf)))
            if not chunk:
                raise CaptureError("WebSocket closed while reading")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send_json(self, obj: dict[str, Any]) -> None:
        data = json.dumps(obj).encode()
        mask = os.urandom(4)
        n = len(data)
        header = bytes([0x81])
        if n < 126:
            header += bytes([0x80 | n])
        elif n < 65536:
            header += bytes([0x80 | 126]) + struct.pack("!H", n)
        else:
            header += bytes([0x80 | 127]) + struct.pack("!Q", n)
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        self.sock.sendall(header + mask + payload)

    def recv_json(self, timeout: float = 30) -> dict[str, Any]:
        self.sock.settimeout(timeout)
        parts = b""
        while True:
            b1, b2 = self._recvn(2)
            fin, opcode = b1 & 0x80, b1 & 0x0F
            masked, n = b2 & 0x80, b2 & 0x7F
            if n == 126:
                n = struct.unpack("!H", self._recvn(2))[0]
            elif n == 127:
                n = struct.unpack("!Q", self._recvn(8))[0]
            mask = self._recvn(4) if masked else None
            payload = self._recvn(n)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x9:  # ping
                pong_mask = os.urandom(4)
                self.sock.sendall(bytes([0x8A, 0x80]) + pong_mask)
                continue
            if opcode == 0x8:
                raise CaptureError("Browser closed the WebSocket")
            parts += payload
            if fin:
                if opcode != 0x1 and opcode != 0x2:
                    continue
                return json.loads(parts.decode("utf-8"))

    def call(
        self, method: str, params: dict[str, Any] | None = None, timeout: float = 60
    ) -> Any:
        self._id += 1
        msg_id = self._id
        self.send_json({"id": msg_id, "method": method, "params": params or {}})
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                msg = self.recv_json(
                    timeout=min(15, max(0.2, deadline - time.monotonic()))
                )
            except TimeoutError:
                continue
            if msg.get("id") != msg_id:
                if "method" in msg:
                    self.events.append(msg)
                continue
            if self.protocol == "bidi":
                if msg.get("type") == "error":
                    raise CaptureError(
                        f"{method}: {msg.get('error')}: {msg.get('message')}"
                    )
                if msg.get("type") != "success":
                    raise CaptureError(
                        f"{method}: unexpected response {str(msg)[:300]}"
                    )
                return msg.get("result", {})
            if "error" in msg:
                raise CaptureError(f"{method}: {msg['error']}")
            return msg.get("result", {})
        raise TimeoutError(f"Timed out waiting for {method}")

    def drain(self, seconds: float = 0.3) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                msg = self.recv_json(timeout=max(0.05, end - time.monotonic()))
            except (TimeoutError, CaptureError):
                return
            if "method" in msg:
                self.events.append(msg)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def _http_json(url: str, method: str = "GET") -> Any:
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


def _chromium_args(
    browser: Browser, port: int, profile: str, width: int, height: int
) -> list[str]:
    args = [
        browser.path,
        "--headless=new",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-background-networking",
        "--disable-component-update",
        "--disable-sync",
        "--disable-extensions",
        "--disable-gpu",
        "--hide-scrollbars",
        "--force-device-scale-factor=1",
        "--disable-popup-blocking",
        "--no-sandbox",
        f"--remote-debugging-port={port}",
        f"--user-data-dir={profile}",
        f"--window-size={width},{height}",
        "about:blank",
    ]
    if sys.platform == "linux":
        args.insert(9, "--disable-dev-shm-usage")
    return args


def _firefox_args(
    browser: Browser, port: int, profile: str, width: int, height: int
) -> list[str]:
    return [
        browser.path,
        "--headless",
        "--no-remote",
        "--new-instance",
        f"--remote-debugging-port={port}",
        "--profile",
        profile,
        f"--window-size={width},{height}",
        "about:blank",
    ]


def _write_png(path: str, data_b64: str) -> None:
    data = base64.b64decode(data_b64)
    if not data.startswith(PNG_MAGIC):
        raise CaptureError("Browser did not return a PNG screenshot")
    os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)


def _bokeh_ready(diag: dict[str, Any]) -> bool:
    return bool(
        diag.get("ready") == "complete"
        and int(diag.get("bokehDocs", 0)) >= 1
        and (
            int(diag.get("bokehRoots", 0)) >= 4
            or int(diag.get("canvases", 0)) >= 2
            or int(diag.get("bokehNodes", 0)) >= 4
        )
    )


def _probe_ready(
    js_eval: Callable[[], dict[str, Any]],
    timeout: float,
    settle: float,
) -> dict[str, Any]:
    """Poll the DOM until Bokeh has drawn plots, then let stream updates flow in."""
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            last = js_eval()
        except Exception as e:
            last = {"probe_error": f"{type(e).__name__}: {e}"}
        if _bokeh_ready(last):
            break
        time.sleep(0.5)
    time.sleep(settle)
    try:
        last = js_eval() or last
    except Exception as e:
        last["final_probe_error"] = f"{type(e).__name__}: {e}"
    last["bokeh_ready"] = _bokeh_ready(last)
    return last


def _chromium_capture(
    browser: Browser,
    url: str,
    out: str,
    width: int,
    height: int,
    settle: float,
    ready_timeout: float,
    probe: bool = True,
) -> dict[str, Any]:
    port = _free_port()
    with tempfile.TemporaryDirectory(prefix="dashboard-retest-chromium-") as profile:
        proc = subprocess.Popen(
            _chromium_args(browser, port, profile, width, height),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=_no_window(),
        )
        ws: WebSocket | None = None
        try:
            _wait_for_url(f"http://127.0.0.1:{port}/json/version")
            targets = _http_json(f"http://127.0.0.1:{port}/json/list")
            pages = [t for t in targets if t.get("type") == "page"]
            if not pages:
                _http_json(f"http://127.0.0.1:{port}/json/new?about:blank", "PUT")
                pages = [
                    t
                    for t in _http_json(f"http://127.0.0.1:{port}/json/list")
                    if t.get("type") == "page"
                ]
            if not pages:
                raise CaptureError("Chrome exposed no page target")
            ws = WebSocket(pages[0]["webSocketDebuggerUrl"])
            ws.call("Page.enable")
            ws.call("Runtime.enable")
            try:
                ws.call("Log.enable")
            except CaptureError:
                pass
            ws.call(
                "Emulation.setDeviceMetricsOverride",
                {
                    "width": width,
                    "height": height,
                    "deviceScaleFactor": 1,
                    "mobile": False,
                },
            )
            ws.call("Page.navigate", {"url": url})

            def evaluate() -> dict[str, Any]:
                res = ws.call(
                    "Runtime.evaluate",
                    {"expression": READY_EXPRESSION, "returnByValue": True},
                )
                if "exceptionDetails" in res:
                    raise CaptureError(str(res["exceptionDetails"])[:300])
                value = res.get("result", {}).get("value")
                return json.loads(value) if isinstance(value, str) else {}

            if probe:
                diag = _probe_ready(evaluate, ready_timeout, settle)
            else:
                # The contact sheet is plain HTML served from localhost; no Bokeh
                # document to poll. Give images a moment to decode and paint.
                time.sleep(settle + 1.0)
                diag = {"bokeh_ready": None, "mode": "plain-html"}
            ws.drain(0.3)
            shot = ws.call(
                "Page.captureScreenshot", {"format": "png", "fromSurface": True}
            )
            _write_png(out, shot["data"])
            diag["browser_mode"] = "chromium-cdp"
            diag["browser_errors"] = _browser_errors(ws.events, "cdp")
            return diag
        finally:
            if ws:
                ws.close()
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


def _bidi_eval(ws: WebSocket, context: str) -> dict[str, Any]:
    res = ws.call(
        "script.evaluate",
        {
            "expression": READY_EXPRESSION,
            "target": {"context": context},
            "awaitPromise": False,
        },
    )
    if res.get("exceptionDetails"):
        raise CaptureError(str(res["exceptionDetails"])[:300])
    inner = res.get("result", {})
    # WebDriver BiDi usually nests the script result as {"result": {"value": ...}},
    # but tolerate a flat response from older implementations.
    candidates = [inner, res]
    for candidate in candidates:
        if not isinstance(candidate, dict):
            continue
        value = candidate.get("value")
        if isinstance(value, str):
            return json.loads(value)
    return {}


def _firefox_bidi_capture(
    browser: Browser,
    url: str,
    out: str,
    width: int,
    height: int,
    settle: float,
    ready_timeout: float,
    probe: bool = True,
) -> dict[str, Any]:
    port = _free_port()
    with tempfile.TemporaryDirectory(prefix="dashboard-retest-firefox-") as profile:
        env = os.environ.copy()
        env["MOZ_HEADLESS"] = "1"
        proc = subprocess.Popen(
            _firefox_args(browser, port, profile, width, height),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
            creationflags=_no_window(),
        )
        ws: WebSocket | None = None
        try:
            endpoint = f"ws://127.0.0.1:{port}/session"
            deadline = time.monotonic() + 25
            while True:
                try:
                    ws = WebSocket(endpoint, protocol="bidi")
                    break
                except (OSError, CaptureError) as e:
                    if time.monotonic() > deadline:
                        raise CaptureError(
                            f"Firefox BiDi endpoint unavailable: {e}"
                        ) from e
                    time.sleep(0.4)
            assert ws is not None
            try:
                ws.call(
                    "session.new",
                    {
                        "capabilities": {
                            "alwaysMatch": {
                                "browserName": "firefox",
                                "acceptInsecureCerts": True,
                            }
                        }
                    },
                )
            except CaptureError:
                # Direct BiDi endpoints in older Firefox builds reject capability fields.
                ws.call("session.new", {"capabilities": {}})
            tree = ws.call("browsingContext.getTree", {"maxDepth": 0})
            contexts = tree.get("contexts", [])
            if not contexts:
                raise CaptureError("Firefox exposed no browsing context")
            context = contexts[0]["context"]
            try:
                ws.call(
                    "browsingContext.setViewport",
                    {
                        "context": context,
                        "viewport": {"width": width, "height": height},
                        "devicePixelRatio": 1,
                    },
                )
            except CaptureError as e:
                # setViewport is newer than navigate/captureScreenshot; --window-size is
                # the fallback on older builds.
                msg = f"[browser] Firefox setViewport unavailable ({e}); using --window-size"
                print(msg, file=sys.stderr, flush=True)
            ws.call(
                "browsingContext.navigate",
                {"context": context, "url": url, "wait": "complete"},
            )
            if probe:
                diag = _probe_ready(
                    lambda: _bidi_eval(ws, context), ready_timeout, settle
                )
            else:
                time.sleep(settle + 1.0)
                diag = {"bokeh_ready": None, "mode": "plain-html"}
            ws.drain(0.3)
            shot = ws.call(
                "browsingContext.captureScreenshot",
                {
                    "context": context,
                    "origin": "viewport",
                    "format": {"type": "image/png"},
                },
            )
            _write_png(out, shot["data"])
            diag["browser_mode"] = "firefox-bidi"
            diag["browser_errors"] = _browser_errors(ws.events, "bidi")
            return diag
        finally:
            if ws:
                ws.close()
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


class _HoldHandler(BaseHTTPRequestHandler):
    dashboard_url = ""
    hold_seconds = 8.0

    def do_GET(self) -> None:
        if self.path.startswith("/hold.png"):
            time.sleep(type(self).hold_seconds)
            body = (
                PNG_MAGIC
                + b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00"
                + b"\x1f\x15\xc4\x89\x00\x00\x00\nIDATx\x9cc\xf8\x0f\x00\x00\x01\x01\x00\x05"
                + b"\x18\xd8N\x00\x00\x00\x00IEND\xaeB`\x82"
            )
            ctype = "image/png"
        else:
            target = urllib.parse.quote(type(self).dashboard_url, safe=":/?&=%#")
            body = (
                "<!doctype html><html><head><meta charset='utf-8'>"
                "<style>html,body{margin:0;height:100%;overflow:hidden;background:white}"
                "iframe{border:0;display:block;width:100%;height:100%}</style></head><body>"
                f"<iframe src='{target}'></iframe>"
                "<img src='/hold.png' width='1' height='1' alt=''></body></html>"
            ).encode()
            ctype = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, OSError):
            pass

    def log_message(self, *args: Any) -> None:
        pass


def _firefox_cli_capture(
    browser: Browser,
    url: str,
    out: str,
    width: int,
    height: int,
    settle: float,
    probe: bool = True,
) -> dict[str, Any]:
    """Last-resort Firefox path when BiDi is unavailable.

    The wrapper page embeds the dashboard in an iframe and includes a slow image, which
    delays the page load event until the dashboard has had ``settle`` seconds to draw.
    Headless Firefox takes its CLI screenshot on load, so this needs no extra software.
    """
    hold = max(8.0, settle) if probe else max(4.0, settle)
    handler = type(
        "BoundHoldHandler",
        (_HoldHandler,),
        {"dashboard_url": url, "hold_seconds": hold},
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    with tempfile.TemporaryDirectory(prefix="dashboard-retest-firefox-cli-") as profile:
        env = os.environ.copy()
        env["MOZ_HEADLESS"] = "1"
        cmd = [
            browser.path,
            "--headless",
            "--no-remote",
            "--new-instance",
            "--profile",
            profile,
            f"--window-size={width},{height}",
            "--screenshot",
            os.path.abspath(out),
            f"http://127.0.0.1:{port}/?{int(time.time() * 1000)}",
        ]
        try:
            try:
                subprocess.run(
                    cmd,
                    check=False,
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=hold + 90,
                    creationflags=_no_window(),
                )
            except (OSError, subprocess.TimeoutExpired):
                pass
            if not os.path.isfile(out):
                raise CaptureError("Firefox CLI screenshot was not produced")
            with open(out, "rb") as f:
                if f.read(8) != PNG_MAGIC:
                    raise CaptureError("Firefox CLI output is not a PNG")
            return {
                "browser_mode": "firefox-cli-fallback",
                "bokeh_ready": None,
                "warning": "The CLI fallback cannot probe the DOM; inspect this screenshot manually.",
            }
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def _browser_errors(events: list[dict[str, Any]], mode: str) -> list[str]:
    errors: list[str] = []
    for e in events:
        method = str(e.get("method", ""))
        params = e.get("params", {}) or {}
        if mode == "cdp":
            if method == "Runtime.exceptionThrown":
                errors.append(
                    str(params.get("exceptionDetails", {}).get("text", "JS exception"))[
                        :300
                    ]
                )
            elif (
                method == "Log.entryAdded"
                and params.get("entry", {}).get("level") == "error"
            ):
                errors.append(str(params["entry"].get("text", "log error"))[:300])
            elif method == "Runtime.consoleAPICalled" and params.get("type") == "error":
                errors.append("console.error: " + str(params.get("args", []))[:250])
        elif method in ("log.entryAdded", "runtime.exceptionThrown"):
            errors.append(str(params)[:300])
    return errors[:20]


def capture(
    browser: Browser,
    url: str,
    out: str,
    width: int = 1800,
    height: int = 1200,
    settle: float = 8.0,
    ready_timeout: float = 35.0,
    probe: bool = True,
) -> dict[str, Any]:
    """Capture ``url`` exactly once and return browser/DOM diagnostics."""
    if browser.kind == "chromium":
        diag = _chromium_capture(
            browser, url, out, width, height, settle, ready_timeout, probe
        )
    else:
        try:
            diag = _firefox_bidi_capture(
                browser, url, out, width, height, settle, ready_timeout, probe
            )
        except Exception as e:
            print(
                f"[browser] Firefox BiDi failed ({e}); trying CLI screenshot fallback",
                file=sys.stderr,
                flush=True,
            )
            diag = _firefox_cli_capture(browser, url, out, width, height, settle, probe)
    diag["browser"] = dataclasses.asdict(browser)
    diag["url"] = url
    diag["viewport"] = {"width": width, "height": height}
    diag["settle_seconds"] = settle
    diag["probe"] = probe
    diag["screenshot_bytes"] = os.path.getsize(out)
    return diag


class _SheetHandler(BaseHTTPRequestHandler):
    document = b""
    images: dict[str, bytes] = {}

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        body = type(self).images.get(path, type(self).document)
        ctype = "image/png" if path in type(self).images else "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, OSError):
            pass

    def log_message(self, *args: Any) -> None:
        pass


def capture_contact_sheet(
    browser: Browser,
    title: str,
    pages: list[tuple[str, str]],
    out: str,
    page_width: int = 1800,
    page_height: int = 1200,
) -> dict[str, Any]:
    """Stack two dashboard screenshots into one tall PNG using the browser itself.

    This avoids a Pillow/ImageMagick dependency on Windows and macOS, and preserves the
    original pixel size of each dashboard capture.
    """

    def read_png(path: str) -> bytes:
        with open(path, "rb") as f:
            return f.read()

    images = {f"/img{i}.png": read_png(path) for i, (_, path) in enumerate(pages)}
    rows = "".join(
        f"<section><h2>{html_lib.escape(caption)}</h2>"
        f"<img src='/img{i}.png' width='{page_width}' height='{page_height}'></section>"
        for i, (caption, _) in enumerate(pages)
    )
    document = (
        "<!doctype html><html><head><meta charset='utf-8'><style>"
        "html,body{margin:0;padding:0;background:#fff;color:#111;"
        "font:16px -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif}"
        "h1{margin:0;padding:12px 18px;font-size:24px;background:#f3f4f6}"
        "h2{margin:0;padding:7px 18px;font-size:18px;background:#fafafa}"
        "section{page-break-inside:avoid}img{display:block;width:100%;height:auto}"
        "</style></head><body>"
        f"<h1>{html_lib.escape(title)}</h1>{rows}</body></html>"
    ).encode()
    handler = type(
        "BoundSheetHandler", (_SheetHandler,), {"document": document, "images": images}
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    height = 56 + len(pages) * (page_height + 36)
    try:
        return capture(
            browser,
            f"http://127.0.0.1:{port}/?{int(time.time() * 1000)}",
            out,
            width=page_width,
            height=height,
            settle=0.2,
            probe=False,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _smoke_test(browser: Browser, out: str) -> None:
    data = urllib.parse.quote(
        "<html><body style='background:#39d;font:30px sans-serif'>READY</body></html>"
    )
    diag = capture(
        browser,
        f"data:text/html,{data}",
        out,
        width=400,
        height=200,
        settle=0.2,
        ready_timeout=5,
        probe=False,
    )
    if diag["screenshot_bytes"] < 500:
        raise CaptureError("smoke screenshot is empty")
