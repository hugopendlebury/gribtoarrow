"""Helpers for the byte range tests: split a GRIB file into messages, write a wgrib2 style index for it and serve
files over HTTP with ``Range`` support (http.server's SimpleHTTPRequestHandler has none)."""

import http.server
import threading
from pathlib import Path

import gribtoarrow


def message_ranges(data: bytes) -> list[tuple[int, int]]:
    """(offset, length) of each message of a file made only of concatenated GRIB1 / GRIB2 messages."""
    ranges = []
    offset = 0
    while offset < len(data):
        assert data[offset : offset + 4] == b"GRIB", f"no GRIB at {offset}"
        edition = data[offset + 7]
        if edition == 2:
            length = int.from_bytes(data[offset + 8 : offset + 16], "big")
        else:
            length = int.from_bytes(data[offset + 4 : offset + 7], "big")
        assert data[offset + length - 4 : offset + length] == b"7777"
        ranges.append((offset, length))
        offset += length
    return ranges


def make_idx(path: Path) -> str:
    """A wgrib2 style .idx for a GRIB file (lines like ``3:1234:d=2024031700:TMP:2 m above ground:anl:``)."""
    data = path.read_bytes()
    lines = []
    for number, ((offset, _), message) in enumerate(zip(message_ranges(data), gribtoarrow.GribReader(path)), start=1):
        level = f"{message.get_numeric_parameter_or_default('level', 0)} {message.get_string_parameter_or_default('typeOfLevel')}"
        # statistical fields carry their window, as NCEP writes it: "6-12 hour acc fcst"
        kind = {"accum": "acc", "avg": "ave", "max": "max", "min": "min"}.get(message.step_type or "")
        forecast = f"{message.start_step}-{message.step} hour {kind} fcst" if kind else f"{message.get_step()} hour fcst"
        lines.append(
            f"{number}:{offset}:d={message.get_date_numeric()}{message.get_time_numeric() // 100:02d}:"
            f"{message.get_short_name().upper()}:{level}:{forecast}:"
        )
    return "\n".join(lines) + "\n"


class _Server(http.server.ThreadingHTTPServer):
    # the default listen backlog (5) overflows when the readers fetch 8 indexes at once, and macOS then resets the
    # connections
    request_queue_size = 64


class RangeServer:
    """Serves ``files`` (url path -> bytes) on 127.0.0.1 and records every request as ``(path, range header)``."""

    def __init__(
        self, files: dict[str, bytes], honour_ranges: bool = True, fail_first: int = 0, keep_alive: bool = False
    ):
        """``fail_first``: answer the first N requests of every path with 503 (a transient failure). ``keep_alive``: speak
        HTTP/1.1, which leaves connections open. ``redirects``: url path -> url path."""
        self.files = files
        self.fail_first = fail_first
        self.attempts: dict[str, int] = {}
        self.requests: list[tuple[str, str | None]] = []
        self.connections = 0
        self.redirects: dict[str, str] = {}
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1" if keep_alive else "HTTP/1.0"

            def setup(self):
                with outer.lock:
                    outer.connections += 1
                super().setup()

            def log_message(self, *args):  # silence
                pass

            def do_HEAD(self):
                body = outer.files.get(self.path)
                with outer.lock:
                    outer.requests.append((self.path, "HEAD"))
                if body is None:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()

            def do_GET(self):
                header = self.headers.get("Range")
                with outer.lock:
                    outer.requests.append((self.path, header))
                    outer.attempts[self.path] = outer.attempts.get(self.path, 0) + 1
                    transient = outer.attempts[self.path] <= outer.fail_first
                if transient:
                    self.send_error(503)
                    return
                if self.path in outer.redirects:
                    self.send_response(302)
                    self.send_header("Location", outer.base + outer.redirects[self.path])
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                body = outer.files.get(self.path)
                if body is None:
                    self.send_error(404)
                    return
                if header is None or not outer.honour_ranges:
                    self._send(200, body)
                    return
                spec = header.removeprefix("bytes=")
                start_text, _, end_text = spec.partition("-")
                if not start_text:  # suffix range: the last N bytes
                    start = max(0, len(body) - int(end_text))
                    end = len(body) - 1
                else:
                    start = int(start_text)
                    end = min(int(end_text) if end_text else len(body) - 1, len(body) - 1)
                if start >= len(body):
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{len(body)}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self._send(206, body[start : end + 1], {"Content-Range": f"bytes {start}-{end}/{len(body)}"})

            def _send(self, status, payload, headers=None):
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(payload)

        self.honour_ranges = honour_ranges
        self.lock = threading.Lock()
        self.httpd = _Server(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, args=(0.02,), daemon=True)

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()

    def ranged(self, path: str) -> list[str]:
        """The Range headers requested for ``path``."""
        return [h for p, h in self.requests if p == path and h not in (None, "HEAD")]
