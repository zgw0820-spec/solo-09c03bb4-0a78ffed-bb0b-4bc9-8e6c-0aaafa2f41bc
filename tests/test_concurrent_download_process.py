"""Real-server (uvicorn) checks for paused downloads and hard kills.

The in-process TestClient buffers whole responses, so it cannot reproduce the
original hang: the export held the per-image lock across every ``yield`` and a
client that stopped reading kept it suspended.  These tests use raw sockets to
park a download after a few bytes and then require block read/write on another
connection to complete, plus a genuine SIGKILL during a rewrite.
"""

from __future__ import annotations

import json
import os
import random
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

from app.engine import BLOCK, Migrator

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
B = 64
N = 8
M = B - N


def pattern(blocks: int, seed: int = 1) -> bytes:
    rng = random.Random(seed)
    return bytes(rng.getrandbits(8) for _ in range(blocks * BLOCK))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, data_root: str):
        self.port = free_port()
        self.env = dict(os.environ, RECORDER_DATA=data_root, PYTHONPATH=ROOT_DIR)
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port),
             "--log-level", "warning"],
            cwd=ROOT_DIR, env=self.env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                urllib.request.urlopen(self.url("/api/config"), timeout=0.5)
                return
            except Exception:
                if self.proc.poll() is not None:
                    raise RuntimeError("server exited early")
                time.sleep(0.05)
        raise RuntimeError("server did not start")

    def url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def kill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=10)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.kill()


def req(url: str, method: str = "GET", data: bytes | None = None,
        timeout: float = 20.0):
    r = urllib.request.Request(url, data=data, method=method)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def upload(server: Server, data: bytes):
    st, body = req(server.url(f"/api/images/img?tail_blocks={N}"),
                   method="PUT", data=data)
    assert st == 201, body


def finish(server: Server):
    for _ in range(200):
        st, body = req(server.url("/api/images/img"))
        if json.loads(body)["complete"]:
            return
        req(server.url(f"/api/images/img/migrate/step?budget={B * BLOCK}"),
            method="POST")
    raise AssertionError("migration did not finish")


class RawDownload:
    """A download connection that reads only a byte count, then parks."""

    def __init__(self, server: Server, read_bytes: int):
        self.sock = socket.create_connection(("127.0.0.1", server.port), timeout=10)
        self.sock.sendall(
            b"GET /api/images/img/download HTTP/1.1\r\n"
            b"Host: 127.0.0.1\r\nConnection: close\r\n\r\n")
        self.data = b""
        while len(self.data) < read_bytes:
            chunk = self.sock.recv(4096)
            if not chunk:
                break
            self.data += chunk
        # keep the socket open but unread: the server's send buffer will fill

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


@pytest.fixture()
def server(tmp_path):
    s = Server(str(tmp_path / "data"))
    s.start()
    yield s
    s.stop()


def test_paused_download_does_not_block_reads_or_writes(server):
    orig = pattern(B, seed=71)
    upload(server, orig)
    finish(server)

    dl = RawDownload(server, read_bytes=512)      # receive a little, then stall
    try:
        started = time.time()
        # A read and a rewrite on a separate connection must not be behind the
        # stalled download.
        st, body = req(server.url("/api/images/img/blocks/0"), timeout=5)
        assert st == 200
        assert body == orig[0:BLOCK]
        new = bytes([0x6A]) * BLOCK
        st, body = req(server.url("/api/images/img/blocks/5"),
                       method="PUT", data=new, timeout=5)
        assert st == 200, body
        st, body = req(server.url("/api/images/img/blocks/5"), timeout=5)
        assert body == new
        assert time.time() - started < 5
    finally:
        dl.close()


def test_multiple_parked_downloads_and_one_complete(server):
    orig = pattern(B, seed=72)
    upload(server, orig)
    finish(server)

    parked = [RawDownload(server, 400) for _ in range(3)]
    try:
        # full download on a separate connection still completes and sees the
        # confirmed state at its own start time
        st, full = req(server.url("/api/images/img/download"), timeout=20)
        assert st == 200
        assert len(full) == B * BLOCK
        assert full == b"\0" * (N * BLOCK) + orig[: M * BLOCK]
    finally:
        for p in parked:
            p.close()


def test_cancel_parked_download_then_other_download_ok(server):
    orig = pattern(B, seed=73)
    upload(server, orig)
    finish(server)
    dl = RawDownload(server, 500)
    dl.close()                       # client goes away mid-export
    new = bytes([0x7B]) * BLOCK
    assert req(server.url("/api/images/img/blocks/9"),
               method="PUT", data=new, timeout=5)[0] == 200
    st, body = req(server.url("/api/images/img/download"), timeout=20)
    assert st == 200
    assert body[N * BLOCK + 9 * BLOCK:N * BLOCK + 10 * BLOCK] == new


def test_sigkill_half_rewrite_during_download_reopens_consistent(tmp_path):
    root = str(tmp_path / "data")
    server = Server(root)
    server.start()
    orig = pattern(B, seed=74)
    try:
        upload(server, orig)
        finish(server)
        dl = RawDownload(server, 600)
        # hard-stop the whole service on a half-block rewrite
        try:
            req(server.url("/api/images/img/blocks/12"
                           "?fault_bytes=777&hard_stop=true"),
                method="PUT", data=bytes([0x7C]) * BLOCK, timeout=5)
        except Exception:
            pass
        server.proc.wait(timeout=20)
        dl.close()

        server.start()
        # torn rewrite rolled back to the whole old block
        st, body = req(server.url("/api/images/img/blocks/12"))
        assert body == orig[12 * BLOCK:13 * BLOCK]
        st, body = req(server.url("/api/images/img/download"), timeout=20)
        assert st == 200
        assert body == b"\0" * (N * BLOCK) + orig[: M * BLOCK]
    finally:
        server.stop()


def test_large_image_backpressure_keeps_server_responsive(tmp_path):
    """A genuinely stalled client (tiny recv buffer) must not freeze others."""
    root = str(tmp_path / "data")
    server = Server(root)
    server.start()
    big_b = 1024                                # 4 MiB image
    big_n = 16
    big_m = big_b - big_n
    orig = pattern(big_b, seed=75)
    try:
        st, body = req(server.url(f"/api/images/big?tail_blocks={big_n}"),
                       method="PUT", data=orig, timeout=60)
        assert st == 201, body
        for _ in range(200):
            st, body = req(server.url("/api/images/big"))
            if json.loads(body)["complete"]:
                break
            req(server.url(f"/api/images/big/migrate/step?budget={big_b * BLOCK}"),
                method="POST")
        assert json.loads(body)["complete"]

        # Park a download with a 4 KiB receive window so the server's send side
        # fills and blocks; the export must not hold the image lock while that
        # happens.
        sock = socket.create_connection(("127.0.0.1", server.port), timeout=10)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        sock.sendall(b"GET /api/images/big/download HTTP/1.1\r\n"
                     b"Host: 127.0.0.1\r\nConnection: close\r\n\r\n")
        head = sock.recv(512)                   # read headers + a little body
        assert b"200" in head
        time.sleep(0.3)                         # let the send buffer fill

        started = time.time()
        new = bytes([0x9B]) * BLOCK
        st, body = req(server.url("/api/images/big/blocks/500"),
                       method="PUT", data=new, timeout=10)
        assert st == 200, body
        st, body = req(server.url("/api/images/big/blocks/500"), timeout=10)
        assert body == new
        assert time.time() - started < 10, "block I/O blocked behind download"
        sock.close()
    finally:
        server.stop()
