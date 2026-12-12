"""Concurrent downloads against an image that keeps being rewritten.

Requirements covered here:

* a paused/slow download must not block block read/rewrite (previously the
  export held the per-image lock across every ``yield``);
* several downloads may run at once, each exporting its own start-time view;
* cancelling one download leaves the others and all reads/writes working;
* a rewrite that was not confirmed before a forced stop is rolled back to a
  whole old block (never a torn block);
* auxiliary files stay under 64 KiB and per-download memory does not grow with
  image size.
"""

from __future__ import annotations

import os
import random
import threading
import time

import pytest
from fastapi.testclient import TestClient

from app import records
from app.engine import BLOCK, EngineError, Migrator
from app.main import create_app

B = 64
N = 8
M = B - N


def pattern(blocks: int, seed: int = 1) -> bytes:
    rng = random.Random(seed)
    return bytes(rng.getrandbits(8) for _ in range(blocks * BLOCK))


def expected_final(orig: bytes, n: int, m: int) -> bytes:
    return b"\0" * (n * BLOCK) + orig[: m * BLOCK]


def import_image(mig: Migrator, image_id: str, data: bytes, n: int, blocks: int):
    path = mig.begin_import(image_id)
    with open(path, "wb") as fh:
        fh.write(data)
    return mig.finish_import(image_id, blocks, n, len(data))


def drain(mig: Migrator, image_id: str, budget: int = 1 << 20) -> dict:
    for _ in range(10000):
        st = mig.migrate_step(image_id, budget=budget)
        if st["complete"]:
            return st
    raise AssertionError("migration did not finish")


@pytest.fixture()
def root(tmp_path):
    return str(tmp_path / "data")


@pytest.fixture()
def mig(root):
    return Migrator(root)


def completed(mig: Migrator, orig: bytes) -> None:
    import_image(mig, "img", orig, N, B)
    drain(mig, "img", budget=B * BLOCK)
    assert mig.status("img")["complete"]


# ---------------------------------------------------------------------------
# engine-level: snapshot isolation and non-blocking reads
# ---------------------------------------------------------------------------

def test_open_download_holds_no_lock_between_chunks(mig):
    orig = pattern(B, seed=11)
    completed(mig, orig)
    dl = mig.open_download("img")

    first = mig.download_chunk(dl, 1)
    assert first == [b"\0" * BLOCK]

    # The lock is free: a read and a rewrite in another thread must complete
    # promptly even though the download is only part-way through.
    done = threading.Event()
    err = []

    def writer():
        try:
            mig.write_block("img", 3, bytes([0x99]) * BLOCK)
            assert mig.read_block("img", 3) == bytes([0x99]) * BLOCK
            done.set()
        except BaseException as exc:            # pragma: no cover
            err.append(exc)

    t = threading.Thread(target=writer)
    t.start()
    t.join(timeout=10)
    assert done.is_set(), f"read/write blocked behind a paused download: {err}"
    assert not err

    mig.close_download(dl)


def test_download_sees_start_time_view_across_rewrite(mig):
    orig = pattern(B, seed=12)
    completed(mig, orig)
    dl = mig.open_download("img")
    # consume the leading zero blocks plus original blocks 0..4
    head = mig.download_chunk(dl, N + 5)
    assert b"".join(head) == b"\0" * (N * BLOCK) + orig[: 5 * BLOCK]

    # rewrite a block already streamed and one not yet streamed
    mig.write_block("img", 2, bytes([0xA2]) * BLOCK)     # already streamed
    mig.write_block("img", 20, bytes([0xB2]) * BLOCK)    # not yet streamed

    rest = b"".join(mig.download_chunk(dl, B))
    # block 2 keeps its start-time value even though slot 2+N was overwritten
    assert rest[: BLOCK] == orig[5 * BLOCK:6 * BLOCK]
    assert rest[15 * BLOCK:16 * BLOCK] == orig[20 * BLOCK:21 * BLOCK]
    # and the freshly opened download sees the new values
    fresh = b"".join(mig.stream("img"))
    assert fresh[N * BLOCK + 2 * BLOCK:N * BLOCK + 3 * BLOCK] == bytes([0xA2]) * BLOCK
    assert fresh[N * BLOCK + 20 * BLOCK:N * BLOCK + 21 * BLOCK] == bytes([0xB2]) * BLOCK
    mig.close_download(dl)


def test_two_downloads_have_independent_snapshots(mig):
    orig = pattern(B, seed=13)
    completed(mig, orig)
    older = mig.open_download("img")
    # older has exported only the zeros so far; a rewrite now must be hidden
    mig.download_chunk(older, N)
    mig.write_block("img", 7, bytes([0x77]) * BLOCK)
    newer = mig.open_download("img")           # starts after the rewrite
    mig.download_chunk(newer, N)

    older_bytes = b"".join(mig.download_chunk(older, B))   # data area only
    newer_bytes = b"".join(mig.download_chunk(newer, B))
    assert len(older_bytes) == len(newer_bytes) == M * BLOCK

    assert older_bytes[7 * BLOCK:8 * BLOCK] == orig[7 * BLOCK:8 * BLOCK]
    assert newer_bytes[7 * BLOCK:8 * BLOCK] == bytes([0x77]) * BLOCK
    # everything else identical
    assert older_bytes[: 7 * BLOCK] == newer_bytes[: 7 * BLOCK]
    mig.close_download(older)
    mig.close_download(newer)


def test_repeated_rewrites_keep_start_time_value(mig):
    """A download must export the value as of its start, not the first/last edit."""
    orig = pattern(B, seed=18)
    completed(mig, orig)
    dl = mig.open_download("img")
    mig.download_chunk(dl, N)
    b = 6
    # many rewrites of the same not-yet-streamed block
    for seed in range(10):
        mig.write_block("img", b, bytes([seed]) * BLOCK)
    out = b"".join(mig.download_chunk(dl, B))
    assert out[b * BLOCK:(b + 1) * BLOCK] == orig[b * BLOCK:(b + 1) * BLOCK]
    mig.close_download(dl)


def test_snapshot_memory_is_bounded_by_rewritten_blocks(mig):
    completed(mig, pattern(B, seed=14))
    dl = mig.open_download("img")
    mig.download_chunk(dl, N)
    # rewrite a fixed set of distinct blocks many times: only one snapshot per
    # distinct block is retained, regardless of how often it is rewritten.
    distinct = [10, 20, 30, 40]
    for _ in range(50):
        for b in distinct:
            mig.write_block("img", b, os.urandom(BLOCK))
    held = len(dl.saved)
    assert held <= len(distinct), held
    assert all(len(v) == BLOCK for v in dl.saved.values())
    mig.close_download(dl)
    assert dl.saved == {}


def test_cancel_one_download_leaves_others_working(mig):
    orig = pattern(B, seed=15)
    completed(mig, orig)
    keep = mig.open_download("img")
    drop = mig.open_download("img")
    assert mig.active_downloads("img") == 2
    mig.close_download(drop)
    assert mig.active_downloads("img") == 1
    # cancelled handle is inert
    with pytest.raises(EngineError):
        mig.download_chunk(drop, 1)
    mig.write_block("img", 1, bytes([0x31]) * BLOCK)
    assert mig.read_block("img", 1) == bytes([0x31]) * BLOCK
    out = b"".join(mig.download_chunk(keep, B))
    assert len(out) == B * BLOCK
    # the surviving download still has its start-time view of block 1
    assert out[N * BLOCK + BLOCK:N * BLOCK + 2 * BLOCK] == orig[BLOCK:2 * BLOCK]
    mig.close_download(keep)
    assert mig.active_downloads("img") == 0


def test_aux_budget_with_active_downloads(mig):
    completed(mig, pattern(B, seed=16))
    dl = mig.open_download("img")
    mig.download_chunk(dl, N)
    peak = mig.aux_bytes("img")
    for b in range(0, M, 3):
        mig.write_block("img", b, os.urandom(BLOCK))
        peak = max(peak, mig.aux_bytes("img"))
    # snapshots live in memory, not in auxiliary files
    assert peak <= 64 * 1024
    assert peak < 6 * 1024, peak
    mig.close_download(dl)


def test_crash_between_chunks_rolls_back_whole_block(root):
    """A torn rewrite while a download exists is still all-or-nothing."""
    m = Migrator(root)
    orig = pattern(B, seed=17)
    import_image(m, "img", orig, N, B)
    drain(m, "img", budget=B * BLOCK)
    dl = m.open_download("img")
    m.download_chunk(dl, N)
    target = 9
    with pytest.raises(Exception):
        m.write_block("img", target, bytes([0xEE]) * BLOCK,
                      fault_after_bytes=1500)
    # simulated restart
    m2 = Migrator(root)
    m2.recover_all()
    assert m2.read_block("img", target) == orig[target * BLOCK:(target + 1) * BLOCK]
    # download reopening after recovery exports the confirmed old value
    out = b"".join(m2.stream("img"))
    assert out[N * BLOCK + target * BLOCK:N * BLOCK + (target + 1) * BLOCK] == \
        orig[target * BLOCK:(target + 1) * BLOCK]


# ---------------------------------------------------------------------------
# HTTP-level: paused client, parallel downloads, cancellation
# ---------------------------------------------------------------------------

@pytest.fixture()
def client(root):
    app = create_app(root)
    with TestClient(app) as c:
        yield c


def upload(client, image_id: str, data: bytes, n: int):
    return client.put(f"/api/images/{image_id}",
                      params={"tail_blocks": n}, content=data)


def finish(client, image_id: str):
    for _ in range(200):
        st = client.get(f"/api/images/{image_id}").json()
        if st["complete"]:
            return st
        client.post(f"/api/images/{image_id}/migrate/step",
                    params={"budget": B * BLOCK})
    raise AssertionError("not complete")


def test_http_download_is_snapshot_and_nonblocking(client, root):
    orig = pattern(B, seed=21)
    assert upload(client, "webimg", orig, N).status_code == 201
    finish(client, "webimg")

    mig: Migrator = client.app.state.migrator
    # Open the export, stream only the leading zeros, then leave it parked —
    # exactly the state of a paused browser.  The lock must be free.
    dl = mig.open_download("webimg")
    mig.download_chunk(dl, N)

    started = time.time()
    new = bytes([0x42]) * BLOCK
    assert client.put("/api/images/webimg/blocks/5", content=new).status_code == 200
    assert client.get("/api/images/webimg/blocks/5").content == new
    assert time.time() - started < 5

    # The parked download still exports the pre-rewrite value for block 5.
    rest = b"".join(mig.download_chunk(dl, B))
    assert len(rest) == (B - N) * BLOCK
    assert rest[5 * BLOCK:6 * BLOCK] == orig[5 * BLOCK:6 * BLOCK]
    mig.close_download(dl)

    # A fresh full download sees the confirmed rewrite.
    body = client.get("/api/images/webimg/download").content
    assert body[N * BLOCK + 5 * BLOCK:N * BLOCK + 6 * BLOCK] == new


def test_http_parallel_downloads_are_equal_length_and_consistent(client):
    orig = pattern(B, seed=22)
    assert upload(client, "webimg", orig, N).status_code == 201
    finish(client, "webimg")
    mig: Migrator = client.app.state.migrator

    # Two downloads started at different times, with a rewrite in between.
    first = mig.open_download("webimg")
    mig.download_chunk(first, N)
    mig.write_block("webimg", 11, bytes([0x5C]) * BLOCK)
    second = mig.open_download("webimg")
    mig.download_chunk(second, N)

    a = b"".join(mig.download_chunk(first, B))
    b = b"".join(mig.download_chunk(second, B))
    assert len(a) == len(b) == M * BLOCK
    assert a[11 * BLOCK:12 * BLOCK] == orig[11 * BLOCK:12 * BLOCK]
    assert b[11 * BLOCK:12 * BLOCK] == bytes([0x5C]) * BLOCK
    mig.close_download(first)
    mig.close_download(second)


def test_http_cancel_does_not_disturb_other_downloads(client):
    orig = pattern(B, seed=23)
    assert upload(client, "webimg", orig, N).status_code == 201
    finish(client, "webimg")
    mig: Migrator = client.app.state.migrator

    keep = mig.open_download("webimg")
    drop = mig.open_download("webimg")
    mig.download_chunk(keep, N)
    mig.download_chunk(drop, N)
    mig.close_download(drop)                        # client hit "cancel"

    mig.write_block("webimg", 33, bytes([0x3D]) * BLOCK)
    out = b"".join(mig.download_chunk(keep, B))     # remaining data area
    assert len(out) == M * BLOCK
    assert out[33 * BLOCK:34 * BLOCK] == orig[33 * BLOCK:34 * BLOCK]
    assert client.get("/api/images/webimg/blocks/33").content == \
        bytes([0x3D]) * BLOCK
    mig.close_download(keep)


def test_http_download_shares_aux_budget_and_reports_downloads(client):
    assert upload(client, "webimg", pattern(B, seed=24), N).status_code == 201
    finish(client, "webimg")
    st = client.get("/api/images/webimg").json()
    assert st["downloads"] == 0
    assert st["aux_bytes"] <= 64 * 1024
