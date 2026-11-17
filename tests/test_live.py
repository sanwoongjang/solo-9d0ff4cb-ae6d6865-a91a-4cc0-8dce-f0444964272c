"""Live multi-process tests: two uvicorn processes share one data dir.

Covers: concurrent chunk uploads (incl. duplicate and conflicting content),
concurrent finalize from both processes, kill/restart mid-upload, and that
published packages remain downloadable after restarts.

Run:  .venv/bin/python -m pytest tests/test_live.py -v
"""
import hashlib
import os
import random
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
CHUNK = 1024 * 1024


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, data_dir: Path, log_dir: Path):
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        env = dict(os.environ, DATA_DIR=str(data_dir), PYTHONPATH=str(ROOT))
        self.log = open(log_dir / f"server-{self.port}.log", "wb")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(self.port)],
            env=env, cwd=str(ROOT), stdout=self.log, stderr=subprocess.STDOUT,
        )

    def wait_ready(self, timeout=30.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server on {self.port} exited early")
            try:
                if httpx.get(self.base + "/api/health", timeout=1).status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise TimeoutError(f"server on {self.port} not ready")

    def kill(self):
        self.proc.kill()
        self.proc.wait()
        self.log.close()

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)
        self.log.close()


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def create_task(client: httpx.Client, base: str, data: bytes) -> str:
    r = client.post(f"{base}/api/tasks", json={
        "filename": "diag.tar.gz", "size": len(data), "sha256": sha256(data)})
    assert r.status_code == 201, r.text
    return r.json()["task_id"]


def put_chunk(client: httpx.Client, base: str, tid: str, i: int, payload: bytes):
    return client.put(f"{base}/api/tasks/{tid}/chunks/{i}", content=payload)


def test_two_processes_concurrent_upload_and_finalize(tmp_path):
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(7).randbytes(5 * CHUNK + 999)  # 6 chunks
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]

        with httpx.Client(timeout=30) as client:
            tid = create_task(client, s1.base, data)

            # 两个进程并发上传：正常分块 + 同内容重复分块
            jobs = []
            for i, c in enumerate(chunks):
                jobs.append((s1.base if i % 2 == 0 else s2.base, i, c))
            # 同内容重传（打到另一个进程）
            for i in range(3):
                jobs.append((s2.base if i % 2 == 0 else s1.base, i, chunks[i]))

            def send(job):
                base, i, payload = job
                return put_chunk(client, base, tid, i, payload)

            with ThreadPoolExecutor(max_workers=9) as ex:
                results = list(ex.map(send, jobs))
            assert all(r.status_code == 200 for r in results), \
                [r.text for r in results]

            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            assert st["received_count"] == 6 and st["missing_chunks"] == []

            # 异内容重传：拒绝且保留原块
            evil = bytearray(chunks[0])
            evil[0] ^= 0xFF
            r = put_chunk(client, s2.base, tid, 0, bytes(evil))
            assert r.status_code == 409

            # 两个进程并发提交同一任务
            with ThreadPoolExecutor(max_workers=2) as ex:
                futs = [ex.submit(client.post, f"{b}/api/tasks/{tid}/finalize")
                        for b in (s1.base, s2.base)]
                finals = [f.result() for f in futs]
            assert all(r.status_code == 200 for r in finals), \
                [r.text for r in finals]
            assert all(r.json()["state"] == "published" for r in finals)

            # 两个进程下载到的成品一致且正确；磁盘上只有一份成品
            for base in (s1.base, s2.base):
                dl = client.get(f"{base}/api/tasks/{tid}/download")
                assert dl.status_code == 200 and dl.content == data
            published = list((data_dir / "published").iterdir())
            assert len(published) == 1
            assert published[0].read_bytes() == data
    finally:
        s1.stop()
        s2.stop()


def test_kill_restart_mid_upload_and_published_survives(tmp_path):
    data_dir = tmp_path / "data"
    data = random.Random(11).randbytes(3 * CHUNK + 1)  # 4 chunks
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]

    s1 = Server(data_dir, tmp_path)
    s1.wait_ready()
    with httpx.Client(timeout=30) as client:
        tid = create_task(client, s1.base, data)
        assert put_chunk(client, s1.base, tid, 0, chunks[0]).status_code == 200
        assert put_chunk(client, s1.base, tid, 1, chunks[1]).status_code == 200
    s1.kill()  # 模拟进程崩溃（kill -9）

    s2 = Server(data_dir, tmp_path)
    try:
        s2.wait_ready()
        with httpx.Client(timeout=30) as client:
            st = client.get(f"{s2.base}/api/tasks/{tid}").json()
            assert st["received_chunks"] == [0, 1]  # 已收分块保留
            assert put_chunk(client, s2.base, tid, 2, chunks[2]).status_code == 200
            assert put_chunk(client, s2.base, tid, 3, chunks[3]).status_code == 200
            r = client.post(f"{s2.base}/api/tasks/{tid}/finalize")
            assert r.status_code == 200 and r.json()["state"] == "published"
    finally:
        s2.kill()  # 发布后再崩溃

    s3 = Server(data_dir, tmp_path)
    try:
        s3.wait_ready()
        with httpx.Client(timeout=30) as client:
            dl = client.get(f"{s3.base}/api/tasks/{tid}/download")
            assert dl.status_code == 200 and dl.content == data  # 已发布仍可下载
    finally:
        s3.stop()


def test_concurrent_duplicate_same_chunk_across_processes(tmp_path):
    """Same chunk, same content, raced from two processes: all 200, one record."""
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(3).randbytes(CHUNK)
        with httpx.Client(timeout=30) as client:
            tid = create_task(client, s1.base, data)
            with ThreadPoolExecutor(max_workers=2) as ex:
                r1 = ex.submit(put_chunk, client, s1.base, tid, 0, data)
                r2 = ex.submit(put_chunk, client, s2.base, tid, 0, data)
                results = [r1.result(), r2.result()]
            assert all(r.status_code == 200 for r in results)
            st = client.get(f"{s1.base}/api/tasks/{tid}").json()
            assert st["received_chunks"] == [0]
            assert client.post(f"{s2.base}/api/tasks/{tid}/finalize").json()[
                "state"] == "published"
            assert client.get(f"{s1.base}/api/tasks/{tid}/download").content == data
    finally:
        s1.stop()
        s2.stop()


def _publish_live(client, base, data):
    tid = create_task(client, base, data)
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
    for i, piece in enumerate(chunks):
        r = put_chunk(client, base, tid, i, piece)
        assert r.status_code == 200, r.text
    r = client.post(f"{base}/api/tasks/{tid}/finalize")
    assert r.status_code == 200 and r.json()["state"] == "published"
    return tid


def test_corrupt_product_healed_under_concurrent_downloads(tmp_path):
    """Two processes see one corrupted published file; every concurrent
    download must return the verified complete content, and exactly one
    rebuilt product must remain on disk."""
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(17).randbytes(4 * CHUNK + 77)  # 5 chunks
        with httpx.Client(timeout=60) as client:
            tid = _publish_live(client, s1.base, data)

            pub = data_dir / "published" / tid
            raw = bytearray(pub.read_bytes())
            raw[123] ^= 0x01  # 成品被改坏一个字节
            pub.write_bytes(bytes(raw))

            def hit(base):
                return client.get(f"{base}/api/tasks/{tid}/download")

            with ThreadPoolExecutor(max_workers=8) as ex:
                futs = [
                    ex.submit(hit, s1.base if i % 2 == 0 else s2.base)
                    for i in range(8)
                ]
                responses = [f.result() for f in futs]

            assert all(r.status_code == 200 for r in responses), \
                [r.status_code for r in responses]
            assert all(r.content == data for r in responses)
            assert pub.read_bytes() == data
            # 磁盘上仍是唯一一份成品
            assert len(list((data_dir / "published").iterdir())) == 1
            assert not list((data_dir / "tmp").glob(".heal-*"))
    finally:
        s1.stop()
        s2.stop()


def test_failed_recovery_on_one_attempt_does_not_block_healing(tmp_path):
    """Corrupt product + corrupt archive chunk: both processes must answer
    503 with an explanation and never serve the bad bytes. After the chunk
    is restored (re-uploaded), a later download self-heals and succeeds."""
    data_dir = tmp_path / "data"
    s1, s2 = Server(data_dir, tmp_path), Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        s2.wait_ready()
        data = random.Random(19).randbytes(3 * CHUNK + 31)  # 4 chunks
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
        with httpx.Client(timeout=60) as client:
            tid = _publish_live(client, s1.base, data)

            pub = data_dir / "published" / tid
            raw = bytearray(pub.read_bytes())
            raw[5] ^= 0x01
            pub.write_bytes(bytes(raw))

            # 破坏一个存档分块
            bad_chunk = data_dir / "chunks" / tid / "00000002.part"
            bad = bytearray(bad_chunk.read_bytes())
            bad[0] ^= 0xFF
            bad_chunk.write_bytes(bytes(bad))

            def fail(base):
                return client.get(
                    f"{base}/api/tasks/{tid}/download",
                    headers={"accept": "application/json"},
                )

            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = [
                    ex.submit(fail, s1.base if i % 2 == 0 else s2.base)
                    for i in range(4)
                ]
                responses = [f.result() for f in futs]
            assert all(r.status_code == 503 for r in responses)
            assert all(r.json()["reason"] == "chunk_corrupted"
                       for r in responses)
            for r in responses:
                assert raw not in r.content and data not in r.content

            # 损坏成品与分块保持原状，任务仍是 published
            assert pub.read_bytes() == bytes(raw)
            assert bad_chunk.read_bytes() == bytes(bad)
            assert client.get(f"{s1.base}/api/tasks/{tid}").json()[
                "state"] == "published"

            # 无法直接重传已发布任务的分块（不可变）；这里模拟运维用
            # 正确字节直接修复存档分块后，下载路径应自愈成功。
            bad_chunk.write_bytes(chunks[2])

            def ok(base):
                return client.get(f"{base}/api/tasks/{tid}/download")

            with ThreadPoolExecutor(max_workers=4) as ex:
                futs = [
                    ex.submit(ok, s1.base if i % 2 == 0 else s2.base)
                    for i in range(4)
                ]
                healed = [f.result() for f in futs]
            assert all(r.status_code == 200 for r in healed)
            assert all(r.content == data for r in healed)
            assert pub.read_bytes() == data
    finally:
        s1.stop()
        s2.stop()


def test_in_flight_download_pins_verified_inode(tmp_path):
    """While a download is streaming, atomically replace the published path
    with a different inode: the response must still serve the exact bytes
    that passed verification before the response started."""
    data_dir = tmp_path / "data"
    s1 = Server(data_dir, tmp_path)
    try:
        s1.wait_ready()
        # 大文件让下载持续足够久，边下边换
        data = random.Random(23).randbytes(20 * CHUNK + 5)
        with httpx.Client(timeout=60) as client:
            tid = _publish_live(client, s1.base, data)
            pub = data_dir / "published" / tid

            got = bytearray()
            swapped = False
            with client.stream(
                "GET", f"{s1.base}/api/tasks/{tid}/download"
            ) as resp:
                assert resp.status_code == 200
                for piece in resp.iter_bytes(65536):
                    got.extend(piece)
                    if not swapped and len(got) > 2 * CHUNK:
                        fake = pub.with_name(".fake-swap")
                        fake.write_bytes(b"FAKE" * (len(data) // 4))
                        os.replace(fake, pub)  # 原子换 inode
                        swapped = True
            assert swapped
            assert bytes(got) == data
            assert sha256(bytes(got)) == sha256(data)
            # 路径此刻指向伪造 inode，但已完成的响应仍是核验过的原内容
            assert pub.read_bytes()[:4] == b"FAKE"
            # 下一次下载检测到伪造成品并自动自愈
            dl = client.get(f"{s1.base}/api/tasks/{tid}/download")
            assert dl.status_code == 200 and dl.content == data
            assert pub.read_bytes() == data
    finally:
        s1.stop()
