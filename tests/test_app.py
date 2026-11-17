"""Functional tests (TestClient): flow, resume, idempotency, conflict,
finalize verification, disk-failure injection, and restart recovery."""
import hashlib
import random
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import storage as storage_mod  # noqa: E402
from app.main import CHUNK_SIZE, create_app  # noqa: E402


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def make_client(tmp_path: Path) -> TestClient:
    return TestClient(create_app(tmp_path / "data"))


def make_task(client: TestClient, data: bytes, filename="pkg.bin", sha=None) -> str:
    r = client.post(
        "/api/tasks",
        json={"filename": filename, "size": len(data), "sha256": sha or sha256(data)},
    )
    assert r.status_code == 201, r.text
    return r.json()["task_id"]


def chunks_of(data: bytes):
    return [data[i : i + CHUNK_SIZE] for i in range(0, len(data), CHUNK_SIZE)]


def put(client, tid, idx, payload):
    return client.put(f"/api/tasks/{tid}/chunks/{idx}", content=payload)


def upload_all(client, tid, data):
    for i, c in enumerate(chunks_of(data)):
        r = put(client, tid, i, c)
        assert r.status_code == 200, (i, r.text)


DATA = random.Random(42).randbytes(2 * CHUNK_SIZE + 123)  # 3 chunks


def test_full_flow(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA, filename="diag.tar.gz")
    upload_all(c, tid, DATA)

    st = c.get(f"/api/tasks/{tid}").json()
    assert st["state"] == "uploading"
    assert st["received_count"] == 3
    assert st["missing_chunks"] == []

    r = c.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 200 and r.json()["state"] == "published"

    dl = c.get(f"/api/tasks/{tid}/download")
    assert dl.status_code == 200
    assert dl.content == DATA
    assert "diag.tar.gz" in dl.headers["content-disposition"]


def test_resume_and_status(tmp_path):
    c = make_client(tmp_path)
    data = random.Random(1).randbytes(3 * CHUNK_SIZE + 7)  # 4 chunks
    tid = make_task(c, data)
    put(c, tid, 0, chunks_of(data)[0])
    put(c, tid, 2, chunks_of(data)[2])

    st = c.get(f"/api/tasks/{tid}").json()
    assert st["received_chunks"] == [0, 2]
    assert st["missing_chunks"] == [1, 3]

    put(c, tid, 1, chunks_of(data)[1])
    put(c, tid, 3, chunks_of(data)[3])
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"
    assert c.get(f"/api/tasks/{tid}/download").content == data


def test_duplicate_same_content_is_idempotent(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    first = chunks_of(DATA)[0]
    r1 = put(c, tid, 0, first)
    r2 = put(c, tid, 0, first)
    assert r1.status_code == 200 and r1.json()["deduplicated"] is False
    assert r2.status_code == 200 and r2.json()["deduplicated"] is True
    st = c.get(f"/api/tasks/{tid}").json()
    assert st["received_chunks"] == [0]


def test_conflicting_content_rejected_original_kept(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    original = chunks_of(DATA)[0]
    assert put(c, tid, 0, original).status_code == 200

    evil = bytearray(original)
    evil[0] ^= 0xFF
    r = put(c, tid, 0, bytes(evil))
    assert r.status_code == 409

    upload_all(c, tid, DATA)  # chunk 0 dedup-hits the original
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"
    assert c.get(f"/api/tasks/{tid}/download").content == DATA


def test_wrong_chunk_size_and_index(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    assert put(c, tid, 0, b"too short").status_code == 400
    assert put(c, tid, 99, chunks_of(DATA)[0]).status_code == 400
    assert put(c, "0" * 32, 0, chunks_of(DATA)[0]).status_code == 404


def test_finalize_with_missing_chunks_then_complete(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    put(c, tid, 0, chunks_of(DATA)[0])

    r = c.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 409
    body = r.json()
    assert body["state"] == "uploading"
    assert body["missing_chunks"] == [1, 2]
    # 缺块可补传
    put(c, tid, 1, chunks_of(DATA)[1])
    put(c, tid, 2, chunks_of(DATA)[2])
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"


def test_digest_mismatch_rejects_publish(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA, sha=sha256(b"not the real content"))
    upload_all(c, tid, DATA)

    r = c.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 409
    assert r.json()["state"] == "failed"

    st = c.get(f"/api/tasks/{tid}").json()
    assert st["state"] == "failed"
    # 拒绝发布：published 目录不得留有成品
    assert not (tmp_path / "data" / "published" / tid).exists()
    assert list((tmp_path / "data" / "published").iterdir()) == []
    # 失败后：不可下载、不可再传、不可再提交
    assert c.get(f"/api/tasks/{tid}/download").status_code == 409
    assert put(c, tid, 0, chunks_of(DATA)[0]).status_code == 409
    assert c.post(f"/api/tasks/{tid}/finalize").status_code == 409


def test_published_task_is_immutable_and_finalize_idempotent(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    upload_all(c, tid, DATA)
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"

    assert put(c, tid, 0, chunks_of(DATA)[0]).status_code == 409
    r = c.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 200 and r.json()["state"] == "published"
    assert c.get(f"/api/tasks/{tid}/download").content == DATA


def test_disk_failure_on_chunk_upload_not_recorded(tmp_path, monkeypatch):
    c = make_client(tmp_path)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(storage_mod, "replace", boom)
    r = put(c, tid := make_task(c, DATA), 0, chunks_of(DATA)[0])
    assert r.status_code == 500
    st = c.get(f"/api/tasks/{tid}").json()
    assert st["received_chunks"] == []  # 未记入

    monkeypatch.undo()
    assert put(c, tid, 0, chunks_of(DATA)[0]).status_code == 200


def test_disk_failure_on_finalize_keeps_uploading(tmp_path, monkeypatch):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    upload_all(c, tid, DATA)

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr(storage_mod, "replace", boom)
    r = c.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 500
    assert c.get(f"/api/tasks/{tid}").json()["state"] == "uploading"
    assert not (tmp_path / "data" / "published" / tid).exists()  # 无残缺成品

    monkeypatch.undo()
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"
    assert c.get(f"/api/tasks/{tid}/download").content == DATA


def test_restart_resumes_and_published_survives(tmp_path):
    data = random.Random(9).randbytes(2 * CHUNK_SIZE + 5)
    c1 = make_client(tmp_path)
    tid = make_task(c1, data)
    put(c1, tid, 0, chunks_of(data)[0])

    # 进程重启：同一数据目录新建 app
    c2 = make_client(tmp_path)
    st = c2.get(f"/api/tasks/{tid}").json()
    assert st["received_chunks"] == [0]
    put(c2, tid, 1, chunks_of(data)[1])
    put(c2, tid, 2, chunks_of(data)[2])
    assert c2.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"

    c3 = make_client(tmp_path)
    assert c3.get(f"/api/tasks/{tid}/download").content == data


def test_empty_file(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, b"")
    st = c.get(f"/api/tasks/{tid}").json()
    assert st["total_chunks"] == 0
    assert c.post(f"/api/tasks/{tid}/finalize").json()["state"] == "published"
    assert c.get(f"/api/tasks/{tid}/download").content == b""


def test_validation(tmp_path):
    c = make_client(tmp_path)
    assert c.post("/api/tasks", json={
        "filename": "x", "size": 1, "sha256": "zz"}).status_code == 400
    assert c.post("/api/tasks", json={
        "filename": "x", "size": -1, "sha256": sha256(b"")}).status_code == 422
    assert c.get(f"/api/tasks/{'0'*32}").status_code == 404
    assert c.post(f"/api/tasks/{'0'*32}/finalize").status_code == 404
    assert c.get(f"/api/tasks/{'0'*32}/download").status_code == 404


def test_index_page_served(tmp_path):
    c = make_client(tmp_path)
    r = c.get("/")
    assert r.status_code == 200 and "断点续传" in r.text


# ---------------------------------------------------------------------------
# 已发布成品的损坏检测、存档自愈与无法交接
# ---------------------------------------------------------------------------
def _published_path(tmp_path, tid):
    return tmp_path / "data" / "published" / tid


def _publish(client, tid, data):
    upload_all(client, tid, data)
    r = client.post(f"/api/tasks/{tid}/finalize")
    assert r.status_code == 200 and r.json()["state"] == "published"


def test_download_verifies_registered_size_and_sha(tmp_path):
    # 完好成品：直接下载，字节与登记摘要一致
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)
    dl = c.get(f"/api/tasks/{tid}/download")
    assert dl.status_code == 200
    assert dl.content == DATA
    assert dl.headers["content-length"] == str(len(DATA))
    assert "accept-ranges" in dl.headers  # 续传能力保留


def test_corrupt_published_one_byte_is_self_healed(tmp_path):
    # 成品被改坏一个字节：下载触发分块核验+整包重建，恢复后返回正确字节
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)

    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[7] ^= 0x01  # 一个字节损坏，大小不变，SHA-256 已变
    pub.write_bytes(bytes(raw))

    dl = c.get(f"/api/tasks/{tid}/download")
    assert dl.status_code == 200, dl.text
    assert dl.content == DATA
    # 磁盘上的成品也已被恢复为登记摘要对应的内容
    assert pub.read_bytes() == DATA
    assert sha256(pub.read_bytes()) == sha256(DATA)
    # 任务状态与其他成品不受影响
    assert c.get(f"/api/tasks/{tid}").json()["state"] == "published"


def test_missing_published_file_is_rebuilt_from_chunks(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)
    pub = _published_path(tmp_path, tid)
    pub.unlink()  # 成品整体丢失，存档分块仍在

    dl = c.get(f"/api/tasks/{tid}/download")
    assert dl.status_code == 200
    assert dl.content == DATA
    assert pub.read_bytes() == DATA


def test_corrupt_chunk_blocks_handover_without_serving_bad_bytes(tmp_path):
    # 分块也损坏：网页/JSON 说明无法交接，响应体不含错误成品字节
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)

    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[7] ^= 0x01
    pub.write_bytes(bytes(raw))

    chunk = tmp_path / "data" / "chunks" / tid / "00000001.part"
    bad = bytearray(chunk.read_bytes())
    bad[0] ^= 0xFF
    chunk.write_bytes(bytes(bad))  # 存档分块同样损坏且未被任何请求改写

    # API 客户端：503 + 结构化原因，无错误字节
    r = c.get(f"/api/tasks/{tid}/download", headers={"accept": "application/json"})
    assert r.status_code == 503
    body = r.json()
    assert body["reason"] == "chunk_corrupted"
    assert body["registered_sha256"] == sha256(DATA)
    assert bytes(raw) not in r.content and DATA not in r.content

    # 浏览器导航：503 中文说明页
    page = c.get(f"/api/tasks/{tid}/download", headers={"accept": "text/html"})
    assert page.status_code == 503
    assert "无法交接" in page.text and "分块" in page.text
    assert bytes(raw) not in page.content

    # 任务与分块保留原状，仍可重试
    assert c.get(f"/api/tasks/{tid}").json()["state"] == "published"
    assert chunk.read_bytes() == bytes(bad)
    assert pub.read_bytes() == bytes(raw)  # 失败的恢复没有覆盖损坏成品之外的任何内容


def test_missing_chunk_blocks_handover(tmp_path):
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)
    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[0] ^= 0x01
    pub.write_bytes(bytes(raw))

    chunk = tmp_path / "data" / "chunks" / tid / "00000002.part"
    chunk.unlink()

    r = c.get(f"/api/tasks/{tid}/download", headers={"accept": "application/json"})
    assert r.status_code == 503
    assert r.json()["reason"] == "chunks_missing"
    # 其他任务与成品不受影响；损坏成品未被替换
    assert pub.read_bytes() == bytes(raw)


def test_recovery_disk_failure_keeps_everything_intact(tmp_path, monkeypatch):
    # 恢复写盘失败：返回 503，不产生半成品，任务和分块原样保留
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)
    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[3] ^= 0x01
    pub.write_bytes(bytes(raw))

    real_replace = storage_mod.replace

    def fail_heal(src, dst):
        if ".heal-" in str(src):
            raise OSError("disk full")
        return real_replace(src, dst)

    monkeypatch.setattr(storage_mod, "replace", fail_heal)
    r = c.get(f"/api/tasks/{tid}/download", headers={"accept": "application/json"})
    assert r.status_code == 503
    assert r.json()["reason"] == "disk_write_failed"
    monkeypatch.undo()

    # 损坏成品仍在原处（未被截断/覆盖），无残留临时文件
    assert pub.read_bytes() == bytes(raw)
    assert not list((tmp_path / "data" / "tmp").glob(".heal-*"))
    # 恢复写盘能力后，再次下载可正常自愈
    dl = c.get(f"/api/tasks/{tid}/download")
    assert dl.status_code == 200 and dl.content == DATA
    assert pub.read_bytes() == DATA


def test_range_requests_still_served_after_healing(tmp_path):
    # 续传：对自愈后的成品发 Range 请求
    c = make_client(tmp_path)
    tid = make_task(c, DATA)
    _publish(c, tid, DATA)
    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[1] ^= 0x01
    pub.write_bytes(bytes(raw))
    # 触发自愈
    assert c.get(f"/api/tasks/{tid}/download").status_code == 200

    rng = c.get(
        f"/api/tasks/{tid}/download",
        headers={"range": f"bytes=10-{len(DATA) - 1}"},
    )
    assert rng.status_code == 206
    assert rng.content == DATA[10:]
    assert rng.headers["content-range"].endswith(f"/{len(DATA)}")


def test_other_tasks_products_untouched_when_one_recovery_fails(tmp_path):
    c = make_client(tmp_path)
    other = random.Random(5).randbytes(CHUNK_SIZE + 5)
    tid_bad = make_task(c, DATA)
    tid_ok = make_task(c, other, filename="other.bin")
    _publish(c, tid_bad, DATA)
    _publish(c, tid_ok, other)

    pub_bad = _published_path(tmp_path, tid_bad)
    raw = bytearray(pub_bad.read_bytes())
    raw[0] ^= 0x01
    pub_bad.write_bytes(bytes(raw))
    (tmp_path / "data" / "chunks" / tid_bad / "00000000.part").unlink()

    assert c.get(
        f"/api/tasks/{tid_bad}/download",
        headers={"accept": "application/json"},
    ).status_code == 503
    # 另一个任务的成品照常可下载且内容正确
    dl = c.get(f"/api/tasks/{tid_ok}/download")
    assert dl.status_code == 200 and dl.content == other


def test_failed_recovery_never_overwrites_product_healed_by_other(tmp_path, monkeypatch):
    # 两个服务进程共享数据目录：进程 1 恢复写盘失败后，成品保持损坏原状；
    # 进程 2 随后恢复成功；一次失败的恢复绝不覆盖另一进程已修复的成品。
    c1 = make_client(tmp_path)  # 进程 1：注入 heal 写盘失败
    c2 = make_client(tmp_path)  # 进程 2：正常
    tid = make_task(c1, DATA)
    _publish(c1, tid, DATA)

    pub = _published_path(tmp_path, tid)
    raw = bytearray(pub.read_bytes())
    raw[9] ^= 0x01
    pub.write_bytes(bytes(raw))

    real_replace = storage_mod.replace

    def flaky(src, dst):
        if ".heal-" in str(src):
            raise OSError("simulated disk failure")
        return real_replace(src, dst)

    monkeypatch.setattr(storage_mod, "replace", flaky)
    r1 = c1.get(
        f"/api/tasks/{tid}/download", headers={"accept": "application/json"}
    )
    assert r1.status_code == 503
    assert r1.json()["reason"] == "disk_write_failed"
    # 失败恢复没有动损坏成品，也没留下临时文件
    assert pub.read_bytes() == bytes(raw)
    assert not list((tmp_path / "data" / "tmp").glob(".heal-*"))
    monkeypatch.undo()

    # 进程 2 恢复成功；进程 1 重试同样拿到已核验成品
    r2 = c2.get(f"/api/tasks/{tid}/download")
    r3 = c1.get(f"/api/tasks/{tid}/download")
    assert r2.status_code == 200 and r2.content == DATA
    assert r3.status_code == 200 and r3.content == DATA
    assert pub.read_bytes() == DATA
