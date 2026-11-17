"""Resumable chunked upload service for incident diagnostic packages.

Flow:
  1. POST /api/tasks            create a task with filename, size, sha256
  2. PUT  /api/tasks/{id}/chunks/{i}   upload 1 MiB chunks (idempotent)
  3. POST /api/tasks/{id}/finalize     verify chunks+size+sha256, then publish
  4. GET  /api/tasks/{id}/download     download the published package

Safety properties:
  * a chunk recorded in the DB and present on disk is immutable: re-uploading
    identical content is a no-op, different content is rejected with 409 and
    the original chunk is kept;
  * finalization is serialized per task across processes with an flock, the
    published file appears only via an atomic rename after full
    size+sha256 verification, so a crash or a disk error can never publish a
    partial file and two processes can never produce two different products;
  * every download re-verifies the product against the registered size and
    SHA-256 first. A damaged product is rebuilt from the archived chunks
    (each chunk and the rebuilt whole re-verified) and atomically restored;
    if chunks are missing/corrupt or the restore write fails, the request
    gets a 503 explanation and never a single unverified byte, while the
    task, its chunks and every other product stay untouched;
  * verification/recovery is flock-serialized per task across processes, so
    concurrent downloads of a damaged product all receive the same healed,
    fully verified file and one process's failed recovery can never
    overwrite another process's restored product. The response streams the
    pinned verified inode, so an atomic replacement mid-download cannot
    change the bytes a client receives;
  * all state lives in SQLite (WAL) and on disk, so restarts resume cleanly
    and already published packages stay downloadable.
"""
from __future__ import annotations

import fcntl
import hashlib
import html
import os
import re
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.background import BackgroundTask
from pydantic import BaseModel, Field

from . import storage as storage_mod
from .db import connect, init_db
from .storage import Storage

CHUNK_SIZE = 1024 * 1024  # 1 MiB
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
STATIC_DIR = Path(__file__).resolve().parent / "static"
READ_BUF = 1024 * 1024


class CorruptChunk(Exception):
    def __init__(self, index: int):
        super().__init__(f"chunk {index} corrupted on disk")
        self.index = index


class RecoveryError(Exception):
    """The published product cannot be handed over right now.

    Raised when the on-disk product fails verification and rebuilding it
    from the archived chunks is impossible (chunks missing/corrupt) or a
    disk write fails. Carries a machine-readable ``reason`` and a human
    explanation; the download path answers with HTTP 503 and never streams
    unverified bytes.
    """

    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


class CreateTask(BaseModel):
    filename: str = Field(min_length=1, max_length=255)
    size: int = Field(ge=0)
    sha256: str


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_filename(name: str) -> str:
    name = name.replace("\\", "/").split("/")[-1].strip().strip("\x00")
    return (name or "package.bin")[:200]


def _expected_chunk_size(task, index: int) -> int:
    if index < task["total_chunks"] - 1:
        return task["chunk_size"]
    return task["size"] - task["chunk_size"] * (task["total_chunks"] - 1)


def create_app(data_dir=None) -> FastAPI:
    data_dir = Path(data_dir or os.environ.get("DATA_DIR", "data")).resolve()
    storage = Storage(data_dir)
    storage.ensure_dirs()
    init_db(storage.db_path)
    storage.cleanup_stale_tmp()

    app = FastAPI(title="Incident Package Uploader")

    # ------------------------------------------------------------- helpers
    def get_task_or_404(conn, task_id: str):
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "task not found")
        return row

    def status_payload(conn, task) -> dict:
        rows = conn.execute(
            "SELECT chunk_index FROM chunks WHERE task_id = ? ORDER BY chunk_index",
            (task["id"],),
        ).fetchall()
        received = [r["chunk_index"] for r in rows]
        received_set = set(received)
        missing = [i for i in range(task["total_chunks"]) if i not in received_set]
        payload = {
            "task_id": task["id"],
            "filename": task["filename"],
            "size": task["size"],
            "sha256": task["sha256"],
            "chunk_size": task["chunk_size"],
            "total_chunks": task["total_chunks"],
            "received_count": len(received),
            "received_chunks": received,
            "missing_chunks": missing,
            "state": task["state"],
            "created_at": task["created_at"],
            "published_at": task["published_at"],
        }
        if task["state"] == "published":
            payload["download_url"] = f"/api/tasks/{task['id']}/download"
        return payload

    # ------------------------------------------------- integrity & recovery
    def verify_file(path: Path, expected_size: int, expected_sha: str) -> bool:
        """Streaming size + SHA-256 check of *path* against the task registry.

        Returns True only when the file exists, has exactly the registered
        size and its whole-content digest matches the registered SHA-256.
        Never raises for a missing/unreadable file: such a file simply fails
        verification so the caller can attempt recovery.
        """
        try:
            if path.stat().st_size != expected_size:
                return False
            digest = hashlib.sha256()
            total = 0
            with open(path, "rb") as f:
                while True:
                    buf = f.read(READ_BUF)
                    if not buf:
                        break
                    digest.update(buf)
                    total += len(buf)
            return total == expected_size and digest.hexdigest() == expected_sha
        except OSError:
            return False

    def rebuild_from_chunks(conn, task) -> None:
        """Rebuild the published product from its archived chunks.

        Every chunk is re-checked against its stored hash while streaming
        into a temp file; the rebuilt whole must also match the registered
        size and SHA-256. Only then is it atomically renamed over the
        published path (os.replace, so a failed write can never truncate or
        partially overwrite an existing product). Any failure raises
        RecoveryError and leaves the task, its chunks and other products
        untouched.
        """
        task_id = task["id"]
        rows = conn.execute(
            "SELECT chunk_index, sha256 FROM chunks WHERE task_id = ?",
            (task_id,),
        ).fetchall()
        hashes = {r["chunk_index"]: r["sha256"] for r in rows}

        missing = [
            i for i in range(task["total_chunks"])
            if i not in hashes or not storage.chunk_path(task_id, i).exists()
        ]
        if missing:
            raise RecoveryError(
                "chunks_missing",
                "存档分块缺失（索引 "
                f"{missing[:20]}{' …' if len(missing) > 20 else ''}），无法重建完整成品",
            )

        total = 0
        digest = hashlib.sha256()
        tmp = storage.tmp_dir / f".heal-{uuid.uuid4().hex}"
        try:
            with open(tmp, "wb") as out:
                for i in range(task["total_chunks"]):
                    chunk_hash = hashlib.sha256()
                    try:
                        chunk_file = open(storage.chunk_path(task_id, i), "rb")
                    except OSError as exc:
                        raise RecoveryError(
                            "chunks_missing",
                            f"存档分块 {i} 无法读取（{exc}），无法重建完整成品",
                        )
                    with chunk_file as f:
                        while True:
                            buf = f.read(READ_BUF)
                            if not buf:
                                break
                            out.write(buf)
                            digest.update(buf)
                            chunk_hash.update(buf)
                            total += len(buf)
                    if chunk_hash.hexdigest() != hashes[i]:
                        raise RecoveryError(
                            "chunk_corrupted",
                            f"存档分块 {i} 内容与登记哈希不符，无法重建完整成品",
                        )
                out.flush()
                os.fsync(out.fileno())
        except RecoveryError:
            storage_mod.unlink_quiet(tmp)
            raise
        except OSError as exc:
            storage_mod.unlink_quiet(tmp)
            raise RecoveryError("disk_write_failed", f"重建写盘失败：{exc}")

        if total != task["size"] or digest.hexdigest() != task["sha256"]:
            storage_mod.unlink_quiet(tmp)
            raise RecoveryError(
                "rebuilt_mismatch",
                "重建后的整包大小或 SHA-256 与任务登记不符，拒绝恢复下载",
            )

        published_path = storage.published_path(task_id)
        published_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            # Atomic publish: a failed replace never damages whatever
            # product (e.g. one healed by another process) is in place.
            storage_mod.replace(str(tmp), str(published_path))
            storage_mod.fsync_dir(published_path.parent)
        except OSError as exc:
            storage_mod.unlink_quiet(tmp)
            raise RecoveryError("disk_write_failed", f"恢复写盘失败：{exc}")

    def ensure_verified_product(conn, task) -> Path:
        """Return a path to a verified, handover-ready product.

        If the on-disk published file already matches the registered size
        and SHA-256 it is handed back directly. Otherwise it is rebuilt
        from the archived chunks (each chunk and the rebuilt whole are
        verified) and atomically restored. Raises RecoveryError when
        recovery is impossible or the restore write fails.
        """
        path = storage.published_path(task["id"])
        if verify_file(path, task["size"], task["sha256"]):
            return path
        rebuild_from_chunks(conn, task)
        if not verify_file(path, task["size"], task["sha256"]):
            raise RecoveryError(
                "verification_failed",
                "恢复后的成品仍未通过登记大小与 SHA-256 核验，拒绝交付",
            )
        return path

    def handover_unavailable_response(task, err: RecoveryError, request: Request):
        """503 explanation page for a product that cannot be handed over.

        Browser navigations receive an explanatory HTML page; API clients
        receive structured JSON. Neither variant contains any bytes of the
        (possibly corrupt) product.
        """
        detail = err.detail
        payload = {
            "state": "unavailable",
            "reason": err.reason,
            "detail": detail,
            "task_id": task["id"],
            "filename": task["filename"],
            "registered_size": task["size"],
            "registered_sha256": task["sha256"],
        }
        accept = request.headers.get("accept", "")
        if "text/html" in accept and "application/json" not in accept:
            page = (
                "<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
                "<title>无法交接 · 事故诊断包</title>"
                "<style>body{font-family:system-ui,'PingFang SC','Microsoft YaHei'"
                ",sans-serif;max-width:760px;margin:48px auto;padding:0 16px;line-height:1.6}"
                ".card{border:1px solid #c6282855;border-radius:10px;padding:20px}"
                "code{word-break:break-all}</style></head><body>"
                "<div class=\"card\"><h2>该事故诊断包当前无法交接</h2>"
                f"<p>{html.escape(detail)}</p>"
                "<p>服务端已核验成品的大小与 SHA-256，并尝试用存档分块重建；"
                "在分块补齐或磁盘恢复之前不会提供下载，也不会返回损坏的字节。</p>"
                f"<p class=\"mono\">任务：{html.escape(task['id'])}<br>"
                f"文件：{html.escape(task['filename'])}<br>"
                f"登记大小：{task['size']} 字节<br>"
                f"登记 SHA-256：<code>{html.escape(task['sha256'])}</code></p>"
                "<p>请联系值班工程师补传缺失/损坏的分块后重试。</p></div></body></html>"
            )
            return HTMLResponse(page, status_code=503)
        return JSONResponse(status_code=503, content=payload)

    # ------------------------------------------------------------- API
    @app.get("/api/health")
    def health():
        return {"ok": True}

    @app.post("/api/tasks", status_code=201)
    def create_task(body: CreateTask):
        sha = body.sha256.lower()
        if not SHA256_RE.match(sha):
            raise HTTPException(400, "sha256 must be 64 hex characters")
        total_chunks = (body.size + CHUNK_SIZE - 1) // CHUNK_SIZE
        task_id = uuid.uuid4().hex
        conn = connect(storage.db_path)
        try:
            conn.execute(
                "INSERT INTO tasks (id, filename, size, sha256, chunk_size,"
                " total_chunks, state, created_at) VALUES (?,?,?,?,?,?, 'uploading', ?)",
                (
                    task_id,
                    _sanitize_filename(body.filename),
                    body.size,
                    sha,
                    CHUNK_SIZE,
                    total_chunks,
                    _now_iso(),
                ),
            )
            task = get_task_or_404(conn, task_id)
            return JSONResponse(status_code=201, content=status_payload(conn, task))
        finally:
            conn.close()

    @app.get("/api/tasks")
    def list_tasks():
        conn = connect(storage.db_path)
        try:
            rows = conn.execute(
                "SELECT t.*, (SELECT COUNT(*) FROM chunks c WHERE c.task_id = t.id)"
                " AS received FROM tasks t ORDER BY created_at DESC"
            ).fetchall()
            return {
                "tasks": [
                    {
                        "task_id": r["id"],
                        "filename": r["filename"],
                        "size": r["size"],
                        "sha256": r["sha256"],
                        "total_chunks": r["total_chunks"],
                        "received_count": r["received"],
                        "state": r["state"],
                        "created_at": r["created_at"],
                        "published_at": r["published_at"],
                    }
                    for r in rows
                ]
            }
        finally:
            conn.close()

    @app.get("/api/tasks/{task_id}")
    def get_task(task_id: str):
        conn = connect(storage.db_path)
        try:
            return status_payload(conn, get_task_or_404(conn, task_id))
        finally:
            conn.close()

    @app.put("/api/tasks/{task_id}/chunks/{index}")
    async def put_chunk(task_id: str, index: int, request: Request):
        data = await request.body()
        conn = connect(storage.db_path)
        try:
            task = get_task_or_404(conn, task_id)
            if task["state"] != "uploading":
                raise HTTPException(
                    409, f"task is '{task['state']}'; not accepting chunks"
                )
            if not 0 <= index < task["total_chunks"]:
                raise HTTPException(400, "chunk index out of range")
            expected = _expected_chunk_size(task, index)
            if len(data) != expected:
                raise HTTPException(
                    400, f"chunk size mismatch: expected {expected}, got {len(data)}"
                )

            digest = hashlib.sha256(data).hexdigest()
            final_path = storage.chunk_path(task_id, index)
            final_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = storage_mod.write_temp(storage.tmp_dir, data)

            # Record first, then rename. The PRIMARY KEY serializes concurrent
            # uploads of the same chunk across processes: exactly one INSERT
            # wins, and only the winner's content reaches the final path.
            try:
                conn.execute(
                    "INSERT INTO chunks (task_id, chunk_index, sha256, size)"
                    " VALUES (?,?,?,?)",
                    (task_id, index, digest, len(data)),
                )
                inserted = True
            except sqlite3.IntegrityError:
                inserted = False

            if not inserted:
                row = conn.execute(
                    "SELECT sha256 FROM chunks WHERE task_id = ? AND chunk_index = ?",
                    (task_id, index),
                ).fetchone()
                if row["sha256"] != digest:
                    storage_mod.unlink_quiet(tmp)
                    raise HTTPException(
                        409,
                        "chunk already exists with different content;"
                        " original chunk kept",
                    )
                if not final_path.exists():
                    # Heal: row exists but a previous crash lost the file.
                    try:
                        storage_mod.replace(str(tmp), str(final_path))
                        storage_mod.fsync_dir(final_path.parent)
                    except OSError as exc:
                        storage_mod.unlink_quiet(tmp)
                        raise HTTPException(500, f"disk write failed: {exc}")
                else:
                    storage_mod.unlink_quiet(tmp)
                return {"status": "ok", "index": index, "deduplicated": True}

            try:
                storage_mod.replace(str(tmp), str(final_path))
                storage_mod.fsync_dir(final_path.parent)
            except OSError as exc:
                conn.execute(
                    "DELETE FROM chunks WHERE task_id = ? AND chunk_index = ?",
                    (task_id, index),
                )
                storage_mod.unlink_quiet(tmp)
                raise HTTPException(500, f"disk write failed: {exc}")
            return {"status": "ok", "index": index, "deduplicated": False}
        finally:
            conn.close()

    @app.post("/api/tasks/{task_id}/finalize")
    def finalize(task_id: str):
        # Serialize finalization of this task across all service processes.
        lock_file = open(storage.lock_path(task_id), "w")
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            conn = connect(storage.db_path)
            try:
                task = get_task_or_404(conn, task_id)
                if task["state"] == "published":
                    return {
                        "state": "published",
                        "download_url": f"/api/tasks/{task_id}/download",
                        "detail": "already published",
                    }
                if task["state"] == "failed":
                    raise HTTPException(
                        409,
                        "task previously failed digest verification;"
                        " please create a new task",
                    )

                rows = conn.execute(
                    "SELECT chunk_index, sha256 FROM chunks WHERE task_id = ?",
                    (task_id,),
                ).fetchall()
                hashes = {r["chunk_index"]: r["sha256"] for r in rows}

                missing = []
                for i in range(task["total_chunks"]):
                    if i not in hashes:
                        missing.append(i)
                    elif not storage.chunk_path(task_id, i).exists():
                        # DB row without file (crash between insert and
                        # rename): drop the row so the chunk can be re-sent.
                        conn.execute(
                            "DELETE FROM chunks WHERE task_id = ? AND chunk_index = ?",
                            (task_id, i),
                        )
                        missing.append(i)
                if missing:
                    return JSONResponse(
                        status_code=409,
                        content={
                            "state": "uploading",
                            "missing_chunks": missing,
                            "detail": "chunks missing; upload them and finalize again",
                        },
                    )

                # Assemble into a temp file; rename to the published path
                # only AFTER size+sha256 verification passes.
                total = 0
                digest = hashlib.sha256()
                tmp = storage.tmp_dir / f".pub-{uuid.uuid4().hex}"
                try:
                    with open(tmp, "wb") as out:
                        for i in range(task["total_chunks"]):
                            chunk_hash = hashlib.sha256()
                            with open(storage.chunk_path(task_id, i), "rb") as f:
                                while True:
                                    buf = f.read(READ_BUF)
                                    if not buf:
                                        break
                                    out.write(buf)
                                    digest.update(buf)
                                    chunk_hash.update(buf)
                                    total += len(buf)
                            if chunk_hash.hexdigest() != hashes[i]:
                                raise CorruptChunk(i)
                        out.flush()
                        os.fsync(out.fileno())
                except CorruptChunk as cc:
                    storage_mod.unlink_quiet(tmp)
                    conn.execute(
                        "DELETE FROM chunks WHERE task_id = ? AND chunk_index = ?",
                        (task_id, cc.index),
                    )
                    return JSONResponse(
                        status_code=409,
                        content={
                            "state": "uploading",
                            "missing_chunks": [cc.index],
                            "detail": "chunk corrupted on disk; please re-upload it",
                        },
                    )
                except OSError as exc:
                    storage_mod.unlink_quiet(tmp)
                    raise HTTPException(500, f"disk write failed: {exc}")

                actual = digest.hexdigest()
                if total != task["size"] or actual != task["sha256"]:
                    storage_mod.unlink_quiet(tmp)
                    conn.execute(
                        "UPDATE tasks SET state = 'failed' WHERE id = ?", (task_id,)
                    )
                    return JSONResponse(
                        status_code=409,
                        content={
                            "state": "failed",
                            "expected_sha256": task["sha256"],
                            "actual_sha256": actual,
                            "expected_size": task["size"],
                            "actual_size": total,
                            "detail": "size or sha256 mismatch; task rejected,"
                            " please create a new task",
                        },
                    )

                # Verification passed: atomically publish, then record state.
                published_path = storage.published_path(task_id)
                published_path.parent.mkdir(parents=True, exist_ok=True)
                try:
                    storage_mod.replace(str(tmp), str(published_path))
                    storage_mod.fsync_dir(published_path.parent)
                except OSError as exc:
                    storage_mod.unlink_quiet(tmp)
                    raise HTTPException(500, f"disk write failed: {exc}")

                conn.execute(
                    "UPDATE tasks SET state = 'published', published_at = ?"
                    " WHERE id = ?",
                    (_now_iso(), task_id),
                )
                return {
                    "state": "published",
                    "download_url": f"/api/tasks/{task_id}/download",
                }
            finally:
                conn.close()
        finally:
            lock_file.close()

    @app.get("/api/tasks/{task_id}/download")
    def download(task_id: str, request: Request):
        conn = connect(storage.db_path)
        try:
            task = get_task_or_404(conn, task_id)
            if task["state"] != "published":
                raise HTTPException(
                    409, f"task is '{task['state']}'; not downloadable"
                )

            # Serialize verification / recovery of this product across all
            # service processes. A healthy product takes only a streaming
            # verify pass; a damaged one is rebuilt by exactly one process
            # while concurrent downloaders wait and then see the healed
            # file. A failed recovery therefore never overwrites a product
            # another process has already restored.
            lock_file = open(storage.lock_path(task_id), "w")
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                try:
                    path = ensure_verified_product(conn, task)
                except RecoveryError as exc:
                    return handover_unavailable_response(task, exc, request)

                # Open the verified inode before releasing the lock. The
                # file is only ever replaced atomically (never modified in
                # place), so this descriptor keeps serving the exact bytes
                # that just passed verification even if a later recovery
                # swaps in a new inode.
                try:
                    fd = os.open(str(path), os.O_RDONLY)
                except OSError as exc:
                    err = RecoveryError(
                        "disk_read_failed", f"成品读取失败：{exc}"
                    )
                    return handover_unavailable_response(task, err, request)
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                lock_file.close()

            stat_result = os.fstat(fd)

            def _close_fd(_fd=fd):
                try:
                    os.close(_fd)
                except OSError:
                    pass

            try:
                # Serve the exact verified inode through the open
                # descriptor (Linux /proc), so a later atomic replacement
                # of the published path cannot change what this response
                # streams. Fall back to the path elsewhere; the product is
                # only ever replaced atomically there too.
                serve_path = f"/proc/self/fd/{fd}"
                if not os.path.exists(serve_path):
                    serve_path = str(path)
                    _close_fd()
                    fd = -1
                    background = None
                else:
                    background = BackgroundTask(_close_fd)
                return FileResponse(
                    serve_path,
                    stat_result=stat_result,
                    filename=task["filename"],
                    media_type="application/octet-stream",
                    background=background,
                )
            except Exception:
                if fd != -1:
                    _close_fd()
                raise
        finally:
            conn.close()

    @app.get("/", response_class=HTMLResponse)
    def index_page():
        return HTMLResponse(
            (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        )

    return app


app = create_app()
