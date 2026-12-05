"""轻量持久化任务队列。

- 提交即写 jobs 表（queued）并放入进程内 queue.Queue；
- 单个 worker 线程按 FIFO 串行执行 merge / create_order，与合库写事务天然互斥；
- 记录 enqueued/started/finished 毫秒时间戳，页面据此显示“实际等待时长”；
- 进程重启时把残留 running 重置为 queued 并恢复队列；停在 processing 的合库批次
  也重新入队（合库/开单均为事务性写入，重跑安全）。

自测时可关闭后台线程，由测试调用 drain()/process(uuid) 同步执行。
"""
from __future__ import annotations

import json
import logging
import queue
import sqlite3
import threading
import uuid
from collections.abc import Callable
from typing import Any

from .db import connect, now_ms, now_text

log = logging.getLogger("store_merge.queue")

Handler = Callable[[dict[str, Any], sqlite3.Row | None], dict[str, Any]]


class JobQueue:
    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        self._q: queue.Queue[str | None] = queue.Queue()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._handlers: dict[str, Handler] = {}

    def register(self, kind: str, handler: Handler) -> None:
        self._handlers[kind] = handler

    # ------------------------------------------------------------ 生命周期
    def start(self) -> None:
        self._recover_pending()
        self._thread = threading.Thread(target=self._worker_loop, name="job-worker", daemon=True)
        self._thread.start()
        log.info("job worker started")

    def stop(self) -> None:
        self._stop.set()
        self._q.put(None)  # 唤醒可能阻塞在 get(timeout) 的 worker
        if self._thread is not None:
            self._thread.join(timeout=5)

    def is_worker_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def _recover_pending(self) -> None:
        """重启恢复：残留 running 任务回到 queued；停在 processing 的合库批次重新入队。

        合库事务要么整体提交、要么整体回滚，批次停在 processing 说明进程在事务中被
        终止；重新交给 worker 执行即可。execute 幂等由批次终态检查保证。
        """
        con = connect(self.db_path)
        try:
            con.execute("UPDATE jobs SET status='queued' WHERE status='running'")
            # 有批次停在 processing：其任务（若已失败/不存在）都需要重新调度
            for row in con.execute(
                """SELECT b.id, b.job_id FROM merge_batches b
                   WHERE b.status='processing'"""
            ).fetchall():
                if row["job_id"] is not None:
                    con.execute(
                        "UPDATE jobs SET status='queued', started_at=NULL, started_ms=0, "
                        "finished_at=NULL, finished_ms=0 WHERE id=? AND status IN ('failed','running')",
                        (row["job_id"],),
                    )
                else:
                    job_uuid = uuid.uuid4().hex
                    cur = con.execute(
                        """INSERT INTO jobs(job_uuid, kind, status, payload, enqueued_at, enqueued_ms)
                           VALUES (?, 'merge', 'queued', ?, ?, ?)""",
                        (job_uuid, json.dumps({"batch_id": int(row["id"])}, ensure_ascii=False),
                         now_text(), now_ms()),
                    )
                    con.execute(
                        "UPDATE merge_batches SET job_id=? WHERE id=?",
                        (int(cur.lastrowid), int(row["id"])),
                    )
                con.execute("UPDATE merge_batches SET status='queued' WHERE id=?", (int(row["id"]),))
            # 批次仍为 queued 但任务已 failed（处理前异常退出）：重启后重新调度；
            # 已达终态的批次不会进入这里，因此不会重复迁入。
            for row in con.execute(
                """SELECT b.job_id FROM merge_batches b
                   JOIN jobs j ON j.id = b.job_id
                   WHERE b.status='queued' AND j.status='failed'"""
            ).fetchall():
                con.execute(
                    "UPDATE jobs SET status='queued', error='', started_at=NULL, started_ms=0, "
                    "finished_at=NULL, finished_ms=0 WHERE id=?",
                    (int(row["job_id"]),),
                )
            con.commit()
            rows = con.execute(
                "SELECT job_uuid FROM jobs WHERE status='queued' ORDER BY id"
            ).fetchall()
        finally:
            con.close()
        for row in rows:
            self._q.put(row["job_uuid"])
        # 同一任务可能既在 jobs 表里也残留在进程内队列；process() 的原子领取保证只执行一次。
        if rows:
            log.info("recovered %d queued jobs", len(rows))

    # ------------------------------------------------------------ 提交
    def wake(self) -> None:
        """事务内已写好 jobs 行后，通知 worker 重新装载 queued 任务。

        生产进程里 worker 线程监听队列；测试夹具可能不启动线程，此时入队无副作用。
        """
        if self._thread is not None and self._thread.is_alive():
            self._q.put(None)

    def enqueue(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        job_uuid = uuid.uuid4().hex
        con = connect(self.db_path)
        try:
            cur = con.execute(
                """INSERT INTO jobs(
                       job_uuid, kind, status, payload, enqueued_at, enqueued_ms)
                   VALUES (?, ?, 'queued', ?, ?, ?)""",
                (job_uuid, kind, json.dumps(payload, ensure_ascii=False), now_text(), now_ms()),
            )
            con.commit()
            job_id = int(cur.lastrowid)
        finally:
            con.close()
        self._q.put(job_uuid)
        return {"id": job_id, "job_uuid": job_uuid}

    # ------------------------------------------------------------ 执行
    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                item = self._q.get(timeout=0.5)
            except queue.Empty:
                # 兜底推进等待中的停收：合库批次终态与停收登记可能恰好交错，
                # 终态回调先于停收事务提交时错过一次，这里周期性补判（查询很轻）。
                try:
                    from .intake import reconcile_all_stops

                    reconcile_all_stops(self.db_path)
                except Exception:
                    log.exception("intake reconcile sweep failed")
                continue
            if item is None:
                # stop() 的唤醒信号，或 wake() 要求重新装载事务内写入的任务
                if self._stop.is_set():
                    break
                self._load_queued()
                continue
            try:
                self.process(item)
            except Exception:
                log.exception("unexpected error processing job %s", item)

    def _load_queued(self) -> int:
        """把 jobs 表中 queued 的任务装载进进程内队列（去重由 process 的原子领取保证）。"""
        con = connect(self.db_path)
        try:
            rows = con.execute(
                "SELECT job_uuid FROM jobs WHERE status='queued' ORDER BY id"
            ).fetchall()
        finally:
            con.close()
        for row in rows:
            self._q.put(row["job_uuid"])
        return len(rows)

    def drain(self) -> int:
        """同步处理当前所有排队任务（测试用），返回处理数量。

        以 jobs 表为准，因此调用方即使在事务内直接写了任务行（合库批次登记）
        也能被 drain 处理，不依赖进程内队列是否收到唤醒。
        """
        count = 0
        while True:
            con = connect(self.db_path)
            try:
                row = con.execute(
                    "SELECT job_uuid FROM jobs WHERE status='queued' ORDER BY id LIMIT 1"
                ).fetchone()
            finally:
                con.close()
            if row is None:
                break
            self.process(row["job_uuid"])
            count += 1
        # 清掉与数据库重复的进程内条目（process 对终态/非 queued 任务会直接返回）
        while True:
            try:
                self._q.get_nowait()
            except queue.Empty:
                break
        return count

    def process(self, job_uuid: str) -> None:
        con = connect(self.db_path)
        claimed = False
        try:
            job = con.execute("SELECT * FROM jobs WHERE job_uuid=?", (job_uuid,)).fetchone()
            if job is None or job["status"] in ("succeeded", "failed"):
                return
            started_text = now_text()
            started_ms = now_ms()
            queue_wait_ms = max(0, started_ms - int(job["enqueued_ms"] or started_ms))
            # 原子领取：只有仍为 queued 的任务能被置为 running，避免多执行者重复处理
            cur = con.execute(
                "UPDATE jobs SET status='running', started_at=?, started_ms=?, queue_wait_ms=? "
                "WHERE id=? AND status='queued'",
                (started_text, started_ms, queue_wait_ms, job["id"]),
            )
            con.commit()
            claimed = cur.rowcount > 0
        finally:
            con.close()
        if not claimed:
            return

        payload = json.loads(job["payload"] or "{}")
        handler = self._handlers.get(job["kind"])
        if handler is None:
            self._finish_failed(job, f"未知任务类型: {job['kind']}", started_ms)
            return

        try:
            result = handler(payload, job) or {}
            self._finish_succeeded(job, result, started_ms)
        except Exception as exc:
            log.exception("job %s (%s) failed", job_uuid, job["kind"])
            self._finish_failed(job, f"{type(exc).__name__}: {exc}", started_ms)

    def _finish_succeeded(self, job: sqlite3.Row, result: dict[str, Any], started_ms: int) -> None:
        finished_ms = now_ms()
        con = connect(self.db_path)
        try:
            con.execute(
                """UPDATE jobs
                   SET status='succeeded', result=?, finished_at=?, finished_ms=?,
                       process_ms=?, total_wait_ms=?
                   WHERE id=?""",
                (
                    json.dumps(result, ensure_ascii=False),
                    now_text(),
                    finished_ms,
                    max(0, finished_ms - started_ms),
                    max(0, finished_ms - int(job["enqueued_ms"])),
                    job["id"],
                ),
            )
            con.commit()
        finally:
            con.close()

    def _finish_failed(self, job: sqlite3.Row, error: str, started_ms: int) -> None:
        finished_ms = now_ms()
        con = connect(self.db_path)
        try:
            con.execute(
                """UPDATE jobs
                   SET status='failed', error=?, finished_at=?, finished_ms=?,
                       process_ms=?, total_wait_ms=?
                   WHERE id=?""",
                (
                    error[:2000],
                    now_text(),
                    finished_ms,
                    max(0, finished_ms - started_ms),
                    max(0, finished_ms - int(job["enqueued_ms"])),
                    job["id"],
                ),
            )
            con.commit()
        finally:
            con.close()


def get_job(db_path: str, job_uuid: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute("SELECT * FROM jobs WHERE job_uuid=?", (job_uuid,)).fetchone()
    finally:
        con.close()
