"""门店停收 / 退役状态机。

状态（存于 store_intake）：
    open       正常收件
    stopping   停收已生效，等待停收时“已登记但尚未完成”的批次处理完
    retirable  这些批次全部成功，可退役
    retired    已确认退役

判定规则（与上传在同一把 BEGIN IMMEDIATE 锁内串行，先到先得）：
- 发起停收时快照门店当前 queued/processing 的批次为本次停收的成员；
- 上传若先完成批次登记，则会被停收看见并成为成员；停收若先生效，上传被拒；
- 等全部成员完成后，若存在“尚未被更晚成功批次覆盖”的失败批次，则恢复收件
  并列出失败批次；否则标记可退役；
- 停收后仍允许同一门店重传已受理过的同一文件（哈希幂等路径不经过 create_batch）。

停收/退役状态全部落库，进程重启后由 reconcile_* 继续推进。
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from .db import connect, now_text

OPEN = "open"
STOPPING = "stopping"
RETIRABLE = "retirable"
RETIRED = "retired"

STATUS_LABELS = {
    OPEN: "正常收件",
    STOPPING: "停收等待中",
    RETIRABLE: "可退役",
    RETIRED: "已退役",
}

STOP_WAITING = "waiting"
STOP_RETIRABLE = "retirable"
STOP_RESTORED = "restored"
STOP_RETIRED = "retired"

STOP_LABELS = {
    STOP_WAITING: "等待未完成批次",
    STOP_RETIRABLE: "可退役",
    STOP_RESTORED: "有失败批次，已恢复收件",
    STOP_RETIRED: "已退役",
}


class IntakeError(Exception):
    """停收/退役操作被拒绝。"""


class StoreIntakeClosedError(IntakeError):
    """门店已停收，拒绝登记新批次。"""

    kind = "intake_closed"

    def __init__(self, store_code: str, status: str):
        self.store_code = store_code
        self.status = status
        label = STATUS_LABELS.get(status, status)
        super().__init__(
            f"门店「{store_code}」当前为「{label}」，已停止受理新的分库文件；"
            "本店此前已受理的同一文件重传仍会回到原批次页。"
        )


def _status_of(con: sqlite3.Connection, store_code: str) -> str:
    row = con.execute(
        "SELECT status FROM store_intake WHERE store_code=?", (store_code,)
    ).fetchone()
    return str(row["status"]) if row is not None else OPEN


def _set_intake(con: sqlite3.Connection, store_code: str, status: str) -> None:
    con.execute(
        """INSERT INTO store_intake(store_code, status, updated_at) VALUES (?, ?, ?)
           ON CONFLICT(store_code) DO UPDATE SET
             status=excluded.status, updated_at=excluded.updated_at""",
        (store_code, status, now_text()),
    )


def store_status(db_path: str | Path, store_code: str) -> str:
    con = connect(db_path)
    try:
        return _status_of(con, store_code)
    finally:
        con.close()


def require_open_for_new_batch(con: sqlite3.Connection, store_code: str) -> None:
    """在批次登记事务内调用：门店非正常收件则抛出 StoreIntakeClosedError。"""
    status = _status_of(con, store_code)
    if status != OPEN:
        raise StoreIntakeClosedError(store_code, status)


def _deadlock_guard(con: sqlite3.Connection) -> None:
    try:
        con.execute("ROLLBACK")
    except sqlite3.Error:
        pass


# ---------------------------------------------------------------- 停收判定


def _pending_member_count(con: sqlite3.Connection, stop_id: int) -> int:
    return int(
        con.execute(
            """SELECT COUNT(*) c
               FROM intake_stop_batches sb
               JOIN merge_batches b ON b.id = sb.batch_id
               WHERE sb.stop_id=? AND b.status IN ('queued', 'processing')""",
            (stop_id,),
        ).fetchone()["c"]
    )


def unsuperseded_failures(con: sqlite3.Connection, store_code: str) -> list[sqlite3.Row]:
    """门店内尚未被更晚成功批次覆盖的失败批次。

    门店补交的新文件成功后，更早的失败批次视为已被补交覆盖，不再阻塞退役；
    若失败在最后一次成功之后，则必须恢复收件并列出。
    """
    return con.execute(
        """SELECT b.id, b.store_code, b.filename, b.status, b.error_kind, b.message,
                  b.created_at, b.finished_at
           FROM merge_batches b
           WHERE b.store_code=? AND b.status='failed'
             AND NOT EXISTS (
                 SELECT 1 FROM merge_batches s
                 WHERE s.store_code=b.store_code AND s.status='succeeded' AND s.id > b.id
             )
           ORDER BY b.id""",
        (store_code,),
    ).fetchall()


def _finalize_stop(con: sqlite3.Connection, stop_id: int) -> str:
    """在调用方的事务内推进一次停收：仍等待返回 waiting，否则落终态。

    停收一旦生效，不再有新批次登记，因此“成员未完成”是唯一的等待条件。
    成员全部完成后：存在未被更晚成功批次覆盖的失败 -> restored（恢复收件）；
    否则 -> retirable。
    """
    stop = con.execute("SELECT * FROM intake_stops WHERE id=?", (stop_id,)).fetchone()
    if stop is None or stop["status"] != STOP_WAITING:
        return str(stop["status"]) if stop is not None else "missing"

    pending = _pending_member_count(con, stop_id)
    if pending:
        return STOP_WAITING

    failures = unsuperseded_failures(con, stop["store_code"])
    if failures:
        con.execute(
            """UPDATE intake_stops
               SET status='restored', failed_count=?, finished_at=?
               WHERE id=?""",
            (len(failures), now_text(), stop_id),
        )
        _set_intake(con, stop["store_code"], OPEN)
        return STOP_RESTORED

    con.execute(
        "UPDATE intake_stops SET status='retirable', finished_at=? WHERE id=?",
        (now_text(), stop_id),
    )
    _set_intake(con, stop["store_code"], RETIRABLE)
    return STOP_RETIRABLE


def initiate_stop(db_path: str | Path, store_code: str) -> dict[str, Any]:
    """发起停收。与上传批次登记互斥（BEGIN IMMEDIATE），先提交者决定先后。"""
    store_code = store_code.strip()
    if not store_code:
        raise IntakeError("请填写门店编码。")

    con = connect(db_path, autocommit=True)
    try:
        con.execute("BEGIN IMMEDIATE")
        try:
            # 停收后本店不再有新批次登记，因此此刻的 pending 快照就是唯一等待集合；
            # 下面在同一事务里立即判定，若已无 pending 直接落到可退役/恢复收件。
            batch_count = con.execute(
                "SELECT COUNT(*) c FROM merge_batches WHERE store_code=?", (store_code,)
            ).fetchone()["c"]
            if batch_count == 0:
                raise IntakeError(f"门店「{store_code}」还没有任何合库批次，无法发起停收。")

            status = _status_of(con, store_code)
            if status != OPEN:
                raise IntakeError(
                    f"门店「{store_code}」当前为「{STATUS_LABELS.get(status, status)}」，"
                    "不能重复发起停收。"
                    + (" 请等待未完成批次处理完并退役。" if status == STOPPING else "")
                )

            cutoff = int(
                con.execute(
                    "SELECT COALESCE(MAX(id), 0) m FROM merge_batches WHERE store_code=?",
                    (store_code,),
                ).fetchone()["m"]
            )
            # 停收生效时已登记但尚未完成的批次：继续合库，其最终结果决定退役
            members = con.execute(
                """SELECT id FROM merge_batches
                   WHERE store_code=? AND id<=? AND status IN ('queued', 'processing')
                   ORDER BY id""",
                (store_code, cutoff),
            ).fetchall()

            cur = con.execute(
                """INSERT INTO intake_stops(
                       store_code, status, cutoff_batch_id, member_count, started_at)
                   VALUES (?, 'waiting', ?, ?, ?)""",
                (store_code, cutoff, len(members), now_text()),
            )
            stop_id = int(cur.lastrowid)
            for m in members:
                con.execute(
                    "INSERT INTO intake_stop_batches(stop_id, batch_id) VALUES (?, ?)",
                    (stop_id, int(m["id"])),
                )
            _set_intake(con, store_code, STOPPING)
            outcome = _finalize_stop(con, stop_id)
            con.execute("COMMIT")
        except Exception:
            _deadlock_guard(con)
            raise
    finally:
        con.close()
    detail = get_stop_detail(db_path, stop_id)
    return {"store_code": store_code, "outcome": outcome, **detail["stop"],
            "members": detail["members"], "failures": detail["failures"]}


def reconcile_batch(db_path: str | Path, batch_id: int) -> list[dict[str, Any]]:
    """某一批次到达终态后，推进把它作为成员的 waiting 停收。"""
    con = connect(db_path, autocommit=True)
    changed: list[dict[str, Any]] = []
    try:
        stop_ids = [
            int(r["stop_id"])
            for r in con.execute(
                """SELECT DISTINCT sb.stop_id
                   FROM intake_stop_batches sb
                   JOIN intake_stops s ON s.id = sb.stop_id
                   WHERE sb.batch_id=? AND s.status='waiting'""",
                (batch_id,),
            ).fetchall()
        ]
        if not stop_ids:
            return []
        con.execute("BEGIN IMMEDIATE")
        try:
            for stop_id in stop_ids:
                outcome = _finalize_stop(con, stop_id)
                if outcome != STOP_WAITING:
                    changed.append({"stop_id": stop_id, "outcome": outcome})
            con.execute("COMMIT")
        except Exception:
            _deadlock_guard(con)
            raise
    finally:
        con.close()
    return changed


def reconcile_all_stops(db_path: str | Path) -> None:
    """启动恢复：把已满足条件的 waiting 停收推进到 retirable/restored。"""
    con = connect(db_path, autocommit=True)
    try:
        stop_ids = [
            int(r["id"])
            for r in con.execute(
                "SELECT id FROM intake_stops WHERE status='waiting' ORDER BY id"
            ).fetchall()
        ]
        if not stop_ids:
            return
        con.execute("BEGIN IMMEDIATE")
        try:
            for stop_id in stop_ids:
                _finalize_stop(con, stop_id)
            con.execute("COMMIT")
        except Exception:
            _deadlock_guard(con)
            raise
    finally:
        con.close()


def retire_store(db_path: str | Path, store_code: str) -> None:
    """确认退役：只在停收判定为可退役时允许。"""
    con = connect(db_path, autocommit=True)
    try:
        con.execute("BEGIN IMMEDIATE")
        try:
            status = _status_of(con, store_code)
            if status != RETIRABLE:
                raise IntakeError(
                    f"门店「{store_code}」当前为「{STATUS_LABELS.get(status, status)}」，"
                    "尚未满足退役条件。"
                )
            stop = con.execute(
                """SELECT id FROM intake_stops
                   WHERE store_code=? AND status='retirable'
                   ORDER BY id DESC LIMIT 1""",
                (store_code,),
            ).fetchone()
            if stop is None:
                raise IntakeError(f"门店「{store_code}」没有可退役的停收记录。")
            now = now_text()
            con.execute(
                "UPDATE intake_stops SET status='retired', retired_at=? WHERE id=?",
                (now, int(stop["id"])),
            )
            _set_intake(con, store_code, RETIRED)
            con.execute("COMMIT")
        except Exception:
            _deadlock_guard(con)
            raise
    finally:
        con.close()


# ---------------------------------------------------------------- 查询（页面用）


def get_stop_detail(db_path: str | Path, stop_id: int) -> dict[str, Any]:
    con = connect(db_path)
    try:
        stop = con.execute("SELECT * FROM intake_stops WHERE id=?", (stop_id,)).fetchone()
        if stop is None:
            raise IntakeError(f"停收记录不存在: id={stop_id}")
        members = con.execute(
            """SELECT b.id, b.filename, b.status, b.total_orders, b.inserted_orders,
                      b.error_kind, b.message, b.created_at, b.finished_at
               FROM intake_stop_batches sb
               JOIN merge_batches b ON b.id = sb.batch_id
               WHERE sb.stop_id=?
               ORDER BY b.id""",
            (stop_id,),
        ).fetchall()
        failures = unsuperseded_failures(con, stop["store_code"]) if stop["status"] in (
            STOP_RESTORED,
            STOP_RETIRABLE,
        ) else []
        return {
            "stop": dict(stop),
            "members": [dict(m) for m in members],
            "failures": [dict(f) for f in failures],
        }
    finally:
        con.close()


def store_exists(db_path: str | Path, store_code: str) -> bool:
    con = connect(db_path)
    try:
        for table, col in (("stores", "store_code"), ("merge_batches", "store_code"),
                          ("store_intake", "store_code")):
            if con.execute(
                f"SELECT 1 FROM {table} WHERE {col}=? LIMIT 1", (store_code,)
            ).fetchone():
                return True
        return False
    finally:
        con.close()


def store_overview(db_path: str | Path, store_code: str) -> dict[str, Any]:
    con = connect(db_path)
    try:
        status = _status_of(con, store_code)
        latest = con.execute(
            "SELECT * FROM intake_stops WHERE store_code=? ORDER BY id DESC LIMIT 1",
            (store_code,),
        ).fetchone()
        batches = con.execute(
            """SELECT id, filename, status, total_orders, inserted_orders, renumbered,
                      error_kind, message, created_at, finished_at
               FROM merge_batches WHERE store_code=? ORDER BY id DESC""",
            (store_code,),
        ).fetchall()
        detail = None
        if latest is not None:
            detail = get_stop_detail(db_path, int(latest["id"]))
            detail.pop("store_code", None)
        return {
            "store_code": store_code,
            "status": status,
            "status_label": STATUS_LABELS.get(status, status),
            "latest_stop": dict(latest) if latest is not None else None,
            "latest_stop_label": STOP_LABELS.get(str(latest["status"]), "") if latest is not None else "",
            "batches": [dict(b) for b in batches],
            "detail": detail,
            "exists": bool(batches) or latest is not None,
        }
    finally:
        con.close()


def all_store_overviews(db_path: str | Path) -> list[dict[str, Any]]:
    con = connect(db_path)
    try:
        codes = [
            r["store_code"]
            for r in con.execute(
                """SELECT store_code FROM stores
                   UNION SELECT store_code FROM store_intake
                   UNION SELECT store_code FROM merge_batches
                   ORDER BY 1"""
            ).fetchall()
        ]
        names = {
            r["store_code"]: r["store_name"]
            for r in con.execute("SELECT store_code, store_name FROM stores").fetchall()
        }
    finally:
        con.close()
    out = []
    for code in codes:
        ov = store_overview(db_path, code)
        ov["store_name"] = names.get(code, "")
        out.append(ov)
    return out
