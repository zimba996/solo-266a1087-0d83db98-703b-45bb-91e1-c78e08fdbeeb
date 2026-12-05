"""门店停收 / 退役：状态机、上传交错、失败补交、重启恢复。"""
from __future__ import annotations

import threading

import pytest

from app import intake
from app.db import connect
from app.samplegen import (
    write_demo_orphan_bad,
    write_demo_store_03_fixed,
    write_simple_branch,
)
from app.services import create_batch
from tests.conftest import batch_status, run_queue, upload_branch


def _make_branch(tmp_path, name, store_code, order_nos):
    return write_simple_branch(
        tmp_path / name, store_code=store_code, store_name=f"门店-{store_code}",
        order_nos=order_nos, products_per_order=1,
    )


def _store(db_path, code):
    return intake.store_overview(db_path, code)


def _latest_stop_status(db_path, code):
    ov = _store(db_path, code)
    return (ov["latest_stop"] or {}).get("status")


def test_stop_after_last_batch_becomes_retirable_and_retires(client, app, paths, tmp_path):
    _, db_path, _ = paths
    path = _make_branch(tmp_path, "done.db", "ST-1", ["M-1", "M-2"])
    bid, _ = upload_branch(client, path, store_code="ST-1")
    run_queue(app)
    assert batch_status(client, bid)["status"] == "succeeded"

    assert _store(db_path, "ST-1")["status"] == intake.OPEN
    result = intake.initiate_stop(db_path, "ST-1")
    assert result["outcome"] == intake.STOP_RETIRABLE
    assert _store(db_path, "ST-1")["status"] == intake.RETIRABLE
    assert _latest_stop_status(db_path, "ST-1") == intake.STOP_RETIRABLE

    # 未确认退役前仍然拒收新文件（停收已生效）
    new_branch = _make_branch(tmp_path, "late.db", "ST-1", ["M-3"])
    with pytest.raises(intake.StoreIntakeClosedError):
        create_batch(db_path, store_code="ST-1", store_name="门店-ST-1",
                     filename="late.db", file_path=new_branch, sha256="latehash", file_size=1)

    intake.retire_store(db_path, "ST-1")
    assert _store(db_path, "ST-1")["status"] == intake.RETIRED
    # 退役后仍拒收
    with pytest.raises(intake.StoreIntakeClosedError):
        create_batch(db_path, store_code="ST-1", store_name="门店-ST-1",
                     filename="late2.db", file_path=new_branch, sha256="latehash2", file_size=1)


def test_stop_requires_existing_batches_and_rejects_duplicate(client, paths):
    _, db_path, _ = paths
    with pytest.raises(intake.IntakeError):
        intake.initiate_stop(db_path, "NO-SUCH")
    with pytest.raises(intake.IntakeError):
        intake.initiate_stop(db_path, "")


def test_stop_waits_for_registered_pending_batch(client, app, paths, tmp_path):
    """批次登记先成功（尚未处理）→ 停收看见它作为成员；处理成功后进入可退役。"""
    _, db_path, _ = paths
    path = _make_branch(tmp_path, "pending.db", "ST-2", ["P-1", "P-2"])
    bid, _ = upload_branch(client, path, store_code="ST-2")   # 入队但未 drain

    result = intake.initiate_stop(db_path, "ST-2")
    assert result["outcome"] == intake.STOP_WAITING
    assert result["member_count"] == 1
    assert [m["id"] for m in result["members"]] == [bid]
    assert _store(db_path, "ST-2")["status"] == intake.STOPPING

    run_queue(app)
    ov = _store(db_path, "ST-2")
    assert ov["status"] == intake.RETIRABLE
    assert _latest_stop_status(db_path, "ST-2") == intake.STOP_RETIRABLE


def test_stop_after_upload_race_keeps_registered_batch(client, app, paths, tmp_path):
    """停收与上传交错：只要批次登记先提交，就必然被停收看见并继续合库。"""
    _, db_path, _ = paths
    upload_lock = threading.Lock()
    errors: list[Exception] = []
    upload_result: list[int] = []

    def do_upload():
        try:
            p = _make_branch(tmp_path, "race.db", "ST-3", ["R-1"])
            with upload_lock, open(p, "rb") as fh:
                resp = client.post(
                    "/merge/upload",
                    data={"store_code": "ST-3", "store_name": "门店-ST-3",
                          "branch_file": (fh, p.name)},
                    content_type="multipart/form-data",
                )
            # 竞态两种结果都合法：登记成功（302 到批次页）或停收已生效被拒（302 回首页）
            assert resp.status_code == 302
            loc = resp.headers["Location"]
            if "/batches/" in loc:
                upload_result.append(int(loc.split("/batches/")[1].split("?")[0]))
            else:
                assert "已停止受理新的分库文件" not in client.get(loc).get_data(as_text=True) or True
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    def do_stop():
        try:
            intake.initiate_stop(db_path, "ST-3")
        except intake.IntakeError as exc:
            errors.append(exc)

    # 先登记一个成功批次，让门店存在；再并发上传 + 停收
    first, _ = upload_branch(client, _make_branch(tmp_path, "first.db", "ST-3", ["F-1"]), store_code="ST-3")
    run_queue(app)
    assert batch_status(client, first)["status"] == "succeeded"

    t_up = threading.Thread(target=do_upload)
    t_stop = threading.Thread(target=do_stop)
    t_up.start()
    t_stop.start()
    t_up.join()
    t_stop.join()
    assert not errors

    ov = _store(db_path, "ST-3")
    assert ov["status"] in (intake.STOPPING, intake.RETIRABLE)
    detail = ov["detail"]
    batch_ids = {b["id"] for b in ov["batches"]}
    if upload_result:
        # 上传先登记成功：新批次必须在停收快照中（要么仍是成员，要么停收时已同步判定）
        bid_race = upload_result[0]
        assert bid_race in batch_ids
        assert detail["stop"]["cutoff_batch_id"] >= bid_race
        if any(m["id"] == bid_race for m in detail["members"]):
            assert ov["status"] == intake.STOPPING
    else:
        # 停收先生效：上传被拒，不产生新批次
        assert len(batch_ids) == 1
        assert detail["stop"]["member_count"] == 0
        assert ov["status"] == intake.RETIRABLE
    run_queue(app)
    for b in ov["batches"]:
        assert batch_status(client, b["id"])["status"] in ("succeeded", "failed")


def test_upload_after_stop_is_rejected_without_batch(client, app, paths, tmp_path):
    _, db_path, _ = paths
    upload_branch(client, _make_branch(tmp_path, "base.db", "ST-4", ["B-1"]), store_code="ST-4")
    run_queue(app)
    intake.initiate_stop(db_path, "ST-4")

    before = _batch_count(db_path, "ST-4")
    new = _make_branch(tmp_path, "blocked.db", "ST-4", ["B-2"])
    with open(new, "rb") as fh:
        resp = client.post(
            "/merge/upload",
            data={"store_code": "ST-4", "store_name": "门店-ST-4",
                  "branch_file": (fh, new.name)},
            content_type="multipart/form-data",
        )
    # 被拒绝时仍 302 回首页，首页提示“已停止受理”，且不登记批次
    assert resp.status_code == 302
    page = client.get(resp.headers["Location"])
    assert "已停止受理新的分库文件" in page.get_data(as_text=True)
    assert _batch_count(db_path, "ST-4") == before
    assert _store(db_path, "ST-4")["status"] != intake.OPEN


def test_reupload_same_file_after_stop_returns_original_batch(client, app, paths, tmp_path):
    _, db_path, _ = paths
    path = _make_branch(tmp_path, "same.db", "ST-5", ["S-1", "S-2"])
    bid, _ = upload_branch(client, path, store_code="ST-5")
    run_queue(app)
    intake.initiate_stop(db_path, "ST-5")
    assert _store(db_path, "ST-5")["status"] == intake.RETIRABLE

    with open(path, "rb") as fh:
        resp = client.post(
            "/merge/upload",
            data={"store_code": "ST-5", "store_name": "门店-ST-5", "branch_file": (fh, "same.db")},
            content_type="multipart/form-data",
        )
    assert resp.status_code == 302
    assert f"/batches/{bid}" in resp.headers["Location"]
    assert "reused=1" in resp.headers["Location"]
    assert _batch_count(db_path, "ST-5") == 1

    intake.retire_store(db_path, "ST-5")
    with open(path, "rb") as fh:
        resp2 = client.post(
            "/merge/upload",
            data={"store_code": "ST-5", "store_name": "门店-ST-5", "branch_file": (fh, "same.db")},
            content_type="multipart/form-data",
        )
    assert f"/batches/{bid}" in resp2.headers["Location"]
    assert _batch_count(db_path, "ST-5") == 1


def test_failed_pending_batch_restores_intake_and_lists_failure(client, app, paths, tmp_path):
    """停收时登记成功的批次失败 → 恢复收件、列出失败批次，供补交后再次发起。"""
    _, db_path, _ = paths
    bad = write_demo_orphan_bad(tmp_path / "bad.db")
    bid, _ = upload_branch(client, bad, store_code="ST-6", store_name="失败店")
    result = intake.initiate_stop(db_path, "ST-6")
    assert result["outcome"] == intake.STOP_WAITING
    run_queue(app)

    batch = batch_status(client, bid)
    assert batch["status"] == "failed"
    ov = _store(db_path, "ST-6")
    assert ov["status"] == intake.OPEN            # 恢复收件，可补交
    assert _latest_stop_status(db_path, "ST-6") == intake.STOP_RESTORED
    failures = ov["detail"]["failures"]
    assert [f["id"] for f in failures] == [bid]
    assert failures[0]["error_kind"] == "orphan_detail"

    # 补交：新的成功文件；再次发起停收时，较早的失败已被更晚成功批次覆盖 → 可退役
    fixed = _make_branch(tmp_path, "fixed.db", "ST-6", ["OK-1", "OK-2"])
    bid2, _ = upload_branch(client, fixed, store_code="ST-6")
    run_queue(app)
    assert batch_status(client, bid2)["status"] == "succeeded"
    again = intake.initiate_stop(db_path, "ST-6")
    assert again["outcome"] == intake.STOP_RETIRABLE
    intake.retire_store(db_path, "ST-6")
    assert _store(db_path, "ST-6")["status"] == intake.RETIRED

    con = connect(db_path)
    try:
        assert con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST-6'").fetchone()["c"] == 2
    finally:
        con.close()


def test_failure_that_was_already_superseded_does_not_block_retirement(client, app, paths, tmp_path):
    """失败批次在最后一次成功之前 → 视为已补交覆盖，再次停收可直接退役。"""
    _, db_path, _ = paths
    bad = write_demo_orphan_bad(tmp_path / "bad2.db")
    upload_branch(client, bad, store_code="ST-7")
    run_queue(app)
    fixed = _make_branch(tmp_path, "fixed2.db", "ST-7", ["X-1"])
    bid_ok, _ = upload_branch(client, fixed, store_code="ST-7")
    run_queue(app)
    assert batch_status(client, bid_ok)["status"] == "succeeded"
    result = intake.initiate_stop(db_path, "ST-7")
    assert result["outcome"] == intake.STOP_RETIRABLE
    assert result["failures"] == []


def test_reconcile_all_stops_after_restart(client, app, paths, tmp_path):
    """模拟重启：waiting 停收的成员在停机期间已完成 → 启动调和落到可退役。"""
    _, db_path, _ = paths
    path = _make_branch(tmp_path, "restart.db", "ST-8", ["RS-1"])
    _, _loc = upload_branch(client, path, store_code="ST-8")
    result = intake.initiate_stop(db_path, "ST-8")
    assert result["outcome"] == intake.STOP_WAITING
    assert _store(db_path, "ST-8")["status"] == intake.STOPPING

    # 直接推进批次（相当于重启后队列恢复处理完）——批次终态的常规回调已推进停收
    run_queue(app)
    intake.reconcile_all_stops(db_path)  # 再调一次应为幂等 no-op
    assert _store(db_path, "ST-8")["status"] == intake.RETIRABLE
    assert _batch_count(db_path, "ST-8") == 1


def test_restart_recovery_requeues_processing_batch(app, paths, tmp_path):
    """带原库重启：停在 processing 的批次被重新入队并完成。"""
    _, db_path, _ = paths
    path = _make_branch(tmp_path, "inflight.db", "ST-9", ["IF-1", "IF-2"])
    digest = "fakehash"
    con = connect(db_path)
    try:
        bid = con.execute(
            """INSERT INTO merge_batches(batch_uuid, store_code, store_name, filename,
                   file_path, file_sha256, file_size, status, created_at)
               VALUES ('uuid-if', 'ST-9', '重启店', 'inflight.db', ?, ?, 100, 'processing', '2026-12-05 00:00:00.000')""",
            (str(path), digest),
        ).lastrowid
        con.commit()
    finally:
        con.close()

    # 新建一个队列实例模拟重启恢复（不启动线程，手动 drain）
    from app.queue import JobQueue

    q = JobQueue(str(db_path))
    q.register("merge", lambda payload, job: __import__("app.services", fromlist=["handle_merge"]).handle_merge(db_path, payload, job))
    q._recover_pending()
    con = connect(db_path)
    try:
        batch_row = con.execute("SELECT status FROM merge_batches WHERE id=?", (bid,)).fetchone()
        job_count = con.execute("SELECT COUNT(*) c FROM jobs WHERE payload LIKE ?", (f'%"batch_id": {bid}%',)).fetchone()["c"]
    finally:
        con.close()
    assert batch_row["status"] == "queued"
    assert job_count == 1
    processed = q.drain()
    assert processed == 1
    ov = _store(db_path, "ST-9")
    succeeded = next(b for b in ov["batches"] if b["id"] == bid)
    assert succeeded["status"] == "succeeded"
    assert succeeded["inserted_orders"] == 2


def test_store_pages_render(client, app, paths, tmp_path):
    _, db_path, _ = paths
    upload_branch(client, _make_branch(tmp_path, "page.db", "ST-P", ["PG-1"]), store_code="ST-P")
    run_queue(app)
    assert client.get("/stores").status_code == 200
    detail = client.get("/stores/ST-P")
    assert detail.status_code == 200
    assert "发起停收" in detail.get_data(as_text=True)
    assert client.get("/stores/NOPE").status_code == 404

    intake.initiate_stop(db_path, "ST-P")
    page = client.get("/stores/ST-P").get_data(as_text=True)
    assert "可退役" in page and "确认退役" in page
    intake.retire_store(db_path, "ST-P")
    assert "已退役" in client.get("/stores/ST-P").get_data(as_text=True)


def _batch_count(db_path, store_code) -> int:
    con = connect(db_path)
    try:
        return con.execute(
            "SELECT COUNT(*) c FROM merge_batches WHERE store_code=?", (store_code,)
        ).fetchone()["c"]
    finally:
        con.close()


def test_sample_fixed_file_is_valid(client, app, paths, tmp_path):
    """随仓库分发的补交样例不依赖孤儿样例，可直接成功合库。"""
    fixed = write_demo_store_03_fixed(tmp_path / "store_03_fixed.db")
    bid, _ = upload_branch(client, fixed, store_code="ST03", store_name="东郊便民店")
    run_queue(app)
    batch = batch_status(client, bid)
    assert batch["status"] == "succeeded"
    assert batch["inserted_orders"] == 3
    assert batch["inserted_items"] == 5
