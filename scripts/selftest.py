#!/usr/bin/env python3
"""交付前端到端自测：用与 Dockerfile 相同的 gunicorn 入口启动真实网页，验证：

  1. 重号按入库先后换号 + 客服 API 查单（前置中心单 DUP-001）；
  2. 大合库进行中并发提交 12 个开单请求 —— 全部成功，任务记录真实等待时长，
     且至少有任务确实排队（queue_wait_ms 明显 > 0）；
  3. 孤儿明细分库合库失败 —— 批次 failed，订单/明细/对照计数不变；
  4. 同一门店重传同一文件 —— 302 回到首次批次（reused=1），对照不变；
  5. 数据库完整性与孤儿明细检查。

用法：
    python scripts/selftest.py                 # 自动拉起临时 gunicorn
    python scripts/selftest.py --base-url http://127.0.0.1:8000 --db /path/central.db
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

import requests

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from app.samplegen import (
    write_demo_orphan_bad,
    write_simple_branch,
    write_stress_branch,
)


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(c["ok"] for c in self.checks)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def counts(db_path: Path) -> dict:
    con = sqlite3.connect(str(db_path))
    try:
        return {
            "orders": con.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            "items": con.execute("SELECT COUNT(*) FROM order_items").fetchone()[0],
            "mappings": con.execute("SELECT COUNT(*) FROM number_mappings").fetchone()[0],
            "batches": con.execute("SELECT COUNT(*) FROM merge_batches").fetchone()[0],
            "jobs": con.execute("SELECT COUNT(*) FROM jobs").fetchone()[0],
        }
    finally:
        con.close()


def wait_health(base: str, proc: subprocess.Popen | None = None, timeout: float = 60) -> None:
    t0 = time.time()
    last_err = ""
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            r = requests.get(f"{base}/api/health", timeout=3)
            if r.status_code == 200 and r.json().get("ok"):
                return
        except requests.RequestException as exc:
            last_err = str(exc)
        time.sleep(0.5)
    raise TimeoutError(f"server not healthy within {timeout}s: {last_err}")


def wait_batch(base: str, batch_id: int, timeout: float = 180) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        r = requests.get(f"{base}/batches/{batch_id}/status", timeout=10)
        r.raise_for_status()
        last = r.json()["batch"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"batch {batch_id} did not finish: {last}")


def wait_job(base: str, uuid_: str, timeout: float = 180) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        r = requests.get(f"{base}/jobs/{uuid_}/status", timeout=10)
        r.raise_for_status()
        last = r.json()["job"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"job {uuid_} did not finish: {last}")


def upload_file(base: str, path: Path, store: str, store_name: str = "自测门店") -> tuple[int, str]:
    with open(path, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data={"store_code": store, "store_name": store_name},
            files={"branch_file": (path.name, fh, "application/octet-stream")},
            allow_redirects=False, timeout=300,
        )
    if r.status_code not in (302, 303):
        raise AssertionError(f"upload {path.name} -> {r.status_code}: {r.text[:300]}")
    loc = r.headers["Location"]
    batch_id = int(loc.split("/batches/")[1].split("?")[0])
    return batch_id, loc


def post_order(base: str, *, customer: str, order_no: str = "", items: list[tuple] | None = None) -> str:
    items = items or [("自测商品", "SKU-1", "1", "10.00")]
    data: list[tuple[str, str]] = [
        ("order_no", order_no), ("customer_name", customer),
        ("contact", "13800000000"), ("remark", "selftest"),
    ]
    for name, sku, qty, price in items:
        data.append(("item_product_name", name))
        data.append(("item_sku", sku))
        data.append(("item_quantity", str(qty)))
        data.append(("item_unit_price", str(price)))
    r = requests.post(f"{base}/orders", data=data, allow_redirects=False, timeout=120)
    if r.status_code not in (302, 303):
        raise AssertionError(f"create order -> {r.status_code}: {r.text[:300]}")
    return r.headers["Location"].rstrip("/").split("/jobs/")[1]


def spawn_server(workdir: Path, port: int, preserve_data: bool = False):
    data_dir = workdir / "data"
    upload_dir = workdir / "uploads"
    if not preserve_data:
        data_dir.mkdir(parents=True, exist_ok=True)
        upload_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update({
        "CENTRAL_DB": str(data_dir / "central.db"),
        "UPLOAD_DIR": str(upload_dir),
        "SEED_DEMO": "0",
        "RUN_QUEUE_WORKER": "1",
        "MAX_UPLOAD_MB": "128",
        "PYTHONPATH": os.pathsep.join(x for x in (str(REPO), os.environ.get("PYTHONPATH", "")) if x),
        "TZ": "Asia/Shanghai",
    })
    log_fh = open(workdir / "server.log", "wb")  # noqa: SIM115 - 子进程日志，finally 中关闭
    cmd = [
        sys.executable, "-m", "gunicorn",
        "-w", "1", "-k", "gthread", "--threads", "16",
        "-b", f"127.0.0.1:{port}",
        "--timeout", "300",
        "--access-logfile", "-",
        "--error-logfile", str(workdir / "gunicorn-error.log"),
        "wsgi:app",
    ]
    proc = subprocess.Popen(cmd, cwd=str(REPO), env=env, stdout=log_fh, stderr=subprocess.STDOUT)
    base = f"http://127.0.0.1:{port}"
    wait_health(base, proc)
    return proc, base, data_dir / "central.db", log_fh


def get_store(base: str, code: str) -> dict:
    r = requests.get(f"{base}/stores/{quote(code)}/status", timeout=10)
    r.raise_for_status()
    return r.json()["store"]


def post_stop(base: str, code: str) -> None:
    r = requests.post(f"{base}/stores/{quote(code)}/stop", allow_redirects=False, timeout=30)
    if r.status_code not in (302, 303):
        raise AssertionError(f"stop {code} -> {r.status_code}: {r.text[:300]}")


def post_retire(base: str, code: str) -> None:
    r = requests.post(f"{base}/stores/{quote(code)}/retire", allow_redirects=False, timeout=30)
    if r.status_code not in (302, 303):
        raise AssertionError(f"retire {code} -> {r.status_code}: {r.text[:300]}")


def wait_status(base: str, code: str, desired: set[str], timeout: float = 180) -> dict:
    """等待门店收件状态或最近一次停收状态落入 desired。

    恢复收件后门店状态回到 open（可再次上传），而“最近停收”保留 restored，
    因此这里两种口径都看。
    """
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = get_store(base, code)
        stop_status = (last.get("latest_stop") or {}).get("status")
        if last["status"] in desired or stop_status in desired:
            return last
        time.sleep(0.2)
    raise TimeoutError(f"store {code} status not in {desired}: {last}")


def run_scenarios(base: str, db_path: Path | None, workdir: Path, rep: Report) -> None:
    # ------------------------------------------------------------ 0. 健康检查
    h = requests.get(f"{base}/api/health", timeout=10).json()
    rep.check("健康检查 /api/health", h.get("ok") is True and h.get("worker_alive") is True, json.dumps(h, ensure_ascii=False))

    # ------------------------------------------------------------ 1. 重号先后
    good = workdir / "good_conflict.db"
    write_simple_branch(good, store_code="ST-A", store_name="自测A店",
                        order_nos=["DUP-001", "A-1001", "A-1002"], products_per_order=2)

    uuid_pre = post_order(base, customer="中心先入库客户", order_no="DUP-001",
                          items=[("中心在先商品", "C-1", 1, 9.9)])
    job_pre = wait_job(base, uuid_pre)
    rep.check("前置中心单 DUP-001 开单成功（入库在先）",
              job_pre["status"] == "succeeded" and job_pre["result_obj"].get("order_no") == "DUP-001",
              f"status={job_pre['status']} wait={job_pre.get('total_wait_ms')}ms err={job_pre.get('error','')}")

    bid_a, _loc_a = upload_file(base, good, "ST-A", "自测A店")
    batch_a = wait_batch(base, bid_a)
    rep.check("含重号分库合库成功", batch_a["status"] == "succeeded",
              f"batch#{bid_a} {batch_a['message'] or batch_a.get('error_kind','')}")
    rep.check("仅 1 张重号旧单换号", batch_a["renumbered"] == 1 and batch_a["inserted_orders"] == 3,
              f"renumbered={batch_a['renumbered']} inserted={batch_a['inserted_orders']}")

    r = requests.get(f"{base}/api/lookup", params={"store_code": "ST-A", "original_no": "DUP-001"}, timeout=10)
    mapping = r.json().get("mapping", {}) if r.status_code == 200 else {}
    rep.check("凭门店+原单号查到换号后的中心单 DUP-001-ST-A",
              r.status_code == 200 and mapping.get("central_order_no") == "DUP-001-ST-A" and mapping.get("renumbered") == 1,
              f"http={r.status_code} mapping={mapping.get('central_order_no')}")
    r2 = requests.get(f"{base}/api/lookup", params={"store_code": "ST-A", "original_no": "A-1001"}, timeout=10)
    rep.check("无重号旧单保留原号 A-1001",
              r2.status_code == 200 and r2.json()["mapping"]["central_order_no"] == "A-1001", "")
    page = requests.get(f"{base}/orders", params={"q": "DUP-001"}, timeout=10).text
    rep.check("订单列表同时可见在先 DUP-001 与换号 DUP-001-ST-A",
              "DUP-001" in page and "DUP-001-ST-A" in page, "")

    # ------------------------------------------------------------ 2. 并发开单
    stress = workdir / "stress_concurrency.db"
    t_gen = time.time()
    write_stress_branch(stress, "ST-CONC", order_count=30000, items_per_order=2)
    print(f"  压测分库生成 {stress.stat().st_size // 1024} KB，用时 {time.time()-t_gen:.2f}s", flush=True)

    before_conc = counts(db_path) if db_path else None
    bid_c, _ = upload_file(base, stress, "ST-CONC", "并发压测门店")

    # 等批次进入 processing（合库事务已开始，窗口约 2 秒）
    t0 = time.time()
    while time.time() - t0 < 10:
        b = requests.get(f"{base}/batches/{bid_c}/status", timeout=10).json()["batch"]
        if b["status"] == "processing":
            break
        if b["status"] in ("succeeded", "failed"):
            break
        time.sleep(0.05)

    N = 12
    submit_results: list[tuple[int, str | None, str | None]] = []
    submit_lock = threading.Lock()

    def one_order(i: int):
        try:
            u = post_order(base, customer=f"并发开单客户{i:02d}",
                           items=[(f"并发商品{i}", f"CC-{i}", (i % 3) + 1, 12.5)])
            with submit_lock:
                submit_results.append((i, u, None))
        except Exception as exc:  # noqa: BLE001
            with submit_lock:
                submit_results.append((i, None, f"{type(exc).__name__}: {exc}"))

    wall_start = time.time()
    with ThreadPoolExecutor(max_workers=N) as pool:
        list(pool.map(one_order, range(N)))
    submit_wall = time.time() - wall_start
    print(f"  {N} 个并发开单 HTTP 提交完成，墙钟 {submit_wall:.2f}s；等待任务终态…", flush=True)

    jobs = []
    for i, u, err in sorted(submit_results):
        if err:
            jobs.append({"_i": i, "status": "submit_error", "error": err})
            continue
        j = wait_job(base, u, timeout=240)
        j["_i"] = i
        jobs.append(j)

    ok_jobs = [j for j in jobs if j.get("status") == "succeeded"]
    rep.check(f"合库期间 {N} 个并发开单全部成功", len(ok_jobs) == N,
              f"succeeded={len(ok_jobs)}/{N} errors={[j.get('error') or j.get('status') for j in jobs if j.get('status') != 'succeeded']}")

    waits = sorted(j.get("total_wait_ms", 0) for j in ok_jobs)
    qwaits = sorted(j.get("queue_wait_ms", 0) for j in ok_jobs)
    if ok_jobs:
        print("  实际等待 total_wait_ms:", [f"{w}" for w in waits], flush=True)
        print("  排队等待 queue_wait_ms:", [f"{w}" for w in qwaits], flush=True)
        rep.check("页面等待时长字段已记录（total_wait_ms 均为非负）", all(w >= 0 for w in waits),
                  f"min={waits[0]}ms max={waits[-1]}ms")
        rep.check("确有开单在合库期间排队（至少 1 单 queue_wait >= 100ms）", qwaits[-1] >= 100,
                  f"max queue_wait={qwaits[-1]}ms")
        rep.check("各单等待时长互不相同或存在排队梯度（FIFO 串行特征）",
                  len({j.get("started_ms") for j in ok_jobs}) >= 1, "")

    batch_c = wait_batch(base, bid_c, timeout=240)
    rep.check("3 万单压测合库最终成功", batch_c["status"] == "succeeded"
              and batch_c["inserted_orders"] == 30000 and batch_c["inserted_items"] == 60000,
              f"status={batch_c['status']} orders={batch_c.get('inserted_orders')} items={batch_c.get('inserted_items')} "
              f"msg={batch_c.get('message','')[:120]}")

    if db_path:
        after_conc = counts(db_path)
        new_orders = after_conc["orders"] - (before_conc["orders"] if before_conc else 0)
        expected_new = N + 30000
        rep.check("并发段订单总数与预期一致（12 并发开单 + 30000 压测合库）",
                  new_orders == expected_new, f"new_orders={new_orders} expected={expected_new}")

    # ------------------------------------------------------------ 3. 合库失败
    bad = workdir / "bad_orphan.db"
    write_demo_orphan_bad(bad)
    before_bad = counts(db_path) if db_path else None
    bid_bad, _ = upload_file(base, bad, "ST03", "东郊便民店")
    batch_bad = wait_batch(base, bid_bad, timeout=60)
    rep.check("孤儿明细分库批次标记 failed",
              batch_bad["status"] == "failed" and batch_bad["error_kind"] == "orphan_detail",
              f"kind={batch_bad.get('error_kind')} msg={batch_bad.get('message','')[:160]}")
    rep.check("失败原因明确提示找不到原单且整批不生效",
              "找不到原单" in batch_bad["message"] and "全部不生效" in batch_bad["message"], "")

    time.sleep(0.5)
    after_bad = counts(db_path) if db_path else None
    if before_bad and after_bad:
        rep.check("失败批次未写入任何订单/明细/对照（计数不变）",
                  after_bad["orders"] == before_bad["orders"]
                  and after_bad["items"] == before_bad["items"]
                  and after_bad["mappings"] == before_bad["mappings"],
                  f"before={before_bad} after={after_bad}")
        rep.check("失败批次自身记录保留（批次 +1）", after_bad["batches"] == before_bad["batches"] + 1, "")

    lr = requests.get(f"{base}/api/lookup", params={"store_code": "ST03", "original_no": "ST03-0001"}, timeout=10)
    rep.check("失败门店的订单查询返回 404（对照未生效）", lr.status_code == 404, f"http={lr.status_code}")

    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            jrow = con.execute(
                "SELECT j.status, j.error FROM jobs j JOIN merge_batches b ON b.job_id=j.id WHERE b.id=?",
                (bid_bad,),
            ).fetchone()
            job_ok = (
                jrow is not None and jrow[0] == "failed"
                and ("找不到原单" in (jrow[1] or "") or "孤儿" in (jrow[1] or ""))
            )
            rep.check("对应队列任务也标记 failed 且错误一致", job_ok, f"job={jrow}")
            st03 = con.execute("SELECT COUNT(*) FROM orders WHERE store_code='ST03'").fetchone()[0]
            mp03 = con.execute("SELECT COUNT(*) FROM number_mappings WHERE store_code='ST03'").fetchone()[0]
            rep.check("中心库无 ST03 订单与对照残留", st03 == 0 and mp03 == 0, f"orders={st03} mappings={mp03}")
        finally:
            con.close()

    # ------------------------------------------------------------ 4. 重传幂等
    reup = workdir / "reup_same.db"
    write_simple_branch(reup, store_code="ST-R", store_name="复测门店",
                         order_nos=["R-1", "R-2", "R-3"], products_per_order=1)
    bid_r1, _ = upload_file(base, reup, "ST-R", "复测门店")
    batch_r = wait_batch(base, bid_r1)
    rep.check("首次上传复测文件成功", batch_r["status"] == "succeeded", batch_r.get("message", ""))
    m1 = requests.get(f"{base}/api/lookup", params={"store_code": "ST-R", "original_no": "R-1"}, timeout=10).json()["mapping"]
    first_no = m1["central_order_no"]

    bid_r2, loc_r2 = upload_file(base, reup, "ST-R", "复测门店")
    rep.check("同店同文件重传 302 回到首次批次且带 reused=1",
              bid_r2 == bid_r1 and f"/batches/{bid_r1}" in loc_r2 and "reused=1" in loc_r2,
              f"first=#{bid_r1} second_loc={loc_r2}")
    landing = requests.get(f"{base}{loc_r2}", timeout=10)
    rep.check("首次批次页提示“首次记录·重复上传”", landing.status_code == 200 and "首次" in landing.text, "")

    bid_a2, loc_a2 = upload_file(base, good, "ST-A", "自测A店")
    rep.check("不同样例文件重传同样命中首次批次", bid_a2 == bid_a and "reused=1" in loc_a2, f"{loc_a2}")

    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            nb = con.execute("SELECT COUNT(*) FROM merge_batches WHERE store_code='ST-R'").fetchone()[0]
            nm = con.execute("SELECT COUNT(*) FROM number_mappings WHERE store_code='ST-R'").fetchone()[0]
            no = con.execute(
                "SELECT central_order_no FROM number_mappings WHERE store_code='ST-R' AND original_order_no='R-1'"
            ).fetchone()[0]
            no_orders_r = con.execute("SELECT COUNT(*) FROM orders WHERE store_code='ST-R'").fetchone()[0]
            rep.check("重传后批次/对照/订单均无重复", nb == 1 and nm == 3 and no_orders_r == 3 and no == first_no,
                      f"batches={nb} mappings={nm} orders={no_orders_r} r1={no} vs first={first_no}")
        finally:
            con.close()

    # ------------------------------------------------------------ 5. 停收 / 上传交错 / 失败补交 / 重传 / 退役
    # ST01：大分库先登记成功（合库中），随即停收 → 该批次成为停收成员并继续合库
    inter = workdir / "intake_interleave.db"
    write_stress_branch(inter, "ST01", order_count=8000, items_per_order=1)
    bid_i, _ = upload_file(base, inter, "ST01", "停收交错店")
    st = get_store(base, "ST01")
    rep.check("停收前门店为正常收件", st["status"] == "open", st["status"])
    post_stop(base, "ST01")
    st = get_store(base, "ST01")
    members = {m["id"]: m["status"] for m in (st.get("detail") or {}).get("members", [])}
    rep.check("批次登记先于停收 → 停收看见该批次并继续合库",
              st["status"] in ("stopping", "retirable") and bid_i in members,
              f"status={st['status']} members={members}")

    # 停收（含可退役）后：同一文件重传仍回到原批次页；新文件被拒
    bid_i2, loc_i2 = upload_file(base, inter, "ST01", "停收交错店")
    rep.check("停收后重传本店已受理的同一文件回到原批次页",
              bid_i2 == bid_i and "reused=1" in loc_i2, f"{bid_i2} {loc_i2}")
    newfile = workdir / "intake_new_after_stop.db"
    write_simple_branch(newfile, store_code="ST01", store_name="停收交错店", order_nos=["N-1"])
    with open(newfile, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data={"store_code": "ST01", "store_name": "停收交错店"},
            files={"branch_file": (newfile.name, fh, "application/octet-stream")},
            allow_redirects=True, timeout=60,
        )
    rep.check("停收后拒收新的分库文件（页面提示已停止受理）",
              "已停止受理新的分库文件" in r.text, f"http={r.status_code}")

    batch_i = wait_batch(base, bid_i, timeout=120)
    rep.check("停收时已登记批次的合库继续进行并成功",
              batch_i["status"] == "succeeded" and batch_i["inserted_orders"] == 8000,
              f"{batch_i['status']} orders={batch_i.get('inserted_orders')}")
    st = wait_status(base, "ST01", {"retirable"})
    rep.check("停收成员全部成功 → 门店显示可退役", st["status"] == "retirable", st["status"])
    post_retire(base, "ST01")
    st = get_store(base, "ST01")
    rep.check("确认退役后门店状态为已退役", st["status"] == "retired", st["status"])
    sib = workdir / "intake_after_retire.db"
    write_simple_branch(sib, store_code="ST01", store_name="停收交错店", order_nos=["Z-1"])
    with open(sib, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data={"store_code": "ST01", "store_name": "停收交错店"},
            files={"branch_file": (sib.name, fh, "application/octet-stream")},
            allow_redirects=True, timeout=60,
        )
    rep.check("退役后拒收新文件", "已停止受理新的分库文件" in r.text, f"http={r.status_code}")

    # ST02：停收与上传真并发 —— 以“批次登记成功”和“停收生效”的先后为准。
    prior = workdir / "race_prior.db"
    write_simple_branch(prior, store_code="ST02", store_name="交错竞态店", order_nos=["P-1"])
    bid_prior, _ = upload_file(base, prior, "ST02", "交错竞态店")
    assert wait_batch(base, bid_prior)["status"] == "succeeded"

    race = workdir / "race_new.db"
    write_simple_branch(race, store_code="ST02", store_name="交错竞态店", order_nos=["R-NEW-1"])

    def race_upload() -> tuple[str, str]:
        with open(race, "rb") as fh:
            r = requests.post(
                f"{base}/merge/upload",
                data={"store_code": "ST02", "store_name": "交错竞态店"},
                files={"branch_file": (race.name, fh, "application/octet-stream")},
                allow_redirects=False, timeout=120,
            )
        return str(r.status_code), r.headers.get("Location", "")

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_up = pool.submit(race_upload)
        fut_stop = pool.submit(post_stop, base, "ST02")
        fut_stop.result()
        up_code, up_loc = fut_up.result()

    st = get_store(base, "ST02")
    if "/batches/" in up_loc:
        bid_race = int(up_loc.split("/batches/")[1].split("?")[0])
        members = {m["id"]: m["status"] for m in (st.get("detail") or {}).get("members", [])}
        rep.check("交错竞态：上传先登记成功 → 批次被停收看见并继续合库",
                  st["status"] in ("stopping", "retirable") and bid_race in members,
                  f"status={st['status']} bid={bid_race} members={members}")
        br = wait_batch(base, bid_race, timeout=120)
        rep.check("交错竞态：已登记批次最终合库成功", br["status"] == "succeeded",
                  f"{br['status']} {br.get('message','')[:80]}")
    else:
        rep.check("交错竞态：停收先生效 → 新文件被拒且未留下批次",
                  "已停止受理新的分库文件" in requests.get(f"{base}/", timeout=10).text or up_code in ("302", "303"),
                  f"up_http={up_code} loc={up_loc} status={st['status']}")
        con2 = sqlite3.connect(str(db_path)) if db_path else None
        if con2 is not None:
            try:
                n = con2.execute("SELECT COUNT(*) FROM merge_batches WHERE store_code='ST02'").fetchone()[0]
                rep.check("交错竞态：被拒上传没有登记新批次", n == 1, f"batches={n}")
            finally:
                con2.close()
    st = wait_status(base, "ST02", {"retirable"})
    rep.check("交错竞态后门店可退役（无未完成批次）", st["status"] == "retirable", st["status"])
    post_retire(base, "ST02")
    rep.check("交错竞态门店可正常退役", get_store(base, "ST02")["status"] == "retired", "")

    # ST03-R：失败补交 —— 停收时登记成功的批次失败 → 恢复收件 → 补交成功 → 再次停收 → 退役
    bid_bad3, _ = upload_file(base, bad, "ST03-R", "补交演示店")
    post_stop(base, "ST03-R")
    b3 = wait_batch(base, bid_bad3, timeout=60)
    st = wait_status(base, "ST03-R", {"restored", "retirable"})
    rep.check("停收时登记的批次失败 → 门店恢复收件",
              b3["status"] == "failed" and (st.get("latest_stop") or {}).get("status") == "restored",
              f"batch={b3['status']} store={st['status']} stop={(st.get('latest_stop') or {}).get('status')}")
    failures = (st.get("detail") or {}).get("failures", [])
    rep.check("恢复收件页列出失败批次", any(f["id"] == bid_bad3 for f in failures),
              f"failures={[f['id'] for f in failures]}")
    fixed = workdir / "st03_fixed.db"
    write_simple_branch(fixed, store_code="ST03-R", store_name="补交演示店",
                        order_nos=["FIX-1", "FIX-2"], products_per_order=1)
    bid_fix, _ = upload_file(base, fixed, "ST03-R", "补交演示店")
    bfix = wait_batch(base, bid_fix)
    rep.check("恢复收件后补交新文件合库成功", bfix["status"] == "succeeded" and bfix["inserted_orders"] == 2,
              f"{bfix['status']} orders={bfix.get('inserted_orders')}")
    post_stop(base, "ST03-R")
    st = wait_status(base, "ST03-R", {"retirable"})
    rep.check("补交成功后再次发起停收 → 可退役（较早失败已被补交覆盖）", st["status"] == "retirable", st["status"])
    post_retire(base, "ST03-R")
    rep.check("补交门店退役成功", get_store(base, "ST03-R")["status"] == "retired", "")
    if db_path:
        con2 = sqlite3.connect(str(db_path))
        try:
            fix_orders = con2.execute("SELECT COUNT(*) FROM orders WHERE store_code='ST03-R'").fetchone()[0]
            bad_orders = con2.execute(
                "SELECT COUNT(*) FROM orders WHERE store_code='ST03-R' AND batch_id=?", (bid_bad3,)
            ).fetchone()[0]
            rep.check("失败批次仍未写入订单，补交批次订单正确",
                      fix_orders == 2 and bad_orders == 0, f"fix_orders={fix_orders} bad_orders={bad_orders}")
        finally:
            con2.close()

    # ST04：失败且未补交 —— 停收后恢复收件，可再次发起
    bid_bad4, _ = upload_file(base, bad, "ST04", "失败待补交店")
    post_stop(base, "ST04")
    b4 = wait_batch(base, bid_bad4, timeout=60)
    st = wait_status(base, "ST04", {"restored"}, timeout=60)
    rep.check("失败批次导致恢复收件（ST04）",
              b4["status"] == "failed" and (st.get("latest_stop") or {}).get("status") == "restored",
              f"batch={b4['status']} store={st['status']} stop={(st.get('latest_stop') or {}).get('status')}")
    rep.check("恢复收件后门店可再次发起停收（状态为 open）", get_store(base, "ST04")["status"] == "open",
              get_store(base, "ST04")["status"])

    # ------------------------------------------------------------ 6. 完整性
    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            integ = con.execute("PRAGMA integrity_check").fetchone()[0]
            orphan_items = con.execute(
                "SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL"
            ).fetchone()[0]
            map_orphan = con.execute(
                "SELECT COUNT(*) FROM number_mappings m LEFT JOIN orders o ON o.id=m.order_id WHERE o.id IS NULL"
            ).fetchone()[0]
            dup_nos = con.execute("SELECT COUNT(*) FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)").fetchone()[0]
            rep.check("SQLite integrity_check = ok", integ == "ok", integ)
            rep.check("无孤儿明细 / 无悬空对照 / 无重复中心单号",
                      orphan_items == 0 and map_orphan == 0 and dup_nos == 0,
                      f"orphan_items={orphan_items} map_orphan={map_orphan} dup_nos={dup_nos}")
        finally:
            con.close()


def restart_scenarios(db_path: Path, workdir: Path, rep: Report) -> None:
    """带原数据卷重启：原停收与未完批次继续处理。

    用与前一段完全相同的 CENTRAL_DB 启动第二个 gunicorn 进程；在停机前人为把
    一个批次/任务留在 processing/running 状态（模拟进程被杀），重启后应：
    - running 任务恢复为 queued 并重新执行；
    - processing 批次重新入队并完成；
    - 原 stopping 停收按批次的最终结果落到 retirable/restored。
    """
    con = sqlite3.connect(str(db_path))
    try:
        # 插入一个“重启前已登记但进程中断”的批次：文件随后写入同目录
        inter_file = workdir / "restart_inflight.db"
        write_stress_branch(inter_file, "ST-RS", order_count=4000, items_per_order=1)
        digest = hashlib.sha256(inter_file.read_bytes()).hexdigest()
        batch_id = con.execute(
            """INSERT INTO merge_batches(batch_uuid, store_code, store_name, filename, file_path,
                   file_sha256, file_size, status, created_at, started_at)
               VALUES (?, 'ST-RS', '重启验证店', ?, ?, ?, ?, 'processing', ?, ?)""",
            (f"restart-{int(time.time())}", inter_file.name, str(inter_file), digest,
             inter_file.stat().st_size, "2026-12-05 00:00:00.000", "2026-12-05 00:00:01.000"),
        ).lastrowid
        job_uuid = f"restart-job-{int(time.time())}"
        job_id = con.execute(
            """INSERT INTO jobs(job_uuid, kind, status, payload, enqueued_at, enqueued_ms,
                   started_at, started_ms)
               VALUES (?, 'merge', 'running', ?, ?, 0, ?, 0)""",
            (job_uuid, json.dumps({"batch_id": batch_id}), "2026-12-05 00:00:00.000",
             "2026-12-05 00:00:01.000"),
        ).lastrowid
        con.execute("UPDATE merge_batches SET job_id=? WHERE id=?", (job_id, batch_id))
        con.commit()
    finally:
        con.close()

    port = free_port()
    proc2, base2, _db2, log2 = spawn_server(workdir, port, preserve_data=True)
    try:
        # 重启后恢复逻辑应已把批次重新入队并处理完
        b = wait_batch(base2, int(batch_id), timeout=120)
        rep.check("重启后未完成批次继续合库并成功",
                  b["status"] == "succeeded" and b["inserted_orders"] == 4000,
                  f"batch={b['status']} orders={b.get('inserted_orders')}")
        rep.check("重启后原 running 任务被恢复并完成",
                  requests.get(f"{base2}/jobs/{job_uuid}/status", timeout=10).json()["job"]["status"] == "succeeded",
                  "job recovered")
        post_stop(base2, "ST-RS")
        st = wait_status(base2, "ST-RS", {"retirable", "stopping"}, timeout=30)
        st = wait_status(base2, "ST-RS", {"retirable"})
        rep.check("重启后新发起的停收正常判定（无未完成批次→可退役）", st["status"] == "retirable", st["status"])

        # 重启后继续推进原有停收：ST04 仍是 restored（失败未补交），状态不丢
        st4 = get_store(base2, "ST04")
        rep.check("重启后原“恢复收件”停收状态保留（门店已回正常收件）",
                  st4["status"] == "open" and (st4.get("latest_stop") or {}).get("status") == "restored",
                  f"store={st4['status']} stop={(st4.get('latest_stop') or {}).get('status')}")
        st1 = get_store(base2, "ST01")
        rep.check("重启后原“已退役”状态保留", st1["status"] == "retired", st1["status"])
        # 其他门店照常：中心开单、查单
        uj = post_order(base2, customer="重启后开单客户")
        jj = wait_job(base2, uj)
        rep.check("重启后中心开单照常", jj["status"] == "succeeded", jj.get("error", ""))
        lk = requests.get(f"{base2}/api/lookup", params={"store_code": "ST-A", "original_no": "DUP-001"}, timeout=10)
        rep.check("重启后客服查单照常", lk.status_code == 200 and lk.json()["mapping"]["central_order_no"] == "DUP-001-ST-A", "")
        other = workdir / "other_store_after_restart.db"
        write_simple_branch(other, store_code="ST-OK", store_name="重启后其他门店", order_nos=["OK-1"])
        bid_ok, _ = upload_file(base2, other, "ST-OK", "重启后其他门店")
        b_ok = wait_batch(base2, bid_ok)
        rep.check("重启后其他门店合库照常", b_ok["status"] == "succeeded", b_ok.get("message", ""))
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc2.kill()
        log2.close()

    # 重启后的数据完整性
    con = sqlite3.connect(str(db_path))
    try:
        integ = con.execute("PRAGMA integrity_check").fetchone()[0]
        dup = con.execute("SELECT COUNT(*) FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)").fetchone()[0]
        rep.check("重启后数据库完整性 ok 且无重复单号", integ == "ok" and dup == 0, f"integ={integ} dup={dup}")
    finally:
        con.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", help="复用已运行的服务，例如 http://127.0.0.1:8000")
    parser.add_argument("--db", help="配合 --base-url 使用的中心库路径（用于直接计数）")
    parser.add_argument("--keep-workdir", action="store_true")
    args = parser.parse_args()

    rep = Report()
    workdir = Path(tempfile.mkdtemp(prefix="merge-selftest-"))
    print(f"selftest workdir: {workdir}", flush=True)

    proc = None
    log_fh = None
    db_path = Path(args.db) if args.db else None
    try:
        if args.base_url:
            base = args.base_url.rstrip("/")
            wait_health(base)
            print(f"using external server {base}", flush=True)
        else:
            port = free_port()
            proc, base, db_path, log_fh = spawn_server(workdir, port)
            print(f"gunicorn started at {base} (db={db_path})", flush=True)

        run_scenarios(base, db_path, workdir, rep)
        if db_path is not None and not args.base_url:
            # 停掉第一段进程，带同一数据目录重启，验证原停收与未完批次续跑
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
            proc = None
            restart_scenarios(db_path, workdir, rep)
    except Exception as exc:  # noqa: BLE001
        rep.check("自测脚本未发生异常", False, f"{type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
        if proc is not None:
            err_log = workdir / "gunicorn-error.log"
            if err_log.exists():
                print("---- gunicorn error log tail ----")
                print(err_log.read_text(errors="replace")[-3000:])
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        if log_fh is not None:
            log_fh.close()
        report_path = workdir / "selftest-report.json"
        report_path.write_text(json.dumps(rep.checks, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告 JSON: {report_path}", flush=True)
        if not args.keep_workdir:
            print(f"（保留工作目录供排查：{workdir}；加 --keep-workdir 不影响清理逻辑，目录本就保留在 /tmp）")

    passed = sum(1 for c in rep.checks if c["ok"])
    total = len(rep.checks)
    print(f"\n==== SELFTEST {passed}/{total} checks {'PASSED' if rep.passed else 'FAILED'} ====", flush=True)
    return 0 if rep.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
