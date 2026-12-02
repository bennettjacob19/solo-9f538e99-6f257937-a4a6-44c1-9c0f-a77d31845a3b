#!/usr/bin/env python3
"""端到端实测：在本机无 Docker 环境下，借助 tests/shim 垫片运行
真实的 app.web / app.worker 代码，验证强停、中断、重启等语义。

用法：
    python3 tests/run_e2e.py

说明：tests/localdata 中全部文件由本脚本/应用自身生成，非外部下载数据。
容器环境下换成真 Flask（requirements.txt），垫片不打入镜像。
"""
from __future__ import annotations

import gzip
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# 默认走 tests/shim 的 Flask 兼容垫片；设置 REAL_FLASK_DIR（指向含真实
# Flask 的目录，如 /tmp/pylibs）时改用真 Flask + 真 Jinja 跑同一套场景。
REAL_FLASK_DIR = os.environ.get("REAL_FLASK_DIR", "")
if not REAL_FLASK_DIR:
    sys.path.insert(0, os.path.join(ROOT, "tests", "shim"))  # 优先命中 shimflask
sys.path.insert(0, ROOT)

DATA = os.path.join(ROOT, "tests", "localdata")
PORT = 8011
BASE = f"http://127.0.0.1:{PORT}"
ENV = dict(os.environ)
if REAL_FLASK_DIR:
    _pypath = REAL_FLASK_DIR + os.pathsep + ROOT
else:
    _pypath = os.path.join(ROOT, "tests", "shim") + os.pathsep + ROOT
ENV.update(
    PYTHONPATH=_pypath,
    ARCHIVER_DATA=DATA,
    WEB_URL=BASE,
    PORT=str(PORT),
    HEARTBEAT_TIMEOUT="4",
    HEARTBEAT_INTERVAL="1",
    POLL_INTERVAL="0.5",
    CHUNK_PAUSE="0.02",
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def http(method: str, path: str, payload=None, raw=False, timeout=10):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body, dict(resp.headers)
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read()
        if raw:
            return e.code, body, dict(e.headers)
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body.decode()}


def wait_until(desc, predicate, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return True
        except Exception as exc:
            last = exc
        time.sleep(0.5)
    raise AssertionError(f"超时未满足：{desc}（最后状态={last}）")


def start_web():
    return subprocess.Popen(
        [sys.executable, "-m", "app.web"],
        cwd=ROOT, env=ENV,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def start_worker(wid):
    env = dict(ENV, WORKER_ID=wid)
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def snapshot():
    return http("GET", "/api/snapshot")[1]


def reconcile(frm: int, to: int):
    return http("GET", f"/api/reconcile?from={frm}&to={to}")[1]


def event_tuples(q: dict):
    return [
        (e["seq"], e["kind"], e["task_id"], e["worker_id"])
        for e in q["events"]
    ]


def metrics_reconcile_seq():
    status, body, _ = http("GET", "/metrics", raw=True)
    text = body.decode()
    m = re.search(r"^archiver_reconcile_seq (\d+)\s*$", text, re.M)
    return status, (int(m.group(1)) if m else None), text


def wait_task(tid: str, status: str, timeout: int = 40):
    return wait_until(
        f"任务 {tid} -> {status}",
        lambda: next(
            (t for t in http("GET", "/api/tasks")[1] if t["id"] == tid),
            {},
        ).get("status")
        == status,
        timeout=timeout,
    )


def main():
    # 干净数据目录，保证可重复运行
    if os.path.exists(DATA):
        for dirpath, names, files in os.walk(DATA, topdown=False):
            for f in files:
                os.remove(os.path.join(dirpath, f))
            for d in names:
                os.rmdir(os.path.join(dirpath, d))
    os.makedirs(DATA, exist_ok=True)

    print("== 1. 启动 web + 两个独立归档进程 ==")
    web = start_web()
    try:
        wait_until("web 就绪", lambda: http("GET", "/api/snapshot")[0] == 200)
        w1 = start_worker("archiver-1")
        w2 = start_worker("archiver-2")
        try:
            wait_until("两 worker 上线",
                       lambda: {w["worker_id"] for w in snapshot()["workers"]
                                if w["alive"]} == {"archiver-1", "archiver-2"})
            check("样例日志已生成",
                  sorted(os.listdir(os.path.join(DATA, "samples"))) ==
                  ["app.log.1", "app.log.2", "app.log.3"])

            print("== 2. 正常压缩：小日志快速发布，验证累计计数与下载 ==")
            code, t1 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            check("创建任务返回 200", code == 200)
            tid1 = t1["id"]
            wait_until("任务1 DONE",
                       lambda: http("GET", "/api/tasks")[1][0]["status"] == "DONE",
                       timeout=30)
            snap = snapshot()
            check("累计归档数=1", snap["archived_total"] == 1, str(snap))
            check("DONE 数=1", snap["done"] == 1)
            check("在途数=0", snap["inflight"] == 0)

            status, body, headers = http("GET", f"/download/{tid1}", raw=True)
            check("下载返回 gzip", status == 200 and
                  headers.get("Content-Type") == "application/gzip",
                  f"status={status} headers={headers}")
            check("下载文件名带 .gz",
                  'filename="app.log.1.gz"' in headers.get("Content-Disposition", ""))
            decompressed = gzip.decompress(body)
            src = open(os.path.join(DATA, "samples", "app.log.1"), "rb").read()
            check("gzip 内容与源日志一致", decompressed == src)

            print("== 3. 同一任务重复 finish 不得重复计数（幂等） ==")
            task = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid1)
            code, _ = http("POST", f"/api/tasks/{tid1}/finish",
                           {"worker_id": "archiver-1", "artifact": task["artifact"]})
            check("重复发布被幂等接受", code == 200)
            check("累计归档数仍为 1", snapshot()["archived_total"] == 1)

            print("== 4. 强停 archiver-1 的在途任务：大日志压缩中 SIGKILL ==")
            code, t2 = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tid2 = t2["id"]
            wait_until("任务2 进入 COMPRESSING",
                       lambda: any(t["id"] == tid2 and t["status"] == "COMPRESSING"
                                   for t in http("GET", "/api/tasks")[1]))
            snap = snapshot()
            check("在途数=1（压缩中）", snap["inflight"] == 1, str(snap))
            check("累计归档数保持 1", snap["archived_total"] == 1)
            tmp = os.path.join(DATA, "tmp", f"{tid2}.gz.tmp")
            wait_until("tmp 半成品已出现", lambda: os.path.exists(tmp))

            w1.send_signal(signal.SIGKILL)  # 模拟 docker compose kill
            w1.wait()
            print("    archiver-1 已 SIGKILL")

            # 下次抓取触发回收（心跳超时 4s）
            wait_until("任务2 标记 INTERRUPTED",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid2)["status"] == "INTERRUPTED",
                       timeout=20)
            snap = snapshot()
            check("中断任务从在途数剔除（inflight=0）", snap["inflight"] == 0, str(snap))
            check("中断计数=1", snap["interrupted"] == 1)
            check("archiver-1 心跳判定停止",
                  not next(w for w in snap["workers"]
                           if w["worker_id"] == "archiver-1")["alive"])
            check("半成品 tmp 已被清理", not os.path.exists(tmp))
            check("中断任务不可下载",
                  http("GET", f"/download/{tid2}")[0] == 404)

            print("== 5. 另一进程照常压缩，互不影响 ==")
            code, t3 = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-2"})
            tid3 = t3["id"]
            wait_until("任务3 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid3)["status"] == "DONE",
                       timeout=40)
            snap = snapshot()
            check("archiver-2 仍存活",
                  next(w for w in snap["workers"]
                       if w["worker_id"] == "archiver-2")["alive"])
            check("累计归档数=2", snap["archived_total"] == 2, str(snap))
            check("在途数=0", snap["inflight"] == 0)
            status, body, _ = http("GET", f"/download/{tid3}", raw=True)
            check("任务3 成品可下载且 gzip 合法",
                  status == 200 and gzip.decompress(body) ==
                  open(os.path.join(DATA, "samples", "app.log.2"), "rb").read())

            print("== 6. 重启 archiver-1：累计数保留，可继续领新任务 ==")
            w1 = start_worker("archiver-1")
            wait_until("archiver-1 重新上线",
                       lambda: next(w for w in snapshot()["workers"]
                                    if w["worker_id"] == "archiver-1")["alive"])
            check("重启后累计归档数仍=2", snapshot()["archived_total"] == 2)
            code, t4 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            tid4 = t4["id"]
            wait_until("任务4 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid4)["status"] == "DONE",
                       timeout=30)
            check("重启后新任务累计=3", snapshot()["archived_total"] == 3)

            print("== 7. 重启 web 进程：SQLite 持久化，计数与任务全保留 ==")
            web.terminate()
            web.wait()
            web = start_web()
            wait_until("web 恢复", lambda: http("GET", "/api/snapshot")[0] == 200)
            snap = snapshot()
            check("web 重启后累计归档数仍=3", snap["archived_total"] == 3, str(snap))
            check("web 重启后 DONE=3 / 中断=1",
                  snap["done"] == 3 and snap["interrupted"] == 1)
            check("历史成品仍可下载",
                  http("GET", f"/download/{tid1}", raw=True)[0] == 200)

            print("== 8. /metrics：Prometheus 文本与快照同源 ==")
            status, body, _ = http("GET", "/metrics", raw=True)
            text = body.decode()
            check("metrics 返回 200 且含计数器",
                  status == 200 and "archiver_archived_total 3" in text, text[:200])
            check("metrics 含在途仪表", "archiver_inflight_tasks 0" in text)
            check("metrics 含中断仪表", "archiver_interrupted_tasks 1" in text)
            check("metrics 含 worker 存活位",
                  'archiver_worker_up{worker_id="archiver-1"} 1' in text and
                  'archiver_worker_up{worker_id="archiver-2"} 1' in text)
            check("metrics 含快照时间戳",
                  "archiver_snapshot_timestamp_seconds" in text)
            # 同源性：连续两次快照调用的 timestamp 字段存在且 metrics 用同一函数
            s1 = snapshot()
            s2 = snapshot()
            check("快照字段齐全且自洽",
                  s1["archived_total"] == s2["archived_total"] == 3 and
                  s1["inflight"] == s2["inflight"] == 0)

            print("== 9. 值班页面可渲染（含状态/下载链接/操作命令） ==")
            status, body, _ = http("GET", "/", raw=True)
            page = body.decode()
            check("页面 200", status == 200)
            check("页面显示累计归档数", "累计归档数" in page and ">3<" in page)
            check("页面标注中断任务", "INTERRUPTED" in page and "强停时未发布" in page)
            check("页面含下载链接", f"/download/{tid1}" in page)
            check("页面含强停/重启命令", "docker compose kill archiver-1" in page)

            print("== 10. 对账编号：/metrics 同源、(A,B] 区间语义、重复上报不添记录 ==")
            mstatus, mseq, mtext = metrics_reconcile_seq()
            snap10 = snapshot()
            check("metrics 输出 archiver_reconcile_seq 整数",
                  mstatus == 200 and mseq is not None, mtext[:300])
            check("metrics 对账编号与 /api/snapshot 同一状态一致",
                  mseq == snap10["reconcile_seq"],
                  f"metrics={mseq} snapshot={snap10['reconcile_seq']}")
            latest = snap10["reconcile_seq"]
            qall = reconcile(0, latest)
            expected_hist = [
                (1, "START", tid1, "archiver-1"),
                (2, "PUBLISH", tid1, "archiver-1"),
                (3, "START", tid2, "archiver-1"),
                (4, "INTERRUPT", tid2, "archiver-1"),
                (5, "START", tid3, "archiver-2"),
                (6, "PUBLISH", tid3, "archiver-2"),
                (7, "START", tid4, "archiver-1"),
                (8, "PUBLISH", tid4, "archiver-1"),
            ]
            check("前 8 个实际事件按生效顺序完整入账（开工/发布/中断）",
                  event_tuples(qall) == expected_hist, str(event_tuples(qall)))
            check("每条事件都注明任务号、归档进程与样例日志",
                  all(e["task_id"] and e["worker_id"] and e["source_file"]
                      for e in qall["events"]))
            qb = reconcile(2, 4)
            check("区间边界为“前一个之后到后一个为止”：(2,4] 仅 seq 3/4",
                  [e["seq"] for e in qb["events"]] == [3, 4], str(qb))
            t1row = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid1)
            before_dup = snapshot()["reconcile_seq"]
            http("POST", f"/api/tasks/{tid1}/finish",
                 {"worker_id": "archiver-1", "artifact": t1row["artifact"]})
            after_dup = snapshot()["reconcile_seq"]
            check("重复发布（重复上报）不新增对账记录",
                  before_dup == after_dup == latest,
                  f"{before_dup} -> {after_dup}（latest={latest}）")
            check("对账 API 非整数编号返回 400",
                  http("GET", "/api/reconcile?from=x&to=2")[0] == 400)
            check("对账 API 起始大于结束返回 400",
                  http("GET", "/api/reconcile?from=9&to=2")[0] == 400)
            st, body, _ = http("GET", "/reconcile?from=2&to=4", raw=True)
            rpage = body.decode()
            check("对账页区间查询 200 且列出中断任务号与归档进程",
                  st == 200 and tid2 in rpage and "archiver-1" in rpage
                  and "中断" in rpage and "INTERRUPT" in rpage)
            st, body, _ = http("GET", "/reconcile", raw=True)
            idle_page = body.decode()
            check("对账页无参数可打开并显示当前对账编号",
                  st == 200 and "对账查账" in idle_page and str(latest) in idle_page)
            check("值班首页提供两个对账编号输入框与对账页入口",
                  'name="from"' in page and 'name="to"' in page
                  and 'action="/reconcile"' in page
                  and "archiver_reconcile_seq" in page)

            print("== 11. 实测：两次抓取在途数相同但任务换了；同一任务区间内开工又结束列全 ==")
            # 11a 干净状态下，任务 Z 的开工与发布都落在同一对编号之间
            n0 = snapshot()["reconcile_seq"]
            code, tz = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-2"})
            tidz = tz["id"]
            check("场景 Z 任务创建 200", code == 200 and bool(tidz))
            wait_task(tidz, "DONE", timeout=30)
            n1 = snapshot()["reconcile_seq"]
            qz = reconcile(n0, n1)
            z_events = [e for e in qz["events"] if e["task_id"] == tidz]
            check("同一任务在两次抓取之间开工又结束：列出 START→PUBLISH 两条且有序",
                  [e["kind"] for e in z_events] == ["START", "PUBLISH"]
                  and z_events[0]["seq"] < z_events[1]["seq"]
                  and all(e["worker_id"] == "archiver-2" for e in z_events),
                  str(qz))
            check("该编号区间内只有 Z 的两条事件（无其他变化混入）",
                  qz["count"] == 2 and
                  all(e["task_id"] == tidz for e in qz["events"]), str(qz))

            # 11b X 长任务压缩中抓取 A（在途=1，任务 X）；X 发布后 Y 开工，
            # 抓取 B（在途仍=1，任务已换成 Y）
            code, tx = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-2"})
            tidx = tx["id"]
            wait_task(tidx, "COMPRESSING", timeout=30)
            snap_a = snapshot()
            n_a = snap_a["reconcile_seq"]
            inflight_a = snap_a["inflight"]
            task_a = next(w["inflight_task"]["id"]
                          for w in snap_a["workers"] if w["worker_id"] == "archiver-2")
            check("抓取 A：在途数=1，在途任务是 X",
                  inflight_a == 1 and task_a == tidx,
                  f"inflight={inflight_a} task={task_a}")

            wait_task(tidx, "DONE", timeout=45)  # X 发布（PUBLISH 事件）

            code, ty = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tidy = ty["id"]
            wait_task(tidy, "COMPRESSING", timeout=30)  # Y 开工（START 事件）
            snap_b = snapshot()
            n_b = snap_b["reconcile_seq"]
            inflight_b = snap_b["inflight"]
            task_b = next(w["inflight_task"]["id"]
                          for w in snap_b["workers"] if w["worker_id"] == "archiver-1")
            check("抓取 B：在途数仍=1，但在途任务已换成 Y",
                  inflight_b == 1 and task_b == tidy and task_b != task_a,
                  f"A: inflight={inflight_a} task={task_a} | "
                  f"B: inflight={inflight_b} task={task_b}")

            qswap = reconcile(n_a, n_b)
            check("对账区间按生效顺序列出 X 的发布与 Y 的开工（含任务号/进程）",
                  event_tuples(qswap) == [
                      (n_a + 1, "PUBLISH", tidx, "archiver-2"),
                      (n_b, "START", tidy, "archiver-1"),
                  ],
                  f"n_a={n_a} n_b={n_b} events={event_tuples(qswap)}")
            check("在途数两次相同(1==1)但对账编号已前进，轮换被事件流还原",
                  inflight_a == inflight_b == 1 and n_b > n_a and
                  mseq is not None and mseq <= n_b)

            wait_task(tidy, "DONE", timeout=45)
            snap_end = snapshot()
            old_to = snap_end["reconcile_seq"]
            check("轮换收尾：Y 发布后在途归零、累计归档数=6",
                  snap_end["inflight"] == 0 and snap_end["archived_total"] == 6,
                  str(snap_end))

            print("== 12. web 重启后仍可用原编号查账；查询期间两个进程照常归档 ==")
            pre_all = reconcile(0, old_to)
            pre_swap = reconcile(n_a, n_b)
            pre_tuples_all = event_tuples(pre_all)

            web.terminate()
            web.wait()
            web = start_web()
            wait_until("web 重启恢复", lambda: http("GET", "/api/snapshot")[0] == 200)

            post_all = reconcile(0, old_to)
            post_swap = reconcile(n_a, n_b)
            check("web 重启后用旧编号 (0,%d] 查账，事件与重启前完全一致（共 %d 条）"
                  % (old_to, old_to),
                  event_tuples(post_all) == pre_tuples_all and
                  post_all["count"] == old_to and old_to >= 14,
                  f"pre={len(pre_tuples_all)} post={post_all['count']}")
            check("web 重启后核心轮换区间 (%d,%d] 仍可查且内容不变" % (n_a, n_b),
                  event_tuples(post_swap) == event_tuples(pre_swap) and
                  len(post_swap["events"]) == 2)
            st, mseq2, _ = metrics_reconcile_seq()
            check("重启后 /metrics 对账编号仍为重启前高水位 %d" % old_to,
                  st == 200 and mseq2 == old_to, f"metrics={mseq2} want={old_to}")
            st, body, _ = http("GET", f"/reconcile?from={n_a}&to={n_b}", raw=True)
            pg = body.decode()
            check("重启后对账页渲染旧区间，含 X/Y 任务号与两个归档进程",
                  st == 200 and tidx in pg and tidy in pg and
                  "archiver-1" in pg and "archiver-2" in pg)

            # 查询压力线程：对账 API + 页面持续被读取；同时下发两个进程各一个任务
            hammer_errors: list[str] = []
            stop_hammer = threading.Event()

            def hammer_reconcile():
                while not stop_hammer.is_set():
                    code, _b = http("GET", f"/api/reconcile?from=0&to={old_to}")
                    if code != 200:
                        hammer_errors.append(f"api status={code}")
                    if int(time.time() * 10) % 4 == 0:
                        sc, hb, _h = http(
                            "GET", f"/reconcile?from=0&to={old_to}", raw=True)
                        if sc != 200 or "对账查账" not in hb.decode(errors="replace"):
                            hammer_errors.append(f"page status={sc}")
                    stop_hammer.wait(0.03)

            hammer = threading.Thread(target=hammer_reconcile, daemon=True)
            hammer.start()
            try:
                c1, r1 = http("POST", "/api/tasks",
                              {"source_file": "app.log.2", "worker_id": "archiver-1"})
                c2, r2 = http("POST", "/api/tasks",
                              {"source_file": "app.log.2", "worker_id": "archiver-2"})
                rid1, rid2 = r1["id"], r2["id"]
                check("并发阶段两个任务创建 200", c1 == 200 and c2 == 200)
                wait_task(rid1, "DONE", timeout=45)
                wait_task(rid2, "DONE", timeout=45)
            finally:
                stop_hammer.set()
                hammer.join(timeout=10)

            check("对账查询并发期间 API/页面全部 200（查询不挡归档）",
                  not hammer_errors, str(hammer_errors[:3]))
            snap12 = snapshot()
            check("查询期间 archiver-1 的任务 R1 已发布",
                  next(t for t in http("GET", "/api/tasks")[1]
                       if t["id"] == rid1)["status"] == "DONE")
            check("查询期间 archiver-2 的任务 R2 已发布",
                  next(t for t in http("GET", "/api/tasks")[1]
                       if t["id"] == rid2)["status"] == "DONE")
            check("查询期间两个归档进程心跳均存活",
                  all(w["alive"] for w in snap12["workers"]),
                  str([(w["worker_id"], w["alive"]) for w in snap12["workers"]]))
            qnew = reconcile(old_to, snap12["reconcile_seq"])
            by_task: dict[str, list] = {}
            for e in qnew["events"]:
                by_task.setdefault(e["task_id"], []).append(
                    (e["kind"], e["worker_id"]))
            check("查询期间 R1 完整记录 START→PUBLISH（archiver-1）",
                  by_task.get(rid1) == [("START", "archiver-1"),
                                        ("PUBLISH", "archiver-1")],
                  str(by_task))
            check("查询期间 R2 完整记录 START→PUBLISH（archiver-2）",
                  by_task.get(rid2) == [("START", "archiver-2"),
                                        ("PUBLISH", "archiver-2")],
                  str(by_task))
            check("新事件序号连续且都在旧编号之后",
                  [e["seq"] for e in qnew["events"]] ==
                  list(range(old_to + 1, snap12["reconcile_seq"] + 1)),
                  f"old_to={old_to} q={event_tuples(qnew)}")

        finally:
            for p in (w1, w2):
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
            for p in (w1, w2):
                try:
                    p.wait(timeout=10)
                except Exception:
                    p.kill()
    finally:
        if web.poll() is None:
            web.terminate()
        try:
            web.wait(timeout=10)
        except Exception:
            web.kill()

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
