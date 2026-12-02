"""Flask web 服务：任务调度、成品下载、Prometheus 指标与值班页面。"""
from __future__ import annotations

import os
import time

from flask import Flask, Response, abort, jsonify, redirect, render_template, request, url_for

from . import config, db
from .samples import ensure_sample_logs, sample_path

app = Flask(__name__)
app.jinja_env.globals["time_str"] = lambda ts: time.strftime(
    "%Y-%m-%d %H:%M:%S", time.localtime(ts)
)
app.jinja_env.globals["event_label"] = lambda kind: config.EVENT_LABELS.get(
    kind, kind
)


@app.before_request
def _reap_before_read() -> None:
    """任何抓取先回收僵尸任务：强停后下一次抓取即在途数即剔除。"""
    if request.method == "GET" or request.endpoint in (
        "create_task_view", "api_create_task",
    ):
        reaped = db.reaped_task_paths()
        if reaped:
            for tid in reaped:
                tmp = os.path.join(config.TMP_DIR, f"{tid}.gz.tmp")
                try:
                    os.remove(tmp)
                except FileNotFoundError:
                    pass


# ---------------------------------------------------------------- 页面

@app.route("/")
def index():
    snap = db.snapshot()
    tasks = db.list_tasks()
    return render_template(
        "index.html",
        snap=snap,
        tasks=tasks,
        samples=list(config.SAMPLE_LOGS),
        workers=config.WORKER_IDS,
    )


def _parse_reconcile_pair() -> tuple[int, int, str]:
    """从 query string 解析两个对账编号；返回 (from, to, error)。"""
    raw_from = request.args.get("from", "")
    raw_to = request.args.get("to", "")
    try:
        frm = int(raw_from)
        to = int(raw_to)
    except (TypeError, ValueError):
        return 0, 0, "对账编号必须是 /metrics 给出的整数（archiver_reconcile_seq）"
    if frm < 0 or to < 0:
        return frm, to, "对账编号不能为负数"
    if frm > to:
        return frm, to, "起始编号应取自较早一次抓取，不能大于结束编号"
    return frm, to, ""


@app.route("/reconcile")
def reconcile_page():
    """值班对账页：输入两个对账编号，列出区间内生效的开工/发布/中断。"""
    snap = db.snapshot()  # 与 /metrics、首页同一 snapshot 语义，顺带得到最新编号
    raw_from = request.args.get("from", "")
    raw_to = request.args.get("to", "")
    recon = {
        "from_value": raw_from,
        "to_value": raw_to,
        "from_seq": None,
        "to_seq": None,
        "events": [],
        "count": 0,
        "counts": {},
        "error": "",
        "queried": False,
        "latest_seq": snap["reconcile_seq"],
    }
    if raw_from != "" or raw_to != "":
        frm, to, error = _parse_reconcile_pair()
        if error:
            recon["error"] = error
        else:
            result = db.query_reconcile(frm, to)
            recon.update(
                from_seq=frm,
                to_seq=to,
                events=result["events"],
                count=result["count"],
                counts=result["counts"],
                queried=True,
            )
    return render_template("reconcile.html", recon=recon, snap=snap)


@app.get("/api/reconcile")
def api_reconcile():
    """对账 JSON API：GET /api/reconcile?from=A&to=B，返回 (A,B] 事件流。"""
    frm_raw = request.args.get("from")
    to_raw = request.args.get("to")
    try:
        frm = int(frm_raw)
        to = int(to_raw)
    except (TypeError, ValueError):
        abort(400, "from and to must be integer reconcile numbers")
    if frm < 0 or to < 0 or frm > to:
        abort(400, "require 0 <= from <= to")
    return jsonify(db.query_reconcile(frm, to))


@app.route("/tasks", methods=["POST"])
def create_task_view():
    source = request.form.get("source_file", "")
    worker = request.form.get("worker_id") or None
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.create_task(source, worker)
    return redirect(url_for("index"))


@app.route("/download/<task_id>")
def download(task_id: str):
    task = db.get_task(task_id)
    if task is None or task["status"] != config.DONE or not task["artifact"]:
        abort(404, "artifact not published")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(task["artifact"]))
    if not os.path.isfile(path):
        abort(404, "artifact missing on disk")
    with open(path, "rb") as f:
        data = f.read()
    dl_name = os.path.basename(task["source_file"]) + ".gz"
    return Response(
        data,
        mimetype="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{dl_name}"'},
    )


# ---------------------------------------------------------------- JSON API（worker 与脚本使用）

@app.post("/api/workers/<worker_id>/register")
def api_register(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.register_worker(worker_id)
    return jsonify({"ok": True})


@app.post("/api/workers/<worker_id>/heartbeat")
def api_heartbeat(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.heartbeat(worker_id)
    return jsonify({"ok": True})


@app.post("/api/tasks")
def api_create_task():
    payload = request.get_json(force=True)
    source = payload.get("source_file", "")
    worker = payload.get("worker_id")
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    return jsonify(db.create_task(source, worker))


@app.post("/api/tasks/claim")
def api_claim():
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.heartbeat(worker_id)
    task = db.claim_task(worker_id)
    if task is None:
        return jsonify({"error": "no task"}), 404
    return jsonify(task)


@app.post("/api/tasks/<task_id>/finish")
def api_finish(task_id: str):
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    artifact = payload.get("artifact", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    # 只接受约定命名且确实存在的成品，防止伪造路径
    expected = f"{task_id}_"
    if not os.path.basename(artifact).startswith(expected):
        abort(400, "bad artifact name")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(artifact))
    if not os.path.isfile(path):
        abort(400, "artifact missing on disk")
    ok = db.publish_task(task_id, worker_id, os.path.basename(artifact))
    if not ok:
        abort(409, "task not in compressible state")
    return jsonify({"ok": True})


@app.get("/api/tasks")
def list_tasks():
    return jsonify(db.list_tasks())


@app.get("/api/snapshot")
def snapshot():
    return jsonify(db.snapshot())


@app.get("/health")
def health():
    return jsonify({"ok": True})


# ---------------------------------------------------------------- Prometheus

@app.get("/metrics")
def metrics():
    snap = db.snapshot()  # 与页面同一函数、同一时点语义
    lines = [
        "# HELP archiver_archived_total Total tasks published for download (persisted).",
        "# TYPE archiver_archived_total counter",
        f"archiver_archived_total {snap['archived_total']}",
        "# HELP archiver_reconcile_seq Reconciliation number: high-water mark of the "
        "persisted effective-event stream (start/publish/interrupt). It is read from "
        "the same committed snapshot as archived_total and inflight; query "
        "/reconcile?from=N&to=M for events in (N, M].",
        "# TYPE archiver_reconcile_seq gauge",
        f"archiver_reconcile_seq {snap['reconcile_seq']}",
        "# HELP archiver_inflight_tasks Tasks currently being compressed.",
        "# TYPE archiver_inflight_tasks gauge",
        f"archiver_inflight_tasks {snap['inflight']}",
        "# HELP archiver_pending_tasks Tasks waiting to be claimed.",
        "# TYPE archiver_pending_tasks gauge",
        f"archiver_pending_tasks {snap['pending']}",
        "# HELP archiver_interrupted_tasks Tasks interrupted by a killed worker.",
        "# TYPE archiver_interrupted_tasks gauge",
        f"archiver_interrupted_tasks {snap['interrupted']}",
        "# HELP archiver_done_tasks Tasks in DONE state.",
        "# TYPE archiver_done_tasks gauge",
        f"archiver_done_tasks {snap['done']}",
        "# HELP archiver_worker_up 1 if worker heartbeat is fresh, 0 if killed/stale.",
        "# TYPE archiver_worker_up gauge",
    ]
    for w in snap["workers"]:
        lines.append(
            f'archiver_worker_up{{worker_id="{w["worker_id"]}"}} '
            f"{1 if w['alive'] else 0}"
        )
    lines.append(
        "# HELP archiver_snapshot_timestamp_seconds Unix timestamp of this snapshot."
    )
    lines.append("# TYPE archiver_snapshot_timestamp_seconds gauge")
    lines.append(f"archiver_snapshot_timestamp_seconds {snap['timestamp']:.3f}")
    return Response("\n".join(lines) + "\n", mimetype="text/plain; version=0.0.4")


def create_app() -> Flask:
    ensure_sample_logs()
    db.get_conn()
    return app


if __name__ == "__main__":
    # threaded=True：值班页/对账查询与两个 worker 的心跳、认领、上报并发处理，
    # 对账短读不会堵住归档进程的 HTTP 交互（垫片服务器本身也是多线程）。
    create_app().run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        threaded=True,
    )
