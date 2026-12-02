# 日志归档值班台（Flask + 双归档进程 + Docker Compose）

值班员需要知道：有几份日志成品已可下载（累计归档数）、几份还在压缩（在途数）。
本项目用 Flask 提供网页与 API，两个相互独立的归档进程把样例轮转日志压成 gzip，
进程可分别强停（`kill`）或重启，页面可下载成品并查看 Prometheus 指标。

## 架构

```
浏览器/值班员 ──HTTP──▶ web (Flask, :8000)
                         │  SQLite（/data/state/archiver.db，WAL）
                         │  成品 /data/artifacts，半成品 /data/tmp，样例 /data/samples
            ▲            ▲
            │ HTTP 心跳/领任务/上报
   archiver-1        archiver-2      （两个独立容器，可分别 kill/start）
```

- 状态全部集中在 web 的 SQLite 中，worker **无状态**，只通过 HTTP 交互；
  因此对 worker 发 SIGKILL（等价 `docker compose kill`）不会留下锁或脏内存状态。
- worker 每 2s 发一次心跳；web 在**任何抓取**（页面/API/metrics/下发任务）前
  先执行僵尸回收：心跳超过 `HEARTBEAT_TIMEOUT`（默认 10s）的 worker，其
  `COMPRESSING` 任务转为 `INTERRUPTED` 并立即从在途数剔除，半成品 `.tmp`
  被清理；另一个 worker 的任务不受影响。
- 成品先写 `tmp/<id>.gz.tmp`，gzip 完成后 `os.replace` 原子改名到
  `artifacts/`，再上报发布；下载端只会看到完整 gzip。

## 关键语义与实现位置

| 需求 | 实现 |
| --- | --- |
| 累计数与在途数取自同一时点 | `app/db.py::snapshot()` 持锁后先回收、再在同一事务语义下读取 `counters.archived_total`、在途计数与对账编号 `reconcile_seq`；页面与 `/metrics` 共用该函数，metrics 另输出 `archiver_snapshot_timestamp_seconds` 标明快照时间 |
| 每次抓取带对账编号，且与累计/在途同源 | `/metrics` 新增 `archiver_reconcile_seq`（gauge），值为持久事件流 `reconcile_events.seq` 的高水位；与 `archiver_archived_total`、`archiver_inflight_tasks` 在同一次 `snapshot()` 的同一连接/锁内读取 |
| 两个编号之间的开工/发布/中断按生效顺序列全 | `app/db.py::query_reconcile()` 查 `seq > A AND seq <= B`（前一个之后、到后一个为止），`GET /reconcile?from=A&to=B` 值班页与 `GET /api/reconcile` JSON 共用；每行含类型（START/PUBLISH/INTERRUPT）、任务号、归档进程、时间、样例与备注 |
| 只记实际生效的变化，重复上报不添记录 | 三类事件都与状态更新在**同一 SQLite 事务**内写入：认领成功才写 START（条件 UPDATE rowcount=0/唯一索引冲突则回滚不写）；首次发布计数 +1 同事务写 PUBLISH，重复 finish 走 DONE 幂等分支直接返回；僵尸回收只对本次真正 `COMPRESSING→INTERRUPTED` 的任务写 INTERRUPT |
| 两次抓取在途数相同但任务换了也能对账 | 事件流记录每次轮换：如抓取 A 时 X 在压缩（编号 N），A 之后 X 发布、Y 开工，抓取 B 在途仍为 1（编号 M）；查 `(N,M]` 即得 `X 的 PUBLISH → Y 的 START`。同一任务在两抓之间开工又结束，其 START 与 PUBLISH 两条都会在区间内 |
| 重启后原编号仍可查账 | 事件表与任务/计数同在 `/data/state/archiver.db`（WAL，命名卷 `archiver-data`），seq 用 `AUTOINCREMENT` 单调持久；web 重启后旧区间查询结果逐行一致。查询只做短读并走同一把进程锁，不阻塞 worker 的心跳/认领/上报；worker 对 web 短暂不可用（含 web 重启）的请求失败会重试，发布幂等 |
| 开放下载时才计入累计，且每任务只计一次 | `app/db.py::publish_task()` 用条件 `UPDATE ... WHERE status='COMPRESSING'` 发布，仅首次发布对计数器 +1；重复 finish 幂等返回 200 且不重复计数（实测第 3、10 组） |
| 重启后保留累计数 | 计数与任务均落 SQLite，容器共享命名卷 `archiver-data`；worker/web 重启均不丢（实测第 6、7、12 组） |
| 强停未发布任务标为中断，下次抓取即在途剔除 | `app/db.py::_reap_dead_workers()` + `app/web.py::_reap_before_read`（实测第 4 组），回收同时写 INTERRUPT 对账事件 |
| 另一进程照常压缩 | worker 只认领 `worker_id IS NULL OR = 自己` 的 PENDING 任务，部分唯一索引保证每 worker 至多一个在途任务；实测强停 archiver-1 后 archiver-2 正常发布；对账查询并发压测期间两个进程各完成一个任务（第 12 组） |
| 成品下载 | `GET /download/<task_id>`，仅 DONE 任务可下载，文件名 `<源日志>.gz` |
| Prometheus | `GET /metrics`：`archiver_archived_total`(counter)、`archiver_reconcile_seq`(对账编号/gauge)、`archiver_inflight_tasks`/`pending`/`interrupted`/`done`(gauge)、`archiver_worker_up{worker_id}`、快照时间戳 |

## 运行方式（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面上选择样例轮转日志与目标进程（或“任意空闲进程”）下发压缩任务。
两个归档进程独立控制：

```bash
docker compose kill archiver-1      # 强停（SIGKILL），其在途任务在下次抓取时标 INTERRUPTED
docker compose start archiver-1     # 重启，累计数保留，可继续领新任务
docker compose logs -f archiver-2
```

> worker 显式配置 `restart: "no"`：强停后保持停止，由值班员显式启动，
> 才能真实演示“强停/重启”语义。

样例日志在 web 首次启动时幂等生成于 `/data/samples`：
`app.log.1`（小，秒成）、`app.log.2`（中）、`app.log.3`（大，压缩持续数秒，
便于在压缩中途强停复现中断）。

## 对账查账（两个对账编号）

值班台要回答的问题：**两次抓取的在途数都是 1，但中间可能“一份刚归档、另一份
刚开工”**——只看在途数无法发现任务轮换。为此：

1. `/metrics` 每个快照输出 `archiver_reconcile_seq <N>`，值班首页卡片与
   `/api/snapshot` 的 `reconcile_seq` 同值。`N` 是持久事件流
   `reconcile_events` 的序号高水位，与累计归档数、在途数来自同一次快照的
   同一状态。
2. 在第一次抓取时记下编号 `A`，第二次抓取时记下 `B`（正常 `A ≤ B`；没有
   任何有效变化时 `A == B`）。
3. 打开值班首页的“对账查账”表单，或直接访问：

   ```
   http://localhost:8000/reconcile?from=A&to=B
   http://localhost:8000/api/reconcile?from=A&to=B      # JSON
   ```

   返回区间 **`A < seq ≤ B`**（前一个编号之后、到后一个编号为止）的事件，
   按 seq 升序（生效顺序），每行注明：

   | 类型 | 含义 | 触发点 |
   | --- | --- | --- |
   | `START`（开工） | worker 成功认领，`PENDING → COMPRESSING` | `claim_task()` 同事务写事件 |
   | `PUBLISH`（发布） | gzip 原子落盘后首次发布，`COMPRESSING → DONE`，累计 +1 | `publish_task()` 同事务写事件 |
   | `INTERRUPT`（中断） | 心跳超时回收，`COMPRESSING → INTERRUPTED` | `_reap_dead_workers()` 同事务写事件 |

   每行带任务号 `task_id` 与归档进程 `worker_id`（`archiver-1`/`archiver-2`）、
   生效时间、样例文件名与备注（发布时为成品文件名）。

语义保证：

- **只记实际生效的变化**：事件与状态更新、计数递增在同一 SQLite 事务提交；
  重复 finish 幂等返回 200、重复回收无 COMPRESSING 行，都不会产生事件。
- **区间完整**：同一任务在两次抓取之间先开工后结束，`START` 与 `PUBLISH`
  两条都会落在区间内；一批回收多个任务时按进程/任务顺序连续编号。
- **重启可查**：事件流持久化在 `archiver-data` 卷的同一个 SQLite 中，
  `docker compose restart web` 或重建容器后，旧编号区间逐行可查。
- **查询不影响归档**：对账是短读，与 worker 上报共用 web 进程内锁但临界区
  极短；web 以 `threaded=True` 运行，对账页面/API 并发查询时两个 worker
  照常心跳、认领、压缩、发布（e2e 第 12 组实测）。

快速手工演示“在途数相同但任务换了”：下发 `app.log.3` 给 archiver-2，
压缩中记录编号 A 与在途任务 X；等 X 发布后再下发 `app.log.3` 给
archiver-1，压缩中记录编号 B 与在途任务 Y——两次在途数都是 1，
`/reconcile?from=A&to=B` 会依次显示 `X 的发布（archiver-2）` 与
`Y 的开工（archiver-1）`。

## 本机验证（无 Docker 环境的替代方案）

本仓库交付目标是 Docker Compose + 真 Flask（`requirements.txt`）。
若当前机器没有 Docker/pip（如开发沙箱），可借助 `tests/shim/flask.py`
——一个仅用标准库实现的 Flask 兼容垫片（不打入镜像，见 `.dockerignore`），
应用代码仍保持 `from flask import ...` 的真实写法不变：

```bash
python3 tests/run_e2e.py
```

该脚本会启动真实的 `app.web` 与两个 `app.worker` 子进程，覆盖 12 组场景
共 68 项断言：正常压缩与下载、重复发布幂等、压缩中 SIGKILL→中断→在途剔除、
另一进程不受影响、worker 重启保留计数、web 重启 SQLite 持久化、metrics
同源、值班页面渲染，以及对账编号同源/`(A,B]` 边界/重复上报不添记录、
**在途数相同但任务轮换的对账还原**、**同一任务区间内开工又结束列全**、
**web 二次重启后旧编号查账一致**、对账查询并发压测期间两个进程照常归档。

默认使用垫片运行；若本机装有真 Flask（与镜像同版本 `Flask==3.1.0`），
可用 `REAL_FLASK_DIR=<含 flask 的目录>` 让同一套脚本改走真 Flask + 真
Jinja + 多线程 Werkzeug 服务（本仓库开发时已分别在垫片与
Flask 3.1.0/Jinja 3.1.6 下各跑一遍，均为 68/68 通过）：

```bash
python3 tests/run_e2e.py                                  # 垫片路径
REAL_FLASK_DIR=/tmp/pylibs python3 tests/run_e2e.py        # 真 Flask 路径
```

> 说明：测试使用独立的 `tests/localdata/`（已被 `.gitignore`/`.dockerignore`
> 排除），每次运行先清空，不影响 Docker 卷 `/data`。

## 目录

```
app/
  config.py     环境变量配置、状态枚举与对账事件类型
  db.py         SQLite 持久层、僵尸回收、同一时点快照、对账事件流与区间查询
  samples.py    样例轮转日志幂等生成与路径白名单
  worker.py     无状态归档进程（心跳/认领/分块 gzip/原子发布/失败重试）
  web.py        Flask 路由：值班页、对账页/API、JSON API、下载、/metrics、/health
  templates/
    index.html      值班台首页（指标卡片含对账编号、两个编号的查账入口）
    reconcile.html  对账查账页（输入 A/B，按生效顺序列出事件）
tests/
  shim/flask.py  本机无 Flask 时的兼容垫片（不进镜像；含 request.args 子集）
  run_e2e.py    端到端实测脚本（12 组 68 项断言，支持 REAL_FLASK_DIR）
Dockerfile  docker-compose.yml  requirements.txt
```

## 已知边界 / 未完成项

- 交付沙箱**没有 Docker 引擎**（无 docker/podman 二进制、无 `/var/run/docker.sock`、
  无 sudo、用户命名空间被禁），因此未能在真实 `docker compose up` 内启动；
  已用官方 Compose v2.32.4 二进制执行 `docker-compose config` 校验
  `docker-compose.yml`（三服务、命名卷、端口、健康检查、build 上下文均正确），
  并用 `requirements.txt` 同款 `Flask==3.1.0` 在本机以真 Flask + 两个真实
  worker 子进程跑通全部 68 项断言（含两次 web 重启与并发查询）。首次在有
  Docker 的环境运行时建议先 `docker compose config` 再 `docker compose up --build`，
  并按上文“快速手工演示”核对一次对账流程。
- 中断任务（INTERRUPTED）按需求只做标记，不自动重跑；需要时可对同一
  样例日志重新下发任务（会生成新任务并正常计数、产生新的 START/PUBLISH）。
- 对账事件流只增不删，会随任务量线性增长；值班内网演示规模下无需清理，
  若长期运行可后续加按时间归档/裁剪（当前未做）。
- 垫片 `tests/shim/flask.py` 仅实现本项目用到的 Flask/Jinja 子集
  （本次补充了 `request.args` 与 `run(threaded=...)` 兼容），不是通用
  替代品；生产路径使用 `requirements.txt` 中的 Flask 3.x。
- 内置开发服务器（Flask `app.run(threaded=True)` / wsgiref 垫片）适合演示
  与值班内网场景；高并发生产部署应换 gunicorn/uwsgi（镜像可直接改 command）。
```
