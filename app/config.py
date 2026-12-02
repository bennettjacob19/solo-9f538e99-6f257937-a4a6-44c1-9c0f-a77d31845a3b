"""运行期配置：全部可通过环境变量覆盖，便于容器编排。"""
import os

DATA_DIR = os.environ.get("ARCHIVER_DATA", "/data")
DB_PATH = os.path.join(DATA_DIR, "state", "archiver.db")
ARTIFACT_DIR = os.path.join(DATA_DIR, "artifacts")
SAMPLE_DIR = os.path.join(DATA_DIR, "samples")
TMP_DIR = os.path.join(DATA_DIR, "tmp")

# worker 心跳超过该秒数即视为被强停，其在途任务转 INTERRUPTED
HEARTBEAT_TIMEOUT = float(os.environ.get("HEARTBEAT_TIMEOUT", "10"))

# 样例轮转日志：文件名 -> 行数（每行约 120 字节）
SAMPLE_LOGS = {
    "app.log.1": 2000,        # 约 0.2 MB，几秒内可压缩完
    "app.log.2": 20000,       # 约 2.4 MB
    "app.log.3": 60000,       # 约 7.2 MB，压缩期间强停可稳定复现中断
}

WORKER_IDS = ("archiver-1", "archiver-2")

# 状态枚举
PENDING = "PENDING"
COMPRESSING = "COMPRESSING"
DONE = "DONE"
INTERRUPTED = "INTERRUPTED"

# 对账事件类型（只记录实际生效的状态变化，重复上报不产生事件）
EVENT_START = "START"            # worker 认领任务：PENDING -> COMPRESSING（开工）
EVENT_PUBLISH = "PUBLISH"        # 成品原子落盘后发布：COMPRESSING -> DONE（发布）
EVENT_INTERRUPT = "INTERRUPT"    # 僵尸回收：COMPRESSING -> INTERRUPTED（中断）

EVENT_LABELS = {
    EVENT_START: "开工",
    EVENT_PUBLISH: "发布",
    EVENT_INTERRUPT: "中断",
}
