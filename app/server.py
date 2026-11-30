"""Kubernetes Deployment 接管演练平台（Flask + SQLite）。

角色：
- pipeline（发布流水线）：交接前可发镜像、可改副本数；交接后只能单独换镜像，
  一旦发布单里带副本数，整单退回、镜像保持原样。
- autoscaler（扩缩容器）：先读取副本数并认领，流水线确认交接后才成为管理方，
  此后只有它能伸缩副本数。

认领有效性：认领时记录 (副本数, replica_gen)。任何一次成功的副本数写入都会令
replica_gen +1（即使数值改回原值也一样），因此“改了再改回”必须重新读取认领；
只换镜像不推进 replica_gen，认领继续有效。

滚动换镜像演练（rollout）：
- 流水线在 pipeline 标签页开局，沿用当前镜像与副本数 R（支持 1～20 个副本），
  旧 Pod 开局全部视为已就绪；填写新镜像、Pod 总量上限 max_pods、最低就绪数 min_ready。
- 每次“推进一步”只做一件事：创建一个新 Pod（pending）或让一个旧 Pod 开始终止
  （terminating）。两条红线全程守死：占用数 <= max_pods，就绪数 >= min_ready。
- 待就绪（pending）与终止中（terminating）的 Pod 都占名额；旧 Pod 一旦开始终止
  就不计入就绪，确认退出（exited）才腾名额。新 Pod 最多建到 R 个。
- 没有安全动作时步骤接口拒绝推进并给出在等哪类回报；回报只能逐个进行，
  重复回报、属于已结束/已重置演练的回报一律忽略，不推进当前演练。
- 新版就绪数达到 R 且旧 Pod 全部退出后，才把 Deployment 镜像更新为新镜像
  （只写镜像，不动副本数与 replica_gen）。
- 演练进行期间普通发布与伸缩一律冻结；演练状态持久化在 SQLite，服务重启后可继续。
"""

import os
import sqlite3
import uuid
from datetime import datetime, timezone

from flask import Flask, g, jsonify, render_template, request

DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "deploy.db"),
)

DEFAULT_IMAGE = "registry.example/app:1.0.0"
DEFAULT_REPLICAS = 3

# 滚动换镜像演练支持的副本数范围与 Pod 总量上限的 sanity 边界。
ROLLOUT_MIN_REPLICAS = 1
ROLLOUT_MAX_REPLICAS = 20
ROLLOUT_MAX_PODS_CAP = 100

SCHEMA = """
CREATE TABLE IF NOT EXISTS deployment (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    image TEXT NOT NULL,
    replicas INTEGER NOT NULL CHECK (replicas >= 0),
    manager TEXT NOT NULL CHECK (manager IN ('pipeline', 'autoscaler')),
    replica_gen INTEGER NOT NULL DEFAULT 0,
    claim_replicas INTEGER,
    claim_gen INTEGER,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    result TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rollout (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    run_id TEXT,
    status TEXT CHECK (status IN ('active', 'done')),
    old_image TEXT,
    new_image TEXT,
    initial_replicas INTEGER,
    max_pods INTEGER,
    min_ready INTEGER,
    started_at TEXT,
    finished_at TEXT
);

CREATE TABLE IF NOT EXISTS rollout_pods (
    run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    generation TEXT NOT NULL CHECK (generation IN ('old', 'new')),
    ord INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('ready', 'pending', 'terminating', 'exited')),
    PRIMARY KEY (run_id, name)
);
"""


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def get_db():
    if "db" not in g:
        conn = sqlite3.connect(DB_PATH, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        g.db = conn
    return g.db


def close_db(_exc=None):
    conn = g.pop("db", None)
    if conn is not None:
        conn.close()


def init_db():
    """建表并写入初始 Deployment 状态（已存在则不动）。"""
    conn = sqlite3.connect(DB_PATH, isolation_level=None)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        row = conn.execute("SELECT id FROM deployment WHERE id = 1").fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO deployment "
                "(id, image, replicas, manager, replica_gen, claim_replicas, claim_gen, updated_at) "
                "VALUES (1, ?, ?, 'pipeline', 0, NULL, NULL, ?)",
                (DEFAULT_IMAGE, DEFAULT_REPLICAS, now_utc()),
            )
            conn.execute(
                "INSERT INTO events (ts, actor, action, result, detail) "
                "VALUES (?, 'system', 'init', 'success', ?)",
                (now_utc(), f"演练初始化：镜像 {DEFAULT_IMAGE}，副本数 {DEFAULT_REPLICAS}，管理方=流水线"),
            )
        # 老版本数据库升级：补上单行 rollout 占位（无演练时 run_id 为 NULL）。
        conn.execute("INSERT OR IGNORE INTO rollout (id) VALUES (1)")
    finally:
        conn.close()


def log_event(conn, actor, action, result, detail):
    conn.execute(
        "INSERT INTO events (ts, actor, action, result, detail) VALUES (?, ?, ?, ?, ?)",
        (now_utc(), actor, action, result, detail),
    )


def claim_is_valid(row):
    return (
        row["claim_replicas"] is not None
        and row["claim_gen"] == row["replica_gen"]
        and row["claim_replicas"] == row["replicas"]
    )


def serialize(row):
    if row["claim_replicas"] is None:
        claim = None
    else:
        claim = {
            "replicas": row["claim_replicas"],
            "gen": row["claim_gen"],
            "valid": claim_is_valid(row),
        }
    return {
        "image": row["image"],
        "replicas": row["replicas"],
        "manager": row["manager"],
        "replica_gen": row["replica_gen"],
        "claim": claim,
        "updated_at": row["updated_at"],
    }


# ---------- 滚动换镜像演练：状态读取与安全动作推导 ----------


def get_rollout_row(conn):
    return conn.execute("SELECT * FROM rollout WHERE id = 1").fetchone()


def rollout_is_active(conn):
    row = get_rollout_row(conn)
    return row is not None and row["run_id"] is not None and row["status"] == "active"


def load_rollout(conn):
    """组装当前演练的完整视图；无演练（含已清理）返回 None。"""
    r = get_rollout_row(conn)
    if r is None or r["run_id"] is None:
        return None

    pods = conn.execute(
        "SELECT name, generation, ord, state FROM rollout_pods "
        "WHERE run_id = ? ORDER BY CASE generation WHEN 'old' THEN 0 ELSE 1 END, ord",
        (r["run_id"],),
    ).fetchall()
    pod_list = [dict(p) for p in pods]

    # 名额口径：exited 已腾出名额；pending / terminating 都仍占用。
    usage = sum(1 for p in pod_list if p["state"] != "exited")
    ready_count = sum(1 for p in pod_list if p["state"] == "ready")
    new_pod_count = sum(
        1 for p in pod_list if p["generation"] == "new" and p["state"] != "exited"
    )
    old_remaining = sum(
        1 for p in pod_list if p["generation"] == "old" and p["state"] != "exited"
    )
    old_ready = sum(
        1 for p in pod_list
        if p["generation"] == "old" and p["state"] == "ready"
    )
    pending_count = sum(1 for p in pod_list if p["state"] == "pending")
    terminating_count = sum(1 for p in pod_list if p["state"] == "terminating")

    max_pods = r["max_pods"]
    min_ready = r["min_ready"]
    replica_limit = r["initial_replicas"]
    active = r["status"] == "active"

    # 两条红线 + 新 Pod 数量上限，推导出唯一的安全动作；优先建新 Pod。
    can_create = (
        active
        and new_pod_count < replica_limit
        and usage + 1 <= max_pods
    )
    can_terminate = (
        active
        and old_ready > 0
        and ready_count - 1 >= min_ready
    )
    if can_create:
        safe_action = "create"
    elif can_terminate:
        safe_action = "terminate"
    else:
        safe_action = None

    wait_reason = None
    if active and safe_action is None:
        waiting = []
        if pending_count > 0:
            waiting.append(f"等待新 Pod 回报就绪（待就绪 {pending_count} 个）")
        if terminating_count > 0:
            waiting.append(f"等待终止中的旧 Pod 确认退出（终止中 {terminating_count} 个）")
        wait_reason = "；".join(waiting) if waiting else "暂无可推进的安全动作"

    return {
        "run_id": r["run_id"],
        "status": r["status"],
        "old_image": r["old_image"],
        "new_image": r["new_image"],
        "initial_replicas": replica_limit,
        "max_pods": max_pods,
        "min_ready": min_ready,
        "started_at": r["started_at"],
        "finished_at": r["finished_at"],
        "pods": pod_list,
        "usage": usage,
        "ready_count": ready_count,
        "new_pod_count": new_pod_count,
        "new_pod_limit": replica_limit,
        "old_remaining": old_remaining,
        "pending_count": pending_count,
        "terminating_count": terminating_count,
        "safe_action": safe_action,
        "wait_reason": wait_reason,
    }


def finalize_rollout_if_complete(conn):
    """旧 Pod 全部退出 => 演练完成，此刻才更新 Deployment 镜像。

    只写镜像，副本数与 replica_gen 保持不变，因此扩缩容器的认领不受影响。
    """
    view = load_rollout(conn)
    if view is None or view["status"] != "active" or view["old_remaining"] != 0:
        return
    if view["new_pod_count"] != view["initial_replicas"]:
        # 理论上不可达：旧 Pod 全部退出前必须先建满 R 个新 Pod。
        raise ApiError(500, "演练内部状态异常：旧 Pod 已清空但新 Pod 未建满")
    if view["ready_count"] != view["initial_replicas"]:
        raise ApiError(500, "演练内部状态异常：完成时就绪数不等于原副本数")

    ts = now_utc()
    conn.execute(
        "UPDATE rollout SET status='done', finished_at=? WHERE id=1", (ts,)
    )
    conn.execute(
        "UPDATE deployment SET image=?, updated_at=? WHERE id=1",
        (view["new_image"], ts),
    )
    log_event(
        conn, "rollout", "rollout-complete", "success",
        f"滚动换镜像演练完成：新版就绪 {view['ready_count']}/{view['initial_replicas']}，"
        f"旧 Pod 全部退出，Deployment 镜像更新为 {view['new_image']}"
        "（副本数与副本代次不变）",
    )


def fetch_state(conn):
    row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
    events = conn.execute(
        "SELECT ts, actor, action, result, detail FROM events ORDER BY id DESC LIMIT 30"
    ).fetchall()
    return {
        "deployment": serialize(row),
        "rollout": load_rollout(conn),
        "events": [dict(e) for e in events],
    }


def parse_release_payload(data):
    """返回 (image, replicas)，缺省为 None；校验失败抛 ApiError。"""
    if not isinstance(data, dict):
        raise ApiError(400, "请求体必须是 JSON 对象")

    image = None
    if "image" in data:
        image = data["image"]
        if not isinstance(image, str) or not image.strip():
            raise ApiError(400, "image 必须是非空字符串")
        image = image.strip()
        if len(image) > 200:
            raise ApiError(400, "image 长度不能超过 200")

    replicas = None
    if "replicas" in data:
        replicas = data["replicas"]
        if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
            raise ApiError(400, "replicas 必须是 >= 0 的整数")

    if image is None and replicas is None:
        raise ApiError(400, "发布单为空：至少要提交 image 或 replicas")

    return image, replicas


def create_app():
    app = Flask(__name__)
    app.teardown_appcontext(close_db)
    init_db()

    @app.errorhandler(ApiError)
    def handle_api_error(err):
        return jsonify({"ok": False, "error": err.message}), err.status

    # ---------- 页面 ----------

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/scaler")
    def scaler_page():
        return render_template("role.html", role="scaler")

    @app.get("/pipeline")
    def pipeline_page():
        return render_template("role.html", role="pipeline")

    # ---------- 状态查询 ----------

    @app.get("/api/state")
    def api_state():
        return jsonify({"ok": True, **fetch_state(get_db())})

    # ---------- 演练重置 ----------

    @app.post("/api/reset")
    def api_reset():
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE deployment SET image=?, replicas=?, manager='pipeline', "
                "replica_gen=0, claim_replicas=NULL, claim_gen=NULL, updated_at=? WHERE id=1",
                (DEFAULT_IMAGE, DEFAULT_REPLICAS, now_utc()),
            )
            conn.execute("DELETE FROM rollout_pods")
            conn.execute(
                "UPDATE rollout SET run_id=NULL, status=NULL, old_image=NULL, new_image=NULL, "
                "initial_replicas=NULL, max_pods=NULL, min_ready=NULL, "
                "started_at=NULL, finished_at=NULL WHERE id=1"
            )
            conn.execute("DELETE FROM events")
            log_event(
                conn, "system", "reset", "success",
                f"演练重置：镜像 {DEFAULT_IMAGE}，副本数 {DEFAULT_REPLICAS}，管理方=流水线",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 扩缩容器：读取并认领 ----------

    @app.post("/api/scaler/read")
    def api_scaler_read():
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            conn.execute(
                "UPDATE deployment SET claim_replicas=?, claim_gen=?, updated_at=? WHERE id=1",
                (row["replicas"], row["replica_gen"], now_utc()),
            )
            if row["manager"] == "autoscaler":
                detail = f"重新读取副本数={row['replicas']}（当前已是扩缩容器管理）"
            else:
                detail = f"读取副本数={row['replicas']} 并认领（代次 {row['replica_gen']}）"
            log_event(conn, "scaler", "read-claim", "success", detail)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 扩缩容器：伸缩副本（交接后才有权限；演练期间冻结） ----------

    @app.post("/api/scaler/scale")
    def api_scaler_scale():
        data = request.get_json(silent=True) or {}
        replicas = data.get("replicas")
        if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
            raise ApiError(400, "replicas 必须是 >= 0 的整数")

        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()

            if rollout_is_active(conn):
                log_event(
                    conn, "scaler", "scale", "rejected",
                    f"伸缩被拒：滚动换镜像演练进行中，伸缩已冻结（目标副本数={replicas}）",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "滚动换镜像演练进行中，伸缩被冻结，演练结束后自动恢复",
                    **fetch_state(conn),
                }), 409

            if row["manager"] != "autoscaler":
                log_event(
                    conn, "scaler", "scale", "rejected",
                    f"伸缩被拒：当前管理方=流水线，尚未完成交接（目标副本数={replicas}）",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "交接尚未完成，扩缩容器无权伸缩副本数",
                    **fetch_state(conn),
                }), 409

            conn.execute(
                "UPDATE deployment SET replicas=?, replica_gen=replica_gen+1, updated_at=? WHERE id=1",
                (replicas, now_utc()),
            )
            log_event(
                conn, "scaler", "scale", "success",
                f"副本数 {row['replicas']} -> {replicas}（代次 {row['replica_gen']} -> {row['replica_gen'] + 1}）",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 流水线：确认交接 ----------

    @app.post("/api/handover")
    def api_handover():
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            if row["manager"] == "autoscaler":
                log_event(conn, "pipeline", "handover", "rejected",
                          "交接被拒：扩缩容器已经是管理方")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "扩缩容器已经是管理方，无需重复交接",
                    **fetch_state(conn),
                }), 409

            if not claim_is_valid(row):
                if row["claim_replicas"] is None:
                    reason = "扩缩容器尚未读取并认领"
                else:
                    reason = (
                        f"认领已失效：认领时副本数={row['claim_replicas']}（代次 {row['claim_gen']}），"
                        f"当前副本数={row['replicas']}（代次 {row['replica_gen']}），需重新读取认领"
                    )
                log_event(conn, "pipeline", "handover", "rejected", f"交接被拒：{reason}")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": f"无有效认领，不能交接：{reason}",
                    **fetch_state(conn),
                }), 409

            # 交接：保留现有镜像与副本数，只切换管理方；此后只有扩缩容器能伸缩。
            conn.execute(
                "UPDATE deployment SET manager='autoscaler', claim_replicas=NULL, "
                "claim_gen=NULL, updated_at=? WHERE id=1",
                (now_utc(),),
            )
            log_event(
                conn, "pipeline", "handover", "success",
                f"交接完成：保留镜像 {row['image']}、副本数 {row['replicas']}，"
                "管理方切换为扩缩容器；此后流水线提交副本数将整单退回",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 流水线：发布 ----------

    @app.post("/api/pipeline/release")
    def api_pipeline_release():
        image, replicas = parse_release_payload(request.get_json(silent=True))
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()

            # 滚动换镜像演练进行中：普通发布冻结，镜像保持原样。
            if rollout_is_active(conn):
                log_event(
                    conn, "pipeline", "release", "rejected",
                    "发布被拒：滚动换镜像演练进行中，普通发布已冻结，演练结束后恢复",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "滚动换镜像演练进行中，普通发布被冻结，请先完成或重置演练",
                    **fetch_state(conn),
                }), 409

            # 交接后：发布单一旦带副本数，整单退回，镜像保持原样。
            if row["manager"] == "autoscaler" and replicas is not None:
                parts = [f"目标副本数={replicas}"]
                if image is not None:
                    parts.append(f"目标镜像={image}（一并退回，保持 {row['image']} 不变）")
                log_event(
                    conn, "pipeline", "release", "rejected",
                    "交接后流水线无权伸缩，整份发布单退回：" + "，".join(parts),
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "交接后只有扩缩容器能伸缩副本数，整份发布单已退回，镜像保持原样",
                    **fetch_state(conn),
                }), 409

            new_image = row["image"]
            changes = []
            if image is not None and image != row["image"]:
                new_image = image
                changes.append(f"镜像 {row['image']} -> {image}")
            elif image is not None:
                changes.append(f"镜像 {image} 无变化")

            if replicas is not None:
                # 无论数值是否与当前相同，提交副本数即推进代次，旧认领立即失效。
                conn.execute(
                    "UPDATE deployment SET image=?, replicas=?, replica_gen=replica_gen+1, updated_at=? WHERE id=1",
                    (new_image, replicas, now_utc()),
                )
                changes.append(
                    f"副本数 {row['replicas']} -> {replicas}"
                    f"（代次 {row['replica_gen']} -> {row['replica_gen'] + 1}，旧认领失效）"
                )
            else:
                conn.execute(
                    "UPDATE deployment SET image=?, updated_at=? WHERE id=1",
                    (new_image, now_utc()),
                )
                if row["claim_replicas"] is not None:
                    changes.append("仅换镜像，副本代次不变，扩缩容器认领继续有效")

            log_event(conn, "pipeline", "release", "success", "；".join(changes))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 滚动换镜像演练：开局 ----------

    @app.post("/api/rollout/start")
    def api_rollout_start():
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            raise ApiError(400, "请求体必须是 JSON 对象")

        image = data.get("image")
        if not isinstance(image, str) or not image.strip():
            raise ApiError(400, "image 必须是非空字符串")
        image = image.strip()
        if len(image) > 200:
            raise ApiError(400, "image 长度不能超过 200")

        max_pods = data.get("max_pods")
        if isinstance(max_pods, bool) or not isinstance(max_pods, int):
            raise ApiError(400, "max_pods 必须是整数")
        if not (1 <= max_pods <= ROLLOUT_MAX_PODS_CAP):
            raise ApiError(400, f"max_pods 必须在 1～{ROLLOUT_MAX_PODS_CAP} 之间")

        min_ready = data.get("min_ready")
        if isinstance(min_ready, bool) or not isinstance(min_ready, int):
            raise ApiError(400, "min_ready 必须是整数")

        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            if rollout_is_active(conn):
                log_event(conn, "rollout", "rollout-start", "rejected",
                          "开局被拒：已有进行中的滚动换镜像演练，请先完成或重置")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "已有进行中的滚动换镜像演练，不能重复开局",
                    **fetch_state(conn),
                }), 409

            row = conn.execute("SELECT * FROM deployment WHERE id=1").fetchone()
            replicas = row["replicas"]

            if not (ROLLOUT_MIN_REPLICAS <= replicas <= ROLLOUT_MAX_REPLICAS):
                log_event(
                    conn, "rollout", "rollout-start", "rejected",
                    f"开局被拒：当前副本数={replicas}，演练仅支持 "
                    f"{ROLLOUT_MIN_REPLICAS}～{ROLLOUT_MAX_REPLICAS} 个副本",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": (
                        f"当前副本数 {replicas} 不在演练支持范围 "
                        f"{ROLLOUT_MIN_REPLICAS}～{ROLLOUT_MAX_REPLICAS}，无法开局"
                    ),
                    **fetch_state(conn),
                }), 409

            if image == row["image"]:
                raise ApiError(400, "新镜像与当前镜像相同，无需滚动换镜像")
            if not (ROLLOUT_MIN_REPLICAS <= min_ready <= replicas):
                raise ApiError(400, f"min_ready 必须在 1～当前副本数（{replicas}）之间")

            # 预算可行性：开局就要建第一个新 Pod，必须有一个空余名额；
            # 且任意时刻都要能守住最低就绪线（max_pods 至少比 min_ready 多 1）。
            if max_pods < replicas + 1:
                log_event(
                    conn, "rollout", "rollout-start", "rejected",
                    f"开局被拒：预算无解，当前副本数={replicas}，max_pods={max_pods}，"
                    f"至少需要 {replicas + 1} 才有名额创建第一个新 Pod",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": (
                        f"预算无解：Pod 总量上限 {max_pods} 必须 >= 当前副本数+1"
                        f"（{replicas + 1}），否则没有名额创建第一个新 Pod"
                    ),
                    **fetch_state(conn),
                }), 409
            if max_pods < min_ready + 1:
                log_event(
                    conn, "rollout", "rollout-start", "rejected",
                    f"开局被拒：预算无解，min_ready={min_ready} 时 max_pods 至少为 "
                    f"{min_ready + 1}，否则终止旧 Pod 与创建新 Pod 无法兼顾",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": (
                        f"预算无解：最低就绪数 {min_ready} 要求 Pod 总量上限至少为 "
                        f"{min_ready + 1}"
                    ),
                    **fetch_state(conn),
                }), 409

            run_id = uuid.uuid4().hex
            ts = now_utc()
            # 单行演练表：新开局前清掉历史轮次的 Pod（查询都按 run_id 过滤，此处仅做整洁）。
            conn.execute("DELETE FROM rollout_pods")
            conn.execute(
                "INSERT INTO rollout "
                "(id, run_id, status, old_image, new_image, initial_replicas, "
                "max_pods, min_ready, started_at, finished_at) "
                "VALUES (1, ?, 'active', ?, ?, ?, ?, ?, ?, NULL) "
                "ON CONFLICT(id) DO UPDATE SET run_id=excluded.run_id, status='active', "
                "old_image=excluded.old_image, new_image=excluded.new_image, "
                "initial_replicas=excluded.initial_replicas, max_pods=excluded.max_pods, "
                "min_ready=excluded.min_ready, started_at=excluded.started_at, finished_at=NULL",
                (run_id, row["image"], image, replicas, max_pods, min_ready, ts),
            )
            # 旧 Pod 开局全部视为已就绪。
            conn.executemany(
                "INSERT INTO rollout_pods (run_id, name, generation, ord, state) "
                "VALUES (?, ?, 'old', ?, 'ready')",
                [(run_id, f"old-{i}", i) for i in range(1, replicas + 1)],
            )
            log_event(
                conn, "rollout", "rollout-start", "success",
                f"滚动换镜像演练开局：{row['image']} -> {image}，原副本数={replicas}，"
                f"Pod 总量上限={max_pods}，最低就绪数={min_ready}；"
                f"{replicas} 个旧 Pod 全部视为已就绪，新 Pod 最多建 {replicas} 个",
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 滚动换镜像演练：推进一步 ----------

    @app.post("/api/rollout/step")
    def api_rollout_step():
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            r = get_rollout_row(conn)
            if r is None or r["run_id"] is None or r["status"] != "active":
                log_event(conn, "rollout", "rollout-step", "rejected",
                          "推进被拒：当前没有进行中的滚动换镜像演练")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "当前没有进行中的滚动换镜像演练",
                    **fetch_state(conn),
                }), 409

            view = load_rollout(conn)
            if view["safe_action"] is None:
                log_event(
                    conn, "rollout", "rollout-step", "rejected",
                    f"推进被拒：{view['wait_reason']}（当前占用 {view['usage']}/"
                    f"{view['max_pods']}，就绪 {view['ready_count']}/{view['min_ready']}）",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": f"暂时没有安全动作：{view['wait_reason']}",
                    **fetch_state(conn),
                }), 409

            if view["safe_action"] == "create":
                # 红线复查，防止推导与写入之间出现任何偏差。
                if view["new_pod_count"] >= view["new_pod_limit"]:
                    raise ApiError(409, "新 Pod 已建到开局副本数上限")
                if view["usage"] + 1 > view["max_pods"]:
                    raise ApiError(409, "Pod 总量已达上限，不能再创建新 Pod")
                ord_no = view["new_pod_count"] + 1
                name = f"new-{ord_no}"
                conn.execute(
                    "INSERT INTO rollout_pods (run_id, name, generation, ord, state) "
                    "VALUES (?, ?, 'new', ?, 'pending')",
                    (r["run_id"], name, ord_no),
                )
                log_event(
                    conn, "rollout", "rollout-step", "success",
                    f"创建新 Pod {name}（待就绪）：占用 "
                    f"{view['usage']} -> {view['usage'] + 1}/{view['max_pods']}，"
                    f"就绪数保持 {view['ready_count']}（>= {view['min_ready']}）",
                )
            else:
                target = conn.execute(
                    "SELECT name FROM rollout_pods WHERE run_id=? AND generation='old' "
                    "AND state='ready' ORDER BY ord LIMIT 1",
                    (r["run_id"],),
                ).fetchone()
                if target is None:
                    raise ApiError(409, "没有可终止的已就绪旧 Pod")
                if view["ready_count"] - 1 < view["min_ready"]:
                    raise ApiError(409, "终止该旧 Pod 会击穿最低就绪数")
                conn.execute(
                    "UPDATE rollout_pods SET state='terminating' "
                    "WHERE run_id=? AND name=?",
                    (r["run_id"], target["name"]),
                )
                log_event(
                    conn, "rollout", "rollout-step", "success",
                    f"旧 Pod {target['name']} 开始终止（仍占名额，不再计入就绪）：就绪 "
                    f"{view['ready_count']} -> {view['ready_count'] - 1}"
                    f"（>= {view['min_ready']}），占用保持 {view['usage']}/{view['max_pods']}",
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    # ---------- 滚动换镜像演练：逐个回报就绪 / 退出 ----------

    @app.post("/api/rollout/report")
    def api_rollout_report():
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            raise ApiError(400, "请求体必须是 JSON 对象")
        run_id = data.get("run_id")
        name = data.get("name")
        result = data.get("result")
        if not isinstance(run_id, str) or not run_id:
            raise ApiError(400, "run_id 必须是非空字符串")
        if not isinstance(name, str) or not name:
            raise ApiError(400, "name 必须是非空字符串")
        if result not in ("ready", "exited"):
            raise ApiError(400, "result 只能是 'ready' 或 'exited'")

        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        try:
            r = get_rollout_row(conn)
            # 重置前 / 已结束演练的回报：没有当前演练或 run_id 对不上，一律忽略。
            if r is None or r["run_id"] is None:
                log_event(conn, "rollout", "rollout-report", "rejected",
                          f"回报被忽略：当前没有进行中的演练（Pod={name}）")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "当前没有进行中的演练，回报已忽略",
                    **fetch_state(conn),
                }), 409
            if run_id != r["run_id"]:
                log_event(
                    conn, "rollout", "rollout-report", "rejected",
                    f"回报被忽略：属于已结束或已重置演练的旧回报（Pod={name}）",
                )
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "该回报属于已结束或已重置的演练，已忽略，不推进当前演练",
                    **fetch_state(conn),
                }), 409
            if r["status"] != "active":
                log_event(conn, "rollout", "rollout-report", "rejected",
                          f"回报被忽略：演练已结束（Pod={name}）")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": "演练已结束，回报已忽略",
                    **fetch_state(conn),
                }), 409

            pod = conn.execute(
                "SELECT * FROM rollout_pods WHERE run_id=? AND name=?",
                (run_id, name),
            ).fetchone()
            if pod is None:
                log_event(conn, "rollout", "rollout-report", "rejected",
                          f"回报被忽略：当前演练中不存在 Pod={name}")
                conn.commit()
                return jsonify({
                    "ok": False,
                    "error": f"当前演练中不存在 Pod {name}",
                    **fetch_state(conn),
                }), 409

            before = load_rollout(conn)
            if result == "ready":
                if pod["state"] != "pending":
                    detail = (
                        f"就绪回报被忽略：{name} 当前状态={pod['state']}，"
                        "只有待就绪的新 Pod 可回报就绪（重复回报不推进演练）"
                    )
                    log_event(conn, "rollout", "rollout-report", "rejected", detail)
                    conn.commit()
                    return jsonify({
                        "ok": False,
                        "error": f"重复或非法回报：{name} 当前为 {pod['state']}，无需回报就绪",
                        **fetch_state(conn),
                    }), 409
                conn.execute(
                    "UPDATE rollout_pods SET state='ready' WHERE run_id=? AND name=?",
                    (run_id, name),
                )
                log_event(
                    conn, "rollout", "rollout-report", "success",
                    f"新 Pod {name} 回报就绪：就绪数 {before['ready_count']} -> "
                    f"{before['ready_count'] + 1}（>= {before['min_ready']}）",
                )
            else:
                if pod["state"] != "terminating":
                    detail = (
                        f"退出回报被忽略：{name} 当前状态={pod['state']}，"
                        "只有终止中的旧 Pod 可确认退出（重复回报不推进演练）"
                    )
                    log_event(conn, "rollout", "rollout-report", "rejected", detail)
                    conn.commit()
                    return jsonify({
                        "ok": False,
                        "error": f"重复或非法回报：{name} 当前为 {pod['state']}，无需确认退出",
                        **fetch_state(conn),
                    }), 409
                conn.execute(
                    "UPDATE rollout_pods SET state='exited' WHERE run_id=? AND name=?",
                    (run_id, name),
                )
                log_event(
                    conn, "rollout", "rollout-report", "success",
                    f"旧 Pod {name} 确认退出并腾出名额：占用 {before['usage']} -> "
                    f"{before['usage'] - 1}/{before['max_pods']}",
                )

            finalize_rollout_if_complete(conn)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return jsonify({"ok": True, **fetch_state(conn)})

    return app


app = create_app()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
