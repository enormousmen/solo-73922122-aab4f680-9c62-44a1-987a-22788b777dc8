"""接管演练端到端自测脚本（标准库实现，无需第三方依赖）。

用法：
    python tests/selftest.py [BASE_URL]

默认对 http://127.0.0.1:8000 执行全流程断言，覆盖：
1. 初始状态与重置
2. 交接前扩缩容器伸缩被拒
3. 读取认领 → 有效
4. 流水线改副本数（含改回原值）→ 认领失效，必须重新认领
5. 只换镜像 → 认领保持有效
6. 无有效认领先交接 → 拒绝
7. 重新认领 → 交接成功，保留镜像与副本数
8. 迟到发布：带副本数整单退回且镜像不变
9. 交接后只换镜像照常生效
10. 交接后扩缩容器伸缩成功，流水线再发副本仍被拒
11. 滚动换镜像演练：开局校验、预算无解拒绝、单步推进、两条红线、
    逐个回报、重复/陈旧回报忽略、冻结普通发布与伸缩、完成后才更新镜像、重置清理
"""

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

PASSED = 0
FAILED = 0


def call(method, path, payload=None, expect_status=None):
    url = BASE + path
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            status = resp.status
            raw = resp.read().decode()
    except urllib.error.HTTPError as e:
        status = e.code
        raw = e.read().decode()
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        body = {"_raw": raw[:200]}
    if expect_status is not None and status != expect_status:
        raise AssertionError(f"{method} {path} 期望 HTTP {expect_status}，实际 {status}：{body}")
    return status, body


def check(name, cond, detail=""):
    global PASSED, FAILED
    if cond:
        PASSED += 1
        print(f"  ✅ {name}")
    else:
        FAILED += 1
        print(f"  ❌ {name} {detail}")


def section(title):
    print(f"\n=== {title} ===")


def main():
    section("0. 重置演练")
    _, body = call("POST", "/api/reset", {}, 200)
    d = body["deployment"]
    check("初始管理方=pipeline", d["manager"] == "pipeline", str(d))
    check("初始副本数=3", d["replicas"] == 3, str(d))
    check("初始无认领", d["claim"] is None, str(d))
    check("初始代次=0", d["replica_gen"] == 0, str(d))
    image_v1 = d["image"]

    section("1. 交接前扩缩容器无权伸缩（被拒且状态不变）")
    status, body = call("POST", "/api/scaler/scale", {"replicas": 5}, 409)
    check("伸缩返回 409", status == 409)
    check("拒绝后副本数仍为 3", body["deployment"]["replicas"] == 3)
    check("拒绝后管理方仍为 pipeline", body["deployment"]["manager"] == "pipeline")

    section("2. 扩缩容器读取并认领")
    _, body = call("POST", "/api/scaler/read", {}, 200)
    d = body["deployment"]
    check("认领副本数=3", d["claim"] and d["claim"]["replicas"] == 3, str(d["claim"]))
    check("认领有效", d["claim"] and d["claim"]["valid"] is True)

    section("3. 流水线改副本数 3→4：认领失效（代次推进）")
    _, body = call("POST", "/api/pipeline/release", {"replicas": 4}, 200)
    d = body["deployment"]
    check("副本数=4", d["replicas"] == 4)
    check("代次推进到 1", d["replica_gen"] == 1)
    check("认领标记为失效", d["claim"] and d["claim"]["valid"] is False)

    section("4. 无有效认领先交接：拒绝")
    status, body = call("POST", "/api/handover", {}, 409)
    check("交接返回 409", status == 409)
    check("管理方仍为 pipeline", body["deployment"]["manager"] == "pipeline")

    section("5. 改回原值 4→3：认领仍然失效（改回也必须重新认领）")
    _, body = call("POST", "/api/pipeline/release", {"replicas": 3}, 200)
    d = body["deployment"]
    check("副本数回到 3", d["replicas"] == 3)
    check("代次继续推进到 2", d["replica_gen"] == 2)
    check("旧认领仍失效", d["claim"] and d["claim"]["valid"] is False)

    section("6. 重新读取认领，然后只换镜像：认领继续有效")
    _, body = call("POST", "/api/scaler/read", {}, 200)
    check("重新认领且有效", body["deployment"]["claim"]["valid"] is True)
    image_v2 = "registry.example/app:2.0.0"
    _, body = call("POST", "/api/pipeline/release", {"image": image_v2}, 200)
    d = body["deployment"]
    check("镜像已更新", d["image"] == image_v2, d["image"])
    check("副本数保持 3", d["replicas"] == 3)
    check("代次保持 2（未推进）", d["replica_gen"] == 2)
    check("认领仍然有效", d["claim"] and d["claim"]["valid"] is True)

    section("7. 流水线确认交接：保留镜像与副本数")
    _, body = call("POST", "/api/handover", {}, 200)
    d = body["deployment"]
    check("管理方切换为 autoscaler", d["manager"] == "autoscaler", str(d))
    check("交接保留镜像", d["image"] == image_v2)
    check("交接保留副本数 3", d["replicas"] == 3)
    check("交接后认领记录清空", d["claim"] is None)

    section("8. 迟到发布①：只换镜像 → 照常生效")
    image_v3 = "registry.example/app:2.1.0"
    _, body = call("POST", "/api/pipeline/release", {"image": image_v3}, 200)
    check("镜像更新为 2.1.0", body["deployment"]["image"] == image_v3)
    check("副本数仍为 3", body["deployment"]["replicas"] == 3)

    section("9. 迟到发布②：带副本数 → 整单退回，镜像保持原样")
    status, body = call(
        "POST",
        "/api/pipeline/release",
        {"image": "registry.example/app:9.9.9", "replicas": 7},
        409,
    )
    d = body["deployment"]
    check("发布返回 409", status == 409)
    check("镜像保持 2.1.0（未被发布单改动）", d["image"] == image_v3, d["image"])
    check("副本数保持 3", d["replicas"] == 3)
    check("管理方仍为 autoscaler", d["manager"] == "autoscaler")

    section("10. 迟到发布③：只带副本数无镜像 → 同样整单退回")
    status, body = call("POST", "/api/pipeline/release", {"replicas": 9}, 409)
    check("返回 409 且副本数仍为 3", status == 409 and body["deployment"]["replicas"] == 3)

    section("11. 交接后扩缩容器独占伸缩权")
    _, body = call("POST", "/api/scaler/scale", {"replicas": 5}, 200)
    d = body["deployment"]
    check("扩缩容器伸缩成功：副本数=5", d["replicas"] == 5)
    check("伸缩推进代次", d["replica_gen"] == 3)
    status, body = call("POST", "/api/pipeline/release", {"replicas": 2}, 409)
    check("流水线再发副本仍被拒且副本数=5", status == 409 and body["deployment"]["replicas"] == 5)

    section("12. 参数校验")
    status, _ = call("POST", "/api/pipeline/release", {}, 400)
    check("空发布单 400", status == 400)
    status, _ = call("POST", "/api/pipeline/release", {"replicas": -1}, 400)
    check("负数副本数 400", status == 400)
    status, _ = call("POST", "/api/scaler/scale", {"replicas": "x"}, 400)
    check("非整数副本数 400", status == 400)

    section("13. 页面可访问")
    for path in ("/", "/scaler", "/pipeline"):
        status, _ = call("GET", path)
        check(f"GET {path} → 200", status == 200)

    # ========== 滚动换镜像演练 ==========

    def pod(ro, name):
        for p in ro["pods"]:
            if p["name"] == name:
                return p
        return None

    def assert_lines(ro, max_pods, min_ready):
        check(f"占用 {ro['usage']} <= 上限 {max_pods}", ro["usage"] <= max_pods, str(ro))
        check(f"就绪 {ro['ready_count']} >= 底线 {min_ready}", ro["ready_count"] >= min_ready, str(ro))
        check(f"新 Pod 数 {ro['new_pod_count']} <= 开局副本数 {ro['initial_replicas']}",
              ro["new_pod_count"] <= ro["initial_replicas"], str(ro))

    section("14. 滚动演练：重置到干净状态并校验开局参数")
    _, body = call("POST", "/api/reset", {}, 200)
    check("重置后无演练", body["rollout"] is None, str(body["rollout"]))
    d = body["deployment"]
    old_image = d["image"]  # registry.example/app:1.0.0，副本数 3
    new_image = "registry.example/app:2.0.0"

    status, _ = call("POST", "/api/rollout/start",
                     {"image": new_image, "max_pods": 3, "min_ready": 3}, 409)
    check("max_pods=R（无空名额）→ 预算无解 409", status == 409)
    status, _ = call("POST", "/api/rollout/start",
                     {"image": new_image, "max_pods": 3, "min_ready": 2}, 409)
    check("max_pods<min_ready+1 → 预算无解 409", status == 409)
    status, _ = call("POST", "/api/rollout/start",
                     {"image": new_image, "max_pods": 0, "min_ready": 1}, 400)
    check("max_pods 越界 → 400", status == 400)
    status, _ = call("POST", "/api/rollout/start",
                     {"image": new_image, "max_pods": 4, "min_ready": 0}, 400)
    check("min_ready=0 → 400", status == 400)
    status, _ = call("POST", "/api/rollout/start",
                     {"image": new_image, "max_pods": 4, "min_ready": 4}, 400)
    check("min_ready>R → 400", status == 400)
    status, _ = call("POST", "/api/rollout/start",
                     {"image": old_image, "max_pods": 4, "min_ready": 2}, 400)
    check("新镜像与当前相同 → 400", status == 400)
    status, body = call("GET", "/api/state")
    check("被拒开局后仍无演练", body["rollout"] is None and body["deployment"]["image"] == old_image)

    section("15. 滚动演练：开局（R=3, max_pods=4, min_ready=3）与初始视图")
    _, body = call("POST", "/api/rollout/start",
                   {"image": new_image, "max_pods": 4, "min_ready": 3}, 200)
    ro = body["rollout"]
    run_id = ro["run_id"]
    check("演练状态 active", ro["status"] == "active")
    check("开局 3 个旧 Pod 全部 ready",
          [pod(ro, f"old-{i}")["state"] for i in (1, 2, 3)] == ["ready"] * 3)
    check("开局占用=3", ro["usage"] == 3, str(ro))
    check("开局就绪=3", ro["ready_count"] == 3, str(ro))
    check("开局无新 Pod", ro["new_pod_count"] == 0)
    check("首个安全动作=create", ro["safe_action"] == "create", ro["safe_action"])
    check("Deployment 镜像开局不变", body["deployment"]["image"] == old_image)

    section("16. 滚动演练：普通发布与伸缩冻结")
    status, body = call("POST", "/api/pipeline/release", {"image": "registry.example/app:9.9.9"}, 409)
    check("演练中普通发布 409", status == 409)
    check("冻结期间镜像不变", body["deployment"]["image"] == old_image)
    status, body = call("POST", "/api/scaler/scale", {"replicas": 5}, 409)
    check("演练中伸缩 409", status == 409 and body["deployment"]["replicas"] == 3)

    section("17. 滚动演练：建满新 Pod 前逐步推进（max_pods=4 时建一个即到顶）")
    _, body = call("POST", "/api/rollout/step", {}, 200)
    ro = body["rollout"]
    check("第 1 步创建 new-1=pending", pod(ro, "new-1")["state"] == "pending")
    check("占用 3→4", ro["usage"] == 4 and ro["ready_count"] == 3, str(ro))
    assert_lines(ro, 4, 3)
    check("到顶后无安全动作", ro["safe_action"] is None, ro["safe_action"])
    check("提示在等新 Pod 就绪", "就绪" in ro["wait_reason"], ro["wait_reason"])
    status, body = call("POST", "/api/rollout/step", {}, 409)
    check("无安全动作时推进被拒 409", status == 409)
    check("拒绝后状态不变", body["rollout"]["usage"] == 4)

    section("18. 滚动演练：重复/非法回报被忽略，不推进演练")
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "new-1", "result": "exited"}, 409)
    check("pending Pod 回报 exited → 409", status == 409)
    check("非法回报后 new-1 仍 pending", pod(body["rollout"], "new-1")["state"] == "pending")
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "old-1", "result": "ready"}, 409)
    check("已就绪旧 Pod 重复回报就绪 → 409", status == 409)
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "ghost-9", "result": "ready"}, 409)
    check("不存在的 Pod → 409", status == 409)

    section("19. 滚动演练：回报 new-1 就绪 → 可终止旧 Pod（守就绪底线）")
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "new-1", "result": "ready"}, 200)
    ro = body["rollout"]
    check("new-1 就绪后就绪=4", ro["ready_count"] == 4, str(ro))
    check("占用仍=4（待就绪才占名额，就绪也占）", ro["usage"] == 4)
    check("安全动作变为 terminate", ro["safe_action"] == "terminate", ro["safe_action"])
    _, body = call("POST", "/api/rollout/step", {}, 200)
    ro = body["rollout"]
    check("第 2 步 old-1 开始终止", pod(ro, "old-1")["state"] == "terminating")
    check("终止即掉就绪：4→3", ro["ready_count"] == 3, str(ro))
    check("终止中仍占名额：占用保持 4", ro["usage"] == 4)
    assert_lines(ro, 4, 3)
    check("此时无安全动作", ro["safe_action"] is None)
    check("提示在等旧 Pod 退出", "退出" in ro["wait_reason"], ro["wait_reason"])

    section("20. 滚动演练：终止中重复确认退出不生效；确认后腾出名额")
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "old-2", "result": "exited"}, 409)
    check("未终止的旧 Pod 确认退出 → 409", status == 409)
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "old-1", "result": "exited"}, 200)
    ro = body["rollout"]
    check("old-1 已退出", pod(ro, "old-1")["state"] == "exited")
    check("退出腾出名额：占用 4→3", ro["usage"] == 3, str(ro))
    check("退出不影响就绪数（仍为 3）", ro["ready_count"] == 3)
    check("又可创建新 Pod", ro["safe_action"] == "create")

    section("21. 滚动演练：走完剩余替换（new-2、new-3 与 old-2、old-3）")
    _, body = call("POST", "/api/rollout/step", {}, 200)  # 建 new-2
    ro = body["rollout"]
    check("new-2 pending", pod(ro, "new-2")["state"] == "pending" and ro["usage"] == 4)
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "new-2", "result": "ready"}, 200)
    ro = body["rollout"]
    check("new-2 就绪，就绪=4", ro["ready_count"] == 4)
    _, body = call("POST", "/api/rollout/step", {}, 200)  # 终止 old-2
    ro = body["rollout"]
    check("old-2 terminating", pod(ro, "old-2")["state"] == "terminating")
    check("就绪回到 3、占用 4", ro["ready_count"] == 3 and ro["usage"] == 4)
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "old-2", "result": "exited"}, 200)
    ro = body["rollout"]
    check("old-2 退出，占用 3", ro["usage"] == 3)
    _, body = call("POST", "/api/rollout/step", {}, 200)  # 建 new-3
    ro = body["rollout"]
    check("new-3 pending，新 Pod 达上限 3", pod(ro, "new-3")["state"] == "pending"
          and ro["new_pod_count"] == 3)
    # 新 Pod 已建满：回报就绪后只能走终止
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "new-3", "result": "ready"}, 200)
    ro = body["rollout"]
    check("new-3 就绪，新 Pod 仍=3（上限 R）", ro["new_pod_count"] == 3)
    check("新 Pod 建满后安全动作=terminate", ro["safe_action"] == "terminate")
    _, body = call("POST", "/api/rollout/step", {}, 200)  # 终止 old-3
    ro = body["rollout"]
    check("old-3 terminating", pod(ro, "old-3")["state"] == "terminating")
    check("最后一个旧 Pod 终止时就绪仍=3（底线）", ro["ready_count"] == 3, str(ro))
    check("未完成前镜像仍为旧镜像", body["deployment"]["image"] == old_image)
    check("未完成前演练仍 active", ro["status"] == "active")

    section("22. 滚动演练：陈旧 run_id 回报被拒，不推进当前演练")
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": "0" * 32, "name": "old-3", "result": "exited"}, 409)
    check("陈旧 run_id 回报 → 409", status == 409)
    check("陈旧回报不推进：old-3 仍 terminating",
          pod(body["rollout"], "old-3")["state"] == "terminating")

    section("23. 滚动演练：最后确认退出 → 完成并更新 Deployment 镜像")
    _, body = call("POST", "/api/rollout/report",
                   {"run_id": run_id, "name": "old-3", "result": "exited"}, 200)
    ro = body["rollout"]
    d = body["deployment"]
    check("演练状态 done", ro["status"] == "done", str(ro))
    check("旧 Pod 全部 exited", all(p["state"] == "exited" for p in ro["pods"] if p["generation"] == "old"))
    check("新 Pod 全部 ready", all(p["state"] == "ready" for p in ro["pods"] if p["generation"] == "new"))
    check("完成时就绪数=原副本数 3", ro["ready_count"] == 3 and ro["usage"] == 3)
    check("Deployment 镜像才更新为新镜像", d["image"] == new_image, d["image"])
    check("副本数保持 3", d["replicas"] == 3)
    check("副本代次未被演练推进（仍为 0）", d["replica_gen"] == 0, str(d["replica_gen"]))
    status, _ = call("POST", "/api/rollout/step", {}, 409)
    check("完成后推进被拒 409", status == 409)
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "new-1", "result": "ready"}, 409)
    check("完成后回报被忽略 409", status == 409)

    section("24. 滚动演练：结束后普通发布与伸缩恢复；重置清理演练")
    _, body = call("POST", "/api/pipeline/release",
                   {"image": "registry.example/app:2.1.0"}, 200)
    check("结束后普通发布恢复", body["deployment"]["image"] == "registry.example/app:2.1.0")
    _, body = call("POST", "/api/reset", {}, 200)
    check("重置后演练清空", body["rollout"] is None)
    status, body = call("POST", "/api/rollout/report",
                        {"run_id": run_id, "name": "old-1", "result": "exited"}, 409)
    check("重置前的回报不能推进（无演练）", status == 409 and body["rollout"] is None)

    section("25. 滚动演练：min_ready=1、max_pods=2R 的完整快速跑通")
    _, body = call("POST", "/api/rollout/start",
                   {"image": "registry.example/app:3.0.0", "max_pods": 6, "min_ready": 1}, 200)
    ro = body["rollout"]
    rid = ro["run_id"]
    # 预算宽：可连续建 3 个新 Pod（3 旧 + 3 新 = 6 到顶）
    for i in (1, 2, 3):
        _, body = call("POST", "/api/rollout/step", {}, 200)
        ro = body["rollout"]
        check(f"连续建 new-{i}", pod(ro, f"new-{i}")["state"] == "pending")
        assert_lines(ro, 6, 1)
    check("新 Pod 建满后转为终止动作", ro["safe_action"] == "terminate", ro["safe_action"])
    for i in (1, 2, 3):
        _, body = call("POST", "/api/rollout/report",
                       {"run_id": rid, "name": f"new-{i}", "result": "ready"}, 200)
    ro = body["rollout"]
    check("三个新 Pod 全就绪：就绪=6", ro["ready_count"] == 6, str(ro))
    for i in (1, 2, 3):
        _, body = call("POST", "/api/rollout/step", {}, 200)
        ro = body["rollout"]
        check(f"old-{i} 终止中", pod(ro, f"old-{i}")["state"] == "terminating")
        assert_lines(ro, 6, 1)
        _, body = call("POST", "/api/rollout/report",
                       {"run_id": rid, "name": f"old-{i}", "result": "exited"}, 200)
    ro = body["rollout"]
    check("宽预算演练完成", ro["status"] == "done" and ro["ready_count"] == 3)
    check("镜像更新为 3.0.0", body["deployment"]["image"] == "registry.example/app:3.0.0")

    print(f"\n结果：{PASSED} 通过 / {FAILED} 失败")
    if FAILED:
        sys.exit(1)


if __name__ == "__main__":
    main()
