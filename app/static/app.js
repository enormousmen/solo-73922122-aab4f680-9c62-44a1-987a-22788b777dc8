// 两个标签页共用：每 2 秒轮询 /api/state，操作后立即刷新。
const ROLE = window.ROLE;

let lastEventCount = 0;

function el(id) {
  return document.getElementById(id);
}

function toast(message, ok = true) {
  const box = el("toast");
  if (!box) return;
  box.textContent = message;
  box.className = `toast ${ok ? "ok" : "err"}`;
  clearTimeout(box._timer);
  box._timer = setTimeout(() => box.classList.add("hidden"), 5000);
}

async function callApi(url, body) {
  const resp = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  const data = await resp.json();
  if (!resp.ok || data.ok === false) {
    const err = new Error(data.error || `HTTP ${resp.status}`);
    err.payload = data;
    throw err;
  }
  return data;
}

function renderState(data) {
  const d = data.deployment;
  el("st-image").textContent = d.image;
  el("st-replicas").textContent = d.replicas;
  el("st-gen").textContent = d.replica_gen;
  el("st-updated").textContent = d.updated_at;
  el("st-manager").innerHTML = d.manager === "autoscaler"
    ? '<span class="badge manager-autoscaler">扩缩容器 autoscaler</span>'
    : '<span class="badge manager-pipeline">发布流水线 pipeline</span>';

  const claimEl = el("st-claim");
  if (!d.claim) {
    claimEl.innerHTML = '<span class="badge claim-none">无认领</span>';
  } else if (d.claim.valid) {
    claimEl.innerHTML =
      `<span class="badge claim-valid">有效</span> 认领副本数=${d.claim.replicas}（代次 ${d.claim.gen}）`;
  } else {
    claimEl.innerHTML =
      `<span class="badge claim-invalid">已失效</span> 认领副本数=${d.claim.replicas}` +
      `（代次 ${d.claim.gen}），当前代次 ${d.replica_gen}，需重新读取`;
  }

  renderRollout(data);

  // 角色相关控件状态
  if (ROLE === "scaler") {
    const hint = el("scale-hint");
    if (hint) {
      hint.textContent = d.manager === "autoscaler"
        ? "已交接，可伸缩副本数。"
        : "尚未交接：此时提交伸缩会被拒绝。";
    }
  }
  if (ROLE === "pipeline") {
    const btn = el("handover-btn");
    if (btn) btn.disabled = !(d.claim && d.claim.valid) || d.manager === "autoscaler";
    const hint = el("release-hint");
    if (hint) {
      hint.textContent = d.manager === "autoscaler"
        ? "已交接：只换镜像可正常发布；发布单里一旦带副本数，整单退回且镜像不变。"
        : "接管前：镜像与副本数均可发布；任何副本写入都会使扩缩容器的认领失效。";
    }
    const imgInput = el("release-image");
    if (imgInput && document.activeElement !== imgInput && !imgInput.value) {
      imgInput.placeholder = `当前镜像：${d.image}`;
    }
  }

  // 事件表
  const body = el("events-body");
  if (body) {
    if (!data.events.length) {
      body.innerHTML = '<tr><td colspan="5" class="muted">暂无日志</td></tr>';
    } else {
      body.innerHTML = data.events.map((e) => `
        <tr>
          <td class="mono">${e.ts}</td>
          <td class="tag-actor tag-actor-${e.actor}">${
            { scaler: "扩缩容器", pipeline: "流水线", system: "系统", rollout: "滚动演练" }[e.actor] || e.actor
          }</td>
          <td class="mono">${e.action}</td>
          <td class="tag-result-${e.result}">${e.result === "success" ? "成功" : "退回"}</td>
          <td>${e.detail}</td>
        </tr>`).join("");
    }
  }
}

// ---------- 滚动换镜像演练面板 ----------

const POD_STATE_META = {
  ready:       { label: "已就绪", cls: "pod-ready" },
  pending:     { label: "待就绪", cls: "pod-pending" },
  terminating: { label: "终止中", cls: "pod-terminating" },
  exited:      { label: "已退出", cls: "pod-exited" },
};

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function renderRollout(data) {
  const card = el("rollout-card");
  if (!card) return; // 页面未挂载演练面板（如扩缩容器页）
  const ro = data.rollout;
  const startBox = el("rollout-start-box");
  const viewBox = el("rollout-view-box");
  const canOperate = ROLE === "pipeline";

  if (!ro) {
    if (canOperate) {
      startBox.classList.remove("hidden");
    } else {
      // 总览页只读：不展示开局表单，引导去发布流水线标签页操作。
      startBox.classList.add("hidden");
    }
    viewBox.classList.add("hidden");
    viewBox.innerHTML = "";
    const hint = el("ro-start-hint");
    const d = data.deployment;
    if (hint && canOperate) {
      hint.textContent = (d.replicas < 1 || d.replicas > 20)
        ? `当前副本数=${d.replicas}，不在演练支持范围 1～20，无法开局。`
        : `当前镜像 ${d.image}；开局副本数 ${d.replicas}（新 Pod 最多建 ${d.replicas} 个）。`;
    }
    return;
  }

  const overLimit = ro.usage > ro.max_pods;
  const underReady = ro.ready_count < ro.min_ready;
  const active = ro.status === "active";

  // 进行中隐藏开局表单；完成后仅在发布流水线页重新展示，便于开启下一轮演练。
  if (active || !canOperate) startBox.classList.add("hidden");
  else startBox.classList.remove("hidden");
  viewBox.classList.remove("hidden");

  let html = `
    <div class="ro-head">
      <div>
        <span class="badge ${active ? "ro-active" : "ro-done"}">${active ? "进行中" : "已完成"}</span>
        <span class="mono ro-images">${esc(ro.old_image)} → ${esc(ro.new_image)}</span>
      </div>
      <div class="ro-meta mono">
        开局副本数 ${ro.initial_replicas} · Pod 上限 ${ro.max_pods} · 最低就绪 ${ro.min_ready}
      </div>
    </div>
    <div class="ro-gauges">
      <div class="gauge ${overLimit ? "gauge-bad" : ""}">
        <span class="k">占用名额（含待就绪/终止中）</span>
        <span class="v mono big">${ro.usage}<small> / ${ro.max_pods}</small></span>
      </div>
      <div class="gauge ${underReady ? "gauge-bad" : ""}">
        <span class="k">当前就绪数（红线 ≥ ${ro.min_ready}）</span>
        <span class="v mono big">${ro.ready_count}<small> / ${ro.min_ready} 底线</small></span>
      </div>
      <div class="gauge">
        <span class="k">新 Pod 数（上限 = 开局副本数）</span>
        <span class="v mono big">${ro.new_pod_count}<small> / ${ro.new_pod_limit}</small></span>
      </div>
      <div class="gauge">
        <span class="k">旧 Pod 剩余 / 待就绪 / 终止中</span>
        <span class="v mono big">${ro.old_remaining}<small> / ${ro.pending_count} / ${ro.terminating_count}</small></span>
      </div>
    </div>`;

  if (active) {
    if (ro.safe_action) {
      const verb = ro.safe_action === "create" ? "创建一个新 Pod（待就绪，占用 +1）"
                                               : "让一个已就绪旧 Pod 开始终止（就绪 -1，仍占名额）";
      html += `
        <div class="ro-banner ro-safe">
          <b>下一步安全动作：</b>${verb}
          ${canOperate ? `<button class="btn primary" id="ro-step-btn">推进一步</button>`
                       : `<span class="muted">（只读视图，请在发布流水线标签页操作）</span>`}
        </div>`;
    } else {
      html += `
        <div class="ro-banner ro-wait">
          <b>暂时没有安全动作，正在等待：</b>${esc(ro.wait_reason)}
          ${canOperate ? `<button class="btn" id="ro-step-btn" disabled>推进一步（等待回报中）</button>` : ""}
        </div>`;
    }
  } else {
    html += `
      <div class="ro-banner ro-finished">
        <b>✅ 演练完成：</b>新版就绪数达到原副本数 ${ro.initial_replicas}、旧 Pod 全部退出，
        Deployment 镜像已更新为 <span class="mono">${esc(ro.new_image)}</span>
        （副本数与副本代次不变）。完成于 ${esc(ro.finished_at || "-")}
      </div>`;
  }

  html += `<div class="ro-pods">`;
  for (const pod of ro.pods) {
    const meta = POD_STATE_META[pod.state] || { label: pod.state, cls: "" };
    const isNew = pod.generation === "new";
    let actionBtn = "";
    if (active && canOperate) {
      if (pod.state === "pending") {
        actionBtn = `<button class="btn mini" data-ro-action="report" data-name="${esc(pod.name)}"
                       data-result="ready">回报就绪</button>`;
      } else if (pod.state === "terminating") {
        actionBtn = `<button class="btn mini" data-ro-action="report" data-name="${esc(pod.name)}"
                       data-result="exited">确认退出</button>`;
      }
    }
    html += `
      <div class="ro-pod ${isNew ? "ro-pod-new" : "ro-pod-old"}">
        <span class="ro-pod-name mono">${esc(pod.name)}</span>
        <span class="badge ${meta.cls}">${meta.label}</span>
        ${actionBtn}
      </div>`;
  }
  html += `</div>`;
  html += `<p class="hint mono">run_id: ${esc(ro.run_id)} · 开始于 ${esc(ro.started_at || "-")}</p>`;
  viewBox.innerHTML = html;
}

async function refresh() {
  try {
    const resp = await fetch("/api/state");
    const data = await resp.json();
    renderState(data);
  } catch (err) {
    // 网络抖动时静默，等下一轮
  }
}

function bind() {
  const safe = async (fn, okMsg) => {
    try {
      const data = await fn();
      renderState(data);
      if (okMsg) toast(okMsg, true);
    } catch (err) {
      toast(err.message, false);
      if (err.payload) renderState(err.payload);
      else refresh();
    }
  };

  const readBtn = el("read-btn");
  if (readBtn) {
    readBtn.addEventListener("click", () =>
      safe(() => callApi("/api/scaler/read"), "已读取副本数并认领"));
  }

  const scaleBtn = el("scale-btn");
  if (scaleBtn) {
    scaleBtn.addEventListener("click", () => {
      const value = el("scale-replicas").value;
      if (value === "") return toast("请输入目标副本数", false);
      const n = Number(value);
      if (!Number.isInteger(n) || n < 0) return toast("副本数必须是 >= 0 的整数", false);
      safe(() => callApi("/api/scaler/scale", { replicas: n }), "伸缩已提交");
    });
  }

  const releaseBtn = el("release-btn");
  if (releaseBtn) {
    releaseBtn.addEventListener("click", () => {
      const image = el("release-image").value.trim();
      const repRaw = el("release-replicas").value;
      const payload = {};
      if (image) payload.image = image;
      if (repRaw !== "") {
        const n = Number(repRaw);
        if (!Number.isInteger(n) || n < 0) return toast("副本数必须是 >= 0 的整数", false);
        payload.replicas = n;
      }
      if (!image && repRaw === "") return toast("发布单为空：至少填写镜像或副本数", false);
      safe(
        () => callApi("/api/pipeline/release", payload),
        repRaw !== "" ? "发布单已提交（含副本数）" : "镜像发布已提交"
      );
    });
  }

  const handoverBtn = el("handover-btn");
  if (handoverBtn) {
    handoverBtn.addEventListener("click", () =>
      safe(() => callApi("/api/handover"), "交接完成，扩缩容器成为管理方"));
  }

  const resetBtn = el("reset-btn");
  if (resetBtn) {
    resetBtn.addEventListener("click", () => {
      if (!window.confirm("确认重置演练？所有状态与日志将清空。")) return;
      safe(() => callApi("/api/reset"), "演练已重置");
    });
  }

  // ---------- 滚动换镜像演练 ----------

  const roStartBtn = el("ro-start-btn");
  if (roStartBtn) {
    roStartBtn.addEventListener("click", () => {
      const image = el("ro-image").value.trim();
      const maxRaw = el("ro-max-pods").value;
      const minRaw = el("ro-min-ready").value;
      if (!image) return toast("请填写新镜像 image", false);
      if (maxRaw === "") return toast("请填写 Pod 总量上限 max_pods", false);
      if (minRaw === "") return toast("请填写最低就绪数 min_ready", false);
      const maxPods = Number(maxRaw);
      const minReady = Number(minRaw);
      if (!Number.isInteger(maxPods) || maxPods < 1) {
        return toast("Pod 总量上限必须是 >= 1 的整数", false);
      }
      if (!Number.isInteger(minReady) || minReady < 1) {
        return toast("最低就绪数必须是 >= 1 的整数", false);
      }
      safe(
        () => callApi("/api/rollout/start", { image, max_pods: maxPods, min_ready: minReady }),
        "滚动换镜像演练已开局"
      );
    });
  }

  // 推进一步 / 逐个回报：按钮随轮询重渲染，统一用事件委托。
  document.addEventListener("click", (ev) => {
    const stepBtn = ev.target.closest("#ro-step-btn");
    if (stepBtn && !stepBtn.disabled) {
      safe(() => callApi("/api/rollout/step"), "已推进一步");
      return;
    }
    const reportBtn = ev.target.closest("[data-ro-action='report']");
    if (reportBtn) {
      const name = reportBtn.dataset.name;
      const result = reportBtn.dataset.result;
      // run_id 取当前面板上展示的那一轮，旧演练的回报会被服务端拒绝。
      fetch("/api/state")
        .then((r) => r.json())
        .then((data) => {
          const ro = data.rollout;
          if (!ro) throw new Error("当前没有进行中的演练");
          return callApi("/api/rollout/report", { run_id: ro.run_id, name, result });
        })
        .then((data) => {
          renderState(data);
          toast(result === "ready" ? `已回报 ${name} 就绪` : `已确认 ${name} 退出`, true);
        })
        .catch((err) => {
          toast(err.message, false);
          if (err.payload) renderState(err.payload);
          else refresh();
        });
    }
  });
}

bind();
refresh();
setInterval(refresh, 2000);
