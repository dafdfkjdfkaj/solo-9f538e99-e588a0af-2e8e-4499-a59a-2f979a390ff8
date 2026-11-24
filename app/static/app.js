(() => {
  const $ = (id) => document.getElementById(id);
  const form = $("drill-form");
  const notice = $("notice");
  let pollTimer = null;

  const fmt = (n) => {
    if (n === null || n === undefined) return "-";
    if (typeof n !== "number") return String(n);
    return n.toLocaleString("en-US");
  };

  const pct = (part, total) => {
    if (!total) return 0;
    return Math.max(0, Math.min(100, (part / total) * 100));
  };

  function showNotice(text, kind = "error") {
    notice.hidden = false;
    notice.className = `notice ${kind}`;
    notice.textContent = text;
  }

  function clearNotice() {
    notice.hidden = true;
    notice.textContent = "";
  }

  function formPayload() {
    const data = new FormData(form);
    const num = (name) => Number(data.get(name));
    const rawBlock = String(data.get("corrupt_block_index") || "").trim();
    return {
      size_bytes: num("size_bytes"),
      chunk_size: num("chunk_size"),
      chunk_delay_ms: num("chunk_delay_ms"),
      retention_bytes: num("retention_bytes"),
      retention_memory_bytes: num("retention_memory_bytes"),
      backfill_bytes: num("backfill_bytes"),
      pause_fraction: Number(data.get("pause_fraction")),
      verify_blocks: data.get("verify_blocks") === "on" || rawBlock !== "",
      corrupt_block_index: rawBlock === "" ? null : Number(rawBlock),
      auto_switch_on_pause: data.get("auto_switch_on_pause") === "on",
      switch_version: "v2",
    };
  }

  function verifyClass(result) {
    if (result === "match") return "match";
    if (result === "mismatch" || result === "incomplete") return "incomplete";
    if (result === "stopped") return "stopped";
    return "pending";
  }

  function renderVerify(el, v) {
    if (!v || !v.actual || v.result === "pending") {
      el.textContent = "待运行"; el.className = "pending"; el.title = ""; return;
    }
    const label = v.result === "match" ? "通过" :
                  v.result === "incomplete" ? "未收齐" :
                  v.result === "stopped" ? "已停止" : "不匹配";
    el.textContent = `${label} · ${v.actual ? v.actual.slice(0, 16) + "…" : "-"}`;
    el.title = `expected ${v.expected || "-"}\nactual   ${v.actual || "-"}`;
    el.className = verifyClass(v.result);
  }

  function renderBlockVerify(state) {
    const v = state.verify || { enabled: false };
    const summary = $("verify-summary");
    const failed = v.failed_block;
    if (!v.enabled) {
      summary.textContent = "未启用（本次演练未做逐块校验）";
      summary.className = "verify-summary pending";
      $("verify-blocks").textContent = "-";
      $("verify-count").textContent = "-";
      $("verify-bytes").textContent = "-";
      $("verify-bad").textContent = "-";
      $("verify-reason").textContent = "-";
      $("verify-etag").textContent = "-";
      $("verify-overhead").textContent = "0";
      $("verify-overhead-split").textContent = "0 / 0";
      $("verify-requests").textContent = "0";
      $("origin-corrupt").textContent = "无";
      return;
    }
    $("verify-blocks").textContent =
      `${fmt(v.block_bytes || 0)} / ${fmt(v.total_blocks || 0)}`;
    $("verify-count").textContent =
      `${fmt(v.verified_blocks || 0)}${v.status === "failed" || v.status === "unverifiable" ? "（已中止）" : ""}`;
    $("verify-bytes").textContent = fmt(v.verified_bytes || 0);
    $("verify-reason").textContent = failed ? (v.error || failed.reason) : "无";
    $("verify-etag").textContent = (v.manifest && v.manifest.etag) || "-";
    if (failed) {
      $("verify-bad").textContent = failed.length
        ? `${failed.start}-${failed.end}（${fmt(failed.length)}B，第 ${failed.index} 块）`
        : `第 ${failed.index} 块起（无法校验）`;
    } else if (v.status === "ok") {
      $("verify-bad").textContent = "无";
    } else {
      $("verify-bad").textContent = "-";
    }
    if (failed) {
      const why = failed.kind === "digest_unavailable" ? "无法校验" : "发现坏块";
      summary.textContent =
        `${why}：第 ${failed.index} 块` +
        (failed.length ? `（${fmt(failed.start)}-${fmt(failed.end)} 字节）` : "") +
        "，已立即停止传输";
      summary.className = "verify-summary bad";
    } else if (v.status === "ok") {
      summary.textContent =
        `全部 ${fmt(v.total_blocks)} 块校验通过，末块按实长核对`;
      summary.className = "verify-summary match";
    } else {
      summary.textContent = "校验进行中…";
      summary.className = "verify-summary pending";
    }

    const ov = state.verification_overhead || {};
    $("verify-overhead").textContent = fmt(ov.total_bytes || 0);
    $("verify-overhead-split").textContent =
      `${fmt(ov.manifest_bytes || 0)} / ${fmt(ov.prefix_reused_bytes || 0)}`;
    $("verify-requests").textContent = fmt(ov.requests || 0);
    $("verify-origin-manifest").textContent = fmt(
      (state.origin || {}).manifest_bytes_sent || 0
    );

    const corrupt = (state.origin || {}).corruption;
    $("origin-corrupt").textContent = corrupt
      ? `第 ${corrupt.block_index} 块（${fmt(corrupt.start)}-${fmt(corrupt.end)}）`
      : "无";
  }

  function renderEvents(events) {
    const list = $("events");
    list.innerHTML = "";
    (events || []).slice(-80).forEach((e) => {
      const li = document.createElement("li");
      const t = document.createElement("span");
      t.className = "t";
      t.textContent = (e.at || "").slice(11, 23);
      const k = document.createElement("span");
      k.className = `kind ${e.kind === "error" ? "error" : ""}`;
      k.textContent = e.kind;
      const m = document.createElement("span");
      m.textContent = e.message;
      li.append(t, k, m);
      list.append(li);
    });
    list.scrollTop = list.scrollHeight;
  }

  function render(state) {
    const total = state.total_bytes || 0;
    $("phase").textContent = state.phase || "idle";
    $("outcome").textContent =
      state.outcome === "both_complete" ? "两路均收齐（both_complete）" :
      state.outcome === "slow_missing" ? "仅慢端缺段（slow_missing）" :
      state.outcome === "block_failed" ? "坏块/无法校验，已停传（block_failed）" :
      state.outcome === "pending" ? "运行中/待运行" : (state.outcome || "-");
    $("total-bytes").textContent = total ? fmt(total) : "-";
    const main = state.main || {};
    $("main-etag").textContent = main.etag || "-";
    $("expected-sha").textContent = main.expected_sha256 || "-";
    $("elapsed").textContent = state.elapsed_ms ? `${fmt(state.elapsed_ms)} ms` : "-";

    const fast = state.fast || { received_bytes: 0 };
    const slow = state.slow || { received_bytes: 0 };
    $("fast-bytes").textContent = fmt(fast.received_bytes || 0);
    $("slow-bytes").textContent = fmt(slow.received_bytes || 0);
    $("fast-bar").style.width = `${pct(fast.received_bytes || 0, total)}%`;
    $("slow-bar").style.width = `${pct(slow.received_bytes || 0, total)}%`;
    renderVerify($("fast-verify"), fast.verification);
    renderVerify($("slow-verify"), slow.verification);

    const missing = slow.missing_segments || [];
    $("slow-missing").textContent = missing.length
      ? missing.map((s) => `${s.start}-${s.end} (${fmt(s.length)}B)`).join(", ")
      : "无";
    $("slow-pause").textContent = slow.pause_threshold_bytes
      ? `${fmt(slow.paused_at_bytes || 0)} / 阈值 ${fmt(slow.pause_threshold_bytes)}`
      : "-";
    $("slow-resumed").textContent = slow.resumed ? "已续传" : (slow.paused ? "已暂停" : "-");

    const bf = slow.backfill || {};
    $("backfill-verify").textContent = bf.attempted
      ? `ETag ${bf.etag_verified ? "✓" : "✗"} · 区间 ${bf.range_verified ? "✓" : "✗"}`
      : "-";
    $("backfill-status").textContent = bf.status || "-";
    $("backfill-quota").textContent = bf.quota_bytes !== undefined
      ? `${fmt(bf.quota_bytes - (bf.used_bytes || 0))} / ${fmt(bf.quota_bytes)}`
      : "-";
    const qc = state.quota_check;
    $("quota-cover").textContent = qc
      ? (qc.combined_covers_tail ? "是（两项额度够补尾段）" : "否（额度不足）")
      : "-";

    const origin = state.origin || {};
    $("origin-sent").textContent = fmt(origin.bytes_sent || 0);
    $("origin-reqs").textContent = `${fmt(origin.main_requests || 0)} / ${fmt(origin.range_requests || 0)}`;
    $("origin-version").textContent = origin.current_version || "-";
    if (origin.current_version) currentOriginVersion = origin.current_version;

    renderBlockVerify(state);

    const stop = state.stop || {};
    if (stop.stopped) {
      showNotice(`已停止：${stop.reason || ""}`, "error");
    } else if (state.error) {
      showNotice(`演练出错：${state.error}`);
    } else if (state.origin_error) {
      showNotice(`源站状态读取失败：${state.origin_error}`, "info");
    } else {
      clearNotice();
    }

    const ret = state.retention || {};
    $("retention-peak").textContent = fmt(ret.peak_bytes || 0);
    $("retention-split").textContent = `${fmt(ret.peak_memory_bytes || 0)} / ${fmt(ret.peak_disk_bytes || 0)}`;
    $("retention-used").textContent = `${fmt(ret.used_bytes || 0)} / ${fmt(ret.capacity_bytes || 0)}`;

    const sw = state.origin_switch || {};
    const swEl = $("origin-switch");
    if (sw.triggered) {
      swEl.hidden = false;
      const src = sw.source === "auto_on_pause" ? "慢端暂停时自动换版" : "手动换版";
      swEl.textContent = `${src}：源站 ${sw.from || "?"} → ${sw.to || "?"}；已开始的主下载仍按原版继续。`;
    } else {
      swEl.hidden = true;
    }

    renderEvents(state.events);
  }

  async function poll() {
    try {
      const resp = await fetch("/api/drill");
      const state = await resp.json();
      render(state);
      if (state.status === "running") {
        pollTimer = setTimeout(poll, 300);
      } else {
        pollTimer = null;
        $("start-btn").disabled = false;
      }
    } catch (err) {
      showNotice(`无法读取状态：${err}`);
      pollTimer = setTimeout(poll, 1000);
    }
  }

  function startPolling() {
    if (pollTimer) clearTimeout(pollTimer);
    pollTimer = null;
    poll();
  }

  form.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    clearNotice();
    $("start-btn").disabled = true;
    try {
      const resp = await fetch("/api/drill", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(formPayload()),
      });
      if (!resp.ok) {
        const body = await resp.json().catch(() => ({}));
        throw new Error(body.detail ? JSON.stringify(body.detail) : `HTTP ${resp.status}`);
      }
      startPolling();
    } catch (err) {
      $("start-btn").disabled = false;
      showNotice(`启动失败：${err.message || err}`);
    }
  });

  let currentOriginVersion = "v1";

  $("corrupt-btn").addEventListener("click", async () => {
    const raw = String(new FormData(form).get("corrupt_block_index") || "").trim();
    if (raw === "") {
      showNotice("请先填写要损坏的块序号", "info");
      return;
    }
    try {
      const resp = await fetch(
        `/api/drill/corrupt?block_index=${encodeURIComponent(raw)}`,
        { method: "POST" }
      );
      if (!resp.ok) {
        const body = await resp.json().catch(() => ({}));
        throw new Error(body.detail ? JSON.stringify(body.detail) : `HTTP ${resp.status}`);
      }
      const body = await resp.json();
      if (body.state) render(body.state);
      else startPolling();
    } catch (err) {
      showNotice(`设置坏块失败：${err.message || err}`);
    }
  });

  $("switch-btn").addEventListener("click", async () => {
    const target = currentOriginVersion === "v1" ? "v2" : "v1";
    try {
      const resp = await fetch(`/api/drill/switch?version=${target}`, { method: "POST" });
      if (!resp.ok) {
        const body = await resp.json().catch(() => ({}));
        throw new Error(body.detail ? JSON.stringify(body.detail) : `HTTP ${resp.status}`);
      }
      startPolling();
    } catch (err) {
      showNotice(`换版失败：${err.message || err}`);
    }
  });

  $("reset-btn").addEventListener("click", async () => {
    $("start-btn").disabled = false;
    try {
      const resp = await fetch("/api/drill/reset", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(formPayload()),
      });
      const body = await resp.json();
      render(body.state || {});
      if (pollTimer) { clearTimeout(pollTimer); pollTimer = null; }
    } catch (err) {
      showNotice(`重置失败：${err.message || err}`);
    }
  });

  poll();
})();
