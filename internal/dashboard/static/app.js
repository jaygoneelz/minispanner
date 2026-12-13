// MiniSpanner dashboard: cluster topology polling, a live benchmark runner,
// chaos-injection controls, and the verification-report panel.
(function () {
  "use strict";

  const STATE_POLL_MS = 300;
  const REPORT_POLL_MS = 3000;
  const LAG_UNREACHABLE_MS = 5000; // above this, safe time is not advancing (idle advances every 2s)
  const BENCH_KEY_POOL = 16;
  const BENCH_BUCKET_MS = 500;
  const BENCH_HISTORY_BUCKETS = 60; // 30s of history at 500ms buckets

  // ---------- Cluster topology ----------

  const topologyEl = document.getElementById("topology");
  const pollIndicator = document.getElementById("poll-indicator");
  const liveDot = document.getElementById("live-dot");
  let lastState = {};

  function roleClass(role) {
    const r = (role || "").toLowerCase();
    if (r === "leader") return "role-leader";
    if (r === "candidate") return "role-candidate";
    return "role-follower";
  }

  function renderTopology(state) {
    topologyEl.innerHTML = "";
    const ids = Object.keys(state).sort();
    for (const id of ids) {
      const n = state[id];
      const stale = n.replication_lag_ms > LAG_UNREACHABLE_MS;
      const box = document.createElement("div");
      box.className = "node-box " + roleClass(n.role);
      if (stale) box.classList.add("unreachable");
      box.dataset.nodeId = id;
      box.dataset.role = n.role;
      const roleLabel = stale && n.role === "Leader" ? "Leader (stale, isolated)" : n.role;
      box.innerHTML =
        '<div class="node-id">' + id + "</div>" +
        '<div class="node-role">' + roleLabel + "</div>" +
        '<div class="node-term">term ' + n.term + "</div>" +
        '<div class="node-lag">lag ' + Math.max(0, n.replication_lag_ms) + "ms</div>";
      topologyEl.appendChild(box);
    }
  }

  function currentLeaderID() {
    for (const id of Object.keys(lastState)) {
      if ((lastState[id].role || "").toLowerCase() === "leader") return id;
    }
    return null;
  }

  async function pollState() {
    try {
      const res = await fetch("/dashboard/state");
      if (!res.ok) throw new Error("status " + res.status);
      const state = await res.json();
      lastState = state;
      renderTopology(state);
      pollIndicator.textContent = "live";
      pollIndicator.classList.remove("stale");
      liveDot.classList.remove("stale");
    } catch (err) {
      pollIndicator.textContent = "disconnected: " + err.message;
      pollIndicator.classList.add("stale");
      liveDot.classList.add("stale");
    } finally {
      setTimeout(pollState, STATE_POLL_MS);
    }
  }

  // ---------- Benchmark ----------

  const btnBenchmark = document.getElementById("btn-benchmark");
  const concurrencyInput = document.getElementById("bench-concurrency");
  const statP50 = document.getElementById("stat-p50");
  const statP99 = document.getElementById("stat-p99");
  const statThroughput = document.getElementById("stat-throughput");
  const statErrors = document.getElementById("stat-errors");
  const statRefusals = document.getElementById("stat-refusals");
  const canvas = document.getElementById("bench-chart");
  const ctx = canvas.getContext("2d");

  let benchRunning = false;
  let benchStopFlag = false;
  let errorCount = 0;
  let refusalCount = 0;
  let currentBucket = { start: 0, latencies: [], count: 0 };
  const history = []; // {p50, p99, throughput}

  function randomBase64(nBytes) {
    const bytes = new Uint8Array(nBytes);
    crypto.getRandomValues(bytes);
    let bin = "";
    for (const b of bytes) bin += String.fromCharCode(b);
    return btoa(bin);
  }

  function percentile(sorted, p) {
    if (sorted.length === 0) return 0;
    const idx = Math.min(sorted.length - 1, Math.floor(p * sorted.length));
    return sorted[idx];
  }

  function flushBucket() {
    const latencies = currentBucket.latencies.slice().sort((a, b) => a - b);
    const p50 = percentile(latencies, 0.5);
    const p99 = percentile(latencies, 0.99);
    const throughput = Math.round((currentBucket.count * 1000) / BENCH_BUCKET_MS);
    history.push({ p50, p99, throughput });
    while (history.length > BENCH_HISTORY_BUCKETS) history.shift();

    statP50.textContent = p50 ? p50.toFixed(0) + "ms" : "–";
    statP99.textContent = p99 ? p99.toFixed(0) + "ms" : "–";
    statThroughput.textContent = throughput + " op/s";
    statErrors.textContent = String(errorCount);
    statRefusals.textContent = String(refusalCount);

    currentBucket = { start: performance.now(), latencies: [], count: 0 };
    drawChart();
  }

  function recordLatency(ms) {
    currentBucket.latencies.push(ms);
    currentBucket.count++;
  }

  function drawChart() {
    const w = canvas.width, h = canvas.height;
    ctx.clearRect(0, 0, w, h);

    if (history.length === 0) return;

    const maxLatency = Math.max(10, ...history.map((b) => b.p99));
    const maxThroughput = Math.max(1, ...history.map((b) => b.throughput));
    const padL = 54, padR = 54, padT = 10, padB = 22;
    const plotW = w - padL - padR, plotH = h - padT - padB;
    const n = history.length;
    const stepX = n > 1 ? plotW / (n - 1) : 0;

    // gridlines, each labeled on both axes so a reader can place a value
    // without eyeballing between the min and max labels alone
    ctx.strokeStyle = "#22262e";
    ctx.lineWidth = 1;
    ctx.font = "10.5px " + getComputedStyle(canvas).fontFamily;
    for (let i = 0; i <= 4; i++) {
      const y = padT + (plotH * i) / 4;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.stroke();

      const latencyAtY = Math.round(maxLatency * (1 - i / 4));
      const throughputAtY = Math.round(maxThroughput * (1 - i / 4));
      ctx.fillStyle = "#565c66";
      ctx.textAlign = "right";
      ctx.fillText(latencyAtY + "ms", padL - 8, y + 3);
      ctx.textAlign = "left";
      ctx.fillText(String(throughputAtY), w - padR + 8, y + 3);
    }
    ctx.textAlign = "left";

    function plot(key, max, color) {
      ctx.strokeStyle = color;
      ctx.lineWidth = 2;
      ctx.beginPath();
      history.forEach((b, i) => {
        const x = padL + i * stepX;
        const y = padT + plotH - (b[key] / max) * plotH;
        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.stroke();
    }

    plot("p50", maxLatency, "#4fb4e8");
    plot("p99", maxLatency, "#ef5d6f");
    plot("throughput", maxThroughput, "#3ddc97");

    ctx.font = "11px " + getComputedStyle(canvas).fontFamily;
    ctx.fillStyle = "#80868f";
    ctx.fillText("ms (left)", padL, h - 4);
    ctx.fillStyle = "#4fb4e8"; ctx.fillText("P50", padL + 62, h - 4);
    ctx.fillStyle = "#ef5d6f"; ctx.fillText("P99", padL + 100, h - 4);
    ctx.fillStyle = "#3ddc97"; ctx.fillText("throughput op/s (right)", padL + 138, h - 4);
  }

  async function benchWorker() {
    while (!benchStopFlag) {
      const key = "bench-key-" + Math.floor(Math.random() * BENCH_KEY_POOL);
      const isWrite = Math.random() < 0.5;
      const start = performance.now();
      try {
        if (isWrite) {
          const res = await fetch("/kv/" + key, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ value: randomBase64(16) }),
          });
          if (res.status === 503) {
            // The leader-readiness barrier refusing a write it can't yet
            // guarantee is committed under the current term (same barrier
            // that gates GetIfSafe reads below). This is a by-design safety
            // refusal, not a failure, so it's tracked separately from
            // genuine errors.
            refusalCount++;
            recordLatency(performance.now() - start);
            continue;
          }
          if (!res.ok) throw new Error("PUT " + res.status);
        } else {
          const res = await fetch("/kv/" + key);
          if (res.status === 503) {
            // GetIfSafe correctly refusing a read it can't yet prove is
            // externally consistent. This is a by-design safety refusal, not
            // a failure, so it's tracked separately from genuine errors.
            refusalCount++;
            recordLatency(performance.now() - start);
            continue;
          }
          if (!res.ok) throw new Error("GET " + res.status);
        }
        recordLatency(performance.now() - start);
      } catch (err) {
        errorCount++;
        recordLatency(performance.now() - start);
      }
    }
  }

  let bucketTimer = null;

  function startBenchmark() {
    benchRunning = true;
    benchStopFlag = false;
    errorCount = 0;
    refusalCount = 0;
    history.length = 0;
    currentBucket = { start: performance.now(), latencies: [], count: 0 };
    btnBenchmark.textContent = "Stop benchmark";
    btnBenchmark.classList.add("active");

    const n = Math.max(1, Math.min(64, parseInt(concurrencyInput.value, 10) || 8));
    for (let i = 0; i < n; i++) benchWorker();

    bucketTimer = setInterval(flushBucket, BENCH_BUCKET_MS);
  }

  function stopBenchmark() {
    benchRunning = false;
    benchStopFlag = true;
    btnBenchmark.textContent = "Run benchmark";
    btnBenchmark.classList.remove("active");
    if (bucketTimer) clearInterval(bucketTimer);
    bucketTimer = null;
  }

  btnBenchmark.addEventListener("click", () => {
    if (benchRunning) stopBenchmark();
    else startBenchmark();
  });

  // ---------- Chaos injection ----------

  const btnPartition = document.getElementById("btn-partition");
  const btnSkew = document.getElementById("btn-skew");
  const chaosStatus = document.getElementById("chaos-status");

  async function postJSON(url, body) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok) throw new Error((await res.text()) || ("status " + res.status));
    return res.json();
  }

  btnPartition.addEventListener("click", async () => {
    // Fetch state fresh rather than trusting the last poll: pollState runs
    // on a 1s cadence, and leadership can change within that window
    // (especially right after the benchmark starts and the cluster is
    // still settling), so acting on a stale lastState could partition the
    // wrong pair of nodes entirely.
    let freshState;
    try {
      freshState = await (await fetch("/dashboard/state")).json();
      lastState = freshState;
      renderTopology(freshState);
    } catch (err) {
      chaosStatus.textContent = "could not fetch current state: " + err.message;
      return;
    }
    const leader = currentLeaderID();
    const others = Object.keys(lastState).filter((id) => id !== leader);
    if (!leader || others.length === 0) {
      chaosStatus.textContent = "no leader known yet; wait for topology to load";
      return;
    }
    const duration = "6s";
    btnPartition.disabled = true;
    chaosStatus.textContent = "partitioning " + leader + " from " + others.join(", ") + " for " + duration + "…";
    try {
      for (const other of others) {
        await postJSON("/dashboard/chaos/partition", { node_a: leader, node_b: other, duration });
      }
      chaosStatus.textContent = leader + " isolated for " + duration + "; watch topology and benchmark latency";
    } catch (err) {
      chaosStatus.textContent = "partition request failed: " + err.message;
    } finally {
      setTimeout(() => {
        btnPartition.disabled = false;
        chaosStatus.textContent = "partition healed";
      }, 6000);
    }
  });

  btnSkew.addEventListener("click", async () => {
    const leader = currentLeaderID();
    if (!leader) {
      chaosStatus.textContent = "no leader known yet; wait for topology to load";
      return;
    }
    btnSkew.disabled = true;
    try {
      await postJSON("/dashboard/chaos/skew", { node: leader, duration: "5s" });
      chaosStatus.textContent = "widened " + leader + "'s clock uncertainty to 5s";
    } catch (err) {
      chaosStatus.textContent = "skew request failed: " + err.message;
    } finally {
      setTimeout(() => { btnSkew.disabled = false; }, 1000);
    }
  });

  // ---------- Verification report ----------

  const verificationEl = document.getElementById("verification");

  function field(label, value, cls) {
    return '<div class="field' + (cls ? " " + cls : "") + '"><div class="k">' + label +
      '</div><div class="v">' + value + "</div></div>";
  }

  async function pollReport() {
    try {
      const res = await fetch("/dashboard/report");
      if (res.status === 404) {
        verificationEl.innerHTML = field("status", "no report published yet");
        return;
      }
      if (!res.ok) throw new Error("status " + res.status);
      const report = await res.json();
      const tlc = (report.tlcResult || "").toLowerCase();
      const violations = report.elleViolations || [];
      const shortCommit = (report.commit || "").slice(0, 10);
      verificationEl.innerHTML =
        field("commit", '<span title="' + report.commit + '">' + shortCommit + "</span>") +
        field("op count", report.opCount) +
        field("partitions injected", report.partitionsInjected) +
        field("TLC result", report.tlcResult, tlc === "pass" ? "pass" : "fail") +
        field("Elle violations", violations.length === 0 ? "none" : violations.join(", "),
              violations.length === 0 ? "pass" : "fail");
    } catch (err) {
      verificationEl.innerHTML = field("status", "report fetch failed: " + err.message);
    } finally {
      setTimeout(pollReport, REPORT_POLL_MS);
    }
  }

  // ---------- Boot ----------

  pollState();
  pollReport();
  drawChart();
})();
