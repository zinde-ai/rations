// The cluster tab: partitions with their pods, the failure buttons, the timeline and the write load. The load writes
// generated rows as the card "Sample rows" of the Datasets page does (dataset-sample.js) and shares its rules.
"use strict";

const ROLE_LABEL = {
  master: "Master",
  replica_in_sync: "Replica · in sync",
  replica_syncing: "Replica · syncing",
  restoring: "Restoring from S3",
  down: "Down",
};

const KIND_LABEL = {
  leader_changed: "leader",
  leader_lost: "no leader",
  generation_changed: "generation",
  pod_lost: "pod lost",
  pod_returned: "pod back",
  action: "action",
};

const cluster = {
  lastEventId: 0,
  preparing: new Set(),
  events: [],
  renderedPartitions: "",
  renderedTimeline: "",
  renderedSummary: "",
};

function initCluster() {
  $("legend").innerHTML = Object.entries(ROLE_LABEL)
    .map(([role, label]) => `<span class="lg ${role}">${esc(label)}</span>`)
    .join("");

  document.addEventListener("pointerdown", () => { cluster.pointerDown = true; });
  document.addEventListener("pointerup", () => { cluster.pointerDown = false; refreshCluster(); });
  document.addEventListener("pointercancel", () => { cluster.pointerDown = false; });
  $("partitions").addEventListener("click", (event) => {
    const button = event.target.closest("[data-act]");
    if (!button) return;
    const { act, pod, partition } = button.dataset;
    if (act === "delete-pod") act_("delete-pod", { pod }, `Deleting ${pod}`);
    if (act === "isolate-master" && !cluster.preparing.has(partition)) {
      cluster.preparing.add(partition);
      button.disabled = true;
      button.textContent = "Waiting for replicas…";
      act_(act, { partition: Number(partition) }, `Isolated the master of partition ${partition}. It has no leader now and recovers from S3 by itself`, true)
        .finally(() => { cluster.preparing.delete(partition); refreshCluster(); });
    }
    if (act === "delete-master") act_("delete-master", { partition: Number(partition) }, `Deleting the master of partition ${partition}`);
    if (act === "delete-partition") act_("delete-partition", { partition: Number(partition) }, `Deleting all pods of partition ${partition}`);
  });

  $("delete-all").addEventListener("click", async () => {
    const ok = await confirmDialog(
      "Delete every rations pod?",
      "All partitions lose all their pods at once. They come back, but anything not yet uploaded to S3 is lost.",
      "Delete every pod",
    );
    if (ok) act_("delete-all", {}, "Deleting every pod");
  });

  $("minio").addEventListener("click", (event) => {
    const button = event.target.closest("[data-minio]");
    if (!button) return;
    const start = button.dataset.minio === "start";
    act_(start ? "minio-start" : "minio-stop", undefined, start ? "Starting MinIO" : "Stopping MinIO", true);
  });

  initLoad();
  pollCluster();
}

/** Runs a failure action and reports the result. */
async function act_(name, body, message, noGrace) {
  if (body && $("crash").checked && !noGrace) body = { ...body, grace_seconds: 0 };
  try {
    const out = await api("POST", `/api/actions/${name}`, body);
    const failed = (out.failed || []).length;
    toast(failed ? `${message}: ${failed} failed (${out.failed[0].error})` : message, failed > 0);
  } catch (error) {
    toast(`${message} failed: ${error.message}`, true);
  }
  refreshCluster();
}

async function pollCluster() {
  await refreshCluster();
  setTimeout(pollCluster, 1000);
}

async function refreshCluster() {
  try {
    const [view, list] = await Promise.all([
      api("GET", "/api/cluster"),
      api("GET", `/api/events?since=${cluster.lastEventId}`),
    ]);
    setConnection(true);
    // Two refreshes can overlap (the poll and one after a button); keep each event once.
    for (const event of list.events) {
      if (event.id <= cluster.lastEventId) continue;
      cluster.events.push(event);
      cluster.lastEventId = event.id;
    }
    if (cluster.events.length > 500) cluster.events.splice(0, cluster.events.length - 500);
    renderCluster(view);
    renderTimeline();
  } catch (error) {
    setConnection(false, error.message);
  }
}

function podHtml(pod, partition) {
  const isMaster = pod.role === "master";
  const lag = pod.lag_entries === null || pod.lag_entries === undefined
    ? "–"
    : `${fmt.int(pod.lag_entries)} entries${pod.lag_ms ? ` · ${fmt.int(pod.lag_ms)} ms` : ""}`;
  const rows = [];
  if (pod.role !== "down") {
    rows.push(["term · gen", `${partition.term ?? "–"} · ${pod.generation ?? "–"}`]);
    rows.push(["applied LSN", fmt.int(pod.applied_lsn)]);
    if (isMaster) {
      rows.push(["S3 LSN", `${fmt.int(partition.uploaded_lsn)}`]);
    } else if (pod.role !== "restoring") {
      rows.push(["lag", lag]);
    }
  }
  rows.push(["age", fmt.age(pod.age_secs)]);
  const dl = rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("");
  const state = !pod.present ? "missing" : pod.terminating ? "terminating" : pod.phase && pod.phase !== "Running" ? pod.phase : "";
  return `
    <div class="pod ${esc(pod.role)}${pod.terminating ? " terminating" : ""}" data-pod="${esc(pod.name)}" data-role="${esc(pod.role)}">
      <div class="pod-top">
        <span class="pod-name">${esc(pod.name)}</span>
        ${isMaster ? '<span class="badge-leader" title="Leads this partition and takes its writes">★ LEADER</span>' : ""}
      </div>
      <div class="pod-role">${esc(ROLE_LABEL[pod.role] || pod.role)}${state ? ` <span class="muted">(${esc(state)})</span>` : ""}</div>
      <dl>${dl}</dl>
      ${pod.error && pod.role === "down" ? `<div class="err">${esc(pod.error)}</div>` : ""}
      <div class="pod-foot">
        <button class="btn small danger" data-act="delete-pod" data-pod="${esc(pod.name)}" ${pod.present ? "" : "disabled"}>Delete pod</button>
      </div>
    </div>`;
}

/** What the button "Simulate an isolated master" does, as its tooltip. */
const ISOLATE_HELP = "Cuts the master off, as a broken network would, while no replica is in sync. All pods keep running, "
  + "but none may lead. After about a minute without a leader one of them restores the partition from S3 by itself.";

/** What a partition that no pod may lead waits for, with the time left when the server knows it. */
function waitingHtml(p, minio) {
  if (!p.waiting_for_eligible_replica) return "";
  const seconds = p.restore_in_ms === null ? null : Math.ceil(p.restore_in_ms / 1000);
  const when = seconds === null ? " after a while" : seconds > 0 ? ` in about ${fmt.age(seconds)}` : " any moment now";
  const stopped = minio && !(minio.ready_replicas > 0) ? ", once MinIO runs again" : "";
  return `<span class="recovers" title="The last lease expired and every pod that holds data is out of sync, so none may take it. After orphanRestoreMs a pod restores the partition from S3.">Recovers from S3 by itself${when}${stopped}</span>`;
}

function partitionHtml(p, minio) {
  const noLeader = !p.master;
  const preparing = cluster.preparing.has(String(p.partition));
  const reason = p.last_change_reason
    ? `<span class="tag" title="Why the generation last changed">${esc(p.last_change_reason)}${p.last_change_unix_ms ? " " + esc(fmt.ago(p.last_change_unix_ms)) : ""}</span>`
    : "";
  const behind = p.master_lsn !== null && p.uploaded_lsn !== null ? Math.max(0, p.master_lsn - p.uploaded_lsn) : null;
  const s3 = noLeader
    ? '<span class="bad">no master: nothing is being uploaded</span>'
    : `<span>S3 LSN <b>${fmt.int(p.uploaded_lsn)}</b> of ${fmt.int(p.master_lsn)}${behind ? ` (${fmt.int(behind)} not uploaded yet)` : " (up to date)"}</span>` +
      (p.upload_errors ? `<span class="bad">${fmt.int(p.upload_errors)} upload errors${p.last_upload_error ? ": " + esc(p.last_upload_error) : ""}</span>` : "");
  const waiting = waitingHtml(p, minio);
  const memory = noLeader ? "" : `<span class="p-memory" title="Memory in use on the master, the write log included, and its limit">memory <b>${esc(fmt.mib(p.memory_used_bytes))}</b> of ${esc(fmt.mib(p.memory_limit_bytes))}</span>`;
  const note = p.restore_note ? `<span>restore: ${esc(p.restore_note)}</span>` : "";
  return `
    <section class="partition${noLeader ? " noleader" : ""}" data-partition="${p.partition}">
      <div class="p-head">
        <div class="p-title">
          <h2>Partition ${p.partition}</h2>
          ${noLeader ? '<span class="tag warn">NO LEADER</span>' : `<span class="tag">leader ${esc(p.master)}</span>`}
          <span class="tag" title="Lease transitions + 1">term ${p.term ?? "–"}</span>
          <span class="tag" title="Partition generation">generation ${p.generation ?? "–"}</span>
          ${p.writes_refused ? '<span class="tag warn" title="Nearly full: calls that add data fail with RESOURCE_EXHAUSTED. Reads and deletes work.">refuses new data</span>' : ""}
          ${reason}
        </div>
      </div>
      <div class="p-s3">${s3}${memory}${waiting}${note}</div>
      <div class="pods">${p.pods.map((pod) => podHtml(pod, p)).join("")}</div>
      <div class="p-actions">
        <span class="p-actions-label">Break this partition</span>
        <button class="btn small danger" data-act="isolate-master" title="${esc(ISOLATE_HELP)}" data-partition="${p.partition}" ${preparing || noLeader || p.pods.length < 2 ? "disabled" : ""}>${preparing ? "Waiting for replicas…" : "Simulate an isolated master"}</button>
        <button class="btn small danger" data-act="delete-master" data-partition="${p.partition}" ${noLeader ? "disabled" : ""}>Kill master</button>
        <button class="btn small danger" data-act="delete-partition" data-partition="${p.partition}">Kill all pods</button>
      </div>
    </section>`;
}

function renderCluster(view) {
  const lost = view.partitions.filter((p) => !p.master);
  $("banners").innerHTML = lost.length
    ? lost.map((p) => `<div class="banner" role="alert">Partition ${p.partition} has no leader: writes and master reads fail until ${p.waiting_for_eligible_replica ? "it recovers from S3 by itself. Its card shows about how long that takes" : "a pod takes over or the partition is restored from S3"}.</div>`).join("")
    : "";

  const summary = [
    ["partitions", view.partitions.length],
    ["pods", view.partitions.reduce((n, p) => n + p.pods.length, 0)],
    ["shards per collection", view.shards_per_collection ?? "default (2 × CPUs)"],
    ["release", `${view.release} / ${view.namespace}`],
  ].map(([k, v]) => `<span class="stat">${esc(k)}<b>${esc(v)}</b></span>`).join("");
  if (summary !== cluster.renderedSummary) {
    $("summary").innerHTML = summary;
    cluster.renderedSummary = summary;
  }

  const minio = $("minio");
  const m = view.minio;
  let minioHtml = '<span class="muted">MinIO: unknown</span>';
  if (m && m.desired_replicas !== null && m.desired_replicas !== undefined) {
    const up = m.desired_replicas > 0;
    const ready = m.ready_replicas > 0;
    minioHtml = `<span class="minio-state">MinIO (S3) <span class="state ${up ? "up" : "stopped"}">${up ? (ready ? "running" : "starting") : "stopped"}</span></span>
      <span class="minio-btns">
        <button class="btn small" data-minio="stop" ${up ? "" : "disabled"}>Stop</button>
        <button class="btn small" data-minio="start" ${up ? "disabled" : ""}>Start</button>
      </span>`;
  }
  if (minioHtml !== minio.dataset.html) {
    minio.innerHTML = minioHtml;
    minio.dataset.html = minioHtml;
  }

  const html = view.partitions.map((p) => partitionHtml(p, view.minio)).join("") ||
    '<div class="empty">No partitions found. Is the rations release installed in this namespace?</div>';
  // Never replace the buttons while one is being pressed: the click would be lost.
  if (html !== cluster.renderedPartitions && !cluster.pointerDown) {
    const box = $("partitions");
    const focused = document.activeElement && box.contains(document.activeElement)
      ? document.activeElement.outerHTML : null;
    box.innerHTML = html;
    cluster.renderedPartitions = html;
    if (focused) {
      // Keep keyboard focus on the same button after the redraw.
      const same = [...box.querySelectorAll("button")].find((b) => b.outerHTML === focused);
      if (same) same.focus();
    }
  }
}

function renderTimeline() {
  // Oldest first, to count the seconds since the last action.
  let lastAction = null;
  const rows = cluster.events.map((e) => {
    if (e.kind === "action") lastAction = e.at_unix_ms;
    const since = e.kind !== "action" && lastAction !== null
      ? `<small>+${((e.at_unix_ms - lastAction) / 1000).toFixed(1)}s</small>` : "";
    const where = e.partition === null || e.partition === undefined ? "" : `<b>p${e.partition}</b> `;
    return `<li data-kind="${esc(e.kind)}"><span class="tl-time">${esc(fmt.clock(e.at_unix_ms))}${since}</span>
      <span><span class="tl-kind ${esc(e.kind)}">${esc(KIND_LABEL[e.kind] || e.kind)}</span>${where}${esc(e.detail)}</span></li>`;
  });
  const html = rows.reverse().join("") || '<li class="empty">Nothing observed yet. Press a button on the left.</li>';
  if (html !== cluster.renderedTimeline) {
    $("timeline").innerHTML = html;
    cluster.renderedTimeline = html;
  }
}

// ---------------------------------------------------------------- write load

/** The number box that each of `SAMPLE_ACTIONS` reads on this card. */
const LOAD_BOXES = { add: "load-count", update: "load-share", delete: "load-count" };

/** The index and prefixes the prefix control was drawn for, so that a typed prefix stays while the list is read again. */
const load = { target: "" };

function initLoad() {
  $("load-count").max = DATASETS_MAX;
  $("load-new").addEventListener("click", datasetsOpenForm);
  $("load-index").addEventListener("change", loadDrawPrefix);
  $("load-form").addEventListener("submit", (event) => { event.preventDefault(); loadRun("add"); });
  // Enter would send the form, which adds rows.
  $("load-share").addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); loadRun("update"); } });
  $("load-again").addEventListener("click", loadAgain);
  for (const name of ["update", "delete"]) $(`load-${name}-go`).addEventListener("click", () => loadRun(name));
  document.addEventListener("dataset:changed", ({ detail }) => loadDraw(detail.index));
  document.addEventListener("dataset:list", () => loadDraw($("load-index").value));
}

/** The page opened: reads the list, because an index can be new. */
async function loadShown() {
  const problem = await datasetRead();
  // Without a list the card has nothing else to show.
  if (problem && $("load-form").hidden) loadListProblem(problem);
}

/** Shows why the list could not be read, with the button that reads it again; "" takes both away. */
function loadListProblem(text) {
  datasetsProblem("load-problem", text);
  $("load-again").hidden = !text;
}

/** Reads the list again; the button goes when that works, so the focus moves to what the card shows then. */
async function loadAgain() {
  await loadShown();
  if ($("load-again").hidden) $($("load-form").hidden ? "load-new" : "load-index").focus();
}

/** Draws the card with `index` in its picker (the chosen one when that is gone); the chosen index comes first. */
function loadDraw(index) {
  const names = datasetIndexNames();
  const chosen = picked.index;
  if ($("load-form").hidden) loadListProblem(""); // it was about the list
  $("load-form").hidden = names.length === 0;
  $("load-empty").hidden = names.length > 0;
  const first = names.includes(chosen) ? [chosen] : [];
  $("load-index").replaceChildren(...[...first, ...names.filter((name) => name !== chosen)].map((name) => el("option", { value: name }, name)));
  if (names.length) $("load-index").value = names.includes(index) ? index : chosen;
  loadDrawPrefix();
}

function loadDrawPrefix() {
  const index = $("load-index").value;
  const prefixes = datasetOf(index)?.prefixes || [];
  const target = JSON.stringify([index, prefixes]);
  if (load.target === target) return;
  load.target = target;
  $("load-prefix-host").replaceChildren(samplePrefix("load", index, prefixes));
}

/** Adds, changes or deletes rows of the index in the picker of the card. */
async function loadRun(name) {
  const { route, did } = SAMPLE_ACTIONS[name];
  const index = $("load-index").value;
  const dataset = datasetOf(index);
  if (datasetsBusy() || !dataset) return;
  datasetsPage.said.delete("load-said");
  datasetsShowSaid();
  const body = sampleBody("load", LOAD_BOXES, name, index, dataset.prefixes);
  if (!body) return;
  await datasetsRun(async () => {
    try {
      const job = await datasetsJob("load-job", `/api/datasets/generate/${route}`, body);
      datasetsPage.said.set("load-said", datasetsEnded(index, did, job));
    } finally {
      await datasetsReload(index);
    }
  }, (text) => datasetsProblem("load-problem", text));
}
