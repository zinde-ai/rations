// The progress of a job that writes in the background: the bar that every page with a job draws. Talks to
// /api/data/jobs of the playground. Plain JavaScript, no build step.
"use strict";

function generationsText(list) {
  return (list || []).map((g) => `p${g.partition} gen ${g.generation}`).join(", ");
}

/** Draws a job in the progress bar `id`: the element itself, its `-bar` and its `-text`. */
function showJob(job, id) {
  $(id).hidden = false;
  const bar = $(`${id}-bar`);
  const pct = job.total ? Math.min(100, Math.round((100 * job.done) / job.total)) : 0;
  bar.style.width = `${job.state === "done" ? 100 : pct}%`;
  bar.className = job.state === "failed" ? "failed" : "";
  const parts = [
    `${job.kind} ${job.state}`,
    `${fmt.int(job.done)} / ${fmt.int(job.total)}`,
    `${fmt.int(job.records_per_sec)} records/s`,
    `${(job.elapsed_ms / 1000).toFixed(1)} s`,
  ];
  if (job.rejected) parts.push(`${fmt.int(job.rejected)} rejected${job.first_rejection ? ` (${job.first_rejection})` : ""}`);
  if (job.error) parts.push(`error: ${job.error}`);
  const gens = generationsText(job.generations);
  if (HAS_CLUSTER && gens) parts.push(gens);
  $(`${id}-text`).textContent = parts.join(" · ");
}

/** Draws a job in the progress bar `id` until it ends; resolves with what it was then. */
async function followJob(job, id) {
  showJob(job, id);
  while (job.state === "running") {
    await new Promise((resolve) => setTimeout(resolve, 400));
    job = await api("GET", `/api/data/jobs/${job.id}`);
    showJob(job, id);
  }
  return job;
}
