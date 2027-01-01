// The cursor mode of the Aggregate section: the pipeline runs once on the server, which hands its rows
// out one batch at a time. Talks to POST /api/lab/cursors, POST /api/lab/cursors/read and
// DELETE /api/lab/cursors/{index}/{id}. `lab-aggregate.js` calls it at a few places: it puts the mode
// switch and the panel on the page, asks for the request (`labCurBody`), and hands over the run button.
//
// A cursor on the page is one object that keeps its own id, index and rows, so an answer always lands on
// the cursor it was asked for, whatever was chosen since. The server hands every batch out once: the page
// asks for one batch at a time, and never repeats a read by itself. An open cursor that leaves the page
// (another one was opened, or the mode was switched) is deleted; when that fails or no answer comes, the
// page says until when it is, or may be, open.
"use strict";

/** The most rows in a batch (the route's limit) and the longest idle time in ms (the server's). */
const LAB_CUR_MAX_BATCH = 1000;
const LAB_CUR_MAX_IDLE = 300000;

/** What the page says when the mode is switched while a cursor is being opened, until the answer comes. */
const LAB_CUR_LATE = "The cursor that was being opened is deleted as soon as the server answers.";

/**
 * What the mode knows. `on`: the section is in cursor mode. `seq` numbers the openings wanted: the cursor
 * of an answer with an older number is deleted at once. `late` is the place in the line under the run button
 * for the outcome of the last opening. `current` is the cursor on the page, or null.
 */
const labCur = { on: false, seq: 0, opening: false, late: null, current: null };

// ---------------------------------------------------------------- small pieces

/** "300 seconds", "1.5 seconds", "1 second". */
function labCurTime(ms) {
  return ms === 1000 ? "1 second" : `${fmt.int(ms / 1000)} seconds`;
}

function labCurRows(count) {
  return count === 1 ? "1 row" : `${count ? fmt.int(count) : "no"} rows`;
}

/**
 * Whether a call failed without the server refusing it, so that nobody knows whether it was done. Two
 * errors come with status 400 after the call was done, or may have been: an answer that is too long for the
 * playground (OutOfRange), and a failure of the pod that keeps the cursor.
 */
function labCurUnsure(error) {
  return error.status === undefined || error.status === 502 || error.status === 503 || error.status === 504
    || /^OutOfRange: |the pod that keeps the cursor failed/.test(error.message);
}

/**
 * Whether a failed read says that the cursor is gone: not found, or, from a pod of a version before the
 * warnings, its rows ended at a missing field.
 */
function labCurEnded(error) {
  return error.status === 404 || (error.status === 400 && error.message.includes("Could not find the value for a parameter name"));
}

/** Whose message a red box holds: without an answer it is the browser's own. */
function labCurBox(error, place) {
  return `The ${error.status === undefined ? "browser" : "server"}'s message is in ${place}`;
}

/**
 * Whether a query was stopped at the time limit typed on the page. A 504 alone does not say so: a call between
 * pods that runs out of time gives one too, and another limit does not help then.
 */
function labPastLimit(error) {
  return error.status === 504 && error.message.includes("timeout_ms");
}

/** Reads a whole number from 1 to `most`: `{ value }` or `{ problem, focus }`. */
function labCurWhole(input, label, most) {
  const { value } = labAggWhole(input, label);
  if (value >= 1 && value <= most) return { value };
  return { problem: `${label} must be a whole number from 1 to ${fmt.int(most)}.`, focus: input };
}

/** "batch 2", "batches 2 and 5", "batches 2, 5 and 6". */
function labCurBatches(numbers) {
  if (numbers.length === 1) return `batch ${numbers[0]}`;
  return `batches ${numbers.slice(0, -1).join(", ")} and ${numbers.at(-1)}`;
}

/**
 * Puts texts and elements in the line under the run button. An element is the place of one outcome: it can
 * be filled in later, without touching the others, and shows nothing once the line says something else.
 */
function labCurSay(...parts) {
  $("lab-agg-said").replaceChildren(...parts.flatMap((part, i) => (i ? [" ", part] : [part])));
}

/** Notes for `ms`, its idle time, that a cursor is, or may be, open without being on the page. */
function labCurLeft(text, ms) {
  const host = $("lab-cur-left");
  const note = el("span", {}, `${text} `);
  host.append(note);
  host.hidden = false;
  setTimeout(() => { note.remove(); host.hidden = !host.children.length; }, ms);
}

/**
 * The request that opens a cursor for a pipeline (`index` or `key_prefix`, `query`, `steps` and its options), as `labAggBody` returns it.
 * The route takes neither `trace` nor `row_limit`: a cursor has no rows for each step.
 */
function labCurBody(pipeline) {
  const count = labCurWhole($("lab-cur-count"), "Rows in a batch", LAB_CUR_MAX_BATCH);
  if (count.problem) return { pipeline, ...count };
  const idle = labCurWhole($("lab-cur-idle"), "The longest idle time", LAB_CUR_MAX_IDLE);
  if (idle.problem) return { pipeline, ...idle };
  return { pipeline, body: { ...pipeline, count: count.value, max_idle_ms: idle.value } };
}

/** What tells two pipelines apart, the index or key prefix and how the rows are read aside. */
function labCurKey({ index, key_prefix, count, max_idle_ms, ...pipeline }) {
  return JSON.stringify(pipeline);
}

// ---------------------------------------------------------------- the panel

/** The cursor of an opening answer, with its panel; the answer's rows are its first batch. */
function labCurMake(body, answer) {
  const cur = {
    id: answer.id, index: answer.index || body.index, prefix: body.key_prefix, size: body.count, idle: body.max_idle_ms, asked: labCurKey(body),
    kinds: body.steps.map((step) => Object.keys(step)[0]), total: answer.total,
    // `lost`: the batches after which a read failed. `doubt`: the call ("read" or "delete") that may have
    // ended the cursor without the page knowing; the state stays "open", so that both buttons work.
    state: "open", doubt: "", busy: "", batches: 0, rows: 0, names: [], lost: [],
  };
  const stat = (name, key) => {
    cur[key] = el("b", { "data-cursor": key });
    return el("span", { class: "stat" }, name, cur[key]);
  };
  cur.line = el("p", { class: "sl-cur-state", id: "lab-cur-state" });
  cur.error = el("div", { class: "error sl-ag-error", role: "alert", id: "lab-cur-error", hidden: true });
  cur.note = el("p", { class: "sl-ag-note warn", id: "lab-cur-note", hidden: true });
  cur.gap = el("p", { class: "sl-ag-note warn", id: "lab-cur-gap", hidden: true });
  cur.warnings = el("div", { class: "sl-ag-note warn", id: "lab-cur-warnings", role: "status", hidden: true });
  cur.read = el("button", { type: "button", class: "btn primary", id: "lab-cur-read", onclick: () => labCurRead(cur) });
  cur.drop = el("button", { type: "button", class: "btn danger", id: "lab-cur-delete", onclick: () => labCurDelete(cur) });
  cur.head = el("tr", {}, el("th", { scope: "col", class: "num" }, "#"));
  cur.table = el("table", {}, el("thead", {}, cur.head));
  cur.wrap = el("div", { class: "table-wrap sl-result-table sl-ag-table", id: "lab-cur-table", tabindex: "0", role: "region", "aria-label": "Rows read so far" }, cur.table);
  cur.none = el("p", { class: "muted sl-ag-none", id: "lab-cur-none" });
  cur.panel = el("section", { class: "card sl-cur", id: "lab-cur-panel", tabindex: "-1", "aria-labelledby": "lab-cur-title", "aria-describedby": "lab-cur-state" },
    el("div", { class: "sl-cur-head" },
      el("h3", { class: "card-title", id: "lab-cur-title" }, "Cursor"),
      el("div", { class: "sl-cur-tools" }, cur.read, cur.drop)),
    cur.line, cur.error, cur.note, cur.gap, cur.warnings,
    el("div", { class: "result-meta sl-meta" }, stat("Id", "showId"), stat(body.key_prefix === undefined ? "Index" : "Answered by", "showIndex"), stat("Rows read", "showRows"), stat("Rows in a batch", "showSize"), stat("Total in the first batch", "showTotal")),
    cur.wrap, cur.none,
    el("p", { class: "hint sl-note", id: "lab-cur-total" }, labAggTotal({ total: cur.total }, cur.kinds, cur.kinds.length - 1)));
  cur.showId.textContent = cur.id === "0" ? "none" : cur.id;
  cur.showIndex.textContent = cur.index;
  cur.showSize.textContent = fmt.int(cur.size);
  cur.showTotal.textContent = fmt.int(cur.total);
  labCurBatch(cur, answer);
  return cur;
}

/** Adds the rows of an answer below the ones read before. The id "0" says that it was the last batch. */
function labCurBatch(cur, answer) {
  cur.batches += 1;
  // A field that shows up only now gets a column of its own; the rows read before have nothing in it.
  for (const row of answer.rows) {
    for (const { name } of row) {
      if (cur.names.includes(name)) continue;
      cur.names.push(name);
      cur.head.append(el("th", { scope: "col" }, name));
      for (const old of cur.table.querySelectorAll("tr[data-row]")) old.append(labAggCell([], name));
    }
  }
  const body = el("tbody", { "data-batch": String(cur.batches) },
    el("tr", { class: "sl-cur-batch" }, el("th", { scope: "rowgroup" }, el("span", {}, `Batch ${cur.batches}: ${labCurRows(answer.rows.length)}`))),
    answer.rows.map((row, i) => el("tr", { "data-row": "" }, el("td", { class: "num sl-pos" }, fmt.int(cur.rows + i + 1)), cur.names.map((name) => labAggCell(row, name)))));
  cur.table.append(body);
  for (const line of cur.table.querySelectorAll(".sl-cur-batch > th")) line.colSpan = cur.names.length + 1;
  cur.rows += answer.rows.length;
  // Only the last batch has warnings.
  labAggShowWarnings(cur.warnings, answer.warnings);
  if (answer.id === "0") cur.state = "finished";
  // The new batch comes to the top of the table, under its head.
  if (cur.batches > 1) cur.wrap.scrollTop += body.getBoundingClientRect().top - cur.wrap.getBoundingClientRect().top - cur.head.getBoundingClientRect().height;
}

/** The name of the state of a cursor, and what it means. */
function labCurStateText(cur) {
  const idle = `the server drops it when nobody reads it for ${labCurTime(cur.idle)}.`;
  switch (cur.state) {
    case "open":
      if (cur.doubt === "delete") return ["Perhaps open", `It is not known whether the cursor was deleted. Press Delete cursor again to find out. If it is open, ${idle}`];
      if (cur.doubt === "read") return ["Perhaps open", `The last read failed. If it took the last batch, the cursor is gone. Read the next batch or delete the cursor to find out. If it is open, ${idle}`];
      return ["Open", `Read the next batch, or delete the cursor. If you do neither, ${idle}`];
    case "finished": return ["Finished", cur.id === "0" ? "The first batch was also the last batch, so there is no cursor to read or delete." : "That was the last batch; the cursor is gone."];
    case "deleted": return ["Deleted", "You deleted this cursor. The rows it had not handed out yet are gone with it."];
    default:
      if (cur.dropped) return ["Gone", "The index of this cursor was dropped, so the rows it had not handed out yet cannot be read any more."];
      return ["Gone", "The server no longer has this cursor. Open a new one to read the rows again."];
  }
}

/** Why the rows read so far show no table: none of them has a field. */
function labCurNoFields({ rows, kinds }) {
  const these = rows === 1 ? "The row read so far has" : "The rows read so far have";
  // The last step that gives the rows their fields.
  const from = Math.max(kinds.lastIndexOf("load"), kinds.lastIndexOf("group_by"));
  if (from < 0) return `${these} no fields: the cursor's pipeline loads none. To see values, add a load step at the top and open a new cursor.`;
  const step = `step ${from + 1} of the cursor's pipeline`;
  return kinds[from] === "load" ? `${these} none of the fields that ${step} loads. Check the field names there.`
    : `${these} no fields: the group in ${step} has nothing ticked and nothing calculated.`;
}

/** What the owner changed since the cursor was opened, if anything. */
function labCurNote(cur, built) {
  const open = cur.state === "open";
  const { key_prefix: prefix } = labTarget();
  if (prefix === undefined ? lab.index !== cur.index : prefix !== cur.prefix) {
    return `${prefix !== undefined ? "The index is now chosen automatically, but this" : lab.index ? `The index chosen above is now ${lab.index}, but this` : "This"} cursor belongs to ${cur.index}.${open ? ` Reading and deleting it still go to ${cur.index}.` : ""}`;
  }
  if (built.pipeline && labCurKey(built.pipeline) === cur.asked) return "";
  return "You changed the pipeline since this cursor was opened. It has only rows of the old pipeline; open a new cursor for the changed one.";
}

/** Brings the mode switch and the panel up to date; `built` is what `labAggBody` returned. */
function labCurSync(built) {
  $("lab-cur-options").hidden = !labCur.on;
  const cur = labCur.current;
  if (!cur) return;
  const [word, text] = labCurStateText(cur);
  cur.panel.dataset.state = cur.state;
  cur.panel.setAttribute("aria-busy", String(cur.busy !== ""));
  cur.line.replaceChildren(el("strong", {}, word), ` ${text}`);
  cur.note.textContent = labCurNote(cur, built);
  cur.note.hidden = !cur.note.textContent;
  cur.gap.hidden = cur.lost.length === 0;
  cur.gap.textContent = cur.lost.length ? `Rows can be missing after ${labCurBatches(cur.lost)}: ${cur.lost.length === 1 ? "a read" : "some reads"} failed. A batch the server had already handed out does not come again; open a new cursor to read every row.` : "";
  cur.showRows.textContent = fmt.int(cur.rows);
  cur.wrap.hidden = cur.names.length === 0;
  cur.none.hidden = !cur.wrap.hidden;
  cur.none.textContent = cur.rows ? labCurNoFields(cur) : "The pipeline gave no rows.";
  cur.read.textContent = cur.busy === "read" ? "Reading…" : "Read next batch";
  cur.drop.textContent = cur.busy === "delete" ? "Deleting…" : "Delete cursor";
  const focused = document.activeElement;
  for (const button of [cur.read, cur.drop]) {
    // During a call the buttons keep the focus and ignore presses; after the end they are off for good.
    button.setAttribute("aria-disabled", String(cur.busy !== ""));
    button.disabled = cur.state !== "open";
  }
  // The panel takes the focus from a button that went off: it is described by the state line.
  if (cur.read.disabled && (focused === cur.read || focused === cur.drop)) cur.panel.focus({ preventScroll: true });
}

/** Puts a cursor in the panel in place of the one there, or empties the panel (null). */
function labCurShow(cur) {
  const host = $("lab-cur-host");
  const focused = host.contains(document.activeElement);
  labCur.current = cur;
  host.replaceChildren(...(cur ? [cur.panel] : []));
  labAggSync();
  if (cur && focused) cur.panel.focus({ preventScroll: true });
}

function labCurError(cur, text) {
  cur.error.textContent = text;
  cur.error.hidden = !text;
}

// ---------------------------------------------------------------- calls

function labCurRemove(cur) {
  return api("DELETE", `/api/lab/cursors/${encodeURIComponent(cur.index)}/${encodeURIComponent(cur.id)}`);
}

/**
 * Deletes an open cursor that left the page, and resolves with a sentence about it. When the delete
 * fails, a note says for the cursor's idle time that it is, or may be, still open.
 */
async function labCurRelease(cur) {
  const name = `cursor ${cur.id} on ${cur.index}`;
  try {
    await labCurRemove(cur);
    return `Deleted ${name}.`;
  } catch (error) {
    if (error.status === 404) return `The server had already dropped ${name}.`;
    const until = `until nobody has read it for ${labCurTime(cur.idle)}`;
    if (cur.doubt || labCurUnsure(error)) {
      labCurLeft(`Could not tell whether ${name} was deleted (${error.message}). It may still be open, ${until}.`, cur.idle);
      return `Perhaps ${name} is still open.`;
    }
    labCurLeft(`Could not delete ${name} (${error.message}). It stays open ${until}.`, cur.idle);
    return `Could not delete ${name}.`;
  }
}

/** Ends an opening nobody waits for any more, because the mode was switched; resolves with a sentence about it. */
async function labCurLate(body, answer) {
  const cur = labCurMake(body, answer);
  return cur.state === "open" ? labCurRelease(cur) : "The cursor that was being opened had only one batch, so there was nothing to delete.";
}

/** A sentence about an opening that failed; a note is added when the server may have opened the cursor. */
function labCurNotOpened(body, error) {
  if (!labCurUnsure(error)) return "No cursor was opened.";
  labCurLeft(`Could not tell whether a cursor was opened on ${body.index ?? (body.key_prefix === "" ? "all keys" : `the keys ${body.key_prefix}`)} (${error.message}). If the server did open one, it drops it when nobody reads it for ${labCurTime(body.max_idle_ms)}.`, body.max_idle_ms);
  return "The cursor that was being opened may be open.";
}

/** Opens a cursor with the form as it is. Does nothing while one is being opened. */
async function labCurOpen() {
  if (labCur.opening) return;
  const built = labAggBody();
  labAggProblem(built);
  if (built.problem) return;
  const mine = ++labCur.seq;
  const { body } = built;
  const late = el("span");
  labCur.late = late;
  labCur.opening = true;
  labAggSync();
  labAggSay("Opening the cursor…");
  let answer;
  try {
    answer = await api("POST", "/api/lab/cursors", body);
  } catch (error) {
    const outcome = labCurNotOpened(body, error);
    if (mine !== labCur.seq) { late.textContent = outcome; return; }
    labCur.opening = false;
    labAggSync();
    labShowError("aggregate", error.message);
    labAggSay(`${outcome} ${labCurBox(error, "the red box above")}; your steps are kept.${
      labAggRefused(error) && !labCurUnsure(error) ? " To find the step it is about, run the pipeline with All rows." : ""}`);
    return;
  }
  if (mine !== labCur.seq) { late.textContent = await labCurLate(body, answer); return; }
  const cur = labCurMake(body, answer);
  labCur.opening = false;
  labClearError("aggregate");
  const old = labCur.current;
  labCurShow(cur);
  const said = cur.state === "open" ? `Opened cursor ${cur.id} on ${cur.index} and read ${labCurRows(cur.rows)}.` : `Done: ${labCurRows(cur.rows)}, all in the first batch.`;
  const dropped = el("span");
  labCurSay(said, dropped);
  if (old && old.state === "open") dropped.textContent = await labCurRelease(old);
}

/** Reads the next batch of a cursor, one read at a time. */
async function labCurRead(cur) {
  if (cur.busy || cur.state !== "open") return;
  cur.busy = "read";
  labAggSync();
  let said;
  try {
    const answer = await api("POST", "/api/lab/cursors/read", { index: cur.index, id: cur.id });
    labCurError(cur, "");
    cur.doubt = "";
    labCurBatch(cur, answer);
    said = `Read batch ${cur.batches}: ${labCurRows(answer.rows.length)}.${cur.state === "finished" ? " That was the last batch." : ""}`;
  } catch (error) {
    labCurError(cur, error.message);
    if (labCurEnded(error)) cur.state = "gone";
    else {
      // The server may have handed the batch out, and it may have been the last one.
      if (!cur.lost.includes(cur.batches)) cur.lost.push(cur.batches);
      cur.doubt = cur.doubt || "read";
    }
    said = `No batch came. ${labCurBox(error, "the red box of the cursor")}.`;
  }
  labCurDone(cur, said);
}

/** Deletes a cursor on the owner's word. */
async function labCurDelete(cur) {
  if (cur.busy || cur.state !== "open") return;
  cur.busy = "delete";
  labAggSync();
  let said;
  try {
    await labCurRemove(cur);
    labCurError(cur, "");
    cur.state = "deleted";
    said = `Deleted cursor ${cur.id} on ${cur.index}.`;
  } catch (error) {
    labCurError(cur, error.message);
    if (error.status === 404) cur.state = "gone";
    else if (labCurUnsure(error)) cur.doubt = "delete";
    const outcome = cur.state === "gone" ? "The server no longer has this cursor."
      : cur.doubt === "delete" ? "It is not known whether the cursor was deleted. Press Delete cursor again to find out." : "The cursor was not deleted.";
    said = `${outcome} ${labCurBox(error, "the red box of the cursor")}.`;
  }
  labCurDone(cur, said);
}

/** Ends a call on a cursor; one that left the page meanwhile has nothing to show. */
function labCurDone(cur, said) {
  cur.busy = "";
  if (cur !== labCur.current) return;
  labAggSync();
  labAggSay(said);
}

// ---------------------------------------------------------------- the mode switch

/** Switches the mode. The rows of the other mode go, and an open cursor is deleted. */
async function labCurMode(on) {
  if (labCur.on === on) return;
  const old = labCur.current;
  const { opening } = labCur;
  labCur.on = on;
  labCur.seq += 1;
  labCur.opening = false;
  labAggDropRun();
  labCurShow(null);
  // The delete and the opening can end in either order: each outcome has a place of its own.
  const dropped = el("span");
  if (opening) labCur.late.textContent = LAB_CUR_LATE;
  labCurSay(dropped, ...(opening ? [labCur.late] : []));
  if (old && old.state === "open") dropped.textContent = await labCurRelease(old);
}

/** The mode switch, the two numbers of a cursor, and the note about cursors left open. */
function labCurControls() {
  const mode = (id, on, text) => el("label", { class: "sl-toggle" },
    el("input", { type: "radio", name: "lab-agg-mode", id, checked: labCur.on === on, onchange: () => labCurMode(on) }), text);
  const number = (id, value, most) => {
    const input = el("input", { type: "number", id, min: "1", max: String(most), step: "1", inputmode: "numeric" });
    input.value = String(value);
    return input;
  };
  return [
    el("div", { class: "sl-toggles sl-cur-modes", role: "radiogroup", "aria-labelledby": "lab-agg-mode-title" },
      el("span", { class: "sl-cheats-title", id: "lab-agg-mode-title" }, "Read the answer as"),
      mode("lab-agg-mode-all", false, "All rows"), mode("lab-agg-mode-cursor", true, "Cursor")),
    el("div", { id: "lab-cur-options", hidden: true },
      el("div", { class: "sl-ag-row" },
        el("label", {}, "Rows in a batch", number("lab-cur-count", 5, LAB_CUR_MAX_BATCH)),
        el("label", {}, "Longest idle time, ms", number("lab-cur-idle", LAB_CUR_MAX_IDLE, LAB_CUR_MAX_IDLE))),
      el("p", { class: "hint sl-note" }, "The server runs the pipeline once, keeps the rows, and hands them out one batch at a time. A cursor nobody reads for the idle time is dropped. The steps below show no rows of their own in this mode.")),
    el("p", { class: "sl-ag-note warn", id: "lab-cur-left", role: "status", hidden: true }),
  ];
}

// ---------------------------------------------------------------- the index of a cursor is gone

/** The cursor of a dropped index cannot be read any more; `gone` tells, for the name of an index, whether it was dropped. */
function labCurForget(gone) {
  const cur = labCur.current;
  if (!cur || !["open", "gone"].includes(cur.state) || !gone(cur.index)) return;
  cur.state = "gone";
  cur.dropped = true;
  labAggSync();
}

document.addEventListener("lab:changed", ({ detail }) => { if (detail.what === "index") labCurForget((name) => name === detail.index); });
document.addEventListener("lab:indexes", ({ detail }) => labCurForget((name) => !detail.names.includes(name)));
