// The record panel: one hash with everything it holds, opened beside the page that shows its key, and edited
// there. Any page opens it with `openRecord(key, opener)`. Reads GET /api/lab/documents/{key} (all fields of the
// hash), GET /api/lab/ttl/{key} and GET /api/data/records/{key} (whether the chosen index has it, and what a master
// or a replica holds). Writes only through the hash routes, because a record written through /api/data reaches one
// index: PATCH (save), PUT (replace) and DELETE /api/lab/documents/{key}, PUT and DELETE /api/lab/ttl/{key}. The
// panel stays open when another page or index is chosen, so what is typed is not lost. Types and place are those of the
// chosen index, or of the index that answered (the third argument of `openRecord`) until an index is chosen.
//
// Another file adds a card below the fields with `recordTools.push(() => element)`; `record:open` tells it that another
// record was opened, and `recordWrite` runs its writes. `record:deleted` tells the key of a record the panel deleted.
//
// A page that shows answers pushes to `recordAnswers`: `{ shown(), again() }`. `shown()` gives
// `{ keys, all }` of the answer on screen (`all`: it holds every match), or null; `again()` asks the same query for
// the same page again and resolves when it is drawn. Both run after a save. All text goes through `textContent`,
// text nodes and input values, never `innerHTML`.
"use strict";

const recordAnswers = [];
const recordTools = [];

/** Whether the engine reads a value as a number: a decimal that is not too large, and not so small that it becomes 0. */
function recordIsNumber(value) {
  const [, digits] = /^[+-]?(\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.exec(value) || [];
  return digits !== undefined && Number.isFinite(Number(value)) && (Number(value) !== 0 || !/[1-9]/.test(digits));
}

/**
 * State of the panel. `key` is the open record, null while the panel is closed; `opener` gets the focus back.
 * `rows` are the fields on screen, `fields` and `binary` the ones the server gave (null: no record was read).
 * `seq` numbers the records opened and `placeSeq` the questions for the place in the index: an older answer is
 * dropped. `index` is the index whose answer the record was opened from, "" when none is given: then the chosen one
 * counts (see `recordIndex`). `place` is true, false, null (not known yet) or the text of the problem. `busy` is true during a write.
 */
const record = {
  key: null, opener: null, index: "", rows: [], fields: null, binary: new Set(), place: null,
  seq: 0, placeSeq: 0, busy: false, asking: false,
};

const recordPath = (key) => `/api/lab/documents/${encodeURIComponent(key)}`;

/** The index the panel speaks of; "" when there is none. */
const recordIndex = () => record.index || lab.index;

/** The fields of that index that read the hash field `name`; null while the definition is not known. */
function recordIndexed(name) {
  const definition = labIdx.details.get(recordIndex());
  return definition ? definition.fields.filter((field) => field.name === name) : null;
}

// ---------------------------------------------------------------- the rows

/**
 * One field: `name()` and `value()` as they are typed, `clean`, what of them is stored, `locked`: read only,
 * `out`: a replace leaves it out, and `saved`: the name a new row was saved under, until the record is read again. `type` puts a name and a value in as if they were typed.
 */
function recordRow(name, value, binary) {
  // A text box has only line feeds, so a value with the line ends of Windows gets them back. A value that
  // would not come back as it is stored (mixed line ends, a carriage return alone) is not for editing.
  const lines = value.includes("\r\n") ? "\r\n" : "\n";
  const kept = value.replace(/\r\n?/g, "\n").replace(/\n/g, lines) === value;
  const why = binary ? "Not text, so it is shown as well as it can be, read only. A save never writes it."
    : kept ? "" : "Read only: it has line ends of more than one kind, or a carriage return alone, and a text box would change them.";
  const row = { added: name === null, locked: Boolean(why), out: false, types: el("span", { class: "sl-chips" }) };
  const input = el("textarea", { rows: String(Math.min(8, Math.max(1, value.split("\n").length, Math.ceil(value.length / 40)))), spellcheck: "false", readonly: row.locked, value });
  row.value = () => input.value.replace(/\n/g, lines);
  if (row.added) {
    row.input = el("input", { type: "text", "aria-label": "Name of the new field", placeholder: "name", autocomplete: "off", spellcheck: "false" });
    row.name = () => row.input.value.trim();
    input.setAttribute("aria-label", "Value of the new field");
  } else {
    row.input = input;
    row.name = () => name;
    input.setAttribute("aria-label", name);
  }
  row.type = (typed, text) => { if (row.added) row.input.value = typed; input.value = text; };
  const leave = el("button", { type: "button", class: "btn small", "data-leave-out": "", title: "Replace removes a field that is left out; Save changes keeps it", onclick: () => { row.leaveOut(!row.out); recordSync(); } }, "Leave out");
  row.leaveOut = (out) => {
    row.out = out;
    input.disabled = out;
    row.node.classList.toggle("out", out);
    leave.textContent = out ? "Put back" : "Leave out";
    leave.setAttribute("aria-label", `${leave.textContent}: ${name}`);
  };
  row.read = () => JSON.stringify([row.name(), row.value()]);
  row.clean = row.read();
  row.node = el("div", { class: "rp-field", "data-record-field": row.added ? "" : name, "data-added": row.added },
    el("div", { class: "rp-field-head" },
      row.added ? row.input : el("strong", {}, name === "" ? "(no name)" : name),
      row.types,
      row.added ? el("button", { type: "button", class: "x", "aria-label": "Remove the new field", onclick: () => recordRemoveRow(row) }, "×") : leave),
    input,
    why ? el("span", { class: "hint" }, why) : null);
  if (!row.added) row.leaveOut(false);
  return row;
}

function recordRemoveRow(row) {
  record.rows.splice(record.rows.indexOf(row), 1);
  row.node.remove();
  recordSync();
  $("record-add").focus();
}

function recordAddRow() {
  const row = recordRow(null, "", false);
  record.rows.push(row);
  $("record-fields").append(row.node);
  recordSync();
  row.input.focus();
}

const recordChanged = () => record.rows.filter((row) => !row.locked && !row.out && row.read() !== row.clean);

/** Whether closing the record would lose something: a typed value, or a field marked to be left out. */
const recordUnsaved = () => recordChanged().length > 0 || record.rows.some((row) => row.out);

/** The body of the save with only what was changed, or `{ problem, row }`; `body` is null when there is nothing. */
function recordBody() {
  const fields = new Map();
  for (const row of recordChanged()) {
    const name = row.name();
    if (!name && row.added) return { problem: "Give the new field a name, or remove it.", row };
    if (row.added && record.rows.some((other) => other !== row && other.name() === name)) return { problem: `The record has the field ${name} already.`, row };
    fields.set(name, row.value());
  }
  return { body: fields.size ? { fields: Object.fromEntries(fields) } : null };
}

/** The body of a replace with every field that is not left out, or `{ problem, row }`. */
function recordWholeBody() {
  const wrong = recordBody();
  if (wrong.problem) return wrong;
  const fields = new Map();
  for (const row of record.rows) {
    const name = row.name();
    if (row.out || (row.added && !name)) continue;
    if (record.binary.has(name)) return { problem: `Replace cannot send ${name}: its value is not text. Leave the field out to remove it, or use Save changes.`, row };
    fields.set(name, row.locked ? record.fields[name] : row.value());
  }
  if (!fields.size) return { problem: "A record needs at least one field. Use Delete to remove the whole record." };
  return { body: { fields: Object.fromEntries(fields) } };
}

// ---------------------------------------------------------------- drawing

/** Shows a text in the box `id`, or hides the box when there is none. */
function recordSay(id, text) {
  $(id).textContent = text || "";
  $(id).hidden = !text;
}

/** Keeps the types, "Request JSON" and the button in line with what is typed. */
function recordSync() {
  for (const row of record.rows) {
    const indexed = recordIndexed(row.name());
    const tags = !recordIndex() || !indexed || (row.added && !row.name()) ? []
      : indexed.length ? indexed.flatMap((field) => [el("span", { class: `tag sl-type sl-type-${field.type}` }, field.type), field.no_index ? el("span", { class: "tag" }, "not indexed") : null])
        : [el("span", { class: "tag", "data-outside": "" }, "not in this index")];
    row.types.replaceChildren(...tags.filter(Boolean));
  }
  const { body, problem } = recordBody();
  $("record-json").textContent = body ? JSON.stringify(body, null, 2) : `Nothing to send yet: ${problem || "no value is changed."}`;
  for (const button of $("record-panel").querySelectorAll("[data-writes]")) button.setAttribute("aria-busy", String(record.busy));
  $("record-save").textContent = record.busy ? "Writing…" : "Save changes";
  $("record-set").disabled = record.busy;
}

/** Why the index may not have the record, from its definition. */
function recordWhy() {
  const definition = labIdx.details.get(recordIndex());
  if (!definition) return "";
  if (definition.prefixes.length && !definition.prefixes.some((prefix) => record.key.startsWith(prefix))) {
    return `Its key starts with none of the prefixes of the index (${definition.prefixes.join(", ")}).`;
  }
  const why = definition.filter ? [`The filter of the index leaves it out: ${definition.filter}`] : [];
  for (const { name, type, no_index } of definition.fields) {
    if (type !== "numeric" || no_index || !Object.hasOwn(record.fields, name)) continue;
    if (record.binary.has(name) || !recordIsNumber(record.fields[name])) why.push(`${name} is numeric in the index, and its value is not a number.`);
  }
  return why.join("\n") || "Its prefixes, filter and numeric fields do not explain it; the record may have changed just now.";
}

function recordDrawPlace() {
  const { place } = record;
  const index = recordIndex();
  const known = place === true || place === false;
  const box = $("record-place");
  box.dataset.in = known ? String(place) : "";
  box.textContent = !index ? "No index is chosen."
    : place === null ? "Looking in the index…"
      : place === true ? `In the index ${index}`
        : place === false ? `Not in the index ${index}` : `Could not look in the index ${index}: ${place}`;
  recordSay("record-why", index && place === false ? recordWhy() : "");
}

/** Asks whether the index has the open record. */
async function recordReadPlace() {
  const mine = ++record.placeSeq;
  const index = recordIndex();
  if (!record.fields) return;
  let place = null;
  if (index) {
    try {
      place = (await api("GET", `/api/data/records/${encodeURIComponent(record.key)}?collection=${encodeURIComponent(index)}`)).found;
    } catch (error) {
      place = error.message;
    }
  }
  if (mine !== record.placeSeq || index !== recordIndex()) return;
  record.place = place;
  recordDrawPlace();
}

/**
 * Draws the fields the server gave; what is typed and not saved stays, also when its field is gone by now. A new row
 * with the name of a stored field stays a row of its own, so that a save refuses it, unless a save of it made the field.
 */
function recordDrawRows() {
  const typed = (row) => !row.locked && row.read() !== row.clean;
  const kept = record.rows.filter((row) => row.out || typed(row));
  record.rows = Object.entries(record.fields || {}).map(([name, value]) => recordRow(name, value, record.binary.has(name)));
  for (const old of record.fields ? kept : []) {
    const name = old.name();
    let row = old.added && old.saved !== name ? null : record.rows.find((each) => each.name() === name);
    if (!row && old.out) continue;
    if (!row) record.rows.push(row = recordRow(null, "", false));
    if (!row.locked && typed(old)) row.type(name, old.value());
    if (old.out) row.leaveOut(true);
  }
  $("record-fields").replaceChildren(...record.rows.map((row) => row.node));
}

/** Reads the open record and draws it. Throws when the server does not give it. */
async function recordRead() {
  const mine = record.seq;
  const { key } = record;
  if (key === "" || key === "." || key === "..") throw new Error("A browser cannot ask for a key that is empty, . or .. alone.");
  const [found, ttl] = await Promise.all([
    api("GET", recordPath(key)),
    api("GET", `/api/lab/ttl/${encodeURIComponent(key)}`).catch((error) => ({ problem: error.message })),
  ]);
  if (mine !== record.seq) return;
  record.fields = found.found ? found.fields : null;
  record.binary = new Set(found.binary);
  recordDrawRows();
  $("record-ttl").textContent = ttl.problem ? `Time to live not read: ${ttl.problem}`
    : ttl.has_expiry ? `Expires in ${fmt.age(Math.ceil(ttl.remaining_ms / 1000))}` : "Does not expire";
  $("record-ttl-clear").disabled = !ttl.has_expiry;
  for (const id of ["record-body", "record-tools"]) $(id).hidden = !found.found;
  recordSay("record-missing", found.found ? "" : `There is no record with the key ${key}.`);
  record.place = null;
  recordDrawPlace();
  recordSync();
  await recordReadPlace();
}

// ---------------------------------------------------------------- open, write, close

/** Whether what is typed may go: asks when it is not saved. */
async function recordMayLeave() {
  if (record.asking) return false;
  if (record.key === null || !(record.busy || recordUnsaved())) return true;
  const { busy } = record;
  let leave = false;
  record.asking = true;
  try {
    leave = busy
      ? await confirmDialog("Leave during the save?", `The changes to ${record.key} are being saved. Leaving does not stop the save, and the panel cannot tell you how it ends.`, "Leave")
      : await confirmDialog("Leave without saving?", `The changes to ${record.key} are not saved.`, "Discard changes");
  } finally {
    record.asking = false;
  }
  // The save ended during the question: when it failed, the changes are still there and not saved.
  return leave && busy && !record.busy ? recordMayLeave() : leave;
}

/** The panel speaks of another index from now on: `index`, or with "" the chosen one. */
function recordFollow(index) {
  record.index = index;
  for (const id of ["record-read-error", "record-read-answer"].filter($)) recordSay(id, "");
  if (!record.fields) return;
  record.place = null;
  recordDrawPlace();
  recordSync();
}

/**
 * Opens the panel with the record of a key; `opener` (default: what has the focus) gets the focus when it closes.
 * `index` is the index that answered, when the record is opened from an answer.
 */
async function openRecord(key, opener = document.activeElement, index = "") {
  if (record.key === key && (record.busy || recordUnsaved())) {
    recordFollow(index);
    recordReadPlace();
    $("record-title").focus();
    return;
  }
  if (!await recordMayLeave()) return;
  const mine = ++record.seq;
  record.placeSeq += 1;
  Object.assign(record, { key, opener, index, rows: [], fields: null, busy: false });
  $("record-title").textContent = key === "" ? "(empty key)" : key;
  for (const id of ["record-body", "record-tools"]) $(id).hidden = true;
  $("record-fields").replaceChildren();
  labEmit("record:open", { key });
  for (const id of ["record-error", "record-missing", "record-said"]) recordSay(id, "");
  $("record-panel").hidden = false;
  document.querySelector(".app").classList.add("with-record");
  $("record-title").focus({ preventScroll: true });
  $("record-panel").scrollTop = 0;
  if (opener?.isConnected) opener.scrollIntoView({ block: "nearest" }); // the page beside the panel is narrower now
  try {
    await recordRead();
  } catch (error) {
    if (mine === record.seq) recordSay("record-error", error.message);
  }
}

async function recordClose() {
  if (record.key !== null && await recordMayLeave()) recordShut();
}

/** Closes the panel without a question and gives the focus back. */
function recordShut() {
  const { key, opener } = record;
  record.seq += 1;
  record.placeSeq += 1;
  Object.assign(record, { key: null, opener: null, rows: [], fields: null, busy: false });
  $("record-panel").hidden = true;
  document.querySelector(".app").classList.remove("with-record");
  // The results were drawn again after a save, or another page is open by now.
  const usable = (node) => node?.isConnected && node.offsetParent !== null;
  const target = [opener, ...[...document.querySelectorAll("[data-open-record]")].filter((node) => node.dataset.openRecord === key), $("record-key")].find(usable)
    || document.querySelector(".tab.active");
  target.focus();
  target.scrollIntoView({ block: "nearest" });
}

/** Asks the queries on screen again; gives what to say when the record is gone from an answer that had it. */
async function recordAskAgain(key) {
  const had = recordAnswers.filter((answer) => answer.shown()?.keys.includes(key));
  await Promise.all(recordAnswers.filter((answer) => answer.shown()).map((answer) => answer.again()));
  const now = had.map((answer) => answer.shown()).find((shown) => shown && !shown.keys.includes(key));
  if (!now) return "";
  return now.all ? "The record no longer matches the search, so it left the results."
    : "The record is no longer on this page of the results: it does not match any more, or it moved to another page.";
}

/**
 * Fails when the record is gone. A write to a key that expired or was deleted meanwhile would make a record of the
 * written fields alone. Gives what the server has now.
 */
async function recordStillThere(key) {
  const now = await api("GET", recordPath(key));
  if (!now.found) throw new Error("Nothing was written: the record is gone. It was deleted or it expired after it was opened.");
  return now;
}

/** Tells every section that records were written or deleted. Definitions still being read are read again. */
function recordsChanged() {
  const reading = labIdx.reads.size > 0;
  labChanged(lab.index, "documents");
  if (reading) labReloadAll(); // the change drops the definitions that were on their way
}

/**
 * Runs one write on the open record: `write(key)` calls the server and gives the text to show. Then the record and
 * the queries on screen are read again. `written` runs between the two. Resolves with `{ said }` or `{ problem }`, or
 * with null when another record is open by then, or none; the write goes on in that case.
 */
async function recordWrite(write, written = () => {}) {
  const mine = record.seq;
  const { key } = record;
  const open = () => mine === record.seq;
  let done = false;
  record.busy = true;
  recordSync();
  try {
    const text = await write(key);
    done = true;
    recordsChanged();
    if (open()) {
      written();
      await recordRead();
    }
    const left = await recordAskAgain(key);
    if (!open()) return null;
    const said = [text, left].filter(Boolean).join(" ");
    if (!record.fields) recordSay("record-missing", `${text} There is no record with the key ${key} any more.`);
    return { said };
  } catch (error) {
    return open() ? { problem: done ? `Written, but the record could not be read again: ${error.message}` : error.message } : null;
  } finally {
    if (open()) {
      record.busy = false;
      recordSync();
    }
  }
}

/** Sends the changed fields, or with `replace` every field, which removes the ones that are not sent. */
async function recordSave(replace) {
  if (record.busy || !record.fields) return;
  const { body, problem, row } = replace ? recordWholeBody() : recordBody();
  recordSay("record-error", problem);
  recordSay("record-said", "");
  if (problem) { row?.input.focus(); return; }
  if (!body) {
    recordSay("record-said", record.rows.some((each) => each.out) ? "Nothing is changed. Replace removes the fields that are left out." : "Nothing is changed.");
    return;
  }
  const end = await recordWrite(async (key) => {
    // The save goes on when the panel is left during this read: the question said so.
    const now = await recordStillThere(key);
    const binary = now.binary.find((name) => Object.hasOwn(body.fields, name));
    if (binary !== undefined) throw new Error(`Nothing was written: ${binary} now holds a value that is not text.`);
    const answer = await api(replace ? "PUT" : "PATCH", recordPath(key), body);
    return replace ? `Replaced. ${answer.removed === 1 ? "1 other field was" : `${fmt.int(answer.removed)} other fields were`} removed.` : "Saved.";
  }, () => {
    // The replace removed the fields that are left out. They go now, because the read that follows can fail.
    if (replace) for (const each of record.rows.filter((one) => one.out)) each.node.remove();
    if (replace) record.rows = record.rows.filter((each) => !each.out);
    for (const each of record.rows) {
      if (each.out) continue;
      each.clean = each.read();
      each.saved = each.name();
    }
  });
  if (!end) return;
  recordSay("record-error", end.problem);
  recordSay("record-said", end.said);
  // The field that had the focus was locked for the write, or drawn again.
  if (document.activeElement === document.body) $(replace ? "record-replace" : "record-save").focus({ preventScroll: true });
}

async function recordDelete() {
  if (record.busy || !record.fields) return;
  const mine = record.seq;
  const { key } = record;
  if (!await confirmDialog("Delete this record?", `The record ${key} goes with all its fields, from every index.`, "Delete")) return;
  if (mine !== record.seq || record.busy) return;
  recordSay("record-error", "");
  let deleted = false;
  const end = await recordWrite(async () => {
    ({ deleted } = await api("DELETE", recordPath(key)));
    labEmit("record:deleted", { key });
    return deleted ? "Deleted." : "It was gone already.";
  });
  if (!end) return;
  if (end.problem) { recordSay("record-error", end.problem); return; }
  toast(deleted ? `Deleted ${key}` : `${key} was gone already`);
  if (!record.fields) recordShut();
}

// ---------------------------------------------------------------- time to live, and reading from a replica

/** What the time-to-live form asks for: the body of the call, or `{ problem }`. */
function recordTtlBody() {
  if ($("record-ttl-how").value === "at") {
    const at = Math.floor(new Date($("record-ttl-at").value).getTime() / 1000);
    if (!Number.isFinite(at)) return { problem: "Choose a date and a time." };
    return at * 1000 > Date.now() ? { body: { at } } : { problem: "That time has passed. Choose a later one, or use Delete." };
  }
  const seconds = Number($("record-ttl-seconds").value);
  if (!Number.isSafeInteger(seconds) || seconds < 1) return { problem: "Give a whole number of seconds, 1 or more." };
  return { body: { seconds } };
}

/** Sets the time to live as the form says, or with `clear` takes it away. */
async function recordExpire(clear) {
  if (record.busy || !record.fields) return;
  const { body, problem } = clear ? {} : recordTtlBody();
  recordSay("record-ttl-error", problem);
  recordSay("record-ttl-said", "");
  if (problem) return;
  const end = await recordWrite(async (key) => {
    const { applied } = await api(clear ? "DELETE" : "PUT", `/api/lab/ttl/${encodeURIComponent(key)}`, body);
    if (clear) return applied ? "The record does not expire any more." : "The record had no time to live.";
    if (!applied) throw new Error("Not set: the record is gone.");
    return "The time to live is set.";
  });
  if (!end) return;
  recordSay("record-ttl-error", end.problem);
  recordSay("record-ttl-said", end.said);
  if (clear && document.activeElement === document.body) $("record-ttl-set").focus({ preventScroll: true });
}

function recordTtlCard() {
  const how = el("select", { id: "record-ttl-how", "aria-label": "How the time to live is given", onchange: () => {
    $("record-ttl-seconds").hidden = how.value === "at";
    $("record-ttl-at").hidden = how.value !== "at";
  } }, el("option", { value: "seconds" }, "in seconds"), el("option", { value: "at" }, "at a time"));
  return el("form", { class: "rp-tool", novalidate: true, onsubmit: (event) => { event.preventDefault(); recordExpire(false); } },
    el("h3", {}, "Time to live"),
    el("div", { class: "rp-line" }, how,
      el("input", { type: "number", id: "record-ttl-seconds", min: "1", step: "1", placeholder: "3600", "aria-label": "Seconds from now" }),
      el("input", { type: "datetime-local", id: "record-ttl-at", step: "1", "aria-label": "Time at which the record expires", hidden: true }),
      el("button", { type: "submit", class: "btn", id: "record-ttl-set", "data-writes": "" }, "Set"),
      el("button", { type: "button", class: "btn", id: "record-ttl-clear", "data-writes": "", onclick: () => recordExpire(true) }, "Clear")),
    el("div", { id: "record-ttl-error", class: "error", role: "alert", hidden: true }),
    el("p", { id: "record-ttl-said", role: "status", hidden: true }));
}

/** Reads the record as the index has it, from a master or a replica (only with a cluster). The fields above stay as they are. */
async function recordReadFrom() {
  const mine = record.seq;
  const index = recordIndex();
  recordSay("record-read-error", index ? "" : "Choose an index first: this read goes through one.");
  recordSay("record-read-answer", "");
  if (!index) return;
  const from = $("record-read-from").value;
  let answer = null;
  let problem = "";
  try {
    answer = await api("GET", `/api/data/records/${encodeURIComponent(record.key)}?collection=${encodeURIComponent(index)}&read_preference=${from}`);
  } catch (error) {
    problem = error.message;
  }
  if (mine !== record.seq || index !== recordIndex() || from !== $("record-read-from").value) return;
  recordSay("record-read-error", problem);
  if (answer) {
    recordSay("record-read-answer", [answer.found ? `Found in the index ${index}` : `Not in the index ${index}`,
      ...Object.entries(answer.fields).map(([name, value]) => `${name} = ${value}`),
      ...answer.generations.map(({ partition, generation }) => `partition ${partition}, generation ${generation}`)].join("\n"));
  }
}

function recordReadCard() {
  const forget = () => { recordSay("record-read-error", ""); recordSay("record-read-answer", ""); };
  return el("form", { class: "rp-tool", onsubmit: (event) => { event.preventDefault(); recordReadFrom(); } },
    el("h3", {}, "Read from"),
    el("div", { class: "rp-line" },
      el("select", { id: "record-read-from", "aria-label": "Read from", onchange: forget }, el("option", { value: "master" }, "master"), el("option", { value: "replica_ok" }, "replica")),
      el("button", { type: "submit", class: "btn", id: "record-read-go" }, "Read")),
    el("p", { class: "hint" }, "Shows the record as the index named above has it. A replica can be a moment behind the master."),
    el("div", { id: "record-read-error", class: "error", role: "alert", hidden: true }),
    el("pre", { id: "record-read-answer", class: "rp-answer", role: "status", hidden: true }));
}

// ---------------------------------------------------------------- the panel and the form for a key

/** The form that opens a record by its key. */
function recordOpener() {
  const input = el("input", { type: "text", id: "record-key", "aria-label": "Key of the record", placeholder: "key", autocomplete: "off", spellcheck: "false" });
  // A key typed for one dataset is not left on the page of another.
  let last = null;
  document.addEventListener("dataset:changed", ({ detail: { dataset } }) => {
    const now = dataset && datasetKey(dataset);
    if (last !== null && now !== last) input.value = "";
    last = now;
  });
  return el("form", { class: "rp-open", id: "record-open", onsubmit: (event) => {
    event.preventDefault();
    const key = input.value.trim();
    if (key) openRecord(key, input); else input.focus();
  } }, input, el("button", { type: "submit", class: "btn" }, "Open a record"));
}

/** Builds the panel; called once by `boot()`. */
function initRecord() {
  $("record-panel").append(
    el("header", { class: "rp-head" },
      el("div", {}, el("span", { class: "hint" }, "Record"), el("h2", { id: "record-title", tabindex: "-1" })),
      el("button", { type: "button", class: "btn", id: "record-close", onclick: recordClose }, "Close")),
    el("p", { id: "record-missing", role: "status", hidden: true }),
    el("div", { id: "record-error", class: "error", role: "alert", hidden: true }),
    el("form", { id: "record-body", hidden: true, onsubmit: (event) => { event.preventDefault(); recordSave(false); }, oninput: recordSync },
      el("div", { class: "result-meta" }, el("span", { class: "chip", id: "record-place" }), el("span", { class: "chip", id: "record-ttl" })),
      el("p", { class: "hint", id: "record-why", hidden: true }),
      el("fieldset", { class: "sl-fieldset", id: "record-set" },
        el("div", { id: "record-fields" }),
        el("button", { type: "button", class: "btn small", id: "record-add", onclick: recordAddRow }, "+ field")),
      el("div", { class: "rp-actions" },
        el("button", { type: "submit", class: "btn primary", id: "record-save", "data-writes": "" }, "Save changes"),
        el("button", { type: "button", class: "btn", id: "record-replace", "data-writes": "", onclick: () => recordSave(true) }, "Replace"),
        el("button", { type: "button", class: "btn danger", id: "record-delete", "data-writes": "", onclick: recordDelete }, "Delete"),
        el("p", { id: "record-said", role: "status", hidden: true })),
      el("p", { class: "hint" }, "Save changes sends only the changed fields; the others stay as they are stored. Replace sends every field shown here and removes all others, also the ones you leave out."),
      el("details", { class: "json-details rp-json" }, el("summary", {}, "Request JSON"), el("pre", { id: "record-json" }))),
    el("div", { id: "record-tools", hidden: true }, recordTtlCard(), HAS_CLUSTER && recordReadCard(), recordTools.map((make) => make())));
  document.addEventListener("record:open", () => {
    for (const id of ["record-ttl-error", "record-ttl-said", "record-read-error", "record-read-answer"].filter($)) recordSay(id, "");
    for (const id of ["record-ttl-seconds", "record-ttl-at"]) $(id).value = "";
  });
  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || event.defaultPrevented || event.isComposing || record.key === null || $("confirm").open) return;
    event.preventDefault(); // else the same key press closes the question about unsaved changes
    recordClose();
  });
  window.addEventListener("beforeunload", (event) => { if (record.key !== null && recordUnsaved()) event.preventDefault(); });
  document.addEventListener("lab:index", () => recordFollow(""));
  // The index of the answer is left, or gone. The chosen one is the same, so no `lab:index` tells it.
  const leave = () => { recordFollow(""); recordReadPlace(); };
  document.addEventListener("dataset:auto", () => { if (record.index) leave(); });
  document.addEventListener("dataset:list", () => { if (record.index && !lab.names.includes(record.index)) leave(); });
  document.addEventListener("lab:definition", () => {
    if (!record.fields) return;
    record.place = null;
    recordDrawPlace();
    recordSync();
    recordReadPlace();
  });
}
