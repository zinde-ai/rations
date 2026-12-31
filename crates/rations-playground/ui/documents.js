// The Documents page (section "documents"): the keys of the chosen dataset with their fields, one list for each of
// its prefixes, a form for a new document, and what can be done with several at once. A key opens the record panel
// (record.js), which is the one editor. Reads GET /api/lab/keys; writes with PATCH /api/lab/documents/{key} and
// POST /api/lab/keys/delete. All text goes through text nodes and input values, never `innerHTML`.
"use strict";

/** The most columns of a list; a record with more fields shows them all in the panel. */
const DOCS_COLUMNS = 40;

/**
 * State of the page. `dataset` is the key of the dataset the lists are of ("" means none), `lists` one
 * `{ prefix, starts, page }` for each prefix: `starts` holds the `after` of each page up to the one on screen, and
 * `page` is the server's answer, null until there is one. `ticked` are keys, also of other pages. `seq` numbers the
 * reads: an older answer is dropped. `busy` is true while a write of this page runs.
 */
const docs = { dataset: "", lists: [], ticked: new Set(), seq: 0, busy: false, fields: "" };

/** The prefixes to list. One that starts with another of the dataset is left out: the list of the other has its keys. */
function docsPrefixes() {
  const prefixes = picked.dataset?.prefixes || [];
  return prefixes.length ? prefixes.filter((prefix) => !prefixes.some((other) => other !== prefix && prefix.startsWith(other))) : [""];
}

const docsCount = (count) => (count === 1 ? "1 document" : `${fmt.int(count)} documents`);

// ---------------------------------------------------------------- the lists

/** Reads the page on screen of every list again. A page that is empty by now gives way to the one before. */
async function docsRead() {
  const mine = ++docs.seq;
  if (!docs.dataset) return;
  const limit = $("docs-limit").value;
  const read = async (list) => {
    let { starts } = list;
    for (;;) {
      const query = new URLSearchParams({ prefix: list.prefix, limit });
      if (starts.length > 1) query.set("after", starts.at(-1));
      const page = await api("GET", `/api/lab/keys?${query}`);
      if (page.keys.length || page.next !== null || starts.length === 1) return { starts, page };
      starts = starts.slice(0, -1);
    }
  };
  let answers = null;
  let problem = "";
  try {
    answers = await Promise.all(docs.lists.map(read));
  } catch (error) {
    problem = error.message;
  }
  if (mine !== docs.seq) return;
  labSetErrors("documents", { call: problem });
  if (answers) docs.lists.forEach((list, i) => Object.assign(list, answers[i]));
  docsDraw();
}

/** Shows another page of a list. */
async function docsTurn(list, starts) {
  const before = list.starts;
  list.starts = starts;
  const page = list.page;
  await docsRead();
  if (list.page === page && list.starts === starts) list.starts = before; // it was not read
  docsDraw();
}

function docsTable(list) {
  const { keys } = list.page;
  const has = new Set(keys.flatMap((each) => Object.keys(each.fields)));
  const indexed = (picked.definition?.fields || []).map((field) => field.name);
  const names = [...new Set([...indexed.filter((name) => has.has(name)), ...[...has].sort()])];
  const shown = names.slice(0, DOCS_COLUMNS);
  const documents = keys.filter((each) => each.kind === "hash").map((each) => each.key);
  const all = el("input", { type: "checkbox", "data-tick-all": "", "aria-label": "Tick every document of this page", checked: documents.length > 0 && documents.every((key) => docs.ticked.has(key)), onchange: () => {
    for (const key of documents) if (all.checked) docs.ticked.add(key); else docs.ticked.delete(key);
    for (const box of table.querySelectorAll("[data-tick]")) box.checked = all.checked;
    docsSync();
  } });
  const rows = keys.map(({ key, kind, fields, binary }) => {
    if (kind !== "hash") return el("tr", { "data-key": key }, el("td", { class: "dc-tick" }), el("td", {}, key), shown.length ? el("td", { colspan: String(shown.length), class: "muted" }, "a suggestion dictionary, not a document") : null);
    const tick = el("input", { type: "checkbox", "data-tick": key, "aria-label": `Tick ${key}`, checked: docs.ticked.has(key), onchange: () => {
      if (tick.checked) docs.ticked.add(key); else docs.ticked.delete(key);
      all.checked = documents.every((each) => docs.ticked.has(each));
      docsSync();
    } });
    return el("tr", { "data-key": key },
      el("td", { class: "dc-tick" }, tick),
      el("td", {}, el("button", { type: "button", class: "sl-key", "data-open-record": key, onclick: (event) => openRecord(key, event.currentTarget) }, key === "" ? "(empty key)" : key)),
      shown.map((name) => el("td", { "data-field": name }, !Object.hasOwn(fields, name) ? el("span", { class: "muted" }, "–")
        : binary.includes(name) ? el("span", { class: "muted" }, "not text") : el("span", { class: "dc-value" }, fields[name]))));
  });
  const table = el("div", { class: "table-wrap sl-result-table dc-table" }, el("table", {},
    el("thead", {}, el("tr", {}, el("th", { scope: "col" }, all), el("th", { scope: "col" }, "Key"), shown.map((name) => el("th", { scope: "col" }, name === "" ? "(no name)" : name)))),
    el("tbody", {}, rows)));
  return [table, names.length > shown.length ? el("p", { class: "hint" }, `${fmt.int(names.length - shown.length)} more fields have no column here. Open a record to see all of its fields.`) : null];
}

function docsList(list) {
  const { page, starts, prefix } = list;
  const title = prefix === "" ? "Every key" : prefix;
  const prev = el("button", { type: "button", class: "btn small", "data-turn": "prev", onclick: () => docsTurn(list, starts.slice(0, -1)) }, "‹ Previous");
  const next = el("button", { type: "button", class: "btn small", "data-turn": "next", onclick: () => docsTurn(list, [...starts, page.next]) }, "Next ›");
  prev.disabled = starts.length === 1;
  next.disabled = !page || page.next === null;
  return el("section", { class: "card dc-list", "data-prefix": prefix },
    el("h3", { class: "card-title" }, title, page ? el("span", { class: "tag", "data-total": "" }, page.total === 1 ? "1 key" : `${fmt.int(page.total)} keys`) : null),
    !page ? el("p", { class: "muted" }, "Reading the list…")
      : page.keys.length ? docsTable(list) : labEmpty("No document here", "Add one with New document, or write sample rows on the Datasets page."),
    el("div", { class: "pager dc-pager" }, prev, el("span", { class: "muted", "data-page": "" }, `Page ${fmt.int(starts.length)}`), next));
}

/** Draws the lists; the control that had the focus gets it back. */
function docsDraw() {
  const host = $("docs-lists");
  const had = host.contains(document.activeElement) ? document.activeElement : null;
  const at = had?.closest("[data-prefix]")?.dataset.prefix;
  const data = had && Object.entries(had.dataset)[0];
  host.replaceChildren(...docs.lists.map(docsList));
  if (had) {
    const section = [...host.children].find((node) => node.dataset.prefix === at);
    const same = data && [...section?.querySelectorAll("button, input") || []].find((node) => !node.disabled && node.dataset[data[0]] === data[1]);
    (same || section?.querySelector("button:not(:disabled)"))?.focus({ preventScroll: true });
  }
  docsSync();
}

// ---------------------------------------------------------------- several documents

function docsSync() {
  const count = docs.ticked.size;
  $("docs-ticked").textContent = count ? `${docsCount(count)} ticked` : "Tick documents to work on several at once.";
  for (const id of ["docs-exist", "docs-delete", "docs-untick"]) $(id).disabled = !count || docs.busy;
  $("docs-new-set").disabled = docs.busy;
}

/**
 * Runs one call of the page, one at a time. A failure is in the red box of the page, or in a toast when another
 * dataset was chosen meanwhile.
 */
async function docsBusy(work) {
  if (docs.busy) return;
  const { dataset } = docs;
  docs.busy = true;
  recordSay("docs-said", "");
  docsSync();
  try {
    await work();
  } catch (error) {
    if (dataset === docs.dataset) labShowError("documents", error.message); else toast(error.message, true);
  } finally {
    docs.busy = false;
    docsSync();
  }
}

function docsExist() {
  const keys = [...docs.ticked];
  const { dataset } = docs;
  return docsBusy(async () => {
    const { count } = await api("POST", "/api/lab/keys/exists", { keys });
    if (dataset !== docs.dataset) return;
    labClearError("documents");
    recordSay("docs-said", count === keys.length ? `${keys.length === 1 ? "The ticked document exists" : `All ${fmt.int(count)} ticked documents exist`}.` : `${fmt.int(count)} of ${docsCount(keys.length)} exist. The others were deleted or expired.`);
  });
}

async function docsDelete() {
  const keys = [...docs.ticked];
  const { dataset } = docs;
  const named = keys.slice(0, 10).join("\n") + (keys.length > 10 ? `\nand ${fmt.int(keys.length - 10)} more` : "");
  if (!await confirmDialog(`Delete ${docsCount(keys.length)}?`, `They go from every index:\n${named}`, "Delete")) return;
  if (dataset !== docs.dataset) return;
  await docsBusy(async () => {
    const { count } = await api("POST", "/api/lab/keys/delete", { keys });
    for (const key of keys) docs.ticked.delete(key);
    recordsChanged();
    if (keys.includes(record.key) && !record.busy) recordRead().catch((error) => recordSay("record-error", error.message));
    await recordAskAgain(null);
    if (dataset === docs.dataset) recordSay("docs-said", `Deleted ${docsCount(count)}.${count < keys.length ? " The others were gone already." : ""}`);
  });
  if (document.activeElement === document.body) $("docs-new-open").focus();
}

// ---------------------------------------------------------------- a new document

/** Offers the fields of the chosen index; what is typed in a field that both indexes have stays. */
function docsDrawFields() {
  const fields = [...new Map((picked.definition?.fields || []).map((field) => [field.name, field])).values()];
  const signature = JSON.stringify([docs.dataset, fields.map(({ name, type }) => [name, type])]);
  if (signature === docs.fields) return;
  docs.fields = signature;
  const typed = new Map([...$("docs-new-fields").querySelectorAll("textarea")].map((input) => [input.dataset.newField, input.value]));
  $("docs-new-fields").replaceChildren(...fields.map(({ name, type }) => el("label", {},
    el("span", { class: "dc-name" }, name, el("span", { class: `tag sl-type sl-type-${type}` }, type)),
    el("textarea", { rows: "1", "data-new-field": name, spellcheck: "false", value: typed.get(name) || "" }))));
}

function docsBlankForm() {
  $("docs-new-key").value = $("docs-new-prefix").value;
  for (const input of $("docs-new-fields").querySelectorAll("textarea")) input.value = "";
  recordSay("docs-new-problem", "");
}

function docsOpenForm(open) {
  $("docs-new").hidden = !open;
  $("docs-new-open").setAttribute("aria-expanded", String(open));
  if (open) $("docs-new-key").focus();
}

/** What the form asks for: `{ key, fields }`, or `{ problem, focus }`. */
function docsNewBody() {
  const input = $("docs-new-key");
  const key = input.value.trim();
  const prefixes = docsPrefixes();
  if (!key || key === "." || key === "..") return { problem: "Give the document a key. It cannot be . or .. alone.", focus: input };
  if (!prefixes.some((prefix) => key.startsWith(prefix))) return { problem: `The key must start with ${prefixes.join(" or ")}, else the document is in another dataset.`, focus: input };
  if (prefixes.includes(key)) return { problem: "Type the rest of the key after the prefix.", focus: input };
  const typed = [...$("docs-new-fields").querySelectorAll("textarea")];
  const fields = typed.filter((each) => each.value !== "").map((each) => [each.dataset.newField, each.value]);
  if (!fields.length) return { problem: "Give at least one field a value.", focus: typed[0] || input };
  return { key, fields: Object.fromEntries(fields) };
}

async function docsAdd() {
  const { key, fields, problem, focus } = docsNewBody();
  recordSay("docs-new-problem", problem);
  if (problem) { focus.focus(); return; }
  const { dataset } = docs;
  let added = false;
  await docsBusy(async () => {
    try {
      if ((await api("POST", "/api/lab/keys/exists", { keys: [key] })).count) throw new Error(`The key ${key} is taken. Open the record to change it, or choose another key.`);
      await api("PATCH", recordPath(key), { fields });
    } catch (error) {
      if (dataset === docs.dataset) recordSay("docs-new-problem", error.message); // what is typed stays
      else toast(`${key} was not added: ${error.message}`, true);
      return;
    }
    added = true;
    recordsChanged();
    if (dataset === docs.dataset) docsBlankForm();
    await recordAskAgain(null);
    if (dataset !== docs.dataset) return;
    $("docs-said").replaceChildren("Added ", el("button", { type: "button", class: "sl-key", "data-open-record": key, onclick: (event) => openRecord(key, event.currentTarget) }, key), ".");
    $("docs-said").hidden = false;
  });
  // The form was locked for the call, so it lost the focus.
  if (document.activeElement === document.body) $(added ? "docs-new-key" : "docs-new-go").focus();
}

function docsForm() {
  const prefix = el("select", { id: "docs-new-prefix", onchange: () => { $("docs-new-key").value = prefix.value; } });
  return el("form", { class: "card", id: "docs-new", hidden: true, novalidate: true, onsubmit: (event) => { event.preventDefault(); docsAdd(); } },
    el("h3", { class: "card-title" }, "New document"),
    el("p", { class: "hint" }, "The fields are those of the chosen index. An empty one is not written. Open the document afterwards to add other fields."),
    el("fieldset", { class: "sl-fieldset", id: "docs-new-set" },
      el("div", { class: "inline" },
        el("label", { id: "docs-new-prefix-label" }, "Prefix", prefix),
        el("label", { class: "sl-grow" }, "Key", el("input", { type: "text", id: "docs-new-key", autocomplete: "off", spellcheck: "false" }))),
      el("div", { id: "docs-new-fields", class: "dc-fields" }),
      el("div", { id: "docs-new-problem", class: "error", role: "alert", hidden: true }),
      el("button", { type: "submit", class: "btn primary", id: "docs-new-go" }, "Add document")));
}

// ---------------------------------------------------------------- the page

/** Follows the chosen dataset. Lists, ticks and what is typed belong to one dataset and go with it. */
function docsFollow() {
  const dataset = picked.dataset ? datasetKey(picked.dataset) : "";
  if (dataset !== docs.dataset) {
    docs.dataset = dataset;
    docs.seq += 1;
    docs.ticked.clear();
    docs.lists = dataset ? docsPrefixes().map((prefix) => ({ prefix, starts: [null], page: null })) : [];
    const prefixes = docsPrefixes();
    $("docs-new-prefix").replaceChildren(...prefixes.map((prefix) => el("option", { value: prefix }, prefix)));
    $("docs-new-prefix-label").hidden = prefixes.length < 2;
    recordSay("docs-said", "");
    labClearError("documents");
    docsBlankForm();
  }
  docsDrawFields();
  docsDraw();
  if (currentPage === "documents") return docsRead();
  return undefined;
}

function docsInit(container) {
  container.append(
    el("div", { class: "dc-bar" },
      el("button", { type: "button", class: "btn primary", id: "docs-new-open", "aria-expanded": "false", "aria-controls": "docs-new", onclick: () => docsOpenForm($("docs-new").hidden) }, "New document"),
      el("label", { class: "dc-end" }, "Rows on a page", el("select", { id: "docs-limit", onchange: () => { for (const list of docs.lists) list.starts = [null]; docsRead(); } },
        [10, 25, 50, 100].map((n) => el("option", { value: String(n), selected: n === 25 }, n))))),
    docsForm(),
    el("div", { class: "dc-bar" },
      el("span", { class: "muted", id: "docs-ticked" }),
      el("button", { type: "button", class: "btn small", id: "docs-exist", onclick: docsExist }, "Check they exist"),
      el("button", { type: "button", class: "btn small danger", id: "docs-delete", onclick: docsDelete }, "Delete"),
      el("button", { type: "button", class: "btn small", id: "docs-untick", onclick: () => { docs.ticked.clear(); docsDraw(); $("docs-new-open").focus(); } }, "Untick all"),
      el("p", { id: "docs-said", role: "status", hidden: true })),
    el("div", { id: "docs-lists" }));
  docsDraw();
  document.addEventListener("lab:index", docsFollow);
  document.addEventListener("lab:indexes", docsFollow); // the page was opened, or Refresh was pressed
  document.addEventListener("record:deleted", ({ detail }) => { docs.ticked.delete(detail.key); docsSync(); });
  recordAnswers.push({
    // Also while the first read runs: its answer can be from before the write.
    shown: () => (currentPage === "documents" && docs.dataset
      ? { keys: docs.lists.flatMap((list) => (list.page?.keys || []).map((each) => each.key)), all: false } : null),
    again: docsRead,
  });
}

labSections.push({
  id: "documents", page: "documents", title: "Documents", hint: "The documents of the chosen dataset: list them, add one, open one to change it, or delete several.",
  init: docsInit,
});
