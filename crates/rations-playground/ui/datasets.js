// The cards at the top of the Datasets page that work on whole datasets: the list (choose one, drop one) and
// "New dataset", the one form that makes an index of any fields and fills it with sample rows, or with the owner's
// (dataset-import.js reads those). Talks to /api/datasets and /api/lab/indexes. It adds itself to `labIndexCards` (see lab-indexes.js, which has the field editor too); the
// choice itself is in dataset.js. Plain JavaScript, no build step.
"use strict";

/** The most documents one call writes, as the server allows it. */
const DATASETS_MAX = 5000000;

/**
 * What the cards remember: a call is open (`busy`; the server runs one job at a time), what the last job of each card
 * did (`said`: line id to `{ index, text, kind }`), and of the form "New dataset": the ready schemas the server offers
 * (`examples`), the field editor (`editor`), the analyzers of its own (`analyzers`), what it was filled from (`start`, "" for no fields) and with (`filled`, to
 * tell whether the owner changed it since), its preview (`preview`), which boxes the owner typed in, so that they
 * stay (`own`; its `prefixes` is "rows" while they are kept for rows to send again), its open tab (`mode`: "fields" or
 * "data"), and for another index on a dataset the prefixes of that (`fixed`, else null), the fields its documents have
 * (`names`) and the number of rows to put back after (`count`).
 */
const datasetsPage = {
  busy: false, said: new Map(), examples: [], editor: null, analyzers: null, preview: null, start: "", filled: "",
  mode: "fields", fixed: null, names: [], count: "",
  own: { name: false, prefixes: false, under: false },
};

// ---------------------------------------------------------------- calls and what they did

/** Draws what the last jobs did, with how many documents their index holds by now. */
function datasetsShowSaid() {
  for (const id of ["ds-new-said", "ds-sample-said", "ds-rows-said", "load-said"].filter($)) { // the write load is there only with a cluster
    const said = datasetsPage.said.get(id);
    const known = said && labIdx.details.get(said.index);
    const line = $(id);
    const text = said ? said.text + (known ? ` ${said.index} now holds ${labDocText(known.num_docs)}.` : "") : "";
    if (line.textContent !== text) line.textContent = text;
    line.className = `ds-said ${said ? said.kind : ""}`;
    line.hidden = !text;
  }
  sampleShowLink();
  importShowSaid();
}

/** Takes away what the cards say about indexes that are gone; `gone` tells it for the name of an index. */
function datasetsForget(gone) {
  for (const [id, said] of [...datasetsPage.said]) if (gone(said.index)) datasetsPage.said.delete(id);
  datasetsShowSaid();
}

/**
 * Nothing is written while a job runs, nor while a dataset or an index is dropped: a drop deletes what it listed first.
 * Nothing is dropped while a job writes either.
 */
const datasetsBusy = () => datasetsPage.busy || labManage.busy;

/** Marks the buttons busy (not disabled, so a keyboard user keeps the focus) or ready; `labManageSync` calls it too. */
function datasetsSync() {
  const busy = String(datasetsBusy());
  for (const id of ["ds-new-card", "ds-sample-card", "ds-rows-card", "load-card"].filter($)) {
    $(id).setAttribute("aria-busy", busy);
    for (const button of $(id).querySelectorAll("[data-ds-go]")) button.setAttribute("aria-disabled", busy);
  }
  for (const button of document.querySelectorAll("#lab-pages [data-drops]")) button.setAttribute("aria-disabled", busy);
}

/** A button that drops an index or a dataset; it is marked busy while documents are written too. */
function datasetsDropButton(attrs, text, onclick) {
  return labManageButton({ "data-drops": "", "aria-disabled": String(datasetsBusy()), ...attrs }, text, onclick);
}

/** Runs one call at a time; `fail` shows the text of a failure, in the error box of the page when it is not given. */
async function datasetsRun(work, fail = (text) => labShowError("indexes", text)) {
  if (datasetsBusy()) return;
  datasetsPage.busy = true;
  datasetsSync();
  labClearError("indexes");
  try {
    await work();
  } catch (error) {
    fail(error.message);
  } finally {
    datasetsPage.busy = false;
    datasetsSync();
  }
}

/**
 * Starts a job and follows it with the progress bar `box`; rejects when it fails. An error that is `unsure` says
 * that the page lost sight of the job, or got no answer to its start, so it can still be running.
 */
async function datasetsJob(box, path, body) {
  showJob({ kind: "job", state: "started", done: 0, total: 0, records_per_sec: 0, elapsed_ms: 0 }, box);
  let started = false;
  let ended = false;
  try {
    const first = await api("POST", path, body);
    started = true;
    const job = await followJob(first, box);
    ended = true;
    if (job.state !== "done") throw new Error(job.error || "The job failed.");
    return job;
  } catch (error) {
    if (error.body && error.body.job) showJob(error.body.job, box);
    else if (!started && error.status) $(box).hidden = true; // refused, so there is no job
    else if (!ended) error.unsure = true;
    throw error;
  }
}

/** The line about a job that ended: `did` is what it did, `more` what to add when the server took every document. */
function datasetsEnded(index, did, job, more = "") {
  const text = `${did} ${labDocText(job.done)} in ${fmt.int(job.elapsed_ms)} ms.`;
  return job.rejected > 0
    ? { index, kind: "warn", text: `${text} The server rejected ${labDocText(job.rejected)}.` }
    : { index, kind: "ok", text: text + more };
}

/** Documents were written or deleted: reads the list (and chooses `select`, when given) and every count again. */
async function datasetsReload(index, select) {
  labChanged(index, "documents");
  await labRefreshIndexes(select);
  await labReloadAll();
}

/** The whole number typed in a box, or null (after marking the box) when it is not one from `min` to `max`. */
function datasetsWhole(id, min, max) {
  const typed = $(id).value.trim();
  const good = /^\d{1,15}$/.test(typed) && Number(typed) >= min && Number(typed) <= max;
  $(id).setAttribute("aria-invalid", String(!good));
  return good ? Number(typed) : null;
}

/** Reads the priority of a new index: a 32-bit whole number, 0 when blank; null when it is wrong. */
function datasetsPriority() {
  const input = $("ds-new-priority");
  const typed = input.value.trim();
  const good = !input.validity.badInput && /^(-?\d{1,10})?$/.test(typed) && Number(typed) >= -(2 ** 31) && Number(typed) < 2 ** 31;
  input.setAttribute("aria-invalid", String(!good));
  return good ? Number(typed) : null;
}

function datasetsProblem(id, text) {
  $(id).textContent = text || "";
  $(id).hidden = !text;
}

// ---------------------------------------------------------------- the list

/** How many documents an index holds: the definition read last, else what the list said. */
function datasetsDocs(index) {
  return labDocText(labIdx.details.get(index.name)?.num_docs ?? index.num_docs);
}

/** The estimated memory of a dataset or an index in words. 0 for both means unknown: an older server answers so. */
function datasetsSize({ data_bytes: data, index_bytes: index }) {
  return data || index ? `about ${fmt.size(data)} data · ${fmt.size(index)} index` : "– data · – index";
}

function datasetsDrawList() {
  const list = $("ds-list");
  // The pressed button is drawn again, so the focus is given to the new one.
  const focused = list.contains(document.activeElement) ? document.activeElement.dataset.ds : null;
  if (picked.datasets.length === 0) {
    list.replaceChildren(el("li", {}, labEmpty("No dataset yet", "Make one with the form “New dataset” below.")));
    return;
  }
  list.replaceChildren(...picked.datasets.map((dataset) => {
    const label = datasetLabel(dataset);
    const on = dataset === picked.dataset;
    return el("li", { class: "ds-row" + (on ? " active" : ""), "data-dataset": label },
      el("div", { class: "ds-what" },
        el("strong", {}, labPrefixChips(dataset.prefixes)),
        el("span", { class: "sl-chips" }, dataset.indexes.map((index) => el("span", { class: "tag", "data-ds-index": index.name },
          `${index.name} · ${datasetsDocs(index)}${dataset.indexes.length > 1 ? ` · ${datasetsSize(index)}` : ""}`))),
        el("span", { class: "ds-size", "data-ds-size": "" }, datasetsSize(dataset))),
      el("div", { class: "ds-actions" },
        el("button", {
          type: "button", class: "btn small", "data-ds": `work ${label}`, "aria-pressed": String(on), "aria-label": `Work on ${label}`,
          onclick: () => { if (dataset !== picked.dataset) labPickDataset(dataset); },
        }, on ? "Working on this" : "Work on this"),
        el("button", {
          type: "button", class: "btn small", "data-ds": `rows ${label}`, "aria-label": `Add rows to ${label}`,
          onclick: () => { if (dataset !== picked.dataset) labPickDataset(dataset); importOpen(); },
        }, "Add rows"),
        el("button", {
          type: "button", class: "btn small", "data-ds": `index ${label}`, "aria-label": `Add another index on ${label}`,
          onclick: () => datasetsAddIndex(dataset),
        }, "Add another index"),
        dataset.prefixes.length
          ? datasetsDropButton({ class: "btn small danger", "data-ds": `drop ${label}`, "aria-label": `Drop dataset ${label}` }, "Drop dataset", () => datasetsDrop(dataset))
          : el("span", { class: "hint" }, "Drop its indexes one by one.")));
  }));
  if (focused) [...list.querySelectorAll("[data-ds]")].find((node) => node.dataset.ds === focused)?.focus();
}

/** What a drop removes, in words, from the answer of the preview. */
function datasetsDropText({ prefixes, indexes, keys, overlapping }) {
  const text = [
    `This drops ${labManageCount(indexes.length, "index", "indexes")} (${indexes.map((i) => i.name).join(", ")}) `
      + `and deletes ${labManageCount(keys, "key", "keys")}: every key that starts with ${prefixes.join(" or ")}, also those that no index holds.`,
  ];
  if (overlapping.length) {
    const others = overlapping.map((d) => `${datasetLabel(d)} (${d.indexes.map((i) => i.name).join(", ")})`).join("; ");
    text.push(`Other datasets can hold some of these keys and lose them: ${others}.`);
  }
  return text.join("\n");
}

/** Shows what a drop removes, asks, and drops the dataset. */
async function datasetsDrop(dataset) {
  if (datasetsPage.busy) return;
  const { prefixes } = dataset;
  await labManageRun(async () => {
    try {
      const preview = await labCall("POST", "/api/datasets/preview-drop", { prefixes }, "indexes");
      if (!await confirmDialog(`Drop the dataset ${datasetLabel(dataset)}?`, datasetsDropText(preview), "Drop dataset")) return;
      const done = await labCall("POST", "/api/datasets/drop", { prefixes }, "indexes");
      toast(`Dropped ${datasetLabel(dataset)} and deleted ${labManageCount(done.deleted_keys, "key", "keys")}`);
    } catch (error) {
      // Dropped behind the page, or only in part: the page must show what is left.
      await labRefreshIndexes();
      throw error;
    }
    for (const index of dataset.indexes) labChanged(index.name, "index");
    await labRefreshIndexes();
    // The pressed button is gone with its row.
    (picked.datasets.length ? $("dataset-pick") : $("ds-new-start")).focus();
  });
}

// ---------------------------------------------------------------- new dataset

/** Reads the ready schemas once; the form works without them, so a failure is only a line in it, until the next try. */
async function datasetsReadExamples() {
  if (datasetsPage.examples.length) return;
  let problem = "";
  try {
    const { examples } = await api("GET", "/api/datasets/examples");
    if (datasetsPage.examples.length) return; // another read was first
    datasetsPage.examples = examples;
    $("ds-new-start").append(...examples.map((e) => el("option", { value: e.id }, e.title)));
  } catch (error) {
    problem = `The ready schemas could not be read: ${error.message}`;
  }
  datasetsProblem("ds-new-schemas", problem);
}

const datasetsFieldsText = () => JSON.stringify(datasetsPage.editor.rows);

/**
 * Whether the fields can be replaced: asks when the owner changed them, or has own analyzers and they go too
 * (`analyzersGo`); `why` says what happens to both.
 */
async function datasetsMayReplace(why, analyzersGo = false) {
  return (datasetsFieldsText() === datasetsPage.filled && !(analyzersGo && datasetsPage.analyzers.choices().length))
    || confirmDialog("Replace your fields?", `You changed the fields${analyzersGo ? " or the analyzers" : ""} of the new dataset. ${why}`, "Replace fields");
}

/** Another start is chosen: takes its fields, after a question when the owner changed those there are. */
async function datasetsStart() {
  const select = $("ds-new-start");
  if (!await datasetsMayReplace("Another start replaces the fields; your own analyzers stay.")) {
    select.value = datasetsPage.start;
    return;
  }
  datasetsFill(select.value);
}

/** Puts fields into the editor that are not from the owner; `start` is the ready schema they are from. */
function datasetsFillFields(fields, start = "") {
  datasetsPage.start = start;
  $("ds-new-start").value = start;
  datasetsPage.editor.fill(fields);
  datasetsPage.filled = datasetsFieldsText();
}

/** Fills the editor, and the name and the prefix that the owner did not type, from a ready schema ("" for no fields). */
function datasetsFill(id) {
  const example = datasetsPage.examples.find((e) => e.id === id);
  const { own, fixed } = datasetsPage;
  datasetsFillFields(example ? example.index.fields : [], id);
  if (!own.name) $("ds-new-name").value = example ? example.id : "";
  if (example && !fixed && !$("ds-new-prefixes").value.trim()) own.prefixes = false;
  datasetsNamed();
}

/** Empties the form for the next dataset; the number of rows, the seed and the text of "Your data" stay. */
function datasetsClear() {
  datasetsFix(null);
  importNew.forget(); // its fields go
  datasetsPage.analyzers.clear();
  for (const what of Object.keys(datasetsPage.own)) datasetsPage.own[what] = false;
  $("ds-new-filter").value = "";
  $("ds-new-priority").value = "";
  $("ds-new-language").value = "english";
  datasetsFill("");
}

/** The prefix follows the name, unless the owner typed or emptied it. */
function datasetsNamed() {
  const name = $("ds-new-name").value.trim();
  if (!datasetsPage.own.prefixes) $("ds-new-prefixes").value = name && `${name}:`;
  datasetsPrefixed();
}

/** The key prefixes in the form, one per line; none means every hash. */
const datasetsPrefixes = () => datasetsPage.fixed || [...new Set($("ds-new-prefixes").value.split("\n").map((p) => p.trim()).filter(Boolean))];

/** The prefix that the rows of the form get. */
function datasetsRowsPrefix() {
  const prefixes = datasetsPrefixes();
  return prefixes.length === 1 ? prefixes[0] : $("ds-new-prefix").value.trim();
}

/** The prefixes changed: warns when a dataset uses one, and draws the control for the prefix of the rows. */
function datasetsPrefixed() {
  const prefixes = datasetsPrefixes();
  const shares = (d) => !d.prefixes.length || d.prefixes.some((p) => prefixes.some((mine) => p.startsWith(mine) || mine.startsWith(p)));
  const used = prefixes.length ? picked.datasets.filter(shares) : [];
  datasetsProblem("ds-new-note", used.length
    ? `In use already (${used.map(datasetLabel).join("; ")}). The new index holds the documents that are there too; ${datasetsPage.mode === "data"
      ? "your rows are mixed with them, and a row whose key exists changes that document."
      : "sample rows get new keys and overwrite none."}`
    : "");
  const host = $("ds-new-under-host");
  const drawn = JSON.stringify(prefixes);
  if (host.dataset.prefixes !== drawn) {
    host.dataset.prefixes = drawn;
    host.replaceChildren(samplePrefix("ds-new", "", prefixes));
    datasetsPage.own.under = false;
  }
  // The rows of an index over every hash need a prefix all the same.
  const name = $("ds-new-name").value.trim();
  if (!prefixes.length && !datasetsPage.own.under) $("ds-new-prefix").value = name && `${name}:`;
  importNewRequest();
}

/** Shows the rows that the form would write: they follow its fields and its seed. When it writes none, none are shown. */
function datasetsPreview() {
  const data = datasetsPage.mode === "data";
  const none = data || (Number($("ds-new-count").value) === 0 && $("ds-new-count").value.trim() !== "");
  $("ds-new-rows").hidden = none;
  $("ds-new-under-host").hidden = none && !data;
  if (none || currentPage !== "datasets") return;
  const { editor } = datasetsPage;
  const fields = editor.rows.map((row, i) => labFieldBody(row, i + 1, editor.analyzers()).field).filter(Boolean);
  datasetsPage.preview({ fields, language: $("ds-new-language").value }, fields.flatMap(labFieldReads), datasetsWhole("ds-new-seed", 0, Infinity));
}

/** Opens a tab of the form: "fields" or "data". The name, the prefixes and the fields are the same in both. */
function datasetsMode(mode) {
  datasetsPage.mode = mode;
  for (const tab of ["fields", "data"]) $(`ds-tab-${tab}`).setAttribute("aria-selected", String(tab === mode));
  $("ds-new-form").setAttribute("aria-labelledby", `ds-tab-${mode}`);
  for (const part of $("ds-new-form").querySelectorAll("[data-mode]")) part.hidden = part.dataset.mode !== mode;
  if (mode === "data") datasetsFix(null);
  datasetsProblem("ds-new-problem", "");
  datasetsPrefixed();
  datasetsPreview();
}

/** Ties the form to the prefixes of a dataset, for another index on it; null lets them go. */
function datasetsFix(dataset) {
  const { fixed, own } = datasetsPage;
  if (!dataset && !fixed) return;
  const count = $("ds-new-count");
  if (!fixed) datasetsPage.count = count.value;
  // The dataset has its documents already, so no sample rows unless the owner asks for them.
  count.value = dataset ? "0" : datasetsPage.count;
  datasetsPage.fixed = dataset && dataset.prefixes;
  datasetsPage.names = [];
  own.prefixes = Boolean(dataset);
  $("ds-new-prefixes").value = dataset ? dataset.prefixes.join("\n") : "";
  $("ds-new-prefixes").readOnly = Boolean(dataset);
  $("ds-new-fixed").hidden = !dataset;
  if (dataset) $("ds-new-fixed-text").textContent = `Another index on ${datasetLabel(dataset)}, so the prefix is fixed.`;
  datasetsNamed();
  datasetsDrawNames();
  datasetsPreview();
}

/** Opens the form for another index on a dataset, and offers the field names of its documents. */
async function datasetsAddIndex(dataset) {
  if (!await datasetsMayReplace("Another index starts without fields and analyzers.", true)) return;
  datasetsMode("fields");
  datasetsClear();
  datasetsFix(dataset);
  $("ds-new-card").scrollIntoView({ block: "start" });
  $("ds-new-name").focus({ preventScroll: true });
  const { fixed } = datasetsPage;
  const types = new Map(dataset.indexes.flatMap((index) => index.fields.map((field) => [field.name, field.type])));
  let problem = "";
  try {
    const pages = await Promise.all((fixed.length ? fixed : [""]).map((prefix) => api("GET", `/api/lab/keys?limit=200&prefix=${encodeURIComponent(prefix)}`)));
    for (const { keys } of pages) for (const { fields } of keys) for (const name of Object.keys(fields)) if (!types.has(name)) types.set(name, "text");
  } catch (error) {
    problem = `The documents could not be read: ${error.message}`;
  }
  if (datasetsPage.fixed !== fixed) return; // the form is for something else by now
  datasetsProblem("ds-new-names-problem", problem);
  datasetsPage.names = [...types].map(([name, type]) => ({ name, type }));
  datasetsDrawNames();
}

/** Draws a button for each field name of the documents that the form does not have yet. */
function datasetsDrawNames() {
  const { editor, names } = datasetsPage;
  const used = new Set(editor.rows.map((row) => row.name.trim()));
  $("ds-new-names").replaceChildren(...names.filter(({ name }) => !used.has(name)).map((field) => el("button", {
    type: "button", class: "btn small", "data-name": field.name,
    onclick: () => {
      editor.rows = [...editor.rows.filter((row) => row.name.trim()), { ...labBlankRow(), ...field }];
      editor.render();
    },
  }, `+ ${field.name}`)));
}

/** Reads the form; gives `{ index, rows }`, the bodies of the two calls (`rows` null for no rows), or null after showing the problem. */
function datasetsForm() {
  const name = $("ds-new-name").value.trim();
  const { editor } = datasetsPage;
  const made = editor.body();
  const own = datasetsPage.analyzers.read();
  const data = datasetsPage.mode === "data";
  const count = data ? 0 : datasetsWhole("ds-new-count", 0, DATASETS_MAX);
  const seed = data ? 0 : datasetsWhole("ds-new-seed", 0, Infinity);
  const priority = datasetsPriority();
  const prefixes = datasetsPrefixes();
  const prefix = datasetsRowsPrefix();
  const unread = data && importProblem(importNew);
  let problem = "";
  if (unread) problem = unread;
  else if (!name) problem = "Give the dataset a name.";
  // A browser resolves these path segments away, so the index could not be read back.
  else if (name === "." || name === "..") problem = "A name cannot be . or ..";
  else if (priority === null) problem = "The priority must be a whole number from -2,147,483,648 to 2,147,483,647.";
  else if (!editor.rows.length) problem = "Add at least one field.";
  else if (own.problem || made.problem) problem = own.problem || made.problem;
  else if (count === null) problem = `The number of rows must be a whole number from 0 to ${fmt.int(DATASETS_MAX)}.`;
  else if (seed === null) problem = "The seed must be a whole number of at most 15 digits.";
  else if ((data || count) && !prefix) problem = "Give the keys of the rows a prefix.";
  datasetsProblem("ds-new-problem", problem);
  if (own.problem) $("ds-new-analyzers").open = true;
  if (problem) return null;
  const filter = $("ds-new-filter").value.trim();
  return {
    index: { name, prefixes, language: $("ds-new-language").value, fields: made.fields, ...(own.analyzers.length ? { analyzers: own.analyzers } : {}), ...(filter ? { filter } : {}), ...(priority ? { priority } : {}) },
    rows: data ? importNew.body(prefix) : count ? { index: name, prefix, count, seed } : null,
  };
}

/** Creates the index, writes its rows (the sample or the owner's), then chooses the dataset. */
async function datasetsCreate(event) {
  event.preventDefault();
  if (datasetsBusy()) return;
  datasetsPage.said.delete("ds-new-said");
  datasetsShowSaid();
  const wanted = datasetsForm();
  if (!wanted) return;
  const { mode, fixed } = datasetsPage;
  const kept = importNew.keep();
  await datasetsRun(async () => {
    const { index: { name }, rows } = wanted;
    $("ds-new-job").hidden = true;
    // A name that is taken is refused here, so nothing is written.
    await api("POST", "/api/lab/indexes", wanted.index);
    labChanged(name, "index");
    datasetsClear();
    let failure = null;
    try {
      datasetsPage.said.set("ds-new-said", mode === "data"
        ? importEnded(name, await datasetsJob("ds-new-job", IMPORT_LOAD, rows))
        : rows ? datasetsEnded(name, "Wrote", await datasetsJob("ds-new-job", "/api/datasets/generate/load", rows), ` Their keys start with ${rows.prefix}.`)
        : { index: name, kind: "ok", search: Boolean(fixed), text: `Created ${name} without sample rows.` });
      if (mode === "data" && importNew.holds(kept)) importNew.clear();
      toast(`Created the dataset ${name}`);
    } catch (error) {
      failure = error;
      const missing = error.unsure
        ? "but the page lost sight of the job: the rows may not all be written."
        : `but not all rows were written.${mode === "data" ? "" : " Add rows under “Sample rows”."}`;
      datasetsPage.said.set("ds-new-said", { index: name, kind: "warn", text: `The index ${name} was created, ${missing}` });
    }
    await datasetsReload(name, name);
    if (failure && mode === "data") {
      // Only now the page shows the new dataset, or could not read the list.
      const again = importAgain(wanted.index, kept, rows.prefix);
      const said = datasetsPage.said.get("ds-new-said");
      if (said) said.text += again;
      datasetsShowSaid();
    }
    if (failure) throw failure;
    if (!rows && !fixed) sampleOpen();
  });
}

/** Opens the Datasets page at the form that makes a dataset; everything that offers a new index leads here. */
function datasetsOpenForm() {
  showTab("datasets");
  datasetsMode("fields");
  datasetsFix(null);
  $("ds-new-card").scrollIntoView({ block: "start" });
  $("ds-new-start").focus({ preventScroll: true });
}

function datasetsNewCard() {
  const { own } = datasetsPage;
  const analyzers = analyzerList(() => datasetsPage.editor.refresh());
  datasetsPage.analyzers = analyzers;
  const editor = labFieldsEditor({ list: "lab-fields", add: "lab-field-add", own: analyzers.choices });
  datasetsPage.editor = editor;
  datasetsPage.filled = datasetsFieldsText();
  datasetsPage.preview = samplePreviewer("ds-new-preview", "Name a field to see its values here.", 150);
  editor.changed = () => { datasetsPreview(); datasetsDrawNames(); };
  const tab = (mode, text) => el("button", {
    type: "button", class: "ds-tab", role: "tab", id: `ds-tab-${mode}`, "aria-selected": String(mode === "fields"), "aria-controls": "ds-new-form",
    onclick: () => datasetsMode(mode),
  }, text);
  const number = (id, value, max, oninput) => el("input", { type: "number", id, value, min: "0", max, step: "1", "aria-describedby": "ds-new-problem", oninput });
  return el("section", { class: "card", id: "ds-new-card" },
    el("h3", { class: "card-title" }, "New dataset"),
    el("div", { class: "ds-tabs", role: "tablist", "aria-label": "Where the fields come from" },
      tab("fields", "Your fields"), tab("data", "Your data")),
    el("form", { id: "ds-new-form", role: "tabpanel", "aria-labelledby": "ds-tab-fields", novalidate: true, onsubmit: datasetsCreate },
      el("p", { class: "hint", "data-mode": "fields" }, "Type the fields, or start from a ready schema and change it. Create makes an index with these fields and writes sample rows that fit them; nothing is written before."),
      el("div", { "data-mode": "data", hidden: true },
        el("p", { class: "hint" }, "Paste rows or choose a file, and check the fields that are suggested. Create makes the index and writes the rows; nothing is written before."),
        importNew.node),
      el("div", { class: "inline", id: "ds-new-fixed", hidden: true },
        el("span", { class: "hint", id: "ds-new-fixed-text" }),
        el("button", { type: "button", class: "btn small", id: "ds-new-unfix", onclick: () => { datasetsFix(null); $("ds-new-prefixes").focus(); } }, "Use another prefix")),
      el("div", { class: "ds-form" },
        el("label", { "data-mode": "fields" }, "Start from", el("select", { id: "ds-new-start", onchange: datasetsStart }, el("option", { value: "" }, "No fields"))),
        el("label", {}, "Name", el("input", {
          type: "text", id: "ds-new-name", placeholder: "movies", autocomplete: "off",
          oninput: (event) => { own.name = event.target.value.trim() !== ""; datasetsNamed(); },
        }))),
      el("p", { class: "hint", id: "ds-new-schemas", role: "status", hidden: true }),
      el("div", { class: "sl-two" },
        el("label", {}, "Key prefixes (one per line; empty means every hash)", el("textarea", {
          id: "ds-new-prefixes", rows: "3", placeholder: "movies:", spellcheck: "false", "aria-describedby": "ds-new-note",
          oninput: () => { own.prefixes = true; datasetsPrefixed(); },
        })),
        el("label", {}, "Filter (optional)",
          el("input", { type: "text", id: "ds-new-filter", placeholder: "@price > 0", autocomplete: "off", spellcheck: "false" }),
          el("span", { class: "hint sl-note" }, "Only documents that match are indexed.")),
        el("label", {}, "Priority (optional)",
          el("input", { type: "number", id: "ds-new-priority", placeholder: "0", step: "1", inputmode: "numeric", "aria-describedby": "ds-new-problem" }),
          el("span", { class: "hint sl-note" }, "When several indexes on the prefix can answer a search, “Choose automatically” takes the highest. It cannot be changed later.")),
        el("label", {}, "Language",
          el("select", { id: "ds-new-language", onchange: datasetsPreview }, ANALYZER_LANGUAGES.map((name) => el("option", { value: name, selected: name === "english" }, name))),
          el("span", { class: "hint sl-note" }, "The analyzer of every text field that names none, also of one added later. It cannot be changed later."))),
      el("p", { class: "hint", id: "ds-new-note", role: "status", hidden: true }),
      el("h4", { class: "sl-sub" }, "Fields"),
      el("p", { class: "hint", id: "ds-new-names-problem", role: "status", hidden: true }),
      el("div", { class: "sl-chips", id: "ds-new-names", role: "group", "aria-label": "Fields of the documents" }),
      editor.list,
      el("div", { class: "inline" }, editor.addButton),
      el("details", { class: "sl-text", id: "ds-new-analyzers", oninput: () => editor.refresh() },
        el("summary", {}, "Your own analyzers (optional)"),
        el("div", { class: "sl-adv-body" },
          el("p", { class: "hint sl-note" }, "An analyzer cuts a text into the terms a search finds. Name one here, then choose it at a text field above. The Analyzer page shows what one makes of a text."),
          analyzers.node)),
      el("h4", { class: "sl-sub", "data-mode": "fields" }, "Sample rows"),
      el("div", { class: "ds-form", "data-mode": "fields" },
        el("label", {}, "Rows (0 for none)", number("ds-new-count", "1000", String(DATASETS_MAX), datasetsPreview)),
        el("label", {}, "Seed", number("ds-new-seed", "1", null, datasetsPreview))),
      el("div", { id: "ds-new-under-host", oninput: () => { own.under = true; importNewRequest(); } }),
      el("div", { id: "ds-new-rows" },
        el("p", { class: "hint" }, "The first rows of this seed. The values follow the name and the type of each field."),
        el("ol", { class: "ds-preview", id: "ds-new-preview" })),
      el("div", { class: "error", id: "ds-new-problem", role: "alert", hidden: true }),
      el("button", { type: "submit", class: "btn primary", id: "ds-new-go", "data-ds-go": "" }, "Create dataset"),
      datasetsProgress("ds-new-job"),
      importSaid("ds-new")));
}

/** A progress bar that `showJob(job, id)` draws. */
function datasetsProgress(id) {
  return el("div", { id, class: "ds-job", hidden: true }, el("div", { class: "bar" }, el("div", { id: `${id}-bar` })), el("div", { id: `${id}-text`, class: "job-text" }));
}

// ---------------------------------------------------------------- the cards together

function datasetsListCard() {
  return el("section", { class: "card sl-manage", id: "ds-list-card" },
    el("h3", { class: "card-title" }, "Datasets"),
    el("p", { class: "hint" }, "A dataset is a set of key prefixes with the indexes over it. Every page works on the chosen one."),
    el("p", { class: "hint", id: "ds-size-hint" }, "Sizes are estimates of memory: data is the records, index is what only searches use. Every index keeps its own copy of the records. Documents that no index holds are not counted."),
    el("ul", { class: "ds-list", id: "ds-list" }));
}

labIndexCards.push(datasetsListCard, datasetsNewCard);

document.addEventListener("dataset:changed", datasetsDrawList);
document.addEventListener("dataset:list", () => {
  datasetsForget((name) => !datasetOf(name) && !datasetsPage.busy);
  datasetsDrawList();
  const { fixed } = datasetsPage;
  if (fixed && !picked.datasets.some((dataset) => datasetKey(dataset) === JSON.stringify(fixed))) datasetsFix(null);
  datasetsPrefixed();
});
document.addEventListener("lab:changed", ({ detail }) => { if (detail.what === "index") datasetsForget((name) => name === detail.index); });
document.addEventListener("lab:definition", () => { datasetsDrawList(); datasetsShowSaid(); });
