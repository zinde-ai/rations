// The pages of the search engine: the shell every section plugs into. It builds one page per section, with
// its header and its error box. A section lives in its own file and registers itself:
//
//   labSections.push({
//     id: "indexes", page: "datasets", title: "Datasets", hint: "…", init(container) {…}, shown() {…},
//   });
//
// `needsDataset: false` keeps the page as it is while there is no dataset.
// `page` is the name in the address and of the tab in the sidebar (index.html has the tab).
// `init(container)` runs once at start-up and fills the section's container; `shown()` runs each time
// its page opens. Sections read the chosen index from `lab.index`, which is the shared choice of dataset.js,
// and call the server through `labCall`. What they show of the server's state follows these events of the document:
//
//   lab:index       the choice changed: `{ index }`
//   lab:indexes     the list of indexes was read again: `{ names }`
//   lab:changed     this page changed the server: `{ index, what }`. `what` is "index" (it was created or
//                   dropped, so nothing remembered of an index of that name holds), "fields" or
//                   "documents" (those can be in other indexes too). Whoever makes the change sends it.
//   lab:definition  definitions were read again; they are in `labIdx.details` (see lab-indexes.js)
//
// Plain JavaScript, no build step.
"use strict";

/** The sections; each lab file pushes its own before `boot()` runs. */
const labSections = [];

/**
 * State of the sections: the chosen index and the known index names (both from dataset.js), and the section
 * opened last (`active`). `aliases` maps each alias this page added or moved to its index (the server has no
 * call that lists them); it lives as long as the page is open, and an alias leaves it when it is deleted
 * or its index is dropped. `errors` holds the texts of each section's error box, and `muted`
 * the sections that keep the error of their last call to themselves (see `labMuteError`).
 */
const lab = {
  get index() { return picked.index; },
  get names() { return datasetIndexNames(); },
  aliases: new Map(), active: "", boxes: new Map(), errors: new Map(), muted: new Set(),
};

function labEmit(name, detail) {
  document.dispatchEvent(new CustomEvent(name, { detail }));
}

/** Tells every section that this page changed an index on the server; see `lab:changed` above. */
function labChanged(index, what) {
  labEmit("lab:changed", { index, what });
}

/**
 * Changes the texts of a section's error box and draws it: the error of the last call, then that of the
 * last read, each on its own line. A text that stays the same is not written again, because a screen
 * reader would read it out again.
 */
function labSetErrors(section, change) {
  const box = lab.boxes.get(section);
  if (!box) return;
  const errors = { call: "", read: "", ...lab.errors.get(section), ...change };
  lab.errors.set(section, errors);
  const text = [...new Set([lab.muted.has(section) ? "" : errors.call, errors.read])].filter(Boolean).join("\n");
  if (box.textContent !== text) box.textContent = text;
  box.hidden = !text;
}

/**
 * Shows an error in the box of a section, and brings the box into the window: the button that was
 * pressed can be far below it.
 */
function labShowError(section, text) {
  labSetErrors(section, { call: text, read: "" });
  lab.boxes.get(section)?.scrollIntoView({ block: "nearest" });
}

/** Hides the error of a section's last call while what made the call is hidden, and shows it again after. */
function labMuteError(section, muted) {
  if (muted) lab.muted.add(section); else lab.muted.delete(section);
  labSetErrors(section, {});
}

/** Hides the error box of a section. */
function labClearError(section) {
  labSetErrors(section, { call: "", read: "" });
}

/**
 * Shows why the page could not read the list or a definition again; no text means that it could. Such a
 * read is not what the owner asked for last, so it is shown under the error of that, and never removes it.
 */
function labReadError(section, text) {
  labSetErrors(section, { read: text || "" });
}

/**
 * Calls a lab route. Resolves with the JSON. On failure it shows the server's text, as is, in the error
 * box of the section (`section`, default the active one) and rejects, so the caller can stop; the
 * caller does not need to show the text again.
 */
async function labCall(method, path, body, section) {
  const id = section || lab.active;
  try {
    const result = await api(method, path, body);
    labClearError(id);
    return result;
  } catch (error) {
    labShowError(id, error.message);
    throw error;
  }
}

/** The owner chose an index: an error of the Datasets page was about what came before. `auto` is as in `datasetChoose`. */
function labPickIndex(name, auto = false) {
  labClearError("indexes");
  datasetChoose(name, auto);
}

/** The owner chose a dataset: its first index, and "Choose automatically" stays when it was on. */
function labPickDataset(dataset) {
  labPickIndex(dataset.indexes[0].name, picked.auto);
}

/** What a search or an aggregation names: the chosen index, or the key prefix for which the server picks one. */
function labTarget() {
  return datasetAuto() ? { key_prefix: picked.dataset.prefixes[0] ?? "" } : { index: lab.index };
}

/** How a text calls what is chosen on the Search and the Aggregate page. */
const labThis = () => (datasetAuto() ? "This dataset" : "This index");

/**
 * The definition that the controls of the Search and the Aggregate page are made of: `{ def, failed }`. It is that of
 * the chosen index or, when the server picks the index, one with the fields of all indexes of the dataset. `def` is null
 * until all are read, and with `failed` none could be. A field that two indexes hold with another type is there twice.
 */
function labTargetDefinition() {
  const names = datasetAuto() ? picked.dataset.indexes.map(({ name }) => name) : [lab.index];
  if (names.some((name) => !labIdx.details.has(name) && !labIdx.failed.has(name))) return { def: null, failed: false };
  const defs = names.map((name) => labIdx.details.get(name)).filter(Boolean);
  if (!defs.length) return { def: null, failed: true };
  if (!datasetAuto()) return { def: defs[0], failed: false };
  const fields = new Map();
  for (const field of defs.flatMap((one) => one.fields)) {
    const key = JSON.stringify([field.name, field.alias, field.type]);
    const known = fields.get(key);
    fields.set(key, known ? { ...known, sortable: known.sortable || field.sortable, no_index: known.no_index && field.no_index } : field);
  }
  // An analyzer is named with its index, and that is the chosen one.
  const { analyzers = [] } = labIdx.details.get(lab.index) || {};
  return { def: { name: lab.index, analyzers, fields: [...fields.values()], num_docs: Math.max(...defs.map((one) => one.num_docs)) }, failed: false };
}

/** Says which index the server picked for a request; null for a request that named its index. */
function labAnsweredBy(body, index) {
  return body.key_prefix === undefined || !index ? null : el("span", { class: "chip", "data-answered-by": index }, "answered by ", el("code", {}, index));
}

/** Reads the list of datasets again (see `datasetRead`) and shows a failure on the section opened last. */
async function labRefreshIndexes(select) {
  const problem = await datasetRead(select);
  if (problem) labReadError(lab.active, problem);
}

/** Called each time a page opens; does nothing for a page that is not a section. */
function labPageShown(page) {
  const section = labSections.find((s) => s.page === page);
  if (!section) return;
  lab.active = section.id;
  if (section.shown) section.shown();
}

/** What a page shows in place of its content while there is no dataset: the way to the form that makes one. */
function labNoDataset() {
  return el("div", { class: "card empty-state", "data-no-dataset": "", hidden: true },
    el("strong", {}, "No dataset yet"),
    el("span", {}, "This page works on a dataset. Make one with fields of your own, or from a ready schema."),
    el("button", { type: "button", class: "btn primary", onclick: () => datasetsOpenForm() }, "New dataset"));
}

/** Builds the pages from the section registry; called once by `boot()`. */
function initLab() {
  for (const section of labSections) {
    const box = el("div", { class: "error sl-error", role: "alert", "data-lab-error": section.id, hidden: true });
    const content = el("div", { class: "sl-content" });
    lab.boxes.set(section.id, box);
    const empty = section.needsDataset === false ? null : labNoDataset();
    if (empty) document.addEventListener("dataset:list", ({ detail }) => { empty.hidden = detail.datasets.length > 0; content.hidden = !empty.hidden; });
    $("lab-pages").append(el("section", { id: `panel-${section.page}`, class: "panel", role: "tabpanel", hidden: true },
      el("header", { class: "page-head" }, el("div", {}, el("h2", {}, section.title), el("p", {}, section.hint))),
      el("div", { class: "sl-section", id: `lab-section-${section.id}` }, box, empty, content)));
    section.init(content);
  }
  lab.active = labSections[0].id;
  document.addEventListener("dataset:changed", ({ detail }) => labEmit("lab:index", { index: detail.index }));
  document.addEventListener("dataset:list", () => {
    for (const section of lab.boxes.keys()) labReadError(section, "");
    labEmit("lab:indexes", { names: lab.names });
  });
  $("dataset-refresh").addEventListener("click", () => { labClearError("indexes"); labRefreshIndexes(); });
}
