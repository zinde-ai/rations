// The card "Sample rows" of the Datasets page: rows made from the fields of the chosen index, whatever they are.
// It shows those fields, a preview of the rows, writes any number of them, and changes and deletes the rows with a
// numbered key. Talks to /api/datasets/generate. It adds itself to `labIndexCards` (see lab-indexes.js), after the list;
// jobs and result lines are those of datasets.js. Plain JavaScript, no build step.
"use strict";

/**
 * What the card was drawn for: the index with its prefixes (`target`), so that what is typed stays while the page
 * reads the same index again.
 */
const samplePage = { target: "" };

/**
 * What the card does: the ids of its number box and of its button (`-go`), the number it takes, what the result line
 * says, the route, and the body that the number becomes.
 */
const SAMPLE_ACTIONS = {
  add: { id: "ds-sample", box: "ds-sample-count", what: "count", max: DATASETS_MAX, did: "Added", route: "load", body: (count) => ({ count }) },
  update: { id: "ds-sample-update", box: "ds-sample-update", what: "share", max: 100, did: "Changed", route: "churn", body: (share) => ({ update_share: share / 100, add: 0, delete: 0 }) },
  delete: { id: "ds-sample-delete", box: "ds-sample-delete", what: "count", max: DATASETS_MAX, did: "Deleted", route: "churn", body: (count) => ({ update_share: 0, add: 0, delete: count }) },
};

/** The chosen index as the page knows it: the definition read last, else what the list said. */
const sampleIndex = () => labIdx.details.get(lab.index) || picked.definition;

/** Draws the card for the chosen index; hidden when there is none. */
function sampleDraw() {
  const index = sampleIndex();
  $("ds-sample-card").hidden = !index;
  if (!index) { samplePage.target = ""; return; }
  $("ds-sample-for").textContent = ` · ${index.name}`;
  $("ds-sample-fields").replaceChildren(...(index.fields.length
    ? index.fields.map((field) => el("span", { class: "ds-sample-field", "data-sample-field": field.name },
      el("strong", {}, field.name), " ", el("span", { class: `tag sl-type sl-type-${field.type}` }, field.type)))
    : [el("span", { class: "muted" }, "This index has no fields, so no rows fit it. Add a field first.")]));
  for (const { id } of Object.values(SAMPLE_ACTIONS)) $(`${id}-go`).disabled = index.fields.length === 0;
  const filter = $("ds-sample-filter");
  filter.hidden = !index.filter;
  filter.replaceChildren("This index has the filter ", el("code", {}, index.filter), ". Rows it leaves out are stored, but a search does not find them here.");
  const { prefixes } = picked.dataset;
  const target = JSON.stringify([index.name, prefixes]);
  if (samplePage.target !== target) {
    samplePage.target = target;
    $("ds-sample-prefix-host").replaceChildren(samplePrefix("ds-sample", index.name, prefixes));
    $("ds-sample-job").hidden = true;
    datasetsProblem("ds-sample-problem", "");
  }
  samplePreview();
}

/** The control for the key prefix of the rows of the card `card`: a choice when the index has several, a text box when it covers every key. */
function samplePrefix(card, name, prefixes) {
  const id = `${card}-prefix`;
  if (prefixes.length === 1) return el("span", { class: "ds-sample-prefix" }, "Key prefix", el("code", { id }, prefixes[0]));
  return el("label", {}, "Key prefix", prefixes.length
    ? el("select", { id }, prefixes.map((prefix) => el("option", { value: prefix }, prefix)))
    : el("input", { type: "text", id, value: name && `${name}:`, autocomplete: "off", spellcheck: "false", "aria-describedby": `${card}-problem` }));
}

/** The prefix that this control of the card `card` gives for a dataset with these `prefixes`. */
function samplePrefixValue(card, prefixes) {
  if (prefixes.length === 1) return prefixes[0];
  const { value } = $(`${card}-prefix`);
  return prefixes.length ? value : value.trim();
}

/**
 * A preview in the list `id`: call it with what the rows are made from (`{ index }` or `{ fields }`), the fields to show
 * and the seed. It reads the rows only when one of these changed, and only once that rested for `rest` ms (for a form
 * that is typed in); without fields it says `empty`.
 */
function samplePreviewer(id, empty = "", rest = 0) {
  let last = "";
  let seq = 0;
  return async (source, fields, seed) => {
    const wanted = JSON.stringify([source, fields, seed]);
    if (wanted === last) return;
    last = wanted;
    const mine = ++seq;
    if (!fields.length || seed === null) {
      $(id).replaceChildren(...(fields.length || !empty ? [] : [el("li", { class: "muted" }, empty)]));
      return;
    }
    if (rest) await new Promise((resolve) => { setTimeout(resolve, rest); });
    if (mine !== seq) return;
    let shown;
    try {
      const { rows } = await api("POST", "/api/datasets/generate/preview", { ...source, seed });
      const names = [...new Set(fields.map((field) => field.name))];
      shown = rows.map((row) => el("li", {}, names.filter((name) => name in row).map((name) => el("span", { "data-sample-value": name },
        el("strong", {}, name), " ", row[name] === "" ? el("em", { class: "muted" }, "empty") : row[name]))));
    } catch (error) {
      shown = [el("li", { class: "muted" }, `No preview: ${error.message}`)];
      if (mine === seq) last = ""; // the next draw tries again
    }
    if (mine === seq) $(id).replaceChildren(...shown);
  };
}

const samplePreviewIndex = samplePreviewer("ds-sample-preview");

/** Shows the first rows of the chosen index and seed. */
function samplePreview() {
  const index = sampleIndex();
  if (!index || currentPage !== "datasets") return;
  samplePreviewIndex({ index: index.name }, index.fields, datasetsWhole("ds-sample-seed", 0, Infinity));
}

/**
 * Reads the form of the card `card` for the action `name` on `index` with its `prefixes`; `boxes` names the number box of
 * each action. Gives the body of the call, or null (after showing the problem).
 */
function sampleBody(card, boxes, name, index, prefixes) {
  const { what, max, body } = SAMPLE_ACTIONS[name];
  for (const box of Object.values(boxes)) $(box).setAttribute("aria-invalid", "false");
  const number = datasetsWhole(boxes[name], 1, max);
  const seed = datasetsWhole(`${card}-seed`, 0, Infinity);
  const prefix = samplePrefixValue(card, prefixes);
  let problem = "";
  if (number === null) problem = `The ${what} must be a whole number from 1 to ${fmt.int(max)}.`;
  else if (seed === null) problem = "The seed must be a whole number of at most 15 digits.";
  else if (!prefix) problem = "Give the keys a prefix.";
  datasetsProblem(`${card}-problem`, problem);
  return problem ? null : { index, prefix, seed, ...body(number) };
}

/** Adds rows after the numbered keys there are, or changes or deletes some of these, in the chosen index. */
async function sampleRun(name) {
  const action = SAMPLE_ACTIONS[name];
  if (datasetsBusy() || !picked.dataset || $(`${action.id}-go`).disabled) return;
  datasetsPage.said.delete("ds-sample-said");
  datasetsShowSaid();
  const boxes = Object.fromEntries(Object.entries(SAMPLE_ACTIONS).map(([each, { box }]) => [each, box]));
  const body = sampleBody("ds-sample", boxes, name, lab.index, picked.dataset.prefixes);
  if (!body) return;
  await datasetsRun(async () => {
    try {
      const job = await datasetsJob("ds-sample-job", `/api/datasets/generate/${action.route}`, body);
      datasetsPage.said.set("ds-sample-said", datasetsEnded(body.index, action.did, job));
    } finally {
      await datasetsReload(body.index);
    }
  });
}

/** The link to the search of the index that the last rows went to. */
function sampleShowLink() {
  const said = datasetsPage.said.get("ds-sample-said");
  $("ds-sample-search").hidden = !said;
  if (said) $("ds-sample-search").setAttribute("href", `#search?index=${encodeURIComponent(said.index)}`);
}

/** Brings the card into the window with the focus in it: after an index is made, and from the pages that need rows. */
function sampleOpen() {
  if ($("ds-sample-card").hidden) return;
  $("ds-sample-count").focus({ preventScroll: true });
  $("ds-sample-card").scrollIntoView({ block: "start" });
}

/** A button of another page that leads to the card. */
function sampleOpenButton() {
  const open = () => { showTab("datasets"); sampleOpen(); };
  return el("button", { type: "button", class: "btn small", "data-go": "indexes", onclick: open }, "Add sample rows");
}

/** The part of the card that changes or deletes rows. */
function samplePart(name, title, label, value, button) {
  const { id, box, max } = SAMPLE_ACTIONS[name];
  const run = () => sampleRun(name);
  // Enter would send the form around it, which adds rows.
  const onkeydown = (event) => { if (event.key === "Enter") { event.preventDefault(); run(); } };
  return el("div", { class: "churn", role: "group", "aria-label": title },
    el("h4", {}, title),
    el("label", {}, label, el("input", { type: "number", id: box, value, min: "1", max: String(max), step: "1", "aria-describedby": "ds-sample-numbered ds-sample-problem", onkeydown })),
    el("button", { type: "button", class: "btn", id: `${id}-go`, "data-ds-go": "", onclick: run }, button));
}

function datasetsSampleCard() {
  return el("form", { class: "card", id: "ds-sample-card", novalidate: true, hidden: true, onsubmit: (event) => { event.preventDefault(); sampleRun("add"); } },
    el("h3", { class: "card-title" }, "Sample rows", el("span", { class: "sl-for", id: "ds-sample-for" })),
    el("p", { class: "hint" }, "Writes rows with exactly the fields of the chosen index. The values follow the name and the type of each field. Adding rows leaves those that exist as they are."),
    el("div", { class: "sl-chips", id: "ds-sample-fields", role: "group", "aria-label": "Fields of the rows" }),
    el("p", { class: "hint", id: "ds-sample-filter", hidden: true }),
    el("div", { class: "ds-form" },
      el("label", {}, "Rows", el("input", { type: "number", id: "ds-sample-count", value: "1000", min: "1", max: String(DATASETS_MAX), step: "1", "aria-describedby": "ds-sample-problem" })),
      el("label", {}, "Seed", el("input", { type: "number", id: "ds-sample-seed", value: "1", min: "0", step: "1", "aria-describedby": "ds-sample-problem", oninput: samplePreview })),
      el("div", { id: "ds-sample-prefix-host" })),
    el("div", { class: "ds-actions" },
      el("button", { type: "submit", class: "btn primary", id: "ds-sample-go", "data-ds-go": "" }, "Add sample rows"),
      el("button", { type: "button", class: "btn", id: "ds-sample-other", onclick: () => datasetsOpenForm() }, "Create an index with other fields")),
    el("h4", { class: "sl-sub" }, "Keep the index busy"),
    el("p", { class: "hint", id: "ds-sample-numbered" }, "Change and Delete pick random keys made of the prefix and a number, whoever wrote them: your own rows with such keys change and go too. A changed row gets a new value for every field of the index."),
    el("div", { class: "churn-grid" },
      samplePart("update", "Change", "Share of rows, %", "10", "Change rows"),
      samplePart("delete", "Delete", "Rows", "500", "Delete rows")),
    el("div", { class: "error", id: "ds-sample-problem", role: "alert", hidden: true }),
    datasetsProgress("ds-sample-job"),
    el("p", { class: "ds-said", id: "ds-sample-said", role: "status", hidden: true }),
    el("a", { class: "btn small", id: "ds-sample-search", hidden: true }, "Search this index"),
    el("h4", { class: "sl-sub" }, "What the rows look like"),
    el("ol", { class: "ds-preview", id: "ds-sample-preview" }));
}

labIndexCards.splice(1, 0, datasetsSampleCard);

for (const event of ["dataset:changed", "dataset:list", "lab:definition"]) document.addEventListener(event, sampleDraw);
