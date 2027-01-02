// The Datasets page (section "indexes"): the list of indexes, the definition of the chosen one and the
// field editor of the forms. Talks to /api/lab/indexes. Registers itself in `labSections`.
"use strict";

/**
 * What the section knows: the definition of each index by name (`details`, which the other sections use
 * too), the names whose definition could not be read, the reads in flight (one per name) and the fields
 * that were just added (`fresh`).
 */
const labIdx = { details: new Map(), failed: new Set(), reads: new Map(), fresh: new Set() };

/**
 * Cards other files add to the top of the Datasets page: each entry is a function that returns an
 * element. `datasets.js` adds the cards for whole datasets; they run when the section is built.
 */
const labIndexCards = [];

/**
 * Cards other files add after the definition (they work on the chosen index): each entry is a
 * function that returns an element. `lab-manage.js` adds the tag values, add fields and alias cards.
 */
const labIndexTools = [];

/**
 * Buttons other files add to the head of the definition: each entry is a function that takes the
 * definition and returns an element. `lab-manage.js` adds the drop button.
 */
const labDefinitionActions = [];

// The options a field row offers per type, in plain words: [key, label].
const LAB_FIELD_OPTIONS = {
  text: [["sortable", "sortable"], ["no_index", "not indexed"], ["no_stem", "no stemming"], ["with_suffix_trie", "suffix search"]],
  tag: [["sortable", "sortable"], ["no_index", "not indexed"], ["case_sensitive", "case sensitive"]],
  numeric: [["sortable", "sortable"], ["no_index", "not indexed"]],
};

function labBlankRow() {
  return {
    name: "", alias: "", type: "text", sortable: false, no_index: false, no_stem: false,
    case_sensitive: false, with_suffix_trie: false, separator: "", weight: "", analyzer: "", languages: [],
  };
}

/** The options a definition's field has set, as short words for chips. */
function labFieldOptions(field) {
  const out = [];
  if (field.sortable) out.push("sortable");
  // A numeric field has no text to normalise, so "as written" says nothing there.
  if (field.unf && field.type !== "numeric") out.push("sorted as written");
  if (field.no_index) out.push("not indexed");
  if (field.no_stem) out.push("no stemming");
  if (field.language) out.push(`language ${field.language}`);
  if (field.analyzer) out.push(`analyzer ${field.analyzer}`);
  if (field.case_sensitive) out.push("case sensitive");
  if (field.separator) out.push(`separator “${field.separator}”`);
  if (field.weight !== null && field.weight !== undefined && field.weight !== 1) out.push(`weight ${field.weight}`);
  if (field.with_suffix_trie) out.push("suffix search");
  if (field.index_empty) out.push("empty values indexed");
  if (field.index_missing) out.push("missing values indexed");
  return out;
}

function labDocText(count) {
  if (count === undefined || count === null) return "…";
  return count === 1 ? "1 document" : `${fmt.int(count)} documents`;
}

function labEmpty(title, text) {
  return el("div", { class: "sl-empty" }, el("strong", {}, title), el("span", {}, text));
}

function labPrefixChips(prefixes) {
  if (!prefixes || prefixes.length === 0) return el("span", { class: "muted" }, "every hash");
  return el("span", { class: "sl-chips" }, prefixes.map((p) => el("code", {}, p)));
}

// ---------------------------------------------------------------- list

function labRenderList() {
  const list = $("lab-index-list");
  if (lab.names.length === 0) {
    list.replaceChildren(labEmpty("No index yet", "Make one with the form “New dataset”."));
    return;
  }
  list.replaceChildren(...lab.names.map((name) => {
    const detail = labIdx.details.get(name);
    const on = name === lab.index;
    return el("button", {
      type: "button", class: "sl-index" + (on ? " active" : ""), "data-index": name, "aria-pressed": String(on),
      onclick: () => labPickIndex(name),
    },
    el("span", { class: "sl-index-top" }, el("strong", {}, name), el("span", { class: "tag" }, labDocText(detail && detail.num_docs))),
    el("span", { class: "sl-index-prefixes" }, detail ? labPrefixChips(detail.prefixes) : ""));
  }));
}

// ---------------------------------------------------------------- definition

/** Draws the definition of the chosen index, then tells the other cards and sections (`lab:definition`). */
function labRenderDefinition() {
  labPaintDefinition();
  labEmit("lab:definition", { index: lab.index });
}

function labPaintDefinition() {
  const host = $("lab-definition");
  const detail = labIdx.details.get(lab.index);
  if (!lab.index) {
    host.replaceChildren(labEmpty("No index selected", "Pick one from the list, or make one with the form “New dataset”."));
    return;
  }
  if (!detail) {
    // The text of the error is in the section's error box.
    host.replaceChildren(el("p", { class: "muted" }, labIdx.failed.has(lab.index) ? "The definition could not be read." : "Reading the definition…"));
    return;
  }
  const rows = detail.fields.map((field) => el("tr", { "data-field": field.name, class: labIdx.fresh.has(`${detail.name}\n${field.name}`) ? "sl-new" : null },
    el("td", {}, el("strong", {}, field.name)),
    el("td", {}, field.alias ? el("code", {}, field.alias) : el("span", { class: "muted" }, "–")),
    el("td", {}, el("span", { class: `tag sl-type sl-type-${field.type}` }, field.type)),
    el("td", {}, el("span", { class: "sl-chips" }, labFieldOptions(field).map((o) => el("span", { class: "tag" }, o))))));
  host.replaceChildren(
    el("div", { class: "sl-def-head" },
      el("h4", {}, detail.name),
      el("span", { class: "chip chip-ok", id: "lab-doc-count" }, labDocText(detail.num_docs)),
      el("span", { class: "sl-def-actions" }, labDefinitionActions.map((make) => make(detail)))),
    el("dl", { class: "sl-def" },
      el("dt", {}, "Prefixes"), el("dd", {}, labPrefixChips(detail.prefixes)),
      el("dt", {}, "Filter"), el("dd", {}, detail.filter ? el("code", {}, detail.filter) : el("span", { class: "muted" }, "none")),
      el("dt", {}, "Default score"), el("dd", {}, String(detail.default_score ?? 1)),
      el("dt", {}, "Priority"), el("dd", { id: "lab-def-priority" }, String(detail.priority ?? 0)),
      detail.analyzers?.length ? [el("dt", {}, "Own analyzers"), el("dd", { id: "lab-def-analyzers" }, detail.analyzers.map(({ name, definition }) => el("div", {}, el("code", {}, name), " ", analyzerWords(definition || {}))))] : []),
    el("h5", { class: "sl-sub" }, `Fields (${detail.fields.length})`),
    detail.fields.length === 0
      ? el("p", { class: "muted" }, "This index has no fields.")
      : el("div", { class: "table-wrap sl-fields-table" },
        el("table", { id: "lab-def-fields" },
          el("thead", {}, el("tr", {}, ["Field", "Alias", "Type", "Options"].map((h) => el("th", {}, h)))),
          el("tbody", {}, rows))));
}

/**
 * Reads one definition and keeps it in `labIdx`. A read already in flight for the same name is shared,
 * not repeated, unless the page changed the server since (`labForgetReads`): then a new one is sent, and
 * the answer of the old one is not kept.
 */
function labReadDefinition(name) {
  const open = labIdx.reads.get(name);
  if (open) return open;
  const keep = (detail) => {
    if (labIdx.reads.get(name) !== read) return;
    labIdx.reads.delete(name);
    if (detail) { labIdx.details.set(name, detail); labIdx.failed.delete(name); }
    else { labIdx.details.delete(name); labIdx.failed.add(name); }
  };
  const read = api("GET", `/api/lab/indexes/${encodeURIComponent(name)}`).then(
    (detail) => { keep(detail); return detail; },
    (error) => { keep(null); throw error; },
  );
  labIdx.reads.set(name, read);
  return read;
}

/**
 * The page changed the server: the answers still on their way can be from before the change, so they are
 * not kept. A definition kept of an index that was created or dropped is of an older index of that name.
 */
function labForgetReads({ index, what }) {
  labIdx.reads.clear();
  if (what === "index") { labIdx.details.delete(index); labIdx.failed.delete(index); }
}

/** Reads the definition of the chosen index again. */
async function labLoadDefinition() {
  const name = lab.index;
  if (!name) { labRenderDefinition(); return; }
  let problem = "";
  try {
    await labReadDefinition(name);
  } catch (error) {
    problem = error.message;
  }
  if (name !== lab.index) return; // another index was chosen meanwhile
  labReadError("indexes", problem);
  labRenderList();
  labRenderDefinition();
}

/** Reads every index's definition, shows list and definition, and says why a definition could not be read. */
async function labReloadAll() {
  for (const known of [labIdx.details, labIdx.failed]) for (const name of [...known.keys()]) if (!lab.names.includes(name)) known.delete(name);
  const { seq } = picked;
  const problems = await Promise.all(lab.names.map((name) => labReadDefinition(name).then(() => "", (error) => error.message)));
  // A newer read of the list says itself what went wrong.
  if (seq === picked.seq) labReadError("indexes", [...new Set(problems)].filter(Boolean).join("\n"));
  labRenderList();
  labRenderDefinition();
}

// ---------------------------------------------------------------- field editor

/** A choice of the analyzer that `at.analyzer` names, also while the editor does not know it; `first` is an option for none. */
function labRowAnalyzer(editor, at, attrs, first, changed = () => {}) {
  const known = editor.analyzers();
  if (at.analyzer && !known.some(({ value }) => value === at.analyzer)) known.push({ value: at.analyzer, name: at.analyzer });
  const select = el("select", { ...attrs, onchange: () => { at.analyzer = select.value; changed(); } }, first,
    known.map(({ value, name }) => el("option", { value }, name || "(no name yet)")));
  select.value = at.analyzer;
  return select;
}

/** The option controls a row offers for its type (they are the only part a type change rebuilds). */
function labRowOptions(editor, row, draw) {
  const options = LAB_FIELD_OPTIONS[row.type].map(([key, label]) => el("label", {},
    el("input", { type: "checkbox", "data-f": key, checked: row[key], onchange: (e) => { row[key] = e.target.checked; } }), label));
  if (row.type === "text") {
    options.push(el("label", { class: "sl-inline" }, "weight",
      el("input", { type: "number", step: "any", min: "0", "data-f": "weight", value: row.weight, placeholder: "1", oninput: (e) => { row.weight = e.target.value; } })));
    // An analyzer says itself whether it stems, so the option goes with one.
    const stems = options[LAB_FIELD_OPTIONS.text.findIndex(([key]) => key === "no_stem")];
    const sync = () => { stems.hidden = Boolean(row.analyzer || row.languages.length); };
    sync();
    if (!row.languages.length) {
      options.push(el("label", { class: "sl-inline" }, "analyzer",
        labRowAnalyzer(editor, row, { "data-f": "analyzer" }, el("option", { value: "" }, "the language of the index"), sync)));
    }
    options.push(el("button", {
      type: "button", class: "btn small", "data-add-language": "", title: "The text of this field in one more language",
      onclick: () => {
        row.languages.push(row.languages.length ? { code: "", analyzer: "standard" } : { code: "en", analyzer: "english" });
        draw();
        editor.changed();
        draw.host.querySelector(".sl-lang:last-of-type input").focus();
      },
    }, "+ language"));
  }
  if (row.type === "tag") {
    options.push(el("label", { class: "sl-inline" }, "separator",
      el("input", { type: "text", maxlength: "1", "data-f": "separator", value: row.separator, placeholder: ",", oninput: (e) => { row.separator = e.target.value; } })));
  }
  return options;
}

/** The languages of a text field: a code and an analyzer each. */
function labRowLanguages(editor, row, draw) {
  if (row.type !== "text" || !row.languages.length) return [];
  return [
    ...row.languages.map((language, at) => el("div", { class: "sl-lang" },
      el("label", {}, "Language", el("input", { type: "text", "data-lang": "code", value: language.code, placeholder: "es", autocomplete: "off", oninput: (e) => { language.code = e.target.value; } })),
      el("label", {}, "Analyzer", labRowAnalyzer(editor, language, { "data-lang": "analyzer" })),
      el("button", {
        type: "button", class: "x", "aria-label": `Remove language ${at + 1}`,
        onclick: () => { row.languages.splice(at, 1); draw(); editor.changed(); draw.host.querySelector("[data-add-language]").focus(); },
      }, "×"))),
    el("p", { class: "hint sl-note" }, "A record holds the text of each language in a hash field of its own: the name of the field, a dot and the code, as in title.en."),
  ];
}

/** The hash fields that a field of a form reads: one for each language, else its own. */
function labFieldReads(field) {
  return field.languages ? field.languages.map(({ code }) => ({ ...field, name: `${field.name}.${code}` })) : [field];
}

/**
 * A list of field rows with its own "+ field" button. The form "New dataset" and the "Add fields" card
 * each hold one. `ids` names the list and the button. It has `list` and `addButton` (elements to place),
 * `rows` (what is typed), `render()`, `fill(fields)` (takes fields as the server lists them), `reset()`
 * and `body()`, which gives `{ fields }` or `{ problem }`. It calls `changed()` after every change. A field
 * with a `reason` shows it under its options. `analyzers()` lists the analyzers a text field can have (`{ value, name }`);
 * `ids.own()` gives those besides the built-in ones, or null while they are not known: what is chosen then stays. `refresh()` draws the rows again when they changed.
 */
function labFieldsEditor(ids) {
  const editor = { rows: [labBlankRow()], ids, changed: () => {} };
  let drawn = "";
  const changed = () => editor.changed();
  editor.list = el("div", { id: ids.list, class: "sl-fields", oninput: changed, onchange: changed });
  editor.addButton = el("button", { type: "button", class: "btn small", id: ids.add, onclick: () => { editor.rows.push(labBlankRow()); editor.render(); } }, "+ field");
  editor.analyzers = () => [...ANALYZER_BUILTINS.map((name) => ({ value: name, name })), ...(ids.own() || [])];
  editor.refresh = () => { if (JSON.stringify(ids.own()) !== drawn) editor.render(); };
  editor.render = () => {
    drawn = JSON.stringify(ids.own());
    const gone = ({ analyzer }) => ids.own() && !editor.analyzers().some(({ value }) => value === analyzer);
    for (const row of editor.rows) {
      if (gone(row)) row.analyzer = "";
      for (const language of row.languages) if (gone(language)) language.analyzer = "standard";
    }
    editor.list.replaceChildren(...(editor.rows.length
      ? editor.rows.map((row, i) => labFieldRow(editor, row, i + 1))
      : [el("p", { class: "muted" }, "No field yet. Add one below.")]));
    changed();
  };
  editor.fill = (fields) => {
    editor.rows = fields.length ? fields.map((field) => ({ ...labBlankRow(), ...field, weight: field.weight ?? "", analyzer: field.analyzer ?? "", languages: (field.languages || []).map((one) => ({ ...one })) })) : [labBlankRow()];
    editor.render();
  };
  editor.reset = () => editor.fill([]);
  editor.body = () => {
    const fields = [];
    for (let i = 0; i < editor.rows.length; i++) {
      const made = labFieldBody(editor.rows[i], i + 1, editor.analyzers());
      if (made.problem) return { problem: made.problem };
      fields.push(made.field);
    }
    return { fields };
  };
  editor.render();
  return editor;
}

function labFieldRow(editor, row, number) {
  const optionsHost = el("div", { class: "chips sl-field-opts" });
  const languages = el("div", { class: "sl-langs" });
  const draw = () => {
    optionsHost.replaceChildren(...labRowOptions(editor, row, draw));
    languages.replaceChildren(...labRowLanguages(editor, row, draw));
  };
  // Only this row's option controls change; the select keeps its focus and the other rows stay as they are.
  const type = el("select", { "data-f": "type", "aria-label": `Type of field ${number}`, onchange: (e) => { row.type = e.target.value; draw(); } },
    ["text", "tag", "numeric"].map((t) => el("option", { value: t }, t)));
  type.value = row.type;
  draw.host = el("div", { class: "sl-field", "data-row": number },
    el("div", { class: "sl-field-main" },
      el("span", { class: "step-no" }, number),
      el("label", {}, "Name", el("input", { type: "text", "data-f": "name", value: row.name, placeholder: "title", autocomplete: "off", oninput: (e) => { row.name = e.target.value; } })),
      el("label", {}, "Alias (optional)", el("input", { type: "text", "data-f": "alias", value: row.alias, autocomplete: "off", oninput: (e) => { row.alias = e.target.value; } })),
      el("label", {}, "Type", type),
      el("button", {
        type: "button", class: "x", "aria-label": `Remove field ${number}`, "data-remove": number,
        onclick: () => labRemoveRow(editor, number - 1),
      }, "×")),
    optionsHost,
    languages,
    row.reason ? el("p", { class: "hint sl-reason" }, row.reason) : null);
  draw();
  return draw.host;
}

/** Removes a row, renumbers the rest and moves the focus to the next row's remove button (or to the add button). */
function labRemoveRow(editor, at) {
  editor.rows.splice(at, 1);
  editor.render();
  const next = at < editor.rows.length ? editor.list.querySelector(`[data-remove="${at + 1}"]`) : editor.addButton;
  if (next) next.focus();
}

/** Turns a form row into the field the server takes; returns a problem text instead when it is wrong. `analyzers` are those of its editor. */
function labFieldBody(row, number, analyzers) {
  const name = row.name.trim();
  if (!name) return { problem: `Field ${number} needs a name.` };
  const field = { name, type: row.type };
  if (row.alias.trim()) field.alias = row.alias.trim();
  for (const [key] of LAB_FIELD_OPTIONS[row.type]) if (row[key]) field[key] = true;
  if (row.type === "tag" && row.separator) field.separator = row.separator;
  if (row.type === "text" && String(row.weight).trim() !== "") {
    const weight = Number(row.weight);
    if (!Number.isFinite(weight) || weight < 0) return { problem: `Field ${number}: the weight must be a number, 0 or more.` };
    field.weight = weight;
  }
  const named = ({ analyzer }) => analyzers.find(({ value }) => value === analyzer)?.name;
  const chosen = row.type !== "text" ? [] : row.languages.length ? row.languages : row.analyzer ? [row] : [];
  if (chosen.some((one) => named(one) === undefined)) {
    return { problem: `Field ${number}: the analyzers of the index are not known yet. Press Refresh, then try again.` };
  }
  if (row.type === "text" && row.languages.length) {
    field.languages = row.languages.map((language) => ({ code: language.code.trim(), analyzer: named(language) }));
    if (field.languages.some(({ code }) => !code)) return { problem: `Field ${number}: give each language a code, as en or es.` };
  } else if (row.type === "text" && row.analyzer) field.analyzer = named(row);
  if (field.analyzer || field.languages) delete field.no_stem;
  return { field };
}

function labIndexesInit(container) {
  container.append(el("div", { class: "sl-indexes" },
    el("section", { class: "card sl-list-card" },
      el("h3", { class: "card-title" }, "Indexes"),
      el("p", { class: "hint" }, "Pick one to read its definition."),
      el("div", { id: "lab-index-list", class: "sl-list" })),
    el("div", { class: "sl-main" },
      labIndexCards.map((make) => make()),
      el("section", { class: "card", id: "lab-definition-card" },
        el("h3", { class: "card-title" }, "Definition"),
        el("div", { id: "lab-definition" })),
      labIndexTools.map((make) => make()))));

  labRenderList();
  labRenderDefinition();
  document.addEventListener("lab:changed", (event) => labForgetReads(event.detail));
  document.addEventListener("lab:index", () => { labRenderList(); labLoadDefinition(); });
  document.addEventListener("lab:indexes", () => { labReloadAll(); });
}

labSections.push({
  id: "indexes", page: "datasets", title: "Datasets", needsDataset: false, hint: "Make a dataset, choose the one to work on, and change its indexes.",
  init: labIndexesInit, shown() { datasetsReadExamples(); datasetsPrefixed(); datasetsPreview(); sampleDraw(); },
});
