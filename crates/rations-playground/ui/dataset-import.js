// Rows of the owner in bulk: the tab "Your data" of the form "New dataset", and the card "Add rows" of the Datasets
// page. Both read CSV, JSON or JSON lines from a box or a file, show a preview, and write with the same call. Talks to
// /api/datasets/import. The form, the jobs and the result lines are those of datasets.js. Plain JavaScript, no build step.
"use strict";

/** The most bytes of one call, a little under the limit of the server (20 MiB). */
const IMPORT_MAX = 20 * 1024 * 1024 - 65536;
const IMPORT_TOO_BIG = "This is more than one call takes (20 MiB). Split it and send the parts one after the other.";
const IMPORT_LOAD = "/api/datasets/import/load";
const IMPORT_FORMATS = { auto: "Detect", csv: "CSV", json: "JSON", json_lines: "JSON lines" };
/** The most characters of a value that the preview table shows. */
const IMPORT_CELL = 200;

const importRowsText = (count) => labManageCount(count, "row", "rows");

/** `text` as one word of a shell command. */
const importQuoted = (text) => `'${text.replace(/'/g, "'\\''")}'`;

/** Calls an import route; a body the server would refuse for its size is not sent. */
async function importCall(route, body) {
  if (new Blob([JSON.stringify(body)]).size > IMPORT_MAX) throw new Error(IMPORT_TOO_BIG);
  return api("POST", `/api/datasets/import/${route}`, body);
}

/** Rows with their line in the text and what to say about each; `count` is how many there are, listed or not. */
function importLines(rows, count) {
  return [
    ...rows.map(({ line, key, reason }) => el("li", { "data-line": line }, [`line ${fmt.int(line)}`, key, reason].filter(Boolean).join(" · "))),
    ...(count > rows.length ? [el("li", {}, `and ${fmt.int(count - rows.length)} more`)] : []),
  ];
}

/**
 * The box, the file input and the preview. `id` starts the ids of its elements. It has `node` (the element to place),
 * `preview` (the answer of the server, null while there is none for what is in the box), `body(prefix)` (the body of a
 * load), `showRequest(prefix)`, `forget()` (the preview no longer holds), `clear()`, and `keep()` with `restore(kept)`,
 * which carry the text, its format and its id column to another source, so that the same rows get the same keys there.
 * `holds(kept)` tells whether the text or file is still that one, `empty()` whether there is none. `column` is the id
 * column to choose in the next preview that has it (null for none, undefined to take the suggested one). It calls
 * `previewed()` after a new preview, `changed()` when the preview goes or another id column is chosen, and `replaced()`
 * when other rows take the place of the ones it had; a text that is only mended holds the same rows.
 */
function importSource(id) {
  const source = { preview: null, file: null, column: undefined, previewed() {}, changed() {}, replaced() {} };
  let seq = 0; // of the newest preview
  let pick = 0; // of the newest text or file
  let taking = false; // a chosen file is being read
  let whole = false; // the input that comes takes the place of the whole text
  const problem = (text) => datasetsProblem(`${id}-problem`, text);
  const content = () => (source.file ? source.file.text : $(`${id}-text`).value);

  const showFile = () => {
    $(`${id}-chosen`).hidden = !source.file;
    if (source.file) $(`${id}-name`).textContent = `${source.file.name} (${fmt.int(source.file.size)} bytes)`;
    $(`${id}-only`).textContent = source.file?.of > 1 ? ` Only this one of the ${fmt.int(source.file.of)} files was taken. ` : "";
  };

  source.forget = () => {
    seq += 1;
    source.preview = null;
    $(`${id}-result`).hidden = true;
    problem("");
    source.changed();
  };
  const column = () => {
    if (!source.preview) return source.column;
    const at = $(`${id}-column`).selectedIndex - 1;
    return at < 0 ? null : source.preview.fields[at].name;
  };
  source.keep = () => ({ file: source.file, text: $(`${id}-text`).value, format: $(`${id}-format`).value, column: column() });
  source.holds = ({ file, text }) => !taking && source.file === file && $(`${id}-text`).value === text;
  source.empty = () => !taking && !source.file && !$(`${id}-text`).value.trim();
  source.restore = ({ file, text, format, column: wanted }) => {
    pick += 1;
    taking = false;
    source.file = file;
    source.column = wanted;
    if (format) $(`${id}-format`).value = format;
    $(`${id}-text`).value = text;
    showFile();
    source.forget();
    source.replaced();
  };
  source.clear = () => source.restore({ file: null, text: "" });

  source.body = (prefix) => ({ format: source.preview.format, text: content(), prefix, id_column: column() });

  source.showRequest = (prefix) => {
    if (!source.preview) return;
    const body = source.body(prefix);
    const { text } = body;
    const short = text.length > 200 ? `${text.slice(0, 200)}… (${fmt.int(text.length)} characters)` : text;
    // The same body as a program for jq, which puts the file in the place of the text.
    const program = Object.entries(body).map(([name, value]) => `${JSON.stringify(name)}: ${name === "text" ? "." : JSON.stringify(value)}`).join(", ");
    const file = source.file ? source.file.name : "rows.txt";
    $(`${id}-json`).textContent = [
      `POST ${IMPORT_LOAD}`,
      JSON.stringify({ ...body, text: short }, null, 2),
      "",
      `# The same load from a shell, with the rows in the file ${file.replace(/\s+/g, " ")} (needs jq):`,
      `jq -Rs ${importQuoted(`{${program}}`)} < ${importQuoted(file)} | curl -X POST -H 'x-playground: 1' -H 'content-type: application/json' --data-binary @- ${importQuoted(location.origin + IMPORT_LOAD)}`,
    ].join("\n");
  };

  const draw = () => {
    const { format, row_count: count, rows, errors, error_count: bad, fields, id_column: suggested } = source.preview;
    $(`${id}-summary`).textContent = `${IMPORT_FORMATS[format]} · ${importRowsText(count)}${bad ? ` · ${labManageCount(bad, "row", "rows")} with an error, left out` : ""}`;
    $(`${id}-errors`).replaceChildren(...importLines(errors, bad));
    const select = $(`${id}-column`);
    select.replaceChildren(el("option", {}, "None: count the rows"), ...fields.map((field) => el("option", {}, field.name)));
    const at = (name) => fields.findIndex((field) => field.name === name) + 1;
    select.selectedIndex = source.column === null ? 0 : at(source.column) || at(suggested);
    const cell = (values, name) => {
      if (!Object.hasOwn(values, name)) return el("span", { class: "muted" }, "–");
      const value = values[name];
      if (value === "") return el("em", { class: "muted" }, "empty");
      return value.length > IMPORT_CELL ? `${value.slice(0, IMPORT_CELL)}…` : value;
    };
    $(`${id}-first`).textContent = rows.length < count ? `The first ${importRowsText(rows.length)}` : "The rows";
    $(`${id}-table`).replaceChildren(
      el("thead", {}, el("tr", {}, el("th", {}, "Line"), fields.map((field) => el("th", {}, field.name)))),
      el("tbody", {}, rows.map(({ line, values }) => el("tr", {}, el("td", { class: "muted" }, fmt.int(line)), fields.map(({ name }) => el("td", {}, cell(values, name)))))));
    $(`${id}-result`).hidden = false;
  };

  source.read = async () => {
    source.forget();
    const text = content();
    if (!text.trim()) { problem("Paste some rows or choose a file."); return; }
    const mine = ++seq;
    const format = $(`${id}-format`).value;
    try {
      const preview = await importCall("preview", { format, text, ...(source.file ? { file_name: source.file.name } : {}) });
      if (mine !== seq) return; // the text changed meanwhile
      source.preview = preview;
    } catch (error) {
      if (mine === seq) problem(error.message);
      return;
    }
    draw();
    source.previewed();
  };

  /** Takes the first file in place of the text in the box, and previews it. */
  const take = async (files) => {
    const [file] = files;
    const of = files.length; // the list is emptied with the input
    if (!file) return;
    source.forget();
    const mine = ++pick;
    taking = false;
    if (file.size > IMPORT_MAX) { problem(IMPORT_TOO_BIG); return; }
    taking = true;
    let text;
    try {
      text = new TextDecoder("utf-8", { fatal: true }).decode(await file.arrayBuffer());
    } catch (error) {
      if (mine !== pick) return;
      taking = false;
      problem(error instanceof TypeError ? `${file.name} is not UTF-8 text. Save it as UTF-8 and choose it again.` : `${file.name} could not be read: ${error.message}`);
      return;
    }
    if (mine !== pick) return;
    source.restore({ file: { name: file.name, size: file.size, text, of }, text: "" });
    await source.read();
  };

  const typed = () => {
    // A text that is only mended keeps its id column.
    const other = source.file || whole || source.empty();
    if (other) source.column = undefined;
    whole = false;
    pick += 1;
    taking = false;
    source.file = null;
    showFile();
    source.forget();
    if (other) source.replaced();
  };
  // Text that is dragged into the box is left to the browser.
  const holdsFile = (event) => event.dataTransfer.types.includes("Files");
  const over = (on) => (event) => { if (holdsFile(event)) event.preventDefault(); source.node.classList.toggle("over", on && holdsFile(event)); };
  source.node = el("div", {
    class: "ds-source", id, ondragover: over(true), ondragleave: over(false),
    ondrop: (event) => { over(false)(event); take(event.dataTransfer.files); },
  },
  el("label", {}, "Rows as CSV, JSON or JSON lines", el("textarea", {
    id: `${id}-text`, rows: "6", spellcheck: "false", placeholder: "id,title,year\n1,Alien,1979", "aria-describedby": `${id}-problem`, oninput: typed,
    onbeforeinput: ({ target }) => { whole = target.value !== "" && target.selectionStart === 0 && target.selectionEnd === target.value.length; },
  })),
  el("p", { class: "hint", id: `${id}-chosen`, hidden: true }, "File: ", el("strong", { id: `${id}-name` }), " ", el("span", { id: `${id}-only`, role: "status" }),
    el("button", { type: "button", class: "btn small", id: `${id}-remove`, onclick: () => { typed(); $(`${id}-text`).focus(); } }, "Remove")),
  el("div", { class: "ds-form" },
    el("label", {}, "Or a file (you can drop it here)", el("input", {
      type: "file", id: `${id}-file`, accept: ".csv,.json,.jsonl,.ndjson,.txt",
      // Emptied, so that the same file can be chosen again after a change.
      onchange: (event) => { take(event.target.files); event.target.value = ""; },
    })),
    el("label", {}, "Format", el("select", { id: `${id}-format`, onchange: () => source.forget() },
      Object.entries(IMPORT_FORMATS).map(([value, text]) => el("option", { value }, text))))),
  el("button", { type: "button", class: "btn", id: `${id}-read`, onclick: () => source.read() }, "Preview"),
  el("div", { class: "error", id: `${id}-problem`, role: "alert", hidden: true }),
  el("div", { id: `${id}-result`, hidden: true },
    el("p", { class: "ds-import-summary", id: `${id}-summary`, role: "status" }),
    el("ul", { class: "ds-lines", id: `${id}-errors` }),
    el("h4", { class: "sl-sub", id: `${id}-first` }),
    el("div", { class: "table-wrap sl-fields-table" }, el("table", { id: `${id}-table` })),
    el("div", { class: "ds-form" },
      el("label", {}, "Id column (the key is the prefix and the id)", el("select", { id: `${id}-column`, onchange: () => { source.column = column(); source.changed(); } }))),
    el("details", { class: "json-details" }, el("summary", {}, "Request JSON"), el("pre", { id: `${id}-json` }))));
  return source;
}

// ---------------------------------------------------------------- what a load did

/** The line about a load that ended, with the rows it left out and a link to the search. */
function importEnded(index, job) {
  const { skipped, skipped_count: count } = job;
  return {
    index, search: true, skipped, count, kind: count ? "warn" : "ok",
    text: `Wrote ${labDocText(job.done)} in ${fmt.int(job.elapsed_ms)} ms.${count ? ` Skipped ${importRowsText(count)}.` : ""}`,
  };
}

/** Draws the skipped rows and the link under the result lines of the two cards; `datasetsShowSaid` calls it. */
function importShowSaid() {
  for (const card of ["ds-new", "ds-rows"]) {
    const said = datasetsPage.said.get(`${card}-said`);
    $(`${card}-skipped`).replaceChildren(...importLines(said?.skipped || [], said?.count || 0));
    const link = $(`${card}-search`);
    link.hidden = !said?.search;
    if (said) link.setAttribute("href", `#search?index=${encodeURIComponent(said.index)}`);
  }
}

/** The elements that `importShowSaid` draws. */
function importSaid(card) {
  return [
    el("p", { class: "ds-said", id: `${card}-said`, role: "status", hidden: true }),
    el("ul", { class: "ds-lines", id: `${card}-skipped`, "aria-label": "Skipped rows" }),
    el("a", { class: "btn small ds-search", id: `${card}-search`, hidden: true }, "Search this index"),
  ];
}

// ---------------------------------------------------------------- the tab "Your data"

const importNew = importSource("ds-import");

/** A new preview: its fields go into the field editor, its name into the form when the owner typed none. */
importNew.previewed = async () => {
  const { preview } = importNew;
  datasetsProblem("ds-new-problem", "");
  importNewRequest();
  if (!await datasetsMayReplace("The fields suggested for this data replace the fields; your own analyzers stay.") || preview !== importNew.preview) return;
  datasetsFillFields(preview.fields.map((field) => ({ ...field, reason: `Suggested ${field.type}: ${field.reason}.` })));
  if (!datasetsPage.own.name) $("ds-new-name").value = preview.suggested_name || "";
  datasetsNamed();
};
importNew.changed = () => importNewRequest();
/** The prefix that `importAgain` kept was for the rows that are gone; one that the owner typed stays. */
importNew.replaced = () => {
  const { own } = datasetsPage;
  if (own.prefixes !== "rows") return;
  own.prefixes = false;
  own.under = false;
  datasetsNamed();
};

function importNewRequest() {
  importNew.showRequest(datasetsRowsPrefix());
}

/** Why the data of a source cannot be written yet, or "". */
function importProblem(source) {
  if (!source.preview) return "Preview the rows first.";
  return source.preview.row_count ? "" : "There is no row to write.";
}

// ---------------------------------------------------------------- the card "Add rows"

const importMore = importSource("ds-more");

/**
 * The card: the dataset it was drawn for (`target`), the number of the newest look for documents that exist (`seq`),
 * and whether that look has ended (`checked`), because the owner must see its answer before the rows are written.
 */
const importCard = { target: "", seq: 0, checked: false };

/** Draws the card for the chosen dataset; what is typed stays, but another dataset needs a new preview. */
function importDraw() {
  const { dataset } = picked;
  $("ds-rows-card").hidden = !dataset;
  if (!dataset) { importCard.target = ""; return; }
  $("ds-rows-for").textContent = ` · ${datasetLabel(dataset)}`;
  const target = datasetKey(dataset);
  if (importCard.target !== target) {
    importCard.target = target;
    $("ds-rows-prefix-host").replaceChildren(samplePrefix("ds-rows", picked.index, dataset.prefixes));
    $("ds-rows-job").hidden = true;
    importMore.forget();
  }
  importUnknown();
}

/** Names the columns that no index of the dataset has. */
function importUnknown() {
  const { preview } = importMore;
  const known = new Set((picked.dataset?.indexes || []).flatMap((index) => (labIdx.details.get(index.name) || index).fields.map((field) => field.name)));
  const names = preview ? preview.fields.map((field) => field.name).filter((name) => !known.has(name)) : [];
  datasetsProblem("ds-rows-unknown", names.length
    ? `No index of this dataset has ${names.length === 1 ? "the column" : "the columns"} ${names.join(", ")}. The values are stored, but a search does not look at them.`
    : "");
}

/** Shows the request, and which rows change a document that exists: they depend on the prefix and the id column. */
async function importCheck() {
  const mine = ++importCard.seq;
  importCard.checked = false;
  datasetsProblem("ds-rows-existing", "");
  datasetsProblem("ds-rows-problem", "");
  importUnknown();
  if (!importMore.preview) return;
  const prefix = samplePrefixValue("ds-rows", picked.dataset.prefixes);
  importMore.showRequest(prefix);
  if (!prefix) return;
  let text = "";
  try {
    const { existing, existing_count: count } = await importCall("check", importMore.body(prefix));
    const more = count - existing.length;
    if (count) {
      text = `${importRowsText(count)} will change ${count === 1 ? "a document that exists" : "documents that exist"}: `
        + `${existing.map(({ line, key }) => `line ${fmt.int(line)} (${key})`).join(", ")}${more ? ` and ${fmt.int(more)} more` : ""}. `
        + "Such a document gets the values of the row and keeps its other fields.";
    }
  } catch (error) {
    text = `The page could not look for documents that exist: ${error.message}`;
  }
  if (mine !== importCard.seq) return;
  datasetsProblem("ds-rows-existing", text);
  importCard.checked = true;
}

importMore.previewed = importCheck;
importMore.changed = importCheck;

/** Writes the rows under the prefix of the dataset. */
async function importRun(event) {
  event.preventDefault();
  if (datasetsBusy() || !picked.dataset) return;
  datasetsPage.said.delete("ds-rows-said");
  datasetsShowSaid();
  const prefix = samplePrefixValue("ds-rows", picked.dataset.prefixes);
  const problem = importProblem(importMore)
    || (!prefix ? "Give the keys a prefix." : importCard.checked ? "" : "The page still looks for documents that exist. Try again in a moment.");
  datasetsProblem("ds-rows-problem", problem);
  if (problem) return;
  const { index } = picked;
  const body = importMore.body(prefix);
  const sent = importMore.keep();
  await datasetsRun(async () => {
    try {
      datasetsPage.said.set("ds-rows-said", importEnded(index, await datasetsJob("ds-rows-job", IMPORT_LOAD, body)));
      if (importMore.holds(sent)) importMore.clear(); // else it has the next rows by now
    } finally {
      await datasetsReload(index);
    }
  });
}

/** Puts a value into the control of a row prefix; a dataset with one prefix has none. */
function importSetPrefix(id, prefix) {
  if ("value" in $(id)) $(id).value = prefix;
}

/**
 * The index `made` was created from "Your data" but the load of the rows `kept` failed: puts them where they can be sent
 * again with the same keys. That is "Add rows" when it is free and shows the new dataset, else "Your data". Rows that
 * the owner put into either meanwhile stay. Returns what to say about it.
 */
function importAgain(made, kept, prefix) {
  const shown = Boolean(picked.dataset?.indexes.some((index) => index.name === made.name));
  if (shown && importMore.empty()) {
    importMore.restore(kept);
    importSetPrefix("ds-rows-prefix", prefix);
    if (importNew.holds(kept)) importNew.clear();
    return " Your rows are in “Add rows”, to send them again.";
  }
  const why = shown ? "“Add rows” holds other rows" : "The page could not open the new dataset";
  if (!importNew.holds(kept) && !importNew.empty()) return ` ${why}, and “Your data” was changed meanwhile: choose your rows again to send them.`;
  importNew.restore(kept);
  const { own } = datasetsPage;
  if (!own.name && !own.prefixes) {
    own.prefixes = "rows";
    $("ds-new-prefixes").value = made.prefixes.join("\n");
    datasetsPrefixed();
    own.under = true;
    importSetPrefix("ds-new-prefix", prefix);
  }
  return ` ${why}, so your rows are still in “Your data”. The same key prefix and id column give them the same keys again.`;
}

/** Brings the card into the window with the focus in it. */
function importOpen() {
  $("ds-more-text").focus({ preventScroll: true });
  $("ds-rows-card").scrollIntoView({ block: "start" });
}

function importRowsCard() {
  return el("form", { class: "card", id: "ds-rows-card", novalidate: true, hidden: true, onsubmit: importRun },
    el("h3", { class: "card-title" }, "Add rows", el("span", { class: "sl-for", id: "ds-rows-for" })),
    el("p", { class: "hint" }, "Writes rows of your own to this dataset, many per call. It makes no index; nothing is written before you press Add rows."),
    importMore.node,
    el("div", { class: "ds-form" }, el("div", { id: "ds-rows-prefix-host", onchange: importCheck })),
    el("p", { class: "ds-warn", id: "ds-rows-unknown", role: "status", hidden: true }),
    el("p", { class: "ds-warn", id: "ds-rows-existing", role: "status", hidden: true }),
    el("div", { class: "error", id: "ds-rows-problem", role: "alert", hidden: true }),
    el("button", { type: "submit", class: "btn primary", id: "ds-rows-go", "data-ds-go": "" }, "Add rows"),
    datasetsProgress("ds-rows-job"),
    importSaid("ds-rows"));
}

labIndexCards.splice(2, 0, importRowsCard);

for (const event of ["dataset:changed", "dataset:list", "lab:definition"]) document.addEventListener(event, importDraw);
