// The Search page, the query language (search-form.js adds the form): a query box (the query language), the options of a search,
// and the answer as a table. Talks to POST /api/lab/search. Registers itself in `labSections`.
//
// Another file can add option groups (lab-search-marks.js adds the highlight and summary controls, lab-query.js the number filters and how the query is read) by
// pushing to `labSearchExtras`: `{ place, build() -> element, apply(body), reset(), fields(def), sync(),
// numeric: [ids] }`. `place` is the id of the element it goes into (the options
// without it). `build` runs once when the section is built; `apply` adds its part to the request
// body and may return `{ problem, focus }` to stop the search; `reset` runs when another index is
// chosen; `fields` runs when the fields of the index were (re)read (`def` is null while unknown);
// `sync` runs whenever the form changed; `numeric` lists the ids of number inputs that can be marked
// invalid. All hooks but `build` are optional. The way a field value is drawn is
// `labSearch.value(text) -> node`; swap it to draw marked-up values. `labSearch.sent` is the body of
// the search whose answer is drawn. All text from the server and the owner goes through `textContent`
// or text nodes, never `innerHTML`.
"use strict";

/** The most documents one search returns (the same number the route allows). */
const LAB_SEARCH_MAX_LIMIT = 1000;

/** What a search without a limit returns. */
const LAB_SEARCH_DEFAULT_LIMIT = 10;

/** A value longer than this many characters is clipped, with a "show more" button. */
const LAB_SEARCH_CLIP = 160;

/** The largest slop the engine takes (a 32-bit number). */
const LAB_SEARCH_MAX_SLOP = 4294967295;

/**
 * Examples of the query language for an index with these fields: a label and a query. Those that need a type
 * of field name the first one of the index; without one they are left out. While the fields are not known
 * (null) the examples name none.
 */
function labSearchCheats(fields) {
  const { text, tag, numbers } = labQueryExampleFields(fields);
  const words = !fields || labQueryFields(fields).some((field) => field.type === "text");
  return [
    { label: "everything", example: "*" },
    ...(words ? [
      { label: "all words", example: "search index" },
      { label: "phrase", example: "\"search index\"" },
      { label: "either", example: "search|index" },
      { label: "not", example: "search -bold" },
      { label: "starts with", example: "inde*" },
      { label: "close spelling", example: "%serch%" },
    ] : []),
    ...(text ? [{ label: "one field", example: `@${text.name}:search` }] : []),
    ...(tag ? [{ label: "tags", example: `@${tag.name}:{guide|faq}` }] : []),
    ...(numbers.length ? [{ label: "number range", example: `@${numbers[0].name}:[10 50]` }] : []),
  ];
}

/** Option groups other files add; see the top of this file. */
const labSearchExtras = [];

/**
 * What the section knows. `seq` numbers the answers wanted: an answer with an older number is dropped
 * (the index changed meanwhile). `last` describes the answer on screen, for paging and for the record panel;
 * `built` is the search sent last, as `labSearchBody` made it. `next` is where paging by token goes on:
 * `{ token, seen }`, the token of the page before and the rows seen so far; null when nothing follows.
 */
const labSearch = {
  seq: 0, busy: false, def: null, defFailed: false, refocus: "",
  sort: "", returns: new Map(), inFields: new Set(),
  last: null, next: null, autoOffset: false, sent: null, built: null, cheats: "",
  value: (text) => labSearchValue(text),
};

// ---------------------------------------------------------------- small pieces

function labSearchState(kind, title, text, action) {
  return el("div", { class: "sl-state", "data-state": kind },
    el("span", { class: "sl-state-icon", "aria-hidden": "true" }, kind === "failed" ? "!" : ""),
    el("strong", {}, title),
    el("span", {}, text),
    action || null);
}

/** Cuts a text to at most `max` characters without splitting a surrogate pair. */
function labSearchCut(text, max) {
  let end = max;
  const code = text.charCodeAt(end - 1);
  if (code >= 0xd800 && code <= 0xdbff) end -= 1;
  return text.slice(0, end);
}

/** The node for one field value: the text, clipped when long, with a button that shows all of it. */
function labSearchValue(text) {
  if (text === "") return el("span", { class: "muted" }, "(empty)");
  if (text.length <= LAB_SEARCH_CLIP) return el("span", { class: "sl-val" }, text);
  const short = `${labSearchCut(text, LAB_SEARCH_CLIP)}…`;
  const body = el("span", { class: "sl-val" }, short);
  const button = el("button", { type: "button", class: "sl-more", "aria-expanded": "false" }, "show more");
  button.addEventListener("click", () => {
    const open = button.getAttribute("aria-expanded") !== "true";
    body.textContent = open ? text : short;
    button.textContent = open ? "show less" : "show more";
    button.setAttribute("aria-expanded", String(open));
  });
  return el("span", { class: "sl-clip" }, body, button);
}

/** A score as a short number. */
function labSearchScore(score) {
  if (score === null || score === undefined || !Number.isFinite(score)) return "–";
  return String(Number(score.toPrecision(5)));
}

/** The explanation of a score as nested lists; `depth` stops a runaway tree. */
function labSearchTree(node, depth) {
  const children = depth < 40 ? node.children || [] : [];
  return el("li", {}, el("span", { class: "sl-why-text" }, node.text),
    children.length ? el("ul", {}, children.map((child) => labSearchTree(child, depth + 1))) : null);
}

// ---------------------------------------------------------------- reading the options

/**
 * Reads a whole number from a text input. Resolves with `{ value }` (undefined when blank) or
 * `{ problem }` with the words to show.
 */
function labSearchWhole(id, label, max) {
  const input = $(id);
  const range = max > 1e9 ? `${label} must be a whole number, 0 or more.` : `${label} must be a whole number from 0 to ${fmt.int(max)}.`;
  const text = input.value.trim();
  if (input.validity.badInput) return { problem: range };
  if (text === "") return { value: undefined };
  if (!/^\d{1,15}$/.test(text) || Number(text) > max) return { problem: range };
  return { value: Number(text) };
}

/** The keys typed in the "only these documents" box: split at commas and line breaks. */
function labSearchKeys(text) {
  return text.split(/[,\n]/).map((key) => key.trim()).filter(Boolean);
}

/**
 * Turns the form into the request body. Resolves with `{ body, limit, offset }`, or `{ problem, focus }`
 * (the words to show and the id of the control at fault) and then nothing is sent.
 */
function labSearchBody() {
  if (!lab.index) return { problem: "Choose an index first.", focus: "dataset-pick" };
  const body = { ...labTarget(), query: $("lab-search-query").value };
  const limit = labSearchWhole("lab-search-limit", "The limit", LAB_SEARCH_MAX_LIMIT);
  if (limit.problem) return { problem: limit.problem, focus: "lab-search-limit" };
  const byToken = $("lab-search-by-token").checked;
  const offset = byToken ? {} : labSearchWhole("lab-search-offset", "The offset", Number.MAX_SAFE_INTEGER);
  if (offset.problem) return { problem: offset.problem, focus: "lab-search-offset" };
  const slop = labSearchWhole("lab-search-slop", "The slop", LAB_SEARCH_MAX_SLOP);
  if (slop.problem) return { problem: slop.problem, focus: "lab-search-slop" };
  const timeout = labSearchWhole("lab-search-timeout", "The time limit", Number.MAX_SAFE_INTEGER);
  if (timeout.problem) return { problem: timeout.problem, focus: "lab-search-timeout" };
  if (limit.value !== undefined) body.limit = limit.value;
  if (offset.value) body.offset = offset.value;
  if (byToken) body.with_page_token = true;
  const field = $("lab-search-sort").value;
  if (field) body.sort_by = { field, order: $("lab-search-order").value };
  const keysOnly = $("lab-search-keys-only").checked;
  if (keysOnly) body.no_content = true;
  else {
    const fields = [...labSearch.returns].filter(([, row]) => row.on).map(([name, row]) => {
      const alias = row.alias.trim();
      return alias ? { name, alias } : { name };
    });
    if (fields.length) body.return_fields = fields;
  }
  if ($("lab-search-scores").checked) body.with_scores = true;
  if ($("lab-search-explain").checked) body.explain_score = true;
  if ($("lab-search-sort-keys").checked) body.with_sort_keys = true;
  if (labSearch.inFields.size) body.in_fields = [...labSearch.inFields];
  const keys = labSearchKeys($("lab-search-in-keys").value);
  if (keys.length) body.in_keys = keys;
  if (slop.value !== undefined) body.slop = slop.value;
  if ($("lab-search-in-order").checked) body.in_order = true;
  if (timeout.value !== undefined) body.timeout_ms = timeout.value;
  for (const extra of labSearchExtras) {
    const bad = extra.apply ? extra.apply(body) : null;
    if (bad && bad.problem) return bad;
  }
  return { body, limit: limit.value === undefined ? LAB_SEARCH_DEFAULT_LIMIT : limit.value, offset: offset.value || 0 };
}

/** Shows a problem of the form and goes to the control with the id `focus`, in its group; without a text, clears it. */
function labSearchShowProblem(text, focus) {
  const box = $("lab-search-problem");
  box.textContent = text || "";
  box.hidden = !text;
  const ids = ["lab-search-limit", "lab-search-offset", "lab-search-slop", "lab-search-timeout", ...labSearchExtras.flatMap((extra) => extra.numeric || [])];
  for (const id of ids) $(id).setAttribute("aria-invalid", String(id === focus));
  if (!text || !focus) return;
  const group = $(focus).closest("details");
  if (group) group.open = true;
  $(focus).focus();
}

/** Keeps the "Request JSON" text and the small summaries of the option groups up to date. */
function labSearchSync() {
  const built = labSearchBody();
  $("lab-search-json").textContent = built.body
    ? JSON.stringify(built.body, null, 2)
    : `Nothing to send yet: ${built.problem}`;
  const keysOnly = $("lab-search-keys-only").checked;
  $("lab-search-returns").disabled = keysOnly;
  const chosen = [...labSearch.returns.values()].filter((row) => row.on).length;
  $("lab-search-sum-returns").textContent = keysOnly ? "keys only" : chosen ? `${chosen} chosen` : "all fields";
  const keys = labSearchKeys($("lab-search-in-keys").value).length;
  const where = [];
  if (labSearch.inFields.size) where.push(`${labSearch.inFields.size} text field${labSearch.inFields.size === 1 ? "" : "s"}`);
  if (keys) where.push(`${keys} key${keys === 1 ? "" : "s"}`);
  $("lab-search-sum-where").textContent = where.length ? where.join(", ") : "everywhere";
  const words = [];
  if ($("lab-search-slop").value.trim() !== "") words.push(`slop ${$("lab-search-slop").value.trim()}`);
  if ($("lab-search-in-order").checked) words.push("in order");
  $("lab-search-sum-words").textContent = words.length ? words.join(", ") : "default";
  $("lab-search-offset").disabled = $("lab-search-by-token").checked;
  $("lab-search-order").disabled = !$("lab-search-sort").value;
  const go = $("lab-search-go");
  go.disabled = !lab.index;
  go.setAttribute("aria-busy", String(labSearch.busy));
  go.textContent = labSearch.busy ? "Searching…" : "Search";
  $("lab-search-results").setAttribute("aria-busy", String(labSearch.busy));
  for (const extra of labSearchExtras) if (extra.sync) extra.sync();
}

// ---------------------------------------------------------------- the fields of the index

/** Draws the examples that fit the fields of the index; the same ones stay, with the focus. */
function labSearchRenderCheats() {
  const cheats = labSearchCheats(labSearch.def ? labSearch.def.fields : null);
  const key = JSON.stringify(cheats);
  if (key === labSearch.cheats) return;
  labSearch.cheats = key;
  $("lab-search-cheats").replaceChildren(el("span", { class: "sl-cheats-title" }, "Try"),
    ...cheats.map((cheat) => el("button", {
      type: "button", class: "sl-cheat", "data-example": cheat.example, title: `Run ${cheat.example}`,
      onclick: () => labSearchTry(cheat.example),
    }, el("span", {}, cheat.label), el("code", {}, cheat.example))));
}

/** Fills the examples, the sort list and the two field lists from the definition of the chosen index. */
function labSearchRenderFields() {
  labSearchRenderCheats();
  const def = labSearch.def;
  const fields = def ? def.fields : [];
  // A query, a sort and a text field to look in go by the query name; a returned field also by that of the hash field.
  const named = labQueryFields(fields);
  const sortable = labByName(named.filter((field) => field.sortable));
  const sort = $("lab-search-sort");
  sort.replaceChildren(el("option", { value: "" }, "Best match"),
    ...sortable.map((field) => el("option", { value: field.name }, field.name)));
  sort.value = sortable.some((field) => field.name === labSearch.sort) ? labSearch.sort : "";
  labSearch.sort = sort.value;
  sort.disabled = sortable.length === 0;
  $("lab-search-sort-note").textContent = !lab.index ? "" : labSearch.defFailed ? "The fields of this index could not be read."
    : !def ? "Reading the fields of the index…"
      : sortable.length === 0 ? `${datasetAuto() ? "No field of this dataset" : "No field of this index"} is sortable. Mark a field sortable when you create the index.` : "";

  if (def) {
    // A field that is gone from the definition is no longer ticked.
    for (const name of [...labSearch.returns.keys()]) if (!fields.some((field) => field.name === name)) labSearch.returns.delete(name);
    for (const name of [...labSearch.inFields]) if (!named.some((field) => field.name === name && field.type === "text")) labSearch.inFields.delete(name);
  }
  const nothing = (what) => (!lab.index ? "Choose an index first." : def ? what : labSearch.defFailed ? "The fields of this index could not be read." : "Reading the fields…");
  const rows = labByName(fields).map((field) => {
    const row = labSearch.returns.get(field.name) || { on: false, alias: "" };
    labSearch.returns.set(field.name, row);
    const alias = el("input", {
      type: "text", class: "sl-alias", placeholder: "show as…", value: row.alias, autocomplete: "off", spellcheck: "false",
      "aria-label": `Show ${field.name} under another name`, disabled: !row.on,
    });
    alias.addEventListener("input", () => { row.alias = alias.value; });
    const box = el("input", { type: "checkbox", "data-return": field.name, checked: row.on });
    box.addEventListener("change", () => { row.on = box.checked; alias.disabled = !box.checked; });
    return el("div", { class: "sl-ret-row" },
      el("label", { class: "sl-ret-name" }, box, el("span", { class: "sl-ret-text" }, field.name),
        el("span", { class: `tag sl-type sl-type-${field.type}` }, field.type)),
      alias);
  });
  $("lab-search-returns-list").replaceChildren(...(rows.length ? rows
    : [el("p", { class: "muted sl-none" }, nothing(`${labThis()} has no fields.`))]));

  const texts = labByName(named.filter((field) => field.type === "text"));
  const chips = texts.map((field) => {
    const box = el("input", { type: "checkbox", "data-in-field": field.name, checked: labSearch.inFields.has(field.name) });
    box.addEventListener("change", () => { if (box.checked) labSearch.inFields.add(field.name); else labSearch.inFields.delete(field.name); });
    return el("label", { class: "sl-toggle" }, box, field.name);
  });
  $("lab-search-in-fields").replaceChildren(...(chips.length ? chips
    : [el("span", { class: "muted sl-none" }, nothing(`${labThis()} has no text fields.`))]));
  for (const extra of labSearchExtras) if (extra.fields) extra.fields(def);
  labSearchSync();
}

/** The definition of the chosen index was read again: builds the field lists from it. */
function labSearchDefinition() {
  ({ def: labSearch.def, failed: labSearch.defFailed } = labTargetDefinition());
  labSearchRenderFields();
  // The index that a search found empty has documents now.
  if (labSearch.def && labSearch.def.num_docs > 0 && $("lab-search-results").querySelector('[data-state="empty-index"]')) {
    labSearch.last = null;
    labSearchShowState(labSearchReady());
  }
}

// ---------------------------------------------------------------- the answer

/** A button that opens the Datasets page; the focus goes on to the tab of that page, as this button is hidden then. */
function labSearchOpenIndexes() {
  const open = () => { showTab("datasets"); $("tab-datasets").focus(); };
  return el("button", { type: "button", class: "btn small", "data-go": "indexes", onclick: open }, "Open Datasets");
}

/** What the results area shows before a search, and after the index changes. */
function labSearchReady() {
  if (!lab.index) {
    return labSearchState("no-index", "No index chosen",
      "Pick an index at the top of the page, or create one on the Datasets page.", labSearchOpenIndexes());
  }
  return labSearchState("ready", "Ready when you are",
    "Type a query and press Search, or pick one of the examples above. * finds every document.");
}

function labSearchShowState(node) {
  $("lab-search-results").replaceChildren(node);
}

/** The table of one page of documents. */
function labSearchTable(answer, offset) {
  const docs = answer.documents;
  const scored = docs.some((doc) => doc.score !== null && doc.score !== undefined);
  const sorted = docs.some((doc) => doc.sort_key !== null && doc.sort_key !== undefined);
  const explained = docs.some((doc) => doc.explanation);
  const names = [];
  for (const doc of docs) for (const field of doc.fields) if (!names.includes(field.name)) names.push(field.name);
  const columns = 2 + (scored ? 1 : 0) + (sorted ? 1 : 0) + names.length;
  const head = el("tr", {}, el("th", { scope: "col", class: "num" }, "#"), el("th", { scope: "col" }, "Key"),
    scored ? el("th", { scope: "col", class: "num" }, "Score") : null,
    sorted ? el("th", { scope: "col", "data-sort-key": "" }, "Sort value") : null,
    names.map((name) => el("th", { scope: "col", "data-field": name }, name)));
  const rows = docs.flatMap((doc, i) => {
    const why = doc.explanation
      ? el("tr", { class: "sl-why-row", hidden: true }, el("td", { colspan: String(columns) }, el("ul", { class: "sl-tree" }, labSearchTree(doc.explanation, 0))))
      : null;
    const score = el("td", { class: "num sl-score" }, labSearchScore(doc.score));
    if (why) {
      const button = el("button", { type: "button", class: "sl-more", "aria-expanded": "false", "aria-label": `Why ${doc.key} scored so` }, "why");
      button.addEventListener("click", () => {
        const open = why.hidden;
        why.hidden = !open;
        button.setAttribute("aria-expanded", String(open));
      });
      score.append(" ", button);
    }
    const row = el("tr", { "data-key": doc.key },
      el("td", { class: "num sl-pos" }, fmt.int(offset + i + 1)),
      el("td", {}, el("button", { type: "button", class: "sl-key", "data-open-record": doc.key, onclick: (event) => openRecord(doc.key, event.currentTarget, answer.index) }, doc.key)),
      scored ? score : null,
      sorted ? el("td", { "data-sort-key": "" }, doc.sort_key === null ? el("span", { class: "muted" }, "–") : labSearchValue(String(doc.sort_key))) : null,
      names.map((name) => {
        const values = doc.fields.filter((field) => field.name === name).map((field) => labSearch.value(field.value));
        return el("td", { "data-field": name }, values.length ? values : el("span", { class: "muted" }, "–"));
      }));
    return why ? [row, why] : [row];
  });
  return el("div", { class: "table-wrap sl-result-table" },
    el("table", { id: "lab-search-table" }, el("thead", {}, head), el("tbody", {}, rows)));
}

/** The pager under a table; Next and Previous follow the page on screen. */
function labSearchPager(offset, count, total, limit) {
  const prev = el("button", { type: "button", class: "btn small", id: "lab-search-prev", onclick: () => labSearchPage(-1) }, "‹ Previous");
  const next = el("button", { type: "button", class: "btn small", id: "lab-search-next", onclick: () => labSearchPage(1) }, "Next ›");
  prev.disabled = offset === 0;
  next.disabled = limit === 0 || count === 0 || offset + count >= total;
  const text = count > 0 ? `Rows ${fmt.int(offset + 1)}–${fmt.int(offset + count)} of ${fmt.int(total)}` : `No rows of ${fmt.int(total)}`;
  return el("div", { class: "pager sl-pager" }, prev, el("span", { class: "muted", id: "lab-search-page-text" }, text), next);
}

/** The pager of paging by token: there is only a next page, until no token comes back. */
function labSearchTokenPager(offset, count) {
  const next = el("button", { type: "button", class: "btn small", id: "lab-search-token-next", onclick: labSearchNextPage }, "Next page ›");
  next.disabled = !labSearch.next;
  const seen = offset + count;
  const text = `${fmt.int(seen)} ${seen === 1 ? "row" : "rows"} seen${labSearch.next ? "" : ", nothing follows"}`;
  return el("div", { class: "pager sl-pager" }, labSearchRestart(), el("span", { class: "muted", id: "lab-search-page-text" }, text), next);
}

/** The button that goes back to the first page of paging by token. */
function labSearchRestart() {
  const start = () => { if (!labSearch.busy) { labSearch.refocus = "next"; labSearchRun(); } };
  return el("button", { type: "button", class: "btn small", id: "lab-search-restart", onclick: start }, "Start again");
}

/** The card of an answer: the numbers, then the table or the reason there is no table. */
function labSearchCard(answer, sent, inner) {
  const count = answer.documents.length;
  return el("section", { class: "card sl-result", id: "lab-search-card" },
    el("div", { class: "sl-result-head" },
      el("h3", { class: "card-title" }, "Results"),
      el("div", { class: "result-meta sl-meta" },
        el("span", { class: "chip chip-ok", id: "lab-search-total" }, `${fmt.int(answer.total)} ${answer.total === 1 ? "match" : "matches"}`),
        count ? el("span", { class: "chip", id: "lab-search-showing" }, `showing ${fmt.int(sent.offset + 1)}–${fmt.int(sent.offset + count)}`) : null,
        el("span", { class: "chip", id: "lab-search-elapsed" }, `${fmt.int(answer.elapsed_ms)} ms`),
        labAnsweredBy(labSearch.sent, answer.index))),
    inner,
    // With nothing to page through (no documents, first page) the pager would only repeat the empty state.
    count > 0 || sent.offset > 0 ? el("div", { class: "sl-pager-host" }, sent.byToken ? labSearchTokenPager(sent.offset, count) : labSearchPager(sent.offset, count, answer.total, sent.limit)) : null);
}

/** Shows an answer; for no documents it says why (no match, an empty index, a page past the end). */
async function labSearchShowAnswer(answer, sent, mine) {
  labSearch.last = { offset: sent.offset, limit: sent.limit, total: answer.total, count: answer.documents.length, keys: answer.documents.map((doc) => doc.key) };
  if (answer.documents.length > 0) {
    labSearchShowState(labSearchCard(answer, sent, labSearchTable(answer, sent.offset)));
    return;
  }
  let inner;
  if (answer.total > 0 && sent.limit === 0) {
    inner = labSearchState("count-only", "Only the count was asked for",
      "The limit is 0, so no documents come back. Raise the limit to see them.");
  } else if (sent.byToken && sent.offset > 0) {
    // A full page always has a token, so the page after a full last one is empty.
    inner = labSearchState("all-seen", "No more matches", "The page before was the last one.");
  } else if (answer.total > 0) {
    inner = labSearchState("past-end", "Nothing at this offset",
      `The query has ${fmt.int(answer.total)} ${answer.total === 1 ? "match" : "matches"}, and the offset ${fmt.int(sent.offset)} is past the last one.`,
      el("button", { type: "button", class: "btn small", id: "lab-search-first", onclick: () => { $("lab-search-offset").value = "0"; labSearch.autoOffset = false; labSearchRun(); } }, "Back to the first page"));
  } else {
    // A fresh read tells an index with no documents from a query that matches none.
    let docs = null;
    try { docs = (await labReadDefinition(answer.index || lab.index)).num_docs; } catch (_) { docs = null; }
    if (mine !== labSearch.seq) return;
    if (docs === 0) {
      inner = labSearchState("empty-index", "This index holds no documents yet",
        "Add sample rows with its fields on the Datasets page, or write hashes whose key starts with one of the index's prefixes.", sampleOpenButton());
    } else {
      const { query, text, field_filters: filters } = labSearch.sent;
      const blank = query.trim() === "" && !text && !filters;
      inner = labSearchState("no-match", "No document matches",
        blank ? "The query is empty, and an empty query matches nothing. Try * for every document."
          : text || filters ? "Nothing in this index fits the query, the words and the filters together. Try * as the query, or fewer of them."
            : "Nothing in this index fits that query. Check the spelling, or try one of the examples.");
    }
  }
  labSearchShowState(labSearchCard(answer, sent, inner));
}

// ---------------------------------------------------------------- running

/** Runs a search with the form as it is. Does nothing while one is already in flight. */
async function labSearchRun() {
  if (labSearch.busy) return;
  const built = labSearchBody();
  labSearchShowProblem(built.problem, built.focus);
  if (built.problem) { labSearch.refocus = ""; return; }
  await labSearchSend(built);
}

/** Sends a search (`{ body, limit, offset }`) and shows its answer; that of a search still in flight is dropped. */
async function labSearchSend(built) {
  const mine = ++labSearch.seq;
  const { with_page_token: byToken = false, after = "" } = built.body;
  labSearch.busy = true;
  // The place is that of this request: when it runs a page again, `next` holds the token after that page.
  labSearch.next = after ? { token: after, seen: built.offset } : null;
  labSearch.sent = built.body;
  labSearch.built = built;
  labSearchSync();
  try {
    const answer = await api("POST", "/api/lab/search", built.body);
    if (mine !== labSearch.seq) return; // another index was chosen meanwhile
    labClearError("search");
    // A page of 0 rows has no token: the one before it still says where to go on.
    const token = answer.page_token || (built.limit === 0 ? after : "");
    labSearch.next = token ? { token, seen: built.offset + answer.documents.length } : null;
    await labSearchShowAnswer(answer, { offset: built.offset, limit: built.limit, byToken }, mine);
    if (mine === labSearch.seq) labSearchRefocus();
  } catch (error) {
    if (mine !== labSearch.seq) return;
    labShowError("search", error.message);
    labSearch.last = null;
    const late = labPastLimit(error);
    labSearchShowState(labSearchState("failed", late ? "The search was stopped at its time limit" : "The search did not run",
      `${labCurBox(error, "the red box above")}. Your options are kept: ${late ? "raise or clear the time limit" : "fix the query"} and search again.`,
      // The place is kept too: a server that was away for a moment answers the same page later.
      after ? el("div", { class: "pager" }, labSearchRestart(),
        el("button", { type: "button", class: "btn small", id: "lab-search-token-next", onclick: labSearchNextPage }, "Try this page again")) : null));
  } finally {
    labSearch.refocus = "";
    if (mine === labSearch.seq) { labSearch.busy = false; labSearchSync(); }
  }
}

/** After paging, the focus goes to the pager of the new page (the old buttons are gone). */
function labSearchRefocus() {
  const want = labSearch.refocus;
  labSearch.refocus = "";
  if (!want) return;
  const order = want === "next" ? ["lab-search-next", "lab-search-token-next", "lab-search-prev", "lab-search-restart"] : ["lab-search-prev", "lab-search-next"];
  const target = order.map((id) => $(id)).find((button) => button && !button.disabled);
  if (target) target.focus();
}

/**
 * What decides which documents a search finds, and in which order. The offset counts rows of that, and a
 * page token belongs to it, so they say nothing about a search that differs in one of these. Asking for
 * tokens is one of them: without a sort it can change the order.
 */
function labSearchRows({ query, sort_by, in_fields, in_keys, slop, in_order, filters, field_filters, text, should, params, dialect, verbatim, with_page_token }) {
  return JSON.stringify([query, sort_by, in_fields, in_keys, slop, in_order, filters, field_filters, text, should, params, dialect, verbatim, with_page_token]);
}

/** Whether the form asks for other rows than the last search did. */
function labSearchOther() {
  const { body } = labSearchBody();
  return Boolean(body && labSearch.sent) && labSearchRows(body) !== labSearchRows(labSearch.sent);
}

/**
 * Moves one page (`dir` is 1 or -1) from the answer on screen and runs the search. When the form asks for
 * other rows by now, that is a new search, and it starts from the first page.
 */
function labSearchPage(dir) {
  const last = labSearch.last;
  if (labSearch.busy || !last || last.limit === 0) return;
  const offset = Math.max(0, last.offset + dir * last.limit);
  const box = $("lab-search-offset");
  box.value = String(offset);
  if (labSearchOther()) box.value = "";
  labSearch.autoOffset = true;
  labSearch.refocus = dir > 0 ? "next" : "prev";
  labSearchRun();
}

/**
 * Asks for the page after the token. When the form asks for other rows by now, that is a new search, and it
 * starts from the first page; the limit and what is shown of a document may change on the way.
 */
function labSearchNextPage() {
  const { next, busy } = labSearch;
  if (busy || !next) return;
  labSearch.refocus = "next";
  const built = labSearchBody();
  if (built.problem || labSearchOther()) {
    labSearchRun();
    return;
  }
  labSearchShowProblem("", "");
  labSearchSend({ ...built, body: { ...built.body, after: next.token }, offset: next.seen });
}

/** Puts a cheat-sheet example in the box and runs it from the first page. */
function labSearchTry(example) {
  if (labSearch.busy) return; // the box keeps the query that is running
  const query = $("lab-search-query");
  query.value = example;
  $("lab-search-offset").value = "";
  labSearch.autoOffset = false;
  labSearchSync();
  if (lab.index) labSearchRun();
  else labSearchShowProblem("Choose an index first.", "dataset-pick");
}

/** The form changed: refresh the summaries, and start from the first page when it asks for other rows. */
function labSearchChanged(event) {
  const target = event.target;
  if (target.id === "lab-search-offset") labSearch.autoOffset = false;
  if (labSearch.autoOffset && labSearchOther()) {
    // The offset was set by paging: a new search starts again from the top.
    $("lab-search-offset").value = "";
    labSearch.autoOffset = false;
  }
  if (!$("lab-search-problem").hidden) labSearchShowProblem("", "");
  labSearchSync();
}

/** Another index was chosen: drop what belongs to the old one and any answer still on its way. */
function labSearchIndexChanged() {
  labSearch.seq += 1;
  labSearch.busy = false;
  labSearch.last = null;
  labSearch.next = null;
  labSearch.sort = "";
  labSearch.def = null;
  labSearch.defFailed = false;
  labSearch.returns = new Map();
  labSearch.inFields = new Set();
  $("lab-search-in-keys").value = "";
  // An offset that paging set counts rows of the old index; one that was typed is the owner's.
  if (labSearch.autoOffset) $("lab-search-offset").value = "";
  labSearch.autoOffset = false;
  for (const extra of labSearchExtras) if (extra.reset) extra.reset();
  labClearError("search");
  labSearchShowProblem("", "");
  labSearchShowState(labSearchReady());
  labSearchRenderFields();
}

// ---------------------------------------------------------------- the section

function labSearchToggle(id, text, hint) {
  return el("label", { class: "sl-toggle", title: hint }, el("input", { type: "checkbox", id }), text);
}

function labSearchGroup(title, summaryId, ...children) {
  return el("details", { class: "sl-adv" },
    el("summary", {}, el("span", {}, title), el("span", { class: "tag", id: summaryId })),
    el("div", { class: "sl-adv-body" }, children));
}

function labSearchInit(container) {
  const query = el("textarea", {
    id: "lab-search-query", rows: "3", spellcheck: "false", autocomplete: "off", autocapitalize: "off",
    placeholder: "search index", "aria-describedby": "lab-search-run-hint",
  });
  query.value = "*";
  query.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.ctrlKey || event.metaKey) && !event.isComposing) {
      event.preventDefault();
      if (lab.index) labSearchRun();
      else labSearchShowProblem("Choose an index first.", "dataset-pick");
    }
  });

  const cheats = el("div", { class: "sl-cheats", id: "lab-search-cheats", role: "group", "aria-label": "Query examples" });

  const queryCard = el("section", { class: "card sl-query-card" },
    el("label", { class: "sl-q-label", for: "lab-search-query" }, "Query"),
    query,
    el("div", { id: "lab-search-typed" }),
    el("div", { class: "error", id: "lab-search-problem", role: "alert", hidden: true }),
    el("div", { class: "sl-q-foot" },
      cheats,
      el("div", { class: "sl-run" },
        el("span", { class: "hint", id: "lab-search-run-hint" }, el("kbd", {}, "Ctrl"), " + ", el("kbd", {}, "Enter"), " runs it"),
        el("button", { type: "submit", class: "btn primary big", id: "lab-search-go" }, "Search"))));

  const paging = (id, token, text, hint) => el("label", { class: "sl-toggle", title: hint },
    el("input", { type: "radio", name: "lab-search-paging", id, checked: !token }), text);
  const options = el("aside", { class: "card sl-opts", "aria-label": "Search options" },
    el("h3", { class: "card-title" }, "Options"),
    el("section", { class: "sl-opt" },
      el("h4", {}, "Page"),
      el("div", { class: "sl-toggles", id: "lab-search-paging", role: "radiogroup", "aria-label": "Paging" },
        paging("lab-search-by-offset", false, "By offset", "Go to any page, by the number of rows to skip"),
        paging("lab-search-by-token", true, "By token", "Go from page to page through all matches; writes between the pages do not shift them")),
      el("div", { class: "sl-pair" },
        el("label", {}, "How many (limit)", el("input", { type: "number", id: "lab-search-limit", placeholder: "10", min: "0", max: String(LAB_SEARCH_MAX_LIMIT), step: "1", inputmode: "numeric" })),
        el("label", {}, "Skip (offset)", el("input", { type: "number", id: "lab-search-offset", placeholder: "0", min: "0", step: "1", inputmode: "numeric" }))),
      el("span", { class: "hint sl-note" }, `Up to ${fmt.int(LAB_SEARCH_MAX_LIMIT)} documents. Blank means 10. 0 returns only the count.`)),
    el("section", { class: "sl-opt" },
      el("h4", {}, "Sort"),
      el("div", { class: "sl-pair" },
        el("label", {}, "By", el("select", { id: "lab-search-sort", onchange: (event) => { labSearch.sort = event.target.value; } })),
        el("label", {}, "Order", el("select", { id: "lab-search-order" }, el("option", { value: "asc" }, "lowest first"), el("option", { value: "desc" }, "highest first")))),
      el("span", { class: "hint sl-note", id: "lab-search-sort-note" })),
    el("section", { class: "sl-opt" },
      el("h4", {}, "Show"),
      el("div", { class: "sl-toggles" },
        labSearchToggle("lab-search-keys-only", "Keys only", "Return the keys and no fields"),
        labSearchToggle("lab-search-scores", "Scores", "Give each document its score"),
        labSearchToggle("lab-search-explain", "Explain scores", "Say how each score was made"),
        labSearchToggle("lab-search-sort-keys", "Sort values", "Give each document the value it was sorted by")),
      el("span", { class: "hint sl-note" }, "Sort values shows what each document was sorted by; choose a sort field first.")),
    el("section", { class: "sl-opt" },
      el("h4", {}, "Time limit"),
      el("label", {}, "Milliseconds", el("input", { type: "number", id: "lab-search-timeout", placeholder: "none", min: "0", step: "1", inputmode: "numeric" })),
      el("span", { class: "hint sl-note" }, "The server stops a search that takes longer and answers with an error. Blank means no limit.")),
    labSearchGroup("Fields to return", "lab-search-sum-returns",
      el("fieldset", { class: "sl-fieldset", id: "lab-search-returns" },
        el("legend", { class: "hint" }, "Tick the fields to get back. None ticked returns every field. A name after a tick shows the field under that name."),
        el("div", { id: "lab-search-returns-list", class: "sl-ret" }))),
    labSearchGroup("Where to look", "lab-search-sum-where",
      el("h5", { class: "sl-sub" }, "Words in these text fields only"),
      el("div", { class: "sl-toggles", id: "lab-search-in-fields" }),
      el("label", { class: "sl-keys" }, "Only these documents (keys, one per line or separated by commas)",
        el("textarea", { id: "lab-search-in-keys", rows: "2", spellcheck: "false", placeholder: "doc:1, doc:2" }))),
    labSearchGroup("Word matching", "lab-search-sum-words",
      el("label", {}, "Slop (words allowed between)", el("input", { type: "number", id: "lab-search-slop", placeholder: "default", min: "0", step: "1", inputmode: "numeric" })),
      el("div", { class: "sl-toggles" }, labSearchToggle("lab-search-in-order", "In order", "The words must come in the order typed")),
      el("span", { class: "hint sl-note" }, "Not every query accepts these. When one does not, the server says so above the results.")),
    el("div", { id: "lab-search-extras" }));

  const form = el("form", { class: "sl-search-form", id: "lab-search-form", novalidate: true, onsubmit: (event) => { event.preventDefault(); labSearchRun(); } },
    queryCard,
    el("div", { class: "sl-search-grid" },
      options,
      el("div", { class: "sl-search-side" },
        el("div", { id: "lab-search-results", class: "sl-results", "aria-live": "polite" }),
        el("details", { class: "card json-details" }, el("summary", {}, "Request JSON"), el("pre", { id: "lab-search-json" })))));
  form.addEventListener("input", labSearchChanged);
  form.addEventListener("change", labSearchChanged);
  container.append(el("div", { class: "sl-search", id: "search-query" }, form));

  for (const extra of labSearchExtras) $(extra.place || "lab-search-extras").append(extra.build());
  labSearchShowState(labSearchReady());
  labSearchRenderFields();
  document.addEventListener("lab:index", labSearchIndexChanged);
  document.addEventListener("lab:definition", labSearchDefinition);
  document.addEventListener("dataset:auto", () => { labSearchIndexChanged(); labSearchDefinition(); });
  recordAnswers.push({
    shown: () => labSearch.last && { keys: labSearch.last.keys, all: labSearch.last.offset === 0 && labSearch.last.count === labSearch.last.total },
    again: () => labSearchSend(labSearch.built),
  });
  initSearchForm(container); // the other way to ask, and the switch
}

labSections.push({
  id: "search", page: "search", title: "Search", hint: "Ask the chosen index in the query language or with a form, and read the answer as a table.",
  init: labSearchInit, shown() {},
});
