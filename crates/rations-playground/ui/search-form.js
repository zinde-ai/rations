// The form of the Search page: a filter builder, sort keys, groups and paging over the fields of the chosen
// index, and the switch between the query language (lab-search.js) and this form. Talks to
// POST /api/data/query, with the index as the collection.
//
// The form needs a named index: with "Choose automatically" it says so and does not run.
//
// The page shows a field under its query name (the alias, else the hash field), but that route knows the
// fields of an index by their hash field, so the requests carry that one.
"use strict";

const SF_OPS = [
  ["eq", "equals"], ["one_of", "is one of"], ["range", "in range"],
  ["exists", "exists"], ["missing", "is missing"],
];

/**
 * What the form knows. `fields` are the indexed fields of the chosen index as its definition gives them, then
 * comes what the owner built. `lastBody` is the query of the answer on screen, for paging. `seq` numbers the
 * queries: the answer to any but the newest is dropped. `shown` tells what the answer on screen holds, for the
 * record panel (see record.js), or is null.
 */
const searchForm = {
  fields: [], filter: sfGroup("all_of"), sorts: [], reducers: [], groupBy: new Set(),
  lastBody: null, shown: null, seq: 0, busy: false,
};

function sfGroup(op) { return { type: "group", op, not: false, children: [] }; }
function sfCond(field) {
  return { type: "cond", field, op: "eq", value: "", values: "", min: "", max: "", minEx: false, maxEx: false, not: false };
}
const sfNames = () => searchForm.fields.map((f) => f.name);
const sfNumericNames = () => searchForm.fields.filter((f) => f.type === "numeric").map((f) => f.name);
const sfNumeric = (name) => sfNumericNames().includes(name);
/** The query name of a hash field; a field that is not in the index has only its own name. */
const sfLabel = (name) => searchForm.fields.find((f) => f.name === name)?.alias || name;

// ---------------------------------------------------------------- the index

/** Takes the fields of a definition; returns whether they differ from the ones before. */
function sfTakeFields(definition) {
  const fields = (definition?.fields || []).filter((f) => !f.no_index)
    .map(({ name, alias, type, separator }) => ({ name, alias, type, separator }));
  const changed = JSON.stringify(fields) !== JSON.stringify(searchForm.fields);
  searchForm.fields = fields;
  return changed;
}

/** Another index was chosen: its fields can be others, so the form starts again. */
function sfIndexChanged() {
  sfTakeFields(picked.definition);
  sfReset();
}

/** The definition was read again: what names a field that is gone leaves the form, the rest stays. */
function sfDefinition() {
  const definition = labIdx.details.get(lab.index);
  if (!definition || !sfTakeFields(definition)) return;
  const names = sfNames();
  const prune = (group) => {
    group.children = group.children.filter((child) => child.type === "group" || names.includes(child.field));
    for (const child of group.children) if (child.type === "group") prune(child);
  };
  prune(searchForm.filter);
  searchForm.sorts = searchForm.sorts.filter((sort) => names.includes(sort.field));
  searchForm.reducers = searchForm.reducers.filter((r) => r.kind === "count" || sfNumeric(r.field));
  for (const reducer of searchForm.reducers) if (!sfNumeric(reducer.field)) reducer.field = undefined;
  searchForm.groupBy = new Set([...searchForm.groupBy].filter((name) => names.includes(name)));
  sfRender();
}

// ---------------------------------------------------------------- the filter, the sort keys and the groups

/** A choice of fields: shows their query names, answers with the hash field. */
function sfFieldSelect(value, names, onchange, label) {
  const select = el("select", { "aria-label": label }, names.map((n) => el("option", { value: n }, sfLabel(n))));
  select.value = value;
  select.addEventListener("input", () => onchange(select.value));
  return select;
}

function sfRenderGroup(group, parent, isRoot) {
  const box = el("div", { class: "fgroup" });
  const head = el("div", { class: "fgroup-head" });
  const op = el("select", { "aria-label": "Combine with" },
    el("option", { value: "all_of" }, "Match ALL of"), el("option", { value: "any_of" }, "Match ANY of"));
  op.value = group.op;
  op.addEventListener("input", () => { group.op = op.value; sfSync(); });
  head.append(op);
  if (!isRoot) {
    head.append(sfNotToggle(group));
    head.append(el("button", { type: "button", class: "x", title: "Remove group", "aria-label": "Remove group", onclick: () => { parent.children.splice(parent.children.indexOf(group), 1); sfRenderFilter(); } }, "×"));
  }
  box.append(head);
  for (const child of group.children) {
    box.append(child.type === "group" ? sfRenderGroup(child, group, false) : sfRenderCond(child, group));
  }
  const none = searchForm.fields.length === 0;
  box.append(el("div", { class: "inline" },
    el("button", { type: "button", class: "btn small", "data-add": "cond", disabled: none, onclick: () => { group.children.push(sfCond(sfNames()[0])); sfRenderFilter(); } }, "+ condition"),
    el("button", { type: "button", class: "btn small", "data-add": "group", disabled: none, onclick: () => { group.children.push(sfGroup("any_of")); sfRenderFilter(); } }, "+ group")));
  return box;
}

function sfNotToggle(node) {
  return el("label", { class: "check not-toggle" },
    el("input", { type: "checkbox", checked: node.not, onchange: (e) => { node.not = e.target.checked; sfSync(); } }), "NOT");
}

function sfRenderCond(cond, parent) {
  const row = el("div", { class: "fcond" });
  row.append(sfNotToggle(cond));
  row.append(sfFieldSelect(cond.field, sfNames(), (v) => { cond.field = v; sfSync(); }, "Field"));
  const op = el("select", { "aria-label": "Operator" }, SF_OPS.map(([v, l]) => el("option", { value: v }, l)));
  op.value = cond.op;
  op.addEventListener("input", () => { cond.op = op.value; sfRenderFilter(); });
  row.append(op);
  const bind = (key, attrs) => {
    const input = el("input", { ...attrs, value: cond[key] });
    input.addEventListener("input", () => { cond[key] = input.value; sfSync(); });
    return input;
  };
  if (cond.op === "eq") row.append(bind("value", { type: "text", placeholder: "value", "aria-label": "Value" }));
  if (cond.op === "one_of") row.append(bind("values", { type: "text", placeholder: "a, b, c", "aria-label": "Values, comma separated" }));
  if (cond.op === "range") {
    const exclusive = (key) => el("label", { class: "check" }, el("input", { type: "checkbox", checked: cond[key], onchange: (e) => { cond[key] = e.target.checked; sfSync(); } }), "excl.");
    row.append(bind("min", { type: "number", step: "any", placeholder: "min", "aria-label": "Minimum" }), exclusive("minEx"));
    row.append(bind("max", { type: "number", step: "any", placeholder: "max", "aria-label": "Maximum" }), exclusive("maxEx"));
  }
  row.append(el("button", { type: "button", class: "x", title: "Remove condition", "aria-label": "Remove condition", onclick: () => { parent.children.splice(parent.children.indexOf(cond), 1); sfRenderFilter(); } }, "×"));
  return row;
}

function sfRenderFilter() {
  $("filter-root").replaceChildren(sfRenderGroup(searchForm.filter, null, true));
  sfSync();
}

function sfRender() {
  sfRenderFilter();
  $("sort-list").replaceChildren(...searchForm.sorts.map((s, i) => el("div", { class: "srow" },
    sfFieldSelect(s.field, sfNames(), (v) => { s.field = v; sfSync(); }, "Sort field"),
    (() => {
      const o = el("select", { "aria-label": "Sort order" }, el("option", { value: "asc" }, "asc"), el("option", { value: "desc" }, "desc"));
      o.value = s.order; o.addEventListener("input", () => { s.order = o.value; sfSync(); }); return o;
    })(),
    el("button", { type: "button", class: "x", "aria-label": "Remove sort key", onclick: () => { searchForm.sorts.splice(i, 1); sfRender(); } }, "×"))));

  $("group-fields").replaceChildren(...sfNames().map((n) => el("label", {},
    el("input", { type: "checkbox", value: n, checked: searchForm.groupBy.has(n), onchange: (e) => {
      if (e.target.checked) searchForm.groupBy.add(n); else searchForm.groupBy.delete(n);
      sfRenderGroupSort(); sfSync();
    } }), sfLabel(n))));

  // Without a numeric field there is nothing to add up.
  const kinds = sfNumericNames().length ? ["count", "sum", "min", "max", "avg"] : ["count"];
  $("reducer-list").replaceChildren(...searchForm.reducers.map((r, i) => {
    const kind = el("select", { "aria-label": "Reducer" }, kinds.map((k) => el("option", { value: k }, k)));
    kind.value = r.kind;
    kind.addEventListener("input", () => { r.kind = kind.value; r.field ??= sfNumericNames()[0]; sfRender(); });
    return el("div", { class: "srow" }, kind,
      r.kind === "count" ? null : sfFieldSelect(r.field, sfNumericNames(), (v) => { r.field = v; sfRenderGroupSort(); sfSync(); }, "Reducer field"),
      el("button", { type: "button", class: "x", "aria-label": "Remove reducer", onclick: () => { searchForm.reducers.splice(i, 1); sfRender(); } }, "×"));
  }));
  $("sort-add").disabled = searchForm.fields.length === 0;
  $("reducer-add").disabled = searchForm.fields.length === 0;
  sfRenderGroupSort();
  sfSync();
}

function sfRenderGroupSort() {
  const select = $("group-sort-by");
  const previous = select.value;
  const options = [el("option", { value: "" }, "(default order)")];
  for (const name of searchForm.groupBy) options.push(el("option", { value: `f:${name}` }, sfLabel(name)));
  searchForm.reducers.forEach((r, i) => options.push(el("option", { value: `r:${i}` }, `reducer ${i + 1}: ${r.kind}${r.kind === "count" ? "" : " " + sfLabel(r.field)}`)));
  select.replaceChildren(...options);
  if ([...select.options].some((o) => o.value === previous)) select.value = previous;
  $("group-sort-row").hidden = searchForm.groupBy.size === 0;
}

function sfFilterJson(node) {
  let out = null;
  if (node.type === "group") {
    const parts = node.children.map(sfFilterJson).filter(Boolean);
    if (!parts.length) return null;
    out = parts.length === 1 && node === searchForm.filter ? parts[0] : { [node.op]: parts };
  } else {
    const f = node.field;
    const tag = searchForm.fields.find((field) => field.name === f && field.type === "tag");
    const tagEquals = node.op === "eq" && Boolean(tag);
    if (node.op === "eq" && !tagEquals) {
      if (node.value === "") return null;
      out = { eq: { field: f, value: sfNumeric(f) && node.value.trim() !== "" && !Number.isNaN(Number(node.value)) ? Number(node.value) : node.value } };
    } else if (node.op === "one_of" || tagEquals) {
      const input = tagEquals ? node.value : node.values;
      const values = input.split((tagEquals && tag.separator) || ",").map((v) => v.trim()).filter((v) => v !== "");
      if (!values.length) return null;
      out = { one_of: { field: f, values: values.map((v) => (sfNumeric(f) && !Number.isNaN(Number(v)) ? Number(v) : v)) } };
    } else if (node.op === "range") {
      const range = { field: f };
      if (node.min !== "") range.min = { [node.minEx ? "exclusive" : "inclusive"]: Number(node.min) };
      if (node.max !== "") range.max = { [node.maxEx ? "exclusive" : "inclusive"]: Number(node.max) };
      if (!range.min && !range.max) return null;
      out = { range };
    } else {
      out = { [node.op]: f };
    }
  }
  return node.not ? { not: out } : out;
}

function sfBody() {
  const body = { collection: lab.index };
  const filter = sfFilterJson(searchForm.filter);
  if (filter) body.filter = filter;
  if (searchForm.sorts.length) body.sort = searchForm.sorts.map((s) => ({ field: s.field, order: s.order }));
  if (searchForm.groupBy.size) {
    body.group_by = sfNames().filter((n) => searchForm.groupBy.has(n));
    const reducers = searchForm.reducers.length ? searchForm.reducers : [{ kind: "count" }];
    body.reducers = reducers.map((r) => (r.kind === "count" ? { kind: "count" } : { kind: r.kind, field: r.field }));
    const by = $("group-sort-by").value;
    if (by) {
      const order = $("group-sort-order").value;
      body.group_sort = [by.startsWith("f:") ? { field: by.slice(2), order } : { reducer: Number(by.slice(2)), order }];
    }
  }
  const limit = $("q-limit").value;
  if (limit !== "") body.limit = Number(limit);
  const offset = Number($("q-offset").value) || 0;
  if (offset) body.offset = offset;
  const projection = $("q-projection").value;
  if (projection !== "all") body.projection = projection;
  if (HAS_CLUSTER) body.read_preference = $("q-read").value; // else the default, master: the one server there is
  return body;
}

function sfSync() {
  const auto = datasetAuto();
  $("sf-named").hidden = !auto;
  $("q-json").textContent = lab.index && !auto ? JSON.stringify(sfBody(), null, 2)
    : `Nothing to send yet: ${auto ? $("sf-named").textContent : "Choose an index first."}`;
  $("q-run").disabled = !lab.index || auto || searchForm.busy;
}

/** Empties the form and the answer; an answer still on its way is not shown. */
function sfReset() {
  searchForm.seq += 1;
  searchForm.busy = false;
  searchForm.lastBody = null;
  searchForm.shown = null;
  searchForm.filter = sfGroup("all_of");
  searchForm.sorts = [];
  searchForm.reducers = [];
  searchForm.groupBy = new Set();
  $("q-limit").value = 20;
  $("q-offset").value = 0;
  $("q-projection").value = "all";
  if (HAS_CLUSTER) $("q-read").value = "master";
  $("group-sort-by").value = "";
  $("group-sort-order").value = "asc";
  sfRender();
  $("result").hidden = true;
  $("result-empty").hidden = false;
  $("result-empty").replaceChildren(lab.index
    ? labSearchState("form-ready", "No results yet", "Press Run query. An empty form finds every document of the index.")
    : labSearchReady());
  $("q-error").hidden = true;
}

// ---------------------------------------------------------------- query result

async function sfRun(fixed) {
  if (!lab.index || (datasetAuto() && !fixed)) return;
  const body = fixed || sfBody();
  const mine = ++searchForm.seq;
  searchForm.lastBody = body;
  searchForm.busy = true;
  $("q-error").hidden = true;
  sfSync();
  try {
    const out = await api("POST", "/api/data/query", body);
    if (mine === searchForm.seq) sfRenderResult(out, body);
  } catch (error) {
    if (mine !== searchForm.seq) return; // a newer query, or another index
    searchForm.shown = null;
    $("result").hidden = true;
    $("result-empty").hidden = true;
    $("q-error").hidden = false;
    $("q-error").textContent = error.message;
  } finally {
    if (mine === searchForm.seq) { searchForm.busy = false; sfSync(); }
  }
}

/** Pages through the query that was last run, not through edits made to the form since. */
function sfPage(direction) {
  if (!searchForm.lastBody) return;
  const limit = searchForm.lastBody.limit || 20;
  const offset = Math.max(0, (searchForm.lastBody.offset || 0) + direction * limit);
  $("q-offset").value = offset;
  sfRun({ ...searchForm.lastBody, offset });
}

function sfRenderResult(out, body) {
  const grouped = Boolean(body.group_by);
  $("result").hidden = false;
  $("result-empty").hidden = true;
  const stat = (k, v, id) => el("span", { class: "stat", id }, k, el("b", {}, v));
  const readFrom = HAS_CLUSTER ? [stat("read from", body.read_preference === "replica_ok" ? "replica ok" : "master"),
    ...(out.generations || []).map((g) => el("span", { class: "tag", title: "Partition generation the server reported" }, `p${g.partition} gen ${g.generation}`))] : [];
  $("result-meta").replaceChildren(
    stat(grouped ? "groups" : "matches", fmt.int(out.total), "res-total"),
    stat("time taken", `${out.elapsed_ms} ms`, "res-time"),
    ...readFrom);

  const table = $("result-table");
  const offset = body.offset || 0;
  let shown = 0;
  if (grouped) {
    const cols = [...body.group_by.map(sfLabel), ...(body.reducers || []).map((r, i) => `${i + 1}. ${r.kind}${r.field ? " " + sfLabel(r.field) : ""}`)];
    table.replaceChildren(el("table", { id: "res-table" },
      el("thead", {}, el("tr", {}, cols.map((c) => el("th", {}, c)))),
      el("tbody", {}, out.groups.map((g) => el("tr", {},
        g.values.map((v) => el("td", {}, v === null ? el("i", { class: "muted" }, "(missing)") : v)),
        g.reduced.map((r) => el("td", { class: "num" }, sfReduced(r))))))));
    shown = out.groups.length;
  } else if (body.projection === "count_only") {
    table.replaceChildren(el("div", { class: "empty", style: "padding:10px" }, "Count only: no rows requested."));
  } else {
    // The fields of the index first, then what else the documents hold.
    const held = new Set(body.projection === "keys_only" ? [] : out.rows.flatMap((r) => Object.keys(r.fields)));
    const cols = [...new Set([...sfNames(), ...held])].filter((n) => held.has(n));
    table.replaceChildren(el("table", { id: "res-table" },
      el("thead", {}, el("tr", {}, el("th", {}, "key"), cols.map((c) => el("th", {}, sfLabel(c))))),
      el("tbody", {}, out.rows.map((r) => el("tr", {},
        el("td", {}, el("button", { type: "button", class: "key", "data-open-record": r.key, onclick: (event) => openRecord(r.key, event.currentTarget) }, r.key)),
        cols.map((c) => el("td", { class: sfNumeric(c) ? "num" : "" }, r.fields[c] ?? "")))))));
    shown = out.rows.length;
  }
  searchForm.shown = { keys: grouped ? [] : out.rows.map((r) => r.key), all: offset === 0 && shown === out.total };
  const limit = body.limit;
  $("page-text").textContent = shown
    ? `${grouped ? "groups" : "rows"} ${fmt.int(offset + 1)}–${fmt.int(offset + shown)} of ${fmt.int(out.total)}`
    : (out.total && body.projection !== "count_only" ? "no rows on this page" : "");
  $("page-prev").disabled = offset === 0;
  $("page-next").disabled = !limit || offset + shown >= out.total;
}

function sfReduced(r) {
  if (r.count !== undefined) return fmt.int(r.count);
  if (r.number !== undefined) return Number(r.number).toLocaleString("en-US", { maximumFractionDigits: 2 });
  return "–";
}

// ---------------------------------------------------------------- the switch and the form

/** Shows one of the two ways to ask; the other keeps its input, its answer and its error. */
function sfShowWay(form) {
  $("search-query").hidden = form;
  $("search-form").hidden = !form;
  labMuteError("search", form);
}

/** The switch between the two ways to ask. */
function sfSwitch() {
  const way = (id, form, text) => el("label", { class: "sl-toggle" },
    el("input", { type: "radio", name: "search-way", id, checked: !form, onchange: () => sfShowWay(form) }), text);
  return el("div", { class: "sl-toggles sf-switch", role: "radiogroup", "aria-label": "How to ask" },
    way("search-way-query", false, "Query language"), way("search-way-form", true, "Form"));
}

/** Builds the form, its result and "Request JSON". */
function sfBuild() {
  const part = (number, title, ...children) => el("section", { class: "q-section" },
    el("h3", {}, el("span", { class: "step-no" }, number), " ", title), children);
  const select = (attrs, options) => el("select", attrs, options.map(([value, text]) => el("option", { value }, text)));
  const add = (id, text, onclick) => el("button", { type: "button", class: "btn small", id, onclick }, text);
  const form = el("form", { id: "query-form", class: "card builder", onsubmit: (event) => { event.preventDefault(); $("q-offset").value = 0; sfRun(); } },
    part(1, "Filter",
      el("p", { class: "hint" }, "Which documents match. Leave it empty to match everything. On a text field, equals looks for one word."),
      el("div", { id: "filter-root" })),
    part(2, "Sort",
      el("div", { id: "sort-list" }),
      add("sort-add", "+ sort key", () => { searchForm.sorts.push({ field: sfNames()[0], order: "asc" }); sfRender(); })),
    part(3, "Group by (optional)",
      el("p", { class: "hint" }, "Tick fields to group the matches and add reducers to compute per group."),
      el("div", { id: "group-fields", class: "chips" }),
      el("div", { id: "reducer-list" }),
      add("reducer-add", "+ reducer", () => { searchForm.reducers.push({ kind: "count", field: sfNumericNames()[0] }); sfRender(); }),
      el("div", { id: "group-sort-row", class: "inline" },
        el("label", {}, "Sort groups by ", el("select", { id: "group-sort-by" })),
        select({ id: "group-sort-order", "aria-label": "Group sort order" }, [["asc", "asc"], ["desc", "desc"]]))),
    part(4, HAS_CLUSTER ? "Paging and reads" : "Paging",
      el("div", { class: "inline" },
        el("label", {}, "Limit ", el("input", { type: "number", id: "q-limit", min: "0" })),
        el("label", {}, "Offset ", el("input", { type: "number", id: "q-offset", min: "0" })),
        el("label", {}, "Rows ", select({ id: "q-projection" }, [["all", "all fields"], ["keys_only", "keys only"], ["count_only", "count only"]])),
        HAS_CLUSTER && el("label", {}, "Read from ", select({ id: "q-read" }, [["master", "master"], ["replica_ok", "replica ok"]])))),
    el("div", { class: "q-actions" },
      el("button", { class: "btn primary big", type: "submit", id: "q-run" }, "Run query"),
      el("button", { class: "btn", type: "button", id: "q-reset", onclick: sfReset }, "Reset")));
  return el("div", { class: "search-layout" }, form,
    el("div", { class: "results-col" },
      el("div", { id: "q-error", class: "error", role: "alert", hidden: true }),
      el("div", { id: "result-empty" }),
      el("section", { id: "result", class: "card result", hidden: true },
        el("h3", { class: "card-title" }, "Result"),
        el("div", { id: "result-meta", class: "result-meta" }),
        el("div", { id: "result-table", class: "table-wrap" }),
        el("div", { class: "pager" },
          el("button", { class: "btn small", id: "page-prev", type: "button", onclick: () => sfPage(-1) }, "‹ Previous"),
          el("span", { id: "page-text", class: "muted" }),
          el("button", { class: "btn small", id: "page-next", type: "button", onclick: () => sfPage(1) }, "Next ›"))),
      el("details", { class: "card json-details" }, el("summary", {}, "Request JSON"), el("pre", { id: "q-json" }))));
}

/** Adds the form to the Search page; `lab-search.js` calls it when it builds the page. */
function initSearchForm(container) {
  container.prepend(el("div", { class: "sf-head" }, sfSwitch(), recordOpener()));
  container.append(el("div", { id: "search-form", hidden: true },
    el("p", { class: "sl-ag-note warn", id: "sf-named", role: "status", hidden: true },
      "The form needs a named index. Choose one at the top of the page: “Choose automatically” works with the query language only."),
    sfBuild()));
  for (const id of ["q-limit", "q-offset", "q-projection", "q-read", "group-sort-by", "group-sort-order"].filter($)) {
    $(id).addEventListener("input", sfSync);
  }
  sfIndexChanged();
  document.addEventListener("lab:index", sfIndexChanged);
  document.addEventListener("lab:definition", sfDefinition);
  document.addEventListener("dataset:auto", sfSync);
  recordAnswers.push({ shown: () => searchForm.shown, again: () => sfRun(searchForm.lastBody) });
}
