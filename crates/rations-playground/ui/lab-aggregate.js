// The Aggregate page: a query, then a pipeline of step cards the owner adds,
// moves and removes, and after a run the rows each step made. Talks to POST /api/lab/aggregate.
// Registers itself in `labSections`. `lab-cursor.js` adds the mode that reads the rows in batches.
//
// Each step is one object in `labAgg.steps`, with a card that is built once and then only moved, so
// what was typed and the keyboard focus survive every change around it. A kind of step is an entry of
// LAB_AGG_KINDS: `build(step, init)` returns the editor and gives the step `read()` (the value for the
// request, or `{ problem, focus }`) and, when it depends on the steps around it, `sync(at)`.
//
// The route answers a traced run with the rows of every step, or with the first error and no rows at
// all. `labAggLocate` then finds the step to blame by running shorter pipelines, so the steps before
// it still show their rows. All text goes through `textContent` or text nodes, never `innerHTML`.
"use strict";

/** The most steps the route takes. */
const LAB_AGG_MAX_STEPS = 12;

/** How many rows are asked for after each step: the most the route gives. */
const LAB_AGG_ROW_LIMIT = 1000;

/** How many rows a table shows at first, and how many more each press of its button adds. */
const LAB_AGG_FIRST_ROWS = 10;
const LAB_AGG_MORE_ROWS = 50;

/** How many items of a list value are drawn before a "show all" button. */
const LAB_AGG_LIST_ITEMS = 12;

/** How many rows a sort step keeps when neither it nor a limit step says how many. */
const LAB_AGG_SORT_ROWS = 10;

/**
 * The engine's functions for a group: name, plain words, the start of the suggested name, and the
 * extra input it takes besides the field (`null` for COUNT, which takes no field either).
 */
const LAB_AGG_FUNCTIONS = [
  { name: "COUNT", label: "How many rows", short: "count", bare: true },
  { name: "SUM", label: "Sum", short: "sum" },
  { name: "AVG", label: "Average", short: "avg" },
  { name: "MIN", label: "Smallest number", short: "min" },
  { name: "MAX", label: "Largest number", short: "max" },
  { name: "STDDEV", label: "Standard deviation", short: "stddev" },
  { name: "TOLIST", label: "List of the different values", short: "list" },
  { name: "FIRST_VALUE", label: "First value", short: "first", extra: "by" },
  { name: "RANDOM_SAMPLE", label: "Random sample", short: "sample", extra: "size" },
  { name: "COUNT_DISTINCT", label: "How many different values", short: "distinct" },
  { name: "COUNT_DISTINCTISH", label: "How many different values, also exact", short: "distinct" },
  { name: "QUANTILE", label: "Quantile (0.5 is the median)", short: "quantile", extra: "quantile" },
];

/** `base`, or the first of `base_2`, `base_3`, ... that is not among the `taken` names. */
function labAggFreeName(base, taken) {
  let name = base;
  for (let n = 2; taken.includes(name); n += 1) name = `${base}_${n}`;
  return name;
}

/**
 * Example pipelines for an index with these fields; an example that needs a type of field the index lacks is
 * left out. `about` says what it shows. Grouping never splits a value, so the first one keeps the documents
 * with a single tag. An apply or filter step ends the rows at a document that lacks its field, so the examples
 * leave such documents out. A result never takes the name of a field its step reads: the server refuses that
 * in a group step, and an apply step would overwrite the field.
 */
function labAggExamples(fields) {
  const { text, tag, numbers: [number, other] } = labQueryExampleFields(fields);
  const examples = [];
  const count = (name) => labAggFreeName("documents", [name]);
  // Groups by one field: how many documents, and the average or the highest number of each group.
  const group = (name, short) => ["group_by", { fields: [name], reducers: [{ function: "COUNT", alias: count(name) },
    ...(number ? [{ function: short === "avg" ? "AVG" : "MAX", field: number.name, alias: labAggFreeName(`${short}_${number.name}`, [name]) }] : [])] }];
  const most = (name, max) => ["sort_by", { keys: [{ field: count(name), order: "desc" }], max }];
  if (tag && number) {
    examples.push({
      id: "tag-price", label: `Average ${number.name} by ${tag.name} (one-tag documents)`,
      about: `Counts the documents that have exactly one tag in ${tag.name}. A document with several tags is grouped under the whole list, not once under each tag, so the filter leaves those out.`,
      steps: [
        ["load", { fields: [{ name: tag.name }, { name: number.name }] }],
        ["filter", `exists(@${tag.name}) && !contains(@${tag.name}, ${JSON.stringify(tag.separator)})`],
        group(tag.name, "avg"),
        most(tag.name),
      ],
    });
  }
  if (tag) {
    examples.push({
      id: "tag-lists", label: `Most used lists of ${tag.name}`,
      about: `Groups by the whole list of ${tag.name} of a document and keeps the five lists used most.`,
      steps: [group(tag.name, "top"), most(tag.name, 5)],
    });
  }
  if (number) {
    const { name } = other || number;
    const whole = labAggFreeName(`whole_${name}`, [number.name]);
    examples.push({
      id: "stars", label: `Documents per whole ${name}`, query: `@${name}:[-inf +inf]`,
      about: `Rounds ${name} down to a whole number, then counts the documents of each. The query leaves out documents without ${name}.`,
      steps: [
        ["load", { fields: other ? [{ name }, { name: number.name }] : [{ name }] }],
        ["apply", { expression: `floor(@${name})`, alias: whole }],
        group(whole, "avg"),
        ["sort_by", { keys: [{ field: whole, order: "desc" }] }],
      ],
    });
  }
  if (text) {
    examples.push({
      id: "same-text", label: `Most common ${text.name}`,
      about: `Groups the documents with the same ${text.name} and keeps the five largest groups.`,
      steps: [group(text.name, "top"), most(text.name, 5)],
    });
  }
  return examples;
}

/**
 * What the placeholders and hints of the editors show, made of fields of the index: a field, an expression
 * with the name of its result, a condition, a guarded expression and functions. Null without a field to name.
 */
function labAggSample() {
  const { text, tag, numbers: [number, other] } = labQueryExampleFields(labAgg.fields);
  const word = text || tag;
  const upper = word && `upper(@${word.name})`;
  if (number) {
    const at = `@${number.name}`;
    return { name: number.name, apply: `${at} * 2`, alias: `double_${number.name}`, filter: `${at} > 100`, otherwise: "0", functions: [`floor(@${(other || number).name})`, ...(upper ? [upper] : [])] };
  }
  return word ? { name: word.name, apply: upper, alias: `upper_${word.name}`, filter: `@${word.name} != ""`, otherwise: '""', functions: [upper] } : null;
}

/**
 * What the section knows. `seq` numbers the answers wanted: an answer with an older number is dropped.
 * `sent` is the text of the request whose rows are on the cards ("" when there are none);
 * `examples` tells which example buttons are drawn, `example` is the form as the last example filled it, to tell whether the owner changed it since.
 * `inFields` are the text fields the query looks in (none means all), `options` what `labQueryOptions` gave.
 * `fields` is null until the definition of the index is read; `unread` says that reading it failed.
 */
const labAgg = { seq: 0, busy: false, fields: null, unread: false, nextId: 1, steps: [], sent: "", example: "", examples: "", inFields: new Set(), options: null };

// ---------------------------------------------------------------- small pieces

/** A field name as typed, without the blanks around it and without a leading @. */
function labAggName(text) {
  return text.trim().replace(/^@/, "");
}

/** The title of a kind of step, such as "Group". */
function labAggTitle(kind) {
  return LAB_AGG_KINDS[kind].title;
}

/** "1 row", "200 rows"; a cut answer says that there are more. */
function labAggRowsText(stage) {
  const count = stage.rows.length;
  if (stage.truncated) return `more than ${fmt.int(count)} rows`;
  return count === 1 ? "1 row" : `${fmt.int(count)} rows`;
}

/** Reads a whole number from an input: `{ value }` (undefined when blank) or `{ problem }`. */
function labAggWhole(input, label) {
  const text = input.value.trim();
  if (text === "" && !input.validity.badInput) return { value: undefined };
  if (!/^\d{1,15}$/.test(text)) return { problem: `${label} must be a whole number, 0 or more.`, focus: input };
  return { value: Number(text) };
}

/** A text input for a field name, with the names known at this step as suggestions; `labAggSync` puts a field in it as placeholder. */
function labAggFieldInput(step, attrs) {
  return el("input", { type: "text", list: `lab-agg-names-${step.id}`, autocomplete: "off", autocapitalize: "off", spellcheck: "false", "data-sample": attrs.placeholder ? undefined : "name", ...attrs });
}

/** A small button that removes a row of an editor. */
function labAggDrop(label, onclick) {
  return el("button", { type: "button", class: "x", "aria-label": label, title: label, onclick }, "×");
}

/**
 * Rows an editor repeats (fields, keys, calculations): `add(init)` appends one, `rows` lists them.
 * `build(init)` returns `{ node, first, ... }`; `first` gets the focus when the owner adds the row.
 * Removing a row moves the focus to the row that takes its place, or to the add button. `keep(test)` drops
 * the other rows without that. `changed` runs after the owner added or removed a row.
 */
function labAggRows(what, addText, build, changed = labAggSync) {
  const rows = [];
  const host = el("div", { class: "sl-ag-rows" });
  const button = el("button", { type: "button", class: "btn small", "data-add-row": what, onclick: () => { add().first.focus(); changed(); } }, addText);
  const add = (init) => {
    const row = build(init || {});
    row.drop = labAggDrop(`Remove this ${what}`, () => {
      const at = rows.indexOf(row);
      rows.splice(at, 1);
      row.node.remove();
      const next = rows[at] || rows[at - 1];
      (next ? next.drop : button).focus();
      changed();
    });
    row.node.append(row.drop);
    rows.push(row);
    host.append(row.node);
    return row;
  };
  const keep = (test) => {
    for (const row of rows.filter((one) => !test(one))) {
      rows.splice(rows.indexOf(row), 1);
      row.node.remove();
    }
  };
  return { rows, add, keep, node: el("div", { class: "sl-ag-list" }, host, button) };
}

// ---------------------------------------------------------------- what a step sees around it

/** The step numbers (from 0) of the part `at` is in: the steps between two group steps. */
function labAggPart(kinds, at) {
  let from = at;
  while (from > 0 && kinds[from - 1] !== "group_by") from -= 1;
  let to = at;
  while (to < kinds.length && kinds[to] !== "group_by") to += 1;
  return Array.from({ length: Math.max(0, to - from) }, (_, i) => from + i);
}

/** The most rows a sort step keeps, as `labAggWhole` reads its box: the one reading for all uses. */
function labAggMax(step) {
  return labAggWhole(step.max, "The most rows to keep");
}

/**
 * The step that decides how many rows a sorted or limited part keeps, as the engine reads it: the
 * last limit step, or sort step with a maximum, of the part. Undefined when no step says it.
 */
function labAggPageOwner(at) {
  const kinds = labAgg.steps.map((step) => step.kind);
  return labAggPart(kinds, at).filter((i) => {
    if (kinds[i] === "limit") return true;
    return kinds[i] === "sort_by" && labAggMax(labAgg.steps[i]).value > 0;
  }).pop();
}

/**
 * The note for the step at `at` that sets the number of rows, when a filter stands before it but runs
 * after the cut: the engine sorts and cuts where the first sort or limit step of the part stands.
 * Undefined when no filter does.
 */
function labAggCutNote(at) {
  const kinds = labAgg.steps.map((step) => step.kind);
  const part = labAggPart(kinds, at).filter((i) => i < at);
  const cut = part.find((i) => kinds[i] === "sort_by" || kinds[i] === "limit");
  if (cut === undefined) return undefined;
  const filters = part.filter((i) => i > cut && kinds[i] === "filter").map((i) => i + 1);
  if (!filters.length) return undefined;
  const many = filters.length > 1;
  return `The rows are cut to this number in step ${cut + 1}, before the filter${many ? "s" : ""} in step${many ? "s" : ""} ${filters.join(" and ")}. Fewer rows can be left, or none, although more documents match. To filter first, move the filter${many ? "s" : ""} above step ${cut + 1}.`;
}

/**
 * The names a step can use: the fields of the index, under their query names, and what the steps before it add. After a group
 * step only its own fields and results are left.
 */
function labAggNames(at) {
  let names = new Set([...labQueryFields(labAgg.fields).map((field) => field.name), ...($("lab-agg-scores")?.checked ? ["__score"] : [])]);
  for (const step of labAgg.steps.slice(0, at)) {
    const made = step.names();
    if (step.kind === "group_by") names = new Set();
    for (const name of made) if (name) names.add(name);
  }
  return [...names];
}

/** Whether `labAggNames(at)` is everything there is, so that another name can be called not found. */
function labAggSure(at) {
  const before = labAgg.steps.slice(0, at);
  const group = before.map((step) => step.kind).lastIndexOf("group_by");
  if (group >= 0) return true;
  // "Every field" also loads the fields of the documents that the index does not name.
  return labAgg.fields !== null && !before.some((step) => step.kind === "load" && step.read().value?.all);
}

// ---------------------------------------------------------------- the editors

function labAggBuildLoad(step, init) {
  const all = el("input", { type: "checkbox", "data-f": "all", checked: init.all });
  const list = labAggRows("field", "+ Add a field", (row) => {
    const name = labAggFieldInput(step, { "data-f": "name", value: row.name || "" });
    const alias = el("input", { type: "text", "data-f": "alias", value: row.alias || "", autocomplete: "off", spellcheck: "false", placeholder: "same name" });
    return { name, alias, first: name, node: el("div", { class: "sl-ag-row" }, el("label", {}, "Field", name), el("label", {}, "Call it (optional)", alias)) };
  });
  for (const row of init.fields && init.fields.length ? init.fields : [{}]) list.add(row);
  step.first = list.rows[0].name;
  const chosen = () => (all.checked ? [] : list.rows.filter((row) => labAggName(row.name.value)));
  step.names = () => chosen().map((row) => row.alias.value.trim() || labAggName(row.name.value));
  step.read = () => {
    if (all.checked) return { value: { all: true } };
    const fields = chosen().map((row) => {
      const alias = row.alias.value.trim();
      const name = labAggName(row.name.value);
      return alias ? { name, alias } : { name };
    });
    if (!fields.length) return { problem: "Name a field to load, or tick “Every field”.", focus: list.rows.length ? list.rows[0].name : all };
    return { value: { fields } };
  };
  step.sync = () => { list.node.hidden = all.checked; };
  return [el("div", { class: "sl-toggles" }, el("label", { class: "sl-toggle" }, all, "Every field")), list.node];
}

/** A one-line box for an expression, with what an expression looks like. */
function labAggExpression(value, sample, label) {
  const input = el("input", { type: "text", class: "sl-ag-code", "data-f": "expression", value: value || "", "data-sample": sample, autocomplete: "off", autocapitalize: "off", spellcheck: "false" });
  return { input, node: el("label", { class: "sl-ag-grow" }, label, input) };
}

/** The hints of an editor that name fields: `draw(sample, code)` gives them, drawn again when the fields change. */
function labAggHints(step, draw) {
  const host = el("div", { class: "sl-ag-hints" });
  let drawn;
  step.sync = () => {
    const sample = labAggSample();
    const key = JSON.stringify(sample);
    if (key === drawn) return;
    drawn = key;
    host.replaceChildren(...draw(sample, (text) => el("code", {}, text)));
  };
  return host;
}

function labAggBuildApply(step, init) {
  const expression = labAggExpression(init.expression, "apply", "Expression");
  const alias = el("input", { type: "text", "data-f": "alias", value: init.alias || "", "data-sample": "alias", autocomplete: "off", spellcheck: "false" });
  step.names = () => [alias.value.trim() || expression.input.value.trim()];
  step.read = () => {
    const text = expression.input.value.trim();
    if (!text) return { problem: "Write the expression to compute.", focus: expression.input };
    const name = alias.value.trim();
    return { value: name ? { expression: text, alias: name } : { expression: text } };
  };
  return [
    el("div", { class: "sl-ag-row" }, expression.node, el("label", {}, "Call the result", alias)),
    labAggHints(step, (sample, code) => [
      el("p", { class: "hint sl-note" }, "Write a field as ", sample ? code(`@${sample.name}`) : "@ and its name", ", with spaces around + and -.",
        sample ? [" Functions work too: ", sample.functions.flatMap((text, i) => (i ? [", ", code(text)] : [code(text)])), "."].flat() : ""),
      el("p", { class: "hint sl-note", "data-missing-hint": "" }, "The rows stop at the first document that lacks a field you use here.",
        sample ? [" To keep the later ones, guard it: ", code(`case(exists(@${sample.name}), ${sample.apply}, ${sample.otherwise})`), ", or put a filter step with ", code(`exists(@${sample.name})`), " before this one."] : ""),
    ]),
  ];
}

function labAggBuildFilter(step, init) {
  const expression = labAggExpression(typeof init === "string" ? init : "", "filter", "Keep a row when");
  step.names = () => [];
  step.read = () => {
    const text = expression.input.value.trim();
    return text ? { value: text } : { problem: "Write the condition a row must meet.", focus: expression.input };
  };
  return [
    expression.node,
    el("p", { class: "hint sl-note" }, "Compare with ", el("code", {}, "=="), ", ", el("code", {}, "!="), ", ", el("code", {}, "<"), ", ", el("code", {}, ">"), " and join with ", el("code", {}, "&&"), " or ", el("code", {}, "||"), "."),
    labAggHints(step, (sample, code) => [
      el("p", { class: "hint sl-note", "data-missing-hint": "" }, "The rows stop at the first document that lacks a field you use here.",
        sample ? [" To leave out only such documents, guard it: ", code(`exists(@${sample.name}) && ${sample.filter}`), "."] : ""),
    ]),
  ];
}

/** One calculation of a group step: a function, its field, what else it takes, and a name. */
function labAggReducer(step, init) {
  const pick = el("select", { "data-f": "function" }, LAB_AGG_FUNCTIONS.map((f) => el("option", { value: f.name }, `${f.label} (${f.name})`)));
  pick.value = init.function || "COUNT";
  const field = labAggFieldInput(step, { "data-f": "field", value: init.field || "" });
  const by = labAggFieldInput(step, { "data-f": "by", placeholder: "any order" });
  const order = el("select", { "data-f": "by-order" }, el("option", { value: "ASC" }, "lowest first"), el("option", { value: "DESC" }, "highest first"));
  const size = el("input", { type: "number", "data-f": "size", value: "3", min: "1", step: "1", inputmode: "numeric" });
  const quantile = el("input", { type: "number", "data-f": "quantile", value: "0.5", min: "0", max: "1", step: "any", inputmode: "decimal" });
  const alias = el("input", { type: "text", "data-f": "alias", value: init.alias || "", placeholder: "chosen by the server", autocomplete: "off", spellcheck: "false" });
  const row = { first: pick, alias, auto: init.alias === undefined };
  // The suggested name follows the function and the field until the owner types a name.
  alias.addEventListener("input", () => { row.auto = false; });
  const parts = {
    field: el("label", {}, "Of field", field), by: el("label", {}, "Ordered by (optional)", by), order: el("label", {}, "Order", order),
    size: el("label", {}, "How many", size), quantile: el("label", {}, "Quantile, 0 to 1", quantile),
  };
  row.node = el("div", { class: "sl-ag-row sl-ag-calc", "data-reducer": "" }, el("label", { class: "sl-ag-fn" }, "Calculate", pick), Object.values(parts), el("label", {}, "Call it", alias));
  const what = () => LAB_AGG_FUNCTIONS.find((f) => f.name === pick.value);
  row.suggest = () => (what().bare ? "count" : labAggName(field.value) ? `${what().short}_${labAggName(field.value)}` : "");
  row.show = () => {
    const { bare, extra } = what();
    parts.field.hidden = Boolean(bare);
    parts.by.hidden = extra !== "by";
    parts.order.hidden = extra !== "by" || !labAggName(by.value);
    parts.size.hidden = extra !== "size";
    parts.quantile.hidden = extra !== "quantile";
  };
  row.read = () => {
    const { name, label, bare, extra } = what();
    const args = [];
    if (!bare) {
      const of = labAggName(field.value);
      if (!of) return { problem: `Name the field for “${label}”.`, focus: field };
      args.push(`@${of}`);
    }
    if (extra === "by" && labAggName(by.value)) args.push("BY", `@${labAggName(by.value)}`, order.value);
    if (extra === "size" || extra === "quantile") {
      const input = extra === "size" ? size : quantile;
      if (input.value.trim() === "") return { problem: extra === "size" ? "Say how many values to sample." : "Give a quantile from 0 to 1.", focus: input };
      args.push(input.value.trim());
    }
    const called = alias.value.trim();
    return { value: called ? { function: name, args, alias: called } : { function: name, args } };
  };
  return row;
}

function labAggBuildGroup(step, init) {
  const chosen = new Set(init.fields || []);
  const chips = el("div", { class: "sl-toggles", role: "group", "aria-label": "Fields to group by", "data-f": "fields" });
  const list = labAggRows("calculation", "+ Add a calculation", (row) => labAggReducer(step, row));
  for (const row of init.reducers || [{ function: "COUNT" }]) list.add(row);
  let drawn = null;
  step.names = () => [...chosen, ...list.rows.map((row) => row.alias.value.trim())];
  step.read = () => {
    const reducers = [];
    for (const row of list.rows) {
      const read = row.read();
      if (read.problem) return read;
      reducers.push(read.value);
    }
    return { value: { fields: [...chosen], reducers } };
  };
  step.sync = (at) => {
    // Suggested names first: two calculations of one step may not share a name.
    const taken = new Set([...chosen, ...list.rows.filter((row) => !row.auto).map((row) => row.alias.value.trim())]);
    for (const row of list.rows) {
      row.show();
      if (!row.auto) continue;
      const base = row.suggest();
      const name = base && labAggFreeName(base, [...taken]);
      taken.add(name);
      row.alias.value = name;
    }
    // The chips change with the index and with the steps before this one; a ticked name stays.
    const known = labAggNames(at);
    const names = [...known, ...[...chosen].filter((name) => !known.includes(name))];
    const sure = labAggSure(at);
    // After a group step the fields of the index do not matter, read or not.
    const unread = labAgg.unread && !labAgg.steps.slice(0, at).some((before) => before.kind === "group_by");
    const note = unread ? "The fields of the index could not be read. Press Refresh to try again."
      : names.length ? "" : lab.index ? "No fields known yet. Load or apply one in a step before this one." : "Choose an index to see its fields.";
    const key = JSON.stringify([names, known.length, sure, note]);
    if (key === drawn) return;
    drawn = key;
    const boxes = () => [...chips.querySelectorAll("input")];
    const place = boxes().indexOf(document.activeElement);
    const focused = place < 0 ? null : document.activeElement.dataset.group;
    chips.replaceChildren(...names.map((name) => {
      const box = el("input", { type: "checkbox", "data-group": name, checked: chosen.has(name) });
      box.addEventListener("change", () => { if (box.checked) chosen.add(name); else chosen.delete(name); });
      const lost = sure && !known.includes(name);
      return el("label", { class: `sl-toggle${lost ? " sl-ag-lost" : ""}`, title: lost ? "No step before this one gives this field, and the index does not have it" : undefined }, box, name, lost ? " (not found)" : null);
    }), note ? el("span", { class: "muted sl-none" }, note) : "");
    // A chip that is gone (an unticked name that was not found) leaves the focus to the next one.
    if (focused !== null) (boxes().find((box) => box.dataset.group === focused) || boxes()[place] || list.node.querySelector("[data-add-row]")).focus();
  };
  return [
    el("div", {}, el("span", { class: "sl-ag-label" }, "Group by"), chips, el("p", { class: "hint sl-note" }, "One row for each different value. With nothing ticked, all rows become one group.")),
    el("div", {}, el("span", { class: "sl-ag-label" }, "Calculate for each group"), list.node),
  ];
}

function labAggBuildSort(step, init) {
  const list = labAggRows("sort field", "+ Then by", (row) => {
    const field = labAggFieldInput(step, { "data-f": "field", value: row.field || "" });
    const order = el("select", { "data-f": "order" }, el("option", { value: "asc" }, "lowest first"), el("option", { value: "desc" }, "highest first"));
    order.value = row.order || "asc";
    return { field, order, first: field, node: el("div", { class: "sl-ag-row" }, el("label", {}, "Field", field), el("label", {}, "Order", order)) };
  });
  for (const row of init.keys || [{}]) list.add(row);
  step.max = el("input", { type: "number", "data-f": "max", value: init.max === undefined ? "" : String(init.max), min: "1", step: "1", placeholder: "none", inputmode: "numeric" });
  const note = el("p", { class: "sl-ag-note", "data-sort-note": "" });
  step.names = () => [];
  step.read = () => {
    const keys = list.rows.filter((row) => labAggName(row.field.value)).map((row) => ({ field: labAggName(row.field.value), order: row.order.value }));
    if (!keys.length) return { problem: "Name a field to sort by.", focus: list.rows.length ? list.rows[0].field : list.node.querySelector("[data-add-row]") };
    const max = labAggMax(step);
    if (max.problem) return max;
    return { value: max.value === undefined ? { keys } : { keys, max: max.value } };
  };
  step.sync = (at) => {
    const owner = labAggPageOwner(at);
    const max = labAggMax(step);
    const cut = owner === at ? labAggCutNote(at) : undefined;
    note.classList.toggle("warn", Boolean(max.problem) || owner === undefined || cut !== undefined);
    note.textContent = max.problem || cut || (owner === undefined
      ? `Keeps only the first ${LAB_AGG_SORT_ROWS} rows. Set the most rows to keep, or add a limit step after this one, to get more.`
      : owner === at ? `Keeps the first ${max.value === 1 ? "row" : `${fmt.int(max.value)} rows`}.`
        : `The limit in step ${owner + 1} decides how many rows stay: the rows are sorted first, then cut.`);
  };
  return [list.node, el("div", { class: "sl-ag-row" }, el("label", {}, "Most rows to keep (optional)", step.max)), note];
}

function labAggBuildLimit(step, init) {
  const offset = el("input", { type: "number", "data-f": "offset", value: init.offset === undefined ? "" : String(init.offset), min: "0", step: "1", placeholder: "0", inputmode: "numeric" });
  const count = el("input", { type: "number", "data-f": "count", value: init.count === undefined ? "10" : String(init.count), min: "0", step: "1", inputmode: "numeric" });
  const note = el("p", { class: "sl-ag-note warn", "data-limit-note": "" });
  step.names = () => [];
  step.read = () => {
    const skip = labAggWhole(offset, "Skip");
    if (skip.problem) return skip;
    const keep = labAggWhole(count, "Keep");
    if (keep.problem) return keep;
    if (keep.value === undefined) return { problem: "Say how many rows to keep.", focus: count };
    return { value: skip.value === undefined ? { count: keep.value } : { offset: skip.value, count: keep.value } };
  };
  step.sync = (at) => {
    const owner = labAggPageOwner(at);
    note.textContent = owner === at ? labAggCutNote(at) || "" : `Step ${owner + 1} sets how many rows stay instead: only the last such step before the next group step counts.`;
    note.hidden = !note.textContent;
  };
  return [el("div", { class: "sl-ag-row" }, el("label", {}, "Skip", offset), el("label", {}, "Keep", count)), note];
}

/** The kinds of step, by the name the route gives them, in the order of the "Add a step" buttons. */
const LAB_AGG_KINDS = {
  load: { title: "Load", what: "Read fields of the documents", build: labAggBuildLoad },
  apply: { title: "Apply", what: "Compute a new field", build: labAggBuildApply },
  filter: { title: "Filter", what: "Keep the rows that match", build: labAggBuildFilter },
  group_by: { title: "Group", what: "Gather rows and calculate", build: labAggBuildGroup },
  sort_by: { title: "Sort", what: "Put the rows in order", build: labAggBuildSort },
  limit: { title: "Limit", what: "Keep one slice of the rows", build: labAggBuildLimit },
};

// ---------------------------------------------------------------- the list of steps

/** Makes a step and its card; it is not in the pipeline yet. */
function labAggStep(kind, init) {
  const step = { id: labAgg.nextId++, kind, open: null };
  const { title, what, build } = LAB_AGG_KINDS[kind];
  step.no = el("span", { class: "step-no sl-ag-no" });
  step.datalist = el("datalist", { id: `lab-agg-names-${step.id}` });
  step.error = el("div", { class: "error sl-ag-error", role: "alert", "data-step-error": "", hidden: true });
  step.result = el("div", { class: "sl-ag-result", "data-step-result": "" });
  step.up = el("button", { type: "button", class: "btn small", "data-step-up": "", title: "Move up", onclick: () => labAggMove(step, -1) }, "↑");
  step.down = el("button", { type: "button", class: "btn small", "data-step-down": "", title: "Move down", onclick: () => labAggMove(step, 1) }, "↓");
  step.drop = el("button", { type: "button", class: "btn small", "data-step-remove": "", onclick: () => labAggRemove(step) }, "Remove");
  const editor = build(step, init === undefined ? {} : init);
  step.card = el("li", { class: "card sl-ag-step", "data-step": String(step.id), "data-kind": kind },
    el("div", { class: "sl-ag-head" },
      step.no,
      el("div", { class: "sl-ag-title" }, el("h3", {}, title), el("span", { class: "hint" }, what)),
      el("div", { class: "sl-ag-tools" }, step.up, step.down, step.drop)),
    el("div", { class: "sl-ag-editor" }, editor, step.datalist),
    step.error,
    step.result);
  return step;
}

/** Adds a step at the end and puts the focus in its first control. */
function labAggAdd(kind) {
  if (labAgg.steps.length >= LAB_AGG_MAX_STEPS) return;
  const step = labAggStep(kind);
  labAgg.steps.push(step);
  $("lab-agg-steps").append(step.card);
  labAggSync();
  (step.first || step.card.querySelector(".sl-ag-editor input, .sl-ag-editor select")).focus();
  labAggSay(`Added ${labAggTitle(kind)} as step ${labAgg.steps.length}.`);
}

/** Moves a step one place (`dir` is 1 or -1). The neighbour's card moves, so the focus stays. */
function labAggMove(step, dir) {
  const at = labAgg.steps.indexOf(step);
  const other = labAgg.steps[at + dir];
  if (!other) return;
  labAgg.steps[at] = other;
  labAgg.steps[at + dir] = step;
  if (dir < 0) step.card.after(other.card);
  else step.card.before(other.card);
  labAggSync();
  // At an end of the list the pressed button turns off; its twin takes the focus.
  const [pressed, twin] = dir < 0 ? [step.up, step.down] : [step.down, step.up];
  (pressed.disabled ? twin : pressed).focus();
  labAggSay(`${labAggTitle(step.kind)} is now step ${at + dir + 1} of ${labAgg.steps.length}.`);
}

/** Removes a step; the focus goes to the step that takes its place, or to the add buttons. */
function labAggRemove(step) {
  const at = labAgg.steps.indexOf(step);
  if (at < 0) return;
  labAgg.steps.splice(at, 1);
  step.card.remove();
  labAggSync();
  const next = labAgg.steps[at] || labAgg.steps[at - 1];
  (next ? next.drop : document.querySelector("#lab-agg-add button")).focus();
  labAggSay(`Removed ${labAggTitle(step.kind)}. ${labAgg.steps.length === 1 ? "1 step is" : `${labAgg.steps.length} steps are`} left.`);
}

/** Fills the query and the steps from an example; asks first when a query or steps of the owner's would go. */
async function labAggExample(example) {
  const count = labAgg.steps.length;
  const pristine = count ? labAggText() === labAgg.example : ["", "*"].includes($("lab-agg-query").value.trim());
  const gone = count === 0 ? "the query" : `the query and the ${count === 1 ? "step" : `${count} steps`}`;
  if (!pristine && !(await confirmDialog(count ? "Replace your pipeline?" : "Replace your query?", `The example “${example.label}” replaces ${gone} you have now.`, "Replace"))) return;
  labAggForget();
  $("lab-agg-query").value = example.query || "*";
  labAgg.steps = example.steps.map(([kind, init]) => labAggStep(kind, init));
  $("lab-agg-steps").replaceChildren(...labAgg.steps.map((step) => step.card));
  labAggSync();
  labAgg.example = labAggText();
  labAggSay(`Filled in ${labAgg.steps.length} steps. Press ${labAggGoText()} to see the rows.`);
  const about = $("lab-agg-about");
  about.replaceChildren(el("strong", {}, `${example.label}. `), example.about);
  about.hidden = false;
}

// ---------------------------------------------------------------- the request

/** The pipeline as it is in the form, finished or not: tells whether the owner changed an example. */
function labAggText() {
  return JSON.stringify([$("lab-agg-query").value, labAgg.steps.map((step) => [step.kind, [...step.card.querySelectorAll(".sl-ag-editor input:not([type=checkbox]), .sl-ag-editor input:checked, .sl-ag-editor select")].map((node) => node.dataset.group || node.value)])]);
}

/**
 * The request the form asks for: `{ body }`, or `{ problem, step, focus }` for the first thing missing.
 * In cursor mode it is the request that opens a cursor.
 */
function labAggBody() {
  if (!lab.index) return { problem: "Choose an index first.", focus: $("dataset-pick") };
  if (!labAgg.steps.length) return { problem: "Add a step first, or start from an example.", focus: document.querySelector("#lab-agg-add button") };
  const steps = [];
  for (const step of labAgg.steps) {
    const read = step.read();
    if (read.problem) return { problem: read.problem, step, focus: read.focus };
    steps.push({ [step.kind]: read.value });
  }
  const { options, ...bad } = labAgg.options.read();
  if (bad.problem) return bad;
  const pipeline = { ...labTarget(), query: $("lab-agg-query").value, steps, ...options };
  if (labAgg.inFields.size) pipeline.in_fields = [...labAgg.inFields];
  if ($("lab-agg-scores").checked) pipeline.add_scores = true;
  if (labCur.on) return labCurBody(pipeline);
  const timeout = labAggWhole($("lab-agg-timeout"), "The time limit");
  if (timeout.problem) return timeout;
  if (timeout.value !== undefined) pipeline.timeout_ms = timeout.value;
  return { body: { ...pipeline, trace: true, row_limit: LAB_AGG_ROW_LIMIT } };
}

/** A message for screen readers and, below the run button, for everyone. */
function labAggSay(text) {
  $("lab-agg-said").textContent = text;
}

function labAggStepError(step, text, kind) {
  step.error.textContent = text || "";
  step.error.hidden = !text;
  step.error.dataset.from = text ? kind : "";
  step.card.classList.toggle("failed", Boolean(text));
}

/** Shows what is missing in the form (nothing was sent), or clears it. */
function labAggProblem(built) {
  const text = built && built.problem;
  const box = $("lab-agg-problem");
  box.textContent = text && !built.step ? text : "";
  box.hidden = !box.textContent;
  for (const step of labAgg.steps) if (step.error.dataset.from === "form") labAggStepError(step, "");
  for (const node of document.querySelectorAll("#lab-section-aggregate [aria-invalid]")) node.removeAttribute("aria-invalid");
  if (!text) return;
  if (built.step) labAggStepError(built.step, text, "form");
  if (built.focus.matches("input")) built.focus.setAttribute("aria-invalid", "true");
  const group = built.focus.closest("details.sl-adv");
  if (group) group.open = true;
  built.focus.focus();
}

/** What the run button says when it can be pressed. */
function labAggGoText() {
  return labCur.on ? "Open cursor" : "Run pipeline";
}

/** Brings everything that follows the form up to date: numbers, buttons, notes, names, request. */
function labAggSync() {
  const { steps, busy } = labAgg;
  const sample = labAggSample();
  steps.forEach((step, at) => {
    const title = `${labAggTitle(step.kind)}, step ${at + 1}`;
    step.no.textContent = String(at + 1);
    step.card.setAttribute("aria-label", title);
    step.up.disabled = at === 0;
    step.down.disabled = at === steps.length - 1;
    step.up.setAttribute("aria-label", `Move ${title} up`);
    step.down.setAttribute("aria-label", `Move ${title} down`);
    step.drop.setAttribute("aria-label", `Remove ${title}`);
    if (step.sync) step.sync(at);
    for (const input of step.card.querySelectorAll("[data-sample]")) input.placeholder = sample ? sample[input.dataset.sample] : "";
    const names = labAggNames(at);
    if (JSON.stringify(names) !== step.suggested) {
      step.suggested = JSON.stringify(names);
      step.datalist.replaceChildren(...names.map((name) => el("option", { value: name })));
    }
  });
  $("lab-agg-empty").hidden = steps.length > 0;
  const full = steps.length >= LAB_AGG_MAX_STEPS;
  for (const button of document.querySelectorAll("#lab-agg-add button")) button.disabled = full;
  $("lab-agg-full").hidden = !full;
  const set = labAgg.options.words();
  if (labAgg.inFields.size) set.push(`${labAgg.inFields.size} text field${labAgg.inFields.size === 1 ? "" : "s"}`);
  if ($("lab-agg-scores").checked) set.push("scores");
  // A cursor has no time limit on this page.
  $("lab-agg-timeout-option").hidden = labCur.on;
  if (!labCur.on && $("lab-agg-timeout").value.trim() !== "") set.push(`limit ${$("lab-agg-timeout").value.trim()} ms`);
  $("lab-agg-sum-options").textContent = set.join(", ") || "default";
  const built = labAggBody();
  const text = built.body ? JSON.stringify(built.body, null, 2) : "";
  $("lab-agg-json").textContent = text
    || `Nothing to send yet: ${built.step ? `step ${steps.indexOf(built.step) + 1} (${labAggTitle(built.step.kind)}): ` : ""}${built.problem}`;
  // The rows on the cards belong to the request that was sent; say so once the form differs.
  const stale = labAgg.sent !== "" && text !== labAgg.sent;
  $("lab-agg-steps").classList.toggle("stale", stale);
  $("lab-agg-stale").hidden = !stale || busy;
  $("lab-agg-steps").setAttribute("aria-busy", String(busy));
  const go = $("lab-agg-go");
  go.disabled = !lab.index;
  go.setAttribute("aria-busy", String(busy || labCur.opening));
  go.textContent = busy ? "Running…" : labCur.opening ? "Opening…" : labAggGoText();
  labCurSync(built);
}

// ---------------------------------------------------------------- the rows of a step

/** The node for a value of a row: a list as small tags, a text as in the search results. */
function labAggValue(value) {
  if (value === null) return el("span", { class: "muted" }, "none");
  if (!Array.isArray(value)) return labSearchValue(value);
  if (!value.length) return el("span", { class: "muted" }, "(empty list)");
  const tags = (items) => items.map((item) => el("span", { class: "tag sl-value" }, item === "" ? "(empty)" : item));
  const host = el("span", { class: "sl-chips" }, tags(value.slice(0, LAB_AGG_LIST_ITEMS)));
  const hidden = value.length - LAB_AGG_LIST_ITEMS;
  if (hidden <= 0) return host;
  const button = el("button", { type: "button", class: "sl-more", "aria-expanded": "false" }, `show ${fmt.int(hidden)} more`);
  button.addEventListener("click", () => {
    const open = button.getAttribute("aria-expanded") !== "true";
    host.replaceChildren(...tags(open ? value : value.slice(0, LAB_AGG_LIST_ITEMS)));
    button.textContent = open ? "show less" : `show ${fmt.int(hidden)} more`;
    button.setAttribute("aria-expanded", String(open));
  });
  return el("span", { class: "sl-clip" }, host, button);
}

/** Why the rows after the step at `at` have no field at all, and what to do about it. */
function labAggNoFields(stage, kinds, at) {
  const rows = stage.rows.length === 1 && !stage.truncated ? "This row has" : "These rows have";
  if (kinds[at] === "load") return `${rows} none of the fields this step loads. Check the field names, or tick “Every field”.`;
  if (kinds[at] === "group_by") return `${rows} no fields: nothing is ticked to group by and nothing is calculated. Tick a field or add a calculation.`;
  // The last step before this one that gives the rows their fields; without one nothing was read yet.
  const from = Math.max(kinds.lastIndexOf("load", at), kinds.lastIndexOf("group_by", at));
  if (from < 0) return `${rows} no fields yet. To see values, add a load step and move it to the top.`;
  return kinds[from] === "load" ? `${rows} none of the fields step ${from + 1} loads. Check the field names there.`
    : `${rows} no fields: the group in step ${from + 1} has nothing ticked and nothing calculated.`;
}

/** The table cell of a row for the field `name`: its values, or a dash when the row lacks it. */
function labAggCell(row, name) {
  const cells = row.filter((cell) => cell.name === name);
  return el("td", { "data-field": name }, cells.length ? cells.map((cell) => labAggValue(cell.value)) : el("span", { class: "muted" }, "–"));
}

/** The table of the step at `at`: the first rows, and a button for more of the rows that came back. */
function labAggTable(stage, kinds, at) {
  const { rows } = stage;
  if (!rows.length) return el("p", { class: "muted sl-ag-none" }, "No rows are left after this step.");
  const names = [];
  for (const row of rows) for (const cell of row) if (!names.includes(cell.name)) names.push(cell.name);
  if (!names.length) return el("p", { class: "muted sl-ag-none" }, labAggNoFields(stage, kinds, at));
  const body = el("tbody");
  const note = el("span", { class: "muted", "data-rows-note": "" });
  const more = el("button", { type: "button", class: "btn small", "data-rows-more": "" });
  let shown = 0;
  const show = (count) => {
    const to = Math.min(rows.length, shown + count);
    for (; shown < to; shown += 1) {
      const row = rows[shown];
      body.append(el("tr", {}, el("td", { class: "num sl-pos" }, fmt.int(shown + 1)), names.map((name) => labAggCell(row, name))));
    }
    const left = rows.length - shown;
    // Right after a group step the server's count is the number of rows; elsewhere it is not.
    const all = kinds[at] === "group_by" ? stage.total : null;
    note.textContent = !stage.truncated ? (left ? `${fmt.int(left)} more not shown` : "")
      : all !== null ? `${fmt.int(all - shown)} more not shown${left ? "" : `; the page reads at most ${fmt.int(LAB_AGG_ROW_LIMIT)}`}`
        : `More rows not shown; the page reads at most ${fmt.int(LAB_AGG_ROW_LIMIT)} for each step`;
    more.hidden = left === 0;
    more.textContent = `Show ${fmt.int(Math.min(left, LAB_AGG_MORE_ROWS))} more`;
  };
  more.addEventListener("click", () => {
    const wrap = body.closest(".table-wrap");
    show(LAB_AGG_MORE_ROWS);
    if (more.hidden) wrap.focus(); // the button is gone; the table (which scrolls) takes the focus
  });
  show(LAB_AGG_FIRST_ROWS);
  return el("div", {},
    el("div", { class: "table-wrap sl-result-table sl-ag-table", tabindex: "0", role: "region", "aria-label": "Rows after this step" },
      el("table", {}, el("thead", {}, el("tr", {}, el("th", { scope: "col", class: "num" }, "#"), names.map((name) => el("th", { scope: "col" }, name)))), body)),
    el("div", { class: "sl-ag-more" }, more, note));
}

/** The server's own count, with what it counts: it is the number of rows only right after a group. */
function labAggTotal(stage, kinds, at) {
  const total = fmt.int(stage.total);
  if (kinds[at] === "group_by") return `The server counts ${total} ${stage.total === 1 ? "group" : "groups"}.`;
  if (kinds.slice(0, at).includes("group_by")) return `The server's own count is ${total}: the groups of the last group step, before later steps drop any.`;
  return `The server's own count is ${total}. Without a group step it is not the number of rows here.`;
}

/**
 * When a later sort or limit step works together with one at or before `at`, the rows of `at` are
 * those of the pipeline cut there, not what the whole pipeline hands on: returns that later step.
 */
function labAggLaterPage(kinds, at) {
  const pages = labAggPart(kinds, at).filter((i) => kinds[i] === "sort_by" || kinds[i] === "limit");
  return pages.some((i) => i <= at) ? pages.find((i) => i > at) : undefined;
}

/** Puts the rows of a stage on a step's card. */
function labAggShowStage(step, stage, kinds, at, open) {
  const later = labAggLaterPage(kinds, at);
  const summary = el("summary", {}, el("span", {}, "Rows after this step"), el("span", { class: "tag" }, labAggRowsText(stage)));
  const details = el("details", { class: "sl-adv sl-ag-rows-after", "data-rows": String(at + 1) }, summary,
    el("div", { class: "sl-adv-body" },
      later === undefined ? null : el("p", { class: "sl-ag-note" }, `Shown as if the pipeline ended here. The ${labAggTitle(kinds[later]).toLowerCase()} in step ${later + 1} works together with the ones before it, so the whole pipeline can hand on other rows.`),
      labAggTable(stage, kinds, at),
      el("p", { class: "hint sl-note", "data-rows-total": "" }, labAggTotal(stage, kinds, at))));
  details.open = step.open === null ? open : step.open;
  // What the owner opened or closed stays so at the next run.
  summary.addEventListener("click", () => { step.open = !details.open; });
  step.result.replaceChildren(details);
}

/** The missing field that the server's text about it names, or null. */
function labAggMissing(text) {
  return /Could not find the value for a parameter name\b.* for (\w+)$/.exec(text)?.[1] ?? null;
}

/**
 * Shows in `box` why the rows of an answer ended early, with how to keep the rest; hides it without a
 * warning.
 */
function labAggShowWarnings(box, warnings = []) {
  box.replaceChildren(...warnings.map((text) => {
    const name = labAggMissing(text);
    return el("div", {}, el("div", {}, text), name === null ? null
      : el("div", {}, `The rows end before a document without ${name}. To go on past it, guard the step that reads it with exists(@${name}).`));
  }));
  box.hidden = warnings.length === 0;
}

/** Takes the rows, the server's warnings and its error off the page. */
function labAggClearResults() {
  for (const step of labAgg.steps) {
    step.result.replaceChildren();
    labAggStepError(step, "");
    step.card.classList.remove("skipped");
  }
  labAgg.sent = "";
  $("lab-agg-flow").replaceChildren();
  labAggShowWarnings($("lab-agg-warnings"), []);
}

/** Drops the rows on the cards and any answer still on its way to them. */
function labAggDropRun() {
  labAgg.seq += 1;
  labAgg.busy = false;
  labAggClearResults();
  labAggProblem(null);
  labClearError("aggregate");
}

/** Drops the last run and the words about an example. */
function labAggForget() {
  labAggDropRun();
  $("lab-agg-about").hidden = true;
}

/**
 * The line that shows how the number of rows goes from step to step. Of several steps that can be the one
 * to blame (`readers`) none is said to have failed. `index` is the one that answered.
 */
function labAggShowFlow(sent, stages, failed, readers, elapsed, index) {
  const parts = sent.steps.map((step, at) => {
    const [state, text] = stages[at] ? ["ok", labAggRowsText(stages[at])]
      : readers.includes(at) ? ["unsure", "failed?"]
        : readers.length ? ["skipped", "not shown"]
          : at === failed ? ["failed", "failed"] : ["skipped", "not run"];
    return el("li", { class: "sl-ag-flow-step", "data-kind": step.kind, "data-state": state },
      el("span", {}, labAggTitle(step.kind)), el("strong", {}, text));
  });
  $("lab-agg-flow").replaceChildren(el("ol", { class: "sl-ag-flow", "aria-label": "Rows after each step" }, parts),
    elapsed === undefined ? "" : el("span", { class: "chip", id: "lab-agg-elapsed" }, `${fmt.int(elapsed)} ms`), labAnsweredBy(sent.body, index) || "");
}

/** What to say when several steps read the missing field: the server does not tell which one met the gap. */
function labAggReadersText({ readers, name }) {
  const numbers = readers.map((at) => at + 1);
  return `Steps ${numbers.slice(0, -1).join(", ")} and ${numbers[numbers.length - 1]} read ${name}. One of them met a document without it. Guard it with exists(@${name}).`;
}

/**
 * Puts the stages of a run on the cards of the steps that were sent. `failure` is what `labAggLocate`
 * found, or null; its text goes on the first step without a stage.
 */
function labAggShowAnswer(sent, stages, failure, elapsed, index) {
  labAggClearResults();
  labAgg.sent = sent.text;
  const kinds = sent.steps.map((step) => step.kind);
  const failed = failure ? stages.length : undefined;
  const readers = failure ? failure.readers : [];
  sent.steps.forEach((step, at) => {
    if (stages[at]) labAggShowStage(step, stages[at], kinds, at, at === stages.length - 1);
    else if (at === failed) {
      labAggStepError(step, failure.text, "server");
      if (readers.length) step.result.replaceChildren(el("p", { class: "sl-ag-note", "data-step-readers": "" }, labAggReadersText(failure)));
    } else {
      step.card.classList.add("skipped");
      step.result.replaceChildren(el("p", { class: "muted sl-ag-none" }, readers.length ? `Rows not shown: see the message on step ${failed + 1}.` : `Not run: step ${failed + 1} failed.`));
    }
  });
  labAggShowFlow(sent, stages, failed, readers, elapsed, index);
}

// ---------------------------------------------------------------- running

/**
 * Whether an error can be the fault of a step: a 400, or the 409 of a text with "already exists" in it,
 * such as a name of the owner's given twice. Anything else (no such index, no connection) is not.
 */
function labAggRefused(error) {
  return error.status === 400 || error.status === 409;
}

/** Whether an expression reads a field: `@name` outside its quoted texts. */
function labAggReads(expression, name) {
  const code = expression.replace(/"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'/g, " ");
  return (code.match(/@\w+/g) || []).includes(`@${name}`);
}

/**
 * Finds the step to blame for a refused pipeline. The route gives no rows with an error, so this runs
 * shorter pipelines: a traced run of the first k steps is refused from some k on, and halving finds that
 * k in a few calls. Step k is the one to blame, except when it only brings to light that an earlier step
 * ended the rows (see `labAggCulprit`). Resolves with `{ stages, index, text, readers, name }`: the rows of the
 * steps before the one to blame, the `index` that gave them, the server's message, and, when several steps can be the one to blame,
 * their numbers (from 0; else none) and the field they read. Resolves with `{ general }`, the error, when no step is
 * to blame (the query is wrong, or the server cannot be reached). Gives up with null once `wanted()` is
 * false.
 */
async function labAggLocate(body, error, wanted) {
  if (!labAggRefused(error)) return { general: error };
  let good = 0;
  let bad = body.steps.length;
  let stages = [];
  let index = "";
  let text = error.message;
  while (bad - good > 1) {
    const middle = Math.floor((good + bad) / 2);
    try {
      const answer = await api("POST", "/api/lab/aggregate", { ...body, steps: body.steps.slice(0, middle) });
      good = middle;
      ({ stages, index } = answer);
    } catch (shorter) {
      if (!labAggRefused(shorter)) return { general: shorter };
      bad = middle;
      text = shorter.message;
    }
    if (!wanted()) return null;
  }
  if (good === 0) {
    // Step 1 fails, or what comes before it: the query alone tells.
    try {
      await api("POST", "/api/lab/aggregate", { ...body, steps: [], trace: false, row_limit: 0 });
    } catch (alone) {
      return { general: alone };
    }
  }
  return { ...labAggCulprit(body, stages, text), index };
}

/**
 * An apply or filter step that reads a field a document lacks does not fail by itself: the engine ends
 * the rows at that document, and the answer has a warning. The server refuses the pipeline for it only when
 * a sort or group step after it needs every row. When `text` is that refusal, the step to blame is one
 * that reads the field, in the same part as the refused step (the one after `stages`) and not after it.
 * The server does not say which, and it depends on how the engine pages the rows, so of several such
 * steps none is picked: `readers` names them all. The rows from the first of them on can be too few and
 * are left out of `stages`. Without such a step the refused step stays the one to blame. Returns what
 * `labAggLocate` resolves with, without the index.
 */
function labAggCulprit(body, stages, text) {
  const refused = stages.length;
  const name = labAggMissing(text);
  if (name === null) return { stages, text, readers: [] };
  const kinds = body.steps.map((step) => Object.keys(step)[0]);
  const readers = labAggPart(kinds, refused).filter((i) => {
    const { apply, filter } = body.steps[i];
    return i <= refused && labAggReads(apply ? apply.expression : filter || "", name);
  });
  return { stages: readers.length ? stages.slice(0, readers[0]) : stages, text, readers: readers.length > 1 ? readers : [], name };
}

/** Runs the pipeline with the form as it is. Does nothing while a run is on its way. */
async function labAggRun() {
  if (labAgg.busy) return;
  const built = labAggBody();
  labAggProblem(built);
  if (built.problem) return;
  const mine = ++labAgg.seq;
  const wanted = () => mine === labAgg.seq;
  const sent = { body: built.body, text: JSON.stringify(built.body, null, 2), steps: [...labAgg.steps] };
  labAgg.busy = true;
  labAggSync();
  labAggSay("Running the pipeline…");
  try {
    const answer = await api("POST", "/api/lab/aggregate", built.body);
    if (!wanted()) return;
    labClearError("aggregate");
    labAggShowAnswer(sent, answer.stages, null, answer.elapsed_ms, answer.index);
    labAggShowWarnings($("lab-agg-warnings"), answer.warnings);
    const last = answer.stages[answer.stages.length - 1];
    labAggSay(`Done: ${labAggRowsText(last)} after the last step.`);
  } catch (error) {
    if (!wanted()) return;
    const found = await labAggLocate(built.body, error, wanted);
    if (!wanted()) return;
    if (found.general !== undefined) {
      labAggClearResults();
      labShowError("aggregate", found.general.message);
      const box = labCurBox(found.general, "the red box above");
      labAggSay(labPastLimit(found.general)
        ? `The pipeline was stopped at its time limit. ${box}; raise or clear the time limit and run it again. Your steps are kept.`
        : `The pipeline did not run. ${box}; your steps are kept.`);
      return;
    }
    labClearError("aggregate");
    labAggShowAnswer(sent, found.stages, found, undefined, found.stages.length ? found.index : "");
    const step = sent.steps[found.stages.length];
    const number = found.stages.length + 1;
    const several = found.readers.length ? labAggReadersText(found) : "";
    const name = `Step ${number} (${labAggTitle(step.kind)})`;
    if (labAgg.steps.includes(step)) {
      labAggSay(several ? `${several} The server's message is on the card of step ${number}.` : `${name} failed. The server's message is on its card.`);
      step.error.scrollIntoView({ block: "nearest" });
    } else {
      labShowError("aggregate", found.text);
      labAggSay(`${several ? `${several} You removed step ${number}` : `${name} failed; you removed it`} during the run. The server's message is in the red box above.`);
    }
  } finally {
    if (wanted()) { labAgg.busy = false; labAggSync(); }
  }
}

// ---------------------------------------------------------------- the section

/** Draws what follows the fields of the index: the example buttons and the text fields to look in. */
function labAggRenderFields() {
  const { fields } = labAgg;
  const examples = labAggExamples(fields);
  const key = JSON.stringify(examples);
  if (key !== labAgg.examples) {
    labAgg.examples = key;
    $("lab-agg-examples").replaceChildren(el("span", { class: "sl-cheats-title" }, "Start from an example"),
      ...examples.map((example) => el("button", { type: "button", class: "sl-ag-example", "data-agg-example": example.id, onclick: () => labAggExample(example) }, example.label)));
    $("lab-agg-examples").hidden = !examples.length;
  }
  const texts = labByName(labQueryFields(fields).filter((field) => field.type === "text")).map((field) => field.name);
  if (fields) for (const name of [...labAgg.inFields]) if (!texts.includes(name)) labAgg.inFields.delete(name);
  const none = !lab.index ? "Choose an index first." : fields ? `${labThis()} has no text fields.`
    : labAgg.unread ? "The fields of this index could not be read." : "Reading the fields…";
  const focused = document.activeElement?.dataset.aggInField;
  $("lab-agg-in-fields").replaceChildren(...(texts.length ? texts.map((name) => {
    const box = el("input", { type: "checkbox", "data-agg-in-field": name, checked: labAgg.inFields.has(name) });
    box.addEventListener("change", () => { if (box.checked) labAgg.inFields.add(name); else labAgg.inFields.delete(name); });
    return el("label", { class: "sl-toggle" }, box, name);
  }) : [el("span", { class: "muted sl-none" }, none)]));
  if (focused) [...$("lab-agg-in-fields").querySelectorAll("input")].find((box) => box.dataset.aggInField === focused)?.focus();
}

/** The definition of the chosen index was read again: takes its fields, for the group chips and the suggested names. */
function labAggDefinition() {
  const { def, failed } = labTargetDefinition();
  labAgg.unread = failed;
  labAgg.fields = def ? def.fields : null;
  labAggRenderFields();
  labAggSync();
}

/** Another index was chosen: the steps stay, the rows of the old index go. */
function labAggIndexChanged() {
  labAggForget();
  labAgg.fields = null;
  labAgg.unread = false;
  labAgg.inFields.clear();
  labAggRenderFields();
  labAggSay("");
  labAggSync();
}

/** The form changed: what was missing may be there now, and everything that follows is redrawn. */
function labAggChanged() {
  labAggProblem(null);
  labAggSync();
}

function labAggInit(container) {
  const query = el("input", { type: "text", id: "lab-agg-query", class: "sl-ag-code", spellcheck: "false", autocomplete: "off", autocapitalize: "off", placeholder: "*", "aria-describedby": "lab-agg-query-hint" });
  query.value = "*";
  const examples = el("div", { class: "sl-cheats", id: "lab-agg-examples", role: "group", "aria-label": "Start from an example" });
  labAgg.options = labQueryOptions("lab-agg", labAggChanged);
  const options = labSearchGroup("Query options", "lab-agg-sum-options", ...labAgg.options.nodes,
    el("div", {}, el("h5", { class: "sl-sub" }, "Words in these text fields only"),
      el("div", { class: "sl-toggles", id: "lab-agg-in-fields" }),
      el("p", { class: "hint sl-note" }, "None ticked looks in every text field.")),
    el("div", {}, el("div", { class: "sl-toggles" }, el("label", { class: "sl-toggle" }, el("input", { type: "checkbox", id: "lab-agg-scores" }), "Scores")),
      el("p", { class: "hint sl-note" }, "Starts every row with the score of its document, as __score.")),
    el("div", { id: "lab-agg-timeout-option" },
      el("label", {}, "Time limit, ms", el("input", { type: "number", id: "lab-agg-timeout", placeholder: "none", min: "0", step: "1", inputmode: "numeric" })),
      el("p", { class: "hint sl-note" }, "The server stops a pipeline that takes longer and answers with an error. The page runs the pipeline up to each step in turn, and each run has this time. Blank means no limit.")));
  const top = el("section", { class: "card sl-query-card" },
    el("label", { class: "sl-q-label", for: "lab-agg-query" }, "Documents to start from (query)"),
    el("div", { class: "sl-ag-top" }, query, el("button", { type: "submit", class: "btn primary big", id: "lab-agg-go" }, "Run pipeline")),
    el("p", { class: "hint sl-note", id: "lab-agg-query-hint" }, "The same query language as in Search; * takes every document. The steps below run on them from top to bottom."),
    examples,
    options,
    labCurControls(),
    el("p", { class: "sl-ag-note", id: "lab-agg-about", hidden: true }),
    el("div", { class: "error", id: "lab-agg-problem", role: "alert", hidden: true }),
    el("div", { class: "sl-ag-status" },
      el("p", { id: "lab-agg-said", class: "muted", role: "status" }),
      el("div", { id: "lab-agg-flow", class: "sl-ag-flow-host" })));
  const add = el("section", { class: "card sl-ag-adder", "aria-label": "Add a step" },
    el("h3", { class: "card-title" }, "Add a step"),
    el("div", { id: "lab-agg-add", class: "sl-ag-kinds" }, Object.entries(LAB_AGG_KINDS).map(([kind, { title, what }]) => el("button", {
      type: "button", class: "sl-ag-kind", "data-kind": kind, "data-add-step": kind, onclick: () => labAggAdd(kind),
    }, el("strong", {}, title), el("span", {}, what)))),
    el("p", { class: "hint sl-note", id: "lab-agg-full", hidden: true }, `A pipeline has at most ${LAB_AGG_MAX_STEPS} steps. Remove one to add another.`));
  const form = el("form", { class: "sl-ag", id: "lab-agg-form", novalidate: true, onsubmit: (event) => { event.preventDefault(); if (labCur.on) labCurOpen(); else labAggRun(); } },
    top,
    el("div", { id: "lab-cur-host" }),
    el("p", { class: "sl-ag-note warn", id: "lab-agg-stale", hidden: true }, "You changed the pipeline since the last run. The rows below are from before the change; run it again."),
    el("div", { class: "sl-ag-note warn", id: "lab-agg-warnings", role: "status", hidden: true }),
    el("ol", { id: "lab-agg-steps", class: "sl-ag-steps", "aria-label": "Steps of the pipeline" }),
    el("div", { id: "lab-agg-empty" }, labSearchState("no-steps", "No steps yet", "Start from an example above, or add a first step below. Each step works on the rows of the one before it.")),
    add,
    el("details", { class: "card json-details" }, el("summary", {}, "Request JSON"), el("pre", { id: "lab-agg-json" })));
  form.addEventListener("input", labAggChanged);
  form.addEventListener("change", labAggChanged);
  container.append(form);
  labAggRenderFields();
  labAggSync();
  document.addEventListener("lab:index", labAggIndexChanged);
  document.addEventListener("lab:definition", labAggDefinition);
  document.addEventListener("dataset:auto", () => { labAggIndexChanged(); labAggDefinition(); });
}

labSections.push({
  id: "aggregate", page: "aggregate", title: "Aggregate", hint: "Build a pipeline over the documents of the chosen index and see the rows after each step.",
  init: labAggInit, shown() {},
});
