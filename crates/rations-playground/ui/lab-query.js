// What the Search and the Aggregate page share about a query: the fields of the chosen index that examples and
// hints name, and the options that say how a query is read (exact words, dialect, the values of its $names).
// It also adds two option groups to the search form (through `labSearchExtras`, see lab-search.js): those
// options, and the number filters. All text goes through `textContent` or text nodes, never `innerHTML`.
"use strict";

// ---------------------------------------------------------------- the fields of the index

/** The fields a query can name, under their query names (the alias, else the hash field): `{ name, hashField, type, sortable, separator, language }`. */
function labQueryFields(fields) {
  return (fields || []).filter((field) => !field.no_index)
    .map(({ name, alias, type, sortable, separator, language }) => ({ name: alias || name, hashField: name, type, sortable, separator: separator || ",", language }));
}

/** The first of the fields of each name. */
function labByName(fields) {
  return fields.filter(({ name }, at) => fields.findIndex((one) => one.name === name) === at);
}

/**
 * The fields examples and hints use: the first of each type, and all numeric ones. Only names that every
 * expression can hold as they are; a type without such a field is undefined.
 */
function labQueryExampleFields(fields) {
  const plain = labQueryFields(fields).filter((field) => /^[A-Za-z_][A-Za-z0-9_]*$/.test(field.name));
  const first = (type) => plain.find((field) => field.type === type);
  return { text: first("text"), tag: first("tag"), numbers: plain.filter((field) => field.type === "numeric") };
}

// ---------------------------------------------------------------- how a query is read

/**
 * The options that say how a query is read. `prefix` starts the ids of the controls; `changed()` runs when a
 * row was added or removed. Gives `nodes` (the controls), `read()` (the names for the request body, or
 * `{ problem, focus }` with the input at fault), `inputs()` (those that can be at fault) and `words()`
 * (a list of what is set, for the tag of the group).
 */
function labQueryOptions(prefix, changed) {
  const verbatim = el("input", { type: "checkbox", id: `${prefix}-verbatim` });
  const dialect = el("select", { id: `${prefix}-dialect` }, el("option", { value: "" }, "default (1)"),
    [1, 2, 3, 4].map((n) => el("option", { value: String(n) }, String(n))));
  let next = 1;
  const params = labAggRows("value", "+ Add a value", () => {
    const attrs = { type: "text", autocomplete: "off", autocapitalize: "off", spellcheck: "false" };
    const name = el("input", { ...attrs, id: `${prefix}-param-${next++}`, "data-param": "name", placeholder: "low" });
    const value = el("input", { ...attrs, "data-param": "value", placeholder: "10" });
    return { name, value, first: name, node: el("div", { class: "sl-ag-row sl-qo-row" }, el("label", {}, "Name", name), el("label", {}, "Value", value)) };
  }, changed);
  const nodes = [
    el("div", {}, el("div", { class: "sl-toggles" }, el("label", { class: "sl-toggle" }, verbatim, "Exact words")),
      el("p", { class: "hint sl-note" }, "Finds the words as you typed them, without their other forms: run does not find running.")),
    el("div", {}, el("label", {}, "Dialect", dialect),
      el("p", { class: "hint sl-note" }, "The version of the query language that reads the query. $names need 2 or later.")),
    el("div", {}, el("h5", { class: "sl-sub" }, "Values for the $names of the query"), params.node,
      el("p", { class: "hint sl-note" }, "Write $low in the query where a tag or a bound of a range stands, and give low its value here.")),
  ];
  const read = () => {
    const values = new Map();
    for (const row of params.rows) {
      const name = row.name.value.trim().replace(/^\$/, "");
      if (!name && row.value.value === "") continue;
      if (!name) return { problem: "Give the value a name, or remove its row.", focus: row.name };
      if (values.has(name)) return { problem: `There are two values for $${name}.`, focus: row.name };
      values.set(name, row.value.value);
    }
    const options = {};
    if (values.size) options.params = Object.fromEntries(values);
    if (dialect.value) options.dialect = Number(dialect.value);
    if (verbatim.checked) options.verbatim = true;
    return { options };
  };
  const words = () => {
    const count = Object.keys(read().options?.params || {}).length;
    return [verbatim.checked && "exact words", dialect.value && `dialect ${dialect.value}`,
      count && `${count} value${count === 1 ? "" : "s"}`].filter(Boolean);
  };
  return { nodes, read, words, inputs: () => params.rows.map((row) => row.name) };
}

// ---------------------------------------------------------------- the two groups of the search form

/** The options of the search form, and the rows of its number filters. Both are built with the form. */
const labSearchMore = { options: null, filters: null, names: [], next: 1 };

/** A row was added or removed. */
function labSearchMoreChanged() {
  labSearchChanged({ target: {} });
}

/** One number filter: a field and two bounds, each of which can leave its own value out. */
function labSearchFilterRow() {
  const id = `lab-search-filter-${labSearchMore.next++}`;
  const field = el("select", { "data-filter": "field" }, labSearchMore.names.map((name) => el("option", { value: name }, name)));
  const bound = (key, label) => {
    const input = el("input", { type: "number", id: `${id}-${key}`, "data-filter": key, step: "any", placeholder: "any", inputmode: "decimal" });
    const open = el("input", { type: "checkbox", "data-filter": `${key}-open` });
    const read = () => {
      const text = input.value.trim();
      if (input.validity.badInput || !Number.isFinite(Number(text))) return { problem: `${label} must be a number.`, focus: input.id };
      return text === "" ? {} : { bound: { [open.checked ? "exclusive" : "inclusive"]: Number(text) } };
    };
    return { input, read, node: el("div", {}, el("label", {}, label, input), el("label", { class: "check", title: "Leave the number itself out" }, open, "exclusive")) };
  };
  const [min, max] = [bound("min", "From"), bound("max", "To")];
  return { field, min, max, first: field,
    node: el("div", { class: "sl-ag-row sl-qo-row" }, el("label", { class: "sl-qo-field" }, "Field", field), min.node, max.node) };
}

labSearchExtras.push({
  build() {
    labSearchMore.filters = labAggRows("filter", "+ Add a filter", labSearchFilterRow, labSearchMoreChanged);
    return labSearchGroup("Number filters", "lab-search-sum-filters",
      el("div", { id: "lab-search-filters" }, labSearchMore.filters.node),
      el("p", { class: "hint sl-note", id: "lab-search-filters-note" }));
  },
  apply(body) {
    const filters = [];
    for (const row of labSearchMore.filters.rows) {
      const [min, max] = [row.min.read(), row.max.read()];
      if (min.problem || max.problem) return min.problem ? min : max;
      if (min.bound || max.bound) filters.push({ field: row.field.value, min: min.bound, max: max.bound });
    }
    if (filters.length) body.filters = filters;
    return null;
  },
  /** Only numeric fields can be filtered; a filter of a field that is gone leaves the form. */
  fields(def) {
    const { filters } = labSearchMore;
    const names = labByName(labQueryFields(def?.fields).filter((field) => field.type === "numeric")).map((field) => field.name);
    if (def && JSON.stringify(names) !== JSON.stringify(labSearchMore.names)) {
      labSearchMore.names = names;
      filters.keep((row) => names.includes(row.field.value));
      for (const { field } of filters.rows) {
        const chosen = field.value;
        field.replaceChildren(...names.map((name) => el("option", { value: name }, name)));
        field.value = chosen;
      }
    }
    $("lab-search-filters").hidden = !def || !names.length;
    $("lab-search-filters-note").textContent = !lab.index ? "Choose an index first."
      : !def ? (labSearch.defFailed ? "The fields of this index could not be read." : "Reading the fields…")
        : names.length ? "Keeps the documents whose number is in the range, besides what the query asks. A blank end does not limit; exclusive leaves the number itself out."
          : `${labThis()} has no numeric fields.`;
  },
  sync() {
    const count = labSearchMore.filters.rows.filter((row) => row.min.input.value || row.max.input.value).length;
    $("lab-search-sum-filters").textContent = count ? `${count} filter${count === 1 ? "" : "s"}` : "none";
  },
  reset() {
    labSearchMore.names = [];
    labSearchMore.filters.keep(() => false);
  },
  get numeric() { return labSearchMore.filters.rows.flatMap((row) => [row.min.input.id, row.max.input.id]); },
});

labSearchExtras.push({
  build() {
    labSearchMore.options = labQueryOptions("lab-search", labSearchMoreChanged);
    return labSearchGroup("How the query is read", "lab-search-sum-read", ...labSearchMore.options.nodes);
  },
  apply(body) {
    const read = labSearchMore.options.read();
    if (read.problem) return { problem: read.problem, focus: read.focus.id };
    Object.assign(body, read.options);
    return null;
  },
  sync() { $("lab-search-sum-read").textContent = labSearchMore.options.words().join(", ") || "default"; },
  get numeric() { return labSearchMore.options.inputs().map((input) => input.id); },
});
