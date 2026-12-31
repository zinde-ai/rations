// "Words in fields" on the Search page: texts searched in chosen fields, one of their languages and an analyzer, and
// filters by the value of a field. All of it stands besides what the query box asks, and none of it is query syntax.
// It adds itself to the search form through `labSearchExtras` (see lab-search.js). Plain JavaScript, no build step.
"use strict";

/** The names ticked, the fields the filters offer (`names`, as `labQueryFields` gives them) and the filter rows. */
const labText = { ticked: new Set(), names: [], filters: null, next: 1 };

/** The name that stands for a field in all its languages: `description` for the version `description.en`. */
const labTextName = ({ name, language }) => (language ? name.slice(0, -language.length - 1) : name);

const labTextOptions = () => labText.names.map(({ name }) => el("option", { value: name }, name));

/** One filter: a field and its value. `read()` gives `{ filter }` (undefined when blank) or `{ problem, focus }`. */
function labTextFilterRow() {
  const field = el("select", { "data-field-filter": "field" }, labTextOptions());
  const value = el("input", { type: "text", id: `lab-text-filter-${labText.next++}`, "data-field-filter": "value", autocomplete: "off", spellcheck: "false" });
  const read = () => {
    const text = value.value.trim();
    const { name, type, separator } = labText.names.find((one) => one.name === field.value) || {};
    if (!text || !name) return {};
    if (type === "numeric") {
      const bound = { inclusive: Number(text) };
      return Number.isFinite(bound.inclusive) ? { filter: { range: { field: name, min: bound, max: bound } } }
        : { problem: `${name} is a number field, so its value must be a number.`, focus: value.id };
    }
    const values = type === "tag" ? text.split(separator).map((one) => one.trim()).filter(Boolean) : [text];
    return values.length ? { filter: { tag: { field: name, values } } } : {};
  };
  return { field, value, read, first: field, node: el("div", { class: "sl-ag-row" }, el("label", {}, "Field", field), el("label", {}, "is", value)) };
}

labSearchExtras.push({
  place: "lab-search-typed",
  build() {
    labText.filters = labAggRows("field filter", "+ Add a field filter", labTextFilterRow, () => labSearchChanged({ target: {} }));
    const group = labSearchGroup("Words in fields, and filters by value", "lab-search-sum-text",
      el("p", { class: "hint sl-note" }, "Finds the records that hold all of this and fit the query above. Keep * in the query to search by this alone."),
      el("label", {}, "Words", el("input", { type: "text", id: "lab-text-words", autocomplete: "off", spellcheck: "false" })),
      el("label", {}, "Should words (only raise the score)", el("input", { type: "text", id: "lab-text-should", autocomplete: "off", spellcheck: "false" })),
      el("div", {}, el("h5", { class: "sl-sub" }, "Look in (none ticked: every text field)"),
        el("div", { class: "sl-toggles", id: "lab-text-fields" })),
      el("div", { class: "sl-text-pair" },
        el("label", { id: "lab-text-language-label" }, "Language", el("select", { id: "lab-text-language" })),
        el("label", {}, "Analyzer of the words", el("select", { id: "lab-text-analyzer" }))),
      el("div", { id: "lab-text-filters" }, el("h5", { class: "sl-sub" }, "Only records where"), labText.filters.node,
        el("p", { class: "hint sl-note" }, "Several tags, separated as in the field, find records with any of them. For a range of numbers use Number filters.")));
    group.className = "sl-text";
    return group;
  },
  apply(body) {
    const filters = [];
    for (const row of labText.filters.rows) {
      const { filter, problem, focus } = row.read();
      if (problem) return { problem, focus };
      if (filter) filters.push(filter);
    }
    if (filters.length) body.field_filters = filters;
    // Both look in the same fields, in the same language and with the same analyzer.
    for (const [name, id] of [["text", "lab-text-words"], ["should", "lab-text-should"]]) {
      const words = $(id).value.trim();
      if (!words) continue;
      const text = body[name] = { words };
      if (labText.ticked.size) text.fields = [...labText.ticked];
      if ($("lab-text-language").value) text.language = $("lab-text-language").value;
      if ($("lab-text-analyzer").value) text.analyzer = analyzerRef($("lab-text-analyzer").value);
    }
    return null;
  },
  /** What names a field, a language or an analyzer that is gone leaves the form. */
  fields(def) {
    const all = labQueryFields(def?.fields);
    const known = labByName(all);
    const texts = all.filter((field) => field.type === "text");
    const names = [...new Set(texts.map(labTextName))];
    if (def) for (const name of [...labText.ticked]) if (!names.includes(name)) labText.ticked.delete(name);
    $("lab-text-fields").replaceChildren(...names.map((name) => {
      const box = el("input", { type: "checkbox", "data-text-field": name, checked: labText.ticked.has(name) });
      box.addEventListener("change", () => { if (box.checked) labText.ticked.add(name); else labText.ticked.delete(name); });
      return el("label", { class: "sl-toggle" }, box, name);
    }), ...(names.length ? [] : [el("span", { class: "muted sl-none" }, def ? `${labThis()} has no text fields.` : "The fields are not known yet.")]));

    const codes = [...new Set(texts.map((field) => field.language).filter(Boolean))];
    const language = $("lab-text-language");
    const chosen = language.value;
    language.replaceChildren(el("option", { value: "" }, "every language"), ...codes.map((code) => el("option", { value: code }, code)));
    if (codes.includes(chosen)) language.value = chosen;
    $("lab-text-language-label").hidden = codes.length === 0;
    analyzerOptions($("lab-text-analyzer"), def, [el("option", { value: "" }, "the one of each field")]);

    if (def && JSON.stringify(known) !== JSON.stringify(labText.names)) {
      labText.names = known;
      labText.filters.keep((row) => known.some(({ name }) => name === row.field.value));
      for (const { field } of labText.filters.rows) {
        const before = field.value;
        field.replaceChildren(...labTextOptions());
        field.value = before;
      }
    }
    $("lab-text-filters").hidden = !known.length;
  },
  sync() {
    const count = labText.filters.rows.filter((row) => row.value.value.trim()).length;
    const set = [$("lab-text-words").value.trim() && "words", $("lab-text-should").value.trim() && "should words", count && `${count} filter${count === 1 ? "" : "s"}`].filter(Boolean);
    $("lab-search-sum-text").textContent = set.join(", ") || "none";
  },
  reset() {
    labText.ticked.clear();
    labText.names = [];
    labText.filters.keep(() => false);
  },
  get numeric() { return labText.filters.rows.map((row) => row.value.id); },
});
