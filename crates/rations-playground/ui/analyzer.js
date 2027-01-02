// Analyzers: the page that shows which terms an analyzer makes of a text, and the pieces other pages use: the choice
// of an analyzer, the editor of a definition, and the list of an index's own analyzers in the form "New dataset".
// Talks to POST /api/lab/analyze. Plain JavaScript, no build step.
"use strict";

/** The analyzers every index knows. */
const ANALYZER_BUILTINS = [
  "english",
  "standard",
  "keyword",
  "spanish",
  "german",
  "french",
  "italian",
  "portuguese",
  "russian",
  "turkish",
  "arabic",
  "danish",
  "dutch",
  "finnish",
  "hungarian",
  "norwegian",
  "romanian",
  "swedish",
  "tamil",
  "chinese",
  "japanese",
  "korean",
];

/** The languages an index can have: the analyzers that are made for one. */
const ANALYZER_LANGUAGES = ANALYZER_BUILTINS.filter((name) => name !== "standard" && name !== "keyword");

/** The tokenizers: the name the server takes, plain words, the inputs each needs (`ANALYZER_PARTS`) and what it does. */
const ANALYZER_TOKENIZERS = [
  { kind: "standard", label: "words", parts: [], hint: "Cuts the text at white space and punctuation." },
  { kind: "keyword", label: "whole text", parts: [], hint: "Keeps the whole text as one term." },
  { kind: "edge_ngram", label: "starts of words", parts: ["min", "max"], hint: "The first letters of each word, for search as you type: sh, sho, shoe." },
  { kind: "ngram", label: "parts of words", parts: ["min", "max"], hint: "Every run of letters inside a word, to find a word by any part of it." },
  { kind: "regex_split", label: "split at a pattern", parts: ["pattern"], hint: "What the pattern matches separates the terms." },
  { kind: "regex_capture", label: "find a pattern", parts: ["pattern", "group"], hint: "Each match of the pattern is a term. A group number keeps only that part of the match." },
];

/** The inputs of the tokenizers: label and attributes. */
const ANALYZER_PARTS = {
  min: ["Shortest, letters", { type: "number", min: "1", step: "1", value: "2" }],
  max: ["Longest, letters", { type: "number", min: "1", step: "1", value: "4" }],
  pattern: ["Pattern (regular expression)", { type: "text", placeholder: "[-_/]+", autocomplete: "off", autocapitalize: "off", spellcheck: "false" }],
  group: ["Group (blank: whole match)", { type: "number", min: "0", step: "1" }],
};

/** The filters, in the order in which they run: the name the server takes and plain words. */
const ANALYZER_FILTERS = [
  ["lowercase", "lower case"], ["english_stopwords", "drop English stopwords"], ["fold_accents", "fold Latin accents"], ["english_stem", "add English stems"],
];

// ---------------------------------------------------------------- pieces for other pages

/** A definition in short words: "starts of words, 2 to 4, lower case". */
function analyzerWords({ tokenizer, filters }) {
  const [kind, given] = typeof tokenizer === "string" ? [tokenizer, {}] : Object.entries(tokenizer || {})[0] || ["", {}];
  const out = [ANALYZER_TOKENIZERS.find((one) => one.kind === kind)?.label || kind];
  if (given.min !== undefined) out.push(`${given.min} to ${given.max}`);
  if (given.pattern !== undefined) out.push(given.pattern);
  if (given.group) out.push(`group ${given.group}`);
  return [...out, ...(filters || []).map((name) => ANALYZER_FILTERS.find(([each]) => each === name)?.[1] || name)].join(", ");
}

/**
 * Fills a choice of analyzers: `lead` (options), the built-in ones, those of `index` (its definition, or null), then `more`.
 * The choice stays when it is still there, else it is the first option; returns whether it changed.
 */
function analyzerOptions(select, index, lead = [], more = []) {
  const before = select.value;
  const own = (index?.analyzers || []).map(({ name }) => el("option", { value: `index:${name}` }, name));
  select.replaceChildren(...lead,
    el("optgroup", { label: "Built in" }, ANALYZER_BUILTINS.map((name) => el("option", { value: `builtin:${name}` }, name))),
    ...(own.length ? [el("optgroup", { label: `Of the index ${index.name}` }, own)] : []), ...more);
  if ([...select.options].some((option) => option.value === before)) select.value = before;
  else select.selectedIndex = 0;
  return select.value !== before;
}

/** The analyzer that a value of such a choice names, as the server takes it. */
function analyzerRef(value) {
  const name = value.slice(value.indexOf(":") + 1);
  return value.startsWith("builtin:") ? { builtin: name } : { index: { index: lab.index, name } };
}

/** The editor of a definition: `node`, and `read()`, which gives `{ definition }` or `{ problem, focus }`. `id` starts the ids. */
function analyzerDefinition(id) {
  const tokenizer = el("select", { id: `${id}-tokenizer` }, ANALYZER_TOKENIZERS.map(({ kind, label }) => el("option", { value: kind }, `${label} (${kind})`)));
  const inputs = Object.fromEntries(Object.entries(ANALYZER_PARTS).map(([part, [, attrs]]) => [part, el("input", { ...attrs, id: `${id}-${part}` })]));
  const labels = Object.entries(inputs).map(([part, input]) => el("label", { "data-part": part }, ANALYZER_PARTS[part][0], input));
  const filters = ANALYZER_FILTERS.map(([name]) => el("input", { type: "checkbox", id: `${id}-${name}`, checked: name === "lowercase" }));
  const hint = el("p", { class: "hint sl-note" });
  const chosen = () => ANALYZER_TOKENIZERS.find(({ kind }) => kind === tokenizer.value);
  const show = () => {
    for (const label of labels) label.hidden = !chosen().parts.includes(label.dataset.part);
    hint.textContent = chosen().hint;
  };
  tokenizer.addEventListener("input", show);
  show();
  const read = () => {
    const { kind, parts } = chosen();
    const given = {};
    for (const part of parts) {
      const typed = inputs[part].value.trim();
      if (part === "pattern") given.pattern = inputs.pattern.value;
      else if (typed || part !== "group" || inputs.group.validity.badInput) {
        if (!/^\d{1,9}$/.test(typed)) return { problem: `${ANALYZER_PARTS[part][0].split(/[,( ]/)[0]} must be a whole number.`, focus: inputs[part] };
        given[part] = Number(typed);
      }
    }
    return { definition: { tokenizer: parts.length ? { [kind]: given } : kind, filters: ANALYZER_FILTERS.map(([name]) => name).filter((_, i) => filters[i].checked) } };
  };
  const node = el("div", { class: "an-def" },
    el("div", { class: "an-parts" }, el("label", {}, "How the text is cut", tokenizer), labels), hint,
    el("div", { class: "sl-toggles", role: "group", "aria-label": "What happens to the terms, in this order" },
      ANALYZER_FILTERS.map(([, label], i) => el("label", { class: "sl-toggle" }, filters[i], label))));
  return { node, read };
}

/**
 * The analyzers a new index defines. `choices()` lists them as the field editor takes them (`value` stays while the
 * name is typed), `read()` gives `{ analyzers }` or `{ problem }`, and `clear()` removes them. `changed` runs when a row
 * was added or removed.
 */
function analyzerList(changed) {
  let next = 1;
  const list = labAggRows("analyzer", "+ Add an analyzer", () => {
    const id = `ds-analyzer-${next++}`;
    const name = el("input", { type: "text", id: `${id}-name`, placeholder: "prefixes", autocomplete: "off", spellcheck: "false" });
    const def = analyzerDefinition(id);
    return { id, name, def, first: name, node: el("div", { class: "an-own", "data-own-analyzer": "" }, el("label", {}, "Analyzer name", name), def.node) };
  }, changed);
  const read = () => {
    const analyzers = [];
    for (const { name, def } of list.rows) {
      const { definition, problem } = def.read();
      if (!name.value.trim()) return { problem: "Give your analyzer a name." };
      if (problem) return { problem: `Analyzer ${name.value.trim()}: ${problem}` };
      analyzers.push({ name: name.value.trim(), definition });
    }
    return { analyzers };
  };
  return { node: list.node, read, clear: () => list.keep(() => false), choices: () => list.rows.map(({ id, name }) => ({ value: id, name: name.value.trim() })) };
}

// ---------------------------------------------------------------- the page

/** `own` is the editor of a definition typed on the page; `seq` numbers the calls: an older answer is dropped. */
const analyzerPage = { own: null, seq: 0 };

/** The body of the call, or `{ problem, focus }`. */
function analyzerBody() {
  const { value } = $("an-pick");
  const text = $("an-text").value;
  if (value !== "own") return { body: { analyzer: analyzerRef(value), text } };
  const { definition, problem, focus } = analyzerPage.own.read();
  return problem ? { problem, focus } : { body: { analyzer: { inline: definition }, text } };
}

/** The text, the analyzer or the index changed: what the page shows is of others. */
function analyzerForget() {
  analyzerPage.seq += 1;
  labClearError("analyzer");
  recordSay("an-problem", "");
  $("an-result").replaceChildren();
  $("an-own").hidden = $("an-pick").value !== "own";
  const { body, problem } = analyzerBody();
  $("an-json").textContent = body ? JSON.stringify(body, null, 2) : `Nothing to send yet: ${problem}`;
}

/** Offers the analyzers of the chosen index, once its definition is read. */
function analyzerFill() {
  const index = labIdx.details.get(lab.index);
  if (lab.index && !index && !labIdx.failed.has(lab.index)) return;
  if (analyzerOptions($("an-pick"), index, [], [el("option", { value: "own" }, "your own…")])) analyzerForget();
}

async function analyzerRun() {
  analyzerForget();
  const { body, problem, focus } = analyzerBody();
  recordSay("an-problem", problem);
  if (problem) { focus.focus(); return; }
  const mine = analyzerPage.seq;
  try {
    const { terms } = await api("POST", "/api/lab/analyze", body);
    if (mine === analyzerPage.seq) $("an-result").replaceChildren(analyzerTable(terms, body.text));
  } catch (error) {
    if (mine === analyzerPage.seq) labShowError("analyzer", error.message);
  }
}

/** The terms as a table; the server counts the place of a word in bytes. */
function analyzerTable(terms, text) {
  if (!terms.length) return labEmpty("No terms", "The analyzer leaves nothing of this text, so no search finds it by a word.");
  const bytes = new TextEncoder().encode(text);
  return el("div", { class: "table-wrap" }, el("table", { id: "an-terms" },
    el("thead", {}, el("tr", {}, ["Position", "Term", "Made of", "Bytes"].map((name) => el("th", { scope: "col" }, name)))),
    el("tbody", {}, terms.map((term) => el("tr", {}, el("td", { class: "num" }, term.position), el("td", {}, el("code", {}, term.text)),
      el("td", {}, new TextDecoder().decode(bytes.slice(term.start, term.end))), el("td", { class: "muted" }, `${term.start}–${term.end}`))))));
}

function analyzerInit(container) {
  analyzerPage.own = analyzerDefinition("an-own");
  const text = el("textarea", { id: "an-text", rows: "3" });
  text.value = "Running shoes";
  container.append(el("div", { class: "an-grid" },
    el("form", { class: "card an-form", id: "an-form", novalidate: true, oninput: analyzerForget, onsubmit: (event) => { event.preventDefault(); analyzerRun(); } },
      el("label", {}, "Text", text),
      el("label", {}, "Analyzer", el("select", { id: "an-pick" })),
      el("div", { id: "an-own", hidden: true }, analyzerPage.own.node),
      el("div", { class: "error", id: "an-problem", role: "alert", hidden: true }),
      el("button", { type: "submit", class: "btn primary", id: "an-go" }, "Show terms")),
    el("section", { class: "card", "aria-live": "polite" },
      el("h3", { class: "card-title" }, "Terms"),
      el("p", { class: "hint" }, "What the index stores for the text. Terms with the same position come from the same word; + marks the stem of a word."),
      el("div", { id: "an-result" }),
      el("details", { class: "json-details" }, el("summary", {}, "Request JSON"), el("pre", { id: "an-json" })))));
  analyzerFill();
  analyzerForget();
  document.addEventListener("lab:index", analyzerForget);
  document.addEventListener("lab:definition", analyzerFill);
}

labSections.push({
  id: "analyzer", page: "analyzer", title: "Analyzer", needsDataset: false, init: analyzerInit,
  hint: "An analyzer cuts a text into the terms that a search looks for. Type a text and see its terms.",
});
