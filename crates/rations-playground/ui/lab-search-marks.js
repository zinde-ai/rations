// The matched-word marks and the summaries of the Search page. It adds one option
// section to the search form (through `labSearchExtras`, see lab-search.js) and draws marked text.
//
// "Mark matched words" asks the server to wrap each matched word in two private-use characters
// (U+E000 before, U+E001 after). The page splits the answer at those characters and builds `<mark>`
// elements from the parts, so text is only ever put on the page as text: a document that holds `<b>` or
// `<script>` shows those characters and creates no element. "Show summaries" asks for short pieces of
// each field around the matches. Both apply to text, so with "Keys only" they are switched off.
"use strict";

/** Put before a matched word by the server. A private-use character no ordinary text holds. */
const LAB_MARK_OPEN = "\ue000";

/** Put after a matched word by the server. */
const LAB_MARK_CLOSE = "\ue001";

/** The largest number the engine takes for the pieces and the length of a summary (a 32-bit number). */
const LAB_MARK_MAX_NUMBER = 4294967295;

/** What the marks and summaries section knows: the text fields ticked for each, by name. */
const labMarks = { highlight: new Set(), summary: new Set(), plainValue: labSearch.value };

/**
 * Cuts a text into parts at the two marker characters: `{ text, kind }` with `kind` "mark" (a matched
 * word), "text" (anything else) or, when `marking` is false, "esc" (a marker character that is just
 * part of the text, drawn as its name so it is visible). With `marking`, a marker that has no partner
 * (a second open inside a match, a close with nothing open) is dropped, a match that is never closed
 * runs to the end, and a match with no text in it is left out.
 */
function labMarksParts(text, marking) {
  const parts = [];
  let open = false;
  let buffer = "";
  const flush = () => {
    if (buffer) parts.push({ text: buffer, kind: open ? "mark" : "text" });
    buffer = "";
  };
  for (const char of text) {
    if (char !== LAB_MARK_OPEN && char !== LAB_MARK_CLOSE) {
      buffer += char;
    } else if (!marking) {
      flush();
      parts.push({ text: char === LAB_MARK_OPEN ? "U+E000" : "U+E001", kind: "esc" });
    } else if (char === LAB_MARK_OPEN && !open) {
      flush();
      open = true;
    } else if (char === LAB_MARK_CLOSE && open) {
      flush();
      open = false;
    }
  }
  flush();
  return parts;
}

/** The nodes of some parts, cut after `max` characters of text (with "…" when something was left out). */
function labMarksNodes(parts, max) {
  const nodes = [];
  let left = max;
  for (const part of parts) {
    if (left <= 0) {
      nodes.push("…");
      return nodes;
    }
    const cut = part.kind === "esc" || part.text.length <= left ? part.text : labSearchCut(part.text, left);
    if (cut) nodes.push(labMarksNode(part.kind, cut));
    left -= cut.length;
    if (cut.length < part.text.length) {
      nodes.push("…");
      return nodes;
    }
  }
  return nodes;
}

/** One node of a part: text stays a text node; a match is a `mark`; a stray marker character is named. */
function labMarksNode(kind, text) {
  if (kind === "mark") return el("mark", { class: "sl-mark" }, text);
  if (kind === "esc") return el("span", { class: "sl-esc", title: "A private-use character that is part of the text" }, text);
  return document.createTextNode(text);
}

/**
 * The node for one field value. Text without the marker characters is drawn as before; text with them is
 * drawn with `mark` elements when the search asked for marks, and with the characters named when it did not.
 */
function labMarksValue(text) {
  if (!text.includes(LAB_MARK_OPEN) && !text.includes(LAB_MARK_CLOSE)) return labMarks.plainValue(text);
  const marking = Boolean(labSearch.sent && labSearch.sent.highlight);
  const parts = labMarksParts(text, marking);
  const length = parts.reduce((sum, part) => sum + part.text.length, 0);
  if (length === 0) return el("span", { class: "muted" }, "(empty)");
  if (length <= LAB_SEARCH_CLIP) return el("span", { class: "sl-val" }, labMarksNodes(parts, Infinity));
  const body = el("span", { class: "sl-val" }, labMarksNodes(parts, LAB_SEARCH_CLIP));
  const button = el("button", { type: "button", class: "sl-more", "aria-expanded": "false" }, "show more");
  button.addEventListener("click", () => {
    const open = button.getAttribute("aria-expanded") !== "true";
    body.replaceChildren(...labMarksNodes(parts, open ? Infinity : LAB_SEARCH_CLIP));
    button.textContent = open ? "show less" : "show more";
    button.setAttribute("aria-expanded", String(open));
  });
  return el("span", { class: "sl-clip" }, body, button);
}

labSearch.value = labMarksValue;

// ---------------------------------------------------------------- the controls

/** The text fields a query can name, in the order the index has them. */
function labMarksTexts(def) {
  return labQueryFields(def?.fields).filter((field) => field.type === "text");
}

/** The ticked fields, in the order the index has them. */
function labMarksChosen(set) {
  return labMarksTexts(labSearch.def).filter((field) => set.has(field.name));
}

/**
 * The names under which the answer to `body` shows a field. The server marks and cuts by these: the hash field, or
 * with "Fields to return" the names given there. A field that is not returned keeps its query name, so that the
 * request still names a field and the server does not mark all the others.
 */
function labMarksShown(field, body) {
  if (!body.return_fields) return [field.hashField];
  const reads = (name) => labSearch.def.fields.find((one) => (one.alias || one.name) === name)?.name || name;
  const shown = body.return_fields.filter(({ name }) => reads(name) === field.hashField).map(({ name, alias }) => alias || name);
  return shown.length ? shown : [field.name];
}

/**
 * The fields a request names: the ticked ones, or every text field when none is ticked. They are always
 * named, because the server treats a part that names fields as the only one to touch them: marking all
 * fields next to a summary of one field would leave the other fields unmarked. Empty while the fields of
 * the index are not known (the server then uses its own default).
 */
function labMarksSent(set, body) {
  const chosen = labMarksChosen(set);
  const fields = chosen.length ? chosen : labMarksTexts(labSearch.def);
  return [...new Set(fields.flatMap((field) => labMarksShown(field, body)))];
}

/** Fills one list of text-field boxes. */
function labMarksRenderFields(id, set, attribute, def) {
  const texts = labByName(labMarksTexts(def));
  for (const name of [...set]) if (def && !texts.some((field) => field.name === name)) set.delete(name);
  const boxes = texts.map((field) => {
    const box = el("input", { type: "checkbox", [attribute]: field.name, checked: set.has(field.name) });
    box.addEventListener("change", () => { if (box.checked) set.add(field.name); else set.delete(field.name); });
    return el("label", { class: "sl-toggle" }, box, field.name);
  });
  const none = !lab.index ? "Choose an index first." : def ? `${labThis()} has no text fields.`
    : labSearch.defFailed ? "The fields of this index could not be read." : "Reading the fields…";
  $(id).replaceChildren(...(boxes.length ? boxes : [el("span", { class: "muted sl-none" }, none)]));
}

/** The words for the little tag of a group: off, how many fields, or why it cannot be used. */
function labMarksTag(on, set, every) {
  if ($("lab-search-keys-only").checked) return "keys only";
  if (!on) return "off";
  const chosen = labMarksChosen(set);
  return chosen.length ? `${chosen.length} field${chosen.length === 1 ? "" : "s"}` : every;
}

function labMarksBuild() {
  const marks = el("input", { type: "checkbox", id: "lab-search-hl" });
  const summaries = el("input", { type: "checkbox", id: "lab-search-sm" });
  const number = (id, label, placeholder) => el("label", {}, label,
    el("input", { type: "number", id, placeholder, min: "0", step: "1", inputmode: "numeric" }));
  return el("section", { class: "sl-opt", id: "lab-search-marks" },
    el("h4", {}, "Words in the results"),
    el("div", { class: "sl-toggles" },
      el("label", { class: "sl-toggle", title: "Wrap each matched word so it can be drawn highlighted" }, marks, "Mark matched words"),
      el("label", { class: "sl-toggle", title: "Cut each text field down to short pieces around the matches" }, summaries, "Show summaries")),
    el("span", { class: "hint sl-note", id: "lab-search-marks-note", hidden: true },
      "Keys only returns no text, so there is nothing to mark or cut."),
    labSearchGroup("Marking", "lab-search-sum-hl",
      el("fieldset", { class: "sl-fieldset", id: "lab-search-hl-set" },
        el("legend", { class: "hint" }, "Mark the matched words in these text fields. None ticked marks every text field."),
        el("div", { class: "sl-toggles", id: "lab-search-hl-fields" })),
      el("span", { class: "hint sl-note" }, "Text that itself holds the private characters U+E000 or U+E001 is marked as well.")),
    labSearchGroup("Summaries", "lab-search-sum-sm",
      el("fieldset", { class: "sl-fieldset", id: "lab-search-sm-set" },
        el("legend", { class: "hint" }, "Cut these fields down. None ticked cuts every text field."),
        el("div", { class: "sl-toggles", id: "lab-search-sm-fields" }),
        el("div", { class: "sl-pair sl-marks-pair" },
          number("lab-search-sm-frags", "Pieces per field", "default"),
          number("lab-search-sm-len", "Words per piece", "default")),
        el("label", { class: "sl-marks-sep" }, "Between pieces",
          el("input", { type: "text", id: "lab-search-sm-sep", placeholder: "default", autocomplete: "off", spellcheck: "false" })),
        el("span", { class: "hint sl-note" }, "Blank uses the default. 0 pieces leaves no text. The separator is shown as plain text.")))
  );
}

/** Adds the highlight and summary parts to a request body; returns a problem for a wrong number, else nothing. */
function labMarksApply(body) {
  if ($("lab-search-keys-only").checked) return null;
  let summary = null;
  if ($("lab-search-sm").checked) {
    const frags = labSearchWhole("lab-search-sm-frags", "The pieces per field", LAB_MARK_MAX_NUMBER);
    if (frags.problem) return { problem: frags.problem, focus: "lab-search-sm-frags" };
    const len = labSearchWhole("lab-search-sm-len", "The words per piece", LAB_MARK_MAX_NUMBER);
    if (len.problem) return { problem: len.problem, focus: "lab-search-sm-len" };
    summary = {};
    const fields = labMarksSent(labMarks.summary, body);
    if (fields.length) summary.fields = fields;
    if (frags.value !== undefined) summary.frags = frags.value;
    if (len.value !== undefined) summary.len = len.value;
    const separator = $("lab-search-sm-sep").value;
    if (separator !== "") summary.separator = separator;
  }
  if ($("lab-search-hl").checked) {
    const highlight = { open: LAB_MARK_OPEN, close: LAB_MARK_CLOSE };
    const fields = labMarksSent(labMarks.highlight, body);
    if (fields.length) highlight.fields = fields;
    body.highlight = highlight;
  }
  if (summary) body.summarize = summary;
  return null;
}

/** Keeps the little tags and the switched-off look of the groups up to date. */
function labMarksSync() {
  const keysOnly = $("lab-search-keys-only").checked;
  const [marks, summaries] = [$("lab-search-hl"), $("lab-search-sm")];
  marks.disabled = keysOnly;
  summaries.disabled = keysOnly;
  $("lab-search-marks-note").hidden = !keysOnly;
  $("lab-search-hl-set").disabled = keysOnly || !marks.checked;
  $("lab-search-sm-set").disabled = keysOnly || !summaries.checked;
  $("lab-search-sum-hl").textContent = labMarksTag(marks.checked, labMarks.highlight, "all text fields");
  $("lab-search-sum-sm").textContent = labMarksTag(summaries.checked, labMarks.summary, "all text fields");
}

labSearchExtras.push({
  build: labMarksBuild,
  apply: labMarksApply,
  sync: labMarksSync,
  numeric: ["lab-search-sm-frags", "lab-search-sm-len"],
  fields(def) {
    labMarksRenderFields("lab-search-hl-fields", labMarks.highlight, "data-hl-field", def);
    labMarksRenderFields("lab-search-sm-fields", labMarks.summary, "data-sm-field", def);
  },
  reset() {
    labMarks.highlight.clear();
    labMarks.summary.clear();
  },
});
