// The Suggestions page (section "suggestions"): one dictionary of strings, filled by hand or from a tag field of the
// chosen index, and tried as a type-ahead box. Talks to /api/lab/suggestions/*. The server cannot list the
// dictionaries, so the names used before are kept in `localStorage`. All text goes through text nodes and input
// values, never `innerHTML`.
"use strict";

const SUGGEST_MEMORY = "rations.playground.dictionaries";
/** How many names the browser remembers, the newest first. */
const SUGGEST_NAMES = 30;
/** The longest string a dictionary keeps, in characters; the server ignores a longer one without an error. */
const SUGGEST_LONGEST = 255;
/** The shortest prefix the server takes, in bytes. */
const SUGGEST_SHORTEST = 2;

/**
 * State of the page. `dataset` is the key of the dataset the name was made for ("" means none). `asked` and `sized`
 * number the questions for the suggestions and the size: an older answer is dropped. `busy` is true while a write runs.
 */
const suggest = { dataset: "", asked: 0, sized: 0, busy: false };

const suggestDict = () => $("sg-dict").value;
const suggestCount = (count, one) => `${fmt.int(count)} ${one}${count === 1 ? "" : "s"}`;
const suggestCall = (call, body) => api("POST", `/api/lab/suggestions/${call}`, body);

// ---------------------------------------------------------------- the dictionary

/** The name for a dataset: made of all its prefixes, so that no two datasets get the same one. */
function suggestDefaultName(dataset) {
  return `suggestions:${dataset.prefixes.map((prefix) => prefix.replace(/[\\,]/g, "\\$&")).join(",")}`;
}

/** The names used before, the newest first. */
function suggestNames() {
  try {
    const names = JSON.parse(localStorage.getItem(SUGGEST_MEMORY));
    return Array.isArray(names) ? names.filter((name) => typeof name === "string") : [];
  } catch (_) {
    return [];
  }
}

function suggestRemember(dict) {
  const names = [dict, ...suggestNames().filter((name) => name !== dict)].slice(0, SUGGEST_NAMES);
  try { localStorage.setItem(SUGGEST_MEMORY, JSON.stringify(names)); } catch (_) { /* no memory, nothing to offer */ }
  suggestDrawNames();
}

/** Offers the names used before, without the one in the box. */
function suggestDrawNames() {
  const names = suggestNames().filter((name) => name !== suggestDict());
  $("sg-used").replaceChildren(el("option", { value: "" }, "Choose…"), ...names.map((name) => el("option", { value: name }, name)));
  $("sg-used-label").hidden = !names.length;
}

/** Reads how many strings the dictionary has. A name that has some was used before. */
async function suggestReadSize() {
  const mine = ++suggest.sized;
  const dict = suggestDict();
  let size = "";
  let problem = "";
  if (dict) {
    try {
      const { len } = await suggestCall("len", { dict });
      size = suggestCount(len, "string");
      if (len && mine === suggest.sized) suggestRemember(dict);
    } catch (error) {
      problem = error.message;
    }
  } else {
    problem = "Give the dictionary a name.";
  }
  if (mine !== suggest.sized) return;
  $("sg-size").textContent = size;
  $("sg-size").hidden = !size;
  recordSay("sg-dict-problem", problem);
}

/** Another dictionary is named: what the page shows of the one before goes. */
function suggestDictChanged() {
  recordSay("sg-said", "");
  labClearError("suggestions");
  $("sg-size").hidden = true;
  $("sg-list").replaceChildren();
  suggestDrawNames();
  suggestSync();
  return Promise.all([suggestReadSize(), suggestAsk()]);
}

function suggestUse(dict) {
  $("sg-dict").value = dict;
  return suggestDictChanged();
}

// ---------------------------------------------------------------- the type-ahead box

/** The question the box asks: `{ body }`, or `{ problem }`. */
function suggestQuestion() {
  const body = { dict: suggestDict(), prefix: $("sg-prefix").value };
  const max = $("sg-max");
  const wrong = max.validity.badInput || !/^\d{0,9}$/.test(max.value) || max.value !== "" && Number(max.value) < 1;
  max.setAttribute("aria-invalid", String(wrong));
  if (!body.dict) return { problem: "Give the dictionary a name." };
  if (wrong) return { problem: "At most must be a whole number of 1 or more, or blank." };
  if (new TextEncoder().encode(body.prefix).length < SUGGEST_SHORTEST) return { problem: "Type at least two letters." };
  if (max.value !== "") body.max = Number(max.value);
  for (const name of ["fuzzy", "with_scores", "with_payloads", "trim"]) if ($(`sg-${name}`).checked) body[name] = true;
  return { body };
}

function suggestRow({ text, score, payload }) {
  return el("li", { class: "sg-row", "data-suggestion": text },
    el("strong", {}, text),
    score === null ? null : el("span", { class: "tag", "data-score": "" }, typeof score === "number" ? String(Number(score.toPrecision(4))) : score),
    payload === null ? null : el("span", { class: "muted", "data-payload": "" }, payload),
    el("button", {
      type: "button", class: "btn small danger", "aria-label": `Delete ${text}`, "aria-busy": String(suggest.busy),
      // The next row moves up under the pointer and the focus: a double click or a held Enter must not delete it too.
      onclick: (event) => { if (event.detail <= 1) suggestDelete(text); },
      onkeydown: (event) => { if (event.repeat) event.preventDefault(); },
    }, "Delete"));
}

/** Asks for what is typed. Each key press asks; only the answer to the last one is drawn. */
async function suggestAsk() {
  const mine = ++suggest.asked;
  const { body, problem } = suggestQuestion();
  let shown;
  if (problem) {
    shown = [el("li", { class: "muted", "data-none": "" }, problem)];
  } else {
    try {
      const { suggestions } = await suggestCall("get", body);
      shown = suggestions.length ? suggestions.map(suggestRow) : [el("li", { class: "muted", "data-none": "" }, "No string starts like this.")];
    } catch (error) {
      shown = [el("li", { class: "error", role: "alert" }, error.message)];
    }
  }
  if (mine === suggest.asked) $("sg-list").replaceChildren(...shown);
}

// ---------------------------------------------------------------- the writes

/** The string to add: `{ body }`, or `{ problem, focus }`. */
function suggestAddition() {
  const [text, score, payload] = ["sg-text", "sg-score", "sg-payload"].map($);
  const body = { dict: suggestDict(), text: text.value, score: Number(score.value) };
  if (!body.dict) return { problem: "Give the dictionary a name.", focus: $("sg-dict") };
  if (!body.text) return { problem: "Type the string to add.", focus: text };
  if ([...body.text].length > SUGGEST_LONGEST) return { problem: `A dictionary keeps no string of more than ${SUGGEST_LONGEST} characters.`, focus: text };
  if (score.value.trim() === "" || !Number.isFinite(body.score)) return { problem: "The score must be a number.", focus: score };
  if ($("sg-incr").checked) body.incr = true;
  if (payload.value) body.payload = payload.value;
  return { body };
}

/** The fill that is chosen: `{ body }`, or `{ problem, focus }`. */
function suggestFilling() {
  const [dict, field] = [suggestDict(), $("sg-field").value];
  if (!dict) return { problem: "Give the dictionary a name.", focus: $("sg-dict") };
  if (!field) return { problem: `The index ${lab.index} has no tag field.`, focus: $("sg-dict") };
  return { body: { dict, index: lab.index, field } };
}

/**
 * Runs one write at a time and reads the dictionary again, also after a failure: a fill that stops half way keeps what
 * it added. Resolves with the text to show, or undefined when it failed: the problem is then in the red box, or in a
 * toast when another dictionary was named meanwhile.
 */
async function suggestWrite(call, body, done) {
  if (suggest.busy) return undefined;
  suggest.busy = true;
  recordSay("sg-said", "");
  suggestSync();
  const here = () => body.dict === suggestDict();
  let said;
  let failed;
  try {
    const answer = await suggestCall(call, body);
    said = done(answer);
    if (answer.size) suggestRemember(body.dict);
  } catch (error) {
    failed = error;
  }
  if (here()) {
    if (failed) labShowError("suggestions", failed.message); else labClearError("suggestions");
    await Promise.all([suggestReadSize(), suggestAsk()]);
  }
  if (!here()) toast(`${body.dict}: ${failed ? failed.message : said}`, Boolean(failed));
  else if (!failed) recordSay("sg-said", said);
  suggest.busy = false;
  suggestSync();
  return said;
}

async function suggestAdd() {
  const { body, problem, focus } = suggestAddition();
  recordSay("sg-add-problem", problem);
  if (problem) { focus.focus(); return; }
  const typed = () => JSON.stringify([suggestDict(), $("sg-text").value, $("sg-score").value, $("sg-incr").checked, $("sg-payload").value]);
  const [sent, from] = [typed(), document.activeElement];
  const said = await suggestWrite("add", body, () => (body.incr ? `Added ${body.score} to the score of ${body.text}.` : `Added ${body.text}.`));
  // What was typed for the next string meanwhile stays, and so does the focus when it went elsewhere.
  if (!said || typed() !== sent) return;
  $("sg-text").value = "";
  $("sg-payload").value = "";
  suggestSync();
  if ([from, document.body].includes(document.activeElement)) $("sg-text").focus();
}

async function suggestFill() {
  const { body, problem, focus } = suggestFilling();
  recordSay("sg-fill-problem", problem);
  if (problem) { focus.focus(); return; }
  await suggestWrite("fill", body, ({ values, size }) => `Read ${suggestCount(values, "value")} of ${body.field}. The dictionary has ${suggestCount(size, "string")} now.`);
}

async function suggestDelete(text) {
  if (suggest.busy) return;
  const dict = suggestDict();
  const at = [...$("sg-list").children].findIndex((row) => row.dataset.suggestion === text);
  await suggestWrite("delete", { dict, text }, ({ deleted }) => (deleted ? `Deleted ${text}.` : `${text} was gone already.`));
  // The list was drawn again, so the pressed button is gone.
  if (dict === suggestDict() && document.activeElement === document.body) ($("sg-list").children[at]?.querySelector("button") || $("sg-prefix")).focus();
}

// ---------------------------------------------------------------- the page

/** Keeps the three "Request JSON" texts and the buttons in line with what is typed. */
function suggestSync() {
  for (const [id, { body, problem }] of [["sg-ask-json", suggestQuestion()], ["sg-add-json", suggestAddition()], ["sg-fill-json", suggestFilling()]]) {
    $(id).textContent = body ? JSON.stringify(body, null, 2) : `Nothing to send yet: ${problem}`;
  }
  for (const button of [$("sg-add-go"), $("sg-fill-go"), ...$("sg-list").querySelectorAll("button")]) button.setAttribute("aria-busy", String(suggest.busy));
}

/** Offers the tag fields of the chosen index; the chosen field stays when the index still has it. */
function suggestDrawFields() {
  const names = labQueryFields(picked.definition?.fields).filter((field) => field.type === "tag").map((field) => field.name);
  const select = $("sg-field");
  const chosen = select.value;
  select.replaceChildren(...names.map((name) => el("option", { value: name }, name)));
  if (names.includes(chosen)) select.value = chosen;
  $("sg-fill-set").hidden = !names.length;
  $("sg-fill-none").hidden = names.length > 0;
  $("sg-fill-none").textContent = `The index ${lab.index} has no tag field. Choose another index, or add one on the Datasets page.`;
  $("sg-fill-for").textContent = lab.index;
  recordSay("sg-fill-problem", "");
}

/** Follows the choice above the page: another dataset gets the dictionary named after it. */
function suggestFollow() {
  const dataset = picked.dataset ? datasetKey(picked.dataset) : "";
  suggestDrawFields();
  if (dataset !== suggest.dataset) {
    suggest.dataset = dataset;
    // Answers still on their way are about the dictionary before; on another page nothing asks again.
    suggest.asked += 1;
    suggest.sized += 1;
    $("sg-dict").value = dataset ? suggestDefaultName(picked.dataset) : "";
    recordSay("sg-said", "");
    labClearError("suggestions");
    $("sg-size").hidden = true;
    $("sg-list").replaceChildren();
  }
  suggestDrawNames();
  suggestSync();
  if (dataset && currentPage === "suggestions") { suggestReadSize(); suggestAsk(); }
}

function suggestInit(container) {
  const box = { type: "text", autocomplete: "off", autocapitalize: "off", spellcheck: "false" };
  const json = (id) => el("details", { class: "json-details rp-json" }, el("summary", {}, "Request JSON"), el("pre", { id }));
  const toggle = (id, text, title) => el("label", { class: "sl-toggle", title }, el("input", { type: "checkbox", id }), text);
  const problem = (id) => el("div", { id, class: "error", role: "alert", hidden: true });
  const form = (id, send, ...children) => el("form", { class: "card", id, novalidate: true, onsubmit: (event) => { event.preventDefault(); send(); } }, children);
  const used = el("select", { id: "sg-used", onchange: () => { if (used.value) { suggestUse(used.value); $("sg-dict").focus(); } } });
  const ask = form("sg-ask", suggestAsk,
    el("h3", { class: "card-title" }, "Type ahead"),
    el("label", { class: "sg-wide" }, "Start of a string", el("input", { ...box, id: "sg-prefix", "aria-controls": "sg-list" })),
    el("ul", { id: "sg-list", class: "sg-list", "aria-live": "polite", "aria-label": "Suggestions" }),
    el("div", { class: "inline" },
      el("label", {}, "At most", el("input", { type: "number", id: "sg-max", min: "1", step: "1", placeholder: "5" })),
      el("div", { class: "sl-toggles" },
        toggle("sg-fuzzy", "Fuzzy", "Also strings that are one typing error away"),
        toggle("sg-with_scores", "Scores", "Show the score each string is ranked by"),
        toggle("sg-with_payloads", "Payloads", "Show the payload of each string"),
        toggle("sg-trim", "Trim", "Leave out strings that score far below the best"))),
    el("p", { class: "hint" }, "Every key press asks the server; the best score comes first. The score shown is the one the server ranks by: it depends on what is typed."),
    json("sg-ask-json"));
  ask.addEventListener("input", () => { suggestSync(); suggestAsk(); });
  const add = form("sg-add", suggestAdd,
    el("h3", { class: "card-title" }, "Add a string"),
    el("label", { class: "sg-wide" }, "String", el("input", { ...box, id: "sg-text" })),
    el("div", { class: "inline" },
      el("label", {}, "Score", el("input", { type: "number", id: "sg-score", value: "1", step: "any" })),
      toggle("sg-incr", "Add to its score", "Add the score to the one the string has, instead of replacing it")),
    el("label", { class: "sg-wide" }, "Payload (optional)", el("input", { ...box, id: "sg-payload" })),
    el("p", { class: "hint" }, "A string that is there already gets the new score. It keeps its payload when you give none."),
    problem("sg-add-problem"),
    el("button", { type: "submit", class: "btn primary", id: "sg-add-go" }, "Add"),
    json("sg-add-json"));
  add.addEventListener("input", suggestSync);
  const fill = form("sg-fill", suggestFill,
    el("h3", { class: "card-title" }, "Fill from a tag field", el("span", { class: "sl-for", id: "sg-fill-for" })),
    el("p", { class: "muted", id: "sg-fill-none", hidden: true }),
    el("div", { id: "sg-fill-set" },
      el("p", { class: "hint" }, "Adds each different value of the field with score 1, also when the string has another score already."),
      el("div", { class: "inline" },
        el("label", {}, "Tag field", el("select", { id: "sg-field" })),
        el("button", { type: "submit", class: "btn primary", id: "sg-fill-go" }, "Fill")),
      problem("sg-fill-problem"),
      json("sg-fill-json")));
  fill.addEventListener("input", suggestSync);
  container.append(
    el("section", { class: "card", id: "sg-dict-card" },
      el("div", { class: "inline" },
        el("label", { class: "sl-grow" }, "Dictionary", el("input", { ...box, id: "sg-dict", oninput: suggestDictChanged })),
        el("label", { id: "sg-used-label", hidden: true }, "Used before", used),
        el("span", { class: "chip", id: "sg-size", role: "status", hidden: true })),
      el("p", { class: "hint" }, "A dictionary is made by the first string added to it. The name offered first belongs to the chosen dataset. The server cannot list dictionaries, so this browser remembers the names you used."),
      problem("sg-dict-problem"),
      el("p", { id: "sg-said", class: "ds-said", role: "status", hidden: true })),
    el("div", { class: "sg-grid" }, ask, el("div", { class: "sg-side" }, add, fill)));
  suggestDrawFields();
  suggestDrawNames();
  suggestSync();
  document.addEventListener("lab:index", suggestFollow);
  document.addEventListener("lab:indexes", suggestFollow); // the page was opened, or Refresh was pressed
}

labSections.push({
  id: "suggestions", page: "suggestions", title: "Suggestions", hint: "Fill a dictionary of strings, then try it as a box that completes what you type.",
  init: suggestInit,
});
