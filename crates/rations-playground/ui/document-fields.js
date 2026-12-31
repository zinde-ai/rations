// "Field operations" in the record panel (record.js): each call of POST /api/lab/fields/<op> on the open record. A
// menu names the operations in plain words; only the inputs that the chosen one needs are shown. An operation that
// writes goes through `recordWrite`, so the record and the queries on screen are read again after it.
//
// The whole number of an increment and its answer stay text all the way: a 64-bit number is not exact in a browser.
"use strict";

/** The inputs: the id of each is `field-op-` and its name. */
const FIELD_INPUTS = {
  field: () => el("label", {}, "Field", el("input", { type: "text", id: "field-op-field", list: "field-op-names", autocomplete: "off", spellcheck: "false" })),
  fields: () => el("label", {}, "Fields, one per line", el("textarea", { id: "field-op-fields", rows: "3", spellcheck: "false" })),
  value: () => el("label", {}, "Value", el("textarea", { id: "field-op-value", rows: "1", spellcheck: "false" })),
  by: () => el("label", {}, "Add (a negative number subtracts)", el("input", { type: "text", id: "field-op-by", inputmode: "text", placeholder: "1", autocomplete: "off" })),
  count: () => el("label", {}, "How many (empty: one; a negative number may repeat fields)", el("input", { type: "text", id: "field-op-count", autocomplete: "off" })),
  with_values: () => el("label", { class: "sl-toggle" }, el("input", { type: "checkbox", id: "field-op-with_values" }), "with the values (needs a number above)"),
  pattern: () => el("label", {}, "Name pattern (* any text, ? one character; empty: all)", el("input", { type: "text", id: "field-op-pattern", placeholder: "price*", autocomplete: "off", spellcheck: "false" })),
  no_values: () => el("label", { class: "sl-toggle" }, el("input", { type: "checkbox", id: "field-op-no_values" }), "names only"),
};

const fieldLines = (list, none) => (list.length ? list.join("\n") : none);
const fieldPairs = (fields, names) => fieldLines(fields.map(({ name, value }) => (names ? name : `${name} = ${value}`)), "No field.");

/** The operations: the last part of the route, the words of the menu, the inputs, and the answer as text. */
const FIELD_OPS = [
  { op: "get", label: "Read one field", inputs: ["field"], text: (a, b) => (a.found ? `${b.field} = ${a.value}` : `The record has no field ${b.field}.`) },
  { op: "get-many", label: "Read several fields", inputs: ["fields"], text: (a, b) => a.values.map((v, i) => (v.found ? `${b.fields[i]} = ${v.value}` : `${b.fields[i]}: no such field`)).join("\n") },
  { op: "has", label: "Look whether a field exists", inputs: ["field"], text: (a, b) => `The field ${b.field} ${a.exists ? "exists" : "does not exist"}.` },
  { op: "count", label: "Count the fields", inputs: [], text: (a) => (a.len === 1 ? "1 field" : `${a.len} fields`) },
  { op: "names", label: "List the field names", inputs: [], text: (a) => fieldLines(a.names, "No field.") },
  { op: "values", label: "List the values", inputs: [], text: (a) => fieldLines(a.values, "No value.") },
  { op: "length", label: "Measure a value", inputs: ["field"], text: (a, b) => `The value of ${b.field} has ${a.len === 1 ? "1 byte" : `${a.len} bytes`}.` },
  { op: "random", label: "Pick random fields", inputs: ["count", "with_values"], text: (a, b) => fieldPairs(a.fields, !b.with_values) },
  { op: "matching", label: "Find fields by name", inputs: ["pattern", "no_values"], text: (a, b) => fieldPairs(a.fields, b.no_values) },
  { op: "set-if-absent", label: "Set a field that is not there yet", inputs: ["field", "value"], writes: true, text: (a, b) => (a.set ? `Set ${b.field}.` : `Not set: the record has a field ${b.field} already.`) },
  { op: "remove", label: "Remove fields", inputs: ["fields"], writes: true, text: (a) => (a.removed === 1 ? "Removed 1 field." : `Removed ${a.removed} fields.`) },
  { op: "increment", label: "Add to a whole number", inputs: ["field", "by"], writes: true, text: (a, b) => `${b.field} is now ${a.value}.` },
  { op: "increment-float", label: "Add to a decimal number", inputs: ["field", "by"], writes: true, text: (a, b) => `${b.field} is now ${a.value}.` },
];

/** `seq` numbers the runs: an older answer is dropped. */
const fieldOps = { seq: 0 };

const fieldOp = () => FIELD_OPS.find(({ op }) => op === $("field-op").value);

/** The body of the chosen operation, or `{ problem, focus }`. */
function fieldBody() {
  const { op, inputs } = fieldOp();
  const body = { key: record.key };
  for (const name of inputs) {
    const input = $(`field-op-${name}`);
    const wrong = (problem) => ({ problem, focus: input });
    const typed = input.value;
    if (name === "field" && !typed) return wrong("Name a field.");
    if (name === "fields") {
      body.fields = typed.split("\n").filter(Boolean);
      if (!body.fields.length) return wrong("Name at least one field.");
    } else if (name === "by") {
      if (!typed.trim()) return wrong("Give a number to add.");
      body.by = op === "increment" ? typed.trim() : Number(typed);
      if (op !== "increment" && !Number.isFinite(body.by)) return wrong("The number to add must be a decimal number.");
    } else if (name === "count") {
      if (!typed.trim()) continue; // the route gives one field then
      body.count = Number(typed);
      if (!Number.isSafeInteger(body.count)) return wrong("How many must be a whole number.");
    } else {
      body[name] = input.type === "checkbox" ? input.checked : typed;
    }
  }
  return { body };
}

/** Shows only the inputs of the chosen operation, and the request they make. */
function fieldSync() {
  const { inputs } = fieldOp();
  for (const name of Object.keys(FIELD_INPUTS)) $(`field-op-${name}`).closest("label").hidden = !inputs.includes(name);
  const { body, problem } = fieldBody();
  $("field-op-json").textContent = body ? `POST /api/lab/fields/${fieldOp().op}\n${JSON.stringify(body, null, 2)}` : `Nothing to send yet: ${problem}`;
}

function fieldNames() {
  $("field-op-names").replaceChildren(...Object.keys(record.fields || {}).map((name) => el("option", { value: name })));
}

/** Forgets the answer: it was of other inputs or another record. */
function fieldForget() {
  fieldOps.seq += 1;
  recordSay("field-op-error", "");
  recordSay("field-op-answer", "");
  fieldSync();
}

async function fieldRun() {
  if (record.busy || !record.fields) return;
  fieldForget();
  const { op, writes, text } = fieldOp();
  const { body, problem, focus } = fieldBody();
  recordSay("field-op-error", problem);
  if (problem) { focus.focus(); return; }
  const mine = fieldOps.seq;
  const call = async () => text(await api("POST", `/api/lab/fields/${op}`, body), body);
  let end;
  if (writes) {
    end = await recordWrite(async (key) => { await recordStillThere(key); return call(); });
    if (end) fieldNames();
  } else {
    end = await call().then((said) => ({ said }), (error) => ({ problem: error.message }));
  }
  // A write is always told, also when the inputs have changed since.
  if (!end || (!writes && mine !== fieldOps.seq)) return;
  recordSay("field-op-error", end.problem);
  recordSay("field-op-answer", end.said);
}

function fieldCard() {
  document.addEventListener("record:open", () => {
    for (const name of Object.keys(FIELD_INPUTS)) {
      const input = $(`field-op-${name}`);
      if (input.type === "checkbox") input.checked = false; else input.value = "";
    }
    fieldForget();
  });
  return el("form", { class: "rp-tool", id: "field-ops", novalidate: true, oninput: fieldForget, onfocusin: fieldNames, onsubmit: (event) => { event.preventDefault(); fieldRun(); } },
    el("h3", {}, "Field operations"),
    el("label", {}, "Operation", el("select", { id: "field-op" }, FIELD_OPS.map(({ op, label }) => el("option", { value: op }, label)))),
    Object.values(FIELD_INPUTS).map((make) => make()),
    el("datalist", { id: "field-op-names" }),
    el("button", { type: "submit", class: "btn", id: "field-op-run", "data-writes": "" }, "Run"),
    el("div", { id: "field-op-error", class: "error", role: "alert", hidden: true }),
    el("pre", { id: "field-op-answer", class: "rp-answer", role: "status", hidden: true }),
    el("details", { class: "json-details rp-json" }, el("summary", {}, "Request JSON"), el("pre", { id: "field-op-json" })));
}

recordTools.push(fieldCard);
