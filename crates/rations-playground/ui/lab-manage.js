// The cards of the Datasets page that work on the chosen index: the values of its tag fields, new
// fields, aliases and synonym groups; plus the "Drop index" button in the head of the definition. Talks to
// /api/lab/indexes/{name} (fields, tags, synonyms) and /api/lab/aliases/{alias}. It adds itself to
// `labIndexTools` and `labDefinitionActions` (see lab-indexes.js). Plain JavaScript, no build step.
"use strict";

/** How many tag values show at first, and how many each "Show more" adds. */
const LAB_TAGS_FIRST = 100;
const LAB_TAGS_MORE = 200;

/**
 * What the cards remember: a call is open (`busy`; presses meanwhile are ignored), the editor of the
 * "Add fields" card, the tag values last read (`tags`: index, field, values, how many show) and the
 * synonym groups (`synonyms`: index, groups or null until read, why the read failed, and `read`,
 * the number of the newest read).
 */
const labManage = { busy: false, editor: null, tags: null, synonyms: { index: "", groups: null, error: "", read: 0 } };

/** A name as one segment of a URL path: slashes, spaces, percent signs and the like are encoded. */
function labManageEnc(name) {
  return encodeURIComponent(name);
}

/** A button that is marked busy (not disabled, so the keyboard focus stays) while a call is open. */
function labManageButton(attrs, text, onclick) {
  return el("button", { type: "button", "data-manage": "", "aria-disabled": String(labManage.busy), ...attrs, onclick }, text);
}

/** Marks every button of these cards, and those that write documents, busy or ready. */
function labManageSync() {
  for (const node of document.querySelectorAll("#lab-pages [data-manage]")) node.setAttribute("aria-disabled", String(labManage.busy));
  for (const card of document.querySelectorAll("#lab-pages .sl-manage")) card.setAttribute("aria-busy", String(labManage.busy));
  datasetsSync();
}

/**
 * Runs one call at a time: a press while another call is open does nothing. Resolves with what `work`
 * resolves with, or `undefined` when it was ignored or failed (the server's text is in the section's
 * error box).
 */
async function labManageRun(work) {
  if (labManage.busy) return undefined;
  labManage.busy = true;
  labManageSync();
  try {
    return await work();
  } catch (_) {
    return undefined;
  } finally {
    labManage.busy = false;
    labManageSync();
  }
}

/** Shows (or hides, with no text) a problem line under a form of these cards. */
function labManageProblem(id, text) {
  const box = $(id);
  if (!box) return; // the cards are built when the section is
  box.textContent = text || "";
  box.hidden = !text;
}

function labManageCount(count, one, many) {
  return `${fmt.int(count)} ${count === 1 ? one : many}`;
}

// ---------------------------------------------------------------- drop

/**
 * Takes the aliases of indexes that are gone off the list: the server deletes an index's aliases with
 * the index. `gone` says, for the name of an index, whether it is gone.
 */
function labForgetAliases(gone) {
  for (const [alias, index] of [...lab.aliases]) if (gone(index)) lab.aliases.delete(alias);
  labRenderAliases();
}

/** Asks, then drops the chosen index; the checkbox says whether its documents go too. */
async function labDrop() {
  const name = lab.index;
  // The rows that a job still writes would be left behind, or lose their index.
  if (!name || datasetsBusy()) return;
  const detail = labIdx.details.get(name);
  const stored = detail && detail.num_docs ? ` It holds ${labDocText(detail.num_docs)}.` : "";
  await labManageRun(async () => {
    const choice = await confirmChoice(
      `Drop the index ${name}?`,
      `Searches against it stop working, and its aliases are deleted with it.${stored} The documents stay stored unless you tick the box, so a new index with the same prefixes finds them again.`,
      "Drop index",
      "Also delete its documents");
    if (!choice.ok) return;
    try {
      await labCall("DELETE", `/api/lab/indexes/${labManageEnc(name)}?delete_documents=${choice.checked}`, undefined, "indexes");
    } catch (error) {
      // Dropped behind the page: the list must lose it, and the text says why nothing happened.
      if (error.status === 404) {
        labChanged(name, "index");
        await labRefreshIndexes();
      }
      throw error;
    }
    // Not left to the refresh below: it can fail, and an index of the same name can be made again.
    labChanged(name, "index");
    toast(choice.checked ? `Dropped ${name} and deleted its documents` : `Dropped ${name}; its documents stay stored`);
    await labRefreshIndexes();
    // The picker is the one control that stays in the page, so the focus does not fall to the page's top.
    const next = lab.names.length ? $("dataset-pick") : $("ds-new-start");
    next.focus();
  });
}

function labDropButton() {
  return datasetsDropButton({ class: "btn small danger", id: "lab-drop", title: "Remove this index" }, "Drop index", labDrop);
}

// ---------------------------------------------------------------- tag values

/** The tag fields of the chosen index's definition. */
function labTagFields() {
  const detail = labIdx.details.get(lab.index);
  return detail ? detail.fields.filter((f) => f.type === "tag") : [];
}

function labRenderTags() {
  const card = $("lab-tags-card");
  if (!card) return;
  card.hidden = !lab.index;
  const host = $("lab-tags-fields");
  const detail = labIdx.details.get(lab.index);
  if (!lab.index) { host.replaceChildren(); labRenderTagValues(); return; }
  if (!detail) { host.replaceChildren(el("p", { class: "muted" }, "Reading the definition…")); labRenderTagValues(); return; }
  const fields = labTagFields();
  if (labManage.tags && (labManage.tags.index !== lab.index || !fields.some((f) => f.name === labManage.tags.field))) labManage.tags = null;
  host.replaceChildren(...(fields.length === 0
    ? [el("p", { class: "muted", id: "lab-tags-none" }, `${lab.index} has no tag field. Add one with the card below to list its values.`)]
    : fields.map((field) => el("div", { class: "sl-tag-field" + (labManage.tags && labManage.tags.field === field.name ? " on" : ""), "data-tag-field": field.name },
      el("strong", {}, field.name),
      el("span", { class: "tag sl-type sl-type-tag" }, "tag"),
      labManageButton({ class: "btn small", "data-values": field.name, "aria-label": `Values of ${field.name}` }, "Values", () => labReadTags(field.name))))));
  labRenderTagValues();
}

/** Draws the values read last: the count, the chips (the first ones) and the buttons that show more. */
function labRenderTagValues() {
  const host = $("lab-tags-result");
  const state = labManage.tags;
  if (!state) { host.replaceChildren(); host.hidden = true; return; }
  host.hidden = false;
  const total = state.values.length;
  const shown = Math.min(state.shown, total);
  const head = el("div", { class: "sl-tags-head" },
    el("strong", {}, state.field),
    el("span", { class: "chip chip-ok", id: "lab-tags-count", role: "status" }, labManageCount(total, "value", "values")));
  if (total === 0) {
    host.replaceChildren(head, labEmpty("No values yet", `No document has a value for ${state.field}. Write some documents, then read the values again.`));
    return;
  }
  const rest = total - shown;
  const parts = [head,
    el("div", { class: "sl-values", id: "lab-tags-values" }, state.values.slice(0, shown).map((value) => el("span", { class: "tag sl-value" }, value)))];
  if (rest > 0) {
    parts.push(el("div", { class: "sl-values-more" },
        el("span", { class: "hint", id: "lab-tags-clip" }, `Showing ${fmt.int(shown)} of ${fmt.int(total)}.`),
        el("button", { type: "button", class: "btn small", id: "lab-tags-more", onclick: () => { state.shown += LAB_TAGS_MORE; labRenderTagValues(); $("lab-tags-more")?.focus(); } }, `Show ${fmt.int(Math.min(LAB_TAGS_MORE, rest))} more`),
        rest > LAB_TAGS_MORE ? el("button", { type: "button", class: "btn small", id: "lab-tags-all", onclick: () => { state.shown = total; labRenderTagValues(); $("lab-tags-count").scrollIntoView({ block: "nearest" }); } }, "Show all") : null));
  }
  host.replaceChildren(...parts);
}

async function labReadTags(field) {
  const name = lab.index;
  if (!name || labManage.busy) return;
  await labManageRun(async () => {
    const reply = await labCall("GET", `/api/lab/indexes/${labManageEnc(name)}/tags/${labManageEnc(field)}`, undefined, "indexes");
    // The index was changed while the call was open: the answer is not for what the page shows now.
    if (lab.index !== name) return;
    labManage.tags = { index: name, field, values: reply.values || [], shown: LAB_TAGS_FIRST };
    labRenderTags();
    document.querySelector(`#lab-tags-fields [data-values="${CSS.escape(field)}"]`)?.focus();
  });
}

function labTagsCard() {
  return el("section", { class: "card sl-manage", id: "lab-tags-card", hidden: true },
    el("h3", { class: "card-title" }, "Tag values"),
    el("p", { class: "hint" }, "A tag field holds short labels. Values lists each different label the documents use."),
    el("div", { id: "lab-tags-fields", class: "sl-tag-fields" }),
    el("div", { id: "lab-tags-result", class: "sl-tags-result", hidden: true }));
}

// ---------------------------------------------------------------- add fields

async function labAddFields(event) {
  event.preventDefault();
  const name = lab.index;
  if (!name || labManage.busy) return;
  labManageProblem("lab-add-problem", "");
  const editor = labManage.editor;
  if (editor.rows.length === 0) { labManageProblem("lab-add-problem", "Add at least one field."); return; }
  const made = editor.body();
  if (made.problem) { labManageProblem("lab-add-problem", made.problem); return; }
  await labManageRun(async () => {
    const done = await labCall("POST", `/api/lab/indexes/${labManageEnc(name)}/fields`, { fields: made.fields }, "indexes");
    labChanged(name, "fields");
    const added = done.added ?? made.fields.length;
    toast(`Added ${labManageCount(added, "field", "fields")} to ${name}`);
    labIdx.fresh = new Set(made.fields.flatMap(labFieldReads).map((f) => `${name}\n${f.name}`));
    setTimeout(() => { labIdx.fresh = new Set(); }, 3000);
    editor.reset();
    await labRefreshIndexes(); // the index is larger now
    await labReloadAll();
  });
}

function labAddCard() {
  labManage.editor = labFieldsEditor({
    list: "lab-add-fields", add: "lab-add-field-add",
    own: () => {
      if (lab.index && !labIdx.details.has(lab.index)) return null;
      return (labIdx.details.get(lab.index)?.analyzers || []).filter(({ name }) => !ANALYZER_BUILTINS.includes(name)).map(({ name }) => ({ value: name, name }));
    },
  });
  return el("form", { class: "card sl-manage", id: "lab-add-card", novalidate: true, hidden: true, onsubmit: labAddFields },
    el("h3", { class: "card-title" }, "Add fields", el("span", { class: "sl-for", id: "lab-add-for" })),
    el("p", { class: "hint" }, "Give the index more fields. The fields it has stay as they are. To add a language to a field that has some, type its name, only the new languages, and its other options as they are."),
    labManage.editor.list,
    el("div", { class: "inline" }, labManage.editor.addButton),
    el("div", { class: "error", id: "lab-add-problem", role: "alert", hidden: true }),
    el("div", { class: "sl-actions" },
      labManageButton({ class: "btn primary", id: "lab-add-go", type: "submit" }, "Add fields", () => {})));
}

// ---------------------------------------------------------------- aliases

/** Why a typed alias name cannot be used, or an empty text when it can. */
function labAliasProblem(name) {
  if (!name) return "Give the alias a name.";
  // A browser resolves these path segments away, so the alias could not be reached.
  if (name === "." || name === "..") return "An alias name cannot be . or ..";
  return "";
}

/** Adds an alias (or, with `replace`, adds it or points it at the chosen index); resolves true on success. */
async function labAliasPut(alias, index, replace) {
  return labManageRun(async () => {
    await labCall("POST", `/api/lab/aliases/${labManageEnc(alias)}`, { index, replace }, "indexes");
    lab.aliases.set(alias, index);
    toast(replace ? `Alias ${alias} now points at ${index}` : `Added the alias ${alias} for ${index}`);
    labRenderAliases();
    // A pressed row button is gone with its row: the row's delete button is the next place to be.
    const row = [...document.querySelectorAll("#lab-alias-list [data-alias]")].find((r) => r.dataset.alias === alias);
    if (row && document.activeElement === document.body) row.querySelector('[data-act="delete"]')?.focus();
    return true;
  });
}

async function labAliasDelete(alias) {
  await labManageRun(async () => {
    try {
      await labCall("DELETE", `/api/lab/aliases/${labManageEnc(alias)}`, undefined, "indexes");
    } catch (error) {
      // It is already gone (deleted elsewhere): the list should not keep it.
      if (error.status === 404) { lab.aliases.delete(alias); labRenderAliases(); }
      throw error;
    }
    lab.aliases.delete(alias);
    toast(`Deleted the alias ${alias}`);
    labRenderAliases();
    // The row with the pressed button is gone: the name field is the next place to type.
    $("lab-alias-name").focus();
  });
}

/** What the form asks for: `replace` false adds, true adds or moves. */
async function labAliasSubmit(replace) {
  if (!lab.index || labManage.busy) return;
  const name = $("lab-alias-name").value.trim();
  const problem = labAliasProblem(name);
  labManageProblem("lab-alias-problem", problem);
  $("lab-alias-name").setAttribute("aria-invalid", String(Boolean(problem)));
  if (problem) return;
  if (await labAliasPut(name, lab.index, replace)) $("lab-alias-name").value = "";
}

function labRenderAliases() {
  const list = $("lab-alias-list");
  if (!list) return;
  const here = lab.index;
  const aliases = [...lab.aliases.entries()].sort(([a, ai], [b, bi]) => (Number(bi === here) - Number(ai === here)) || (a < b ? -1 : a > b ? 1 : 0));
  list.replaceChildren(...(aliases.length === 0
    ? [el("li", { class: "sl-alias-empty" }, labEmpty("No alias from this page yet", "Add one above to give an index a second name."))]
    : aliases.map(([alias, index]) => el("li", { class: "sl-alias-row" + (index === here ? " here" : ""), "data-alias": alias },
      el("strong", { class: "sl-alias-name" }, alias),
      el("span", { class: "sl-arrow", "aria-label": "points at" }, "→"),
      el("code", { class: "sl-alias-target" }, index),
      index === here ? el("span", { class: "tag sl-here" }, "this index") : null,
      el("span", { class: "sl-alias-actions" },
        here && index !== here ? labManageButton({ class: "btn small", "data-act": "move", "aria-label": `Move ${alias} to ${here}` }, "Move here", () => labAliasMove(alias)) : null,
        labManageButton({ class: "btn small danger", "data-act": "delete", "aria-label": `Delete alias ${alias}` }, "Delete", () => labAliasDelete(alias)))))));
  const open = Boolean(here);
  for (const id of ["lab-alias-add", "lab-alias-move"]) {
    $(id).disabled = !open;
  }
}

async function labAliasMove(alias) {
  if (!lab.index || labManage.busy) return;
  await labAliasPut(alias, lab.index, true);
}

function labAliasCard() {
  return el("form", {
    class: "card sl-manage", id: "lab-alias-card", novalidate: true, hidden: true,
    onsubmit: (event) => { event.preventDefault(); labAliasSubmit(false); },
  },
  el("h3", { class: "card-title" }, "Aliases", el("span", { class: "sl-for", id: "lab-alias-for" })),
  el("p", { class: "hint" }, "An alias is a second name for an index: search it as you would the index. Pointing it at another index switches what searches find, with no change for whoever uses the alias."),
  el("div", { class: "inline sl-alias-form" },
    el("label", { class: "sl-grow" }, "Alias name",
      el("input", { type: "text", id: "lab-alias-name", autocomplete: "off", placeholder: "live", "aria-describedby": "lab-alias-problem" })),
    labManageButton({ class: "btn primary", id: "lab-alias-add", type: "submit", title: "Add the alias; it must not exist yet" }, "Add", () => {}),
    labManageButton({ class: "btn", id: "lab-alias-move", title: "Point the alias at this index; it is added when it does not exist" }, "Move here", () => labAliasSubmit(true))),
  el("div", { class: "error", id: "lab-alias-problem", role: "alert", hidden: true }),
  el("ul", { class: "sl-alias-list", id: "lab-alias-list" }),
  el("p", { class: "hint sl-alias-note", id: "lab-alias-note" },
    "This list holds only the aliases this page added or moved since it was opened. The server cannot list aliases, so ones made elsewhere do not show up."));
}

// ---------------------------------------------------------------- synonym groups

/**
 * Reads the groups of the chosen index. It is not asked for by the user, so a failure shows in the
 * card and leaves the section's error box alone.
 */
async function labReadSynonyms() {
  const state = labManage.synonyms;
  const index = lab.index;
  if (state.index !== index) {
    Object.assign(state, { index, groups: null, error: "" });
    // What was typed, or taken from a group, was about the other index.
    for (const id of ["lab-synonym-name", "lab-synonym-words"]) if ($(id)) $(id).value = "";
    labManageProblem("lab-synonym-problem", "");
    $("lab-synonym-name")?.removeAttribute("aria-invalid");
  }
  const read = ++state.read;
  labRenderSynonyms();
  if (!index) return;
  let groups = null;
  let error = "";
  try {
    groups = (await api("GET", `/api/lab/indexes/${labManageEnc(index)}/synonyms`)).groups;
  } catch (failed) {
    error = failed.message;
  }
  if (read !== state.read) return; // a newer read is on its way
  Object.assign(state, { groups, error });
  labRenderSynonyms();
}

function labRenderSynonyms() {
  const list = $("lab-synonym-list");
  if (!list) return;
  const { groups, error } = labManage.synonyms;
  if (error) { list.replaceChildren(el("li", { class: "error", role: "alert" }, error)); return; }
  if (!groups) { list.replaceChildren(el("li", { class: "muted" }, "Reading the groups…")); return; }
  // The list is drawn anew, so a focused Edit button has to be found again.
  const focused = list.contains(document.activeElement) ? document.activeElement.closest("[data-group]")?.dataset.group : undefined;
  list.replaceChildren(...(groups.length === 0
    ? [el("li", { class: "sl-alias-empty" }, labEmpty("No synonym group yet", "Save one above, for example the words car and auto."))]
    : groups.map((group) => el("li", { class: "sl-alias-row", "data-group": group.name },
      el("strong", { class: "sl-alias-name" }, group.name),
      el("span", { class: "sl-chips" }, group.words.map((word) => el("code", {}, word))),
      el("span", { class: "sl-alias-actions" },
        labManageButton({ class: "btn small", "data-act": "edit", "aria-label": `Edit group ${group.name}` }, "Edit", () => labEditSynonyms(group)))))));
  if (focused !== undefined) [...list.querySelectorAll("[data-group]")].find((row) => row.dataset.group === focused)?.querySelector("button")?.focus();
}

/** Puts a group of the list into the form. */
function labEditSynonyms(group) {
  $("lab-synonym-name").removeAttribute("aria-invalid");
  // A text input drops line breaks, so the form would save or delete a group of another name.
  if (/[\r\n]/.test(group.name)) {
    labManageProblem("lab-synonym-problem", "This group's name has a line break, which the form cannot hold. Change it over gRPC.");
    return;
  }
  labManageProblem("lab-synonym-problem", "");
  $("lab-synonym-name").value = group.name;
  $("lab-synonym-words").value = group.words.join("\n");
  $("lab-synonym-words").focus();
}

/** Saves the group of the form, or deletes the group that the form names. */
async function labSynonymSubmit(remove) {
  const index = lab.index;
  if (!index || labManage.busy) return;
  const typed = $("lab-synonym-name").value;
  // A group made elsewhere can have white space around its name.
  const name = labManage.synonyms.groups?.some((group) => group.name === typed) ? typed : typed.trim();
  const problem = !name ? "Give the group a name." : name === "." || name === ".." ? "A group name cannot be . or .." : "";
  labManageProblem("lab-synonym-problem", problem);
  $("lab-synonym-name").setAttribute("aria-invalid", String(Boolean(problem)));
  if (problem) return;
  // One word a line: a word with white space in it goes to the server, which says why it is refused.
  const words = $("lab-synonym-words").value.split("\n").map((word) => word.trim()).filter(Boolean);
  await labManageRun(async () => {
    if (remove) await labCall("DELETE", `/api/lab/indexes/${labManageEnc(index)}/synonyms/${labManageEnc(name)}`, undefined, "indexes");
    else await labCall("PUT", `/api/lab/indexes/${labManageEnc(index)}/synonyms/${labManageEnc(name)}`, { words }, "indexes");
    toast(remove ? `Deleted the synonym group ${name}` : `Saved the synonym group ${name}`);
    if (lab.index !== index) return;
    if (remove) for (const id of ["lab-synonym-name", "lab-synonym-words"]) $(id).value = "";
    await labReadSynonyms();
  });
}

function labSynonymCard() {
  return el("form", {
    class: "card sl-manage", id: "lab-synonym-card", novalidate: true, hidden: true,
    onsubmit: (event) => { event.preventDefault(); labSynonymSubmit(false); },
  },
  el("h3", { class: "card-title" }, "Synonyms", el("span", { class: "sl-for", id: "lab-synonym-for" })),
  el("p", { class: "hint" }, "A search for one word of a group also finds the others. Plain words use the groups; phrases, patterns, tags and verbatim searches do not. ",
    el("a", { id: "lab-synonym-try" }, "Try it on Search")),
  el("div", { class: "sl-synonym-form" },
    el("label", {}, "Group name",
      el("input", { type: "text", id: "lab-synonym-name", autocomplete: "off", placeholder: "cars", "aria-describedby": "lab-synonym-problem" })),
    el("label", {}, "Words, one per line",
      el("textarea", { id: "lab-synonym-words", rows: "3", spellcheck: "false", autocapitalize: "off", placeholder: "car\nauto" }))),
  el("div", { class: "error", id: "lab-synonym-problem", role: "alert", hidden: true }),
  el("div", { class: "sl-actions" },
    labManageButton({ class: "btn primary", id: "lab-synonym-save", type: "submit", title: "Set the whole group to these words" }, "Save", () => {}),
    labManageButton({ class: "btn danger", id: "lab-synonym-delete", title: "Delete the group of this name" }, "Delete", () => labSynonymSubmit(true))),
  el("ul", { class: "sl-alias-list", id: "lab-synonym-list" }));
}

// ---------------------------------------------------------------- the cards together

/** Shows or hides the cards for the chosen index and names it in their titles. */
function labManageShow() {
  const open = Boolean(lab.index);
  for (const id of ["lab-add-card", "lab-alias-card", "lab-synonym-card"]) { const card = $(id); if (card) card.hidden = !open; }
  for (const id of ["lab-add-for", "lab-alias-for", "lab-synonym-for"]) { const node = $(id); if (node) node.textContent = open ? ` · ${lab.index}` : ""; }
  // A definition that is not read yet has no analyzers, and what is chosen stays until it is.
  if (labManage.editor && (labIdx.details.has(lab.index) || !open)) labManage.editor.refresh();
  const add = $("lab-add-go");
  if (add) add.disabled = !open;
  labRenderTags();
  labRenderAliases();
  const link = $("lab-synonym-try");
  if (link) link.href = `#search?index=${labManageEnc(lab.index)}`;
  labReadSynonyms();
}

/** Forgets the tag values that were read: they are not those of the documents or the index there is now. */
function labForgetTags() {
  labManage.tags = null;
  labRenderTags();
}

document.addEventListener("lab:definition", labManageShow);
document.addEventListener("lab:changed", ({ detail }) => {
  if (detail.what === "index") labForgetAliases((index) => index === detail.index);
  if (detail.what !== "fields") labForgetTags();
});
// An index missing from a list just read was dropped elsewhere, and its aliases with it.
document.addEventListener("lab:indexes", (event) => labForgetAliases((index) => !event.detail.names.includes(index)));
document.addEventListener("lab:index", () => { labManage.tags = null; labManageProblem("lab-add-problem", ""); labManageProblem("lab-alias-problem", ""); });

labIndexTools.push(labTagsCard, labAddCard, labAliasCard, labSynonymCard);
labDefinitionActions.push(labDropButton);
