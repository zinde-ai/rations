// The dataset and the index every page works on: the state, the two pickers above the pages, and the
// memory of the choice. A dataset is a set of key prefixes with the indexes over it, as
// `GET /api/datasets` lists them. The index names the dataset, so only the index is remembered: in the
// address (see `showAddress` in app.js) and in `localStorage`. What follows the choice listens to these
// events of the document:
//
//   dataset:changed  another index was chosen: `{ dataset, index, definition }`
//   dataset:list     the list was read again: `{ datasets }`
//   dataset:auto     "Choose automatically" was chosen or left, and the index beneath stayed
//
// With "Choose automatically" the pages Search and Aggregate name the key prefix of the dataset, and the server
// picks the index. There is still a chosen index beneath: the other pages work on it.
//
// Plain JavaScript, no build step.
"use strict";

const DATASET_MEMORY = "rations.playground.index";
const DATASET_MEMORY_AUTO = "rations.playground.auto";

/** The pages that can leave the choice of the index to the server. */
const DATASET_AUTO_PAGES = ["search", "aggregate"];

/**
 * The shared state: the known `datasets`, the chosen `dataset` (null means none), its chosen `index` ("" means
 * none) and the `definition` of that index as the list gave it. `wish` is an index an address or an earlier visit
 * asks for, until the list has been read. `reading` is the newest read, `seq` its number, and `select` the
 * index to choose when it ends. `auto` says that the owner chose "Choose automatically" last, `told` what the pages
 * were told about it, and `wishAuto` is what the address of `wish` says about it.
 */
const picked = {
  datasets: [], dataset: null, index: "", definition: null, wish: "",
  seq: 0, reading: null, select: undefined, auto: false, told: false, wishAuto: null,
};

/** Whether a dataset has the entry "Choose automatically": a call names one key prefix, and "" stands for all keys. */
const datasetOffersAuto = (dataset) => Boolean(dataset) && dataset.prefixes.length < 2;

/** Whether the server picks the index for the chosen dataset. */
const datasetAuto = () => picked.auto && datasetOffersAuto(picked.dataset);

/**
 * Whether "Choose automatically" is on when an address that says `said` (see `readAddress`) opens a dataset. An address
 * without it means a named index only where the entry is offered; elsewhere, or on an unknown dataset, the choice stays.
 */
const datasetAutoAfter = (said, dataset) => said || (picked.auto && !(said === false && datasetOffersAuto(dataset)));

/** How a dataset is shown: its prefixes. */
function datasetLabel(dataset) {
  return dataset.prefixes.length ? dataset.prefixes.join(", ") : "all keys";
}

const datasetKey = (dataset) => JSON.stringify(dataset.prefixes);

/** The known dataset an index belongs to, or null. */
function datasetOf(index) {
  return picked.datasets.find((d) => d.indexes.some((i) => i.name === index)) || null;
}

/** The names of all known indexes, sorted. */
function datasetIndexNames() {
  return picked.datasets.flatMap((d) => d.indexes.map((i) => i.name)).sort();
}

function datasetDraw() {
  const { datasets, dataset, index } = picked;
  const option = (value, text) => el("option", { value }, text);
  const sets = $("dataset-pick");
  sets.replaceChildren(...(datasets.length
    ? datasets.map((d) => option(datasetKey(d), datasetLabel(d)))
    : [option("", "No dataset yet")]));
  sets.value = dataset ? datasetKey(dataset) : "";
  sets.disabled = datasets.length === 0;
  const names = dataset ? dataset.indexes.map((i) => i.name) : [];
  const offered = datasetOffersAuto(dataset) && DATASET_AUTO_PAGES.includes(currentPage);
  const indexes = $("index-pick");
  indexes.replaceChildren(...(offered ? [option("", "Choose automatically")] : []),
    ...(names.length ? names.map((name) => option(name, name)) : [option("", "No index yet")]));
  indexes.value = offered && picked.auto ? "" : index;
  indexes.disabled = names.length === 0;
  $("index-pick-label").hidden = names.length < 2 && !offered;
}

/** Makes an index the chosen one ("" means none), draws the pickers and tells the pages when it changed. */
function datasetSet(index, auto = picked.auto) {
  picked.select = undefined;
  picked.wish = "";
  const changed = picked.index !== index;
  picked.index = index;
  picked.auto = auto;
  picked.dataset = datasetOf(index);
  picked.definition = picked.dataset?.indexes.find((i) => i.name === index) || null;
  datasetDraw();
  if (index) {
    try {
      localStorage.setItem(DATASET_MEMORY, index);
      localStorage.setItem(DATASET_MEMORY_AUTO, auto ? "1" : "");
    } catch (_) { /* the choice then lasts as long as the page */ }
  }
  const told = picked.told;
  picked.told = datasetAuto();
  if (!changed) {
    if (told !== picked.told) document.dispatchEvent(new CustomEvent("dataset:auto"));
    return;
  }
  const { dataset, definition } = picked;
  document.dispatchEvent(new CustomEvent("dataset:changed", { detail: { dataset, index, definition } }));
}

/** The owner chose an index, or with `auto` a dataset only: the address follows, and Back returns to the one before. */
function datasetChoose(index, auto) {
  datasetSet(index, auto);
  showAddress(true);
}

/**
 * An address names an index. A known one is chosen at once. Returns whether the list must be read first,
 * because the index can be newer than the list. `auto` is as `readAddress` gives it.
 */
function datasetFromAddress(index, auto) {
  if (!index) return false;
  const wanted = datasetAutoAfter(auto, datasetOf(index));
  if (index === picked.index) {
    picked.wish = ""; // an earlier address that still waited for the list is left
    if (wanted !== picked.auto) datasetSet(index, wanted);
    return false;
  }
  if (datasetOf(index)) {
    datasetSet(index, wanted);
    return false;
  }
  picked.wish = index;
  picked.wishAuto = auto;
  return true;
}

/**
 * Reads the list again and keeps the choice (or takes `select`, when given). When that index is gone, the
 * first one of its dataset is chosen, or the first of all when the dataset is gone too. An answer that a newer
 * read has overtaken is not used: it can miss an index made since. Resolves when the newest read is
 * done, with the text of the problem, or "".
 */
function datasetRead(select) {
  if (select !== undefined) picked.select = select;
  picked.reading = datasetReadOnce();
  return picked.reading;
}

async function datasetReadOnce() {
  const mine = ++picked.seq;
  let datasets = null;
  let problem = "";
  try {
    ({ datasets } = await api("GET", "/api/datasets"));
  } catch (error) {
    problem = error.message;
  }
  if (mine !== picked.seq) return picked.reading;
  const count = $("dataset-count");
  count.title = problem;
  if (!datasets) {
    picked.select = undefined;
    count.textContent = "list not read";
    return problem;
  }
  const wanted = picked.select ?? (picked.wish || picked.index);
  const before = datasetOf(wanted);
  picked.datasets = datasets;
  const said = picked.select === undefined && picked.wish ? picked.wishAuto : null;
  const auto = datasetAutoAfter(said, datasetOf(wanted) || before);
  const names = datasetIndexNames();
  count.textContent = names.length === 0 ? "no index yet" : names.length === 1 ? "1 index" : `${names.length} indexes`;
  const next = datasetOf(wanted) || (before && datasets.find((d) => datasetKey(d) === datasetKey(before))) || datasets[0];
  datasetSet(datasetOf(wanted) ? wanted : next ? next.indexes[0].name : "", auto);
  showAddress(false);
  document.dispatchEvent(new CustomEvent("dataset:list", { detail: { datasets } }));
  return "";
}

/** Connects the pickers; called once by `boot()`. */
function initDataset() {
  try {
    picked.wish = localStorage.getItem(DATASET_MEMORY) || "";
    picked.auto = localStorage.getItem(DATASET_MEMORY_AUTO) === "1";
  } catch (_) { /* no memory, no wish */ }
  $("dataset-pick").addEventListener("change", (event) => {
    const dataset = picked.datasets.find((d) => datasetKey(d) === event.target.value);
    if (dataset) labPickDataset(dataset);
  });
  // No index is named "": that is the entry "Choose automatically".
  $("index-pick").addEventListener("change", ({ target: { value } }) => labPickIndex(value || picked.index, !value));
}
