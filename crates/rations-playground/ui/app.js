// Shared helpers of the playground UI: API calls, small DOM helpers, tabs, toasts, the
// confirm dialog and the start-up code. Plain JavaScript, no build step, no dependencies.
"use strict";

const $ = (id) => document.getElementById(id);

/** Escapes text for use inside an HTML string. */
function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
  ));
}

/** Creates an element: el("div", {class: "x", onclick: fn}, child, "text", ...). */
function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (name.startsWith("on") && typeof value === "function") {
      node.addEventListener(name.slice(2), value);
    } else if (name === "value") {
      node.value = value;
    } else if (name === "checked") {
      node.checked = Boolean(value);
    } else {
      node.setAttribute(name, value === true ? "" : value);
    }
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined || child === false) continue;
    node.append(child.nodeType ? child : document.createTextNode(String(child)));
  }
  return node;
}

/** Calls the playground API; resolves with the JSON, rejects with an Error carrying its message. */
async function api(method, path, body) {
  const init = { method, headers: { "x-playground": "1" } };
  if (body !== undefined) {
    init.headers["content-type"] = "application/json";
    init.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, init);
  } catch (error) {
    if (!HAS_CLUSTER) setConnection(false, error.message);
    throw error;
  }
  if (!HAS_CLUSTER) setConnection(true); // with a cluster its poll tells
  const text = await response.text();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch (_) { /* not JSON */ }
  if (!response.ok) {
    const error = new Error((json && json.error) || `${response.status} ${response.statusText}`);
    error.status = response.status;
    error.body = json;
    throw error;
  }
  return json;
}

const fmt = {
  int: (n) => (n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US")),
  mib: (bytes) => (bytes === null || bytes === undefined ? "–" : `${fmt.int(Math.round(bytes / 1048576))} MiB`),
  /** Bytes in the unit that fits, with one decimal below 10: "640 B", "1.5 KiB", "88 MiB". */
  size(bytes) {
    if (bytes === null || bytes === undefined) return "–";
    const units = ["B", "KiB", "MiB", "GiB"];
    let n = bytes;
    let unit = 0;
    // From 1023.5 on it would be rounded to 1,024.
    while (n >= 1023.5 && unit < units.length - 1) { n /= 1024; unit += 1; }
    return `${fmt.int(n < 9.95 ? Math.round(n * 10) / 10 : Math.round(n))} ${units[unit]}`;
  },
  clock: (ms) => new Date(ms).toTimeString().slice(0, 8),
  age(secs) {
    if (secs === null || secs === undefined) return "–";
    if (secs < 90) return `${secs}s`;
    if (secs < 5400) return `${Math.round(secs / 60)}m`;
    return `${Math.round(secs / 3600)}h`;
  },
  ago(ms) {
    if (!ms) return "";
    const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
    return fmt.age(s) + " ago";
  },
};

let toastCount = 0;
/** Shows a short message in the corner. */
function toast(message, bad) {
  const node = el("div", { class: "toast" + (bad ? " bad" : ""), "data-toast": ++toastCount }, message);
  $("toasts").append(node);
  setTimeout(() => node.remove(), bad ? 7000 : 3500);
}

/**
 * Asks for confirmation in a dialog. Resolves `{ ok, checked }`: `ok` is true on the confirm button;
 * `checked` is the state of the extra checkbox, which is shown only when `checkLabel` is given.
 */
function confirmChoice(title, text, okLabel, checkLabel) {
  const dialog = $("confirm");
  $("confirm-title").textContent = title;
  $("confirm-text").textContent = text;
  $("confirm-ok").textContent = okLabel;
  $("confirm-option").hidden = !checkLabel;
  $("confirm-check-label").textContent = checkLabel || "";
  $("confirm-check").checked = false;
  return new Promise((resolve) => {
    dialog.addEventListener("close", () => resolve({ ok: dialog.returnValue === "ok", checked: Boolean(checkLabel) && $("confirm-check").checked }), { once: true });
    dialog.returnValue = "cancel";
    dialog.showModal();
  });
}

/** Asks for confirmation in a dialog; resolves true on OK. */
async function confirmDialog(title, text, okLabel) {
  return (await confirmChoice(title, text, okLabel)).ok;
}

/** The pages; the first one opens when the address names none. Only a playground with a cluster has an Overview page. */
const PAGES = [...(HAS_CLUSTER ? ["cluster"] : []), "datasets", "documents", "search", "aggregate", "suggestions", "analyzer"];
/** Names of pages in old addresses, and the page that opens now. */
const OLD_PAGES = { lab: "search", "records-search": "search", data: "datasets", record: "datasets" };

let currentPage = PAGES[0];

/**
 * The page and the index that the address names: `#search?index=movies`. On the pages that can leave the choice of the
 * index to the server, `&auto=1` says so, and then the index only tells the dataset; elsewhere `auto` is null (see `datasetAutoAfter`).
 */
function readAddress() {
  const [old, query] = location.hash.slice(1).split("?", 2);
  const name = OLD_PAGES[old] || old;
  const given = new URLSearchParams(query);
  return { name, index: given.get("index") || "", auto: DATASET_AUTO_PAGES.includes(name) ? given.get("auto") === "1" : null };
}

/** Writes the page and the chosen index into the address; `push` makes a step that Back returns from. */
function showAddress(push) {
  const index = currentPage === "cluster" ? "" : picked.wish || picked.index;
  const auto = index && DATASET_AUTO_PAGES.includes(currentPage) && (picked.wish ? picked.wishAuto ?? picked.auto : datasetAuto());
  const address = `#${currentPage}${index ? `?index=${encodeURIComponent(index)}` : ""}${auto ? "&auto=1" : ""}`;
  if (location.hash === address) return;
  history[push ? "pushState" : "replaceState"](null, "", address);
}

/** Opens a page; an unknown name opens the first page. `push` is as in `showAddress`. */
function showTab(name, push = true) {
  if (!PAGES.includes(name)) name = PAGES[0];
  currentPage = name;
  for (const tab of document.querySelectorAll(".tab")) {
    const on = tab.dataset.tab === name;
    tab.classList.toggle("active", on);
    tab.setAttribute("aria-selected", String(on));
  }
  for (const page of PAGES) $(`panel-${page}`).hidden = page !== name;
  $("picker-bar").hidden = name === "cluster";
  if (picked.dataset) datasetDraw(); // not every page has the same entries
  showAddress(push);
  labPageShown(name);
  if (name === "cluster") loadShown(); else labRefreshIndexes();
}

/** The address changed under the page: Back, Forward, or typed by hand. */
function openAddress() {
  const { name, index, auto } = readAddress();
  const unknown = datasetFromAddress(index, auto);
  if (name !== currentPage) showTab(name, false); // it reads the list
  else if (unknown) labRefreshIndexes();
  else showAddress(false);
}

function setConnection(ok, why) {
  const pill = $("conn");
  pill.title = ok ? "Connection to the playground backend" : (why || "The playground did not answer");
  pill.textContent = ok ? "connected" : "no connection";
  pill.className = "pill " + (ok ? "pill-ok" : "pill-bad");
}

function boot() {
  // What only one kind of playground has is hidden in index.html until here.
  for (const node of document.querySelectorAll("[data-only]")) {
    if ((node.dataset.only === "cluster") === HAS_CLUSTER) node.hidden = false; else node.remove();
  }
  for (const tab of document.querySelectorAll(".tab")) {
    tab.addEventListener("click", () => showTab(tab.dataset.tab));
  }
  if (HAS_CLUSTER) initCluster();
  initRecord();
  initLab();
  initDataset();
  const { name, index, auto } = readAddress();
  if (index) Object.assign(picked, { wish: index, wishAuto: auto });
  showTab(name, false);
  window.addEventListener("hashchange", openAddress);
}
