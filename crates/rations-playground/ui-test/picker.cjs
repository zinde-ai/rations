// What the browser tests share: the pickers above the pages, the form "New dataset", the card that writes sample rows, and rows that are the same each time.
"use strict";

/**
 * Chooses an index as the owner does: its dataset first, then the index itself when that dataset has
 * several. Waits until the page knows the index.
 */
async function pickIndex(page, name) {
  await page.waitForFunction((n) => datasetOf(n), name);
  const at = await page.evaluate((n) => picked.datasets.indexOf(datasetOf(n)), name);
  await page.locator("#dataset-pick").selectOption({ index: at });
  if (await page.locator("#index-pick").isVisible()) await page.locator("#index-pick").selectOption(name);
}

/** The names of every index the two pickers offer, over all datasets, sorted. */
function offered(page) {
  return page.evaluate(() => datasetIndexNames());
}

/** Fills in the form "New dataset" of the open Datasets page; what is not given stays as it is. */
async function fillDataset(page, { start = "articles", name, prefix, count, seed }) {
  await page.locator(`#ds-new-start option[value="${start}"]`).waitFor({ state: "attached" });
  await page.locator("#ds-new-start").selectOption(start);
  for (const [id, value] of Object.entries({ name, prefixes: prefix, count, seed })) if (value !== undefined) await page.fill(`#ds-new-${id}`, String(value));
}

/** Makes a dataset from a ready schema with the form, and waits until its rows are written and it is the chosen one. */
async function createDataset(page, options) {
  await fillDataset(page, options);
  const name = await page.locator("#ds-new-name").inputValue();
  await page.locator("#ds-new-go").click();
  await page.waitForFunction((n) => /^Wrote /.test(document.querySelector("#ds-new-said").innerText) && lab.index === n && !datasetsPage.busy, name);
}

/** Writes generated rows for the chosen index with the card "Sample rows", and waits until they are in. */
async function addRows(page, count) {
  await page.fill("#ds-sample-count", String(count));
  await page.locator("#ds-sample-go").click();
  await page.waitForFunction((n) => new RegExp(`^Added ${n} document`).test(document.querySelector("#ds-sample-said").innerText) && !datasetsPage.busy, count.toLocaleString("en-US"));
}

/** The index that fits `fixedRows`: a body for `POST /api/lab/indexes`. */
const FIXED_INDEX = {
  name: "docs",
  prefixes: ["doc:"],
  fields: [
    { name: "title", type: "text", weight: 2, sortable: true },
    { name: "description", type: "text" },
    { name: "tags", type: "tag", separator: "," },
    { name: "price", type: "numeric", sortable: true },
    { name: "rating", type: "numeric", sortable: true },
  ],
};

/**
 * `count` rows, the same ones each time. The first holds HTML markup; words repeat, in several forms. The start of
 * the random numbers (`state`) is one whose first rows for "search" have texts long enough for a summary to shorten.
 */
function fixedRows(count) {
  const nouns = "search searches index indexes query queries document documents cluster clusters replica replicas shard shards token tokens filter filters field fields result results engine engines".split(" ");
  const verbs = "runs running scans scanning indexing indexed matches matching ranks ranked stores storing returns returned builds building".split(" ");
  const modifiers = "fast quick small large fresh stable sorted simple memory cached live tidy".split(" ");
  const glue = "the and with for over every".split(" ");
  const tags = "news guide howto api release design ops faq".split(" ");
  let state = 23;
  const unit = () => { state = (Math.imul(state, 1664525) + 1013904223) >>> 0; return state / 2 ** 32; };
  const pick = (words) => words[Math.floor(unit() * words.length)];
  const word = () => pick(pick([nouns, verbs, modifiers]));
  const some = (least, more, make) => Array.from({ length: least + Math.floor(unit() * more) }, make);
  const sentence = () => {
    const text = some(6, 5, (_, i) => (i % 3 === 2 ? pick(glue) : word())).join(" ");
    return `${text[0].toUpperCase()}${text.slice(1)}.`;
  };
  const markup = {
    title: "Escaping check for search",
    description: "Escaping check: <b>bold</b> & <script>x</script> next to ordinary words: search index.",
    tags: "guide,faq", price: "9.99", rating: "4.5",
  };
  const row = () => ({
    title: some(3, 4, word).join(" "),
    description: some(1, 2, sentence).join(" "),
    tags: [...new Set(some(1, 3, () => pick(tags)))].join(","),
    price: (1 + unit() * unit() * 499).toFixed(2),
    rating: (1 + (unit() + unit()) * 2).toFixed(1),
  });
  return Array.from({ length: count }, (_, i) => (i === 0 ? markup : row()));
}

/** Writes `fixedRows(count)` behind the page, as the keys `<prefix>1` (the row with markup) to `<prefix><count>`. */
async function writeFixed(url, { prefix = "doc:", count }) {
  const response = await fetch(`${url}/api/datasets/import/load`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ format: "json", text: JSON.stringify(fixedRows(count)), prefix, background: false }),
  });
  const job = await response.json();
  if (job.done !== count) throw new Error(`the fixed rows are not written: ${JSON.stringify(job)}`);
}

module.exports = { FIXED_INDEX, addRows, createDataset, fillDataset, fixedRows, offered, pickIndex, writeFixed };
