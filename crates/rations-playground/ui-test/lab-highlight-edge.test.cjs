// Edge-case browser test of the marks and summaries of the Search section of the Search lab: matched
// words drawn as `mark` elements; markers that are unbalanced, at the ends, adjacent, empty or part of
// the document's own text; markup in documents, in separators and in explanations; the fields chosen
// for each; pieces, length and separator of summaries (none, one, many, huge, wrong); both together;
// keys only; chosen return fields; explanations still working; another index; an answer that comes
// after the form changed; keyboard use; a 390 px window; light and dark contrast of the marks and of
// the new controls. It starts its own playground. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { FIXED_INDEX, pickIndex, writeFixed } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");
const OPEN = "\ue000";
const CLOSE = "\ue001";
const TEXTS = ["title", "description"]; // the text fields of the sample index

function startServer() {
  return new Promise((resolve, reject) => {
    const child = spawn(BIN, ["127.0.0.1:0"], { stdio: ["ignore", "pipe", "inherit"] });
    let buffer = "";
    child.stdout.on("data", (chunk) => {
      buffer += chunk;
      const match = buffer.match(/listening on (http:\/\/\S+)/);
      if (match) resolve({ child, url: match[1] });
    });
    child.on("exit", (code) => reject(new Error(`server exited early with ${code}`)));
  });
}

// Every step runs; a failing step is reported at the end, so one bug does not hide the others.
let steps = 0;
const failures = [];
async function step(name, fn) {
  steps += 1;
  process.stdout.write(`${String(steps).padStart(2, "0")} ${name} ... `);
  try {
    await fn();
    console.log("ok");
  } catch (error) {
    console.log("FAILED");
    failures.push(`${name}\n${String(error.stack || error).split("\n").slice(0, 8).join("\n")}`);
  }
}

(async () => {
  assert.ok(BIN, "set PLAYGROUND_BIN to the browser_test_cluster binary");
  fs.mkdirSync(SHOTS, { recursive: true });
  const { child, url } = await startServer();
  const browser = await chromium.launch();
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const page = await context.newPage();
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  page.on("dialog", (d) => { problems.push(`dialog: ${d.message()}`); d.dismiss(); });
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-highlight-${name}.png`) });
  const unexpected = () => problems.filter((p) => !/Failed to load resource/.test(p));

  const sent = [];
  page.on("request", (r) => { if (r.method() === "POST" && r.url().endsWith("/api/lab/search")) sent.push(r.postDataJSON()); });
  const last = () => sent[sent.length - 1];

  const server = async (method, route, body) => {
    const response = await fetch(url + route, {
      method,
      headers: { "x-playground": "1", "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    return { status: response.status, json: text ? JSON.parse(text) : null };
  };
  const makeIndex = async (name, prefix, fields) => {
    const made = await server("POST", "/api/lab/indexes", { name, prefixes: [prefix], fields });
    assert.equal(made.status, 201, JSON.stringify(made.json));
  };
  const world = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
    assert.equal((await server("POST", "/api/lab/indexes", FIXED_INDEX)).status, 201);
    await writeFixed(url, { count: 60 });
    await makeIndex("other", "other:", [{ name: "headline", type: "text" }, { name: "body", type: "text" }]);
    await makeIndex("numbers", "numbers:", [{ name: "n", type: "numeric" }]);
  };
  const openSearch = async (index) => {
    await page.locator("#tab-search").click();
    await pickIndex(page, index);
    await page.waitForFunction((name) => labSearch.def && labSearch.def.name === name, index);
  };
  const idle = () => page.waitForFunction(() => document.querySelector("#lab-search-go").textContent === "Search");
  const run = async (query, limit) => {
    if (query !== undefined) await page.fill("#lab-search-query", query);
    await page.fill("#lab-search-limit", limit === undefined ? "" : limit);
    const before = sent.length;
    await page.locator("#lab-search-go").click();
    await idle();
    return sent.length - before;
  };
  const openGroups = (open) => page.locator("#lab-section-search details.sl-adv").evaluateAll((all, value) => all.forEach((d) => { d.open = value; }), open);
  // Straight into the controls, whatever state they are in.
  const reset = async () => {
    await page.evaluate(() => {
      const click = (box) => { if (box.checked) box.click(); };
      // The field boxes first: they cannot be clicked once their switch is off.
      for (const box of document.querySelectorAll("#lab-search-marks [data-hl-field]:checked, #lab-search-marks [data-sm-field]:checked, #lab-search-returns-list [data-return]:checked")) box.click();
      for (const id of ["lab-search-keys-only", "lab-search-hl", "lab-search-sm", "lab-search-scores", "lab-search-explain"]) click(document.getElementById(id));
      for (const id of ["lab-search-sm-frags", "lab-search-sm-len", "lab-search-sm-sep", "lab-search-limit"]) {
        const input = document.getElementById(id);
        input.value = "";
        input.dispatchEvent(new Event("input", { bubbles: true }));
      }
    });
  };
  const requestJson = async () => JSON.parse(await page.locator("#lab-search-json").textContent());
  const answer = (route, json, status) => route.fulfill({ status: status || 200, contentType: "application/json", body: JSON.stringify(json) });
  const doc = (key, fields, extra) => ({ key, score: null, explanation: null, fields: Object.entries(fields).map(([name, value]) => ({ name, value })), ...extra });
  const mock = (fn) => page.route("**/api/lab/search", fn);
  const unmock = () => page.unroute("**/api/lab/search");

  // Draws one made-up answer and returns what the cell of the first row holds, node by node.
  const draw = async (fields, { highlight = true, keys } = {}) => {
    await mock((route) => answer(route, { total: 1, elapsed_ms: 1, documents: [doc("k:1", fields)] }));
    const box = page.locator("#lab-search-hl");
    if ((await box.isChecked()) !== highlight) await box.click();
    await page.fill("#lab-search-query", "x");
    await page.locator("#lab-search-go").click();
    await idle();
    await unmock();
    return page.locator("#lab-search-table tbody tr").first().locator("td[data-field]").evaluateAll((cells) => cells.map((cell) => ({
      field: cell.dataset.field,
      html: cell.innerHTML,
      nodes: [...cell.querySelectorAll(".sl-val, .muted")].flatMap((v) => [...v.childNodes].map((n) => (n.nodeType === 3 ? { text: n.textContent } : { tag: n.tagName.toLowerCase(), text: n.textContent }))),
      elements: [...cell.querySelectorAll("*")].map((n) => n.tagName.toLowerCase()),
    })));
  };
  const marksOf = (cell) => cell.nodes.filter((n) => n.tag === "mark").map((n) => n.text);
  const plainOf = (cell) => cell.nodes.filter((n) => !n.tag).map((n) => n.text).join("");

  try {
    await page.goto(url);
    await world();
    await page.locator("#tab-datasets").click();
    await page.waitForFunction(() => document.querySelector("#dataset-count")?.innerText !== "");
    await openSearch("docs");

    // ------------------------------------------------------------ the controls
    await step("the section holds marks and summaries controls, off at first, and the request carries neither", async () => {
      assert.equal(await page.locator("#lab-search-marks").count(), 1);
      assert.equal(await page.locator("#lab-search-hl").isChecked(), false);
      assert.equal(await page.locator("#lab-search-sm").isChecked(), false);
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "off");
      assert.equal(await page.locator("#lab-search-sum-sm").innerText(), "off");
      assert.equal(await page.locator("#lab-search-hl-set").evaluate((n) => n.disabled), true, "the fields wait for the switch");
      assert.equal(await page.locator("#lab-search-sm-set").evaluate((n) => n.disabled), true);
      assert.deepEqual(await page.locator("#lab-search-hl-fields [data-hl-field]").evaluateAll((n) => n.map((b) => b.dataset.hlField)), ["title", "description"]);
      assert.deepEqual(await page.locator("#lab-search-sm-fields [data-sm-field]").evaluateAll((n) => n.map((b) => b.dataset.smField)), ["title", "description"]);
      const body = await requestJson();
      assert.equal("highlight" in body || "summarize" in body, false);
      await run("search", "3");
      assert.equal("highlight" in last() || "summarize" in last(), false);
      assert.equal(await page.locator("#lab-search-table mark").count(), 0);
    });

    await step("plain product words only: no command words, no field names of the wire format on the page", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-sm").check();
      const text = await page.locator("#lab-search-marks").evaluate((n) => `${n.innerText} ${[...n.querySelectorAll("[title],[placeholder],[aria-label]")].map((e) => `${e.title} ${e.placeholder || ""} ${e.getAttribute("aria-label")}`).join(" ")}`);
      assert.doesNotMatch(text, /\bFT\.|HIGHLIGHT|SUMMARIZE|FRAGS|SEPARATOR|\bTAGS\b|\bLEN\b|\bFIELDS\b/, `${text.match(/\bFT\.|HIGHLIGHT|SUMMARIZE|FRAGS|SEPARATOR|\bTAGS\b|\bLEN\b|\bFIELDS\b/)}`);
      assert.doesNotMatch(text, /\bfrags\b|\bsummarize\b|\bhighlight\b|explain_score/, text);
      await reset();
      await openGroups(false);
    });

    await step("marking sends the two private characters, and the ticked fields only when some are ticked", async () => {
      await page.locator("#lab-search-hl").check();
      assert.deepEqual((await requestJson()).highlight, { open: OPEN, close: CLOSE, fields: TEXTS }, "none ticked names every text field");
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "all text fields");
      await openGroups(true);
      await page.locator('[data-hl-field="title"]').check();
      assert.deepEqual((await requestJson()).highlight, { open: OPEN, close: CLOSE, fields: ["title"] });
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "1 field");
      await page.locator('[data-hl-field="description"]').check();
      assert.deepEqual((await requestJson()).highlight.fields, ["title", "description"]);
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "2 fields");
      await page.locator('[data-hl-field="title"]').uncheck();
      await page.locator('[data-hl-field="description"]').uncheck();
      assert.deepEqual((await requestJson()).highlight.fields, TEXTS, "unticking all goes back to every text field");
      await page.locator("#lab-search-hl").uncheck();
      assert.equal("highlight" in (await requestJson()), false);
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "off");
      await openGroups(false);
    });

    await step("marking all fields marks the matched words of the title and of the description and nothing else", async () => {
      await page.locator("#lab-search-hl").check();
      await run("search index", "20");
      const rows = await page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((trs) => trs.map((tr) => ({
        title: [...tr.querySelectorAll('td[data-field="title"] mark')].map((m) => m.textContent),
        description: [...tr.querySelectorAll('td[data-field="description"] mark')].map((m) => m.textContent),
        tags: tr.querySelectorAll('td[data-field="tags"] mark').length,
        price: tr.querySelectorAll('td[data-field="price"] mark').length,
      })));
      assert.ok(rows.length >= 5);
      assert.ok(rows.some((r) => r.title.length) && rows.some((r) => r.description.length), "both text fields are marked somewhere");
      assert.ok(rows.every((r) => r.tags === 0 && r.price === 0), "only text fields are marked");
      for (const word of rows.flatMap((r) => [...r.title, ...r.description])) assert.match(word, /^(search|index)/i, word);
      assert.equal(await page.locator("#lab-search-table").evaluate((t) => /[\ue000\ue001]/.test(t.textContent)), false, "no private character is left on the page");
      await reset();
    });

    await step("marking one field marks that field only", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator('[data-hl-field="title"]').check();
      await run("search index", "20");
      assert.ok((await page.locator('#lab-search-table td[data-field="title"] mark').count()) >= 3);
      assert.equal(await page.locator('#lab-search-table td[data-field="description"] mark').count(), 0);
      await page.locator('[data-hl-field="title"]').uncheck();
      await page.locator('[data-hl-field="description"]').check();
      await run("search index", "20");
      assert.equal(await page.locator('#lab-search-table td[data-field="title"] mark').count(), 0);
      assert.ok((await page.locator('#lab-search-table td[data-field="description"] mark').count()) >= 3);
      await reset();
      await openGroups(false);
    });

    // ------------------------------------------------------------ drawing marked text
    await step("markers at the start, the end, between words and next to each other become separate marks", async () => {
      const [cell] = await draw({ title: `${OPEN}start${CLOSE} mid ${OPEN}end${CLOSE}` });
      assert.deepEqual(cell.nodes, [{ tag: "mark", text: "start" }, { text: " mid " }, { tag: "mark", text: "end" }]);
      const [adjacent] = await draw({ title: `${OPEN}a${CLOSE}${OPEN}b${CLOSE}${OPEN}c${CLOSE}` });
      assert.deepEqual(adjacent.nodes, [{ tag: "mark", text: "a" }, { tag: "mark", text: "b" }, { tag: "mark", text: "c" }]);
      const [spaced] = await draw({ title: `${OPEN}a${CLOSE} ${OPEN}b${CLOSE}` });
      assert.deepEqual(spaced.nodes, [{ tag: "mark", text: "a" }, { text: " " }, { tag: "mark", text: "b" }]);
      const [whole] = await draw({ title: `${OPEN}everything${CLOSE}` });
      assert.deepEqual(whole.nodes, [{ tag: "mark", text: "everything" }]);
      await reset();
    });

    await step("unbalanced markers are tolerated: an unclosed match runs to the end, strays are dropped, nothing throws", async () => {
      const cases = [
        [`x ${OPEN}open`, [{ text: "x " }, { tag: "mark", text: "open" }]],
        [`stray${CLOSE} tail`, [{ text: "stray tail" }]],
        [`${OPEN}a${OPEN}b${CLOSE}`, [{ tag: "mark", text: "ab" }]],
        [`${OPEN}a${CLOSE}${CLOSE}z`, [{ tag: "mark", text: "a" }, { text: "z" }]],
        [`${CLOSE}${OPEN}a${CLOSE}`, [{ tag: "mark", text: "a" }]],
        [`x${OPEN}${CLOSE}y`, [{ text: "x" }, { text: "y" }]],
        [`${OPEN}${OPEN}${OPEN}`, null],
        [`${CLOSE}${CLOSE}`, null],
        [`${OPEN}${CLOSE}`, null],
      ];
      for (const [text, want] of cases) {
        const [cell] = await draw({ title: text });
        if (want === null) {
          assert.equal(await page.locator('#lab-search-table td[data-field="title"]').innerText(), "(empty)", JSON.stringify(text));
          assert.equal(cell.elements.includes("mark"), false);
        } else {
          assert.deepEqual(cell.nodes, want, JSON.stringify(text));
        }
      }
      assert.deepEqual(unexpected(), []);
      await reset();
    });

    await step("markup in a document, inside a match or outside, is shown as characters and creates no element", async () => {
      await page.evaluate(() => { window.__xss = 0; });
      const evil = `<b>bold</b> ${OPEN}<script>window.__xss=1</script>${CLOSE} <img src=x onerror="window.__xss=2"> ${OPEN}</mark><b>x${CLOSE} &amp; &lt;i&gt;`;
      const [cell] = await draw({ title: evil });
      assert.deepEqual(cell.elements.filter((e) => e !== "mark" && e !== "span"), []);
      assert.equal(cell.elements.filter((e) => e === "mark").length, 2);
      assert.deepEqual(marksOf(cell), ["<script>window.__xss=1</script>", "</mark><b>x"]);
      assert.equal(plainOf(cell), "<b>bold</b>  <img src=x onerror=\"window.__xss=2\">  &amp; &lt;i&gt;");
      assert.equal(await page.locator("#lab-search-table b, #lab-search-table script, #lab-search-table img, #lab-search-table i").count(), 0);
      assert.equal(await page.evaluate(() => window.__xss), 0);
      await reset();
    });

    await step("a document that holds the private characters itself: shown by name when marks are off, marked when on, never an element", async () => {
      const text = `before ${OPEN}own${CLOSE} after`;
      const [off] = await draw({ title: text }, { highlight: false });
      assert.deepEqual(off.nodes, [{ text: "before " }, { tag: "span", text: "U+E000" }, { text: "own" }, { tag: "span", text: "U+E001" }, { text: " after" }]);
      assert.equal(off.elements.includes("mark"), false);
      assert.equal(await page.locator("#lab-search-table td[data-field=title] .sl-esc").count(), 2);
      const [on] = await draw({ title: text }, { highlight: true });
      assert.deepEqual(on.nodes, [{ text: "before " }, { tag: "mark", text: "own" }, { text: " after" }]);
      await reset();
    });

    await step("empty and single-character values, and a field with only a mark", async () => {
      const cells = await draw({ a: "", b: `${OPEN}z${CLOSE}`, c: "q" });
      assert.deepEqual(cells.map((c) => c.field), ["a", "b", "c"]);
      assert.equal(await page.locator('#lab-search-table td[data-field="a"]').innerText(), "(empty)");
      assert.deepEqual(cells[1].nodes, [{ tag: "mark", text: "z" }]);
      assert.deepEqual(cells[2].nodes, [{ text: "q" }]);
      await reset();
    });

    await step("astral characters survive marking and clipping without a broken pair", async () => {
      const smile = "\u{1F600}";
      const [cell] = await draw({ title: `${OPEN}${smile}${CLOSE}${smile}${OPEN}${smile}${smile}${CLOSE}` });
      assert.deepEqual(cell.nodes, [{ tag: "mark", text: smile }, { text: smile }, { tag: "mark", text: smile + smile }]);
      // Clipped right between the two halves of a pair: the cut moves back, no lone half is shown.
      const long = `${"a".repeat(159)}${OPEN}${smile}${smile}${CLOSE}${"b".repeat(50)}`;
      const [clipped] = await draw({ title: long });
      const shown = clipped.nodes.map((n) => n.text).join("");
      assert.doesNotMatch(shown, /[\ud800-\udbff](?![\udc00-\udfff])/);
      assert.doesNotMatch(shown, /(?<![\ud800-\udbff])[\udc00-\udfff]/);
      assert.ok(shown.endsWith("…"));
      await reset();
    });

    await step("a long marked value is clipped with show more and show less, and the marks stay marks", async () => {
      const long = `${OPEN}head${CLOSE} ${"w ".repeat(120)}${OPEN}tail${CLOSE}`;
      const [cell] = await draw({ title: long });
      assert.deepEqual(marksOf(cell), ["head"]);
      assert.ok(cell.nodes.map((n) => n.text).join("").endsWith("…"));
      const more = page.locator('#lab-search-table td[data-field="title"] .sl-more');
      assert.equal(await more.innerText(), "show more");
      await more.click();
      assert.equal(await more.innerText(), "show less");
      assert.equal(await more.getAttribute("aria-expanded"), "true");
      assert.deepEqual(await page.locator('#lab-search-table td[data-field="title"] mark').allInnerTexts(), ["head", "tail"]);
      await more.click();
      assert.equal(await more.innerText(), "show more");
      assert.deepEqual(await page.locator('#lab-search-table td[data-field="title"] mark').allInnerTexts(), ["head"]);
      // A cut inside a match keeps the part of the match that fits.
      const [inside] = await draw({ title: `${"a".repeat(150)}${OPEN}${"m".repeat(80)}${CLOSE}` });
      assert.equal(marksOf(inside)[0].length, 10);
      await reset();
    });

    await step("a value without markers is drawn as before with marks on: plain text, clipped as usual", async () => {
      const [cell] = await draw({ title: "no match here" });
      assert.deepEqual(cell.nodes, [{ text: "no match here" }]);
      const [long] = await draw({ title: "x".repeat(400) });
      assert.equal(long.nodes[0].text.length, 161);
      await reset();
    });

    // ------------------------------------------------------------ summaries
    await step("summaries send nothing but what was typed; blank numbers and separator mean the defaults", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      assert.deepEqual((await requestJson()).summarize, { fields: TEXTS });
      assert.equal(await page.locator("#lab-search-sum-sm").innerText(), "all text fields");
      await page.fill("#lab-search-sm-frags", "2");
      assert.deepEqual((await requestJson()).summarize, { fields: TEXTS, frags: 2 });
      await page.fill("#lab-search-sm-len", "7");
      await page.fill("#lab-search-sm-sep", " | ");
      assert.deepEqual((await requestJson()).summarize, { fields: TEXTS, frags: 2, len: 7, separator: " | " });
      await page.locator('[data-sm-field="description"]').check();
      assert.deepEqual((await requestJson()).summarize, { fields: ["description"], frags: 2, len: 7, separator: " | " });
      assert.equal(await page.locator("#lab-search-sum-sm").innerText(), "1 field");
      await page.fill("#lab-search-sm-sep", "");
      assert.equal("separator" in (await requestJson()).summarize, false, "an empty separator is the default one");
      await page.fill("#lab-search-sm-len", "0");
      assert.equal((await requestJson()).summarize.len, 0);
      await reset();
      await openGroups(false);
    });

    await step("summaries are shorter with one piece of five words, in the chosen field only", async () => {
      await openGroups(true);
      await run("search", "10");
      const cells = () => page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((trs) => Object.fromEntries(trs.map((tr) => [tr.dataset.key, Object.fromEntries([...tr.querySelectorAll("td[data-field]")].map((td) => [td.dataset.field, td.textContent]))])));
      const full = await cells();
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "5");
      await run("search", "10");
      assert.deepEqual(last().summarize, { fields: ["description"], frags: 1, len: 5 });
      const short = await cells();
      assert.deepEqual(Object.keys(short).sort(), Object.keys(full).sort());
      const keys = Object.keys(full);
      assert.ok(keys.every((key) => short[key].description.length < full[key].description.length), "descriptions are shorter");
      assert.ok(keys.every((key) => short[key].title === full[key].title), "the title is left whole");
      assert.ok(keys.every((key) => short[key].description.split(/\s+/).filter(Boolean).length <= 7));
      await reset();
      await openGroups(false);
    });

    await step("summaries with no pieces leave no text, one piece is short, many pieces are joined by the separator", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await page.locator("#lab-search-sm").uncheck();
      await run("search", "5");
      const whole = await page.locator('#lab-search-table td[data-field="description"]').allInnerTexts();
      await page.locator("#lab-search-sm").check();
      await page.fill("#lab-search-sm-frags", "0");
      await run("search", "5");
      const texts = await page.locator('#lab-search-table td[data-field="description"]').allInnerTexts();
      assert.equal(texts.length, 5);
      assert.ok(texts.every((t, i) => t.length < whole[i].length && t.length <= 8), `${texts.join("|")} of ${whole.join("|")}`);
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "3");
      await run("search", "5");
      const one = await page.locator('#lab-search-table td[data-field="description"]').allInnerTexts();
      await page.fill("#lab-search-sm-frags", "6");
      await page.fill("#lab-search-sm-sep", " ~~ ");
      await run("search", "5");
      const many = await page.locator('#lab-search-table td[data-field="description"]').allInnerTexts();
      assert.ok(many.some((t) => t.includes(" ~~ ")), many.join("|"));
      assert.ok(many.every((t, i) => t.length >= one[i].length), "more pieces are never shorter than one");
      await reset();
      await openGroups(false);
    });

    await step("a length of 0 and the largest length both run and are answered", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      for (const len of ["0", "4294967295"]) {
        await page.fill("#lab-search-sm-len", len);
        assert.equal(await run("search", "3"), 1);
        assert.equal(last().summarize.len, Number(len));
        assert.equal(await page.locator("#lab-section-search .sl-error").isVisible(), false, len);
        assert.equal(await page.locator("#lab-search-table tbody tr[data-key]").count(), 3, len);
      }
      await reset();
      await openGroups(false);
    });

    await step("a separator with markup is shown as text and creates no element", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await page.fill("#lab-search-sm-frags", "6");
      await page.fill("#lab-search-sm-len", "2");
      await page.fill("#lab-search-sm-sep", "<i>-</i><script>window.__xss=3</script>");
      await page.evaluate(() => { window.__xss = 0; });
      await run("search", "5");
      assert.equal(last().summarize.separator, "<i>-</i><script>window.__xss=3</script>");
      const texts = await page.locator('#lab-search-table td[data-field="description"]').allInnerTexts();
      assert.ok(texts.some((t) => t.includes("<i>-</i><script>")), texts.join("|"));
      assert.equal(await page.locator("#lab-search-table i, #lab-search-table script").count(), 0);
      assert.equal(await page.evaluate(() => window.__xss), 0);
      await reset();
      await openGroups(false);
    });

    await step("a whitespace separator is sent as typed; a blank one is left out", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      await page.fill("#lab-search-sm-sep", " ");
      assert.equal((await requestJson()).summarize.separator, " ");
      await page.fill("#lab-search-sm-sep", "");
      assert.equal("separator" in (await requestJson()).summarize, false);
      await reset();
      await openGroups(false);
    });

    await step("wrong numbers are explained, flagged, and nothing is sent; switching summaries off lets the search through", async () => {
      await openGroups(true);
      await page.locator("#lab-search-sm").check();
      const before = sent.length;
      for (const [id, bad, words] of [
        ["lab-search-sm-frags", "-1", /pieces per field must be a whole number, 0 or more/],
        ["lab-search-sm-frags", "1.5", /pieces per field must be a whole number/],
        ["lab-search-sm-frags", "4294967296", /pieces per field must be a whole number/],
        ["lab-search-sm-frags", "1e3", /pieces per field must be a whole number/],
        ["lab-search-sm-frags", "99999999999999999999", /pieces per field must be a whole number/],
        ["lab-search-sm-len", "-5", /words per piece must be a whole number, 0 or more/],
        ["lab-search-sm-len", "2.5", /words per piece must be a whole number/],
        ["lab-search-sm-len", "4294967296", /words per piece must be a whole number/],
      ]) {
        await page.fill(`#${id}`, bad);
        await page.locator("#lab-search-go").click();
        assert.match(await page.locator("#lab-search-problem").innerText(), words, `${id}=${bad}`);
        assert.equal(await page.locator(`#${id}`).getAttribute("aria-invalid"), "true", `${id}=${bad}`);
        const other = id === "lab-search-sm-frags" ? "lab-search-sm-len" : "lab-search-sm-frags";
        assert.equal(await page.locator(`#${other}`).getAttribute("aria-invalid"), "false");
        assert.match(await page.locator("#lab-search-json").textContent(), /^Nothing to send yet: /);
        await page.fill(`#${id}`, "");
      }
      assert.equal(sent.length, before, "nothing was sent");
      // A wrong number in a switched-off group does not matter.
      await page.fill("#lab-search-sm-frags", "-1");
      await page.locator("#lab-search-sm").uncheck();
      assert.equal(await run("search", "2"), 1);
      assert.equal("summarize" in last(), false);
      assert.equal(await page.locator("#lab-search-problem").isVisible(), false);
      assert.equal(await page.locator("#lab-search-sm-frags").getAttribute("aria-invalid"), "false");
      await reset();
      await openGroups(false);
    });

    await step("marking and summaries together: marks sit inside the short pieces, the text is shorter, the request has both", async () => {
      await openGroups(true);
      const byKey = () => page.locator('#lab-search-table tbody tr[data-key]').evaluateAll((trs) => Object.fromEntries(trs.map((tr) => [tr.dataset.key, tr.querySelector('td[data-field="description"]').textContent])));
      await run("search index", "10");
      const full = await byKey();
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-sm").check();
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "3");
      await run("search index", "10");
      assert.deepEqual(last().highlight, { open: OPEN, close: CLOSE, fields: TEXTS });
      assert.deepEqual(last().summarize, { fields: TEXTS, frags: 1, len: 3 });
      const short = await byKey();
      const long = Object.keys(full).filter((key) => full[key].split(/\s+/).length > 8);
      assert.ok(long.length >= 5, "enough long descriptions to compare");
      assert.ok(long.every((key) => short[key].length < full[key].length), `${JSON.stringify(short)} of ${JSON.stringify(full)}`);
      assert.ok((await page.locator("#lab-search-table mark").count()) >= 3);
      assert.equal(await page.locator("#lab-search-table").evaluate((t) => /[\ue000\ue001]/.test(t.textContent)), false);
      assert.match(await page.locator("#lab-search-json").textContent(), /"highlight"[\s\S]*"summarize"/);
      await reset();
      await openGroups(false);
    });

    await step("marking one field and summarizing another works in one search", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator('[data-hl-field="title"]').check();
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "3");
      await run("search", "10");
      assert.ok((await page.locator('#lab-search-table td[data-field="title"] mark').count()) >= 3);
      assert.equal(await page.locator('#lab-search-table td[data-field="description"] mark').count(), 0);
      await reset();
      await openGroups(false);
    });

    // ------------------------------------------------------------ interplay
    await step("marking every field next to a summary of one field still marks the other fields", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "4");
      await run("search index", "20");
      assert.deepEqual(last().highlight.fields, TEXTS);
      assert.deepEqual(last().summarize.fields, ["description"]);
      assert.ok((await page.locator('#lab-search-table td[data-field="title"] mark').count()) >= 3, "the title is marked");
      assert.ok((await page.locator('#lab-search-table td[data-field="description"] mark').count()) >= 3, "the summary is marked");
      // And a summary of every field next to a marked title still cuts the description.
      await page.locator('[data-sm-field="description"]').uncheck();
      await page.locator('[data-hl-field="title"]').check();
      await run("search index", "20");
      assert.equal(await page.locator('#lab-search-table td[data-field="description"] mark').count(), 0);
      const lengths = await page.locator('#lab-search-table td[data-field="description"]').evaluateAll((n) => n.map((c) => c.textContent.length));
      assert.ok(lengths.some((n) => n > 0) && lengths.every((n) => n < 60), lengths.join());
      await reset();
      await openGroups(false);
    });

    await step("keys only: the two switches are off with a hint, the request carries neither, switching back restores them", async () => {
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-sm").check();
      assert.ok("highlight" in (await requestJson()) && "summarize" in (await requestJson()));
      await page.locator("#lab-search-keys-only").check();
      assert.equal(await page.locator("#lab-search-hl").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-sm").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-marks-note").isVisible(), true);
      assert.match(await page.locator("#lab-search-marks-note").innerText(), /Keys only returns no text/);
      assert.equal(await page.locator("#lab-search-sum-hl").innerText(), "keys only");
      assert.equal(await page.locator("#lab-search-sum-sm").innerText(), "keys only");
      const body = await requestJson();
      assert.equal("highlight" in body || "summarize" in body, false);
      assert.equal(body.no_content, true);
      await run("search", "4");
      assert.equal("highlight" in last() || "summarize" in last(), false);
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((th) => th.textContent)), ["#", "Key"]);
      assert.equal(await page.locator("#lab-search-table mark").count(), 0);
      await page.locator("#lab-search-keys-only").uncheck();
      assert.equal(await page.locator("#lab-search-hl").isDisabled(), false);
      assert.equal(await page.locator("#lab-search-marks-note").isVisible(), false);
      assert.ok("highlight" in (await requestJson()) && "summarize" in (await requestJson()), "the switches kept their state");
      await run("search", "4");
      assert.ok((await page.locator("#lab-search-table mark").count()) >= 1);
      await reset();
    });

    await step("with return fields chosen, only those columns come back and the marks are in them", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator('[data-return="title"]').check();
      await run("search", "10");
      assert.deepEqual(last().return_fields, [{ name: "title" }]);
      assert.deepEqual(await page.locator("#lab-search-table thead th[data-field]").evaluateAll((n) => n.map((th) => th.dataset.field)), ["title"]);
      assert.ok((await page.locator('#lab-search-table td[data-field="title"] mark').count()) >= 3);
      await page.locator("#lab-search-sm").check();
      await page.fill("#lab-search-sm-len", "2");
      await run("search", "10");
      assert.deepEqual(await page.locator("#lab-search-table thead th[data-field]").evaluateAll((n) => n.map((th) => th.dataset.field)), ["title"]);
      assert.ok((await page.locator("#lab-search-table mark").count()) >= 1);
      await reset();
      await openGroups(false);
    });

    await step("explain still works with marks and summaries: scores, a tree per row, marks drawn", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-explain").check();
      await run("search index", "4");
      assert.equal(last().explain_score, true);
      assert.deepEqual(last().highlight, { open: OPEN, close: CLOSE, fields: TEXTS });
      const buttons = page.locator("#lab-search-table .sl-score .sl-more");
      assert.equal(await buttons.count(), 4);
      assert.ok((await page.locator("#lab-search-table mark").count()) >= 2);
      await buttons.first().click();
      const why = page.locator(".sl-why-row").first();
      assert.equal(await why.isVisible(), true);
      assert.match(await why.innerText(), /BM25/);
      assert.equal(await why.locator("mark").count(), 0, "the explanation holds no marks");
      await page.locator("#lab-search-sm").check();
      await page.fill("#lab-search-sm-len", "3");
      await run("search index", "4");
      assert.equal(await page.locator("#lab-search-table .sl-score .sl-more").count(), 4);
      await reset();
      await openGroups(false);
    });

    await step("a search that was sent with marks draws marks even when the switch is flipped while it runs", async () => {
      let release;
      const gate = new Promise((resolve) => { release = resolve; });
      await mock(async (route) => {
        await gate;
        answer(route, { total: 1, elapsed_ms: 1, documents: [doc("k:1", { title: `a ${OPEN}b${CLOSE} c` })] });
      });
      await page.locator("#lab-search-hl").check();
      await page.fill("#lab-search-query", "b");
      await page.locator("#lab-search-go").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-go").textContent === "Searching…");
      await page.locator("#lab-search-hl").uncheck();
      release();
      await idle();
      await unmock();
      assert.deepEqual(await page.locator('#lab-search-table td[data-field="title"] mark').allInnerTexts(), ["b"]);
      assert.equal(await page.locator("#lab-search-hl").isChecked(), false);
      await reset();
    });

    await step("another index: the ticked fields are cleared, its own text fields are listed, the switches keep their state", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator('[data-hl-field="title"]').check();
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="description"]').check();
      await openSearch("other");
      assert.deepEqual(await page.locator("#lab-search-hl-fields [data-hl-field]").evaluateAll((n) => n.map((b) => [b.dataset.hlField, b.checked])), [["headline", false], ["body", false]]);
      assert.deepEqual(await page.locator("#lab-search-sm-fields [data-sm-field]").evaluateAll((n) => n.map((b) => [b.dataset.smField, b.checked])), [["headline", false], ["body", false]]);
      const body = await requestJson();
      assert.deepEqual(body.highlight, { open: OPEN, close: CLOSE, fields: ["headline", "body"] });
      assert.deepEqual(body.summarize, { fields: ["headline", "body"] });
      assert.equal(await page.locator("#lab-search-hl").isChecked(), true);
      await openSearch("numbers");
      for (const id of ["lab-search-hl-fields", "lab-search-sm-fields"]) {
        assert.equal(await page.locator(`#${id}`).innerText(), "This index has no text fields.");
      }
      await openSearch("docs");
      assert.deepEqual(await page.locator("#lab-search-hl-fields [data-hl-field]").evaluateAll((n) => n.map((b) => b.checked)), [false, false]);
      await reset();
      await openGroups(false);
    });

    await step("the keyboard reaches the switches and the numbers; space toggles; the groups open from the keyboard", async () => {
      await page.locator("#lab-search-hl").focus();
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#lab-search-hl").isChecked(), true);
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-search-sm");
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#lab-search-sm").isChecked(), true);
      await page.keyboard.press("Tab");
      assert.match(await page.evaluate(() => document.activeElement.textContent), /Marking/);
      await page.keyboard.press("Enter");
      assert.equal(await page.locator("#lab-search-hl-set").isVisible(), true);
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.dataset.hlField), "title");
      await page.keyboard.press("Space");
      assert.deepEqual((await requestJson()).highlight.fields, ["title"]);
      // Ctrl+Enter in the query box still runs the search with the marks.
      await page.locator("#lab-search-query").focus();
      const before = sent.length;
      await page.keyboard.press("Control+Enter");
      await idle();
      assert.ok(sent.length >= before + 1);
      assert.deepEqual(last().highlight.fields, ["title"]);
      await reset();
      await openGroups(false);
    });

    await step("the controls are labelled: every box and number has a name a screen reader can say", async () => {
      await openGroups(true);
      await page.locator("#lab-search-hl").check();
      await page.locator("#lab-search-sm").check();
      const unnamed = await page.locator("#lab-search-marks").evaluate((section) => [...section.querySelectorAll("input")].filter((input) => {
        const label = input.closest("label");
        return !(label && label.textContent.trim()) && !input.getAttribute("aria-label");
      }).map((input) => input.id || input.outerHTML));
      assert.deepEqual(unexpected(), []);
      assert.deepEqual(unnamed, []);
      assert.ok((await page.locator("#lab-search-marks legend").count()) === 2, "each field list has a legend");
      await reset();
      await openGroups(false);
    });

    // ------------------------------------------------------------ looks
    const contrast = () => page.evaluate(() => {
      const canvas = document.createElement("canvas");
      canvas.width = canvas.height = 1;
      const g2d = canvas.getContext("2d", { willReadFrequently: true });
      const parse = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = "#000"; g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return { r: d[0], g: d[1], b: d[2], a: d[3] / 255 }; };
      const lum = ({ r, g, b }) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b); };
      const over = (top, under) => ({ r: top.r * top.a + under.r * (1 - top.a), g: top.g * top.a + under.g * (1 - top.a), b: top.b * top.a + under.b * (1 - top.a), a: 1 });
      const background = (node) => {
        const layers = [];
        for (let n = node; n; n = n.parentElement) { const c = parse(getComputedStyle(n).backgroundColor); if (c.a > 0) layers.push(c); if (c.a === 1) break; }
        let base = { r: 255, g: 255, b: 255, a: 1 };
        for (const layer of layers.reverse()) base = over(layer, base);
        return base;
      };
      const ratio = (fg, back) => { const [a, b] = [lum(over(fg, back)), lum(back)]; return Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100; };
      const out = [];
      const selectors = [
        "#lab-search-table mark.sl-mark", "#lab-search-table .sl-esc", "#lab-search-table .sl-val", "#lab-search-table .sl-more",
        "#lab-search-marks h4", "#lab-search-marks .sl-toggle", "#lab-search-marks .sl-adv summary span", "#lab-search-marks .sl-adv summary .tag",
        "#lab-search-marks legend", "#lab-search-marks .hint", "#lab-search-marks label:not(.sl-toggle)", "#lab-search-marks .sl-none",
      ];
      for (const selector of selectors) {
        for (const node of document.querySelectorAll(selector)) {
          if (node.offsetParent === null || !node.textContent.trim()) continue;
          const back = background(node);
          out.push({ what: `${selector} "${node.textContent.trim().slice(0, 16)}"`, ratio: ratio(parse(getComputedStyle(node).color), back) });
          break;
        }
      }
      // Every ticked pill, unticked pill, the typed text and the placeholder of the new inputs.
      for (const node of document.querySelectorAll("#lab-search-marks .sl-toggle")) {
        if (node.offsetParent === null || node.querySelector("input:disabled")) continue;
        out.push({ what: `${node.querySelector("input").checked ? "ticked" : "unticked"} pill "${node.textContent.trim()}"`, ratio: ratio(parse(getComputedStyle(node).color), background(node)) });
      }
      for (const id of ["lab-search-sm-frags", "lab-search-sm-sep"]) {
        const node = document.getElementById(id);
        if (node.offsetParent === null) continue;
        const back = background(node);
        out.push({ what: `#${id} placeholder`, ratio: ratio(parse(getComputedStyle(node, "::placeholder").color), back) });
        out.push({ what: `#${id} text`, ratio: ratio(parse(getComputedStyle(node).color), back) });
      }
      // The mark itself, and its underline line, against the card behind it.
      for (const mark of [...document.querySelectorAll("#lab-search-table mark.sl-mark")].slice(0, 1)) {
        const style = getComputedStyle(mark);
        const card = background(mark.closest("td"));
        out.push({ what: "mark fill against the card", ratio: ratio(parse(style.backgroundColor), card), nontext: true });
      }
      return out;
    });

    await step("light and dark mode: marks, the stray-character name and every new control read at 4.5:1 or more", async () => {
      for (const mode of ["light", "dark"]) {
        await page.emulateMedia({ colorScheme: mode });
        await openSearch("docs");
        await openGroups(true);
        await page.locator("#lab-search-hl").check();
        await page.locator("#lab-search-sm").check();
        await page.locator('[data-hl-field="title"]').check();
        await page.fill("#lab-search-sm-frags", "2");
        await page.fill("#lab-search-sm-sep", " ... ");
        await page.fill("#lab-search-query", "search");
        // Real marks, then a made-up answer with a stray private character shown by name.
        await run("search", "5");
        const real = await contrast();
        await mock((route) => answer(route, { total: 1, elapsed_ms: 1, documents: [doc("k:1", { title: `${OPEN}hit${CLOSE} ok` })] }));
        await page.locator("#lab-search-hl").uncheck();
        await page.locator("#lab-search-go").click();
        await idle();
        await unmock();
        const named = await contrast();
        await page.locator("#lab-search-hl").check();
        for (const [look, found, wanted] of [["real marks", real, 14], ["stray character", named, 12]]) {
          assert.ok(found.length >= wanted, `${mode} ${look}: only ${found.length} probed: ${found.map((f) => f.what).join("; ")}`);
          assert.deepEqual(found.filter((r) => r.ratio < 4.5 && !r.nontext), [], `low contrast in ${mode} mode (${look})`);
        }
        assert.ok(real.some((r) => r.what.startsWith("#lab-search-table mark.sl-mark")), "a mark was probed");
        assert.ok(named.some((r) => r.what.startsWith("#lab-search-table .sl-esc")), "a named character was probed");
        assert.ok(real.some((r) => r.what.startsWith("ticked pill")) && real.some((r) => r.what.startsWith("unticked pill")));
        // The mark fill is a tint, not the only cue: it also has an underline and a heavier weight.
        await page.locator("#lab-search-go").click();
        await idle();
        const markCue = await page.locator("#lab-search-table mark").first().evaluate((n) => ({ w: Number(getComputedStyle(n).fontWeight), shadow: getComputedStyle(n).boxShadow }));
        assert.ok(markCue.w >= 600 && markCue.shadow !== "none", JSON.stringify(markCue));
        await page.evaluate(() => window.scrollTo(0, 0));
        await shot(mode);
        await reset();
        await openGroups(false);
      }
      await page.emulateMedia({ colorScheme: "light" });
    });

    await step("a 390 px window has no sideways scroll with the groups open, long marks, a long separator and a problem line", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 }, colorScheme: "dark" });
      const small = await phone.newPage();
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      const overflowing = () => small.evaluate(() => {
        const limit = document.documentElement.clientWidth;
        return {
          scroll: document.documentElement.scrollWidth - limit,
          out: [...document.querySelectorAll("#lab-pages *, #picker-bar *")].filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
            .filter((n) => {
              for (let up = n.parentElement; up && up.id !== "lab-pages"; up = up.parentElement) {
                if (/auto|scroll|hidden/.test(getComputedStyle(up).overflowX) && up.getBoundingClientRect().right <= limit + 1) return false;
              }
              return true;
            })
            .slice(0, 5).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className} right=${Math.round(n.getBoundingClientRect().right)}`),
        };
      });
      try {
        await small.goto(url);
        await small.locator("#tab-search").click();
        await pickIndex(small, "docs");
        await small.waitForFunction(() => labSearch.def && labSearch.def.name === "docs");
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "fresh");
        await small.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
        await small.locator("#lab-search-hl").check();
        await small.locator("#lab-search-sm").check();
        await small.fill("#lab-search-sm-sep", `<i>${"-".repeat(120)}</i>`);
        await small.fill("#lab-search-sm-frags", "3");
        await small.fill("#lab-search-limit", "5");
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "controls on, groups open");
        await small.locator("#lab-search-go").click();
        await small.waitForSelector("#lab-search-table");
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "real marks and summaries");
        await small.route("**/api/lab/search", (route) => answer(route, {
          total: 1, elapsed_ms: 1,
          documents: [doc(`k:${"z".repeat(100)}`, { title: `${OPEN}${"m".repeat(300)}${CLOSE} ${OPEN}${"n".repeat(300)}${CLOSE}`, body: `${"<b>".repeat(100)}${OPEN}${"y".repeat(200)}` })],
        }));
        await small.locator("#lab-search-go").click();
        await small.waitForFunction(() => document.querySelector("#lab-search-table .sl-key")?.textContent.startsWith("k:zzz"));
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "long marks");
        await small.locator("#lab-search-table .sl-more").first().click();
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "long marks, shown whole");
        await small.unroute("**/api/lab/search");
        await small.fill("#lab-search-sm-len", "-9");
        await small.locator("#lab-search-go").click();
        assert.equal(await small.locator("#lab-search-problem").isVisible(), true);
        assert.deepEqual(await overflowing(), { scroll: 0, out: [] }, "a problem line");
        const pill = await small.locator("#lab-search-hl").evaluate((n) => { const r = n.closest("label").getBoundingClientRect(); return { w: r.width, h: r.height }; });
        assert.ok(pill.w >= 80 && pill.h >= 24, JSON.stringify(pill));
        await small.screenshot({ path: path.join(SHOTS, "lab-highlight-phone-dark.png"), fullPage: true });
        assert.deepEqual(smallProblems.filter((p) => !/Failed to load resource/.test(p)), []);
      } finally {
        await phone.close();
      }
    });

    await step("with no index chosen the field lists say so and the switches still toggle", async () => {
      await page.locator("#tab-search").click();
      await page.evaluate(async () => { await picked.reading; datasetSet(""); });
      assert.equal(await page.locator("#lab-search-hl-fields").textContent(), "Choose an index first.");
      assert.equal(await page.locator("#lab-search-sm-fields").textContent(), "Choose an index first.");
      await page.locator("#lab-search-hl").check();
      assert.equal(await page.locator("#lab-search-sum-hl").textContent(), "all text fields");
      await page.locator("#lab-search-hl").uncheck();
    });

    await step("every other page still opens and the section logged nothing unexpected", async () => {
      for (const [name, tab] of [["cluster", "#tab-cluster"], ["search", "#tab-search"], ["aggregate", "#tab-aggregate"], ["datasets", "#tab-datasets"]]) {
        await page.locator(tab).click();
        assert.equal(await page.locator(`#panel-${name}`).isVisible(), true);
      }
      assert.deepEqual(unexpected(), []);
    });
  } finally {
    await browser.close();
    child.kill();
  }

  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} highlight edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} highlight edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
