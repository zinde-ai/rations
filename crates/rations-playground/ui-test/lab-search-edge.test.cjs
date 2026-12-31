// Edge-case browser test of the Search section of the Search lab: markup in values and keys, very long
// values, limits and offsets at and past their edges, paging at both ends, repeated and racing searches,
// indexes with no documents or no sortable fields, odd field names, keys only with fields, many keys,
// slop, keyboard use, a phone-width window, dark-mode contrast. It starts its own playground, so it does
// not depend on the other test files. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { FIXED_INDEX, addRows, pickIndex, writeFixed } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");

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

const ODD_FIELDS = ["<b>bold</b>", "a\"b'c", "ключ", "with space", "&amp; <script>window.__xss=1</script>", `long${"x".repeat(120)}`];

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
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-search-${name}.png`) });
  // Only the browser's own line about a refused request is expected; anything else is a problem.
  const unexpected = () => problems.filter((p) => !/Failed to load resource/.test(p));

  // The bodies of every search the page sends.
  const sent = [];
  page.on("request", (r) => { if (r.method() === "POST" && r.url().endsWith("/api/lab/search")) sent.push(r.postDataJSON()); });
  const last = () => sent[sent.length - 1];

  // Calls the playground without the page (to prepare or change the world behind its back).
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
  const dropAll = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
  };
  // Sample index with 60 documents, an index with none, one with no sortable field, one with odd field names.
  const world = async () => {
    await dropAll();
    assert.equal((await server("POST", "/api/lab/indexes", FIXED_INDEX)).status, 201);
    await writeFixed(url, { count: 60 });
    await makeIndex("empty", "empty:", [{ name: "title", type: "text" }]);
    await makeIndex("nosort", "nosort:", [{ name: "title", type: "text" }, { name: "n", type: "numeric" }, { name: "t", type: "tag" }]);
    await makeIndex("odd", "odd:", ODD_FIELDS.map((name) => ({ name, type: "text", sortable: true })));
  };
  const refresh = async () => {
    await page.locator("#dataset-refresh").click();
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(150);
  };
  // Opens the Search section with an index chosen and its fields read.
  const openSearch = async (index) => {
    await page.locator("#tab-search").click();
    await pickIndex(page, index);
    await page.waitForFunction((name) => labSearch.def && labSearch.def.name === name, index);
  };
  const idle = () => page.waitForFunction(() => document.querySelector("#lab-search-go").textContent === "Search");
  const setField = (id, value) => page.fill(`#${id}`, value);
  const run = async (query, limit, offset) => {
    if (query !== undefined) await setField("lab-search-query", query);
    if (limit !== undefined) await setField("lab-search-limit", limit);
    if (offset !== undefined) await setField("lab-search-offset", offset);
    const before = sent.length;
    await page.locator("#lab-search-go").click();
    await idle();
    return sent.length - before;
  };
  const reset = async () => {
    // Straight into the controls (the ones in a closed group cannot be filled by hand).
    await page.evaluate(() => {
      for (const id of ["lab-search-limit", "lab-search-offset", "lab-search-slop", "lab-search-in-keys"]) {
        const input = document.getElementById(id);
        input.value = "";
        input.dispatchEvent(new Event("input", { bubbles: true }));
      }
      for (const id of ["lab-search-keys-only", "lab-search-scores", "lab-search-explain", "lab-search-in-order"]) {
        const box = document.getElementById(id);
        if (box.checked) box.click();
      }
      for (const box of document.querySelectorAll("#lab-search-returns-list [data-return]:checked, #lab-search-in-fields [data-in-field]:checked")) box.click();
    });
    await page.locator("#lab-search-sort").selectOption("");
    await page.evaluate(() => { // the order list is off while no sort field is chosen
      const order = document.getElementById("lab-search-order");
      order.value = "asc";
      order.dispatchEvent(new Event("change", { bubbles: true }));
    });
  };
  const problem = () => page.locator("#lab-search-problem");
  const errorBox = () => page.locator("#lab-section-search .sl-error");
  const state = () => page.locator("#lab-search-results [data-state]").first().getAttribute("data-state");
  const rows = () => page.locator("#lab-search-table tbody tr[data-key]");
  const overflowing = (target) => (target || page).evaluate(() => {
    const limit = document.documentElement.clientWidth;
    return {
      scroll: document.documentElement.scrollWidth - limit,
      // A box inside a scrolling container that itself fits the window (a wide table in its own box) is fine.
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
  // Answers the next searches with a made-up answer (or whatever `fn` decides), until `unmock()`.
  const mock = (fn) => page.route("**/api/lab/search", fn);
  const unmock = () => page.unroute("**/api/lab/search");
  const answer = (route, json, status) => route.fulfill({ status: status || 200, contentType: "application/json", body: JSON.stringify(json) });
  const doc = (key, fields, extra) => ({ key, score: null, explanation: null, fields: Object.entries(fields).map(([name, value]) => ({ name, value })), ...extra });
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  try {
    await page.goto(url);
    await world();
    await page.locator("#tab-datasets").click();
    await page.waitForFunction(() => document.querySelector("#dataset-count")?.innerText !== "");
    await openSearch("docs");

    // ------------------------------------------------------------ first look
    await step("a fresh section shows the query box with *, the examples, the options and a ready state", async () => {
      assert.equal(await page.locator("#lab-search-query").inputValue(), "*");
      assert.equal(await state(), "ready");
      assert.equal(await page.locator("#lab-search-go").isDisabled(), false);
      assert.ok((await page.locator(".sl-cheat").count()) >= 9);
      assert.equal(await page.locator("#lab-search-limit").inputValue(), "");
      assert.deepEqual(await page.locator("#lab-search-sort option").allInnerTexts(), ["Best match", "title", "price", "rating"]);
      assert.deepEqual(await page.locator("#lab-search-returns-list [data-return]").evaluateAll((n) => n.map((b) => b.dataset.return)), ["title", "description", "tags", "price", "rating"]);
      assert.deepEqual(await page.locator("#lab-search-in-fields [data-in-field]").evaluateAll((n) => n.map((b) => b.dataset.inField)), ["title", "description"]);
      assert.equal(await page.locator("#lab-section-search .sl-error").isVisible(), false);
      assert.deepEqual(sent, [], "no search before the owner asks");
      // The place T235 plugs highlight and summary into exists and is empty.
      assert.equal(await page.locator("#lab-search-extras").count(), 1);
    });

    await step("no Redis-style command words anywhere on the page, besides the request JSON", async () => {
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
      await run("search", "3");
      const text = await page.locator("#lab-section-search").evaluate((n) => {
        const copy = n.cloneNode(true);
        copy.querySelectorAll("pre").forEach((p) => p.remove());
        return copy.innerText + " " + [...copy.querySelectorAll("[title],[placeholder],[aria-label]")].map((e) => `${e.title} ${e.placeholder || ""} ${e.getAttribute("aria-label")}`).join(" ");
      });
      assert.doesNotMatch(text, /\bFT\.|NOCONTENT|WITHSCORES|INKEYS|INFIELDS|INORDER|SORTBY|RETURN\b|\bLIMIT\b|HIGHLIGHT|SUMMARIZE|\bSLOP\b/, text);
      assert.doesNotMatch(text, /no_content|with_scores|explain_score|in_keys|in_fields|return_fields|sort_by/);
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = false; }));
    });

    // ------------------------------------------------------------ hostile and odd text
    await step("markup and script text in values, keys, field names and scores stays text", async () => {
      // The real documents: the first one carries markup in its description.
      assert.equal(await run("escaping", "5"), 1);
      assert.match(await page.locator('#lab-search-table tr[data-key="doc:1"] td[data-field="description"]').innerText(), /<b>bold<\/b> & <script>x<\/script>/);
      assert.equal(await page.locator("#lab-search-table b, #lab-search-table script").count(), 0);
      // Made-up answers with markup in every place a server text lands.
      const EVIL = '<img src=x onerror="window.__xss=1">';
      await mock((route) => answer(route, {
        total: 1, elapsed_ms: 1,
        documents: [doc(EVIL, { "<i>name</i>": EVIL, [EVIL]: "<script>window.__xss=2</script>" }, { score: 1.5, explanation: { text: `<b>${EVIL}</b>`, children: [{ text: EVIL, children: [] }] } })],
      }));
      await page.locator("#lab-search-scores").check();
      await page.locator("#lab-search-explain").check();
      await run(`<script>window.__xss=3</script> ${EVIL}`, "5");
      assert.equal(await page.locator("#lab-section-search img, #lab-section-search i, #lab-section-search b, #lab-search-table script").count(), 0);
      assert.equal(await page.locator("#lab-search-table tbody tr[data-key]").getAttribute("data-key"), EVIL);
      assert.equal(await page.locator("#lab-search-table .sl-key").innerText(), EVIL);
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "Key", "Score", "<i>name</i>", EVIL]);
      await page.locator("#lab-search-table .sl-more").click();
      assert.match(await page.locator(".sl-why-row").innerText(), /<b><img src=x onerror="window.__xss=1"><\/b>/);
      assert.equal(await page.evaluate(() => window.__xss), undefined);
      assert.equal(last().query, `<script>window.__xss=3</script> ${EVIL}`, "the query is sent as typed");
      // A failing answer with markup in the error text.
      await unmock();
      await mock((route) => answer(route, { error: `InvalidArgument: ${EVIL} <b>x</b>` }, 400));
      await run("x");
      assert.equal(await errorBox().innerText(), `InvalidArgument: ${EVIL} <b>x</b>`);
      assert.equal(await page.locator("#lab-section-search img, #lab-section-search b").count(), 0);
      await unmock();
      await reset();
      assert.equal(await page.evaluate(() => window.__xss), undefined);
    });

    await step("a very long value is clipped with show more and show less; 160 characters are not clipped", async () => {
      const long = Array.from({ length: 2500 }, (_, i) => `w${i}`).join(" ");
      const emoji = `a${"😀".repeat(100)}`;
      await mock((route) => answer(route, {
        total: 5, elapsed_ms: 1,
        documents: [
          doc("k:long", { text: long }),
          doc("k:160", { text: "a".repeat(160) }),
          doc("k:161", { text: "b".repeat(161) }),
          doc("k:emoji", { text: emoji }),
          doc("k:lines", { text: "one\ntwo\n" + "three ".repeat(40) }),
        ],
      }));
      await run("x", "10");
      const cell = (key) => page.locator(`#lab-search-table tr[data-key="${key}"] td[data-field="text"]`);
      assert.equal(await cell("k:160").locator(".sl-more").count(), 0);
      assert.equal((await cell("k:160").innerText()).length, 160);
      const clipped = (await cell("k:161").locator(".sl-val").innerText());
      assert.equal(clipped, `${"b".repeat(160)}…`);
      const button = cell("k:long").locator(".sl-more");
      assert.equal(await button.innerText(), "show more");
      assert.ok((await cell("k:long").locator(".sl-val").innerText()).length < 200);
      await button.click();
      assert.equal(await button.innerText(), "show less");
      assert.equal(await button.getAttribute("aria-expanded"), "true");
      assert.equal((await cell("k:long").locator(".sl-val").innerText()), long);
      await button.click();
      assert.equal(await button.innerText(), "show more");
      assert.ok((await cell("k:long").locator(".sl-val").innerText()).length < 200);
      // A cut never splits an emoji.
      const cut = await cell("k:emoji").locator(".sl-val").innerText();
      assert.ok(cut.endsWith("…") && !/[\ud800-\udbff]…$/.test(cut), "split surrogate pair");
      assert.ok(!/[\ud800-\udbff](?![\udc00-\udfff])/.test(cut));
      // Several can be open at once, and a line break is kept.
      await cell("k:161").locator(".sl-more").click();
      await cell("k:emoji").locator(".sl-more").click();
      assert.equal((await cell("k:161").locator(".sl-val").innerText()), "b".repeat(161));
      assert.equal((await cell("k:emoji").locator(".sl-val").innerText()), emoji);
      assert.match(await cell("k:lines").locator(".sl-val").innerText(), /^one\ntwo\n/);
      // The table scrolls inside its own box: the page does not.
      assert.equal((await overflowing()).scroll <= 0, true);
      await shot("long-values");
      await unmock();
    });

    // ------------------------------------------------------------ limit and offset
    await step("limit 1000 is sent; 1001 is refused on the page and nothing is sent", async () => {
      assert.equal(await run("*", "1000"), 1);
      assert.equal(last().limit, 1000);
      assert.equal(await rows().count(), 60);
      assert.equal(await page.locator("#lab-search-next").isDisabled(), true);
      assert.equal(await run("*", "1001"), 0);
      assert.match(await problem().innerText(), /The limit must be a whole number from 0 to 1,000\./);
      assert.equal(await page.locator("#lab-search-limit").getAttribute("aria-invalid"), "true");
      assert.equal(await rows().count(), 60, "the answer on screen is left alone");
      // Editing clears the message.
      await setField("lab-search-limit", "10");
      assert.equal(await problem().isVisible(), false);
      assert.equal(await page.locator("#lab-search-limit").getAttribute("aria-invalid"), "false");
    });

    await step("negative, decimal, exponent, letters and huge numbers are refused; blank limit sends none", async () => {
      for (const bad of ["-1", "1.5", "1e2", "99999999999999999999"]) {
        assert.equal(await run("*", bad, ""), 0, `limit ${bad} was sent`);
        assert.equal(await problem().isVisible(), true, bad);
        assert.match(await problem().innerText(), /The limit must be a whole number from 0 to 1,000\./);
      }
      assert.equal(await run("*", "", ""), 1, "a blank limit means the default");
      assert.equal("limit" in last(), false);
      assert.equal(await rows().count(), 10);
      // Letters cannot be typed into a number box, but a stray "e" leaves it unreadable.
      await setField("lab-search-limit", "");
      await page.locator("#lab-search-limit").focus();
      await page.keyboard.type("e");
      assert.equal(await run(), 0);
      assert.match(await problem().innerText(), /whole number/);
      for (const bad of ["-1", "2.5", "x"]) {
        await setField("lab-search-limit", "");
        if (bad === "x") { await page.locator("#lab-search-offset").focus(); await page.keyboard.type("e"); } else await setField("lab-search-offset", bad);
        assert.equal(await run(), 0, `offset ${bad} was sent`);
        assert.match(await problem().innerText(), /The offset must be a whole number, 0 or more\./);
        assert.equal(await page.locator("#lab-search-offset").getAttribute("aria-invalid"), "true");
      }
      await setField("lab-search-offset", "");
      await setField("lab-search-limit", "");
    });

    await step("limit 0 asks for the count only and says so; paging is off", async () => {
      assert.equal(await run("*", "0", ""), 1);
      assert.equal(last().limit, 0);
      assert.equal(await state(), "count-only");
      assert.equal(await page.locator("#lab-search-total").innerText(), "60 matches");
      assert.equal(await page.locator(".sl-pager").count(), 0, "no pager when there is nothing to page");
      assert.equal(await page.locator("#lab-search-showing").count(), 0);
      await setField("lab-search-limit", "");
    });

    await step("an offset past the total says so and offers the first page; the totals stay right", async () => {
      assert.equal(await run("*", "5", "500"), 1);
      assert.deepEqual([last().limit, last().offset], [5, 500]);
      assert.equal(await state(), "past-end");
      assert.equal(await page.locator("#lab-search-total").innerText(), "60 matches");
      assert.match(await page.locator("#lab-search-results").innerText(), /offset 500 is past the last one/);
      assert.equal(await page.locator("#lab-search-next").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-prev").isDisabled(), false);
      assert.equal(await page.locator("#lab-search-page-text").innerText(), "No rows of 60");
      await page.locator("#lab-search-first").click();
      await idle();
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "0");
      assert.equal(await rows().count(), 5);
      // Offset exactly at the total is also past the end; one before it has one row.
      assert.equal(await run("*", "5", "60"), 1);
      assert.equal(await state(), "past-end");
      assert.equal(await run("*", "5", "59"), 1);
      assert.equal(await rows().count(), 1);
      assert.equal(await page.locator("#lab-search-page-text").innerText(), "Rows 60–60 of 60");
      await setField("lab-search-offset", "");
    });

    await step("paging to the last page: Next is off there, Previous is off on the first, and the focus stays in the pager", async () => {
      await run("*", "25", "");
      assert.equal(await page.locator("#lab-search-prev").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-next").isDisabled(), false);
      await page.locator("#lab-search-next").focus();
      await page.keyboard.press("Enter");
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 26–50");
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-search-next", "the focus must not be lost after Next");
      await page.keyboard.press("Enter");
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 51–60");
      assert.equal(await rows().count(), 10);
      assert.equal(await page.locator("#lab-search-next").isDisabled(), true);
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-search-prev", "the focus moves to the button that still works");
      assert.equal(await page.locator("#lab-search-page-text").innerText(), "Rows 51–60 of 60");
      await page.keyboard.press("Enter");
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 26–50");
      await page.locator("#lab-search-prev").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 1–25");
      assert.equal(await page.locator("#lab-search-prev").isDisabled(), true);
      assert.deepEqual(sent.slice(-4).map((b) => b.offset || 0), [25, 50, 25, 0]);
    });

    await step("typing a new query after paging starts again from the first page; a typed offset is kept", async () => {
      await page.locator("#lab-search-next").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 26–50");
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "25");
      await page.locator("#lab-search-query").press("End");
      await page.keyboard.type(" ");
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "", "the offset the paging set is cleared by a new query");
      await run("*", "5", "10");
      await page.locator("#lab-search-query").press("End");
      await page.keyboard.type(" ");
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "10", "an offset typed by hand stays");
      assert.equal(await run("*", "", ""), 1);
    });

    // ------------------------------------------------------------ races and repeats
    await step("double Ctrl+Enter, Search while busy, a chip while busy and Next while busy send one request", async () => {
      await mock(async (route) => { await pause(500); await route.continue(); });
      await run("search", "5", "");
      const before = sent.length;
      await page.locator("#lab-search-query").focus();
      await page.keyboard.press("Control+Enter");
      await page.keyboard.press("Control+Enter");
      await page.locator("#lab-search-go").click({ force: true });
      await page.locator(".sl-cheat").first().click();
      assert.equal(await page.locator("#lab-search-go").innerText(), "Searching…");
      assert.equal(await page.locator("#lab-search-query").inputValue(), "search", "a chip must not rewrite the box of a running search");
      await idle();
      assert.equal(sent.length - before, 1);
      assert.equal(await rows().count(), 5);
      await page.locator("#lab-search-query").focus();
      await page.keyboard.press("Control+Enter");
      await idle();
      assert.equal(sent.length - before, 2, "after the answer a new press runs again");
      await page.locator("#lab-search-query").focus();
      await page.keyboard.press("Meta+Enter");
      await idle();
      assert.equal(sent.length - before, 3, "Cmd+Enter runs it too");
      await unmock();
    });

    await step("changing the index while a search is in flight: the late answer is dropped, a new search works at once", async () => {
      await mock(async (route) => {
        if (route.request().postDataJSON().index === "docs") await pause(600);
        await route.continue();
      });
      await page.locator("#lab-search-query").fill("*");
      await page.locator("#lab-search-go").click();
      await page.waitForFunction(() => labSearch.busy);
      await pickIndex(page, "empty");
      assert.equal(await state(), "ready", "the old results area is replaced at once");
      assert.equal(await page.locator("#lab-search-go").innerText(), "Search", "not stuck on Searching");
      await page.waitForFunction(() => labSearch.def && labSearch.def.name === "empty");
      await page.locator("#lab-search-go").click();
      await page.waitForFunction(() => document.querySelector('#lab-search-results [data-state="empty-index"]'));
      await pause(900);
      assert.equal(await state(), "empty-index", "the late answer of the other index must not draw its table");
      assert.equal(await page.locator("#lab-search-table").count(), 0);
      assert.equal(await errorBox().isVisible(), false);
      await unmock();
      // A late failure must not show either.
      await mock(async (route) => {
        if (route.request().postDataJSON().index === "empty") { await pause(500); await answer(route, { error: "InvalidArgument: late failure" }, 400); } else await route.continue();
      });
      await page.locator("#lab-search-go").click();
      await page.waitForFunction(() => labSearch.busy);
      await pickIndex(page, "docs");
      await page.waitForFunction(() => labSearch.def && labSearch.def.name === "docs");
      await pause(800);
      assert.equal(await errorBox().isVisible(), false, "a late failure of another index showed up");
      assert.equal(await state(), "ready");
      assert.equal(await page.locator("#lab-search-go").innerText(), "Search");
      await unmock();
      // Reading the fields of the old index late must not replace the new index's fields either.
      assert.deepEqual(await page.locator("#lab-search-sort option").allInnerTexts(), ["Best match", "title", "price", "rating"]);
    });

    // ------------------------------------------------------------ other indexes
    await step("an index with no documents says so, and its button opens the Indexes section", async () => {
      await openSearch("empty");
      assert.equal(await run("*", "", ""), 1);
      assert.equal(await state(), "empty-index");
      assert.equal(await page.locator("#lab-search-total").innerText(), "0 matches");
      assert.match(await page.locator("#lab-search-results").innerText(), /holds no documents yet/);
      assert.equal(await page.locator(".sl-pager").count(), 0);
      await shot("empty-index");
      await page.locator('#lab-search-results [data-go="indexes"]').click();
      assert.equal(await page.locator("#lab-section-indexes").isVisible(), true);
      assert.equal(await page.locator("#lab-section-search").isVisible(), false);
      assert.equal(await page.locator("#tab-datasets").getAttribute("aria-selected"), "true");
      await page.locator("#tab-search").click();
      assert.equal(await state(), "empty-index", "going back keeps what was shown");
    });

    await step("a query that matches nothing says so; an empty query explains that it matches nothing", async () => {
      await openSearch("docs");
      await run("zzzqqq", "", "");
      assert.equal(await state(), "no-match");
      assert.equal(await page.locator("#lab-search-total").innerText(), "0 matches");
      assert.match(await page.locator("#lab-search-results").innerText(), /Nothing in this index fits that query/);
      await run("", "", "");
      assert.equal(await state(), "no-match");
      assert.match(await page.locator("#lab-search-results").innerText(), /query is empty/);
      assert.equal(last().query, "");
      assert.equal(await errorBox().isVisible(), false);
      await run("   ", "", "");
      assert.match(await page.locator("#lab-search-results").innerText(), /query is empty/);
    });

    await step("an index with no sortable field: the sort list is off with the reason, and no sort is sent", async () => {
      await openSearch("nosort");
      assert.deepEqual(await page.locator("#lab-search-sort option").allInnerTexts(), ["Best match"]);
      assert.equal(await page.locator("#lab-search-sort").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-order").isDisabled(), true);
      assert.match(await page.locator("#lab-search-sort-note").innerText(), /No field of this index is sortable/);
      await run("*");
      assert.equal("sort_by" in last(), false);
      assert.deepEqual(await page.locator("#lab-search-in-fields [data-in-field]").evaluateAll((n) => n.map((b) => b.dataset.inField)), ["title"], "only text fields can be searched in");
      assert.equal(await page.locator("#lab-search-returns-list [data-return]").count(), 3);
      await openSearch("docs");
      assert.equal(await page.locator("#lab-search-sort").isDisabled(), false);
      assert.equal(await page.locator("#lab-search-sort-note").isVisible(), false);
    });

    await step("field names with markup, quotes, spaces, other scripts and 120 characters work in every list and in the request", async () => {
      await openSearch("odd");
      const names = await page.locator("#lab-search-returns-list [data-return]").evaluateAll((n) => n.map((b) => b.dataset.return));
      assert.deepEqual(names, ODD_FIELDS);
      assert.deepEqual(await page.locator("#lab-search-sort option").evaluateAll((n) => n.map((o) => o.value)), ["", ...ODD_FIELDS]);
      assert.deepEqual(await page.locator("#lab-search-in-fields [data-in-field]").evaluateAll((n) => n.map((b) => b.dataset.inField)), ODD_FIELDS);
      assert.equal(await page.locator("#lab-section-search b, #lab-section-search script").count(), 0);
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
      const rowsList = page.locator("#lab-search-returns-list .sl-ret-row");
      await rowsList.nth(0).locator("input[type=checkbox]").check();
      await rowsList.nth(1).locator("input[type=checkbox]").check();
      await rowsList.nth(1).locator(".sl-alias").fill('he said "<hi>"');
      await rowsList.nth(5).locator("input[type=checkbox]").check();
      await page.locator("#lab-search-in-fields label").nth(2).locator("input").check();
      await page.locator("#lab-search-sort").selectOption(ODD_FIELDS[4]);
      await page.locator("#lab-search-order").selectOption("desc");
      assert.equal(await run("*", "5", ""), 1);
      assert.deepEqual(last().return_fields, [{ name: ODD_FIELDS[0] }, { name: ODD_FIELDS[1], alias: 'he said "<hi>"' }, { name: ODD_FIELDS[5] }]);
      assert.deepEqual(last().in_fields, [ODD_FIELDS[2]]);
      assert.deepEqual(last().sort_by, { field: ODD_FIELDS[4], order: "desc" });
      assert.equal(await errorBox().isVisible() ? await errorBox().innerText() : "", "");
      // The same names as columns of a (made-up) answer.
      await mock((route) => answer(route, { total: 1, elapsed_ms: 1, documents: [doc("odd:1", Object.fromEntries(ODD_FIELDS.map((n, i) => [n, `v${i}`])))] }));
      await run("*");
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "Key", ...ODD_FIELDS]);
      assert.equal(await page.locator("#lab-search-table tbody td").count(), 2 + ODD_FIELDS.length);
      assert.equal((await overflowing()).scroll <= 0, true);
      await unmock();
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = false; }));
      await openSearch("docs");
    });

    // ------------------------------------------------------------ options
    await step("keys only with fields ticked sends keys only and no fields; the ticks come back when it is off", async () => {
      await page.locator("#lab-section-search details.sl-adv").first().evaluate((d) => { d.open = true; });
      await page.locator('[data-return="title"]').check();
      await page.locator('[data-return="price"]').check();
      await page.locator("#lab-search-keys-only").check();
      assert.match(await page.locator("#lab-search-sum-returns").innerText(), /keys only/);
      assert.equal(await page.locator('[data-return="title"]').isDisabled(), true);
      await run("search", "4");
      assert.equal(last().no_content, true);
      assert.equal("return_fields" in last(), false);
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "Key"]);
      assert.equal(await rows().count(), 4);
      assert.match(await page.locator("#lab-search-json").textContent(), /"no_content": true/);
      await page.locator("#lab-search-keys-only").uncheck();
      assert.equal(await page.locator('[data-return="title"]').isChecked(), true);
      assert.match(await page.locator("#lab-search-sum-returns").innerText(), /2 chosen/);
      await run("search", "4");
      assert.deepEqual(last().return_fields, [{ name: "title" }, { name: "price" }]);
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "Key", "title", "price"]);
      // An alias renames the column; it is not sent for a field that is not ticked.
      await page.locator("#lab-search-returns-list .sl-ret-row").nth(3).locator(".sl-alias").fill("cost");
      assert.equal(await page.locator("#lab-search-returns-list .sl-ret-row").nth(1).locator(".sl-alias").isDisabled(), true);
      await run("search", "4");
      assert.deepEqual(last().return_fields, [{ name: "title" }, { name: "price", alias: "cost" }]);
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "Key", "title", "cost"]);
      // A blank alias is not an alias.
      await page.locator("#lab-search-returns-list .sl-ret-row").nth(3).locator(".sl-alias").fill("   ");
      await run("search", "4");
      assert.deepEqual(last().return_fields, [{ name: "title" }, { name: "price" }]);
      await reset();
    });

    await step("in_keys: 500 keys with blanks, spaces, commas and line breaks are trimmed and sent whole; a few keys narrow the answer", async () => {
      await page.locator("#lab-section-search details.sl-adv").nth(1).evaluate((d) => { d.open = true; });
      const keys = Array.from({ length: 500 }, (_, i) => `doc:${i}`);
      const text = keys.map((k, i) => (i % 3 === 0 ? `  ${k} ,` : i % 3 === 1 ? `${k}\n` : `${k},, \n`)).join("");
      await setField("lab-search-in-keys", text);
      assert.match(await page.locator("#lab-search-sum-where").innerText(), /500 keys/);
      assert.equal(await run("*", "1000", ""), 1);
      assert.deepEqual(last().in_keys, keys);
      assert.equal(await page.locator("#lab-search-total").innerText(), "60 matches");
      assert.equal(await rows().count(), 60);
      await setField("lab-search-in-keys", "doc:1, doc:2\ndoc:3,nothing-here");
      await run("*", "", "");
      assert.deepEqual(last().in_keys, ["doc:1", "doc:2", "doc:3", "nothing-here"]);
      assert.equal(await page.locator("#lab-search-total").innerText(), "3 matches");
      assert.deepEqual((await rows().evaluateAll((r) => r.map((x) => x.dataset.key))).sort(), ["doc:1", "doc:2", "doc:3"]);
      await setField("lab-search-in-keys", " , \n ,");
      await run("*", "", "");
      assert.equal("in_keys" in last(), false, "only blanks means no key filter");
      assert.equal(await page.locator("#lab-search-total").innerText(), "60 matches");
      await reset();
    });

    await step("in_fields narrows the words to the ticked text fields", async () => {
      await page.locator("#lab-section-search details.sl-adv").nth(1).evaluate((d) => { d.open = true; });
      await page.locator('[data-in-field="description"]').check();
      await run("escaping", "", "");
      assert.deepEqual(last().in_fields, ["description"]);
      assert.equal(await rows().count(), 1);
      await page.locator('[data-in-field="description"]').uncheck();
      await page.locator('[data-in-field="title"]').check();
      await page.locator('[data-in-field="description"]').check();
      await page.locator('[data-in-field="description"]').uncheck();
      await run("bold", "", "");
      assert.deepEqual(last().in_fields, ["title"]);
      assert.equal(await state(), "no-match");
      assert.match(await page.locator("#lab-search-sum-where").innerText(), /1 text field/);
      await reset();
      await run("bold", "", "");
      assert.equal("in_fields" in last(), false);
    });

    await step("slop: a refused slop shows the server's text and keeps the options; wrong numbers are refused on the page", async () => {
      await page.locator("#lab-section-search details.sl-adv").nth(2).evaluate((d) => { d.open = true; });
      await setField("lab-search-slop", "2");
      await page.locator("#lab-search-in-order").check();
      assert.match(await page.locator("#lab-search-sum-words").innerText(), /slop 2, in order/);
      assert.equal(await run('"search index"', "5", ""), 1);
      assert.deepEqual([last().slop, last().in_order], [2, true]);
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /^InvalidArgument: .*slop or in_order/);
      assert.equal(await state(), "failed");
      assert.equal(await page.locator("#lab-search-slop").inputValue(), "2");
      assert.equal(await page.locator("#lab-search-in-order").isChecked(), true);
      assert.equal(await page.locator("#lab-search-limit").inputValue(), "5");
      // Plain words accept it.
      assert.equal(await run("search index", "5", ""), 1);
      assert.equal(await errorBox().isVisible(), false);
      assert.ok((await rows().count()) >= 1);
      for (const bad of ["-1", "1.5", "4294967296", "1e3"]) {
        await setField("lab-search-slop", bad);
        assert.equal(await run("search index", "", ""), 0, `slop ${bad} was sent`);
        assert.equal(await problem().isVisible(), true, `slop ${bad}`);
        assert.match(await problem().innerText(), /The slop must be a whole number, 0 or more\./);
      }
      await setField("lab-search-slop", "4294967295");
      assert.equal(await run(), 1);
      assert.equal(last().slop, 4294967295);
      await setField("lab-search-slop", "0");
      await run();
      assert.equal(last().slop, 0, "slop 0 is a real value");
      await reset();
      await run("*", "", "");
      assert.equal("slop" in last() || "in_order" in last(), false);
    });

    await step("explain scores: scores appear, each row opens and closes its explanation", async () => {
      await page.locator("#lab-search-explain").check();
      await run("search index", "3", "");
      assert.equal(last().explain_score, true);
      assert.ok((await page.locator("#lab-search-table thead th", { hasText: "Score" }).count()) === 1);
      const buttons = page.locator("#lab-search-table .sl-score .sl-more");
      assert.equal(await buttons.count(), 3);
      assert.equal(await page.locator(".sl-why-row").first().isVisible(), false);
      await buttons.first().click();
      assert.equal(await page.locator(".sl-why-row").first().isVisible(), true);
      assert.match(await page.locator(".sl-why-row").first().innerText(), /BM25/);
      assert.equal(await buttons.first().getAttribute("aria-expanded"), "true");
      await buttons.first().click();
      assert.equal(await page.locator(".sl-why-row").first().isVisible(), false);
      await page.locator("#lab-search-explain").uncheck();
      await reset();
    });

    await step("Request JSON follows the form and is valid JSON; a wrong number is explained there too", async () => {
      await page.locator("#lab-search-scores").check();
      await page.locator("#lab-search-sort").selectOption("price");
      await setField("lab-search-limit", "12");
      await setField("lab-search-query", "a\"b\\c");
      const text = await page.locator("#lab-search-json").textContent();
      assert.deepEqual(JSON.parse(text), { index: "docs", query: "a\"b\\c", limit: 12, sort_by: { field: "price", order: "asc" }, with_scores: true }, text);
      await setField("lab-search-limit", "-3");
      assert.match(await page.locator("#lab-search-json").textContent(), /^Nothing to send yet: The limit must be/);
      await setField("lab-search-limit", "");
      await setField("lab-search-query", "*");
      await reset();
    });

    await step("every search option has a control", async () => {
      const groups = page.locator("#lab-section-search details.sl-adv");
      const wasOpen = await groups.evaluateAll((all) => all.map((d) => { const { open } = d; d.open = true; return open; }));
      const docs = (await server("POST", "/api/lab/search", { index: "docs", query: "*", limit: 1000 })).json.documents
        .map((d) => ({ key: d.key, ...Object.fromEntries(d.fields.map((f) => [f.name, f.value])) }));
      const total = async () => Number((await page.locator("#lab-search-total").innerText()).replace(/[^0-9]/g, ""));
      const price = (d) => Number(d.price);
      // Number filters: each end with or without its own number.
      const prices = docs.map(price).sort((a, b) => a - b);
      const [low, high] = [prices[10], prices[40]];
      await page.locator('[data-add-row="filter"]').click();
      const filter = (name) => page.locator(`#lab-search-filters [data-filter="${name}"]`).last();
      assert.deepEqual(await filter("field").locator("option").allInnerTexts(), ["price", "rating"]);
      assert.equal(JSON.parse(await page.locator("#lab-search-json").textContent()).filters, undefined, "a blank filter is left out");
      await filter("min").fill(String(low));
      await filter("max").fill(String(high));
      await run("*", "", "");
      assert.deepEqual(last().filters, [{ field: "price", min: { inclusive: low }, max: { inclusive: high } }]);
      assert.equal(await total(), docs.filter((d) => price(d) >= low && price(d) <= high).length);
      await filter("min-open").check();
      await filter("max-open").check();
      await run();
      assert.deepEqual(last().filters, [{ field: "price", min: { exclusive: low }, max: { exclusive: high } }]);
      assert.equal(await total(), docs.filter((d) => price(d) > low && price(d) < high).length);
      // Paging does not go on in the rows of another filter.
      await page.locator("#lab-search-next").click();
      await idle();
      assert.equal(last().offset, 10);
      await filter("max").fill("");
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "");
      await run();
      assert.deepEqual(last().filters, [{ field: "price", min: { exclusive: low } }]);
      assert.equal(await page.locator("#lab-search-sum-filters").innerText(), "1 filter");
      await page.locator('[aria-label="Remove this filter"]').click();
      assert.equal(await page.locator("#lab-search-sum-filters").innerText(), "none");

      // Values for the names in the query, and the dialect that reads them.
      const param = (name) => page.locator(`#lab-section-search [data-param="${name}"]`);
      const addValue = page.locator('#lab-section-search [data-add-row="value"]');
      await setField("lab-search-query", "@tags:{$tag} @price:[$low +inf]");
      await addValue.click();
      await param("value").fill("guide");
      await groups.evaluateAll((all) => all.forEach((d) => { d.open = false; }));
      assert.equal(await run(), 0, "a value without a name is not sent");
      assert.equal(await param("name").isVisible(), true, "the closed group of the control at fault opens");
      assert.equal(await param("name").evaluate((n) => n === document.activeElement), true, "and the control has the focus");
      await groups.evaluateAll((all) => all.forEach((d) => { d.open = true; }));
      assert.match(await problem().innerText(), /Give the value a name/);
      assert.equal(await param("name").getAttribute("aria-invalid"), "true");
      await param("name").fill("tag");
      await addValue.click();
      await param("name").last().fill("tag");
      assert.equal(await run(), 0);
      assert.match(await problem().innerText(), /two values for \$tag/);
      await param("name").last().fill("$low");
      await param("value").last().fill(String(low));
      await page.locator("#lab-search-dialect").selectOption("2");
      assert.equal(await run(), 1);
      assert.deepEqual([last().params, last().dialect], [{ tag: "guide", low: String(low) }, 2]);
      assert.equal(await total(), docs.filter((d) => d.tags.split(",").includes("guide") && price(d) >= low).length);
      assert.equal(await page.locator("#lab-search-sum-read").innerText(), "dialect 2, 2 values");
      for (let left = 2; left > 0; left -= 1) await page.locator('#lab-section-search [aria-label="Remove this value"]').first().click();
      await page.locator("#lab-search-dialect").selectOption("");

      // Exact words.
      await run("indexing");
      const forms = await total();
      await page.locator("#lab-search-verbatim").check();
      await run();
      assert.equal(last().verbatim, true);
      const exact = docs.filter((d) => /\bindexing\b/i.test(`${d.title} ${d.description}`)).length;
      assert.equal(exact ? await total() : 0, exact);
      assert.ok(exact < forms, `${exact} of ${forms}`);
      await page.locator("#lab-search-verbatim").uncheck();

      // The value each document was sorted by.
      await page.locator("#lab-search-sort").selectOption("price");
      await run("*");
      assert.equal(await page.locator("#lab-search-table [data-sort-key]").count(), 0);
      await page.locator("#lab-search-sort-keys").check();
      await run();
      assert.equal(last().with_sort_keys, true);
      assert.deepEqual((await page.locator("#lab-search-table td[data-sort-key]").allInnerTexts()).map(Number), prices.slice(0, 10));
      await page.locator("#lab-search-sort-keys").uncheck();
      await groups.evaluateAll((all, before) => all.forEach((d, i) => { d.open = before[i]; }), wasOpen);
      await reset();
    });

    await step("examples use the fields of the index", async () => {
      await makeIndex("news", "news:", [{ name: "headline", type: "text" }]);
      await makeIndex("shop", "shop:", [{ name: "raw", type: "tag", no_index: true, sortable: true }, { name: "c", alias: "colour", type: "tag" }, { name: "w", alias: "weight", type: "numeric" }]);
      assert.ok((await server("PATCH", "/api/lab/documents/news:1", { fields: { headline: "a search index" } })).status < 300);
      assert.ok((await server("PATCH", "/api/lab/documents/shop:1", { fields: { c: "guide", w: "20" } })).status < 300);
      await refresh();
      for (const [index, wanted] of [["news", "@headline:search"], ["shop", "@colour:{guide|faq}"]]) {
        await openSearch(index);
        const examples = await page.locator(".sl-cheat").evaluateAll((all) => all.map((n) => n.dataset.example));
        assert.ok(examples.includes(wanted), examples.join());
        // Text examples only with a text field, and nothing of the sample index.
        assert.equal(examples.includes("search index"), index === "news");
        assert.equal(examples.length, index === "news" ? 8 : 3, examples.join());
        for (let at = 0; at < examples.length; at += 1) {
          const before = sent.length;
          await page.locator(".sl-cheat").nth(at).click();
          await idle();
          assert.equal(sent.length - before, 1, examples[at]);
          assert.equal(await errorBox().isVisible(), false, examples[at]);
        }
        const text = await page.locator("#lab-section-search").evaluate((n) => `${n.textContent} ${[...n.querySelectorAll("[placeholder]")].map((input) => input.placeholder).join(" ")}`);
        assert.doesNotMatch(text, /@(title|price|tags|rating|raw)\b/, index);
      }
      // A filter goes by the query name; without a numeric field there is none to add.
      await page.locator("#lab-search-sum-filters").click();
      await page.locator('[data-add-row="filter"]').click();
      await page.locator('#lab-search-filters [data-filter="min"]').fill("10");
      await run("*");
      assert.deepEqual(last().filters, [{ field: "weight", min: { inclusive: 10 } }]);
      assert.equal(await rows().count(), 1);
      await openSearch("news");
      assert.equal(await page.locator("#lab-search-filters").isVisible(), false);
      assert.match(await page.locator("#lab-search-filters-note").innerText(), /no numeric fields/);
      assert.equal(JSON.parse(await page.locator("#lab-search-json").textContent()).filters, undefined);
      await page.locator("#lab-search-sum-filters").click();
      for (const name of ["news", "shop"]) await server("DELETE", `/api/lab/indexes/${name}?delete_documents=true`);
      await refresh();
      await openSearch("docs");
      await setField("lab-search-query", "*");
    });

    await step("lists of fields use the query names", async () => {
      await makeIndex("named", "named:", [
        { name: "h", alias: "heading", type: "text", sortable: true }, { name: "c", alias: "colour", type: "tag", sortable: true },
        { name: "w", alias: "weight", type: "numeric", sortable: true }, { name: "body", type: "text" },
        { name: "raw", type: "text", no_index: true, sortable: true }]);
      for (const [key, fields] of Object.entries({
        "named:1": { h: "blue lamp", c: "b", w: "3", body: "a chair", raw: "lamp" },
        "named:2": { h: "amber chair", c: "a", w: "2", body: "a lamp", raw: "lamp" },
        "named:3": { h: "clear lamp", c: "c", w: "1", body: "a lamp", raw: "lamp" },
      })) assert.ok((await server("PATCH", `/api/lab/documents/${key}`, { fields })).status < 300);
      await refresh();
      await openSearch("named");
      const groups = page.locator("#lab-section-search details.sl-adv");
      const wasOpen = await groups.evaluateAll((all) => all.map((d) => { const { open } = d; d.open = true; return open; }));
      const names = (attribute) => page.locator(`#lab-section-search [${attribute}]`).evaluateAll((all, a) => all.map((n) => n.getAttribute(a)), attribute);
      const keys = () => page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((all) => all.map((n) => n.dataset.key.slice(-1)).join(""));
      const good = async (query) => {
        assert.equal(await run(query), 1);
        assert.equal(await errorBox().isVisible(), false, JSON.stringify(last()));
      };
      assert.deepEqual(await page.locator("#lab-search-sort option").evaluateAll((all) => all.map((n) => n.value)), ["", "heading", "colour", "weight"]);
      for (const list of ["data-in-field", "data-hl-field", "data-sm-field"]) assert.deepEqual(await names(list), ["heading", "body"], list);
      assert.deepEqual(await names("data-return"), ["h", "c", "w", "body", "raw"], "a field that is not indexed can be returned");

      for (const [name, order] of [["heading", "213"], ["colour", "213"], ["weight", "321"]]) {
        await page.locator("#lab-search-sort").selectOption(name);
        await good("*");
        assert.equal(last().sort_by.field, name);
        assert.equal(await keys(), order, name);
      }
      await page.locator('[data-in-field="heading"]').check();
      await good("lamp");
      assert.deepEqual(last().in_fields, ["heading"]);
      assert.equal(await keys(), "31");
      await page.locator('[data-in-field="heading"]').uncheck();

      // The server marks a field by the name the answer shows it under.
      const marked = () => page.locator("#lab-search-table td[data-field]:has(mark)").evaluateAll((all) => [...new Set(all.map((n) => n.dataset.field))].sort());
      await page.locator("#lab-search-hl").check();
      await good("lamp");
      assert.deepEqual(await marked(), ["body", "h"]);
      await page.locator('[data-hl-field="heading"]').check();
      await good("lamp");
      assert.deepEqual(await marked(), ["h"]);
      await page.locator("#lab-search-sm").check();
      await page.locator('[data-sm-field="heading"]').check();
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "1");
      await good("lamp");
      assert.deepEqual(last().summarize.fields, ["h"]);
      assert.doesNotMatch(await page.locator('#lab-search-table tr[data-key="named:1"] td[data-field="h"]').innerText(), /blue/);
      await page.fill("#lab-search-sm-frags", "");
      await page.fill("#lab-search-sm-len", "");
      await page.locator("#lab-search-sm").uncheck();
      await page.locator('[data-return="h"]').check();
      await page.locator('[data-return="body"]').check();
      await good("lamp");
      assert.deepEqual(await marked(), ["h"]);
      await page.locator("#lab-search-returns-list .sl-ret-row").first().locator(".sl-alias").fill("title");
      await good("lamp");
      assert.deepEqual(await marked(), ["title"]);

      await page.locator("#lab-search-hl").uncheck();
      await groups.evaluateAll((all, before) => all.forEach((d, i) => { d.open = before[i]; }), wasOpen);
      await reset();
      await server("DELETE", "/api/lab/indexes/named?delete_documents=true");
      await refresh();
      await openSearch("docs");
      await setField("lab-search-query", "*");
    });

    // ------------------------------------------------------------ keyboard
    await step("keyboard: Tab reaches the examples and Search, Enter and Space work, Enter in a number box searches once", async () => {
      await page.locator("#lab-search-query").focus();
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.closest("summary")?.parentNode.className), "sl-text", "the closed group of words and filters");
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.className), "sl-cheat");
      const before = sent.length;
      await page.keyboard.press("Enter");
      await idle();
      assert.equal(sent.length - before, 1);
      assert.equal(last().query, "*");
      for (let i = 0; i < 30 && (await page.evaluate(() => document.activeElement.id)) !== "lab-search-go"; i++) await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-search-go");
      await page.keyboard.press("Space");
      await idle();
      assert.equal(sent.length - before, 2);
      await page.locator("#lab-search-limit").focus();
      await page.keyboard.type("4");
      await page.keyboard.press("Enter");
      await idle();
      assert.equal(sent.length - before, 3);
      assert.equal(last().limit, 4);
      await page.locator("#lab-search-keys-only").focus();
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#lab-search-keys-only").isChecked(), true);
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#lab-search-keys-only").isChecked(), false);
      // A group opens with the keyboard.
      await page.locator("#lab-section-search details.sl-adv >> nth=0 >> summary").focus();
      const open = await page.locator("#lab-section-search details.sl-adv").first().evaluate((d) => d.open);
      await page.keyboard.press("Enter");
      assert.equal(await page.locator("#lab-section-search details.sl-adv").first().evaluate((d) => d.open), !open);
      // Every visible control has a name a screen reader can read.
      const unnamed = await page.locator("#lab-section-search input, #lab-section-search select, #lab-section-search textarea, #lab-section-search button").evaluateAll((all) => all
        .filter((n) => n.offsetParent !== null)
        .filter((n) => !(n.labels && n.labels.length) && !n.getAttribute("aria-label") && !n.textContent.trim() && !n.getAttribute("placeholder"))
        .map((n) => n.outerHTML.slice(0, 80)));
      assert.deepEqual(unnamed, []);
      await reset();
      await setField("lab-search-limit", "");
    });

    await step("a failing search keeps every option; the next good one clears the box and the failed state", async () => {
      await page.locator("#lab-search-scores").check();
      await page.locator("#lab-search-sort").selectOption("rating");
      await run("@title:(", "9", "");
      assert.equal(await state(), "failed");
      assert.match(await errorBox().innerText(), /^InvalidArgument:/);
      assert.equal(await page.locator("#lab-search-sort").inputValue(), "rating");
      assert.equal(await page.locator("#lab-search-scores").isChecked(), true);
      assert.equal(await page.locator("#lab-search-next").count(), 0);
      await run("search", "9", "");
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await rows().count(), 9);
      await reset();
    });

    await step("the index list refreshing keeps the ticked options; choosing another index clears them and the results", async () => {
      await page.locator("#lab-section-search details.sl-adv").first().evaluate((d) => { d.open = true; });
      await page.locator('[data-return="title"]').check();
      await page.locator("#lab-search-sort").selectOption("price");
      await setField("lab-search-in-keys", "doc:1,doc:2,doc:3,doc:4,doc:5");
      await run("*", "5", "");
      await refresh();
      assert.equal(await page.locator('[data-return="title"]').isChecked(), true);
      assert.equal(await page.locator("#lab-search-sort").inputValue(), "price");
      assert.equal(await rows().count(), 5, "the answer stays when the list is only read again");
      await pickIndex(page, "nosort");
      await page.waitForFunction(() => labSearch.def && labSearch.def.name === "nosort");
      assert.equal(await state(), "ready");
      assert.equal(await page.locator('[data-return="title"]').isChecked(), false);
      assert.equal(await page.locator("#lab-search-in-keys").inputValue(), "");
      assert.equal(await page.locator("#lab-search-query").inputValue(), "*", "the query text stays");
      // The index of the picker is dropped behind the page: the next search shows the server's text and nothing breaks.
      await pickIndex(page, "docs");
      await page.waitForFunction(() => labSearch.def && labSearch.def.name === "docs");
      await server("DELETE", "/api/lab/indexes/docs");
      await run("*");
      assert.match(await errorBox().innerText(), /^NotFound: /);
      assert.equal(await state(), "failed");
      await world();
      await refresh();
      await openSearch("docs");
      await run("*", "3", "");
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await rows().count(), 3);
    });

    await step("no index chosen: a clear state with a way to the Indexes section, and nothing is sent", async () => {
      await page.locator("#tab-search").click();
      await page.evaluate(async () => { await picked.reading; datasetSet(""); });
      assert.equal(await state(), "no-index");
      assert.equal(await page.locator("#lab-search-go").isDisabled(), true);
      assert.match(await page.locator("#lab-search-returns-list").innerText(), /Choose an index first/);
      assert.match(await page.locator("#lab-search-in-fields").innerText(), /Choose an index first/);
      assert.deepEqual(await page.locator("#lab-search-sort option").allInnerTexts(), ["Best match"]);
      const before = sent.length;
      await page.locator("#lab-search-query").focus();
      await page.keyboard.press("Control+Enter");
      assert.match(await problem().innerText(), /Choose an index first\./);
      await page.locator(".sl-cheat").nth(2).click();
      assert.match(await problem().innerText(), /Choose an index first\./);
      assert.equal(sent.length, before, "nothing is sent without an index");
      assert.match(await page.locator("#lab-search-json").textContent(), /^Nothing to send yet/);
      await page.locator('#lab-search-results [data-go="indexes"]').click();
      assert.equal(await page.locator("#lab-section-indexes").isVisible(), true);
      await page.locator("#tab-search").click();
      await world();
      await refresh();
      await openSearch("docs");
      assert.equal(await state(), "ready");
      assert.equal(await problem().isVisible(), false, "the message goes away with a chosen index");
      assert.equal(await page.locator("#lab-search-go").isDisabled(), false);
    });

    // ------------------------------------------------------------ looks
    await step("light and dark mode: the examples, options, chips, table, states and buttons read at 4.5:1 or more", async () => {
      const probe = () => page.evaluate(() => {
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
        const selectors = [
          ".sl-q-label", ".sl-cheats-title", ".sl-cheat span", ".sl-cheat code", ".sl-run .hint", ".sl-run kbd", ".sl-opts .card-title", ".sl-opt h4", ".sl-opts label", ".sl-opts .hint",
          ".sl-toggle", ".sl-adv summary span", ".sl-adv summary .tag", ".sl-ret-text", ".sl-type", ".sl-none",
          ".sl-result .card-title", ".sl-result .chip-ok", ".sl-result .chip:not(.chip-ok)", "#lab-search-table th", "#lab-search-table .sl-key", "#lab-search-table .sl-pos", "#lab-search-table .sl-val", "#lab-search-table .sl-more",
          ".sl-pager .muted", ".sl-pager .btn:not(:disabled)", ".sl-state strong", ".sl-state > span:not(.sl-state-icon)", ".sl-state .btn", ".sl-state-icon", ".json-details summary", "#lab-section-search .error",
          ".tab:not(.active)",
        ];
        const out = [];
        for (const selector of selectors) {
          for (const node of document.querySelectorAll(`:is(#lab-pages, .nav) ${selector}`)) {
            if (node.offsetParent === null || !node.textContent.trim()) continue;
            const style = getComputedStyle(node);
            if (style.backgroundImage !== "none") continue;
            const back = background(node);
            const fg = over(parse(style.color), back);
            const [a, b] = [lum(fg), lum(back)];
            out.push({ what: `${selector} "${node.textContent.trim().slice(0, 18)}"`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
            break; // one of each kind is enough; the checked toggle is probed on its own below
          }
        }
        // Placeholders and the checked chip, probed on purpose.
        for (const [selector, pseudo] of [["#lab-search-limit", "::placeholder"], ["#lab-search-in-keys", "::placeholder"], [".sl-alias:not(:disabled)", "::placeholder"]]) {
          const node = document.querySelector(selector);
          if (!node || node.offsetParent === null) continue;
          const back = background(node);
          const [a, b] = [lum(over(parse(getComputedStyle(node, pseudo).color), back)), lum(back)];
          out.push({ what: `${selector} ${pseudo}`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
        }
        for (const node of document.querySelectorAll("#lab-pages .sl-toggle")) {
          if (!node.querySelector("input")?.checked) continue;
          const back = background(node);
          const [a, b] = [lum(over(parse(getComputedStyle(node).color), back)), lum(back)];
          out.push({ what: `checked toggle "${node.textContent.trim()}"`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
        }
        return out;
      });
      // White (light) or dark (dark mode) text of the primary button on its two gradient ends.
      const gradient = () => page.evaluate(() => {
        const canvas = document.createElement("canvas");
        canvas.width = canvas.height = 1;
        const g2d = canvas.getContext("2d", { willReadFrequently: true });
        const rgb = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2]]; };
        const lum = ([r, g, b]) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b); };
        const text = rgb(getComputedStyle(document.querySelector("#lab-search-go")).color);
        const root = getComputedStyle(document.documentElement);
        return ["--accent", "--accent-2"].map((name) => {
          const [a, b] = [lum(text), lum(rgb(root.getPropertyValue(name).trim()))];
          return { end: name, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 };
        });
      });
      for (const mode of ["light", "dark"]) {
        await page.emulateMedia({ colorScheme: mode });
        await openSearch("docs");
        await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
        await page.locator("#lab-search-explain").check();
        await page.locator('[data-return="title"]').check();
        await page.locator('[data-in-field="title"]').check();
        await page.locator("#lab-search-limit").fill("");
        const rowsProbed = {};
        // Each look of the results area: ready, an answer, a state inside the card, a failed search.
        await page.evaluate(() => { document.querySelector("#lab-search-results").replaceChildren(labSearchReady()); });
        rowsProbed.ready = await probe();
        await run("search", "5", "");
        rowsProbed.answer = await probe();
        await run("zzzqqq", "", "");
        rowsProbed.nomatch = await probe();
        await run("@title:(", "", "");
        rowsProbed.failed = await probe();
        for (const [look, found] of Object.entries(rowsProbed)) {
          assert.ok(found.length >= 15, `${mode} ${look}: too few elements probed: ${found.length}`);
          assert.deepEqual(found.filter((r) => r.ratio < 4.5), [], `low contrast in ${mode} mode (${look})`);
        }
        assert.deepEqual((await gradient()).filter((r) => r.ratio < 4.5), [], `the Search button text on its gradient, ${mode}`);
        await run("search", "5", "");
        await page.evaluate(() => window.scrollTo(0, 0));
        await shot(mode);
        await reset();
        await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = false; }));
      }
      await page.emulateMedia({ colorScheme: "light" });
    });

    await step("a 390 px window has no sideways scroll: with results, a long key, odd names, an error and open groups", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 }, colorScheme: "dark" });
      const small = await phone.newPage();
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      try {
        await small.goto(url);
        await small.locator("#tab-search").click();
        await pickIndex(small, "docs");
        await small.waitForFunction(() => labSearch.def && labSearch.def.name === "docs");
        const limits = () => overflowing(small);
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "fresh");
        await small.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
        for (const what of ["filter", "value"]) await small.locator(`#lab-section-search [data-add-row="${what}"]`).click();
        await small.locator("#lab-search-scores").check();
        await small.locator("#lab-search-explain").check();
        await small.fill("#lab-search-limit", "5");
        await small.locator("#lab-search-go").click();
        await small.waitForSelector("#lab-search-table");
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with results and options open");
        await small.locator("#lab-search-table .sl-score .sl-more").first().click();
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with an explanation open");
        await small.route("**/api/lab/search", (route) => answer(route, {
          total: 1, elapsed_ms: 1,
          documents: [doc(`k:${"z".repeat(200)}`, Object.fromEntries(ODD_FIELDS.map((n) => [n, "y".repeat(500)])))],
        }));
        await small.locator("#lab-search-go").click();
        await small.waitForFunction(() => document.querySelector("#lab-search-table .sl-key")?.textContent.startsWith("k:zzz"));
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with a long key and wide values");
        await small.unroute("**/api/lab/search");
        await small.fill("#lab-search-query", "@title:(");
        await small.locator("#lab-search-go").click();
        await small.locator("#lab-section-search .sl-error").waitFor({ state: "visible" });
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with an error");
        await small.fill("#lab-search-limit", "-1");
        await small.locator("#lab-search-go").click();
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with a problem line");
        const query = await small.locator("#lab-search-query").evaluate((n) => n.getBoundingClientRect().width);
        assert.ok(query > 250, `the query box is only ${query}px wide`);
        const goes = await small.locator("#lab-search-go").evaluate((n) => { const r = n.getBoundingClientRect(); return { w: r.width, h: r.height }; });
        assert.ok(goes.w >= 100 && goes.h >= 36, JSON.stringify(goes));
        await small.screenshot({ path: path.join(SHOTS, "lab-search-phone-dark.png"), fullPage: true });
        assert.deepEqual(smallProblems.filter((p) => !/Failed to load resource/.test(p)), []);
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ between the sections
    await step("after a refused search, Refresh or a visit to another page keeps the message that the page points to", async () => {
      await world();
      await refresh();
      await openSearch("docs");
      const lost = [];
      for (const [how, leave] of [["Refresh", refresh], ["another page", async () => { await page.locator("#tab-cluster").click(); await page.locator("#tab-search").click(); await refresh(); }]]) {
        await run("@title:(", "", "");
        assert.equal(await state(), "failed");
        assert.match(await errorBox().innerText(), /^InvalidArgument: /);
        await leave();
        // Either both go or both stay: a text that points to a red box needs the box.
        const points = /red box above/.test(await page.locator("#lab-search-results").innerText());
        if (points && !(await errorBox().isVisible())) lost.push(how);
      }
      await run("*", "", "");
      assert.deepEqual(lost, [], "the page says that the message is in the red box above, and there is no box");
    });

    await step("a Refresh that fails is shown under the message of a refused search, which stays, and the page says whose message it is", async () => {
      await openSearch("docs");
      await run("@title:(", "", "");
      const refused = await errorBox().innerText();
      await page.route(/\/api\/datasets$/, (route) => route.abort());
      await refresh();
      const both = await errorBox().innerText();
      assert.ok(both.startsWith(`${refused}\n`) && both.length > refused.length + 1, `the refused text and the failed Refresh: ${both}`);
      // The same failure again leaves the alert alone: a screen reader would read it out once more.
      await errorBox().evaluate((node) => { window.__writes = 0; new MutationObserver((all) => { window.__writes += all.length; }).observe(node, { childList: true, characterData: true, subtree: true }); });
      await refresh();
      assert.equal(await errorBox().innerText(), both);
      assert.equal(await page.evaluate(() => window.__writes), 0, "the unchanged text was written again");
      await page.unroute(/\/api\/datasets$/);
      await refresh();
      assert.equal(await errorBox().innerText(), refused);
      assert.match(await page.locator("#lab-search-results").innerText(), /The server's message is in the red box above/);
      await mock((route) => route.abort());
      await run("*");
      await unmock();
      assert.match(await page.locator("#lab-search-results").innerText(), /The browser's message is in the red box above/);
      await run("*");
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("an offset that paging set does not follow to another index", async () => {
      await makeIndex("few", "few:", [{ name: "title", type: "text" }]);
      await writeFixed(url, { count: 3, prefix: "few:" });
      await refresh();
      await openSearch("docs");
      await run("*", "", "");
      await page.locator("#lab-search-next").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 11–20");
      await openSearch("few");
      await run();
      assert.equal(await page.locator("#lab-search-total").innerText(), "3 matches");
      assert.equal(await rows().count(), 3, `the first search on the other index asked for ${JSON.stringify(last())}`);
    });

    await step("Next after the query was changed, but not searched, does not skip the first rows of the new query", async () => {
      await openSearch("docs");
      await run("*", "", "");
      await setField("lab-search-query", "search");
      const before = sent.length;
      await page.locator("#lab-search-next").click();
      await pause(100);
      await idle();
      const { query, offset } = last();
      assert.equal(sent.length, before + 1);
      assert.ok(query === "*" ? offset === 10 : !offset, `sent the query ${query} from row ${offset + 1}`);
    });

    await step("Next goes on after a change of what is shown, and starts again after a change of the order", async () => {
      await openSearch("docs");
      await run("*", "", "");
      await page.locator("#lab-search-scores").check();
      await page.locator("#lab-search-next").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 11–20");
      await page.locator("#lab-search-scores").uncheck();
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "10");
      await page.locator("#lab-search-sort").selectOption("price");
      assert.equal(await page.locator("#lab-search-offset").inputValue(), "");
      await page.locator("#lab-search-next").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 1–10");
      assert.equal(last().sort_by.field, "price");
      await page.locator("#lab-search-sort").selectOption("");
    });

    await step("pages by token", async () => {
      await makeIndex("walk", "walk:", [{ name: "title", type: "text" }, { name: "n", type: "numeric", sortable: true }]);
      const write = async (id, n) => assert.equal((await server("PATCH", `/api/lab/documents/walk:${id}`, { fields: { title: "page", n: String(n) } })).status, 200);
      for (let i = 10; i < 34; i += 1) await write(i, i);
      await refresh();
      await openSearch("walk");
      await page.locator("#lab-search-sort").selectOption("n");
      await setField("lab-search-offset", "3");
      await page.locator("#lab-search-by-token").check();
      assert.equal(await page.locator("#lab-search-offset").isDisabled(), true, "no jump to a page");
      await run("*", "5");
      assert.deepEqual([last().with_page_token, last().after, last().offset], [true, undefined, undefined]);
      assert.equal(await page.locator("#lab-search-prev, #lab-search-next").count(), 0);
      const next = page.locator("#lab-search-token-next");
      const seen = await rows().evaluateAll((all) => all.map((row) => row.dataset.key));
      for (let pages = 1; await next.isEnabled(); pages += 1) {
        assert.ok(pages < 10, "the pages do not end");
        assert.equal(await page.locator("#lab-search-page-text").innerText(), `${seen.length} rows seen`);
        // Rows before the place reached: with an offset they would push seen rows into the next page.
        await write(`new${pages}`, -pages);
        if (pages === 2) await setField("lab-search-limit", "7");
        if (pages === 2) await page.locator("#lab-search-keys-only").check();
        await next.click();
        await idle();
        assert.ok(last().after, "the page continues after a token");
        seen.push(...await rows().evaluateAll((all) => all.map((row) => row.dataset.key)));
        assert.match(await page.evaluate(() => document.activeElement.id), /^lab-search-(token-next|restart)$/);
      }
      assert.deepEqual(seen, Array.from({ length: 24 }, (_, i) => `walk:${i + 10}`));
      assert.equal(await page.locator("#lab-search-page-text").innerText(), "24 rows seen, nothing follows");
      await page.locator("#lab-search-restart").click();
      await idle();
      assert.equal(last().after, undefined);
      assert.equal(await rows().first().getAttribute("data-key"), "walk:new4", "the new rows are there from the start");

      // The page after a full last page is empty.
      await setField("lab-search-limit", "28");
      await page.locator("#lab-search-restart").click();
      await idle();
      await next.click();
      await idle();
      assert.equal(await state(), "all-seen");
      assert.equal(await page.locator("#lab-search-page-text").innerText(), "28 rows seen, nothing follows");
    });

    await step("a page by token that fails can be tried again, and a limit of 0 keeps the place", async () => {
      await setField("lab-search-limit", "5");
      await run("*");
      const next = page.locator("#lab-search-token-next");
      await mock((route) => answer(route, { error: "Unavailable: try later" }, 503));
      await next.click();
      await idle();
      assert.equal(await state(), "failed");
      const { after } = last();
      await unmock();
      await setField("lab-search-limit", "0");
      await next.click();
      await idle();
      assert.equal(await state(), "count-only");
      await setField("lab-search-limit", "5");
      await next.click();
      await idle();
      assert.equal(last().after, after);
      assert.equal(await page.locator("#lab-search-showing").innerText(), "showing 6–10");
    });

    await step("a page by token that a saved record runs again stays the same page", async () => {
      const next = page.locator("#lab-search-token-next");
      const keys = () => rows().evaluateAll((all) => all.map((row) => row.dataset.key));
      const text = () => page.locator("#lab-search-page-text").innerText();
      const go = async (button) => { await button.click(); await idle(); };
      let edits = 0;
      // Saves a record of the page on screen, and gives the token of the one search that follows the save.
      const save = async () => {
        const key = (await keys())[1];
        await page.locator(`#lab-search-table [data-open-record="${key}"]`).click();
        await page.waitForFunction((k) => record.key === k && record.fields && !record.busy, key);
        await page.locator('[data-record-field="title"] textarea').fill(`page ${edits += 1}`);
        const before = sent.length;
        await page.locator("#record-save").click();
        await page.waitForFunction(() => !record.busy && /^Saved\./.test(document.querySelector("#record-said").textContent));
        await idle();
        assert.equal(sent.length, before + 1);
        return last().after;
      };
      // The same, with that search refused, and then tried again.
      const saveAndRetry = async (after, shown, seen) => {
        await mock((route) => answer(route, { error: "Unavailable: try later" }, 503));
        assert.equal(await save(), after);
        await unmock();
        assert.equal(await state(), "failed");
        await go(next);
        assert.equal(last().after, after, "the page that failed is asked for");
        assert.deepEqual(await keys(), shown);
        assert.equal(await text(), seen);
      };

      await setField("lab-search-limit", "5");
      await run("*");
      await go(next);
      const { after } = last();
      const second = await keys();
      assert.equal(await text(), "10 rows seen");
      assert.equal(await save(), after);
      assert.deepEqual(await keys(), second);
      assert.equal(await text(), "10 rows seen");
      await saveAndRetry(after, second, "10 rows seen");
      await go(next);
      assert.equal(await page.locator("#lab-search-showing").innerText(), "showing 11–15");
      assert.deepEqual(await keys(), [16, 17, 18, 19, 20].map((n) => `walk:${n}`));

      for (let pages = 3; await next.isEnabled(); pages += 1) {
        assert.ok(pages < 10, "the pages do not end");
        await go(next);
      }
      await saveAndRetry(last().after, await keys(), "28 rows seen, nothing follows");
      assert.equal(await next.isEnabled(), false);

      await page.locator("#record-close").click();
      await go(page.locator("#lab-search-restart"));
      await go(next);
    });

    await step("a new query starts the token pages again", async () => {
      const next = page.locator("#lab-search-token-next");
      const fresh = async (what) => {
        assert.ok(last().after, `${what}: a page further on is shown`);
        await next.click();
        await idle();
        assert.equal(last().after, undefined, what);
        assert.equal(await page.locator("#lab-search-page-text").innerText(), "5 rows seen", what);
        await next.click();
        await idle();
      };
      await setField("lab-search-query", "page");
      await fresh("query");
      await page.locator("#lab-search-sort").selectOption("");
      await fresh("sort");
      await page.locator('[data-add-row="filter"]').evaluate((button) => { button.closest("details").open = true; });
      await page.locator('[data-add-row="filter"]').click();
      await page.locator('#lab-search-filters [data-filter="min"]').fill("0");
      await fresh("filter");
      await openSearch("docs");
      assert.equal(await state(), "ready");
      await run("*");
      assert.equal(last().after, undefined, "index");
      // Back to paging by offset: the offset typed before counts again.
      await page.locator("#lab-search-by-offset").check();
      await next.click();
      await idle();
      assert.deepEqual([last().with_page_token, last().after, last().offset], [undefined, undefined, 3]);
      assert.equal(await page.locator("#lab-search-next").isEnabled(), true);
      await reset();
    });

    await step("Next with a mistake in the form: the search after it does not send the focus to the pager", async () => {
      await openSearch("docs");
      await run("*", "", "");
      await setField("lab-search-limit", "-1");
      await page.locator("#lab-search-next").click();
      assert.equal(await page.locator("#lab-search-problem").isVisible(), true);
      await run("*", "", "");
      assert.equal(await rows().count(), 10);
      assert.doesNotMatch(await page.evaluate(() => document.activeElement.id), /^lab-search-(next|prev)$/);
    });

    await step("the empty index is filled on the Indexes section, as the page says: back in Search it is not called empty", async () => {
      await openSearch("empty");
      await run("*", "", "");
      assert.equal(await state(), "empty-index");
      await page.locator('#lab-search-results [data-go="indexes"]').click();
      assert.equal(await page.evaluate(() => document.activeElement.id), "ds-sample-count", "the button leads to the card");
      await addRows(page, 200);
      await page.locator("#tab-search").click();
      await pause(300);
      const said = await page.locator("#lab-search-results").innerText();
      await run("*");
      assert.equal(await rows().count(), 10);
      assert.doesNotMatch(said, /holds no documents yet/);
    });

    await step("Open Indexes by keyboard does not lose the focus", async () => {
      await openSearch("odd");
      await run("*", "", "");
      await page.locator('#lab-search-results [data-go="indexes"]').focus();
      await page.keyboard.press("Enter");
      assert.equal(await page.locator("#lab-section-indexes").isVisible(), true);
      await pause(200); // the browser takes the focus off a hidden button a moment later
      assert.notEqual(await page.evaluate(() => document.activeElement.tagName), "BODY", "the focus fell to the top of the page");
    });

    await step("the index is dropped with the page's own button while its results are shown, or on their way", async () => {
      for (const waiting of [false, true]) {
        await world();
        await refresh();
        await openSearch("docs");
        await run("*", "5", "");
        assert.equal(await rows().count(), 5);
        if (waiting) {
          await mock(async (route) => { await pause(700); await route.continue(); });
          await page.locator("#lab-search-go").click();
        }
        await page.locator("#tab-datasets").click();
        await page.locator("#lab-drop").click();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction(() => !datasetOf("docs"));
        await page.locator("#tab-search").click();
        await pause(waiting ? 900 : 100);
        assert.equal(await state(), "ready", "rows of a dropped index");
        assert.equal(await rows().count(), 0);
        assert.equal(await errorBox().isVisible(), false);
        assert.notEqual(await page.locator("#index-pick").inputValue(), "docs");
        await unmock();
        assert.equal(await run("*", "", ""), 1);
        assert.equal(last().index, await page.locator("#index-pick").inputValue());
      }
    });

    await step("every other page still opens and the section logged no error besides refused requests", async () => {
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
    console.error(`\n${failures.length} of ${steps} search edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} search edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
