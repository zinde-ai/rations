// Edge-case browser test of the Aggregate section of the Search lab: which step an error lands on, late and
// racing answers, the most steps and rows, how sort and limit steps share their count, keyboard focus,
// unfinished steps, examples over edited pipelines, every reducer against values worked out here from the
// documents, markup, missing and empty indexes, a phone-width window, contrast. It starts its own
// playground, so it does not depend on the other test files. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const http2 = require("node:http2");
const path = require("node:path");
const { chromium } = require("playwright");
const { FIXED_INDEX, pickIndex, writeFixed } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");

function startServer() {
  return new Promise((resolve, reject) => {
    const child = spawn(BIN, ["127.0.0.1:0"], { stdio: ["ignore", "pipe", "pipe"] });
    // The page's address comes on the standard output, that of the gRPC server behind it on the error output.
    let [out, err] = ["", ""];
    const ready = () => {
      const [page, grpc] = [out, err].map((text) => text.match(/listening on (http:\/\/\S+)\n/));
      if (page && grpc) resolve({ child, url: page[1], grpc: grpc[1] });
    };
    child.stdout.on("data", (chunk) => { out += chunk; ready(); });
    child.stderr.on("data", (chunk) => { err += chunk; process.stderr.write(chunk); ready(); });
    child.on("exit", (code) => reject(new Error(`server exited early with ${code}`)));
  });
}

// Writes one hash with the gRPC call HashSet: the lab routes write only whole sample documents, and some
// steps need a document that lacks a field.
function hashSet(grpc, key, fields) {
  const part = (number, bytes) => {
    assert.ok(bytes.length < 128, "a length of one byte");
    return Buffer.concat([Buffer.from([(number << 3) | 2, bytes.length]), bytes]);
  };
  const message = Buffer.concat([part(1, Buffer.from(key)),
    ...Object.entries(fields).map(([name, value]) => part(2, Buffer.concat([part(1, Buffer.from(name)), part(2, Buffer.from(value))])))]);
  const frame = Buffer.alloc(5);
  frame.writeUInt32BE(message.length, 1);
  return new Promise((resolve, reject) => {
    const client = http2.connect(grpc);
    const call = client.request({ ":method": "POST", ":path": "/rations.v1.Rations/HashSet", "content-type": "application/grpc", te: "trailers" });
    let status;
    for (const event of ["response", "trailers"]) call.on(event, (headers) => { status = headers["grpc-status"] ?? status; });
    for (const part of [client, call]) part.on("error", reject);
    call.on("close", () => { client.close(); if (String(status) === "0") resolve(); else reject(new Error(`HashSet ${key}: grpc-status ${status}`)); });
    call.resume();
    call.end(Buffer.concat([frame, message]));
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

const EVIL = '<img src=x onerror="window.__xss=1">';

(async () => {
  assert.ok(BIN, "set PLAYGROUND_BIN to the browser_test_cluster binary");
  fs.mkdirSync(SHOTS, { recursive: true });
  const { child, url, grpc } = await startServer();
  const browser = await chromium.launch();
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  page.on("dialog", (d) => { problems.push(`dialog: ${d.message()}`); d.dismiss(); });
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-aggregate-${name}.png`), fullPage: true });
  // Only the browser's own line about a refused request is expected; anything else is a problem.
  const unexpected = () => problems.filter((p) => !/Failed to load resource/.test(p));

  // The bodies of every pipeline the page sends.
  const sent = [];
  page.on("request", (r) => { if (r.method() === "POST" && r.url().endsWith("/api/lab/aggregate")) sent.push(r.postDataJSON()); });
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
  const dropAll = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
  };
  // "docs": 200 sample documents. "many": 1300. "empty": none. "other": fields of its own, no documents.
  const world = async () => {
    await dropAll();
        const make = async (index) => assert.equal((await server("POST", "/api/lab/indexes", index)).status, 201, index.name);
    await make(FIXED_INDEX);
    await make({ ...FIXED_INDEX, name: "many", prefixes: ["many:"] });
    await make({ ...FIXED_INDEX, name: "empty", prefixes: ["empty:"] });
    await make({ name: "other", prefixes: ["other:"], fields: [{ name: "<b>bold</b>", type: "tag" }, { name: "ключ", type: "text" }] });
    await writeFixed(url, { count: 200 });
    await writeFixed(url, { count: 1300, prefix: "many:" });
  };
  // The documents of an index as the search route gives them: the source of every expected value.
  const documents = async (index) => {
    const all = [];
    for (let offset = 0; ; offset += 1000) {
      const page = (await server("POST", "/api/lab/search", { index, query: "*", limit: 1000, offset })).json;
      all.push(...page.documents.map((d) => Object.fromEntries(d.fields.map((f) => [f.name, f.value]))));
      if (all.length >= page.total) return all;
    }
  };
  const groups = (docs, key) => {
    const map = new Map();
    for (const doc of docs) map.set(key(doc), [...(map.get(key(doc)) || []), doc]);
    return map;
  };
  const near = (a, b, what) => assert.ok(Math.abs(Number(a) - b) < 1e-6 * Math.max(1, Math.abs(b)), `${what}: shown ${a}, expected ${b}`);

  const open = async (index) => {
    await page.locator("#tab-aggregate").click();
    await pickIndex(page, index);
    await page.waitForFunction((name) => lab.index === name && labAgg.fields, index);
  };
  const card = (at) => page.locator("#lab-agg-steps > li").nth(at);
  const cards = () => page.locator("#lab-agg-steps > li").count();
  const field = (at, name) => card(at).locator(`[data-f="${name}"]`).first();
  const idle = () => page.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Run pipeline");
  const busy = () => page.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Running…");
  // Runs the pipeline; resolves with how many requests it took.
  const go = async () => {
    const before = sent.length;
    await page.locator("#lab-agg-go").click();
    await idle();
    return sent.length - before;
  };
  const json = async () => JSON.parse(await page.locator("#lab-agg-json").textContent());
  const kinds = async () => page.locator("#lab-agg-steps > li").evaluateAll((all) => all.map((n) => n.dataset.kind));
  // Empties the pipeline and the query box by hand.
  const clear = async () => {
    while (await cards()) await card(0).locator("[data-step-remove]").click();
    await page.fill("#lab-agg-query", "*");
  };
  // Adds a step and fills its boxes, by their data-f names.
  const add = async (kind, values) => {
    await page.locator(`[data-add-step="${kind}"]`).click();
    const at = (await cards()) - 1;
    for (const [name, value] of Object.entries(values || {})) {
      const box = field(at, name);
      if (await box.evaluate((n) => n.tagName === "SELECT")) await box.selectOption(value); else await box.fill(value);
    }
    return at;
  };
  const tick = (at, name) => card(at).locator("[data-group]").evaluateAll((all, want) => all.find((n) => n.dataset.group === want).click(), name);
  const example = (id) => page.locator(`[data-agg-example="${id}"]`).click();
  const badge = (at) => card(at).locator("[data-rows] > summary .tag").innerText();
  const openRows = (at) => card(at).locator("[data-rows]").evaluate((d) => { d.open = true; });
  // The rows drawn on a card, as objects by column name.
  const table = async (at) => card(at).locator("[data-rows] table").evaluate((t) => {
    const names = [...t.querySelectorAll("thead th")].slice(1).map((th) => th.textContent);
    return [...t.querySelectorAll("tbody tr")].map((tr) => Object.fromEntries([...tr.children].slice(1).map((td, i) => [names[i], td.textContent])));
  });
  const showAll = async (at) => {
    await openRows(at);
    while (await card(at).locator("[data-rows-more]").isVisible()) await card(at).locator("[data-rows-more]").click();
  };
  const stepErrors = () => page.locator("#lab-agg-steps > li").evaluateAll((all) => all.map((n) => { const e = n.querySelector("[data-step-error]"); return e.hidden ? "" : e.textContent; }));
  const sectionError = () => page.locator("#lab-section-aggregate .sl-error");
  const problem = () => page.locator("#lab-agg-problem");
  const stale = () => page.locator("#lab-agg-stale").isVisible();
  const dialogOpen = () => page.locator("#confirm").evaluate((d) => d.open);
  const focus = () => page.evaluate(() => {
    const n = document.activeElement;
    return { at: n.closest("#lab-agg-steps > li") ? [...n.closest("ol").children].indexOf(n.closest("li")) : -1, what: ["stepUp", "stepDown", "stepRemove", "addStep", "addRow"].find((k) => k in n.dataset) || n.dataset.f || n.getAttribute("aria-label") || n.id || n.tagName };
  });
  const mock = (fn) => page.route("**/api/lab/aggregate", fn);
  const unmock = () => page.unroute("**/api/lab/aggregate");
  const answer = (route, body, status) => route.fulfill({ status: status || 200, contentType: "application/json", body: JSON.stringify(body) });
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const overflowing = (target) => target.evaluate(() => {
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
        .slice(0, 5).map((n) => `${n.tagName.toLowerCase()}.${n.className} right=${Math.round(n.getBoundingClientRect().right)}`),
    };
  });

  try {
    await page.goto(url);
    await world();
    await open("docs");
    const docs = await documents("docs");
    assert.equal(docs.length, 200);
    const cheapest = docs.map((d) => Number(d.price)).sort((a, b) => a - b);

    // ------------------------------------------------------------ nothing to send
    await step("a fresh section has no steps, sends nothing, and Run says what is missing", async () => {
      assert.equal(await cards(), 0);
      assert.equal(await page.locator("#lab-agg-query").inputValue(), "*");
      assert.equal(await page.locator("#lab-agg-empty").isVisible(), true);
      assert.match(await page.locator("#lab-agg-json").textContent(), /^Nothing to send yet: Add a step first/);
      assert.equal(await go(), 0);
      assert.match(await problem().innerText(), /Add a step first/);
      assert.equal((await focus()).what, "addStep");
      await add("load", { name: "price" });
      assert.equal(await page.locator("#lab-agg-empty").isVisible(), false);
      assert.deepEqual(sent, []);
    });

    await step("an unfinished step of any kind sends nothing: its card says why and its box has the focus", async () => {
      const cases = [
        ["load", {}, "name", /Name a field to load/],
        ["load", { name: " @ " }, "name", /Name a field to load/],
        ["apply", {}, "expression", /Write the expression/],
        ["apply", { expression: "   ", alias: "x" }, "expression", /Write the expression/],
        ["filter", {}, "expression", /Write the condition/],
        ["group_by", { function: "SUM" }, "field", /Name the field for/],
        ["group_by", { function: "QUANTILE", field: "price", quantile: "" }, "quantile", /quantile from 0 to 1/],
        ["group_by", { function: "RANDOM_SAMPLE", field: "price", size: "" }, "size", /how many values to sample/],
        ["sort_by", {}, "field", /Name a field to sort by/],
        ["sort_by", { field: "price", max: "1.5" }, "max", /whole number/],
        ["sort_by", { field: "price", max: "-1" }, "max", /whole number/],
        ["limit", { count: "" }, "count", /how many rows to keep/],
        ["limit", { count: "-1" }, "count", /whole number/],
        ["limit", { count: "5", offset: "0.5" }, "offset", /whole number/],
        ["limit", { count: "99999999999999999999" }, "count", /whole number/],
      ];
      for (const [kind, values, box, text] of cases) {
        const what = `${kind} ${JSON.stringify(values)}`;
        await clear();
        await add("load", { name: "price" });
        await add(kind, values);
        assert.match(await page.locator("#lab-agg-json").textContent(), /^Nothing to send yet: step 2 \(/, what);
        assert.equal(await go(), 0, `${what} was sent`);
        const errors = await stepErrors();
        assert.equal(errors[0], "", what);
        assert.match(errors[1], text, what);
        assert.deepEqual(await focus(), { at: 1, what: box }, what);
        assert.equal(await field(1, box).getAttribute("aria-invalid"), "true", what);
        // Editing takes the message away.
        await field(1, box).fill(["max", "size", "count", "offset", "quantile"].includes(box) ? "1" : "price");
        assert.deepEqual(await stepErrors(), ["", ""], what);
        assert.equal(await page.locator("#lab-section-aggregate [aria-invalid]").count(), 0, what);
      }
    });

    await step("an unfinished step after a run keeps the rows of the run on screen, marked as old", async () => {
      await clear();
      await add("load", { name: "price" });
      await go();
      assert.equal(await stale(), false);
      await add("filter");
      assert.equal(await stale(), true);
      assert.equal(await go(), 0);
      assert.equal(await badge(0), "200 rows");
      assert.equal(await stale(), true);
      await card(1).locator("[data-step-remove]").click();
      assert.equal(await stale(), false, "back to the pipeline that ran");
    });

    // ------------------------------------------------------------ where an error lands
    await step("the error lands on the step that fails, wherever it is, and the rows before it are right", async () => {
      await clear();
      await add("load", { name: "price" });
      const floors = [null, 20, 40, 60, 80, 100];
      for (const floor of floors.slice(1)) await add("filter", { expression: `@price > ${floor}` });
      for (let bad = 1; bad < floors.length; bad += 1) {
        await field(bad, "expression").fill("@price >");
        const direct = await server("POST", "/api/lab/aggregate", await json());
        assert.equal(direct.status, 400);
        const calls = await go();
        assert.ok(calls <= 5, `${calls} requests to find step ${bad + 1}`);
        assert.deepEqual(await stepErrors(), floors.map((_, i) => (i === bad ? direct.json.error : "")), `step ${bad + 1}`);
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), bad);
        for (let at = 0; at < bad; at += 1) {
          const floor = floors[at];
          assert.equal(await badge(at), `${docs.filter((d) => floor === null || Number(d.price) > floor).length} rows`, `step ${at + 1} before step ${bad + 1}`);
        }
        assert.equal(await card(bad - 1).locator("tbody tr").first().isVisible(), true, "the step before the failing one is open");
        for (let at = bad + 1; at < floors.length; at += 1) assert.match(await card(at).innerText(), new RegExp(`Not run: step ${bad + 1} failed`));
        assert.deepEqual(await page.locator("#lab-agg-flow li").evaluateAll((all) => all.map((n) => n.dataset.state)), floors.map((_, i) => (i < bad ? "ok" : i === bad ? "failed" : "skipped")));
        assert.equal(await sectionError().isVisible(), false);
        await field(bad, "expression").fill(`@price > ${floors[bad]}`);
      }
      await shot("error-last");
      await go();
      assert.deepEqual(await stepErrors(), floors.map(() => ""));
    });

    await step("the first step fails, a pipeline of one step fails, and with two bad steps the first is named", async () => {
      await clear();
      await add("filter", { expression: "@price >" });
      await go();
      assert.match((await stepErrors())[0], /^InvalidArgument: /);
      assert.equal(await sectionError().isVisible(), false);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      await add("sort_by", { field: "price" });
      await add("sort_by", { field: "nope" });
      const alone = await server("POST", "/api/lab/aggregate", { index: "docs", query: "*", trace: true, steps: [{ filter: "@price >" }] });
      await go();
      assert.deepEqual(await stepErrors(), [alone.json.error, "", ""]);
      assert.match(await card(1).innerText(), /Not run: step 1 failed/);
    });

    await step("a bad query alone blames no step, for one step and for many", async () => {
      await clear();
      await page.fill("#lab-agg-query", "@title:(");
      const direct = await server("POST", "/api/lab/search", { index: "docs", query: "@title:(" });
      assert.equal(direct.status, 400);
      await add("load", { name: "price" });
      for (let more = 0; more < 4; more += 1) {
        await go();
        assert.match(await sectionError().innerText(), /^InvalidArgument: /);
        assert.ok((await stepErrors()).every((text) => text === ""));
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
        await add("filter", { expression: "@price > 1" });
      }
      // Fixed, the box goes away.
      await page.fill("#lab-agg-query", "*");
      await go();
      assert.equal(await sectionError().isVisible(), false);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 5);
    });

    await step("a server that fails for another reason blames no step and keeps the steps", async () => {
      await clear();
      await add("load", { name: "price" });
      await add("filter", { expression: "@price > 1" });
      await mock((route) => answer(route, { error: "Unavailable: no master" }, 503));
      assert.equal(await go(), 1, "no search for a step to blame");
      assert.equal(await sectionError().innerText(), "Unavailable: no master");
      assert.deepEqual(await stepErrors(), ["", ""]);
      await unmock();
      await mock((route) => route.abort());
      await go();
      assert.notEqual(await sectionError().innerText(), "");
      assert.equal(await cards(), 2);
      await unmock();
      await go();
      assert.equal(await sectionError().isVisible(), false);
    });

    await step("a document that lacks a field: the error is on the apply or filter that reads it, not on the step that is refused; several are all named", async () => {
      const made = await server("POST", "/api/lab/indexes", { name: "gaps", prefixes: ["gaps:"], fields: [{ name: "price", type: "numeric", sortable: true }, { name: "stock", type: "numeric", sortable: true }] });
      assert.equal(made.status, 201);
      for (let n = 1; n <= 5; n += 1) await hashSet(grpc, `gaps:${n}`, n === 3 ? { price: "30" } : { price: String(n * 10), stock: String(n) });
      await open("gaps");
      const sort = ["sort_by", { field: "price" }];
      const guarded = ["filter", { expression: "!exists(@stock) || @stock > 1" }];
      // The steps after the load step, the step to blame, and the rows of the steps before it. When several
      // steps read the field, in place of the one step: all of them, as the page names them.
      const cases = [
        [[["apply", { expression: "@stock * 2", alias: "double" }], sort], 2, ["5 rows"]],
        [[["filter", { expression: "@stock > 1" }], ["group_by", {}]], 2, ["5 rows"]],
        [[["filter", { expression: "@stock > 1" }], ["apply", { expression: "@price * 2" }], ["limit", { count: "9" }], ["group_by", {}]], 2, ["5 rows"]],
        [[["apply", { expression: "@price * 2" }], ["filter", { expression: "@price > 1 && @stock > 0" }], sort], 3, ["5 rows", "5 rows"]],
        // A step after the refused one also reads the field, but is not to blame.
        [[["apply", { expression: "@stock * 2" }], sort, ["filter", { expression: "@stock > 1" }]], 2, ["5 rows"]],
        // Several steps read the field: a guard on one of them does not take it off the list. The sort before
        // them puts the document without it third. Were it first, no row would be left after the first of the
        // steps, and that one would be the refused step.
        [[sort, ["apply", { expression: "@stock * 2" }], ["filter", { expression: "@stock > 1" }], ["group_by", {}]], [3, 4], ["5 rows", "5 rows"]],
        [[sort, guarded, ["apply", { expression: "@stock * 2" }], ["group_by", {}]], [3, 4], ["5 rows", "5 rows"]],
        [[sort, ["apply", { expression: "@stock * 2" }], guarded, ["apply", { expression: "@price * 2" }], ["filter", { expression: "@stock > 1" }], ["group_by", {}]], [3, 4, 6], ["5 rows", "5 rows"]],
        // A name in a quoted text is not read.
        [[["apply", { expression: "\"@stock\"", alias: "text" }], ["apply", { expression: "@stock * 2" }], sort], 3, ["5 rows", "5 rows"]],
      ];
      const blames = async ([steps, blame, rows]) => {
        const what = JSON.stringify(steps);
        const readers = Array.isArray(blame) ? blame : [];
        const blamed = readers.length ? readers[0] : blame;
        await clear();
        await add("load", { name: "stock" });
        for (const [kind, values] of steps) await add(kind, values);
        const body = await json();
        const direct = await server("POST", "/api/lab/aggregate", body);
        assert.equal(direct.status, 400, what);
        assert.match(direct.json.error, /Could not find the value for a parameter name.* for stock$/);
        const calls = await go();
        // The whole pipeline and its halving, nothing else: every request is a traced start of the pipeline.
        const asked = sent.slice(-calls);
        for (const one of asked) assert.deepEqual(one, { ...body, steps: body.steps.slice(0, one.steps.length) }, what);
        assert.equal(new Set(asked.map((one) => one.steps.length)).size, calls, `${what}: no request twice`);
        assert.ok(calls <= 1 + Math.ceil(Math.log2(body.steps.length)), `${what}: ${calls} requests`);
        assert.deepEqual(await stepErrors(), Array.from({ length: steps.length + 1 }, (_, at) => (at === blamed - 1 ? direct.json.error : "")), what);
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), blamed - 1, `${what}: the rows that are too few are not shown`);
        assert.deepEqual(await Promise.all(rows.map((_, at) => badge(at))), rows, what);
        assert.equal(rows.length, blamed - 1, what);
        const said = await page.locator("#lab-agg-said").innerText();
        const states = await page.locator("#lab-agg-flow li").evaluateAll((all) => all.map((n) => n.dataset.state));
        const later = Array.from({ length: steps.length + 1 - blamed }, (_, i) => blamed + i);
        if (readers.length) {
          const sentence = `Steps ${readers.slice(0, -1).join(", ")} and ${readers[readers.length - 1]} read stock. One of them met a document without it. Guard it with exists(@stock).`;
          assert.deepEqual(await page.locator("#lab-agg-steps [data-step-readers]").allInnerTexts(), [sentence], what);
          assert.equal(await card(blamed - 1).locator("[data-step-readers]").innerText(), sentence, what);
          assert.equal(said, `${sentence} The server's message is on the card of step ${blamed}.`, what);
          for (const at of later) assert.match(await card(at).innerText(), new RegExp(`Rows not shown: see the message on step ${blamed}\\.`), what);
          assert.deepEqual(states, body.steps.map((_, at) => (at < blamed - 1 ? "ok" : readers.includes(at + 1) ? "unsure" : "skipped")), what);
          assert.doesNotMatch(await page.locator("#lab-section-aggregate").innerText(), /step \d+( \(\w+\))? failed/i, what);
        } else {
          assert.equal(await page.locator("#lab-agg-steps [data-step-readers]").count(), 0, what);
          for (const at of later) assert.match(await card(at).innerText(), new RegExp(`Not run: step ${blamed} failed`), what);
          assert.match(said, new RegExp(`^Step ${blamed} \\((Apply|Filter)\\) failed`));
          assert.deepEqual(states, body.steps.map((_, at) => (at < blamed - 1 ? "ok" : at === blamed - 1 ? "failed" : "skipped")), what);
        }
        assert.equal(await sectionError().isVisible(), false);
      };
      for (const one of cases) await blames(one);
      await shot("missing-field");
      await blames([[sort, ["apply", { expression: "@stock * 2" }], ["limit", { count: "50" }], ["filter", { expression: "exists(@stock) && @stock > 1" }], ["group_by", {}]], [3, 5], ["5 rows", "5 rows"]]);
      await shot("missing-field-several");

      // Eight documents, two without the field. The engine reads them in an order of its own, so the cases
      // that depend on it are made from the order seen: `first` and `second` are the places of the two.
      const holes = await server("POST", "/api/lab/indexes", { name: "holes", prefixes: ["holes:"], fields: [{ name: "price", type: "numeric", sortable: true }, { name: "stock", type: "numeric", sortable: true }] });
      assert.equal(holes.status, 201);
      for (let n = 1; n <= 8; n += 1) await hashSet(grpc, `holes:${n}`, n === 3 || n === 6 ? { price: String(n * 10) } : { price: String(n * 10), stock: String(n) });
      await open("holes");
      const read = await server("POST", "/api/lab/aggregate", { index: "holes", query: "*", steps: [{ load: { fields: [{ name: "price" }, { name: "stock" }] } }] });
      assert.equal(read.status, 200);
      const order = read.json.rows.map((row) => Object.fromEntries(row.map((f) => [f.name, f.value])));
      assert.equal(order.length, 8);
      const [first, second] = order.flatMap((doc, at) => (doc.stock === undefined ? [at] : []));
      // Passes the first document without the field unread, so it ends the rows at the second.
      const passes = ["filter", { expression: `@price == ${order[first].price} || @stock > 0` }];
      const full = ["limit", { count: String(second) }];
      const triple = ["apply", { expression: "@stock * 3", alias: "triple" }];
      const safe = ["apply", { expression: "case(exists(@stock), @stock * 3, 0)", alias: "triple" }];
      const double = ["apply", { expression: "@stock * 2", alias: "double" }];
      const none = ["filter", { expression: "@double > 100" }];
      const holed = [
        // No row is left before the sort: the refusal is still the sort's.
        [[double, none, sort], 2, ["8 rows"]],
        // Which of the two ends the rows depends on how the engine pages them: the page can be full before the
        // filter meets the gap, unless a later limit sets its count or there is a sort. Both are named.
        [[passes, full, triple, ["group_by", {}]], [2, 4], ["8 rows"]],
        [[passes, full, safe, ["limit", { count: "50" }], ["group_by", {}]], [2, 4], ["8 rows"]],
        [[passes, full, safe, sort], [2, 4], ["8 rows"]],
      ];
      for (const one of holed) await blames(one);
      await open("gaps");
    });

    await step("the guards that the apply and filter editors name keep the rows after a document that lacks a field", async () => {
      await clear();
      await add("load", { name: "stock" });
      const filter = await add("filter", { expression: "exists(@stock) && @stock > 1" });
      await add("sort_by", { field: "price" });
      const hint = (at) => card(at).locator("[data-missing-hint]").innerText();
      assert.match(await hint(filter), /rows stop at the first document that lacks a field.*exists\(@price\) && @price > 100/);
      await go();
      assert.deepEqual((await table(2)).map((r) => r.stock), ["2", "4", "5"]);
      await clear();
      await add("load", { name: "stock" });
      const apply = await add("apply", { expression: "case(exists(@stock), @stock * 2, 0)", alias: "double" });
      await add("sort_by", { field: "price" });
      assert.match(await hint(apply), /rows stop at the first document that lacks a field.*case\(exists\(@price\), @price \* 2, 0\).*filter step with exists\(@price\) before/);
      await go();
      assert.deepEqual((await table(2)).map((r) => r.double), ["2", "4", "0", "8", "10"]);
      // The other way: a filter step before it.
      await field(apply, "expression").fill("@stock * 2");
      const before = await add("filter", { expression: "exists(@stock)" });
      for (let at = before; at > 1; at -= 1) await card(at).locator("[data-step-up]").click();
      assert.deepEqual(await kinds(), ["load", "filter", "apply", "sort_by"]);
      await go();
      assert.deepEqual((await table(3)).map((r) => r.double), ["2", "4", "8", "10"]);
    });

    await step("a missing field shows a warning", async () => {
      const warning = "Could not find the value for a parameter name, consider using exists() if applicable for stock";
      const shown = page.locator("#lab-agg-warnings");
      const run = async (query, steps) => {
        await clear();
        await page.fill("#lab-agg-query", query);
        await add("load", { name: "stock" });
        for (const [kind, values] of steps) await add(kind, values);
        await go();
        assert.deepEqual((await stepErrors()).filter(Boolean), [], JSON.stringify(steps));
        assert.equal(await sectionError().isVisible(), false);
      };
      const sort = ["sort_by", { field: "price" }];
      const double = ["apply", { expression: "@stock * 2", alias: "double" }];
      // With rows, and without: a filter that keeps none, a limit past the last row, the reading step itself.
      for (const [query, steps, rows] of [
        ["*", [sort, double], "2 rows"],
        ["*", [double, ["filter", { expression: "@double > 100" }]], "0 rows"],
        ["*", [["filter", { expression: "@stock > 0" }], ["limit", { offset: "50", count: "5" }]], "0 rows"],
        ["@price:[30 30]", [sort, double], "0 rows"],
      ]) {
        await run(query, steps);
        assert.equal(await badge(2), rows, JSON.stringify(steps));
        const text = await shown.innerText();
        assert.ok(text.includes(warning), text);
        assert.ok(text.includes("exists(@stock)"), text);
      }
      await shot("warning");
      await run("*", [sort, ["filter", { expression: "exists(@stock) && @stock > 1" }]]);
      assert.equal(await shown.isVisible(), false);
    });

    await step("a missing field that no step before names stays on the sort; a server lost during the search blames no step", async () => {
      const lacks = (name) => ({ error: `InvalidArgument: Could not find the value for a parameter name, consider using exists() if applicable for ${name}` });
      await clear();
      await add("load", { name: "stock" });
      await add("filter", { expression: "exists(@stock)" });
      await add("filter", { expression: "exists(@stock)" });
      await add("sort_by", { field: "price" });
      let wanted = lacks("price");
      let lost = false;
      await mock((route) => {
        const { steps } = route.request().postDataJSON();
        if (lost && steps.length < 4) return answer(route, { error: "Unavailable: no master" }, 503);
        return steps.length === 4 ? answer(route, wanted, 400) : route.continue();
      });
      await go();
      assert.deepEqual(await stepErrors(), ["", "", "", wanted.error]);
      assert.equal(await badge(2), "4 rows");
      [wanted, lost] = [lacks("stock"), true];
      await go();
      assert.equal(await sectionError().innerText(), "Unavailable: no master");
      assert.deepEqual(await stepErrors(), ["", "", "", ""]);
      // A step that reads the field before a group step is in another part of the pipeline: not to blame.
      lost = false;
      await card(2).locator("[data-step-remove]").click();
      await add("group_by");
      await card(3).locator("[data-step-up]").click();
      assert.deepEqual(await kinds(), ["load", "filter", "group_by", "sort_by"]);
      await go();
      assert.deepEqual(await stepErrors(), ["", "", "", wanted.error]);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 3);
      await unmock();
      await open("docs");
    });

    await step("two calculations with one name: the error is on their group step, also when the name holds the words of another error", async () => {
      // A name of the owner's is not read as the server's "already exists": both are a 400.
      for (const [name, status] of [["twice", 400], ["already exists", 400]]) {
        await clear();
        await add("load", { name: "price" });
        const group = await add("group_by", { alias: name });
        await card(group).locator("[data-add-row]").click();
        await card(group).locator('[data-reducer] [data-f="alias"]').last().fill(name);
        await add("limit", { count: "5" });
        await add("filter", { expression: "1 == 1" });
        const direct = await server("POST", "/api/lab/aggregate", await json());
        assert.equal(direct.status, status, name);
        await go();
        assert.deepEqual(await stepErrors(), ["", direct.json.error, "", ""], name);
        assert.equal(await badge(0), "200 rows");
        assert.equal(await sectionError().isVisible(), false);
      }
    });

    await step("the failing step is removed during the run: the server's text is in the section's box", async () => {
      await clear();
      await add("load", { name: "price" });
      await add("filter", { expression: "@price >" });
      await add("limit", { count: "5" });
      const direct = await server("POST", "/api/lab/aggregate", await json());
      await mock(async (route) => { await pause(300); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await busy();
      await card(1).locator("[data-step-remove]").click();
      await idle();
      await unmock();
      assert.equal(await sectionError().innerText(), direct.json.error);
      assert.match(await page.locator("#lab-agg-said").innerText(), /^Step 2 \(Filter\) failed; you removed it/);
      assert.deepEqual(await stepErrors(), ["", ""]);
      assert.equal(await badge(0), "200 rows");
      await go();
      assert.equal(await sectionError().isVisible(), false);
      assert.equal(await badge(1), "5 rows");
    });

    await step("the first of several readers is removed during the run: the status line still names them all", async () => {
      await open("gaps");
      await clear();
      await add("load", { name: "stock" });
      await add("sort_by", { field: "price" });
      await add("apply", { expression: "@stock * 2" });
      await add("filter", { expression: "@stock > 1" });
      await add("group_by");
      const direct = await server("POST", "/api/lab/aggregate", await json());
      await mock(async (route) => { await pause(300); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await busy();
      await card(2).locator("[data-step-remove]").click();
      await idle();
      await unmock();
      assert.equal(await sectionError().innerText(), direct.json.error);
      assert.equal(await page.locator("#lab-agg-said").innerText(), "Steps 3 and 4 read stock. One of them met a document without it. Guard it with exists(@stock). You removed step 3 during the run. The server's message is in the red box above.");
      assert.deepEqual(await stepErrors(), ["", "", "", ""]);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 2);
      await open("docs");
    });

    // ------------------------------------------------------------ late answers
    await step("pressing Run twice, or Enter in a box while running, sends one request", async () => {
      await clear();
      await add("load", { name: "price" });
      await mock(async (route) => { await pause(400); await route.continue(); });
      const before = sent.length;
      await page.locator("#lab-agg-go").click();
      await page.locator("#lab-agg-go").click();
      await page.locator("#lab-agg-query").press("Enter");
      await idle();
      assert.equal(sent.length - before, 1);
      await unmock();
    });

    await step("editing during a run: the answer is shown as old, and the form keeps the edit", async () => {
      await clear();
      await add("load", { name: "price" });
      await add("filter", { expression: "@price > 100" });
      await mock(async (route) => { await pause(400); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await busy();
      await field(1, "expression").fill("@price > 200");
      await idle();
      assert.equal(await field(1, "expression").inputValue(), "@price > 200");
      assert.equal(await badge(1), `${docs.filter((d) => Number(d.price) > 100).length} rows`);
      assert.equal(await stale(), true);
      assert.deepEqual((await json()).steps[1], { filter: "@price > 200" });
      // A step taken away during a run: its rows are not drawn on another card.
      await page.locator("#lab-agg-go").click();
      await busy();
      await card(0).locator("[data-step-remove]").click();
      await idle();
      assert.equal(await cards(), 1);
      assert.equal(await badge(0), `${docs.filter((d) => Number(d.price) > 200).length} rows`);
      assert.equal(await stale(), true);
      await unmock();
      await go();
      assert.equal(await stale(), false);
    });

    await step("a late answer never overwrites a newer run or shows after the index changed", async () => {
      await clear();
      await add("load", { name: "price" });
      // The first run is slow; an example replaces the pipeline and its run is fast.
      let calls = 0;
      await mock(async (route) => { calls += 1; if (calls === 1) await pause(900); await route.continue().catch(() => {}); });
      await page.locator("#lab-agg-go").click();
      await busy();
      await example("stars");
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => labAgg.steps.length === 4);
      assert.equal(await page.locator("#lab-agg-go").innerText(), "Run pipeline", "not stuck on Running");
      await go();
      const shown = await page.locator("#lab-agg-steps").innerText();
      await pause(1100);
      assert.equal(await page.locator("#lab-agg-steps").innerText(), shown);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 4);
      assert.equal(await stale(), false);
      await unmock();
      // A late good answer and a late failure of the old index.
      for (const status of [200, 400, 503]) {
        await open("docs");
        await mock(async (route) => {
          if (route.request().postDataJSON().index === "docs") { await pause(500); await (status === 200 ? route.continue() : answer(route, { error: "InvalidArgument: late failure" }, status)); } else await route.continue();
        });
        await page.locator("#lab-agg-go").click();
        await busy();
        await open("many");
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
        await go();
        const before = sent.length;
        const now = await page.locator("#lab-section-aggregate").innerText();
        await pause(800);
        assert.equal(await page.locator("#lab-section-aggregate").innerText(), now, `late ${status}`);
        assert.equal(sent.length, before, "a dropped failure is not looked into");
        await unmock();
      }
      await open("docs");
    });

    await step("changing the index while the failing step is being looked for stops the search and shows nothing", async () => {
      await clear();
      await add("load", { name: "price" });
      for (let i = 0; i < 6; i += 1) await add("filter", { expression: "@price > 1" });
      await add("filter", { expression: "@price >" });
      let calls = 0;
      await mock(async (route) => { calls += 1; if (calls > 1) await pause(400); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await page.waitForFunction(() => labAgg.busy);
      while (calls < 2) await pause(10);
      await open("many");
      await pause(1200);
      assert.equal(calls, 2, "no more pipelines after the change");
      assert.ok((await stepErrors()).every((text) => text === ""));
      assert.equal(await sectionError().isVisible(), false);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      await unmock();
      await open("docs");
    });

    // ------------------------------------------------------------ the limits
    await step("twelve steps run; a thirteenth cannot be added until one is removed", async () => {
      await clear();
      await add("load", { name: "price" });
      for (let i = 1; i < 12; i += 1) {
        assert.equal(await page.locator("#lab-agg-full").isVisible(), false);
        await add("filter", { expression: `@price > ${i}` });
      }
      assert.equal(await cards(), 12);
      assert.equal(await page.locator("#lab-agg-full").isVisible(), true);
      assert.equal(await page.locator("#lab-agg-add button:enabled").count(), 0);
      assert.equal(await go(), 1);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 12);
      assert.equal(await badge(11), `${docs.filter((d) => Number(d.price) > 11).length} rows`);
      // The last of twelve fails.
      await field(11, "expression").fill("@price >");
      await go();
      assert.deepEqual((await stepErrors()).map((text) => text !== ""), Array.from({ length: 12 }, (_, i) => i === 11));
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 11);
      await card(5).locator("[data-step-remove]").click();
      assert.equal(await page.locator("#lab-agg-full").isVisible(), false);
      assert.equal(await page.locator("#lab-agg-add button:disabled").count(), 0);
    });

    await step("more than 1000 rows: the page says that there are more, and shows the 1000 it read in portions", async () => {
      await open("many");
      const many = await documents("many");
      assert.equal(many.length, 1300);
      await clear();
      await add("load", { name: "price" });
      const group = await add("group_by");
      await tick(group, "price");
      await go();
      const prices = groups(many, (d) => Number(d.price));
      assert.ok(prices.size > 1000, String(prices.size));
      const count = (n) => n.toLocaleString("en-US");
      assert.equal(await badge(0), "more than 1,000 rows");
      assert.equal(await badge(1), "more than 1,000 rows");
      await openRows(0);
      assert.match(await card(0).locator("[data-rows-note]").innerText(), /^More rows not shown; the page reads at most 1,000/);
      assert.equal(await card(1).locator("[data-rows-note]").innerText(), `${count(prices.size - 10)} more not shown`);
      assert.match(await card(1).locator("[data-rows-total]").innerText(), new RegExp(`counts ${count(prices.size)} groups`));
      // The last press takes the button away and the focus goes to the table.
      await card(1).locator("[data-rows-more]").focus();
      for (let press = 0; press < 20; press += 1) await page.keyboard.press("Enter");
      const rows = await table(1);
      assert.equal(rows.length, 1000);
      assert.equal((await focus()).what, "Rows after this step");
      assert.equal(await card(1).locator("[data-rows-more]").isVisible(), false);
      assert.match(await card(1).locator("[data-rows-note]").innerText(), new RegExp(`^${count(prices.size - 1000)} more not shown; the page reads at most 1,000`));
      for (const row of rows) assert.equal(Number(row.count), prices.get(Number(row.price)).length, row.price);
      await shot("many-rows");
      await open("docs");
    });

    await step("a sort without a number keeps 10 rows and says so; a later limit decides, and the notes name it", async () => {
      await clear();
      await add("load", { name: "price" });
      const sort = await add("sort_by", { field: "price" });
      const note = () => card(sort).locator("[data-sort-note]").innerText();
      const shownPrices = async (at) => { await showAll(at); return (await table(at)).map((r) => Number(r.price)); };
      assert.match(await note(), /only the first 10 rows/);
      await go();
      assert.deepEqual(await shownPrices(1), cheapest.slice(0, 10));
      // 0 is the same as no number.
      await field(sort, "max").fill("0");
      assert.match(await note(), /only the first 10 rows/);
      await go();
      assert.deepEqual(await shownPrices(1), cheapest.slice(0, 10));
      await field(sort, "max").fill("25");
      assert.match(await note(), /^Keeps the first 25 rows/);
      await go();
      assert.deepEqual(await shownPrices(1), cheapest.slice(0, 25));
      await field(sort, "max").fill("");
      // A limit after it: 30 rows from the 6th on, not a slice of the ten.
      const limit = await add("limit", { offset: "5", count: "30" });
      assert.match(await note(), /limit in step 3 decides/);
      assert.equal(await card(limit).locator("[data-limit-note]").isVisible(), false);
      await go();
      assert.deepEqual(await shownPrices(2), cheapest.slice(5, 35));
      assert.equal(await badge(1), "10 rows");
      await openRows(1);
      assert.match(await card(1).locator("[data-rows]").innerText(), /as if the pipeline ended here[\s\S]*limit in step 3/i);
      assert.doesNotMatch(await card(2).locator("[data-rows]").innerText(), /as if the pipeline ended here/i);
      await shot("sort-limit");
      // The limit first: still sorted first, then cut.
      await card(2).locator("[data-step-up]").click();
      assert.deepEqual(await kinds(), ["load", "limit", "sort_by"]);
      assert.match(await card(2).locator("[data-sort-note]").innerText(), /limit in step 2 decides/);
      await go();
      assert.deepEqual(await shownPrices(2), cheapest.slice(5, 35));
      // A sort with a number after the limit wins, and the limit says so.
      await field(2, "max").fill("12");
      assert.match(await card(1).locator("[data-limit-note]").innerText(), /Step 3 sets how many rows stay instead/);
      await go();
      assert.deepEqual(await shownPrices(2), cheapest.slice(0, 12));
    });

    await step("the note of a sort step does not promise a number of rows that Run refuses", async () => {
      for (const max of ["2.5", "1e3", "-1"]) {
        await clear();
        await add("load", { name: "price" });
        await add("sort_by", { field: "price", max });
        assert.doesNotMatch(await card(1).locator("[data-sort-note]").innerText(), /^Keeps the first/, `the most rows to keep is ${max}`);
        assert.equal(await go(), 0, max);
      }
    });

    await step("a limit after a filter after a sort: the rows are cut first, and the card says so", async () => {
      await clear();
      await add("load", { name: "price" });
      await add("sort_by", { field: "price" });
      await add("filter", { expression: "@price > 200" });
      const note = (at) => card(at).locator("[data-limit-note]");
      await add("limit", { count: "5" });
      const matching = cheapest.filter((p) => p > 200);
      assert.ok(cheapest[4] <= 200 && matching.length > 5, "documents match, but not among the first five");
      assert.match(await note(3).innerText(), /cut to this number in step 2, before the filter in step 3\. .*none.*move the filter above step 2/i);
      await go();
      assert.equal(await badge(3), "0 rows");
      assert.equal(await note(3).isVisible(), true);
      await shot("cut-before-filter");
      // What the note advises: with the filter first the five cheapest matches are there.
      await card(2).locator("[data-step-up]").click();
      assert.deepEqual(await kinds(), ["load", "filter", "sort_by", "limit"]);
      assert.equal(await note(3).isVisible(), false);
      await go();
      assert.deepEqual((await table(3)).map((r) => Number(r.price)), matching.slice(0, 5));
      // A limit cuts early for a later limit, and for a later sort with a number, in the same way.
      await clear();
      await add("load", { name: "price" });
      await add("limit", { count: "100" });
      await add("filter", { expression: "@price > 200" });
      await add("filter", { expression: "@price > 210" });
      const later = await add("limit", { count: "5" });
      assert.match(await note(later).innerText(), /in step 2, before the filters in steps 3 and 4\./);
      await card(later).locator("[data-step-remove]").click();
      const sort = await add("sort_by", { field: "price", max: "5" });
      assert.match(await card(sort).locator("[data-sort-note]").innerText(), /in step 2, before the filters in steps 3 and 4\./);
      await go();
      assert.equal(await badge(sort), "0 rows");
      // A group step in between starts anew.
      await add("group_by");
      const last = await add("limit", { count: "5" });
      assert.equal(await note(last).isVisible(), false);
    });

    await step("sort and limit steps on both sides of a group step do not share their count", async () => {
      await clear();
      await add("load", { name: "price" });
      await add("sort_by", { field: "price" });
      const group = await add("group_by");
      await tick(group, "price");
      await add("limit", { count: "4" });
      assert.match(await card(1).locator("[data-sort-note]").innerText(), /only the first 10 rows/);
      assert.equal(await card(3).locator("[data-limit-note]").isVisible(), false);
      await go();
      assert.equal(await badge(1), "10 rows");
      assert.equal(await badge(2), `${new Set(cheapest.slice(0, 10)).size} rows`);
      assert.equal(await badge(3), "4 rows");
      await openRows(1);
      assert.doesNotMatch(await card(1).innerText(), /as if the pipeline ended here/i);
    });

    await step("a limit of 0, an offset past the end and a filter that matches nothing show no rows, without an error", async () => {
      for (const [kind, values] of [["limit", { count: "0" }], ["limit", { offset: "1000", count: "5" }], ["filter", { expression: "@price > 100000" }]]) {
        await clear();
        await add("load", { name: "price" });
        await add(kind, values);
        await add("group_by");
        await go();
        assert.equal(await badge(1), "0 rows", kind);
        await openRows(1);
        assert.match(await card(1).innerText(), /No rows are left after this step/);
        assert.equal(await badge(2), "0 rows");
        assert.deepEqual(await stepErrors(), ["", "", ""]);
      }
    });

    await step("rows without any field: the first step does not send the owner to an earlier step", async () => {
      await clear();
      await add("load", { name: "nosuch" });
      await go();
      assert.equal(await badge(0), "200 rows");
      assert.doesNotMatch(await card(0).locator("[data-rows]").innerText(), /in an earlier step/);
    });

    await step("rows without any field: the text fits the step that should have given one", async () => {
      const cases = [
        [["load", { name: "nosuch" }], ["limit", { count: "2" }], /none of the fields this step loads/, /none of the fields step 1 loads/],
        [["filter", { expression: "1 == 1" }], ["limit", { count: "1" }], /no fields yet.*add a load step/, /^This row has no fields yet.*add a load step/],
        [["group_by", {}], ["limit", { count: "2" }], /nothing is ticked.*nothing is calculated/, /the group in step 1 has nothing ticked/],
      ];
      for (const [first, second, ...texts] of cases) {
        await clear();
        await add(...first);
        if (first[0] === "group_by") await card(0).locator(".x").click(); // the COUNT it starts with
        await add(...second);
        await go();
        assert.deepEqual(await stepErrors(), ["", ""]);
        for (const at of [0, 1]) {
          await openRows(at);
          assert.match(await card(at).locator(".sl-ag-none").innerText(), texts[at], `${first[0]}, card ${at + 1}`);
        }
      }
    });

    // ------------------------------------------------------------ keyboard
    await step("moving and removing by keyboard keeps the focus where the owner works", async () => {
      await clear();
      await add("load", { name: "price" });
      assert.deepEqual(await focus(), { at: 0, what: "name" }, "the first box of a new step has the focus");
      await add("filter", { expression: "@price > 1" });
      await add("sort_by", { field: "price" });
      await add("limit", { count: "7" });
      await card(3).locator("[data-step-up]").focus();
      for (const at of [2, 1]) {
        await page.keyboard.press("Enter");
        assert.deepEqual(await focus(), { at, what: "stepUp" });
      }
      await page.keyboard.press("Space");
      assert.deepEqual(await focus(), { at: 0, what: "stepDown" }, "at the top the other button takes the focus");
      assert.deepEqual(await kinds(), ["limit", "load", "filter", "sort_by"]);
      for (const at of [1, 2]) {
        await page.keyboard.press("Enter");
        assert.deepEqual(await focus(), { at, what: "stepDown" });
      }
      await page.keyboard.press("Enter");
      assert.deepEqual(await focus(), { at: 3, what: "stepUp" });
      assert.equal(await field(3, "count").inputValue(), "7", "what was typed moves along");
      assert.match(await page.locator("#lab-agg-said").innerText(), /Limit is now step 4 of 4/);
      // Removing: the next card's button, at the end the one before, and at last the add buttons.
      await card(1).locator("[data-step-remove]").focus();
      await page.keyboard.press("Enter");
      assert.deepEqual(await focus(), { at: 1, what: "stepRemove" });
      await page.keyboard.press("Enter");
      await page.keyboard.press("Enter");
      assert.deepEqual(await kinds(), ["load"]);
      assert.deepEqual(await focus(), { at: 0, what: "stepRemove" });
      await page.keyboard.press("Enter");
      assert.deepEqual(await focus(), { at: -1, what: "addStep" });
      // Rows inside a step: adding goes to the new box, removing to the row that is left or the add button.
      await add("load");
      await card(0).locator("[data-add-row]").focus();
      await page.keyboard.press("Enter");
      assert.equal(await page.evaluate(() => [...document.querySelectorAll('#lab-agg-steps [data-f="name"]')].indexOf(document.activeElement)), 1);
      await card(0).locator(".x").nth(1).focus();
      await page.keyboard.press("Enter");
      assert.equal((await focus()).what, "Remove this field");
      await page.keyboard.press("Enter");
      assert.equal((await focus()).what, "addRow");
      assert.equal(await go(), 0, "a load step with no field at all");
      assert.deepEqual(await focus(), { at: 0, what: "all" });
      // A chip keeps the focus when it is ticked.
      const group = await add("group_by");
      await card(group).locator('[data-group="tags"]').focus();
      await page.keyboard.press("Space");
      assert.equal(await page.evaluate(() => document.activeElement.dataset.group), "tags");
      assert.equal(await card(group).locator('[data-group="tags"]').isChecked(), true);
    });

    await step("unticking a name that was not found by keyboard moves the focus to the next chip, then to the add button", async () => {
      await clear();
      await add("apply", { expression: "@price * 2", alias: "twice" });
      await add("apply", { expression: "@price * 3", alias: "thrice" });
      const group = await add("group_by");
      for (const name of ["twice", "thrice"]) await tick(group, name);
      for (let i = 0; i < 2; i += 1) await card(0).locator("[data-step-remove]").click();
      assert.equal(await card(0).locator(".sl-ag-lost").count(), 2);
      await card(0).locator('[data-group="twice"]').focus();
      await page.keyboard.press("Space");
      assert.equal(await page.evaluate(() => document.activeElement.dataset.group), "thrice");
      assert.equal(await card(0).locator('[data-group="thrice"]').isChecked(), true);
      await page.keyboard.press("Space");
      assert.equal(await card(0).locator(".sl-ag-lost").count(), 0);
      assert.equal(await page.evaluate(() => document.activeElement.dataset.addRow), "calculation");
      assert.deepEqual((await json()).steps[0].group_by.fields, []);
    });

    // ------------------------------------------------------------ examples
    await step("an example asks before it replaces an edited pipeline, and only then", async () => {
      await clear();
      const text = () => page.locator("#lab-agg-json").textContent();
      await example("tag-price");
      assert.equal(await dialogOpen(), false, "nothing to lose yet");
      await example("tag-lists");
      assert.equal(await dialogOpen(), false, "an untouched example is nothing to lose");
      await go();
      await example("tag-price");
      assert.equal(await dialogOpen(), false, "running an example does not change it");
      const edits = {
        "a typed box": () => field(1, "expression").fill("@price > 5"),
        "the query": () => page.fill("#lab-agg-query", "search"),
        "a ticked chip": () => tick(2, "price"),
        "a list choice": () => field(3, "order").selectOption("asc"),
        "an added step": () => add("limit", { count: "3" }),
        "a removed step": () => card(1).locator("[data-step-remove]").click(),
        "a moved step": () => card(0).locator("[data-step-down]").click(),
        "an added calculation": () => card(2).locator('[data-add-row="calculation"]').click(),
      };
      for (const [what, edit] of Object.entries(edits)) {
        await edit();
        const mine = await text();
        await example("stars");
        assert.equal(await dialogOpen(), true, what);
        await page.keyboard.press("Escape");
        await page.waitForFunction(() => !document.querySelector("#confirm").open);
        assert.equal(await text(), mine, `${what}: kept after Escape`);
        await example("tag-price");
        await page.locator("#confirm-ok").click();
        await page.waitForFunction((old) => document.querySelector("#lab-agg-json").textContent !== old, mine);
        assert.deepEqual(await kinds(), ["load", "filter", "group_by", "sort_by"], what);
        assert.equal(await page.locator("#lab-agg-query").inputValue(), "*");
      }
    });

    await step("an example asks before it replaces a typed query when there are no steps yet", async () => {
      const query = page.locator("#lab-agg-query");
      await clear();
      await query.fill("@price:[100 200]");
      await example("tag-price");
      assert.equal(await dialogOpen(), true);
      assert.match(await page.locator("#confirm").innerText(), /Replace your query\?[\s\S]*replaces the query you have now/);
      await page.keyboard.press("Escape");
      await page.waitForFunction(() => !document.querySelector("#confirm").open);
      assert.equal(await query.inputValue(), "@price:[100 200]", "kept after Escape");
      assert.equal(await cards(), 0);
      await example("tag-price");
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => labAgg.steps.length === 4);
      assert.equal(await query.inputValue(), "*");
      // A blank box is nothing to lose.
      await clear();
      await query.fill(" ");
      await example("tag-price");
      assert.equal(await dialogOpen(), false);
      assert.equal(await cards(), 4);
    });

    await step("the other two examples show the numbers worked out from the documents", async () => {
      await clear();
      await example("tag-lists");
      await go();
      const lists = groups(docs, (d) => d.tags);
      let rows = await table(1);
      assert.equal(rows.length, 5);
      assert.deepEqual(rows.map((r) => Number(r.documents)), [...lists.values()].map((g) => g.length).sort((a, b) => b - a).slice(0, 5));
      for (const row of rows) {
        assert.equal(Number(row.documents), lists.get(row.tags).length);
        near(row.top_price, Math.max(...lists.get(row.tags).map((d) => Number(d.price))), row.tags);
      }
      await example("stars");
      await go();
      const stars = groups(docs, (d) => Math.floor(Number(d.rating)));
      rows = await table(3);
      assert.deepEqual(rows.map((r) => Number(r.whole_rating)), [...stars.keys()].sort((a, b) => b - a));
      for (const row of rows) {
        const own = stars.get(Number(row.whole_rating));
        assert.equal(Number(row.documents), own.length);
        near(row.avg_price, own.reduce((sum, d) => sum + Number(d.price), 0) / own.length, row.whole_rating);
      }
    });

    // ------------------------------------------------------------ calculations
    await step("the count of different values that the engine works out exactly is not called an estimate", async () => {
      await clear();
      await add("group_by");
      const labels = await card(0).locator('[data-f="function"] option').allInnerTexts();
      assert.equal(labels.length, 12);
      assert.match(labels.find((text) => text.includes("COUNT_DISTINCTISH")), /exact/);
      assert.deepEqual(labels.filter((text) => /estimate|approx/i.test(text)), []);
    });

    await step("every calculation sends its arguments and shows the value worked out from the documents", async () => {
      const wanted = [
        ["COUNT", {}, []], ["SUM", { field: "price" }, ["@price"]], ["AVG", { field: "@price" }, ["@price"]],
        ["MIN", { field: "price" }, ["@price"]], ["MAX", { field: "price" }, ["@price"]], ["STDDEV", { field: "price" }, ["@price"]],
        ["COUNT_DISTINCT", { field: "rating" }, ["@rating"]], ["COUNT_DISTINCTISH", { field: "rating" }, ["@rating"]],
        ["TOLIST", { field: "rating" }, ["@rating"]],
        ["QUANTILE", { field: "price", quantile: "0.9" }, ["@price", "0.9"]], ["QUANTILE", { field: "price" }, ["@price", "0.5"]],
        ["FIRST_VALUE", { field: "title", by: "price" }, ["@title", "BY", "@price", "ASC"]],
        ["FIRST_VALUE", { field: "title", by: "price", "by-order": "DESC" }, ["@title", "BY", "@price", "DESC"]],
        ["FIRST_VALUE", { field: "tags" }, ["@tags"]],
        ["RANDOM_SAMPLE", { field: "price", size: "4" }, ["@price", "4"]],
      ];
      // With a load step the rows are read first; without one the partitions calculate.
      for (const loaded of [false, true]) {
        await clear();
        if (loaded) {
          await add("load");
          await field(0, "all").check();
        }
        const at = await add("group_by");
        await tick(at, "tags");
        await card(at).locator(".x").click(); // the COUNT it starts with
        for (const [fn, values] of wanted) {
          await card(at).locator("[data-add-row]").click();
          const row = card(at).locator("[data-reducer]").last();
          await row.locator('[data-f="function"]').selectOption(fn);
          for (const [name, value] of Object.entries(values)) {
            const box = row.locator(`[data-f="${name}"]`);
            if (name === "by-order") await box.selectOption(value); else await box.fill(value);
          }
        }
        const reducers = (await json()).steps[at].group_by.reducers;
        assert.deepEqual(reducers.map((r) => [r.function, r.args]), wanted.map(([fn, , args]) => [fn, args]));
        const names = reducers.map((r) => r.alias);
        assert.equal(new Set(names).size, names.length, `two calculations share a name: ${names}`);
        await go();
        assert.deepEqual((await stepErrors()).filter(Boolean), []);
        const stages = await page.evaluate(async (body) => (await api("POST", "/api/lab/aggregate", body)).stages, last());
        assert.equal(stages[at].rows.length, groups(docs, (d) => d.tags).size);
        await showAll(at);
        // Long lists are cut on the page: open them all.
        for (const button of await card(at).locator("tbody .sl-more").all()) if (/^show \d/.test(await button.innerText())) await button.click();
        const cells = await card(at).locator("tbody tr").evaluateAll((all) => all.map((tr) => [...tr.children].slice(1).map((td) => {
          const list = td.querySelector(".sl-chips");
          return list ? [...list.children].map((n) => n.textContent) : td.textContent;
        })));
        const own = groups(docs, (d) => d.tags);
        assert.equal(cells.length, own.size);
        for (const [tag, ...shown] of cells) {
          const group = own.get(tag);
          const prices = group.map((d) => Number(d.price)).sort((a, b) => a - b);
          const mean = prices.reduce((a, b) => a + b, 0) / prices.length;
          const ratings = new Set(group.map((d) => Number(d.rating)));
          const rank = (q) => prices[Math.max(1, Math.ceil(q * prices.length)) - 1];
          // Without a load step a sortable text field gives its lower-cased value (docs/DECISIONS.md).
          const titleOf = (price) => group.filter((d) => Number(d.price) === price).map((d) => (loaded ? d.title : d.title.toLowerCase()));
          const [n, sum, avg, min, max, dev, distinct, distinctish, list, q9, q5, cheap, dear, tags, sample] = shown;
          const what = `${tag}${loaded ? " (loaded)" : ""}`;
          assert.equal(Number(n), group.length, what);
          near(sum, mean * prices.length, `${what} sum`);
          near(avg, mean, `${what} avg`);
          near(min, prices[0], `${what} min`);
          near(max, prices[prices.length - 1], `${what} max`);
          near(dev, prices.length < 2 ? 0 : Math.sqrt(prices.reduce((s, p) => s + (p - mean) ** 2, 0) / (prices.length - 1)), `${what} stddev`);
          assert.equal(Number(distinct), ratings.size, `${what} distinct`);
          assert.equal(Number(distinctish), ratings.size, `${what} distinctish`);
          assert.deepEqual(list.map(Number).sort((a, b) => a - b), [...ratings].sort((a, b) => a - b), `${what} list`);
          near(q9, rank(0.9), `${what} 0.9 quantile`);
          near(q5, rank(0.5), `${what} median`);
          assert.ok(titleOf(prices[0]).includes(cheap), `${what} first by price: ${cheap}`);
          assert.ok(titleOf(prices[prices.length - 1]).includes(dear), `${what} first by price, highest: ${dear}`);
          assert.equal(tags, tag, `${what} first value with no order`);
          assert.equal(sample.length, Math.min(4, group.length), `${what} sample size`);
          assert.ok(sample.every((v) => prices.includes(Number(v))), `${what} sample: ${sample}`);
        }
      }
      await shot("calculations");
    });

    await step("a quantile above 1, a decimal sample size and one that is too large show the server's text on the group card", async () => {
      for (const values of [{ function: "QUANTILE", field: "price", quantile: "1.5" }, { function: "RANDOM_SAMPLE", field: "price", size: "2.5" }, { function: "RANDOM_SAMPLE", field: "price", size: "1001" }]) {
        await clear();
        await add("load", { name: "price" });
        await add("group_by", values);
        await go();
        const errors = await stepErrors();
        assert.equal(errors[0], "");
        assert.match(errors[1], /^InvalidArgument: /, JSON.stringify(values));
        assert.equal(await badge(0), "200 rows");
      }
    });

    await step("the group chips follow the steps before: only the results of a group are left after it, and a lost name says so", async () => {
      await clear();
      await add("apply", { expression: "floor(@rating)", alias: "stars" });
      const first = await add("group_by");
      const chips = (at) => card(at).locator("[data-group]").evaluateAll((all) => all.map((n) => n.dataset.group));
      assert.deepEqual(await chips(first), ["title", "description", "tags", "price", "rating", "stars"]);
      await tick(first, "stars");
      const second = await add("group_by");
      assert.deepEqual(await chips(second), ["stars", "count"]);
      await tick(second, "count");
      assert.equal((await json()).steps[second].group_by.fields[0], "count");
      await card(0).locator("[data-step-remove]").click();
      assert.match(await card(0).locator("label", { hasText: "stars" }).innerText(), /not found/);
      assert.equal(await card(0).locator('[data-group="stars"]').isChecked(), true);
      // Another index: the ticked name stays and is marked.
      await open("other");
      assert.deepEqual(await chips(0), ["<b>bold</b>", "ключ", "stars"]);
      await open("docs");
    });

    await step("a definition that cannot be read: the group editor says so, until Refresh reads it", async () => {
      await clear();
      const first = await add("group_by");
      const second = await add("group_by");
      const chips = (at) => card(at).locator('[data-f="fields"]');
      await page.route("**/api/lab/indexes/docs", (route) => answer(route, { error: "Unavailable: no master" }, 503));
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => labAgg.unread);
      assert.equal(await chips(first).innerText(), "The fields of the index could not be read. Press Refresh to try again.");
      assert.deepEqual(await chips(second).locator("[data-group]").evaluateAll((all) => all.map((n) => n.dataset.group)), ["count"]);
      assert.doesNotMatch(await chips(second).innerText(), /could not be read/, "a group step takes its fields from the one before");
      // A name of a step is there, and the text stays.
      await add("apply", { expression: "1 + 1", alias: "two" });
      for (const at of [2, 1]) await card(at).locator("[data-step-up]").click();
      assert.match(await chips(1).innerText(), /two[\s\S]*could not be read/);
      await page.unroute("**/api/lab/indexes/docs");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => labAgg.fields);
      assert.match(await chips(1).innerText(), /price/);
      assert.doesNotMatch(await chips(1).innerText(), /could not be read/);
    });

    // ------------------------------------------------------------ hostile and odd text
    await step("markup in values, field names, results' names and errors is shown as text", async () => {
      await clear();
      await add("load", { name: "description" });
      await add("apply", { expression: `"<b>x</b>"`, alias: EVIL });
      await add("apply", { expression: "@price * 2", alias: "ключ 😀 a\"b" });
      const group = await add("group_by", { function: "TOLIST", field: EVIL, alias: "<i>list</i>" });
      await tick(group, "description");
      await tick(group, EVIL);
      await page.fill("#lab-agg-query", "escaping");
      await go();
      const errors = await stepErrors();
      assert.deepEqual(errors, ["", "", "", ""], "the engine takes these names");
      await openRows(1);
      assert.deepEqual(await card(1).locator("thead th").evaluateAll((n) => n.map((h) => h.textContent)), ["#", "description", EVIL]);
      const [row] = await table(1);
      assert.match(row.description, /<b>bold<\/b> & <script>x<\/script>/);
      assert.equal(row[EVIL], "<b>x</b>");
      const [grouped] = await table(3);
      assert.equal(grouped["<i>list</i>"], "<b>x</b>");
      assert.equal(await page.locator("#lab-section-aggregate").evaluate((n) => n.querySelectorAll("img, i, b, script").length), 0);
      await open("other");
      assert.equal(await page.locator("#lab-section-aggregate").evaluate((n) => n.querySelectorAll("img, i, b, script").length), 0);
      await open("docs");
      // A server text with markup, on a card and in the section's box.
      await mock((route) => answer(route, { error: `InvalidArgument: ${EVIL}` }, route.request().postDataJSON().steps.length ? 400 : 200));
      await go();
      assert.equal((await stepErrors())[0], `InvalidArgument: ${EVIL}`);
      await unmock();
      await mock((route) => answer(route, { error: `Unavailable: ${EVIL}` }, 503));
      await go();
      assert.equal(await sectionError().innerText(), `Unavailable: ${EVIL}`);
      await unmock();
      assert.equal(await page.locator("#lab-section-aggregate").evaluate((n) => n.querySelectorAll("img, i, b, script").length), 0);
      assert.equal(await page.evaluate(() => window.__xss), undefined);
    });

    await step("missing values, empty texts, empty and long lists and long texts each have their own look", async () => {
      await clear();
      await add("load", { name: "price" });
      const items = Array.from({ length: 40 }, (_, i) => (i === 0 ? "" : `item ${i}`));
      await mock((route) => answer(route, { elapsed_ms: 1, stages: [{ step: 1, total: 4, truncated: false, rows: [
        [{ name: "a", value: null }, { name: "b", value: "" }, { name: "c", value: [] }],
        [{ name: "c", value: items }],
        [{ name: "a", value: "x".repeat(2000) }],
        [{ name: "a", value: "one" }, { name: "a", value: "two" }],
      ] }] }));
      await go();
      const cell = (row, name) => card(0).locator("tbody tr").nth(row).locator(`[data-field="${name}"]`);
      assert.deepEqual([await cell(0, "a").innerText(), await cell(0, "b").innerText(), await cell(0, "c").innerText(), await cell(1, "a").innerText()], ["none", "(empty)", "(empty list)", "–"]);
      assert.equal(await cell(1, "c").locator(".tag").count(), 12);
      await cell(1, "c").locator(".sl-more").click();
      assert.equal(await cell(1, "c").locator(".tag").count(), 40);
      await cell(1, "c").locator(".sl-more").click();
      assert.equal(await cell(1, "c").locator(".tag").count(), 12);
      assert.ok((await cell(2, "a").innerText()).length < 200);
      assert.equal(await cell(3, "a").innerText().then((t) => t.replace(/\s/g, "")), "onetwo", "a name given twice keeps both values");
      assert.equal((await overflowing(page)).scroll <= 0, true);
      await unmock();
    });

    // ------------------------------------------------------------ indexes
    await step("an index with no documents runs and shows no rows", async () => {
      await clear();
      await open("empty");
      await example("tag-price");
      await go();
      assert.deepEqual(await stepErrors(), ["", "", "", ""]);
      for (let at = 0; at < 4; at += 1) assert.equal(await badge(at), "0 rows");
      assert.match(await card(3).innerText(), /No rows are left after this step/);
      await open("docs");
    });

    await step("an index without a field an example can name offers none; the steps of another index stay", async () => {
      await clear();
      await example("tag-price");
      await open("other");
      assert.equal(await page.locator("[data-agg-example]").count(), 0);
      assert.equal(await page.locator("#lab-agg-examples").isVisible(), false);
      assert.equal(await cards(), 4);
      await open("docs");
      assert.equal(await page.locator("[data-agg-example]").count(), 4);
      assert.equal(await page.locator("#lab-agg-about").isVisible(), false);
      assert.equal(await cards(), 4, "the steps stay with another index");
    });

    await step("examples use the fields of the index", async () => {
      const shown = () => page.locator("#lab-section-aggregate").evaluate((n) => {
        const copy = n.cloneNode(true);
        copy.querySelectorAll("pre").forEach((p) => p.remove());
        return `${copy.textContent} ${[...copy.querySelectorAll("[placeholder]")].map((input) => input.placeholder).join(" ")}`;
      });
      const runs = async (index, count, foreign) => {
        await open(index);
        await clear();
        const ids = await page.locator("[data-agg-example]").evaluateAll((all) => all.map((n) => n.dataset.aggExample));
        assert.equal(ids.length, count, ids.join());
        for (const id of ids) {
          await example(id);
          assert.equal(await go(), 1, id);
          assert.equal(await sectionError().isVisible(), false, `${index}: ${id}`);
          assert.ok((await stepErrors()).every((text) => text === ""), `${index}: ${id}`);
          assert.notEqual(await badge((await cards()) - 1), "0 rows", id);
          assert.doesNotMatch(JSON.stringify(last()), foreign, id);
          await clear();
        }
      };
      const checks = async (index, count, foreign) => {
        await runs(index, count, foreign);
        // What the editors suggest runs too: the condition, the expression and the guards of the hints.
        const editors = {};
        for (const kind of ["load", "apply", "filter", "sort_by"]) { await add(kind); editors[kind] = (await cards()) - 1; }
        await page.locator('[data-add-step="group_by"]').click();
        assert.doesNotMatch(await shown(), /price|rating|title|tags/, index);
        const suggested = { filter: [], apply: [] };
        for (const kind of ["filter", "apply"]) {
          suggested[kind].push(await field(editors[kind], "expression").getAttribute("placeholder"));
          suggested[kind].push(await card(editors[kind]).locator("[data-missing-hint] code").first().innerText());
        }
        const name = await field(editors.load, "name").getAttribute("placeholder");
        await clear();
        for (const kind of ["filter", "apply"]) {
          for (const expression of suggested[kind]) {
            await add("load", { name });
            await add("filter", { expression: `exists(@${name})` });
            await add(kind, { expression });
            await go();
            assert.deepEqual(await stepErrors(), ["", "", ""], `${index}: ${expression}`);
            await clear();
          }
        }
      };
      const make = async (name, fields) => assert.equal((await server("POST", "/api/lab/indexes", { name, prefixes: [`${name}:`], fields })).status, 201);
      // Fields with the names the examples would give their results.
      const price = { name: "price", type: "numeric" };
      await make("tagged", [{ name: "documents", type: "tag" }, price]);
      await make("worded", [{ name: "documents", type: "text" }, price]);
      await make("averages", [{ name: "avg_price", type: "tag" }, { name: "top_price", type: "text" }, price]);
      await make("wholes", [{ name: "whole_price", type: "numeric" }, price]);
      await make("news", [{ name: "headline", type: "text" }]);
      // A hash field under another query name, a tag with its own separator, and a field that is not indexed.
      await make("shop", [{ name: "raw", type: "text", no_index: true, sortable: true }, { name: "c", alias: "colour", type: "tag", separator: ";" }, { name: "w", alias: "weight", type: "numeric" }]);
      for (const [key, fields] of Object.entries({
        "news:1": { headline: "a search engine" }, "news:2": { headline: "a search engine" }, "news:3": { other: "no headline" },
        "shop:1": { c: "red;blue", w: "2.5" }, "shop:2": { c: "red", w: "3" }, "shop:3": { c: "red" }, "shop:4": { w: "3.5" },
        "tagged:1": { documents: "a", price: "1" }, "worded:1": { documents: "a", price: "1" },
        "averages:1": { avg_price: "a", top_price: "a", price: "1" }, "wholes:1": { whole_price: "10", price: "2.5" },
      })) await hashSet(grpc, key, fields);
      await page.locator("#dataset-refresh").click();
      await checks("news", 1, /price|rating|title|tags/);
      await checks("shop", 3, /price|rating|title|tags|raw/);
      for (const [name, count] of [["tagged", 3], ["worded", 2], ["averages", 4], ["wholes", 1]]) await runs(name, count, /rating|title|tags/);
      await example("stars");
      await go();
      await showAll((await cards()) - 1);
      assert.deepEqual(await table((await cards()) - 1), [{ whole_price_2: "2", documents: "1", avg_whole_price: "10" }]);
      await clear();
      for (const name of ["news", "shop", "tagged", "worded", "averages", "wholes"]) await server("DELETE", `/api/lab/indexes/${name}?delete_documents=true`);
      await page.locator("#dataset-refresh").click();
      await open("docs");
    });

    await step("lists of fields use the query names", async () => {
      await clear();
      const made = await server("POST", "/api/lab/indexes", { name: "named", prefixes: ["named:"], fields: [
        { name: "h", alias: "heading", type: "text", sortable: true }, { name: "c", alias: "colour", type: "tag", sortable: true },
        { name: "w", alias: "weight", type: "numeric", sortable: true }, { name: "raw", type: "text", no_index: true, sortable: true }] });
      assert.equal(made.status, 201);
      await hashSet(grpc, "named:1", { h: "lamp", c: "red", w: "2", raw: "x" });
      await hashSet(grpc, "named:2", { h: "lamp", c: "red", w: "4", raw: "x" });
      await page.locator("#dataset-refresh").click();
      await open("named");
      const fields = ["heading", "colour", "weight"];
      const suggested = (at) => card(at).locator("datalist option").evaluateAll((all) => all.map((n) => n.value));
      for (const [name, value] of [["heading", "lamp"], ["colour", "red"], ["weight", "2"]]) {
        await add("load", { name });
        await add("group_by", { function: "SUM", field: "weight" });
        await add("sort_by", { field: name });
        assert.deepEqual(await suggested(0), fields);
        assert.deepEqual(await card(1).locator("[data-group]").evaluateAll((all) => all.map((n) => n.dataset.group)), fields);
        await tick(1, name);
        if (name === "weight") await field(1, "function").selectOption("COUNT");
        assert.equal(await go(), 1);
        assert.deepEqual(await stepErrors(), ["", "", ""], name);
        await openRows(2);
        const row = (await table(2))[0];
        assert.equal(row[name], value);
        if (name !== "weight") assert.equal(row.sum_weight, "6");
        await clear();
      }
      await server("DELETE", "/api/lab/indexes/named?delete_documents=true");
      await page.locator("#dataset-refresh").click();
      await open("docs");
    });

    await step("params and verbatim have a control", async () => {
      await clear();
      await page.locator("#lab-agg-sum-options").click();
      const tagged = docs.filter((d) => d.tags.split(",").includes("guide"));
      await page.fill("#lab-agg-query", "@tags:{$tag}");
      await add("group_by");
      const values = page.locator("#lab-section-aggregate [data-param]");
      const addValue = page.locator('#lab-section-aggregate [data-add-row="value"]');
      await addValue.click();
      await values.nth(1).fill("guide");
      assert.equal(await go(), 0, "a value without a name is not sent");
      assert.match(await page.locator("#lab-agg-problem").innerText(), /Give the value a name/);
      await values.nth(0).fill("$tag");
      await page.locator("#lab-agg-dialect").selectOption("2");
      assert.equal(await go(), 1);
      assert.deepEqual([last().params, last().dialect], [{ tag: "guide" }, 2]);
      assert.equal(Number((await table(0))[0].count), tagged.length);
      // Exact words, in one field, with the scores.
      await page.fill("#lab-agg-query", "indexing");
      await page.locator('[data-agg-in-field="title"]').check();
      await go();
      const forms = Number((await table(0))[0].count);
      await page.locator("#lab-agg-verbatim").check();
      assert.equal(await stale(), true, "the rows are from before the change");
      await go();
      assert.deepEqual([last().verbatim, last().in_fields], [true, ["title"]]);
      const exact = docs.filter((d) => /\bindexing\b/i.test(d.title)).length;
      assert.equal(Number((await table(0))[0]?.count || 0), exact);
      assert.ok(exact < forms, `${exact} of ${forms}`);
      await page.locator("#lab-agg-scores").check();
      assert.equal(await card(0).locator('[data-group="__score"]').count(), 1);
      assert.equal((await json()).add_scores, true);
      assert.equal(await page.locator("#lab-agg-sum-options").innerText(), "exact words, dialect 2, 1 value, 1 text field, scores");
      // A cursor takes them too, and says when they changed since it was opened.
      await page.locator("#lab-agg-mode-cursor").check();
      const opened = page.waitForRequest((r) => r.url().endsWith("/api/lab/cursors"));
      await page.locator("#lab-agg-go").click();
      const { params, dialect, verbatim, in_fields, add_scores } = (await opened).postDataJSON();
      assert.deepEqual({ params, dialect, verbatim, in_fields, add_scores }, { params: { tag: "guide" }, dialect: 2, verbatim: true, in_fields: ["title"], add_scores: true });
      await page.waitForSelector("#lab-cur-panel");
      assert.equal(await page.locator("#lab-cur-note").isVisible(), false);
      await page.locator("#lab-agg-verbatim").uncheck();
      assert.match(await page.locator("#lab-cur-note").innerText(), /You changed the pipeline/);
      await page.locator("#lab-agg-mode-all").check();
      await page.locator("#lab-agg-scores").uncheck();
      await page.locator('[data-agg-in-field="title"]').uncheck();
      await page.locator("#lab-agg-dialect").selectOption("");
      await page.locator('[aria-label="Remove this value"]').click();
      assert.equal(await page.locator("#lab-agg-sum-options").innerText(), "default");
      await page.locator("#lab-agg-sum-options").click();
      await clear();
    });

    await step("an index dropped behind the page: the server's text is shown, no step is blamed, the steps stay", async () => {
      await clear();
      await example("tag-price");
      await go();
      assert.equal((await server("DELETE", "/api/lab/indexes/docs")).status, 200);
      assert.equal(await go(), 1);
      assert.match(await sectionError().innerText(), /^NotFound: /);
      assert.deepEqual(await stepErrors(), ["", "", "", ""]);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      assert.equal(await cards(), 4);
    });

    await step("with no index chosen Run is off, Enter sends nothing, and the steps can still be built", async () => {
      await page.evaluate(async () => { await picked.reading; datasetSet(""); });
      assert.equal(await page.locator("#lab-agg-go").isDisabled(), true);
      const before = sent.length;
      await page.locator("#lab-agg-query").press("Enter");
      await clear();
      await add("group_by");
      assert.match(await card(0).innerText(), /Choose an index to see its fields/);
      assert.match(await page.locator("#lab-agg-json").textContent(), /^Nothing to send yet: Choose an index first/);
      assert.equal(sent.length, before);
      await world();
      await page.locator("#dataset-refresh").click();
      await open("docs");
      assert.equal(await page.locator("#lab-agg-go").isDisabled(), false);
      assert.equal(await go(), 1);
      assert.equal((await table(0))[0].count, "200");
    });

    // ------------------------------------------------------------ looks
    await step("old rows and the rows on screen during a run keep their size", async () => {
      await clear();
      await example("tag-price");
      await go();
      const look = () => card(3).locator("[data-step-result]").evaluate((n) => { const s = getComputedStyle(n); return { border: s.borderTopWidth, height: Math.round(n.getBoundingClientRect().height) }; });
      const fresh = await look();
      await page.fill("#lab-agg-query", "search");
      assert.equal(await stale(), true);
      const old = await look();
      await page.fill("#lab-agg-query", "*");
      assert.equal(await stale(), false);
      await mock(async (route) => { await pause(500); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await busy();
      const running = await look();
      await idle();
      await unmock();
      assert.deepEqual({ old, running }, { old: fresh, running: fresh }, "the rows get a border of their own");
    });

    await step("old rows and the rows on screen during a run are dimmed", async () => {
      await clear();
      await example("tag-price");
      await go();
      const ink = () => card(3).locator("tbody td").nth(1).evaluate((n) => getComputedStyle(n).color);
      const fresh = await ink();
      await page.fill("#lab-agg-query", "search");
      assert.notEqual(await ink(), fresh, "old");
      await page.fill("#lab-agg-query", "*");
      assert.equal(await ink(), fresh);
      await mock(async (route) => { await pause(500); await route.continue(); });
      await page.locator("#lab-agg-go").click();
      await busy();
      const running = await ink();
      await idle();
      await unmock();
      assert.notEqual(running, fresh, "running");
      assert.equal(await ink(), fresh);
    });

    await step("the card that adds steps has a dashed edge and no shadow", async () => {
      const adder = await page.locator(".sl-ag-adder").evaluate((n) => { const s = getComputedStyle(n); return { border: s.borderTopStyle, shadow: s.boxShadow }; });
      assert.deepEqual(adder, { border: "dashed", shadow: "none" });
    });

    await step("light and dark mode: the cards, chips, notes, flow and tables read at 4.5:1 or more", async () => {
      const probe = () => page.evaluate(() => {
        const g2d = Object.assign(document.createElement("canvas"), { width: 1, height: 1 }).getContext("2d", { willReadFrequently: true });
        const parse = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255]; };
        const over = (top, under) => [0, 1, 2].map((i) => top[i] * top[3] + under[i] * (1 - top[3])).concat(1);
        const lum = (c) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]); };
        const out = [];
        for (const node of document.querySelectorAll("#lab-section-aggregate *")) {
          if (node.offsetParent === null || node.closest(":disabled") || ![...node.childNodes].some((n) => n.nodeType === 3 && n.textContent.trim())) continue;
          if (getComputedStyle(node).backgroundImage !== "none") continue;
          const layers = [];
          let opacity = 1;
          for (let n = node; n; n = n.parentElement) { layers.push(parse(getComputedStyle(n).backgroundColor)); opacity *= Number(getComputedStyle(n).opacity); }
          const back = layers.reverse().reduce((under, layer) => over(layer, under), [255, 255, 255, 1]);
          const ink = parse(getComputedStyle(node).color);
          ink[3] *= opacity;
          const [a, b] = [lum(over(ink, back)), lum(back)];
          out.push({ what: `${node.tagName}.${node.className} "${node.textContent.trim().slice(0, 20)}"`, ratio: (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05) });
        }
        return out;
      });
      // The query options are probed too.
      await page.locator("#lab-agg-sum-options").click();
      for (const mode of ["light", "dark"]) {
        await page.emulateMedia({ colorScheme: mode });
        await clear();
        await example("stars");
        await add("limit", { count: "2" });
        await add("limit", { count: "3" });
        await go();
        for (let at = 0; at < 6; at += 1) await openRows(at);
        for (const look of ["an answer", "an old answer", "an error"]) {
          if (look === "an old answer") { await field(1, "expression").fill("floor(@price)"); assert.equal(await stale(), true); }
          if (look === "an error") { await field(1, "expression").fill("floor("); await go(); }
          const found = await probe();
          assert.ok(found.length > 60, `${found.length} texts probed`);
          assert.deepEqual(found.filter((r) => r.ratio < 4.5), [], `${mode}, ${look}`);
          await shot(`${mode}-${look.split(" ")[1]}`);
        }
      }
      await page.emulateMedia({ colorScheme: "light" });
      await page.locator("#lab-agg-sum-options").click();
    });

    await step("a 390 px window has no sideways scroll: every kind of step, results, an error, long names", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 }, colorScheme: "dark" });
      const small = await phone.newPage();
      small.setDefaultTimeout(10000);
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      const fits = async (what) => assert.deepEqual(await overflowing(small), { scroll: 0, out: [] }, what);
      const run = async () => { await small.locator("#lab-agg-go").click(); await small.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Run pipeline"); };
      try {
        await small.goto(url);
        await small.locator("#tab-aggregate").click();
        await pickIndex(small, "docs");
        await small.waitForFunction(() => lab.index === "docs" && labAgg.fields);
        await fits("fresh");
        await small.locator("#lab-agg-sum-options").click();
        await small.locator('#lab-section-aggregate [data-add-row="value"]').click();
        await fits("with the query options open");
        await small.locator('[data-agg-example="stars"]').click();
        await small.locator('[data-add-step="filter"]').click();
        await small.locator('#lab-agg-steps [data-f="expression"]').last().fill(`@whole_rating > 0 && "${"w".repeat(300)}" != "a"`);
        await small.locator('[data-add-step="limit"]').click();
        for (const fn of ["FIRST_VALUE", "RANDOM_SAMPLE", "QUANTILE", "TOLIST"]) {
          await small.locator('[data-add-row="calculation"]').click();
          const row = small.locator("[data-reducer]").last();
          await row.locator('[data-f="function"]').selectOption(fn);
          await row.locator('[data-f="field"]').fill("price");
          if (fn === "FIRST_VALUE") await row.locator('[data-f="by"]').fill("rating");
          if (fn === "TOLIST") await row.locator('[data-f="alias"]').fill(`long${"x".repeat(120)}`);
        }
        await fits("every kind of step");
        await run();
        assert.equal(await small.locator("#lab-agg-steps [data-rows]").count(), 6);
        await small.locator("#lab-agg-steps [data-rows]").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
        await small.locator("details.json-details:visible").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
        await fits("with every table and the request open");
        await small.screenshot({ path: path.join(SHOTS, "lab-aggregate-phone-dark.png"), fullPage: true });
        await small.locator('#lab-agg-steps [data-f="expression"]').first().fill(`floor(@${"q".repeat(200)}`);
        await run();
        await small.locator("[data-step-error]:visible").waitFor();
        await fits("with an error");
        const buttons = await small.locator("#lab-agg-steps .sl-ag-tools button").evaluateAll((all) => all.map((n) => n.getBoundingClientRect()).filter((r) => r.width < 24 || r.height < 24).length);
        assert.equal(buttons, 0, "a button too small to touch");
        assert.deepEqual(smallProblems.filter((p) => !/Failed to load resource/.test(p)), []);
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ between the sections
    await step("after a refused query, Refresh keeps the message that the status line points to", async () => {
      await open("docs");
      await clear();
      await add("load", { name: "price" });
      await page.fill("#lab-agg-query", "@title:(");
      await go();
      assert.match(await sectionError().innerText(), /^InvalidArgument: /);
      await page.locator("#dataset-refresh").click();
      await page.waitForLoadState("networkidle");
      await pause(150);
      const said = await page.locator("#lab-agg-said").innerText();
      const visible = await sectionError().isVisible();
      await page.fill("#lab-agg-query", "*");
      assert.ok(visible || !/red box above/.test(said), `there is no red box, and the page says: ${said}`);
    });

    await step("without an answer the message is called the browser's, not the server's", async () => {
      await open("docs");
      await clear();
      await add("load", { name: "price" });
      await mock((route) => route.abort());
      await go();
      await unmock();
      assert.equal(await page.locator("#lab-agg-said").innerText(), "The pipeline did not run. The browser's message is in the red box above; your steps are kept.");
      assert.equal(await sectionError().isVisible(), true);
      await go();
      assert.equal(await sectionError().isVisible(), false);
    });

    await step("the index is dropped with the page's own button while the rows of a pipeline are shown, or on their way", async () => {
      for (const waiting of [false, true]) {
        await world();
        await page.locator("#dataset-refresh").click();
        await open("docs");
        await clear();
        await add("load", { name: "price" });
        await go();
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 1);
        if (waiting) {
          await mock(async (route) => { await pause(700); await route.continue(); });
          await page.locator("#lab-agg-go").click();
          await busy();
        }
        await page.locator("#tab-datasets").click();
        await page.locator("#lab-drop").click();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction(() => !datasetOf("docs"));
        await page.locator("#tab-aggregate").click();
        await pause(waiting ? 900 : 100);
        assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0, "rows of a dropped index");
        assert.equal(await page.locator("#lab-agg-go").innerText(), "Run pipeline");
        assert.equal(await sectionError().isVisible(), false);
        assert.equal(await cards(), 1, "the steps stay");
        await unmock();
      }
      await world();
      await page.locator("#dataset-refresh").click();
      await open("docs");
    });

    await step("the other sections still open and the section logged no error besides refused requests", async () => {
      for (const [id, tab] of [["indexes", "#tab-datasets"], ["search", "#tab-search"], ["aggregate", "#tab-aggregate"]]) {
        await page.locator(tab).click();
        assert.equal(await page.locator(`#lab-section-${id}`).isVisible(), true);
      }
      assert.deepEqual(unexpected(), []);
    });
  } finally {
    await browser.close();
    child.kill();
  }

  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} aggregate edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} aggregate edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
