// Edge-case browser test of the cursor mode of the Aggregate section of the Search lab: every row exactly
// once over all batches, first, last and empty batches, reads the server refuses, fields that show up late,
// double clicks, a mode or index change during a call, one cursor in place of another, cursors that are gone
// or whose answer is lost, the number boxes, the request shown, keyboard focus, markup, many large batches,
// contrast, a phone-width window. It starts its own playground, so it does not depend on the other test
// files. Run it with `ui-test/run.sh`.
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
  const watch = (target) => {
    target.on("console", (m) => { if (m.type() === "error") problems.push(`console: ${m.text()}`); });
    target.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
    target.on("dialog", (d) => { problems.push(`dialog: ${d.message()}`); d.dismiss(); });
  };
  watch(page);
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-cursor-${name}.png`), fullPage: true });
  // Only the browser's own line about a refused request is expected; anything else is a problem.
  const unexpected = () => problems.filter((p) => !/Failed to load resource/.test(p));

  // Every call the page makes to the cursor routes, and every pipeline it runs in one piece.
  const calls = [];
  page.on("request", (r) => {
    const route = new URL(r.url()).pathname;
    if (!/^\/api\/lab\/(cursors|aggregate)/.test(route)) return;
    const what = route === "/api/lab/aggregate" ? "run" : r.method() === "DELETE" ? "delete" : route.endsWith("/read") ? "read" : "open";
    calls.push({ what, route, raw: r.postData() });
  });
  const made = (what, from = 0) => calls.slice(from).filter((c) => c.what === what);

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
  const readDirect = (index, id) => server("POST", "/api/lab/cursors/read", { index, id });
  const deleteDirect = (index, id) => server("DELETE", `/api/lab/cursors/${index}/${id}`);
  const dropIndex = (name) => server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
  const makeIndex = async (index) => assert.equal((await server("POST", "/api/lab/indexes", index)).status, 201, index.name);
  const documents = async (index) => {
    const all = [];
    for (let offset = 0; ; offset += 1000) {
      const part = (await server("POST", "/api/lab/search", { index, query: "*", limit: 1000, offset })).json;
      all.push(...part.documents.map((d) => ({ key: d.key ?? d.id, ...Object.fromEntries(d.fields.map((f) => [f.name, f.value])) })));
      if (all.length >= part.total) return all;
    }
  };

  const open = async (index) => {
    await page.locator("#tab-aggregate").click();
    await pickIndex(page, index);
    await page.waitForFunction((name) => lab.index === name && labAgg.fields, index);
  };
  const card = (at) => page.locator("#lab-agg-steps > li").nth(at);
  const cards = () => page.locator("#lab-agg-steps > li").count();
  const field = (at, name) => card(at).locator(`[data-f="${name}"]`).first();
  const add = async (kind, values) => {
    await page.locator(`[data-add-step="${kind}"]`).click();
    const at = (await cards()) - 1;
    for (const [name, value] of Object.entries(values || {})) {
      const box = field(at, name);
      if (await box.evaluate((n) => n.tagName === "SELECT")) await box.selectOption(value); else await box.fill(value);
    }
    return at;
  };
  const mode = (name) => page.locator(`#lab-agg-mode-${name}`).check();
  const size = (count) => page.fill("#lab-cur-count", String(count));
  // A fresh start in cursor mode on an index: no cursor on the page, the given steps, the given batch size.
  // It also undoes what a failed step left behind.
  const pipeline = async (steps, count, index = "docs") => {
    await page.unrouteAll({ behavior: "ignoreErrors" });
    if (await page.evaluate(() => lab.index) !== index) await open(index);
    await mode("all");
    while (await cards()) await card(0).locator("[data-step-remove]").click();
    await page.fill("#lab-agg-query", "*");
    for (const [kind, values] of steps) await add(kind, values);
    await mode("cursor");
    await size(count);
    await page.fill("#lab-cur-idle", "300000");
    // Notes about cursors left open stay for their idle time, longer than a step takes.
    await page.evaluate(() => { $("lab-cur-left").replaceChildren(); $("lab-cur-left").hidden = true; });
  };
  const goText = () => page.locator("#lab-agg-go").innerText();
  const go = () => page.locator("#lab-agg-go").click();
  const said = () => page.locator("#lab-agg-said").innerText();
  const says = (text) => page.waitForFunction((want) => document.querySelector("#lab-agg-said").textContent.includes(want), text);
  const settled = (state) => page.waitForSelector(`#lab-cur-panel[data-state="${state}"][aria-busy="false"]`);
  const shown = (key) => page.locator(`[data-cursor="${key}"]`).innerText();
  // Opens a cursor from the page and waits until it is shown; resolves with the server's answer.
  const openCursor = async () => {
    const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/cursors"));
    await go();
    const response = await answered;
    assert.equal(response.status(), 200, await response.text());
    const answer = await response.json();
    await page.waitForFunction((id) => labCur.current && !labCur.opening && labCur.current.id === id, answer.id);
    return answer;
  };
  // Reads the next batch and waits for the end of the call.
  const readNext = async () => {
    await page.locator("#lab-cur-read").click();
    await page.waitForSelector('#lab-cur-panel[aria-busy="false"]');
  };
  const state = () => page.locator("#lab-cur-panel").getAttribute("data-state");
  const table = () => page.locator("#lab-cur-table").evaluate((host) => {
    const names = [...host.querySelectorAll("thead th")].slice(1).map((th) => th.textContent);
    return [...host.querySelectorAll("tr[data-row]")].map((tr) => ({ "#": tr.children[0].textContent, ...Object.fromEntries([...tr.children].slice(1).map((td, i) => [names[i], td.textContent])) }));
  });
  const batches = () => page.locator("#lab-cur-table .sl-cur-batch").allInnerTexts();
  const stateLine = () => page.locator("#lab-cur-state").innerText();
  const cursorError = () => page.locator("#lab-cur-error");
  const sectionError = () => page.locator("#lab-section-aggregate .sl-error");
  const off = async (id) => page.locator(id).isDisabled();
  const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  // Holds the calls that match until `release()`; `arrived` resolves when the first one is held.
  const hold = async (pattern, method) => {
    let release;
    let arrive;
    const answers = [];
    const gate = new Promise((resolve) => { release = resolve; });
    const arrived = new Promise((resolve) => { arrive = resolve; });
    const handler = async (route) => {
      if (route.request().method() !== method) { await route.fallback(); return; }
      arrive();
      const answer = gate.then((how) => (how ? how(route) : route.continue()));
      answers.push(answer);
      await answer;
    };
    await page.route(pattern, handler);
    // Every held call has its answer before the pattern goes: a call still in its handler then would go on by itself.
    return { arrived, release: async (how) => { release(how); await Promise.all(answers); await pause(30); await page.unroute(pattern, handler); } };
  };
  const OPEN = /\/api\/lab\/cursors$/;
  const READ = /\/api\/lab\/cursors\/read$/;
  const DELETE = /\/api\/lab\/cursors\/[^/]+\/\d+$/;
  const refuse = (status, error) => (route) => route.fulfill({ status, contentType: "application/json", body: JSON.stringify({ error }) });
  // Lets the call reach the server, and loses the answer on its way back.
  const lose = async (route) => { await route.fetch(); await route.abort("connectionreset"); };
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
  const byKey = [["load", { name: "__key" }]];

  try {
    await page.goto(url);
    await makeIndex(FIXED_INDEX);
    await makeIndex({ ...FIXED_INDEX, name: "big", prefixes: ["big:"] });
    await makeIndex({ ...FIXED_INDEX, name: "empty", prefixes: ["empty:"] });
    // "gaps": 12 documents. Number 7 has no stock; only those from number 8 on have a colour.
    await makeIndex({ name: "gaps", prefixes: ["gaps:"], fields: [{ name: "price", type: "numeric", sortable: true }, { name: "stock", type: "numeric", sortable: true }, { name: "colour", type: "tag" }] });
    await writeFixed(url, { count: 40 });
    await writeFixed(url, { count: 5000, prefix: "big:" });
    for (let n = 1; n <= 12; n += 1) await hashSet(grpc, `gaps:${String(n).padStart(2, "0")}`, { price: String(n), ...(n === 7 ? {} : { stock: String(n * 10) }), ...(n >= 8 ? { colour: `c${n}` } : {}) });
    await page.locator("#tab-datasets").click();
    await page.locator("#dataset-refresh").click();
    await open("docs");
    const docs = await documents("docs");
    assert.equal(docs.length, 40);
    const keys = docs.map((d) => d.key).sort();
    assert.equal(new Set(keys).size, 40);

    // ------------------------------------------------------------ the rows
    await step("every document comes exactly once, with its own values, whatever the batch size", async () => {
      const price = new Map(docs.map((d) => [d.key, Number(d.price)]));
      for (const count of [1, 7, 39, 41, 1000]) {
        if (count === 1) await pipeline([["load", { name: "__key" }], ["filter", { expression: "@price < 60" }]], count);
        else await pipeline(byKey, count);
        // The second loaded field is typed in a second box of the load step.
        await card(0).locator('[data-add-row]').click();
        await card(0).locator('[data-f="name"]').nth(1).fill("price");
        const want = count === 1 ? keys.filter((key) => price.get(key) < 60) : keys;
        assert.ok(want.length > 0, "some documents match");
        await openCursor();
        const from = calls.length;
        while (await state() === "open") await readNext();
        assert.equal(await state(), "finished", `batches of ${count}`);
        const rows = await table();
        assert.deepEqual(rows.map((r) => r.__key).sort(), want, `batches of ${count}`);
        for (const row of rows) assert.equal(Number(row.price), price.get(row.__key), row.__key);
        assert.deepEqual(rows.map((r) => r["#"]), rows.map((_, i) => String(i + 1)));
        assert.equal(made("read", from).length, Math.floor(want.length / count), "one call for each batch after the first");
        assert.equal(await shown("showRows"), String(want.length));
      }
    });

    await step("groups read in batches have the numbers worked out from the documents", async () => {
      await pipeline([], 3);
      await page.locator('[data-agg-example="tag-price"]').click();
      assert.match(await said(), /Press Open cursor to see the rows/);
      const answer = await openCursor();
      while (await state() === "open") await readNext();
      const groups = new Map();
      for (const doc of docs) if (!doc.tags.includes(",")) groups.set(doc.tags, [...(groups.get(doc.tags) || []), Number(doc.price)]);
      const rows = await table();
      assert.equal(answer.total, groups.size);
      assert.equal(await shown("showTotal"), String(groups.size), "the total of the first batch stays, later batches say 0");
      assert.deepEqual(rows.map((r) => r.tags).sort(), [...groups.keys()].sort());
      const steps = made("open").at(-1).raw;
      const names = JSON.parse(steps).steps.find((s) => s.group_by).group_by.reducers;
      const average = names.find((r) => r.function === "AVG").alias;
      const count = names.find((r) => r.function === "COUNT").alias;
      for (const row of rows) {
        const own = groups.get(row.tags);
        assert.equal(Number(row[count]), own.length, row.tags);
        const mean = own.reduce((a, b) => a + b, 0) / own.length;
        assert.ok(Math.abs(Number(row[average]) - mean) < 1e-6 * Math.max(1, mean), `${row.tags}: ${row[average]} is not ${mean}`);
      }
    });

    await step("fewer rows than a batch: finished at once, no id, nothing to read or delete on the page or the server", async () => {
      await pipeline(byKey, 41);
      const from = calls.length;
      assert.equal((await openCursor()).id, "0");
      assert.equal(await state(), "finished");
      assert.equal(await shown("showId"), "none");
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Finished.*first batch was also the last/);
      assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [true, true]);
      assert.deepEqual(await batches(), ["Batch 1: 40 rows"]);
      // Another one in its place, and the way back, delete nothing.
      await openCursor();
      await mode("all");
      await pause(100);
      assert.deepEqual(calls.slice(from).map((c) => c.what), ["open", "open"]);
    });

    await step("an exact multiple of the batch size ends with an empty batch, which adds no row and says so", async () => {
      for (const [count, reads] of [[40, 1], [20, 2]]) {
        await pipeline(byKey, count);
        await openCursor();
        assert.equal(await state(), "open", "the server does not know yet that no row is left");
        for (let i = 0; i < reads; i += 1) await readNext();
        assert.equal(await state(), "finished");
        assert.deepEqual((await table()).map((r) => r.__key).sort(), keys);
        assert.equal((await batches()).at(-1), `Batch ${reads + 1}: no rows`);
        assert.match(await said(), /no rows\. That was the last batch/);
        assert.equal(await cursorError().isVisible(), false);
        assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [true, true]);
      }
      await shot("empty-last-batch");
    });

    await step("a pipeline without rows, and an index without documents: finished, and the panel says there are none", async () => {
      await pipeline([["load", { name: "price" }], ["filter", { expression: "@price > 1000000" }]], 5);
      await openCursor();
      assert.equal(await state(), "finished");
      assert.equal(await page.locator("#lab-cur-none").innerText(), "The pipeline gave no rows.");
      assert.equal(await page.locator("#lab-cur-table").isVisible(), false);
      assert.equal(await shown("showRows"), "0");
      await open("empty");
      await openCursor();
      assert.equal(await state(), "finished");
      assert.equal(await shown("showIndex"), "empty");
      assert.equal(await page.locator("#lab-cur-none").innerText(), "The pipeline gave no rows.");
    });

    await step("rows without any field are counted and explained; the batches go on", async () => {
      await pipeline([["load", { name: "nosuch" }]], 25);
      await openCursor();
      assert.equal(await state(), "open");
      assert.equal(await shown("showRows"), "25");
      const none = () => page.locator("#lab-cur-none").innerText();
      assert.equal(await none(), "The rows read so far have none of the fields that step 1 of the cursor's pipeline loads. Check the field names there.");
      await readNext();
      assert.equal(await state(), "finished");
      assert.equal(await shown("showRows"), "40");
      await pipeline([["load", { name: "nosuch" }], ["limit", { count: "1" }]], 25);
      await openCursor();
      assert.match(await none(), /^The row read so far has none of the fields that step 1 of the cursor's pipeline loads\./);
      await pipeline([["limit", { count: "30" }]], 25);
      await openCursor();
      assert.equal(await none(), "The rows read so far have no fields: the cursor's pipeline loads none. To see values, add a load step at the top and open a new cursor.");
    });

    await step("a field that first shows up in a later batch gets a column; the rows before have a dash there", async () => {
      // Documents come in no order of their own, so the pipeline sorts them.
      await pipeline([["load", { name: "price" }], ["sort_by", { field: "price", max: "12" }]], 5, "gaps");
      await card(0).locator("[data-add-row]").click();
      await card(0).locator('[data-f="name"]').nth(1).fill("colour");
      const first = await openCursor();
      assert.ok(first.rows.every((row) => row.every((c) => c.name !== "colour")), "the first batch has no colour");
      assert.deepEqual(Object.keys((await table())[0]), ["#", "price"]);
      while (await state() === "open") await readNext();
      const rows = await table();
      assert.deepEqual(rows.map((r) => Number(r.price)), Array.from({ length: 12 }, (_, i) => i + 1));
      for (const row of rows) assert.equal(row.colour, Number(row.price) >= 8 ? `c${row.price}` : "–", `price ${row.price}`);
      const widths = await page.locator("#lab-cur-table table").evaluate((t) => [...t.rows].map((tr) => [...tr.cells].reduce((sum, cell) => sum + cell.colSpan, 0)));
      assert.deepEqual([...new Set(widths)], [3], "every line of the table is as wide as its head");
      // The first batch has no field at all: the table shows up with the first field.
      // Which documents come first without a sort is not fixed, so the answers are made up here.
      await pipeline([["load", { name: "colour" }]], 7);
      const parts = [{ id: "5", total: 1, rows: Array(7).fill([]) }, { id: "0", total: 0, rows: [8, 9, 10, 11, 12].map((n) => [{ name: "colour", value: `c${n}` }]) }];
      await page.route(/\/api\/lab\/cursors(\/read)?$/, (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ truncated: false, elapsed_ms: 1, ...parts.shift() }) }));
      await openCursor();
      assert.equal(await page.locator("#lab-cur-table").isVisible(), false);
      assert.match(await page.locator("#lab-cur-none").innerText(), /none of the fields that step 1 of the cursor's pipeline loads/);
      await readNext();
      assert.equal(await page.locator("#lab-cur-table").isVisible(), true);
      assert.equal(await page.locator("#lab-cur-none").isVisible(), false);
      assert.deepEqual((await table()).map((r) => r.colour), [...Array(7).fill("–"), "c8", "c9", "c10", "c11", "c12"]);
    });

    await step("the last batch carries the warning of a missing field, also when it is empty; the cursor has ended", async () => {
      const warning = "Could not find the value for a parameter name, consider using exists() if applicable for stock";
      const warnings = page.locator("#lab-cur-warnings");
      // Sorted by price, the seventh row is the first one without a stock.
      await pipeline([["load", { name: "stock" }], ["sort_by", { field: "price", max: "12" }], ["apply", { expression: "@stock * 2", alias: "double" }]], 6, "gaps");
      await openCursor();
      assert.equal(await state(), "open");
      assert.equal(await warnings.isVisible(), false, "only the last batch warns");
      const before = await table();
      assert.equal(before.length, 6);
      await readNext();
      assert.equal(await state(), "finished");
      const text = await warnings.innerText();
      assert.ok(text.includes(warning) && text.includes("exists(@stock)"), text);
      assert.equal(await cursorError().isVisible(), false);
      assert.equal(await page.locator("#lab-cur-gap").isVisible(), false);
      assert.deepEqual(await table(), before, "the rows read before stay");
      assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [true, true]);
      await shot("warning-last-batch");
      // No row at all before that document: the cursor opens, finished, with the warning.
      await page.fill("#lab-agg-query", "@price:[7 7]");
      assert.equal((await openCursor()).id, "0");
      assert.equal(await state(), "finished");
      assert.equal(await page.locator("#lab-cur-none").innerText(), "The pipeline gave no rows.");
      assert.ok((await warnings.innerText()).includes(warning));
    });

    await step("an opening refused for a sort after a missing field: the server's text, the hint to All rows, the cursor before stays", async () => {
      await pipeline([["load", { name: "stock" }]], 5, "gaps");
      const { id } = await openCursor();
      // Changed without leaving cursor mode, which would delete the cursor on the page.
      while (await cards()) await card(0).locator("[data-step-remove]").click();
      await add("load", { name: "stock" });
      await add("apply", { expression: "@stock * 2", alias: "double" });
      await add("sort_by", { field: "price" });
      await go();
      await sectionError().waitFor();
      assert.match(await sectionError().innerText(), /^InvalidArgument: .* for stock$/);
      assert.match(await said(), /^No cursor was opened\..*run the pipeline with All rows/);
      assert.equal(await goText(), "Open cursor");
      assert.equal(await shown("showId"), id, "the cursor before stays on the page");
      assert.equal(await state(), "open");
    });

    await step("a read refused with 400 for a missing field, as a pod of an older version does, ends the cursor with the server's text", async () => {
      await pipeline(byKey, 6);
      await openCursor();
      const refusal = "InvalidArgument: Could not find the value for a parameter name, consider using exists() if applicable for stock";
      await page.route(/\/api\/lab\/cursors\/read$/, (route) => route.fulfill({ status: 400, contentType: "application/json", body: JSON.stringify({ error: refusal }) }));
      await readNext();
      await page.unroute(/\/api\/lab\/cursors\/read$/);
      assert.equal(await state(), "gone");
      assert.equal(await cursorError().innerText(), refusal);
      assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [true, true]);
      assert.equal(await page.locator("#lab-cur-gap").isVisible(), false, "no answer was lost");
      assert.equal(await said(), "No batch came. The server's message is in the red box of the cursor.");
    });

    // ------------------------------------------------------------ one call at a time
    await step("a double click on Open, Read or Delete makes one call", async () => {
      await pipeline(byKey, 5);
      let from = calls.length;
      await page.locator("#lab-agg-go").dblclick();
      await settled("open");
      await pause(150);
      assert.equal(made("open", from).length, 1);
      from = calls.length;
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").dblclick();
      await reads.arrived;
      await page.locator("#lab-cur-read").press("Enter");
      await reads.release();
      await settled("open");
      await pause(150);
      assert.equal(made("read", from).length, 1);
      assert.equal((await table()).length, 10);
      from = calls.length;
      await page.locator("#lab-cur-delete").dblclick();
      await settled("deleted");
      await pause(150);
      assert.equal(made("delete", from).length, 1);
    });

    await step("during a read both buttons wait: Delete sends nothing, keeps the focus, and works after it", async () => {
      await pipeline(byKey, 5);
      await openCursor();
      const from = calls.length;
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      assert.equal(await page.locator("#lab-cur-read").innerText(), "Reading…");
      assert.equal(await page.locator("#lab-cur-delete").getAttribute("aria-disabled"), "true");
      await page.locator("#lab-cur-delete").focus();
      await page.keyboard.press("Enter");
      await page.locator("#lab-cur-delete").dispatchEvent("click");
      assert.equal(made("delete", from).length, 0);
      await reads.release();
      await settled("open");
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-cur-delete");
      assert.equal(await page.locator("#lab-cur-delete").getAttribute("aria-disabled"), "false");
      await page.keyboard.press("Enter");
      await settled("deleted");
      assert.equal((await table()).length, 10);
      // And the other way round.
      await openCursor();
      const deletes = await hold(DELETE, "DELETE");
      const at = calls.length;
      await page.locator("#lab-cur-delete").click();
      await deletes.arrived;
      await page.locator("#lab-cur-read").dispatchEvent("click");
      await deletes.release();
      await settled("deleted");
      assert.equal(made("read", at).length, 0);
    });

    // ------------------------------------------------------------ the mode or the index changes during a call
    await step("the mode is switched while a cursor is opened: it is deleted on the server and never shown", async () => {
      await pipeline(byKey, 5);
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      assert.equal(await goText(), "Opening…");
      await mode("all");
      assert.equal(await goText(), "Run pipeline", "not stuck on Opening");
      assert.match(await said(), /being opened is deleted as soon as/);
      const answered = page.waitForResponse((r) => OPEN.test(r.url()));
      await opens.release();
      const { id } = await (await answered).json();
      await says(`Deleted cursor ${id} on docs.`);
      assert.equal((await readDirect("docs", id)).status, 404);
      assert.equal(await page.locator("#lab-cur-panel").count(), 0);
      // The rows in one piece run at once.
      await go();
      await page.waitForSelector("#lab-agg-steps [data-rows]");
    });

    await step("there and back during an opening: the late cursor is deleted, the new one is shown", async () => {
      await pipeline(byKey, 5);
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await mode("all");
      await mode("cursor");
      const late = page.waitForResponse((r) => OPEN.test(r.url()));
      await opens.release();
      const { id } = await (await late).json();
      const fresh = await openCursor();
      assert.notEqual(fresh.id, id);
      await page.waitForTimeout(150);
      assert.equal(await shown("showId"), fresh.id);
      assert.equal((await readDirect("docs", id)).status, 404, "the late one is gone");
      await readNext();
      assert.equal((await table()).length, 10);
    });

    await step("the mode is switched during a read or a delete: the cursor goes, its late answer shows nothing", async () => {
      for (const [button, pattern, method] of [["#lab-cur-read", READ, "POST"], ["#lab-cur-delete", DELETE, "DELETE"]]) {
        await pipeline(byKey, 5);
        const { id } = await openCursor();
        const held = await hold(pattern, method);
        await page.locator(button).click();
        await held.arrived;
        await mode("all");
        assert.equal(await page.locator("#lab-cur-panel").count(), 0);
        await held.release();
        await page.waitForFunction((want) => document.querySelector("#lab-agg-said").textContent.includes(want), id);
        await pause(150);
        assert.match(await said(), new RegExp(`^(Deleted|The server had already dropped) cursor ${id} on docs\\.$`));
        assert.equal((await readDirect("docs", id)).status, 404, `${button}: gone on the server`);
        assert.equal(await page.locator("#lab-cur-left").isVisible(), false);
        await go();
        await page.waitForSelector("#lab-agg-steps [data-rows]");
        assert.match(await said(), /^Done: 40 rows/);
      }
    });

    await step("the index changes during an opening, a read and a delete: each call ends on the cursor's own index", async () => {
      await pipeline(byKey, 5);
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await open("gaps");
      await opens.release();
      await settled("open");
      assert.equal(await goText(), "Open cursor");
      assert.equal(await shown("showIndex"), "docs");
      assert.match(await page.locator("#lab-cur-note").innerText(), /now gaps.*belongs to docs/);
      assert.ok((await table()).every((r) => keys.includes(r.__key)));
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await open("docs");
      await open("gaps");
      await reads.release();
      await settled("open");
      assert.equal((await table()).length, 10);
      assert.equal(JSON.parse(made("read").at(-1).raw).index, "docs");
      const deletes = await hold(DELETE, "DELETE");
      await page.locator("#lab-cur-delete").click();
      await deletes.arrived;
      await open("empty");
      await deletes.release();
      await settled("deleted");
      assert.match(made("delete").at(-1).route, /^\/api\/lab\/cursors\/docs\/\d+$/);
      await open("docs");
      assert.equal(await page.locator("#lab-cur-note").isVisible(), false, "back on its own index nothing is to be said");
    });

    // ------------------------------------------------------------ one cursor in place of another
    await step("another cursor in its place: the old one is gone on the server, the new one starts at the first row", async () => {
      await pipeline(byKey, 5);
      const old = await openCursor();
      await readNext();
      const fresh = await openCursor();
      await says(`Deleted cursor ${old.id} on docs.`);
      assert.equal((await readDirect("docs", old.id)).status, 404);
      assert.deepEqual(await batches(), ["Batch 1: 5 rows"]);
      assert.deepEqual((await table()).map((r) => r["#"]), ["1", "2", "3", "4", "5"]);
      assert.equal(await shown("showId"), fresh.id);
    });

    await step("another cursor is opened during a read of the old one: the late batch does not land in the new one", async () => {
      await pipeline(byKey, 5);
      const old = await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await page.locator("#lab-cur-delete").focus();
      await opens.release();
      await page.waitForFunction((id) => !labCur.opening && labCur.current.id !== id, old.id);
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-cur-panel", "the focus stays in the panel");
      const rows = await table();
      await reads.release();
      await says(`cursor ${old.id} on docs.`);
      await pause(150);
      assert.deepEqual(await table(), rows);
      assert.equal(await state(), "open");
      assert.equal(await cursorError().isVisible(), false);
      assert.equal((await readDirect("docs", old.id)).status, 404);
      while (await state() === "open") await readNext();
      assert.deepEqual((await table()).map((r) => r.__key).sort(), keys);
    });

    await step("the new cursor cannot be opened: the old one stays and still gives every row once", async () => {
      await pipeline(byKey, 15);
      const { id } = await openCursor();
      await page.fill("#lab-agg-query", "@price:[");
      const from = calls.length;
      await go();
      await sectionError().waitFor();
      assert.match(await sectionError().innerText(), /^InvalidArgument: /);
      assert.equal(await shown("showId"), id);
      assert.equal(made("delete", from).length, 0);
      assert.match(await page.locator("#lab-cur-note").innerText(), /changed the pipeline.*rows of the old pipeline/);
      while (await state() === "open") await readNext();
      assert.deepEqual((await table()).map((r) => r.__key).sort(), keys);
      // Back to its pipeline: the note goes, and a good opening takes the red box away.
      await page.fill("#lab-agg-query", "*");
      assert.equal(await page.locator("#lab-cur-note").isVisible(), false);
      await openCursor();
      assert.equal(await sectionError().isVisible(), false);
    });

    await step("the old cursor cannot be deleted (503): the page says that it may still be open, and until when", async () => {
      await pipeline(byKey, 5);
      await page.fill("#lab-cur-idle", "90000");
      const { id } = await openCursor();
      const deletes = await hold(DELETE, "DELETE");
      const fresh = await openCursor();
      await deletes.arrived;
      await deletes.release(refuse(503, "Unavailable: no pod answered"));
      const left = page.locator("#lab-cur-left");
      await left.waitFor();
      // The pod may have done the delete before the connection to it broke, so a 503 settles nothing.
      assert.equal(await left.innerText(), `Could not tell whether cursor ${id} on docs was deleted (Unavailable: no pod answered). It may still be open, until nobody has read it for 90 seconds.`);
      assert.equal((await readDirect("docs", id)).status, 200, "it is open, as the page says it may be");
      assert.equal(await state(), "open");
      await readNext();
      assert.equal(await shown("showId"), fresh.id);
      assert.equal((await table()).length, 10);
      assert.equal(await left.isVisible(), true);
      await deleteDirect("docs", id);
    });

    await step("the answer to the delete of an old cursor is lost: the page does not claim that it stays open", async () => {
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      const deletes = await hold(DELETE, "DELETE");
      await openCursor();
      await deletes.arrived;
      await deletes.release(lose);
      const left = page.locator("#lab-cur-left");
      await left.waitFor();
      assert.equal((await readDirect("docs", id)).status, 404, "the server did delete it");
      assert.doesNotMatch(await left.innerText(), /It stays open/, "nobody knows whether it was deleted");
      assert.match(await left.innerText(), new RegExp(`^Could not tell whether cursor ${id} on docs was deleted \\(.+\\)\\. It may still be open, until nobody has read it for 300 seconds\\.$`));
      await says(`Perhaps cursor ${id} on docs is still open.`);
    });

    await step("the server refuses to delete the old cursor: the page says that it stays open, and until when", async () => {
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      const deletes = await hold(DELETE, "DELETE");
      await openCursor();
      await deletes.arrived;
      await deletes.release(refuse(400, "InvalidArgument: no"));
      const left = page.locator("#lab-cur-left");
      await left.waitFor();
      assert.equal(await left.innerText(), `Could not delete cursor ${id} on docs (InvalidArgument: no). It stays open until nobody has read it for 300 seconds.`);
      await says(`Could not delete cursor ${id} on docs.`);
      await deleteDirect("docs", id);
    });

    await step("an index full of open cursors: the server's text is shown, and opening works again after one is freed", async () => {
      await pipeline(byKey, 5);
      const body = JSON.parse(await page.locator("#lab-agg-json").textContent());
      const others = [];
      for (;;) {
        const { status, json } = await server("POST", "/api/lab/cursors", body);
        if (status !== 200) { others.error = json.error; break; }
        others.push(json.id);
        assert.ok(others.length <= 128);
      }
      await go();
      await sectionError().waitFor();
      assert.equal(await sectionError().innerText(), others.error);
      assert.doesNotMatch(await said(), /find the step/, "no step is to blame");
      for (const id of others) await deleteDirect("docs", id);
      await openCursor();
      assert.equal(await sectionError().isVisible(), false);
    });

    // ------------------------------------------------------------ cursors that are gone, answers that are lost
    await step("deleted elsewhere: Delete too shows the server's text and the state gone", async () => {
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      assert.equal((await deleteDirect("docs", id)).status, 200);
      const again = await deleteDirect("docs", id);
      await page.locator("#lab-cur-delete").click();
      await settled("gone");
      assert.equal(await cursorError().innerText(), again.json.error);
      assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [true, true]);
      assert.equal((await table()).length, 5);
    });

    await step("a cursor left unread for its idle time is gone; one that is read in time is not", async () => {
      await pipeline(byKey, 5);
      await page.fill("#lab-cur-idle", "1500");
      await openCursor();
      assert.match(await page.locator("#lab-cur-state").innerText(), /nobody reads it for 1\.5 seconds/);
      await readNext();
      assert.equal(await state(), "open");
      await pause(2000);
      await readNext();
      assert.equal(await state(), "gone");
      assert.match(await cursorError().innerText(), /^NotFound: /);
      assert.equal((await table()).length, 10);
      // The same with 1 ms, the least the page takes.
      await page.fill("#lab-cur-idle", "1");
      await openCursor();
      await pause(50);
      await readNext();
      assert.equal(await state(), "gone");
    });

    await step("the cursor's index is dropped, and made again: the read is refused with the server's text", async () => {
      for (const again of [false, true]) {
        const index = { ...FIXED_INDEX, name: "short", prefixes: ["doc:"] };
        await makeIndex(index);
        await page.locator("#dataset-refresh").click();
        await pipeline(byKey, 5, "short");
        // The index may still be reading its documents.
        for (let i = 0; i < 100 && (await documents("short")).length < 40; i += 1) await pause(50);
        await openCursor();
        assert.equal((await server("DELETE", "/api/lab/indexes/short")).status, 200);
        if (again) await makeIndex(index);
        await readNext();
        assert.equal(await state(), "gone", again ? "made again" : "dropped");
        assert.match(await cursorError().innerText(), /^NotFound: /);
        assert.equal((await table()).length, 5);
        if (again) await server("DELETE", "/api/lab/indexes/short");
        await page.locator("#dataset-refresh").click();
        await page.waitForFunction(() => lab.index !== "short");
      }
      await open("docs");
    });

    await step("the answer to a read is lost: the page warns that rows are missing, and never repeats the read by itself", async () => {
      await pipeline(byKey, 5);
      await openCursor();
      const from = calls.length;
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await reads.release(lose);
      await settled("open");
      await pause(200);
      assert.equal(made("read", from).length, 1);
      assert.equal(await cursorError().isVisible(), true);
      assert.match(await page.locator("#lab-cur-gap").innerText(), /missing after batch 1/);
      assert.equal((await table()).length, 5);
      while (await state() === "open") await readNext();
      const got = (await table()).map((r) => r.__key);
      assert.equal(got.length, 35, "the lost batch does not come again");
      assert.equal(new Set(got).size, 35);
      assert.equal(await page.locator("#lab-cur-gap").isVisible(), true, "the warning stays with the rows");
      assert.equal(await cursorError().isVisible(), false);
      await openCursor();
      assert.equal(await page.locator("#lab-cur-gap").isVisible(), false, "a new cursor has no gap");
    });

    await step("the answers to several reads are lost: the warning names every gap once", async () => {
      await pipeline(byKey, 5);
      await openCursor();
      const gap = page.locator("#lab-cur-gap");
      const loseRead = async () => {
        const reads = await hold(READ, "POST");
        await page.locator("#lab-cur-read").click();
        await reads.arrived;
        await reads.release(lose);
        await settled("open");
      };
      await loseRead();
      assert.match(await gap.innerText(), /^Rows can be missing after batch 1: a read failed\./);
      await readNext();
      await loseRead();
      assert.match(await gap.innerText(), /^Rows can be missing after batches 1 and 2: some reads failed\./);
      // Two in a row leave one gap.
      await loseRead();
      assert.match(await gap.innerText(), /^Rows can be missing after batches 1 and 2: /);
      await readNext();
      await loseRead();
      assert.match(await gap.innerText(), /^Rows can be missing after batches 1, 2 and 3: /);
      while (await state() === "open") await readNext();
      assert.equal((await table()).length, 20, "four of the eight batches are lost");
      assert.match(await gap.innerText(), /^Rows can be missing after batches 1, 2 and 3: /, "the warning stays with the rows");
    });

    await step("a read fails with another 400: the cursor is not called gone, can be read on, and the batch is said to be perhaps lost", async () => {
      // Made-up answers: a batch over the playground's limit of 64 MiB, and a pod that failed during the read.
      for (const text of ["OutOfRange: Error, decoded message length too large: found 67108865 bytes, the limit is: 67108864 bytes", "InvalidArgument: the pod that keeps the cursor failed: Timeout expired"]) {
        await pipeline(byKey, 15);
        await openCursor();
        const reads = await hold(READ, "POST");
        await page.locator("#lab-cur-read").click();
        await reads.arrived;
        await reads.release(async (route) => { await route.fetch(); await refuse(400, text)(route); });
        await settled("open");
        assert.equal(await cursorError().innerText(), text);
        assert.equal(await said(), "No batch came. The server's message is in the red box of the cursor.");
        assert.match(await stateLine(), /^Perhaps open The last read failed\. If it took the last batch, the cursor is gone\./);
        assert.match(await page.locator("#lab-cur-gap").innerText(), /^Rows can be missing after batch 1: a read failed\./);
        assert.deepEqual([await off("#lab-cur-read"), await off("#lab-cur-delete")], [false, false]);
        await readNext();
        assert.equal(await state(), "finished");
        assert.equal((await table()).length, 25, "the batch in between is lost");
      }
      // A good read settles that the cursor is open.
      await pipeline(byKey, 5);
      await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await reads.release(lose);
      await settled("open");
      assert.match(await said(), /^No batch came\. The browser's message is in the red box of the cursor\.$/);
      assert.match(await stateLine(), /^Perhaps open /);
      await readNext();
      assert.match(await stateLine(), /^Open /);
    });

    await step("the answer to the last read is lost: the page does not claim that the cursor is open, and the next read finds out", async () => {
      await pipeline(byKey, 25);
      const { id } = await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await reads.release(lose);
      await settled("open");
      assert.equal((await readDirect("docs", id)).status, 404, "that was the last batch");
      assert.equal(await stateLine(), "Perhaps open The last read failed. If it took the last batch, the cursor is gone. Read the next batch or delete the cursor to find out. If it is open, the server drops it when nobody reads it for 300 seconds.");
      await readNext();
      assert.equal(await state(), "gone");
      assert.equal(await page.locator("#lab-cur-gap").isVisible(), true);
    });

    await step("the answer to a delete is lost: the cursor is not called deleted, and the next press finds out", async () => {
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      const deletes = await hold(DELETE, "DELETE");
      await page.locator("#lab-cur-delete").click();
      await deletes.arrived;
      await deletes.release(lose);
      await page.waitForSelector('#lab-cur-panel[aria-busy="false"]');
      assert.equal(await state(), "open");
      assert.equal(await cursorError().isVisible(), true);
      assert.equal((await readDirect("docs", id)).status, 404);
      assert.equal(await said(), "It is not known whether the cursor was deleted. Press Delete cursor again to find out. The browser's message is in the red box of the cursor.");
      assert.equal(await stateLine(), "Perhaps open It is not known whether the cursor was deleted. Press Delete cursor again to find out. If it is open, the server drops it when nobody reads it for 300 seconds.");
      await page.locator("#lab-cur-delete").click();
      await settled("gone");
      assert.equal(await said(), "The server no longer has this cursor. The server's message is in the red box of the cursor.");
      // The pod that keeps the cursor failed: a 400, and as unknown. A plain refusal is certain.
      for (const [text, want] of [["InvalidArgument: the pod that keeps the cursor failed: Timeout expired", "It is not known whether the cursor was deleted. Press Delete cursor again to find out."], ["InvalidArgument: no", "The cursor was not deleted."]]) {
        await openCursor();
        const again = await hold(DELETE, "DELETE");
        await page.locator("#lab-cur-delete").click();
        await again.arrived;
        await again.release(refuse(400, text));
        await settled("open");
        assert.equal(await said(), `${want} The server's message is in the red box of the cursor.`);
        assert.match(await stateLine(), text.endsWith("no") ? /^Open / : /^Perhaps open /);
        await page.locator("#lab-cur-delete").click();
        await settled("deleted");
      }
    });

    await step("the answer to an opening is lost: the page says that a cursor can be open, and for how long", async () => {
      await pipeline(byKey, 5);
      await page.fill("#lab-cur-idle", "2000");
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await opens.release(lose);
      await sectionError().waitFor();
      assert.equal(await goText(), "Open cursor");
      assert.equal(await said(), "The cursor that was being opened may be open. The browser's message is in the red box above; your steps are kept.");
      const left = page.locator("#lab-cur-left");
      assert.match(await left.innerText(), /^Could not tell whether a cursor was opened on docs \(.+\)\. If the server did open one, it drops it when nobody reads it for 2 seconds\.$/);
      // The note outlives the next opening and a switch of the mode, and goes once the idle time is over.
      await openCursor();
      await mode("all");
      assert.equal(await left.isVisible(), true);
      await left.waitFor({ state: "hidden" });
      assert.equal(await left.textContent(), "");
      // The first batch was too long for the playground: the server did open a cursor.
      await mode("cursor");
      const long = await hold(OPEN, "POST");
      await go();
      await long.arrived;
      await long.release(refuse(400, "OutOfRange: Error, decoded message length too large"));
      await says("The cursor that was being opened may be open. The server's message is in the red box above; your steps are kept.");
    });

    await step("the answer to an opening is lost after the mode was switched: the page does not claim that no cursor was opened", async () => {
      await pipeline(byKey, 5);
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await mode("all");
      const late = await said();
      let id;
      await opens.release(async (route) => { id = (await (await route.fetch()).json()).id; await route.abort("connectionreset"); });
      await page.waitForFunction((was) => document.querySelector("#lab-agg-said").textContent !== was, late);
      const text = await said();
      assert.equal((await readDirect("docs", id)).status, 200, "the server did open one");
      await deleteDirect("docs", id);
      assert.notEqual(text, "No cursor was opened.", "the server did open one, and only its idle time ends it");
      assert.equal(text, "The cursor that was being opened may be open.");
      assert.match(await page.locator("#lab-cur-left").innerText(), /^Could not tell whether a cursor was opened on docs \(.+\)\. If the server did open one, it drops it when nobody reads it for 300 seconds\.$/);
    });

    await step("an opening ends after the mode was switched, and nothing is open: the page says why", async () => {
      for (const [count, how, text] of [[5, refuse(400, "InvalidArgument: no"), "No cursor was opened."], [41, undefined, "The cursor that was being opened had only one batch, so there was nothing to delete."]]) {
        await pipeline(byKey, count);
        const opens = await hold(OPEN, "POST");
        await go();
        await opens.arrived;
        await mode("all");
        await opens.release(how);
        await says(text);
        assert.equal(await said(), text);
        assert.equal(await page.locator("#lab-cur-left").isVisible(), false);
      }
    });

    await step("the mode is switched with one cursor open and another being opened: both are gone, and the page keeps no wrong word", async () => {
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      const opens = await hold(OPEN, "POST");
      await go();
      await opens.arrived;
      await mode("all");
      const answered = page.waitForResponse((r) => OPEN.test(r.url()));
      const removed = page.waitForResponse((r) => DELETE.test(r.url()) && !r.url().endsWith(`/${id}`));
      await opens.release();
      const second = (await (await answered).json()).id;
      await removed;
      await pause(150);
      for (const one of [id, second]) assert.equal((await readDirect("docs", one)).status, 404, one);
      assert.equal(await page.locator("#lab-cur-left").isVisible(), false);
      assert.doesNotMatch(await said(), /as soon as the server answers/);
    });

    await step("the mode is switched with one cursor open and another being opened: both outcomes are said, whichever comes first", async () => {
      const waiting = "The cursor that was being opened is deleted as soon as the server answers.";
      for (const first of ["delete", "opening"]) {
        await pipeline(byKey, 5);
        const { id } = await openCursor();
        const opens = await hold(OPEN, "POST");
        const deletes = await hold(new RegExp(`/api/lab/cursors/docs/${id}$`), "DELETE");
        await go();
        await opens.arrived;
        await mode("all");
        await deletes.arrived;
        assert.equal(await said(), waiting);
        const answered = page.waitForResponse((r) => OPEN.test(r.url()));
        if (first === "delete") {
          await deletes.release();
          await says(`Deleted cursor ${id} on docs.`);
          assert.equal(await said(), `Deleted cursor ${id} on docs. ${waiting}`);
          await opens.release();
        } else {
          await opens.release();
        }
        const second = (await (await answered).json()).id;
        await says(`Deleted cursor ${second} on docs.`);
        if (first === "opening") {
          assert.equal(await said(), `Deleted cursor ${second} on docs.`);
          await deletes.release();
          await says(`Deleted cursor ${id} on docs.`);
        }
        assert.equal(await said(), `Deleted cursor ${id} on docs. Deleted cursor ${second} on docs.`, `${first} first`);
      }
      // Both answers are lost: both cursors are named as perhaps open.
      await pipeline(byKey, 5);
      const { id } = await openCursor();
      const opens = await hold(OPEN, "POST");
      const deletes = await hold(DELETE, "DELETE");
      await go();
      await opens.arrived;
      await mode("all");
      await deletes.arrived;
      let second;
      await deletes.release(lose);
      await opens.release(async (route) => { second = (await (await route.fetch()).json()).id; await route.abort("connectionreset"); });
      await says("The cursor that was being opened may be open.");
      assert.equal(await said(), `Perhaps cursor ${id} on docs is still open. The cursor that was being opened may be open.`);
      const left = await page.locator("#lab-cur-left").innerText();
      assert.match(left, new RegExp(`Could not tell whether cursor ${id} on docs was deleted .*Could not tell whether a cursor was opened on docs `));
      await deleteDirect("docs", second);
      // What is said later is not overwritten by an outcome that comes late.
      await pipeline(byKey, 5);
      const again = await hold(OPEN, "POST");
      await go();
      await again.arrived;
      await mode("all");
      await go();
      await says("Done: ");
      const done = await said();
      const gone = page.waitForResponse((r) => DELETE.test(r.url()));
      await again.release();
      await gone;
      await pause(100);
      assert.equal(await said(), done);
    });

    // ------------------------------------------------------------ the form
    await step("the number boxes take whole numbers up to their limits and nothing else, and send nothing wrong", async () => {
      const most = { "lab-cur-count": 1000, "lab-cur-idle": 300000 };
      const usual = { "lab-cur-count": "5", "lab-cur-idle": "300000" };
      await pipeline(byKey, 5);
      for (const [id, top] of Object.entries(most)) {
        const box = page.locator(`#${id}`);
        for (const bad of ["", "0", "-1", "1.5", "1e3", "00", String(top + 1), "99999999999999999999"]) {
          await box.fill(bad);
          const from = calls.length;
          assert.match(await page.locator("#lab-agg-json").textContent(), /^Nothing to send yet: /, `${id} ${bad}`);
          await go();
          await pause(20);
          assert.equal(calls.length, from, `${id} = ${JSON.stringify(bad)} was sent`);
          assert.match(await page.locator("#lab-agg-problem").innerText(), new RegExp(`must be a whole number from 1 to ${top.toLocaleString("en-US")}\\.`));
          assert.equal(await page.evaluate(() => document.activeElement.id), id);
          assert.equal(await box.getAttribute("aria-invalid"), "true");
        }
        // Letters typed by hand: Chromium keeps "e", "+" and "-" in a number box.
        await box.fill("");
        await box.pressSequentially("e-");
        const from = calls.length;
        await go();
        assert.equal(calls.length, from);
        for (const good of ["1", String(top), "007"]) {
          await box.fill(good);
          assert.equal(await page.locator("#lab-agg-problem").isVisible(), false, "the message goes with the edit");
          await openCursor();
          const body = JSON.parse(made("open").at(-1).raw);
          assert.equal(id === "lab-cur-count" ? body.count : body.max_idle_ms, Number(good));
        }
        await box.fill(usual[id]);
      }
    });

    await step("the request that is shown is the one that is sent, byte for byte, in both modes", async () => {
      await pipeline([["load", { name: "price" }], ["apply", { expression: "@price * 2", alias: "zwölf \"x\" \\" }]], 17);
      await page.fill("#lab-cur-idle", "12345");
      const same = async (what) => assert.equal(JSON.stringify(JSON.parse(await page.locator("#lab-agg-json").textContent())), made(what).at(-1).raw);
      await openCursor();
      await same("open");
      const body = JSON.parse(made("open").at(-1).raw);
      assert.deepEqual(Object.keys(body), ["index", "query", "steps", "count", "max_idle_ms"]);
      assert.deepEqual([body.count, body.max_idle_ms], [17, 12345]);
      await mode("all");
      await go();
      await page.waitForSelector("#lab-agg-steps [data-rows]");
      await same("run");
    });

    await step("Enter in a number box opens a cursor; an unfinished step or no step at all sends nothing", async () => {
      await pipeline(byKey, 5);
      let from = calls.length;
      await page.locator("#lab-cur-count").press("Enter");
      await settled("open");
      assert.equal(made("open", from).length, 1);
      const id = await shown("showId");
      await add("filter");
      from = calls.length;
      await go();
      assert.match(await card(1).locator("[data-step-error]").innerText(), /Write the condition/);
      while (await cards()) await card(0).locator("[data-step-remove]").click();
      await go();
      assert.match(await page.locator("#lab-agg-problem").innerText(), /Add a step first/);
      assert.equal(calls.length, from);
      assert.equal(await shown("showId"), id, "the open cursor is not touched");
      await readNext();
      assert.equal((await table()).length, 10);
    });

    await step("the focus goes to the panel when its button turns off, and is not taken from elsewhere", async () => {
      const at = () => page.evaluate(() => document.activeElement.id);
      await pipeline(byKey, 25);
      await openCursor();
      assert.equal(await at(), "lab-agg-go");
      await page.locator("#lab-cur-read").focus();
      await page.keyboard.press("Space");
      await settled("finished");
      assert.equal(await at(), "lab-cur-panel");
      await openCursor();
      await page.locator("#lab-cur-delete").focus();
      await page.keyboard.press("Enter");
      await settled("deleted");
      assert.equal(await at(), "lab-cur-panel");
      // The owner went on typing while the last batch was read.
      await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await page.locator("#lab-agg-query").focus();
      await reads.release();
      await settled("finished");
      assert.equal(await at(), "lab-agg-query");
      // The keyboard alone switches the mode.
      await page.locator("#lab-agg-mode-cursor").focus();
      await page.keyboard.press("ArrowLeft");
      assert.equal(await goText(), "Run pipeline");
      assert.equal(await at(), "lab-agg-mode-all");
      await page.keyboard.press("ArrowRight");
      assert.equal(await goText(), "Open cursor");
    });

    // ------------------------------------------------------------ odd values
    await step("markup in values, names, the id and an error is shown as text", async () => {
      await makeIndex({ name: "odd", prefixes: ["odd:"], fields: [{ name: "title", type: "text" }] });
      const titles = [EVIL, "<b>bold</b>", "a & b &amp; c", "日本語 😀", "\u202Eabc"];
      for (const [i, title] of titles.entries()) await hashSet(grpc, `odd:${i}`, { title });
      await page.locator("#dataset-refresh").click();
      await pipeline([["load", { name: "title" }], ["apply", { expression: "@title", alias: EVIL }]], 2, "odd");
      await openCursor();
      while (await state() === "open") await readNext();
      const rows = await table();
      assert.deepEqual(rows.map((r) => r.title).sort(), [...titles].sort());
      assert.deepEqual(rows.map((r) => r[EVIL]).sort(), [...titles].sort());
      assert.equal(await page.locator("#lab-cur-panel :is(img, td b)").count(), 0);
      await shot("markup");
      // An error text and an index name with markup.
      await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await reads.release(refuse(404, `NotFound: ${EVIL}`));
      await settled("gone");
      assert.equal(await cursorError().innerText(), `NotFound: ${EVIL}`);
      assert.equal(await page.locator("#lab-cur-panel img").count(), 0);
      await open("docs");
    });

    await step("an index whose name needs escaping: the cursor is read and deleted on it", async () => {
      for (const name of ["a/b c?#&%2F", "ключ 😀", "<i>x</i>"]) {
        await makeIndex({ ...FIXED_INDEX, name, prefixes: ["doc:"] });
        try {
          await page.locator("#dataset-refresh").click();
          await pipeline(byKey, 15, name);
          for (let i = 0; i < 100 && (await documents(name)).length < 40; i += 1) await pause(50);
          const { id } = await openCursor();
          assert.equal(await shown("showIndex"), name);
          await readNext();
          assert.equal((await table()).length, 30, name);
          await page.locator("#lab-cur-delete").click();
          await page.waitForSelector('#lab-cur-panel[aria-busy="false"]');
          assert.equal(await state(), "deleted", `${name}: ${await cursorError().innerText()}`);
          assert.equal((await readDirect(name, id)).status, 404, name);
        } finally {
          await dropIndex(name);
          await page.locator("#dataset-refresh").click();
          await page.waitForFunction((was) => lab.index !== was, name);
        }
      }
    });

    await step("an id above 2^53 stays exact in the panel, a read and a delete", async () => {
      const id = "9223372036854775807";
      await pipeline(byKey, 1);
      const answer = (route, body) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
      const row = (n) => [{ name: "__key", value: `k${n}` }];
      const handler = (route) => {
        const what = new URL(route.request().url()).pathname;
        if (route.request().method() === "DELETE") return answer(route, {});
        return answer(route, { id, total: what.endsWith("/read") ? 0 : 3, rows: [row(1)], truncated: false, elapsed_ms: 1 });
      };
      await page.route(/\/api\/lab\/cursors/, handler);
      try {
        await openCursor();
        assert.equal(await shown("showId"), id);
        await readNext();
        assert.deepEqual(JSON.parse(made("read").at(-1).raw), { index: "docs", id });
        assert.equal(await shown("showTotal"), "3");
        await page.locator("#lab-cur-delete").click();
        await settled("deleted");
        assert.equal(made("delete").at(-1).route, `/api/lab/cursors/docs/${id}`);
      } finally {
        await page.unroute(/\/api\/lab\/cursors/, handler);
      }
    });

    // ------------------------------------------------------------ size and looks
    await step("five batches of 1,000 rows: every row once, the new batch in view, the page stays quick", async () => {
      await pipeline(byKey, 1000, "big");
      await openCursor();
      const slowest = [];
      while (await state() === "open") {
        const before = Date.now();
        await readNext();
        slowest.push(Date.now() - before);
        const view = await page.locator("#lab-cur-table").evaluate((wrap) => {
          const [box, head, batch] = [wrap, wrap.querySelector("thead"), wrap.querySelector("tbody:last-child .sl-cur-batch")].map((n) => n.getBoundingClientRect());
          return { top: batch.top - box.top, head: head.height, bottom: box.bottom - batch.bottom, own: wrap.scrollHeight > wrap.clientHeight };
        });
        assert.ok(view.own, "the table scrolls in its own box");
        assert.ok(view.top >= view.head - 2 && view.bottom >= -1, `the line of the new batch is out of view: ${JSON.stringify(view)}`);
      }
      assert.equal((await batches()).length, 6);
      const rows = await page.locator("#lab-cur-table tr[data-row]").evaluateAll((all) => all.map((tr) => [tr.children[0].textContent, tr.children[1].textContent]));
      assert.equal(rows.length, 5000);
      assert.equal(new Set(rows.map((r) => r[1])).size, 5000);
      assert.equal(rows[4999][0], "5,000");
      const typing = await page.evaluate(() => { const box = document.querySelector("#lab-agg-query"); const at = performance.now(); for (let i = 0; i < 20; i += 1) { box.value = `*${" ".repeat(i)}`; box.dispatchEvent(new Event("input", { bubbles: true })); void box.offsetHeight; } return (performance.now() - at) / 20; });
      assert.ok(Math.max(...slowest) < 5000, `the slowest read took ${Math.max(...slowest)} ms`);
      assert.ok(typing < 200, `a key press takes ${typing} ms with 5,000 rows on the page`);
      console.log(`(slowest read ${Math.max(...slowest)} ms, a key press ${typing.toFixed(1)} ms)`);
      await open("docs");
    });

    await step("light and dark: the panel in each state, its notes and the mode switch read at 4.5:1 or more", async () => {
      const probe = () => page.evaluate(() => {
        const g2d = Object.assign(document.createElement("canvas"), { width: 1, height: 1 }).getContext("2d", { willReadFrequently: true });
        const parse = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255]; };
        const over = (top, under) => [0, 1, 2].map((i) => top[i] * top[3] + under[i] * (1 - top[3])).concat(1);
        const lum = (c) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]); };
        const out = [];
        for (const node of document.querySelectorAll("#lab-section-aggregate *")) {
          if (node.offsetParent === null || node.closest(':disabled, [aria-disabled="true"]') || ![...node.childNodes].some((n) => n.nodeType === 3 && n.textContent.trim())) continue;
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
      for (const scheme of ["light", "dark"]) {
        await page.emulateMedia({ colorScheme: scheme });
        for (const look of ["open", "finished", "deleted", "gone"]) {
          await pipeline(byKey, 25);
          const { id } = await openCursor();
          if (look === "finished") await readNext();
          if (look === "deleted") { await page.locator("#lab-cur-delete").click(); await settled("deleted"); }
          if (look === "gone") {
            const reads = await hold(READ, "POST");
            await page.locator("#lab-cur-read").click();
            await reads.arrived;
            await reads.release(lose);
            await settled("open");
            await deleteDirect("docs", id);
            await readNext();
            await page.fill("#lab-agg-query", "x");
            for (const note of ["#lab-cur-gap", "#lab-cur-note", "#lab-cur-error"]) assert.equal(await page.locator(note).isVisible(), true, note);
          }
          assert.equal(await state(), look);
          const found = await probe();
          assert.ok(found.length > 40, `${found.length} texts probed`);
          assert.deepEqual(found.filter((r) => r.ratio < 4.5), [], `${scheme}, ${look}`);
          await shot(`${scheme}-${look}`);
        }
      }
      await page.emulateMedia({ colorScheme: "light" });
      await page.locator("#lab-agg-sum-options").click();
    });

    await step("a 390 px window has no sideways scroll with the panel, long names and values, and an error", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 }, colorScheme: "dark" });
      const small = await phone.newPage();
      small.setDefaultTimeout(10000);
      watch(small);
      const fits = async (what) => assert.deepEqual(await overflowing(small), { scroll: 0, out: [] }, what);
      try {
        await small.goto(url);
        await small.locator("#tab-aggregate").click();
        await pickIndex(small, "docs");
        await small.waitForFunction(() => lab.index === "docs" && labAgg.fields);
        await small.locator('[data-add-step="load"]').click();
        await small.locator('#lab-agg-steps [data-f="all"]').check();
        await small.locator('[data-add-step="apply"]').click();
        await small.locator('#lab-agg-steps [data-f="expression"]').fill("@title");
        await small.locator('#lab-agg-steps [data-f="alias"]').last().fill("w".repeat(200));
        await small.locator("#lab-agg-mode-cursor").check();
        await fits("the mode switch and its boxes");
        await small.locator("#lab-agg-go").click();
        await small.waitForSelector('#lab-cur-panel[data-state="open"]');
        await small.locator("#lab-cur-read").click();
        await small.waitForSelector('#lab-cur-panel[aria-busy="false"]');
        await fits("two batches");
        for (const id of ["#lab-cur-read", "#lab-cur-delete", ".sl-cur-modes label >> nth=0"]) {
          const box = await small.locator(id).boundingBox();
          assert.ok(box.width >= 24 && box.height >= 24, `${id} is ${box.width} x ${box.height}`);
        }
        await small.route(READ, refuse(503, `Unavailable: ${"q".repeat(300)}`));
        await small.locator("#lab-cur-read").click();
        await small.locator("#lab-cur-gap").waitFor();
        await small.locator("#lab-agg-query").fill("y".repeat(300));
        await fits("with an error, a gap and a changed pipeline");
        await small.screenshot({ path: path.join(SHOTS, "lab-cursor-phone-dark.png"), fullPage: true });
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ the other mode
    await step("All rows after a cursor: the same answer, cards and words as before cursor mode was used", async () => {
      await pipeline([], 5);
      await mode("all");
      await page.locator('[data-agg-example="tag-price"]').click();
      const look = async () => {
        const from = calls.length;
        await go();
        await page.waitForFunction(() => /^Done: /.test(document.querySelector("#lab-agg-said").textContent));
        assert.deepEqual(calls.slice(from).map((c) => c.what), ["run"]);
        return { steps: await page.locator("#lab-agg-steps").innerText(), said: await said(), flow: await page.locator("#lab-agg-flow ol").innerText(), raw: made("run").at(-1).raw, json: await page.locator("#lab-agg-json").textContent() };
      };
      const before = await look();
      await mode("cursor");
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      assert.equal(await page.locator("#lab-agg-stale").isVisible(), false);
      await openCursor();
      await readNext();
      await mode("all");
      assert.equal(await page.locator("#lab-cur-panel").count(), 0);
      assert.equal(await page.locator("#lab-cur-options").isVisible(), false);
      assert.deepEqual(await look(), before);
      // An edit marks the rows as old, and the next run finds the step to blame, as before.
      await field(1, "expression").fill("@price >");
      assert.equal(await page.locator("#lab-agg-stale").isVisible(), true);
      await go();
      await page.waitForFunction(() => /^Step 2 /.test(document.querySelector("#lab-agg-said").textContent));
      assert.match(await card(1).locator("[data-step-error]").innerText(), /^InvalidArgument: /);
    });

    await step("a run in one piece whose mode is switched: its late answer shows nothing in cursor mode", async () => {
      await pipeline(byKey, 5);
      await mode("all");
      const runs = await hold(/\/api\/lab\/aggregate$/, "POST");
      await go();
      await runs.arrived;
      await mode("cursor");
      assert.equal(await goText(), "Open cursor");
      await runs.release();
      await pause(200);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      assert.equal(await page.locator("#lab-cur-panel").count(), 0);
      await openCursor();
      assert.equal((await table()).length, 5);
    });

    await step("the cursor stays while another section is open, and with no index chosen", async () => {
      await pipeline(byKey, 5);
      await openCursor();
      const reads = await hold(READ, "POST");
      await page.locator("#lab-cur-read").click();
      await reads.arrived;
      await page.locator("#tab-search").click();
      await reads.release();
      await page.waitForFunction(() => labCur.current.busy === "");
      // Opening a page reads the list of datasets, and the page chooses an index again when a late list arrives.
      // When this step fails, the next one removes the route while a call can still wait here.
      const late = async (route) => { await pause(300); await route.continue().catch(() => {}); };
      await page.route("**/api/datasets", late);
      await page.locator("#tab-aggregate").click();
      await page.waitForFunction(() => labAgg.fields);
      assert.equal((await table()).length, 10);
      await page.evaluate(async () => { await picked.reading; datasetSet(""); });
      await page.unroute("**/api/datasets", late);
      assert.match(await page.locator("#lab-cur-note").innerText(), /^This cursor belongs to docs\. Reading and deleting it still go to docs/);
      assert.equal(await page.locator("#lab-agg-go").isDisabled(), true);
      await readNext();
      assert.equal((await table()).length, 15);
      await page.locator("#dataset-refresh").click();
      await open("docs");
    });

    await step("the page drops the index of its open cursor: the cursor is not called open any more", async () => {
      await makeIndex({ ...FIXED_INDEX, name: "short" });
      await page.locator("#dataset-refresh").click();
      await pipeline(byKey, 5, "short");
      for (let i = 0; i < 100 && (await documents("short")).length < 40; i += 1) await pause(50);
      await openCursor();
      await page.locator("#tab-datasets").click();
      await page.locator("#lab-drop").click();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => !datasetOf("short"));
      await page.locator("#tab-aggregate").click();
      await pause(200);
      assert.equal((await table()).length, 5, "the rows that were read stay");
      const [line, note] = [await stateLine(), await page.locator("#lab-cur-note").innerText()];
      await open("docs");
      assert.match(line, /^Gone The index of this cursor was dropped/, `the page says: ${line} ${note}`);
    });

    await step("the page logged no error besides refused requests, and no markup ran", async () => {
      assert.equal(await page.evaluate(() => window.__xss), undefined);
      assert.deepEqual(unexpected(), []);
    });
  } finally {
    await browser.close();
    child.kill();
  }

  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} cursor edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} cursor edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
