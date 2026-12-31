// Browser test of the warnings in the Aggregate section of the Search lab: a document that lacks a field ends the
// rows, and the page says so next to them, for a whole pipeline (#lab-agg-warnings) and for a cursor's last batch
// (#lab-cur-warnings). It starts its own playground. Run it with `ui-test/run.sh lab-warnings`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const http2 = require("node:http2");
const path = require("node:path");
const { chromium } = require("playwright");
const { pickIndex } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");
const WARNING = "Could not find the value for a parameter name, consider using exists() if applicable for stock";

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

// Writes one hash with the gRPC call HashSet: the lab routes write only whole sample documents.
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
    for (const one of [client, call]) one.on("error", reject);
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

(async () => {
  assert.ok(BIN, "set PLAYGROUND_BIN to the browser_test_cluster binary");
  fs.mkdirSync(SHOTS, { recursive: true });
  const { child, url, grpc } = await startServer();
  const browser = await chromium.launch();
  const page = await (await browser.newContext({ viewport: { width: 1440, height: 1000 } })).newPage();
  page.setDefaultTimeout(10000);
  const problems = [];
  // The browser's own line about a refused request is expected.
  page.on("console", (m) => { if (m.type() === "error" && !/Failed to load resource/.test(m.text())) problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-warnings-${name}.png`), fullPage: true });

  const card = (at) => page.locator("#lab-agg-steps > li").nth(at);
  const cards = () => page.locator("#lab-agg-steps > li").count();
  const mode = (name) => page.locator(`#lab-agg-mode-${name}`).check();
  // A fresh pipeline of these steps over the documents of `query`, read in this mode.
  const pipeline = async (how, query, all) => {
    await mode("all");
    while (await cards()) await card(0).locator("[data-step-remove]").click();
    await page.fill("#lab-agg-query", query);
    for (const [kind, values] of all) {
      await page.locator(`[data-add-step="${kind}"]`).click();
      const at = (await cards()) - 1;
      for (const [name, value] of Object.entries(values)) await card(at).locator(`[data-f="${name}"]`).first().fill(value);
    }
    await mode(how);
  };
  const run = async () => {
    await page.locator("#lab-agg-go").click();
    await page.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Run pipeline");
  };
  const openCursor = async (count) => {
    await page.fill("#lab-cur-count", String(count));
    await page.locator("#lab-agg-go").click();
    await page.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Open cursor");
  };
  const readNext = async () => {
    await page.locator("#lab-cur-read").click();
    await page.waitForSelector('#lab-cur-panel[aria-busy="false"]');
  };
  const badge = (at) => card(at).locator("[data-rows] > summary .tag").innerText();
  const stepErrors = () => page.locator("#lab-agg-steps > li").evaluateAll((all) => all.map((n) => { const e = n.querySelector("[data-step-error]"); return e.hidden ? "" : e.textContent; }));
  const sectionError = () => page.locator("#lab-section-aggregate .sl-error").isVisible();
  const state = () => page.locator("#lab-cur-panel").getAttribute("data-state");
  const cursorRows = () => page.locator("#lab-cur-table tr[data-row]").count();
  const warned = async (id) => {
    const box = page.locator(id);
    assert.equal(await box.isVisible(), true, `${id} is shown`);
    const text = await box.innerText();
    assert.ok(text.includes(WARNING), `the server's text: ${text}`);
    assert.ok(text.includes("exists(@stock)"), `the hint names the guard: ${text}`);
  };
  const quiet = async (id) => assert.equal(await page.locator(id).isVisible(), false, `${id} is not shown`);

  const sort = ["sort_by", { field: "price" }];
  const double = ["apply", { expression: "@stock * 2", alias: "double" }];
  const guarded = ["filter", { expression: "exists(@stock) && @stock > 1" }];

  try {
    await page.goto(url);
    // Six documents by price; the fourth has no stock.
    const made = await fetch(new URL("/api/lab/indexes", url), {
      method: "POST",
      headers: { "x-playground": "1", "content-type": "application/json" },
      body: JSON.stringify({ name: "gaps", prefixes: ["gaps:"], fields: ["price", "stock"].map((name) => ({ name, type: "numeric", sortable: true })) }),
    });
    assert.equal(made.status, 201);
    for (let n = 0; n < 6; n += 1) await hashSet(grpc, `gaps:${n}`, n === 3 ? { price: String(n) } : { price: String(n), stock: "10" });
    await page.locator("#tab-datasets").click();
    await page.locator("#dataset-refresh").click();
    await page.locator("#tab-aggregate").click();
    await pickIndex(page, "gaps");
    await page.waitForFunction(() => lab.index === "gaps" && labAgg.fields);

    await step("a missing field shows a warning next to the rows, and a guard takes it away", async () => {
      await pipeline("all", "*", [sort, double]);
      await run();
      assert.equal(await badge(1), "3 rows");
      await warned("#lab-agg-warnings");
      assert.equal(await sectionError(), false);
      assert.deepEqual(await stepErrors(), ["", ""]);
      await shot("rows");
      await pipeline("all", "*", [sort, guarded]);
      await run();
      assert.equal(await badge(1), "5 rows");
      await quiet("#lab-agg-warnings");
    });

    await step("a missing field shows a warning when no row is left", async () => {
      await pipeline("all", "@price:[3 3]", [sort, double]);
      await run();
      assert.match(await card(1).innerText(), /No rows are left after this step/i);
      await warned("#lab-agg-warnings");
      assert.equal(await sectionError(), false);
      assert.deepEqual(await stepErrors(), ["", ""]);
      await shot("no-row");
    });

    await step("a sort or group after the missing field is refused, on the step that reads the field", async () => {
      const none = ["filter", { expression: "@double > 100" }];
      for (const steps of [[double, sort], [double, ["group_by", {}]], [double, none, sort]]) {
        await pipeline("all", "*", [["load", { name: "stock" }], ...steps]);
        await run();
        const errors = await stepErrors();
        assert.ok(errors[1].includes(WARNING), `${JSON.stringify(steps)}: ${JSON.stringify(errors)}`);
        assert.deepEqual(errors.filter((text) => text !== "").length, 1);
        await quiet("#lab-agg-warnings");
      }
    });

    await step("a cursor shows the warning with its last batch, which is empty, and has ended", async () => {
      await pipeline("cursor", "*", [sort, double]);
      await openCursor(3);
      assert.equal(await state(), "open");
      await quiet("#lab-cur-warnings");
      await readNext();
      assert.equal(await state(), "finished");
      await warned("#lab-cur-warnings");
      assert.equal(await cursorRows(), 3, "the rows read before stay");
      await quiet("#lab-cur-error");
      await quiet("#lab-cur-gap");
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      await shot("cursor");
    });

    await step("a cursor whose first batch is the last shows the warning, with rows and without", async () => {
      for (const [query, rows] of [["*", 3], ["@price:[3 3]", 0]]) {
        await pipeline("cursor", query, [sort, double]);
        await openCursor(5);
        assert.equal(await sectionError(), false);
        assert.equal(await state(), "finished");
        assert.equal(await cursorRows(), rows);
        await warned("#lab-cur-warnings");
      }
      await pipeline("cursor", "*", [sort, guarded]);
      await openCursor(9);
      assert.equal(await state(), "finished");
      await quiet("#lab-cur-warnings");
    });

    await step("the page had no error of its own", async () => assert.deepEqual(problems, []));
  } finally {
    await browser.close();
    child.removeAllListeners("exit");
    child.kill();
  }
  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} steps passed`);
})().catch((error) => { console.error(error); process.exit(1); });
