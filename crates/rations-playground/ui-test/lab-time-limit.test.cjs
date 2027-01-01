// Browser test of the time limit on the Search and the Aggregate page: what the page says when the server stopped a
// query at its `timeout_ms`, and that an empty time limit sends none. The failing answers are faked, because whether a
// real query passes a tiny limit depends on the speed of the machine. It starts its own playground. Run it with
// `ui-test/run.sh lab-time-limit`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { pickIndex } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");
const STOPPED = "DeadlineExceeded: the query did not finish within its timeout_ms of 5";
// Failures that are not about the time limit of the query. The last one only names it.
const OTHERS = [
  [504, "DeadlineExceeded: Timeout expired"],
  [503, "Unavailable: try later"],
  [400, "InvalidArgument: timeout_ms is too large"],
];

function startServer() {
  return new Promise((resolve, reject) => {
    const child = spawn(BIN, ["127.0.0.1:0"], { stdio: ["ignore", "pipe", "inherit"] });
    let out = "";
    child.stdout.on("data", (chunk) => {
      out += chunk;
      const found = out.match(/listening on (http:\/\/\S+)\n/);
      if (found) resolve({ child, url: found[1] });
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
  const page = await (await browser.newContext({ viewport: { width: 1440, height: 1000 } })).newPage();
  page.setDefaultTimeout(10000);
  const problems = [];
  // The browser's own line about a refused request is expected.
  page.on("console", (m) => { if (m.type() === "error" && !/Failed to load resource/.test(m.text())) problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-time-limit-${name}.png`), fullPage: true });

  const redBox = (section) => page.locator(`#lab-section-${section} .sl-error`);
  // Presses the button of the section and waits for the end of the run; resolves with the body of its request.
  const run = async (section) => {
    const [button, label] = section === "search" ? ["#lab-search-go", "Search"] : ["#lab-agg-go", "Run pipeline"];
    const [request] = await Promise.all([
      page.waitForRequest((r) => r.method() === "POST" && new URL(r.url()).pathname === `/api/lab/${section}`),
      page.locator(button).click(),
    ]);
    await page.waitForFunction(([at, text]) => document.querySelector(at).textContent === text, [button, label]);
    return JSON.parse(request.postData());
  };
  // A run whose every request gets this failure.
  const fail = async (section, status, error) => {
    const route = `**/api/lab/${section}`;
    await page.route(route, (r) => r.fulfill({ status, contentType: "application/json", body: JSON.stringify({ error }) }));
    try { await run(section); } finally { await page.unroute(route); }
    assert.equal(await redBox(section).isVisible(), true);
    assert.equal(await redBox(section).innerText(), error, "the server's error, unchanged");
  };
  // An empty input sends no limit, whether it was touched or not.
  const sendsNone = async (section, input) => {
    const bare = async (when) => {
      assert.equal(await page.locator(input).inputValue(), "");
      const body = await run(section);
      assert.equal("timeout_ms" in body, false, `${when}: ${JSON.stringify(body)}`);
      assert.equal(await redBox(section).isVisible(), false, when);
    };
    await bare("never touched");
    await page.fill(input, "60000");
    assert.strictEqual((await run(section)).timeout_ms, 60000);
    await page.fill(input, "");
    await bare("typed and cleared");
  };

  try {
    await page.goto(url);
    const made = await fetch(new URL("/api/lab/indexes", url), {
      method: "POST",
      headers: { "x-playground": "1", "content-type": "application/json" },
      body: JSON.stringify({ name: "limits", prefixes: ["limits:"], fields: [{ name: "price", type: "numeric", sortable: true }] }),
    });
    assert.equal(made.status, 201);
    await page.locator("#tab-datasets").click();
    await page.locator("#dataset-refresh").click();
    await page.locator("#tab-search").click();
    await pickIndex(page, "limits");
    await page.waitForFunction(() => lab.index === "limits");

    // ------------------------------------------------------------ Search
    const failed = page.locator('#lab-search-results [data-state="failed"]');
    await page.fill("#lab-search-query", "*");
    await step("Search: an empty time limit sends none", () => sendsNone("search", "#lab-search-timeout"));

    await step("Search: a search past its limit was stopped, and the limit is what to change", async () => {
      await page.fill("#lab-search-timeout", "5");
      await fail("search", 504, STOPPED);
      const text = await failed.innerText();
      assert.match(text, /The search was stopped at its time limit/);
      assert.match(text, /raise or clear the time limit and search again/);
      assert.doesNotMatch(text, /did not run|fix the query/);
      await shot("search");
    });

    await step("Search: any other failure did not run", async () => {
      for (const [status, error] of OTHERS) {
        await fail("search", status, error);
        const text = await failed.innerText();
        assert.match(text, /The search did not run/, error);
        assert.match(text, /fix the query and search again/, error);
        assert.doesNotMatch(text, /time limit/, error);
      }
    });

    // ------------------------------------------------------------ Aggregate
    await page.locator("#tab-aggregate").click();
    await page.waitForFunction(() => lab.index === "limits" && labAgg.fields);
    const said = () => page.locator("#lab-agg-said").innerText();
    const cards = () => page.locator("#lab-agg-steps > li").count();
    while (await cards()) await page.locator("#lab-agg-steps > li [data-step-remove]").first().click();
    await page.fill("#lab-agg-query", "*");
    await page.locator('[data-add-step="load"]').click();
    await page.locator('#lab-agg-steps > li [data-f="name"]').first().fill("price");

    // The time limit is in the folded options.
    await page.locator("#lab-section-aggregate details:has(#lab-agg-timeout) > summary").click();

    await step("Aggregate: an empty time limit sends none", () => sendsNone("aggregate", "#lab-agg-timeout"));

    await step("Aggregate: a pipeline past its limit was stopped, and the limit is what to change", async () => {
      await page.fill("#lab-agg-timeout", "5");
      await fail("aggregate", 504, STOPPED);
      assert.equal(await said(), "The pipeline was stopped at its time limit. The server's message is in the red box above; "
        + "raise or clear the time limit and run it again. Your steps are kept.");
      assert.equal(await cards(), 1, "the steps are kept");
      await shot("aggregate");
    });

    await step("Aggregate: any other failure did not run", async () => {
      for (const [status, error] of OTHERS) {
        await fail("aggregate", status, error);
        assert.equal(await said(), "The pipeline did not run. The server's message is in the red box above; your steps are kept.", error);
      }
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
