// Browser test of the local playground (`examples/local.rs`, what `make playground-local` starts): one real
// rations server and no cluster. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_LOCAL_BIN (path of the local example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { addRows, createDataset } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_LOCAL_BIN;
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

let steps = 0;
async function step(name, fn) {
  steps += 1;
  process.stdout.write(`${String(steps).padStart(2, "0")} ${name} ... `);
  await fn();
  console.log("ok");
}

(async () => {
  assert.ok(BIN, "set PLAYGROUND_LOCAL_BIN to the local example binary");
  fs.mkdirSync(SHOTS, { recursive: true });
  const { child, url } = await startServer();
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
  const problems = [];
  const asked = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  page.on("request", (r) => asked.push(new URL(r.url()).pathname));
  const docs = async (index) => (await (await fetch(`${url}/api/lab/indexes/${index}`)).json()).num_docs;
  // All text of the page, what is hidden and what a tooltip says too.
  const noClusterText = async (where) => {
    const text = await page.evaluate(() => {
      const body = document.body.cloneNode(true);
      for (const script of body.querySelectorAll("script")) script.remove();
      return [body.textContent, ...[...body.querySelectorAll("[title], [aria-label]")].map((n) => `${n.title} ${n.getAttribute("aria-label")}`)].join("\n");
    });
    assert.doesNotMatch(text, /\bpods?\b|failover|cluster|\bleaders?\b|kubernetes|minikube|minio|\bS3\b|timeline|overview|\breplicas?\b|\bmaster\b|\blag\b|\bpartitions?\b|\bp\d+ gen\b/i, where);
  };

  try {
    await step("the local playground shows only what is real", async () => {
      await page.goto(url);
      await page.waitForFunction(() => document.querySelector("#conn").textContent === "connected");
      assert.equal(await page.locator("#panel-datasets").isVisible(), true);
      assert.equal(await page.evaluate(() => location.hash), "#datasets");
      assert.deepEqual(await page.locator(".tab").evaluateAll((all) => all.map((tab) => tab.dataset.tab)), ["datasets", "documents", "search", "aggregate", "suggestions", "analyzer"]);
      assert.equal(await page.locator('.tab[aria-selected="true"]').getAttribute("data-tab"), "datasets");
      assert.match(await page.locator("footer").innerText(), /No authentication[^]*your own machine/);
      await noClusterText("at the start");

      await createDataset(page, { start: "logs", count: 200 });
      assert.equal(await docs("logs"), 200);
      await addRows(page, 50);
      assert.equal(await docs("logs"), 250);
      const said = (text) => page.waitForFunction((want) => document.querySelector("#ds-sample-said").innerText.startsWith(want) && !datasetsPage.busy, text);
      await page.locator("#ds-sample-update-go").click();
      await said("Changed ");
      await page.fill("#ds-sample-delete", "30");
      await page.locator("#ds-sample-delete-go").click();
      await said("Deleted 30 documents");
      assert.equal(await docs("logs"), 220);
      await page.screenshot({ path: path.join(SHOTS, "local-datasets.png"), fullPage: true });

      for (const name of ["documents", "aggregate", "suggestions", "analyzer", "search"]) {
        await page.locator(`#tab-${name}`).click();
        assert.equal(await page.locator(`#panel-${name}`).isVisible(), true);
        await noClusterText(name);
      }
      await page.fill("#lab-search-query", "*");
      await page.locator("#lab-search-go").click();
      await page.locator("#lab-search-table tbody tr[data-key]").first().waitFor();
      await noClusterText("search results");
      await page.locator("#lab-search-table [data-open-record]").first().click();
      await page.locator("#record-tools").waitFor();
      await noClusterText("a record");
      await page.screenshot({ path: path.join(SHOTS, "local-record.png"), fullPage: true });
      await page.locator("#record-close").click();
      await page.locator("#search-way-form").check();
      await page.locator("#q-run").click();
      await page.locator("#res-total").waitFor();
      await noClusterText("the form and its result");
      await page.screenshot({ path: path.join(SHOTS, "local-form.png"), fullPage: true });

      // The address of the Overview page leads to Datasets, typed by hand and on a fresh visit.
      await page.evaluate(() => { location.hash = "#cluster"; });
      await page.waitForFunction(() => location.hash === "#datasets?index=logs");
      assert.equal(await page.locator("#panel-datasets").isVisible(), true);
      await page.goto("about:blank");
      await page.goto(`${url}/#cluster`);
      await page.waitForFunction(() => location.hash === "#datasets?index=logs");
      assert.equal(await page.locator("#panel-datasets").isVisible(), true);

      // Longer than the poll of the Overview page, which asks every second.
      await page.waitForTimeout(1500);
      assert.deepEqual(asked.filter((route) => /^\/api\/(cluster|events|actions)/.test(route)), []);
      assert.deepEqual(problems, []);
    });

    await step("the connection shows when the server is gone", async () => {
      child.removeAllListeners("exit");
      child.kill();
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#conn").textContent === "no connection");
    });
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} steps passed; screenshots in ${SHOTS}`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
