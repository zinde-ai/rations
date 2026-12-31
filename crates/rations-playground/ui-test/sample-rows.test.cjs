// Browser test of the card "Sample rows" of the Datasets page: rows with exactly the fields of the chosen index,
// on a playground of its own that starts without any index. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require("playwright");
const { addRows, createDataset, fillDataset, pickIndex } = require("./picker.cjs");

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

let steps = 0;
async function step(name, fn) {
  steps += 1;
  process.stdout.write(`${String(steps).padStart(2, "0")} ${name} ... `);
  await fn();
  console.log("ok");
}

(async () => {
  assert.ok(BIN, "set PLAYGROUND_BIN to the browser_test_cluster binary");
  const { child, url } = await startServer();
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const post = async (route, body) => {
    const response = await fetch(url + route, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    assert.ok(response.ok, `${route}: ${response.status}`);
    return response.json();
  };
  const make = (name, prefixes, fields, filter = "") => post("/api/lab/indexes", { name, prefixes, fields, filter });
  const refresh = async (name) => {
    await page.locator("#dataset-refresh").click();
    await pickIndex(page, name);
    await page.waitForFunction((n) => lab.index === n && labIdx.details.has(n), name);
  };
  // The names of the fields of every hash under a prefix, each different set once.
  const shapes = async (prefix) => {
    const { keys } = await (await fetch(`${url}/api/lab/keys?limit=500&prefix=${encodeURIComponent(prefix)}`)).json();
    assert.ok(keys.length > 0, `no key under ${prefix}`);
    const all = await Promise.all(keys.map(async ({ key }) => {
      const { fields } = await (await fetch(`${url}/api/lab/documents/${encodeURIComponent(key)}`)).json();
      return JSON.stringify((Array.isArray(fields) ? fields.map((f) => f.name) : Object.keys(fields)).sort());
    }));
    return [...new Set(all)].map((shape) => JSON.parse(shape));
  };
  const shown = () => page.locator("#ds-sample-fields [data-sample-field]").evaluateAll((all) => all.map((node) => node.innerText.replace(/\s+/g, " ")));
  const previewed = (names) => page.waitForFunction((want) => {
    const rows = [...document.querySelectorAll("#ds-sample-preview li")];
    return rows.length === 5 && rows.every((row) => JSON.stringify([...row.querySelectorAll("[data-sample-value]")].map((node) => node.dataset.sampleValue)) === want);
  }, JSON.stringify(names));

  try {
    await step("an index with one field gets rows with one field", async () => {
      await page.goto(`${url}#datasets`);
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#ds-sample-card").isVisible(), false);
      await page.fill("#ds-new-name", "films");
      await page.fill("#ds-new-prefixes", "films:");
      await page.locator('#lab-fields [data-f="name"]').fill("title");
      await page.fill("#ds-new-count", "0");
      await page.locator("#ds-new-go").click();
      await page.waitForFunction(() => lab.index === "films" && !document.querySelector("#ds-sample-card").hidden);
      await page.waitForFunction(() => {
        const { top, bottom } = document.querySelector("#ds-sample-go").getBoundingClientRect();
        return top >= 0 && bottom <= innerHeight;
      });
      assert.deepEqual(await shown(), ["title text"]);
      assert.equal(await page.locator("#ds-sample-prefix").innerText(), "films:");
      await previewed(["title"]);
      await page.screenshot({ path: path.join(SHOTS, "sample-rows.png"), fullPage: true });
      await addRows(page, 60);
      assert.match(await page.locator("#ds-sample-job-text").innerText(), /^seed done · 60 \/ 60/);
      assert.match(await page.locator("#ds-sample-said").innerText(), /^Added 60 documents in \d+ ms\. films now holds 60 documents\.$/);
      assert.deepEqual(await shapes("films:"), [["title"]]);
      const word = (await page.locator('#ds-sample-preview [data-sample-value="title"]').first().innerText()).trim().split(" ").pop();
      await page.locator("#ds-sample-search").click();
      await page.waitForFunction(() => location.hash === "#search?index=films");
      await page.fill("#lab-search-query", word);
      await page.locator("#lab-search-go").click();
      await page.locator("#lab-search-table tbody tr").first().waitFor();
    });

    await step("sample rows follow the chosen index", async () => {
      await make("shops", ["shop:", "store:"], [{ name: "city", type: "tag" }, { name: "stock", type: "numeric" }]);
      await make("every", [], [{ name: "brand", type: "tag", alias: "maker" }], "@brand == 'nobody'");
      await page.locator("#tab-datasets").click();
      await refresh("shops");
      assert.deepEqual(await shown(), ["city tag", "stock numeric"]);
      await previewed(["city", "stock"]);
      assert.equal(await page.locator("#ds-sample-filter").isVisible(), false);
      await page.locator("#ds-sample-prefix").selectOption("store:");
      await addRows(page, 12);
      assert.deepEqual(await shapes("store:"), [["city", "stock"]]);
      // Another seed gives another preview.
      const before = await page.locator("#ds-sample-preview").innerText();
      await page.fill("#ds-sample-seed", "2");
      await page.waitForFunction((old) => document.querySelector("#ds-sample-preview").innerText !== old, before);
      await page.fill("#ds-sample-seed", "1");

      await refresh("every");
      assert.deepEqual(await shown(), ["brand tag"], "the hash field, not the alias");
      await previewed(["brand"]);
      assert.match(await page.locator("#ds-sample-filter").innerText(), /has the filter @brand == 'nobody'/);
      assert.equal(await page.locator("#ds-sample-prefix").inputValue(), "every:");
      await addRows(page, 3);
      assert.match(await page.locator("#ds-sample-said").innerText(), /every now holds 0 documents/);
      assert.deepEqual(await shapes("every:"), [["brand"]]);
      assert.deepEqual(await shapes("films:"), [["title"]], "rows of the other index stay as they are");

      // A field added on this page is in the card and in the next rows.
      await refresh("films");
      await page.locator('#lab-add-fields [data-f="name"]').fill("year");
      await page.locator('#lab-add-fields [data-f="type"]').selectOption("numeric");
      await page.locator("#lab-add-go").click();
      await previewed(["title", "year"]);
      assert.deepEqual(await shown(), ["title text", "year numeric"]);
      await addRows(page, 1);
      assert.deepEqual((await shapes("films:")).sort(), [["title"], ["title", "year"]]);
    });

    await step("any index can be kept busy", async () => {
      const rows = async (prefix) => {
        const { keys } = await (await fetch(`${url}/api/lab/keys?limit=500&prefix=${encodeURIComponent(prefix)}`)).json();
        return new Map(await Promise.all(keys.map(async ({ key }) => {
          const { fields } = await (await fetch(`${url}/api/lab/documents/${encodeURIComponent(key)}`)).json();
          return [key, JSON.stringify(fields)];
        })));
      };
      const run = async (what, amount, said) => {
        await page.fill(`#ds-sample-${what}`, String(amount));
        await page.locator(`#ds-sample-${what}-go`).click();
        await page.waitForFunction((text) => !datasetsPage.busy && document.querySelector("#ds-sample-said").innerText.startsWith(text), said);
      };
      // An index of the user's own, with a row of their own that has a numbered key and one that has not.
      await make("busy", ["busy:"], [{ name: "title", type: "text" }, { name: "stock", type: "numeric" }]);
      for (const key of ["busy:0", "busy:mine"]) {
        const response = await fetch(`${url}/api/lab/documents/${encodeURIComponent(key)}`, { method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ fields: { title: "mine", note: "kept" } }) });
        assert.ok(response.ok);
      }
      await refresh("busy");
      assert.match(await page.locator("#ds-sample-numbered").innerText(), /keys made of the prefix and a number.*your own rows with such keys change and go too/);
      await addRows(page, 19);
      const before = await rows("busy:");
      assert.equal(before.size, 21);
      await run("update", 100, "Changed 20 documents");
      const changed = await rows("busy:");
      assert.equal(changed.get("busy:mine"), before.get("busy:mine"));
      assert.deepEqual([...changed].filter(([key, row]) => row === before.get(key)).map(([key]) => key), ["busy:mine"]);
      assert.match(changed.get("busy:0"), /note[^]*kept/, "other fields stay");
      assert.match(changed.get("busy:0"), /stock/, "every field of the index has a value");
      await run("delete", 15, "Deleted 15 documents");
      const left = await rows("busy:");
      assert.equal(left.size, 6);
      assert.equal(left.get("busy:mine"), before.get("busy:mine"));

      await createDataset(page, { start: "people", name: "folk", prefix: "folk:", count: 40 });
      const folk = await rows("folk:");
      await run("update", 50, "Changed 20 documents");
      assert.equal([...await rows("folk:")].filter(([key, row]) => row !== folk.get(key)).length, 20);
      await run("delete", 10, "Deleted 10 documents");
      await page.waitForFunction(() => document.querySelector("#lab-doc-count").innerText === "30 documents");
      assert.equal((await rows("busy:")).size, 6, "the other index is left alone");
      await page.screenshot({ path: path.join(SHOTS, "sample-rows-busy.png"), fullPage: true });
    });

    await step("an index is not dropped while rows are written", async () => {
      const deletes = [];
      page.on("request", (r) => { if (r.method() === "DELETE" || r.url().includes("drop")) deletes.push(r.url()); });
      const state = () => page.locator("#lab-drop").getAttribute("aria-disabled");
      const open = () => page.locator("#confirm").evaluate((node) => node.open);
      const during = async (route, start) => {
        let arrive;
        let release;
        const arrived = new Promise((resolve) => { arrive = resolve; });
        const gate = new Promise((resolve) => { release = resolve; });
        await page.route(route, async (request) => { arrive(); await gate; await request.continue(); });
        await start();
        await arrived;
        try {
          for (const button of ["#lab-drop", '#ds-list [data-ds^="drop"]']) {
            assert.equal(await page.locator(button).first().getAttribute("aria-disabled"), "true", `${button} during ${route}`);
            // Pressed by script, because Playwright waits for a button that is marked busy.
            await page.locator(button).first().evaluate((node) => node.click());
          }
          // The definition is drawn again while the job runs: the new button is marked too.
          const other = await page.evaluate(() => lab.index);
          await pickIndex(page, other === "films" ? "shops" : "films");
          await page.waitForFunction((name) => lab.index !== name && document.querySelector("#lab-definition h4")?.textContent === lab.index, other);
          assert.equal(await state(), "true", `drawn again during ${route}`);
          await page.locator("#lab-drop").evaluate((node) => node.click());
          await page.waitForTimeout(150);
          assert.equal(await open(), false);
        } finally {
          release();
        }
        await page.waitForFunction(() => !datasetsPage.busy);
        await page.unroute(route);
        assert.equal(await state(), "false");
      };
      await refresh("busy");
      await during("**/generate/load", () => page.locator("#ds-sample-go").click());
      await refresh("busy");
      await during("**/generate/churn", () => page.locator("#ds-sample-update-go").click());
      await fillDataset(page, { name: "made", prefix: "made:", count: 50 });
      await during("**/generate/load", () => page.locator("#ds-new-go").click());
      assert.deepEqual(deletes, []);

      // The job has ended, so it works again.
      await refresh("busy");
      await page.locator("#lab-drop").click();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => !datasetIndexNames().includes("busy") && !labManage.busy);
      assert.equal(deletes.length, 1);
    });

    await step("other fields start a new index", async () => {
      await page.locator("#ds-sample-other").click();
      assert.equal(await page.evaluate(() => document.activeElement.id), "ds-new-start");
      await page.waitForFunction(() => {
        const { top, bottom } = document.querySelector("#ds-new-name").getBoundingClientRect();
        return top >= 0 && bottom <= innerHeight;
      });
    });

    assert.deepEqual(problems, []);
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} sample row steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
