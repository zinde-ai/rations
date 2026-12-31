// Edge-case browser test of the cards "New dataset" and "Sample rows" of the Datasets page: odd counts, repeated
// clicks, an index with no or several prefixes, a name that is taken, an index dropped behind the page, server
// errors, keyboard use, dark mode, a phone-width window. It starts its own playground (fresh, no indexes). Run it
// with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { createDataset, fillDataset, pickIndex, writeFixed } = require("./picker.cjs");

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
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-example-${name}.png`) });
  // Only the browser's own line about a refused request is expected; anything else is a problem.
  const unexpected = () => problems.filter((p) => !/Failed to load resource/.test(p));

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
  const makeIndex = async (name, prefixes, fields) => {
    const made = await server("POST", "/api/lab/indexes", { name, prefixes, fields: fields || [{ name: "title", type: "text" }] });
    assert.equal(made.status, 201, JSON.stringify(made.json));
  };
  const dropAll = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}?delete_documents=true`);
    assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names, [], "the test could not empty the server");
  };
  const docCount = async (name) => (await server("GET", `/api/lab/indexes/${encodeURIComponent(name)}`)).json.num_docs;
  const refresh = async () => {
    await page.locator("#dataset-refresh").click();
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(150);
  };
  // Starts from nothing: drops every index, reloads the page's list.
  const reset = async () => {
    await dropAll();
    await page.unrouteAll({ behavior: "wait" });
    await refresh();
  };
  // Records the bodies of the POSTs to a path while `fn` runs.
  const watching = async (suffix, fn) => {
    const seen = [];
    const watch = (r) => { if (r.method() === "POST" && r.url().endsWith(suffix)) seen.push(r.postDataJSON()); };
    page.on("request", watch);
    try { await fn(); } finally { page.off("request", watch); }
    return seen;
  };
  const text = (id) => page.locator(`#${id}`).innerText();
  // Types into a number box what the keyboard could not (a number box drops text that is no number).
  const type = (id, value) => page.evaluate(([i, v]) => { const box = document.getElementById(i); box.value = v; box.dispatchEvent(new Event("input", { bubbles: true })); }, [id, value]);
  const wrote = (n) => page.waitForFunction((k) => new RegExp(`^Wrote ${k} document`).test(document.querySelector("#ds-new-said").innerText) && !datasetsPage.busy, n);
  const added = (n) => page.waitForFunction((k) => new RegExp(`^Added ${k} document`).test(document.querySelector("#ds-sample-said").innerText) && !datasetsPage.busy, n);
  const idle = () => page.waitForFunction(() => !datasetsPage.busy);
  // Holds back every POST to a path for a while, so that something can happen meanwhile.
  const slow = (glob, ms) => page.route(glob, async (route) => {
    if (route.request().method() === "POST") await new Promise((r) => setTimeout(r, ms));
    await route.continue();
  });
  const answer = (glob, status, body) => page.route(glob, (route) => (route.request().method() === "POST" || status >= 500
    ? route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) })
    : route.continue()));
  // Holds back every POST to a path until the function it resolves with is called.
  const hold = async (glob) => {
    let release;
    const until = new Promise((r) => { release = r; });
    await page.route(glob, async (route) => { await until; await route.continue(); });
    return release;
  };
  const DROP = "**/api/datasets/drop";
  const GO = ["ds-new-go", "ds-sample-go", "ds-sample-update-go", "ds-sample-delete-go"];
  const managed = () => page.waitForFunction(() => !labManage.busy);
  const dropDataset = async (label) => {
    await page.locator(`#ds-list [data-ds="drop ${label}"]`).click();
    await page.locator("#confirm-ok").click();
  };
  const CHURN = "**/generate/churn";
  const LOAD = "**/generate/load";
  const add = async (count) => {
    await page.fill("#ds-sample-count", String(count));
    await page.locator("#ds-sample-go").click();
  };
  const errorBox = () => page.locator("#lab-section-indexes .sl-error");
  const overflowing = () => page.evaluate(() => {
    const limit = document.documentElement.clientWidth;
    return {
      scroll: document.documentElement.scrollWidth - limit,
      out: [...document.querySelectorAll("#lab-pages *, #picker-bar *")].filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
        .slice(0, 5).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className} right=${Math.round(n.getBoundingClientRect().right)}`),
    };
  });

  try {
    await page.goto(url);
    await page.locator("#tab-datasets").click();
    await page.waitForFunction(() => document.querySelector("#dataset-count")?.innerText !== "");

    await step("fresh page: the form starts with one empty field, and there is no index to keep busy", async () => {
      await page.locator('#ds-new-start option[value="people"]').waitFor({ state: "attached" });
      assert.deepEqual(await page.locator("#ds-new-start option").evaluateAll((all) => all.map((o) => o.value)), ["", "articles", "logs", "people"]);
      for (const id of ["start", "name", "prefixes", "filter"]) assert.equal(await page.locator(`#ds-new-${id}`).inputValue(), "", id);
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 1);
      assert.equal(await page.locator("#ds-new-count").inputValue(), "1000");
      assert.equal(await page.locator("#ds-sample-card").isVisible(), false);
      for (const id of ["ds-new-problem", "ds-new-note", "ds-new-schemas", "ds-new-said", "ds-new-job"]) assert.equal(await page.locator(`#${id}`).isVisible(), false, id);
      assert.match(await text("ds-list"), /No dataset yet/);
    });

    await step("the name and the prefix follow the start and the name until they are typed", async () => {
      const both = async () => [await page.locator("#ds-new-name").inputValue(), await page.locator("#ds-new-prefixes").inputValue()];
      await page.locator("#ds-new-start").selectOption("logs");
      assert.deepEqual(await both(), ["logs", "logs:"]);
      await page.fill("#ds-new-name", "mine");
      assert.deepEqual(await both(), ["mine", "mine:"]);
      await page.fill("#ds-new-prefixes", "x:");
      await page.locator("#ds-new-start").selectOption("people");
      assert.deepEqual(await both(), ["mine", "x:"]);
      await page.fill("#ds-new-name", "");
      await page.fill("#ds-new-prefixes", "");
      assert.deepEqual(await both(), ["", ""], "an emptied box stays empty");
      await page.locator("#ds-new-start").selectOption("articles");
      assert.deepEqual(await both(), ["articles", "articles:"]);
      await page.fill("#ds-new-prefixes", "");
      await page.fill("#ds-new-name", "all of it");
      assert.deepEqual(await both(), ["all of it", ""], "an emptied prefix means every hash and stays");
      await page.fill("#ds-new-name", "");
      await page.locator("#ds-new-start").selectOption("");
      assert.deepEqual(await both(), ["", ""]);
    });

    await step("count 1 writes one document, and the text says document, not documents", async () => {
      const sent = await watching("/generate/load", () => createDataset(page, { name: "docs", prefix: "doc:", count: 1 }));
      assert.deepEqual(sent, [{ index: "docs", prefix: "doc:", count: 1, seed: 1 }]);
      assert.match(await text("ds-new-said"), /^Wrote 1 document in \d+ ms\. Their keys start with doc:\. docs now holds 1 document\.$/);
      assert.equal(await docCount("docs"), 1);
      assert.match(await text("lab-doc-count"), /^1 document$/);
    });

    await step("5000 documents: the counts read with thousands separators everywhere", async () => {
      await createDataset(page, { name: "five", prefix: "five:", count: 5000 });
      assert.equal(await docCount("five"), 5000);
      assert.match(await text("ds-new-said"), /^Wrote 5,000 documents .*Their keys start with five:/);
      assert.match(await text("lab-doc-count"), /^5,000 documents$/);
      assert.match(await page.locator('#lab-index-list .sl-index[data-index="five"]').innerText(), /5,000 documents/);
      assert.match(await page.locator('#ds-list [data-dataset="five:"]').innerText(), /five · 5,000 documents/);
    });

    await step("rows under a prefix that is used: the form says so, those already there stay and the new ones come after them", async () => {
      await fillDataset(page, { name: "again", prefix: "five:", count: 20 });
      assert.match(await text("ds-new-note"), /In use already \(five:\)/);
      await createDataset(page, {});
      assert.equal(await docCount("five"), 5020);
      assert.equal(await docCount("again"), 5020);
      await page.fill("#ds-new-prefixes", "free:");
      assert.equal(await page.locator("#ds-new-note").isVisible(), false);
    });

    await step("more than 10,000 documents are written in the background, with a bar that moves to the end", async () => {
      await createDataset(page, { name: "big", prefix: "big:", count: 12000 });
      assert.match(await text("ds-new-job-text"), /^seed done · 12,000 \/ 12,000/);
      assert.equal(await page.locator("#ds-new-job-bar").evaluate((n) => n.style.width), "100%");
      assert.equal(await docCount("big"), 12000);
    });

    await step("counts 5000001, huge, empty, blanks, text, decimal, negative and exponent are refused before any request", async () => {
      const bad = ["5000001", "99999999999999999999", "", "   ", "abc", "10.5", "-3", "1e3", "٣", "0x10", "1,000", "+5"];
      const sent = [];
      const watch = (r) => { if (r.method() !== "GET" && !r.url().endsWith("/preview")) sent.push(r.url()); };
      page.on("request", watch);
      await fillDataset(page, { name: "bad", prefix: "bad:" });
      for (const value of bad) {
        await type("ds-new-count", value);
        await page.locator("#ds-new-go").click();
        assert.match(await text("ds-new-problem"), /whole number from 0 to 5,000,000/, `no problem shown for ${JSON.stringify(value)}`);
        assert.equal(await page.locator("#ds-new-count").getAttribute("aria-invalid"), "true", `aria-invalid for ${JSON.stringify(value)}`);
        assert.equal(await page.locator("#ds-new-said").isVisible(), false);
        await type("ds-sample-count", value === bad[0] ? "0" : value);
        await page.locator("#ds-sample-go").click();
        assert.match(await text("ds-sample-problem"), /whole number from 1 to 5,000,000/, `sample: no problem shown for ${JSON.stringify(value)}`);
      }
      await page.fill("#ds-sample-update", "101");
      await page.locator("#ds-sample-update-go").click();
      assert.match(await text("ds-sample-problem"), /share must be a whole number from 1 to 100/);
      await page.fill("#ds-sample-update", "10");
      await type("ds-new-count", "5");
      for (const [id, value, said] of [["ds-new-seed", "-1", /seed must be/], ["ds-new-name", "", /a name/], ["ds-new-name", "..", /cannot be \. or \.\./]]) {
        const before = await page.locator(`#${id}`).inputValue();
        await type(id, value);
        if (id === "ds-new-name") await type("ds-new-prefixes", "bad:");
        await page.locator("#ds-new-go").click();
        assert.match(await text("ds-new-problem"), said);
        await type(id, before);
      }
      // An index over every hash needs a prefix for the keys of its rows.
      await page.fill("#ds-new-prefixes", " ");
      assert.equal(await page.locator("#ds-new-prefix").inputValue(), "bad:", "it follows the name");
      await page.fill("#ds-new-prefix", " ");
      await page.locator("#ds-new-go").click();
      assert.match(await text("ds-new-problem"), /a prefix/);
      await page.fill("#ds-new-prefixes", "bad:");
      await page.waitForTimeout(200);
      page.off("request", watch);
      assert.deepEqual(sent, []);
      assert.equal(await errorBox().isVisible(), false);
      await shot("refused");
      // A good value clears the problem.
      await createDataset(page, { name: "good", prefix: "good:", count: 3 });
      assert.equal(await page.locator("#ds-new-problem").isVisible(), false);
      assert.equal(await page.locator("#ds-new-count").getAttribute("aria-invalid"), "false");
    });

    await step("a leading zero is read as the number it is, and the most the server takes is sent", async () => {
      await type("ds-new-count", "007");
      const sent = await watching("/generate/load", async () => {
        await createDataset(page, { name: "seven", prefix: "seven:" });
        await answer(LOAD, 200, { id: 1, kind: "seed", state: "done", done: 5000000, total: 5000000, records_per_sec: 1, elapsed_ms: 1 });
        await createDataset(page, { name: "most", prefix: "most:", count: 5000000, seed: 9 });
      });
      assert.deepEqual(sent, [{ index: "seven", prefix: "seven:", count: 7, seed: 1 }, { index: "most", prefix: "most:", count: 5000000, seed: 9 }]);
      await page.fill("#ds-new-seed", "1");
      await reset();
    });

    // ------------------------------------------------------------ repeated clicks
    await step("double-clicking Create dataset sends one create and one seed", async () => {
      await slow("**/api/lab/indexes", 400);
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 50 });
      let seeds;
      const posts = await watching("/api/lab/indexes", async () => {
        seeds = await watching("/generate/load", async () => {
          await page.locator("#ds-new-go").dblclick();
          await wrote(50);
          await page.waitForTimeout(500);
        });
      });
      await page.unrouteAll({ behavior: "wait" });
      assert.equal(posts.length, 1, `${posts.length} creates for one double-click`);
      assert.equal(seeds.length, 1);
      assert.equal(await errorBox().isVisible(), false, "the second press failed");
      assert.equal(await page.locator("#ds-new-go").getAttribute("aria-disabled"), "false");
    });

    await step("double-clicking Add documents adds once", async () => {
      await slow(LOAD, 400);
      const sent = await watching("/generate/load", async () => {
        await page.fill("#ds-sample-count", "50");
        await page.locator("#ds-sample-go").dblclick();
        await added(50);
        await page.waitForTimeout(500);
      });
      await page.unrouteAll({ behavior: "wait" });
      assert.deepEqual(sent, [{ index: "docs", prefix: "doc:", count: 50, seed: 1 }]);
      assert.equal(await docCount("docs"), 100);
      assert.equal(await page.locator("#ds-sample-go").getAttribute("aria-disabled"), "false");
    });

    await step("while a write is open the other buttons and Enter do nothing, and the cards say they are busy", async () => {
      await slow(LOAD, 600);
      const creates = await watching("/api/lab/indexes", async () => {
        const churns = await watching("/churn", async () => {
          const writes = await watching("/generate/load", async () => {
            await page.locator("#ds-sample-go").click();
            for (const id of ["ds-new-card", "ds-sample-card"]) assert.equal(await page.locator(`#${id}`).getAttribute("aria-busy"), "true", id);
            // Pressed by script, because Playwright waits for a button that is marked busy.
            await page.evaluate(() => { for (const want of ["#ds-new-go", "#ds-sample-delete-go", '#ds-list [data-ds^="drop"]']) document.querySelector(want).click(); });
            await page.locator("#ds-new-count").press("Enter");
            assert.equal(await page.locator("#confirm").evaluate((d) => d.open), false);
            await added(50);
            await page.waitForTimeout(300);
          });
          assert.equal(writes.length, 1);
        });
        assert.deepEqual(churns, []);
      });
      await page.unrouteAll({ behavior: "wait" });
      assert.deepEqual(creates, []);
      assert.equal(await page.locator("#ds-new-card").getAttribute("aria-busy"), "false");
    });

    await step("while a dataset is dropped nothing is created or written, and the buttons work again when the drop ends", async () => {
      await reset();
      await createDataset(page, { name: "gone", prefix: "gone:", count: 5 });
      await createDataset(page, { name: "stay", prefix: "stay:", count: 5 });
      await fillDataset(page, { name: "next", prefix: "next:", count: 5 });
      const release = await hold(DROP);
      const posts = [];
      const watch = (r) => { if (r.method() === "POST" && !r.url().endsWith("/preview")) posts.push(new URL(r.url()).pathname); };
      page.on("request", watch);
      await dropDataset("gone:");
      try {
        await page.waitForFunction(() => labManage.busy && !document.querySelector("#confirm").open);
        for (const id of ["ds-new-card", "ds-sample-card"]) assert.equal(await page.locator(`#${id}`).getAttribute("aria-busy"), "true", id);
        for (const id of GO) assert.equal(await page.locator(`#${id}`).getAttribute("aria-disabled"), "true", id);
        await page.evaluate(() => { for (const id of ["ds-new-go", "ds-sample-go"]) document.getElementById(id).click(); });
        await page.waitForTimeout(300);
      } finally {
        release();
      }
      await managed();
      await page.waitForTimeout(200);
      page.off("request", watch);
      assert.deepEqual(posts, ["/api/datasets/preview-drop", "/api/datasets/drop"]);
      assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names, ["stay"]);
      for (const id of GO) assert.equal(await page.locator(`#${id}`).getAttribute("aria-disabled"), "false", id);
      await page.unrouteAll({ behavior: "wait" });
      await add(3);
      await added(3);
      await createDataset(page, { name: "next", prefix: "next:", count: 5 });
      assert.equal(await docCount("next"), 5);
    });

    // ------------------------------------------------------------ a drop that fails
    await step("dropping a dataset whose index was deleted behind the page: no question, the server's text stays, the row goes", async () => {
      await reset();
      await createDataset(page, { name: "gone", prefix: "gone:", count: 5 });
      await createDataset(page, { name: "stay", prefix: "stay:", count: 5 });
      await server("DELETE", "/api/lab/indexes/gone");
      await page.locator('#ds-list [data-ds="drop gone:"]').click();
      await errorBox().waitFor({ state: "visible" });
      await managed();
      await page.waitForTimeout(200);
      assert.equal(await page.locator("#confirm").evaluate((d) => d.open), false);
      assert.match(await errorBox().innerText(), /no dataset has the prefixes/);
      assert.equal(await page.locator('#ds-list [data-dataset="gone:"]').count(), 0);
      assert.equal(await page.locator('#ds-list [data-dataset="stay:"]').count(), 1);
      // No index holds the documents that are left; one more takes them away.
      await makeIndex("sweep", ["gone:"]);
      await server("DELETE", "/api/lab/indexes/sweep?delete_documents=true");
    });

    await step("a drop that the server fails: its text stays, no toast says it was dropped, the list is read again and the button works", async () => {
      const shown = () => page.evaluate(() => document.body.innerText.includes("Dropped stay:"));
      await answer(DROP, 503, { error: "Unavailable: the indexes are dropped, but only 2 of 5 keys are deleted" });
      let reads = 0;
      const watch = (r) => { if (r.method() === "GET" && r.url().endsWith("/api/datasets")) reads += 1; };
      page.on("request", watch);
      await dropDataset("stay:");
      await page.waitForFunction(() => /only 2 of 5 keys/.test(document.querySelector("#lab-section-indexes .sl-error").innerText));
      await managed();
      await page.waitForTimeout(200);
      page.off("request", watch);
      assert.match(await errorBox().innerText(), /only 2 of 5 keys are deleted/);
      assert.equal(await shown(), false);
      assert.equal(reads, 1, "the list was not read again");
      assert.equal(await page.locator('#ds-list [data-ds="drop stay:"]').getAttribute("aria-disabled"), "false");
      await page.unrouteAll({ behavior: "wait" });
      await dropDataset("stay:");
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      await managed();
      assert.equal(await shown(), true, "the check for the toast sees no toast");
      assert.equal(await errorBox().isVisible(), false);
    });

    // ------------------------------------------------------------ which prefix, which example
    await step("a dataset that no example filled is kept busy too, and one of an example still after a reload", async () => {
      await reset();
      await makeIndex("own", ["own:"]);
      await refresh();
      await add(4);
      await added(4);
      assert.equal(await docCount("own"), 4);
      await createDataset(page, { start: "logs", name: "logs", prefix: "logs:", count: 5, seed: 77 });
      await page.reload();
      await page.waitForFunction(() => lab.index === "logs" && !document.querySelector("#ds-sample-card").hidden);
      const deleteOne = async () => {
        await page.fill("#ds-sample-delete", "1");
        await page.locator("#ds-sample-delete-go").click();
        await page.waitForFunction((n) => document.querySelector("#ds-sample-said").innerText.includes(`${n} now holds`) && !datasetsPage.busy, await page.evaluate(() => lab.index));
        assert.match(await text("ds-sample-said"), /^Deleted 1 document in /);
      };
      const sent = await watching("/generate/churn", async () => {
        await page.fill("#ds-sample-seed", "77");
        await deleteOne();
        await pickIndex(page, "own");
        await deleteOne();
      });
      const body = { seed: 77, update_share: 0, add: 0, delete: 1 };
      assert.deepEqual(sent, [{ index: "logs", prefix: "logs:", ...body }, { index: "own", prefix: "own:", ...body }]);
      assert.deepEqual([await docCount("logs"), await docCount("own")], [4, 3]);
      await page.fill("#ds-sample-seed", "1");
    });

    await step("Enter in the box of Change or Delete does that, and never adds rows", async () => {
      const loads = await watching("/generate/load", async () => {
        const churns = await watching("/generate/churn", async () => {
          for (const [what, did] of [["update", "Changed"], ["delete", "Deleted"]]) {
            await page.fill(`#ds-sample-${what}`, what === "update" ? "100" : "1");
            await page.locator(`#ds-sample-${what}`).press("Enter");
            await page.waitForFunction((d) => document.querySelector("#ds-sample-said").innerText.startsWith(d) && !datasetsPage.busy, did);
          }
        });
        assert.deepEqual(churns.map((b) => [b.update_share, b.delete]), [[1, 0], [0, 1]]);
      });
      assert.deepEqual(loads, []);
      assert.equal(await docCount("own"), 2);
    });

    await step("Change and Delete with no numbered key show the server's text and write nothing", async () => {
      await reset();
      await createDataset(page, { start: "people", name: "own", prefix: "own:", count: 2 });
      assert.equal((await server("POST", "/api/lab/keys/delete", { keys: ["own:0", "own:1"] })).status, 200);
      const seeds = await watching("/generate/load", async () => {
        for (const what of ["update", "delete"]) {
          await page.locator(`#ds-sample-${what}-go`).click();
          await idle();
          assert.match(await errorBox().innerText(), /cannot churn the keys own:<number>/);
          assert.equal(await page.locator("#ds-sample-job").isVisible(), false);
        }
      });
      assert.deepEqual(seeds, []);
      assert.equal(await docCount("own"), 0);
    });

    await step("an index with no prefix gets documents under the prefix that is typed, and has no drop as a dataset", async () => {
      await reset();
      await makeIndex("noprefix", []);
      await refresh();
      const sent = await watching("/generate/load", async () => {
        assert.equal(await page.locator("#ds-sample-prefix").inputValue(), "noprefix:");
        await page.fill("#ds-sample-prefix", " ");
        await page.locator("#ds-sample-go").click();
        assert.match(await text("ds-sample-problem"), /a prefix/);
        await page.fill("#ds-sample-prefix", "typed:");
        await add(4);
        await added(4);
      });
      assert.deepEqual(sent, [{ index: "noprefix", prefix: "typed:", count: 4, seed: 1 }]);
      assert.equal(await docCount("noprefix"), 4);
      await fillDataset(page, { name: "new", prefix: "unused:" });
      assert.match(await text("ds-new-note"), /In use already \(all keys\)/);
      assert.equal(await page.locator('#ds-list [data-ds^="drop"]').count(), 0);
      await server("DELETE", "/api/lab/indexes/noprefix?delete_documents=true");
    });

    await step("an index with several prefixes: the first one is taken, or the one that is chosen", async () => {
      await reset();
      await makeIndex("multi", ["zed:", "alpha:", "mid:"]);
      await refresh();
      const first = await page.evaluate(() => picked.dataset.prefixes[0]);
      const sent = await watching("/generate/load", async () => {
        await add(6);
        await added(6);
        await page.locator("#ds-sample-prefix").selectOption("mid:");
        await add(5);
        await added(5);
      });
      assert.deepEqual(sent.map((b) => [b.prefix, b.count]), [[first, 6], ["mid:", 5]]);
      assert.equal(await docCount("multi"), 11);
    });

    await step("a name and a prefix with markup or non-ASCII text are sent as they are and shown as text", async () => {
      const odd = "<i>é漢:";
      const sent = await watching("/generate/load", () => createDataset(page, { name: "<b>odd</b>", prefix: odd, count: 2 }));
      assert.deepEqual(sent, [{ index: "<b>odd</b>", prefix: odd, count: 2, seed: 1 }]);
      assert.match(await text("ds-new-said"), /Their keys start with <i>é漢:/);
      assert.equal(await page.locator("#ds-new-card i, #ds-new-card b, #ds-list i, #ds-list b, #ds-sample-card i, #ds-sample-card b").count(), 0, "markup became an element");
    });

    // ------------------------------------------------------------ the name is taken
    await step("a taken name, known to the page or made behind it: the server's text shows, nothing is written and the choice stays", async () => {
      await reset();
      await makeIndex("docs", ["mine:"], [{ name: "only", type: "tag" }]);
      await makeIndex("other", ["other:"]);
      await refresh();
      await pickIndex(page, "other");
      await makeIndex("behind", ["behind:"]);
      const sent = await watching("/generate/load", async () => {
        for (const name of ["docs", "behind"]) {
          await fillDataset(page, { name, prefix: "new:", count: 5 });
          await page.locator("#ds-new-go").click();
          await idle();
          await errorBox().waitFor({ state: "visible" });
          assert.match(await errorBox().innerText(), /already exists/i);
          assert.equal(await page.locator("#ds-new-said").isVisible(), false);
          assert.equal(await page.locator("#ds-new-name").inputValue(), name, "what was typed stays");
        }
      });
      assert.deepEqual(sent, [], "documents were written");
      assert.equal(await page.evaluate(() => lab.index), "other");
      const def = (await server("GET", "/api/lab/indexes/docs")).json;
      assert.deepEqual(def.prefixes, ["mine:"]);
      assert.equal(def.fields.length, 1);
      await shot("taken");
    });

    // ------------------------------------------------------------ the index is gone
    await step("adding to an index dropped behind the page: the server's text shows, nothing is written, the list recovers", async () => {
      await reset();
      await createDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      await makeIndex("keep", ["keep:"]);
      await server("DELETE", "/api/lab/indexes/docs");
      const before = (await server("GET", "/api/lab/keys?prefix=doc%3A")).json.total;
      await page.locator("#ds-sample-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      assert.equal((await server("GET", "/api/lab/keys?prefix=doc%3A")).json.total, before, "documents were written for a dropped index");
      assert.match(await errorBox().innerText(), /NotFound|not found/i);
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="docs"]').count(), 0);
      assert.equal(await page.locator("#index-pick").inputValue(), "keep");
      assert.equal(await page.locator("#ds-sample-said").isVisible(), false);
      // The page works on: add to the index that is left.
      await add(3);
      await added(3);
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await docCount("keep"), 3);
    });

    await step("the last index dropped behind the page: nothing to keep busy again, and the form works from nothing", async () => {
      await server("DELETE", "/api/lab/indexes/keep");
      await page.locator("#ds-sample-go").click();
      await errorBox().waitFor({ state: "visible" });
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#ds-sample-card").isVisible(), false);
      await idle();
      await createDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await page.locator("#ds-sample-go").isDisabled(), false);
    });

    // ------------------------------------------------------------ server errors
    await step("a server error on the seed is shown; the index that was made is chosen and can be filled", async () => {
      await reset();
      await answer(LOAD, 500, { error: `Internal: disk on fire ${"x".repeat(2000)}` });
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 33 });
      await page.locator("#ds-new-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      assert.match(await errorBox().innerText(), /Internal: disk on fire x{2000}/);
      assert.match(await text("ds-new-said"), /^The index docs was created, but not all rows were written/);
      assert.match(await page.locator("#ds-new-said").getAttribute("class"), /warn/);
      assert.equal(await page.evaluate(() => lab.index), "docs");
      assert.equal(await page.locator("#ds-new-count").inputValue(), "33");
      assert.equal(await page.locator("#ds-new-go").getAttribute("aria-disabled"), "false");
      assert.deepEqual((await overflowing()).out, []);
      await page.unrouteAll({ behavior: "wait" });
      await page.fill("#ds-sample-count", "33");
      await page.locator("#ds-sample-go").click();
      await added(33);
      assert.equal(await docCount("docs"), 33);
      assert.equal(await errorBox().isVisible(), false, "the next good call keeps the old error");
    });

    await step("a job that fails on the way shows its error and how far it came", async () => {
      for (const [route, kind, card, go] of [[LOAD, "seed", "ds-sample", "ds-sample-go"], [CHURN, "churn", "ds-sample", "ds-sample-update-go"]]) {
        await answer(route, 503, { error: `Unavailable: no leader for the ${kind}`, job: { id: 9, kind, state: "failed", done: 3, total: 10, error: "Unavailable: no leader", records_per_sec: 1, elapsed_ms: 5 } });
        await page.locator(`#${go}`).click();
        await page.waitForFunction((k) => document.querySelector("#lab-section-indexes .sl-error").innerText.includes(`no leader for the ${k}`), kind);
        await idle();
        assert.match(await text(`${card}-job-text`), new RegExp(`${kind} failed · 3 / 10`));
        assert.equal(await page.locator(`#${card}-said`).isVisible(), false);
      }
      await page.unrouteAll({ behavior: "wait" });
    });

    await step("documents that the server rejected: the line warns and leaves out the keys, for Create and for Add", async () => {
      await reset();
      const job = { id: 1, kind: "seed", state: "done", done: 8, total: 10, rejected: 2, first_rejection: "doc:3: too long", records_per_sec: 1, elapsed_ms: 1 };
      await answer(LOAD, 200, job);
      await createDataset(page, { name: "docs", prefix: "doc:", count: 10 });
      assert.match(await text("ds-new-said"), /^Wrote 8 documents in 1 ms\. The server rejected 2 documents\. docs now holds 0 documents\.$/);
      assert.match(await page.locator("#ds-new-said").getAttribute("class"), /warn/);
      assert.match(await text("ds-new-job-text"), /2 rejected \(doc:3: too long\)/);
      await add(10);
      await added(8);
      assert.match(await text("ds-sample-said"), /The server rejected 2 documents/);
      assert.match(await page.locator("#ds-sample-said").getAttribute("class"), /warn/);
      await page.unrouteAll({ behavior: "wait" });
    });

    await step("the page loses sight of a background job: it says that the rows may not all be written", async () => {
      await reset();
      await answer(LOAD, 200, { id: 1, kind: "seed", state: "running", done: 3, total: 20000, records_per_sec: 1, elapsed_ms: 1 });
      await answer("**/api/data/jobs/*", 502, { error: "Bad gateway" });
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 20000 });
      await page.locator("#ds-new-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      assert.match(await errorBox().innerText(), /Bad gateway/);
      assert.match(await text("ds-new-said"), /^The index docs was created, .* may not all be written/);
      assert.match(await page.locator("#ds-new-said").getAttribute("class"), /warn/);
      assert.match(await text("ds-new-job-text"), /seed running · 3 \/ 20,000/, "how far it came stays");
      await page.unrouteAll({ behavior: "wait" });
    });

    await step("no answer to the request that writes the documents: it says that they may not all be written", async () => {
      await reset();
      await page.route(LOAD, (route) => route.abort());
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      await page.locator("#ds-new-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      assert.match(await text("ds-new-said"), /^The index docs was created, .* may not all be written/);
      await page.unrouteAll({ behavior: "wait" });
    });

    await step("a background job that ends as failed: it says that not all rows were written", async () => {
      await reset();
      await answer(LOAD, 200, { id: 1, kind: "seed", state: "failed", done: 3, total: 5, error: "Unavailable: no leader", records_per_sec: 1, elapsed_ms: 1 });
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      await page.locator("#ds-new-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      assert.match(await text("ds-new-said"), /^The index docs was created, but not all rows were written/);
      await page.unrouteAll({ behavior: "wait" });
    });

    await step("a server error when reading the examples, and one when creating, show in the error box and leave Create usable", async () => {
      await reset();
      await answer("**/api/datasets/examples", 500, { error: "Internal: no examples today" });
      await page.reload();
      await page.locator("#ds-new-schemas").waitFor({ state: "visible" });
      assert.match(await text("ds-new-schemas"), /ready schemas could not be read: Internal: no examples today/);
      assert.equal(await page.locator("#ds-new-go").getAttribute("aria-disabled"), null);
      await page.unrouteAll({ behavior: "wait" });
      await page.locator("#tab-cluster").click();
      await page.locator("#tab-datasets").click();
      await page.locator("#ds-new-schemas").waitFor({ state: "hidden" });
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 33 });

      await answer("**/api/lab/indexes", 400, { error: "InvalidArgument: nope" });
      await page.locator("#ds-new-go").click();
      await page.waitForFunction(() => /nope/.test(document.querySelector("#lab-section-indexes .sl-error").innerText));
      assert.equal(await page.locator("#ds-new-said").isVisible(), false);
      assert.equal(await page.locator("#lab-index-list .sl-index").count(), 0);
      await page.unrouteAll({ behavior: "wait" });
      await createDataset(page, { name: "docs", prefix: "doc:", count: 33 });
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("a server that cannot be reached shows an error and does not stick the buttons", async () => {
      await page.route(LOAD, (route) => route.abort());
      await page.locator("#ds-sample-go").click();
      await errorBox().waitFor({ state: "visible" });
      await idle();
      for (const id of ["ds-new-go", "ds-sample-go"]) assert.equal(await page.locator(`#${id}`).getAttribute("aria-disabled"), "false", id);
      await page.unrouteAll({ behavior: "wait" });
      await page.fill("#ds-sample-count", "33");
      await page.locator("#ds-sample-go").click();
      await added(33);
    });

    // ------------------------------------------------------------ keyboard
    await step("keyboard: Tab through the form, arrows change the count, Enter creates, Space on Add adds; the focus stays", async () => {
      await reset();
      const at = () => page.evaluate(() => document.activeElement.id);
      await fillDataset(page, { name: "docs", prefix: "doc:", count: 9 });
      await page.locator("#ds-new-start").focus();
      for (const id of ["ds-new-name", "ds-new-prefixes", "ds-new-filter", "ds-new-priority"]) {
        await page.keyboard.press("Tab");
        assert.equal(await at(), id);
      }
      await page.locator("#lab-field-add").focus();
      await page.keyboard.press("Tab");
      assert.equal(await page.evaluate(() => document.activeElement.closest("summary")?.parentNode.id), "ds-new-analyzers");
      await page.keyboard.press("Tab");
      assert.equal(await at(), "ds-new-count");
      await page.keyboard.press("ArrowUp");
      assert.equal(await page.locator("#ds-new-count").inputValue(), "10");
      await page.keyboard.press("Enter");
      await wrote(10);
      assert.equal(await at(), "ds-new-count", "focus lost after Enter");
      await page.fill("#ds-sample-count", "2");
      for (const id of ["ds-sample-seed", "ds-sample-go"]) {
        await page.keyboard.press("Tab");
        assert.equal(await at(), id);
      }
      await page.keyboard.press("Space");
      await added(2);
      assert.equal(await at(), "ds-sample-go", "focus lost after Space");
      // The refused count keeps the focus where it is.
      await page.locator("#ds-new-count").focus();
      await page.keyboard.press("Control+A");
      await page.keyboard.type("5000001");
      await fillDataset(page, { name: "more" });
      await page.locator("#ds-new-count").focus();
      await page.keyboard.press("Enter");
      assert.match(await text("ds-new-problem"), /whole number/);
      assert.equal(await at(), "ds-new-count");
      // A press on a dataset of the list keeps it too, though the list is drawn again.
      await makeIndex("other", ["other:"]);
      await refresh();
      await page.locator('#ds-list [data-ds="work other:"]').focus();
      await page.keyboard.press("Enter");
      await page.waitForFunction(() => lab.index === "other");
      assert.equal(await page.evaluate(() => document.activeElement.dataset.ds), "work other:");
      assert.equal(await page.locator('#ds-list [data-ds="work other:"]').getAttribute("aria-pressed"), "true");
    });

    await step("every control of the cards has a visible focus outline and a name a screen reader can read", async () => {
      await pickIndex(page, "docs"); // an example filled it, so every card shows
      await page.fill("#ds-new-prefixes", ""); // then the rows have a box for their prefix
      const ids = ["ds-tab-fields", "ds-new-start", "ds-new-name", "ds-new-prefixes", "ds-new-filter", "ds-new-priority", "lab-field-add", "ds-new-count", "ds-new-seed", "ds-new-prefix", "ds-new-go", "ds-sample-count", "ds-sample-seed", "ds-sample-go", "ds-sample-other", "ds-sample-update", "ds-sample-delete"];
      for (const id of ids) {
        await page.locator(`#${id}`).focus();
        await page.keyboard.press("Shift"); // the focus of a keyboard user
        const shown = await page.locator(`#${id}`).evaluate((n) => {
          const s = getComputedStyle(n);
          return { outline: s.outlineStyle !== "none" && parseFloat(s.outlineWidth) > 0, shadow: s.boxShadow !== "none", border: s.borderColor };
        });
        assert.ok(shown.outline || shown.shadow, `${id} shows no focus: ${JSON.stringify(shown)}`);
      }
      const names = await page.evaluate((all) => all.map((id) => {
        const n = document.getElementById(id);
        return (n.labels && n.labels[0] ? n.labels[0].innerText : "") || n.innerText || n.getAttribute("aria-label");
      }), ids);
      assert.ok(names.every((n) => n && n.trim()), JSON.stringify(names));
    });

    // ------------------------------------------------------------ the page around the cards
    await step("leaving the page and coming back keeps the cards working, and markup in a document is not run", async () => {
      await page.locator("#tab-cluster").click();
      await page.locator("#tab-datasets").click();
      await pickIndex(page, "docs");
      await add(5);
      await added(5);
      await writeFixed(url, { prefix: "doc:", count: 1 });
      await page.locator("#tab-search").click();
      await page.fill("#lab-search-query", "escaping");
      await page.locator("#lab-search-go").click();
      await page.waitForSelector('#lab-search-table tr[data-key="doc:1"]');
      assert.equal(await page.evaluate(() => window.__xss), undefined);
      await page.locator("#tab-datasets").click();
    });

    // ------------------------------------------------------------ looks
    // A colour of any CSS form is turned into r, g, b, a by painting one pixel.
    const probe = (selectors) => page.evaluate((list) => {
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
      const ratioOf = (a, b) => { const [x, y] = [lum(a), lum(b)]; return Math.round(((Math.max(x, y) + 0.05) / (Math.min(x, y) + 0.05)) * 100) / 100; };
      const out = [];
      for (const selector of list) {
        for (const node of document.querySelectorAll(selector)) {
          if (node.offsetParent === null || !node.textContent.trim() && !node.value) continue;
          const style = getComputedStyle(node);
          const text = parse(style.color);
          const what = `${selector} "${(node.textContent || node.value).trim().slice(0, 24)}"`;
          if (style.backgroundImage !== "none") {
            // A gradient: the text against both ends.
            const root = getComputedStyle(document.documentElement);
            for (const end of ["--accent", "--accent-2"]) out.push({ what: `${what} on ${end}`, ratio: ratioOf(text, parse(root.getPropertyValue(end).trim())) });
          } else {
            const back = background(node);
            out.push({ what, ratio: ratioOf(over(text, back), back) });
          }
        }
      }
      return out;
    }, selectors);
    const CARD_TEXT = ["#ds-list-card", "#ds-new-card", "#ds-sample-card"].flatMap((card) => [".card-title", ".hint", "label", "input", "select", ".btn", ".ds-tab", ".tag", "code", "h4", ".job-text", ".ds-said"].map((part) => `${card} ${part}`));
    const checkContrast = async (mode) => {
      // What a closed group holds is not drawn, so its colours would stay those of the other mode.
      await page.locator("#ds-new-analyzers").evaluate((group) => { group.open = true; });
      await page.emulateMedia({ colorScheme: mode });
      await reset();
      await makeIndex("other", ["other:"]);
      await createDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      await add(5);
      await added(5);
      const rows = await probe(CARD_TEXT);
      assert.ok(rows.length >= 40, `too few elements probed: ${rows.length}`);
      assert.deepEqual(rows.filter((r) => r.ratio < 4.5), [], `low contrast in ${mode} mode`);
      await shot(mode);
      // The refused-count message, and the line that says what was not written.
      await fillDataset(page, { name: "warned" });
      await type("ds-new-count", "-1");
      await page.locator("#ds-new-go").click();
      await answer(LOAD, 500, { error: "Internal: no" });
      const problem = await probe(["#ds-new-problem"]);
      assert.equal(problem.length, 1);
      await fillDataset(page, { name: "warned", prefix: "warned:", count: 5 });
      await page.locator("#ds-new-go").click();
      await page.waitForSelector("#ds-new-said.warn:not([hidden])");
      await idle();
      const warned = await probe(["#ds-new-said"]);
      assert.equal(warned.length, 1);
      assert.deepEqual([...problem, ...warned].filter((r) => r.ratio < 4.5), [], `low contrast of the problem lines in ${mode} mode`);
      await page.unrouteAll({ behavior: "wait" });
      // The busy look of the buttons is for a moment only, but must still read.
      const busy = await page.evaluate(() => {
        const buttons = [...document.querySelectorAll("#ds-new-card [data-ds-go], #ds-sample-card [data-ds-go]")];
        buttons.forEach((b) => b.setAttribute("aria-disabled", "true"));
        const seen = buttons.map((b) => getComputedStyle(b).opacity);
        buttons.forEach((b) => b.setAttribute("aria-disabled", "false"));
        return seen;
      });
      assert.ok(busy.length === 4 && busy.every((o) => Number(o) >= 0.6), `busy buttons too faint: ${busy}`);
    };

    await step("light mode: the text, buttons and result lines of the cards are readable (contrast at least 4.5)", async () => {
      await checkContrast("light");
    });
    await step("dark mode: the text, buttons and result lines of the cards are readable (contrast at least 4.5)", async () => {
      await checkContrast("dark");
      await page.emulateMedia({ colorScheme: "light" });
    });

    await step("a 390 px window has no sideways scroll with the cards, a refused count, long result lines and an error", async () => {
      await reset();
      await createDataset(page, { name: "docs", prefix: "doc:", count: 5 });
      const phone = await browser.newContext({ viewport: { width: 390, height: 900 }, colorScheme: "dark" });
      const small = await phone.newPage();
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      try {
        await small.goto(`${url}#datasets`);
        await small.waitForSelector("#lab-def-fields");
        const limits = async () => small.evaluate(() => {
          const limit = document.documentElement.clientWidth;
          return {
            scroll: document.documentElement.scrollWidth - limit,
            out: [...document.querySelectorAll("#lab-pages *, #picker-bar *")].filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
              .slice(0, 6).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className}`),
          };
        });
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "card alone");
        await fillDataset(small, { count: -1 });
        await small.locator("#ds-new-go").click();
        await small.waitForSelector("#ds-new-problem:not([hidden])");
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with a problem line");
        // A long name and prefix make long rows, choices and result lines; they must wrap.
        await createDataset(small, { name: "n".repeat(200), prefix: "p".repeat(300) + ":", count: 2 });
        await small.fill("#ds-sample-count", "2");
        await small.locator("#ds-sample-go").click();
        await small.waitForFunction(() => /Added 2 documents/.test(document.querySelector("#ds-sample-said").innerText));
        await small.fill("#ds-new-prefixes", "p");
        await small.waitForSelector("#ds-new-note:not([hidden])");
        assert.deepEqual(await limits(), { scroll: 0, out: [] }, "with long names and result lines");
        for (const id of ["ds-list-card", "ds-new-card", "ds-sample-card"]) {
          const width = await small.locator(`#${id}`).evaluate((n) => n.getBoundingClientRect().width);
          assert.ok(width > 250, `${id} is only ${width}px wide`);
        }
        // Each button can be reached and is big enough to press.
        const boxes = await small.evaluate(() => ["ds-new-go", "ds-sample-go"].map((id) => { const r = document.getElementById(id).getBoundingClientRect(); return { w: r.width, h: r.height }; }));
        assert.ok(boxes.every((b) => b.h >= 28 && b.w >= 100), JSON.stringify(boxes));
        await small.screenshot({ path: path.join(SHOTS, "lab-example-phone-dark.png"), fullPage: true });
        assert.deepEqual(smallProblems.filter((p) => !/Failed to load resource/.test(p)), []);
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ what the cards say after the page went on
    await step("an index is dropped with its documents and made again: the cards do not say that it holds the old ones", async () => {
      await reset();
      await createDataset(page, { name: "docs", prefix: "doc:", count: 20 });
      await add(5);
      await added(5);
      await page.locator("#lab-drop").click();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-check").check();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      await makeIndex("docs", ["doc:"]);
      await refresh();
      await page.waitForFunction(() => document.querySelector("#lab-doc-count")?.innerText === "0 documents");
      for (const id of ["ds-new-said", "ds-sample-said"]) assert.equal(await page.locator(`#${id}`).isVisible(), false, id);
    });

    await step("another index is chosen while documents are added: the count that is said is that of the index added to", async () => {
      await reset();
      await makeIndex("one", ["one:"]);
      await makeIndex("two", ["two:"]);
      await refresh();
      await pickIndex(page, "one");
      let release;
      let arrive;
      const gate = new Promise((resolve) => { release = resolve; });
      const arrived = new Promise((resolve) => { arrive = resolve; });
      await page.route(LOAD, async (route) => { arrive(); await gate; await route.continue(); });
      await add(20);
      await arrived;
      await pickIndex(page, "two");
      release();
      await added(20);
      await page.unrouteAll({ behavior: "wait" });
      assert.equal(await docCount("one"), 20);
      assert.equal(await page.evaluate(() => lab.index), "two");
      assert.match(await text("ds-sample-said"), /one now holds 20 documents/);
      assert.match(await page.locator('#lab-index-list [data-index="one"]').innerText(), /20 documents/);
    });

    await step("two indexes over the same keys: adding brings the count of both up to date in the lists", async () => {
      await reset();
      await makeIndex("left", ["both:"]);
      await makeIndex("right", ["both:"]);
      await refresh();
      await pickIndex(page, "left");
      await add(30);
      await added(30);
      assert.equal(await docCount("right"), 30);
      for (const name of ["left", "right"]) {
        assert.match(await page.locator(`#lab-index-list [data-index="${name}"]`).innerText(), /30 documents/);
        assert.match(await page.locator(`#ds-list [data-ds-index="${name}"]`).innerText(), /30 documents/);
      }
    });

    await step("every other page still opens and the cards logged no error besides refused requests", async () => {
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
    console.error(`\n${failures.length} of ${steps} example edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} example edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
