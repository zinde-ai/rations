// Browser test of the record panel: one record opened from a result or by its key, inspected and edited beside the
// results, on a playground of its own. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require("playwright");
const { pickIndex } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");
const EVIL = '<img src=x onerror="window.hacked=1"><b>bold</b>';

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
  let expected = 0; // refused calls: the browser logs each one
  page.on("console", (m) => { if (m.type() === "error") problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const send = async (method, route, body) => {
    const response = await fetch(url + route, { method, headers: { "x-playground": "1", "content-type": "application/json" }, body: body && JSON.stringify(body) });
    assert.ok(response.ok, `${method} ${route}: ${response.status}`);
    return response.json();
  };
  const doc = (key) => `/api/lab/documents/${encodeURIComponent(key)}`;
  const stored = async (key) => (await send("GET", doc(key))).fields;
  const patches = [];
  page.on("request", (r) => { if (r.method() === "PATCH") patches.push(r.postDataJSON()); });

  const panel = page.locator("#record-panel");
  const value = (name) => page.locator(`[data-record-field="${name}"] textarea`);
  const result = (key) => page.locator(`#lab-search-table [data-open-record="${key}"]`);
  const text = (id) => page.locator(`#${id}`).innerText();
  // Waits until the record of the key is drawn, its place in the index included.
  const shown = async (key) => {
    await page.waitForFunction((k) => record.key === k && record.fields && !record.busy && typeof record.place === "boolean", key);
    assert.equal(await text("record-title"), key);
  };
  const openKey = async (key) => {
    await page.fill("#record-key", key);
    await page.locator("#record-open button").click();
  };
  const saved = async () => {
    await page.locator("#record-save").click();
    await page.waitForFunction(() => !record.busy && /^Saved\./.test(document.querySelector("#record-said").textContent));
  };
  const answer = async (ok) => {
    await page.waitForFunction(() => document.querySelector("#confirm").open);
    assert.match(await text("confirm-text"), /are not saved/);
    await page.locator(ok ? "#confirm-ok" : "#confirm-cancel").click();
  };
  const focusedKey = () => page.evaluate(() => document.activeElement.dataset.openRecord);

  try {
    // The names keep the import to text and numbers the engine reads; `note` is in no index.
    const rows = Array.from({ length: 12 }, (_, i) => ({ id: `${i + 1}`, title: `film number${i + 1}`, year: `${1990 + i}`, note: i === 0 ? EVIL : `shelf ${i + 1}` }));
    await send("POST", "/api/lab/indexes", { name: "films", prefixes: ["films:"], fields: [
      { name: "title", type: "text" }, { name: "year", type: "numeric", sortable: true }] });
    await send("POST", "/api/lab/indexes", { name: "recent", prefixes: ["films:"], filter: "@year >= 1995", fields: [{ name: "title", type: "text" }, { name: "year", type: "numeric" }] });
    await send("POST", "/api/datasets/import/load", { format: "json", text: JSON.stringify(rows), prefix: "films:", id_column: "id", background: false });
    await send("POST", "/api/datasets/import/load", { format: "json", text: JSON.stringify([{ id: "a/b ?#%", city: "Oslo" }]), prefix: "places/", id_column: "id", background: false });

    await step("a result is opened and edited in place", async () => {
      await page.goto(`${url}#search?index=films`);
      await page.waitForFunction(() => lab.index === "films" && labSearch.def);
      await page.fill("#lab-search-query", "film");
      await page.fill("#lab-search-limit", "5");
      await page.locator("#lab-search-sort").selectOption("year");
      await page.locator("#lab-search-go").click();
      await result("films:1").waitFor();
      await page.locator("#lab-search-next").click();
      await result("films:6").click();
      await shown("films:6");
      assert.equal(await page.evaluate(() => document.activeElement.id), "record-title");
      assert.equal(await value("title").inputValue(), "film number6");
      // The panel stands beside the results: the row that opened it stays in view, and nothing covers it.
      const [side, row] = [await panel.boundingBox(), await result("films:6").boundingBox()];
      assert.ok(row.x + row.width <= side.x && row.y >= 0 && row.y < 1000, JSON.stringify({ side, row }));
      await value("title").fill("film renamed");
      assert.deepEqual(JSON.parse(await page.locator("#record-json").textContent()), { fields: { title: "film renamed" } });
      await page.screenshot({ path: path.join(SHOTS, "record.png") });
      await saved();
      assert.equal(await page.locator('#lab-search-table tr[data-key="films:6"] td[data-field="title"]').innerText(), "film renamed");
      assert.equal(await page.locator("#lab-search-query").inputValue(), "film");
      assert.equal(await text("lab-search-page-text"), "Rows 6–10 of 12");
      assert.equal(await page.evaluate(() => location.hash), "#search?index=films");
      // The row was drawn again, and gets the focus back all the same.
      await page.keyboard.press("Escape");
      assert.equal(await panel.isVisible(), false);
      assert.equal(await focusedKey(), "films:6");
      await page.keyboard.press("Enter");
      await shown("films:6");
      await page.locator("#record-close").click();
      assert.equal(await focusedKey(), "films:6");
    });

    await step("a form result opens the same panel", async () => {
      await page.locator("#search-way-form").check();
      await page.locator("#sort-add").click();
      await page.locator("#sort-list select").nth(0).selectOption("year");
      await page.fill("#q-limit", "4");
      await page.locator("#q-run").click();
      await page.locator("#page-next").click();
      const row = page.locator('#res-table tr:has([data-open-record="films:7"])');
      await row.locator("button.key").click();
      await shown("films:7");
      await value("year").fill("1996.5");
      await saved();
      assert.match(await row.innerText(), /1996\.5/);
      assert.equal(await text("page-text"), "rows 5–8 of 12");
      assert.equal(await page.locator("#q-limit").inputValue(), "4");
      await page.keyboard.press("Escape");
      assert.equal(await focusedKey(), "films:7");
      await page.locator("#search-way-query").check();
    });

    await step("a record is opened by key", async () => {
      await openKey("places/a/b ?#%");
      await shown("places/a/b ?#%");
      assert.equal(await value("city").inputValue(), "Oslo");
      await openKey("films:nope");
      await page.waitForFunction(() => /^There is no record with the key films:nope\.$/.test(document.querySelector("#record-missing").innerText));
      assert.equal(await page.locator("#record-save").isVisible(), false);
      await page.keyboard.press("Escape");
      assert.equal(await page.evaluate(() => document.activeElement.id), "record-key");
      await openKey("..");
      await page.waitForFunction(() => /browser cannot ask/.test(document.querySelector("#record-error").innerText));
      await page.keyboard.press("Escape");
    });

    await step("every field of the hash is shown", async () => {
      await send("PUT", `/api/lab/ttl/${encodeURIComponent("films:1")}`, { seconds: 7200 });
      // The routes write text only, so a value that is not text is put into the answer.
      await page.route(`**${doc("films:1")}`, async (route) => {
        const response = await route.fetch();
        const json = await response.json();
        if (route.request().method() === "GET") { json.fields.cover = "\ufffdPNG"; json.binary = ["cover"]; }
        await route.fulfill({ response, json });
      });
      await openKey("films:1");
      await shown("films:1");
      const types = await page.locator("[data-record-field]").evaluateAll((all) => all.map((node) => [node.dataset.recordField, node.querySelector(".sl-chips").innerText]));
      assert.deepEqual(types, [["id", "not in this index"], ["note", "not in this index"], ["title", "text"], ["year", "numeric"], ["cover", "not in this index"]]);
      assert.equal(await value("note").inputValue(), EVIL);
      assert.equal(await page.locator("#record-panel img, #record-panel b").count(), 0);
      assert.equal(await page.evaluate(() => window.hacked), undefined);
      assert.match(await text("record-ttl"), /^Expires in 2h$/);
      assert.equal(await text("record-place"), "In the index films");
      assert.equal(await value("cover").isEditable(), false);
      patches.length = 0;
      await page.locator("#record-add").click();
      await page.keyboard.type("director");
      await page.locator('[data-added] textarea').fill("two\nlines");
      await saved();
      assert.deepEqual(patches, [{ fields: { director: "two\nlines" } }], "neither the binary value nor an unchanged one is sent");
      assert.equal(await value("director").inputValue(), "two\nlines");
      assert.equal(await page.locator("[data-added]").count(), 0);
      await page.unroute(`**${doc("films:1")}`);
      // A new field needs a name of its own.
      await page.locator("#record-add").click();
      await page.keyboard.type("note");
      await page.locator("#record-save").click();
      assert.equal(await text("record-error"), "The record has the field note already.");
      await page.locator('[aria-label="Remove the new field"]').click();
      await page.keyboard.press("Escape");
      assert.equal(await panel.isVisible(), false);
    });

    await step("only changed fields are written", async () => {
      await openKey("films:2");
      await shown("films:2");
      await send("PATCH", doc("films:2"), { fields: { note: "from elsewhere" } });
      await value("title").fill("film mine");
      patches.length = 0;
      await saved();
      assert.deepEqual(patches, [{ fields: { title: "film mine" } }]);
      const now = await stored("films:2");
      assert.deepEqual([now.title, now.note, now.year], ["film mine", "from elsewhere", "1991"]);
      assert.equal(await value("note").inputValue(), "from elsewhere", "the record was read again");

      // The server refuses a word in a numeric field: its text is shown and the input stays.
      await value("year").fill("soon");
      expected += 1;
      await page.locator("#record-save").click();
      await page.waitForFunction(() => /not a number/.test(document.querySelector("#record-error").innerText));
      assert.equal(await value("year").inputValue(), "soon");
      assert.equal((await stored("films:2")).year, "1991");

      // A record that is gone is not made again from the changed fields.
      await send("DELETE", doc("films:2"));
      await value("year").fill("1992");
      await page.locator("#record-save").click();
      await page.waitForFunction(() => /the record is gone/.test(document.querySelector("#record-error").innerText));
      assert.equal((await send("GET", doc("films:2"))).found, false);
      await page.keyboard.press("Escape");
      await answer(true);
      await page.waitForFunction(() => record.key === null);
    });

    await step("a record that leaves the index is explained", async () => {
      await pickIndex(page, "recent");
      await page.waitForFunction(() => lab.index === "recent" && labSearch.def);
      await page.fill("#lab-search-query", "film");
      await page.fill("#lab-search-limit", "");
      await page.locator("#lab-search-go").click();
      await result("films:8").click();
      await shown("films:8");
      await value("year").fill("1980");
      await saved();
      assert.equal(await panel.isVisible(), true);
      assert.equal(await text("record-said"), "Saved. The record no longer matches the search, so it left the results.");
      assert.equal(await text("record-place"), "Not in the index recent");
      assert.equal(await text("record-why"), "The filter of the index leaves it out: @year >= 1995");
      assert.equal(await result("films:8").count(), 0);
      await page.screenshot({ path: path.join(SHOTS, "record-left.png") });
      await page.keyboard.press("Escape");
      assert.equal(await page.evaluate(() => document.activeElement.id), "record-key", "its row is gone");
      await openKey("places/a/b ?#%");
      await shown("places/a/b ?#%");
      assert.equal(await text("record-why"), "Its key starts with none of the prefixes of the index (films:).");
      // The filter keeps this one out, so the server takes a word where the index has a number.
      await send("POST", "/api/lab/indexes", { name: "priced", prefixes: ["wares:"], filter: "@price > 5", fields: [{ name: "price", type: "numeric" }] });
      await send("PATCH", doc("wares:1"), { fields: { price: "cheap" } });
      await page.locator("#dataset-refresh").click();
      await pickIndex(page, "priced");
      await openKey("wares:1");
      await shown("wares:1");
      assert.match(await text("record-why"), /price is numeric in the index, and its value is not a number\./);
      // The engine refuses what is too large or too small for a number, and takes a zero however it is written.
      const read = await page.evaluate(() => ["1e400", "1e-400", "0e-400", "-.5", "1e3", "5.", ".", "Infinity", ""].map(recordIsNumber));
      assert.deepEqual(read, [false, false, true, true, true, true, false, false, false]);
      await page.keyboard.press("Escape");
    });

    await step("line ends that were not touched stay as they are stored", async () => {
      await send("PATCH", doc("films:9"), { fields: { note: "a\r\nb", mixed: "a\r\nb\nc", lone: "a\rb" } });
      await openKey("films:9");
      await shown("films:9");
      patches.length = 0;
      await value("title").fill("film nine");
      await saved();
      assert.deepEqual(patches, [{ fields: { title: "film nine" } }]);
      await value("note").fill("a\nb!");
      await saved();
      assert.equal((await stored("films:9")).note, "a\r\nb!");
      for (const name of ["mixed", "lone"]) {
        assert.equal(await value(name).isEditable(), false, name);
        assert.match(await page.locator(`[data-record-field="${name}"] .hint`).innerText(), /^Read only: it has line ends/);
      }
      const now = await stored("films:9");
      assert.deepEqual([now.mixed, now.lone], ["a\r\nb\nc", "a\rb"]);
      await page.keyboard.press("Escape");
      assert.equal(await panel.isVisible(), false, "a read only value is never an unsaved change");
    });

    await step("a record that leaves its page of the results is told", async () => {
      await send("POST", "/api/lab/indexes", { name: "reels", prefixes: ["reels:"], fields: [{ name: "title", type: "text" }, { name: "year", type: "numeric", sortable: true }] });
      for (let i = 1; i <= 6; i += 1) await send("PATCH", doc(`reels:${i}`), { fields: { title: `reel number${i}`, year: `${2000 + i}` } });
      await page.locator("#dataset-refresh").click();
      await pickIndex(page, "reels");
      await page.waitForFunction(() => lab.index === "reels" && labSearch.def);
      await page.fill("#lab-search-query", "reel");
      await page.fill("#lab-search-limit", "2");
      await page.locator("#lab-search-sort").selectOption("year");
      await page.locator("#lab-search-go").click();
      // The first moves to the last page, the second does not match any more.
      for (const [key, field, typed] of [["reels:1", "year", "2050"], ["reels:2", "title", "other"]]) {
        await result(key).click();
        await shown(key);
        await value(field).fill(typed);
        await saved();
        assert.equal(await text("record-said"), "Saved. The record is no longer on this page of the results: it does not match any more, or it moved to another page.");
        assert.equal(await panel.isVisible(), true);
        assert.equal(await result(key).count(), 0);
        await page.keyboard.press("Escape");
      }
    });

    await step("a record that leaves a form result is told", async () => {
      await pickIndex(page, "recent");
      await page.waitForFunction(() => lab.index === "recent" && labSearch.def);
      await page.locator("#search-way-form").check();
      await page.fill("#q-limit", "50");
      await page.locator("#q-run").click();
      const row = page.locator('#res-table [data-open-record="films:10"]');
      await row.click();
      await shown("films:10");
      await value("year").fill("1970");
      await saved();
      assert.equal(await text("record-said"), "Saved. The record no longer matches the search, so it left the results.");
      assert.equal(await panel.isVisible(), true);
      assert.equal(await row.count(), 0);
      await page.keyboard.press("Escape");
      await page.locator("#search-way-query").check();
    });

    await step("a late answer about the index does not touch another record", async () => {
      const late = (ms) => async (route) => { await new Promise((go) => setTimeout(go, ms)); await route.continue(); };
      const asked = (index) => page.waitForRequest((r) => r.url().includes("/api/data/records/") && r.url().endsWith(`collection=${index}`));
      const answered = (index) => page.waitForResponse((r) => r.url().includes("/api/data/records/films%3A3") && r.url().endsWith(`collection=${index}`));
      await pickIndex(page, "films");
      await openKey("films:3");
      await shown("films:3");
      await page.route("**/api/data/records/**", late(500));
      let [question, end] = [asked("recent"), answered("recent")];
      await pickIndex(page, "recent");
      await question;
      await page.locator("#record-close").click();
      await (await end).finished();
      assert.equal(await panel.isVisible(), false);
      // The same while the next record is still being read.
      await pickIndex(page, "films");
      await openKey("films:3");
      await shown("films:3");
      [question, end] = [asked("recent"), answered("recent")];
      await pickIndex(page, "recent");
      await question;
      await page.route(`**${doc("films:4")}`, late(1000));
      await openKey("films:4");
      await (await end).finished();
      await shown("films:4");
      assert.equal(await text("record-place"), "Not in the index recent");
      await page.unroute("**/api/data/records/**");
      await page.unroute(`**${doc("films:4")}`);
      await page.keyboard.press("Escape");
      await pickIndex(page, "films");
      assert.deepEqual(problems.filter((each) => /^pageerror/.test(each)), []);
    });

    await step("closing during a save says that it is being saved", async () => {
      let go;
      const held = new Promise((resolve) => { go = resolve; });
      await openKey("films:4");
      await shown("films:4");
      await page.route(`**${doc("films:4")}`, async (route) => { if (route.request().method() === "PATCH") await held; await route.continue(); });
      await value("note").fill("on its way");
      await page.locator("#record-save").click();
      await page.keyboard.press("Escape");
      await page.waitForFunction(() => document.querySelector("#confirm").open);
      assert.match(await text("confirm-text"), /^The changes to films:4 are being saved\./);
      await page.locator("#confirm-cancel").click();
      go();
      await page.waitForFunction(() => !record.busy && /^Saved\./.test(document.querySelector("#record-said").textContent));
      await page.unroute(`**${doc("films:4")}`);
      assert.equal((await stored("films:4")).note, "on its way");
      await page.keyboard.press("Escape");
      // Leaving while the save still reads the record does not stop it either.
      await openKey("films:4");
      await shown("films:4");
      let release;
      const reading = new Promise((resolve) => { release = resolve; });
      await page.route(`**${doc("films:4")}`, async (route) => { if (route.request().method() === "GET") await reading; await route.continue(); });
      await value("note").fill("left early");
      const before = patches.length;
      const asked = page.waitForRequest((r) => r.method() === "GET" && r.url().endsWith(doc("films:4")));
      await page.locator("#record-save").click();
      await asked;
      await page.keyboard.press("Escape");
      await page.waitForFunction(() => document.querySelector("#confirm").open);
      await page.locator("#confirm-ok").click();
      await panel.waitFor({ state: "hidden" });
      assert.equal(patches.length, before);
      const written = page.waitForResponse((r) => r.request().method() === "PATCH" && r.url().endsWith(doc("films:4")));
      release();
      assert.ok((await written).ok());
      assert.equal(await panel.isVisible(), false);
      assert.deepEqual(patches.slice(before), [{ fields: { note: "left early" } }]);
      assert.equal((await stored("films:4")).note, "left early");
      await page.unroute(`**${doc("films:4")}`);
    });

    await step("a definition on its way during a save is read again", async () => {
      let go;
      const held = new Promise((resolve) => { go = resolve; });
      let first = true;
      await page.route("**/api/lab/indexes/films", async (route) => {
        if (first) { first = false; await held; }
        await route.continue();
      });
      await page.reload();
      await page.waitForFunction(() => lab.index === "films" && labIdx.reads.has("films"));
      await openKey("films:4");
      await shown("films:4");
      assert.equal(await page.evaluate(() => labIdx.details.has("films")), false);
      await value("note").fill("early");
      await saved();
      go();
      await page.waitForFunction(() => document.querySelector('[data-record-field="title"] .sl-chips').innerText === "text");
      await page.unroute("**/api/lab/indexes/films");
      await page.keyboard.press("Escape");
    });

    await step("unsaved changes ask first", async () => {
      await pickIndex(page, "films");
      await page.waitForFunction(() => lab.index === "films" && labSearch.def);
      await page.locator("#lab-search-go").click();
      await result("films:3").click();
      await shown("films:3");
      await value("title").fill("half typed");
      await page.keyboard.press("Escape");
      await page.waitForFunction(() => document.querySelector("#confirm").open);
      await page.keyboard.press("Escape"); // Escape leaves the question, not the panel
      await page.waitForFunction(() => !document.querySelector("#confirm").open);
      assert.equal(await value("title").inputValue(), "half typed");
      await page.locator("#record-close").click();
      await answer(false);
      await result("films:4").click();
      await answer(false);
      assert.equal(await text("record-title"), "films:3");
      // Another index and another page keep the panel and what is typed.
      await pickIndex(page, "recent");
      await page.waitForFunction(() => /^Not in the index recent$/.test(document.querySelector("#record-place").innerText));
      await page.locator("#tab-aggregate").click();
      await page.locator("#tab-search").click();
      await pickIndex(page, "films");
      assert.equal(await value("title").inputValue(), "half typed");
      // So does leaving the playground.
      const left = page.waitForEvent("dialog").then(async (dialog) => { const type = dialog.type(); await dialog.accept(); return type; });
      await page.reload();
      assert.equal(await left, "beforeunload");
      assert.equal((await stored("films:3")).title, "film number3");
      await page.waitForFunction(() => lab.index === "films" && labSearch.def);
      await openKey("films:3");
      await shown("films:3");
      await value("title").fill("half typed");
      await openKey("films:4");
      await answer(true);
      await shown("films:4");
      await page.keyboard.press("Escape");
      assert.equal(await panel.isVisible(), false, "nothing is changed, so nothing is asked");
    });

    await step("a narrow window shows the panel over the results", async () => {
      await page.setViewportSize({ width: 390, height: 800 });
      await openKey("films:1");
      await shown("films:1");
      const box = await panel.boundingBox();
      assert.ok(box.x >= 0 && box.x + box.width <= 390 && box.y === 0, JSON.stringify(box));
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth) <= 390);
      assert.ok(await panel.evaluate((node) => node.scrollWidth <= node.clientWidth));
      await page.screenshot({ path: path.join(SHOTS, "record-narrow.png") });
      await page.keyboard.press("Escape");
      assert.equal(await page.evaluate(() => document.activeElement.id), "record-key");
    });

    assert.equal(problems.filter((text) => /status of 400/.test(text)).length, expected);
    assert.deepEqual(problems.filter((text) => !/status of 400/.test(text)), []);
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} record steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
