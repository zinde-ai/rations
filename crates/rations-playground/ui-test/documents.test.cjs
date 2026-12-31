// Browser test of the Documents page and of what the record panel does besides saving: replace, delete, time to live and
// field operations, on a playground of its own. Run it with `ui-test/run.sh`.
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
  const text = (id) => page.locator(`#${id}`).innerText();
  const said = (id, pattern) => page.waitForFunction(([i, p]) => new RegExp(p).test(document.getElementById(i).textContent), [id, pattern]);
  const value = (name) => page.locator(`[data-record-field="${name}"] textarea`);
  const list = (prefix) => page.locator(`.dc-list[data-prefix="${prefix}"]`);
  const keys = (prefix) => list(prefix).locator("[data-open-record]").allInnerTexts();
  const row = (key) => page.locator(`.dc-list [data-open-record="${key}"]`);
  const settled = (key) => page.waitForFunction((k) => record.key === k && record.fields && !record.busy && typeof record.place === "boolean", key);
  const openRow = async (key) => { await row(key).click(); await settled(key); };
  const openPage = async (index) => {
    await page.locator("#tab-documents").click();
    await page.waitForFunction((n) => datasetOf(n), index);
    await pickIndex(page, index);
    await page.waitForFunction((n) => lab.index === n && docs.lists.length && docs.lists.every((each) => each.page), index);
  };
  const confirmed = async (pattern, ok = true) => {
    await page.waitForFunction(() => document.querySelector("#confirm").open);
    assert.match(await text("confirm-text"), pattern);
    await page.locator(ok ? "#confirm-ok" : "#confirm-cancel").click();
  };
  const search = async (query) => {
    await page.locator("#tab-search").click();
    await page.waitForFunction((n) => labSearch.def && lab.index === n, "films");
    await page.fill("#lab-search-query", query);
    const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search") && r.request().postDataJSON().query === query);
    await page.locator("#lab-search-go").click();
    await (await answered).finished();
    await page.locator("#lab-search-table [data-open-record]").first().waitFor();
    return page.locator("#lab-search-table [data-open-record]");
  };
  const runOp = async (op, inputs = {}) => {
    await page.locator("#field-op").selectOption(op);
    for (const [name, typed] of Object.entries(inputs)) {
      const input = page.locator(`#field-op-${name}`);
      if (typeof typed === "boolean") await input.setChecked(typed); else await input.fill(typed);
    }
    await page.locator("#field-op-run").click();
    await page.waitForFunction(() => !record.busy && (!document.querySelector("#field-op-answer").hidden || !document.querySelector("#field-op-error").hidden));
  };
  const answer = async (op, inputs) => {
    await runOp(op, inputs);
    assert.equal(await page.locator("#field-op-error").isVisible(), false, `${op}: ${await page.locator("#field-op-error").textContent()}`);
    return page.locator("#field-op-answer").textContent();
  };

  try {
    await send("POST", "/api/lab/indexes", { name: "films", prefixes: ["films:"], fields: [
      { name: "title", type: "text" }, { name: "year", type: "numeric", sortable: true }, { name: "genre", type: "tag" }] });
    await send("POST", "/api/lab/indexes", { name: "pets", prefixes: ["cats:", "dogs:"], fields: [{ name: "name", type: "text" }] });
    const rows = Array.from({ length: 23 }, (_, i) => ({ id: String(i + 1).padStart(2, "0"), title: `film number${i + 1}`, year: `${1990 + i}` }));
    await send("POST", "/api/datasets/import/load", { format: "json", text: JSON.stringify(rows), prefix: "films:", id_column: "id", background: false });
    for (const key of ["cats:1", "cats:2", "dogs:1", "birds:1"]) await send("PATCH", doc(key), { fields: { name: key } });

    await step("a typed document is searchable at once", async () => {
      await page.goto(`${url}#documents?index=films`);
      await row("films:01").waitFor();
      await page.locator("#docs-new-open").click();
      assert.equal(await page.locator("#docs-new-key").inputValue(), "films:");
      assert.deepEqual(await page.locator("[data-new-field]").evaluateAll((all) => all.map((node) => node.dataset.newField)), ["title", "year", "genre"]);
      await page.locator("#docs-new-go").click();
      assert.match(await text("docs-new-problem"), /rest of the key/);
      await page.fill("#docs-new-key", "cats:9");
      await page.locator("#docs-new-go").click();
      assert.match(await text("docs-new-problem"), /must start with films:/);
      await page.fill("#docs-new-key", "films:01");
      await page.fill('[data-new-field="title"]', "typed <b>comet</b>");
      await page.locator("#docs-new-go").click();
      await said("docs-new-problem", "is taken");
      assert.equal((await stored("films:01")).title, "film number1");
      await page.fill("#docs-new-key", "films:00");
      await page.fill('[data-new-field="year"]', "soon");
      expected += 1;
      await page.locator("#docs-new-go").click();
      await said("docs-new-problem", "not a number");
      await page.fill('[data-new-field="year"]', "2031");
      await page.locator("#docs-new-go").click();
      await said("docs-said", "^Added films:00\\.$");
      assert.deepEqual(await stored("films:00"), { title: "typed <b>comet</b>", year: "2031" });
      assert.equal(await page.locator("#docs-new-key").inputValue(), "films:");
      await row("films:00").waitFor();
      await page.screenshot({ path: path.join(SHOTS, "documents.png") });
      const found = await search("comet");
      await found.first().click();
      await settled("films:00");
      await value("title").fill("typed meteor");
      await page.locator("#record-save").click();
      await said("record-said", "^Saved\\.");
      await page.keyboard.press("Escape");
      assert.deepEqual(await (await search("meteor")).allInnerTexts(), ["films:00"]);
    });

    await step("save and replace differ", async () => {
      await openPage("films");
      await openRow("films:01");
      await send("PATCH", doc("films:01"), { fields: { note: "from elsewhere" } });
      await value("title").fill("film saved");
      await page.locator("#record-save").click();
      await said("record-said", "^Saved\\.");
      assert.deepEqual(await stored("films:01"), { id: "01", title: "film saved", year: "1990", note: "from elsewhere" });
      // Replace sends what is on screen: not the field that is left out, nor one it does not know.
      await page.locator('[data-record-field="note"] [data-leave-out]').click();
      await page.locator("#record-save").click();
      assert.match(await text("record-said"), /^Nothing is changed\. Replace removes/);
      await send("PATCH", doc("films:01"), { fields: { late: "unseen" } });
      await value("title").fill("film replaced");
      await page.locator("#record-replace").click();
      await said("record-said", "^Replaced\\. 2 other fields were removed\\.");
      assert.deepEqual(await stored("films:01"), { id: "01", title: "film replaced", year: "1990" });
      assert.equal(await page.locator("[data-record-field]").count(), 3);
      // What reads the record as the index has it, from a master or a replica.
      for (const from of ["master", "replica_ok"]) {
        const asked = page.waitForRequest((r) => r.url().includes(`collection=films&read_preference=${from}`));
        await page.locator("#record-read-from").selectOption(from);
        await page.locator("#record-read-go").click();
        await asked;
        await said("record-read-answer", "^Found in the index films\\n[^]*title = film replaced");
      }
      await page.keyboard.press("Escape");
      assert.equal(await page.locator("#record-panel").isVisible(), false, "nothing is left unsaved");
      await openRow("films:02");
      await page.locator("#record-delete").click();
      await confirmed(/films:02/, false);
      assert.equal((await send("GET", doc("films:02"))).found, true);
      await page.locator("#record-delete").click();
      await confirmed(/films:02/);
      await page.locator("#record-panel").waitFor({ state: "hidden" });
      assert.equal((await send("GET", doc("films:02"))).found, false);
      assert.equal(await row("films:02").count(), 0);
    });

    await step("the list stays in the dataset", async () => {
      await page.locator("#docs-limit").selectOption("10");
      const seen = [];
      for (let at = 1; at <= 3; at += 1) {
        await page.waitForFunction((n) => document.querySelector("[data-page]").innerText === `Page ${n}` && !document.querySelector('[data-turn="prev"]').matches(n === 1 ? ":enabled" : ":disabled"), at);
        await page.waitForFunction((n) => document.querySelectorAll(".dc-list [data-open-record]").length === n, at < 3 ? 10 : 3);
        seen.push(...await keys("films:"));
        if (at < 3) await page.locator('[data-turn="next"]').click();
      }
      assert.deepEqual(seen, ["films:00", "films:01", ...Array.from({ length: 21 }, (_, i) => `films:${String(i + 3).padStart(2, "0")}`)]);
      assert.equal(await page.locator('[data-turn="next"]').isDisabled(), true);
      await page.locator('[data-turn="prev"]').click();
      await row("films:12").waitFor();
      // A slow answer about the first dataset does not reach the second.
      let go;
      const held = new Promise((resolve) => { go = resolve; });
      await page.route("**/api/lab/keys?prefix=films*", async (route) => { await held; await route.continue(); });
      const late = page.waitForResponse((r) => r.url().includes("keys?prefix=films"));
      await page.locator('[data-turn="prev"]').click();
      await openPage("pets");
      await row("dogs:1").waitFor();
      go();
      await (await late).finished();
      await page.unroute("**/api/lab/keys?prefix=films*");
      assert.deepEqual([await keys("cats:"), await keys("dogs:")], [["cats:1", "cats:2"], ["dogs:1"]]);
      assert.equal(await page.locator(".dc-list").count(), 2);
      await page.locator("#docs-new-prefix").selectOption("dogs:");
      assert.equal(await page.locator("#docs-new-key").inputValue(), "dogs:");
      await openPage("films");
      await row("films:00").waitFor();
      assert.equal(await page.locator(".dc-list").count(), 1);
    });

    await step("documents expire", async () => {
      await openRow("films:03");
      await page.locator("#record-ttl-set").click();
      assert.match(await text("record-ttl-error"), /whole number of seconds/);
      await value("title").fill("half typed");
      await page.fill("#record-ttl-seconds", "7200");
      await page.locator("#record-ttl-set").click();
      await said("record-ttl-said", "is set");
      assert.equal(await text("record-ttl"), "Expires in 2h");
      assert.equal(await value("title").inputValue(), "half typed", "what is typed stays");
      await page.locator("#record-ttl-clear").click();
      await said("record-ttl-said", "does not expire any more");
      assert.equal(await text("record-ttl"), "Does not expire");
      assert.equal((await stored("films:03")).title, "film number3");
      await page.locator("#record-ttl-how").selectOption("at");
      await page.fill("#record-ttl-at", "2001-01-01T00:00");
      await page.locator("#record-ttl-set").click();
      assert.match(await text("record-ttl-error"), /has passed/);
      await page.fill("#record-ttl-at", "2090-01-01T00:00");
      await page.locator("#record-ttl-set").click();
      await said("record-ttl-said", "is set");
      assert.ok((await send("GET", "/api/lab/ttl/films%3A03")).remaining_ms > 1e12);
      await page.locator("#record-ttl-how").selectOption("seconds");
      await page.fill("#record-ttl-seconds", "1");
      await page.locator("#record-ttl-set").click();
      await said("record-ttl-said", "is set");
      await page.waitForTimeout(1300);
      await page.keyboard.press("Escape");
      await confirmed(/not saved/);
      await page.locator("#dataset-refresh").click();
      await row("films:03").waitFor({ state: "detached" });
      assert.equal(await row("films:04").count(), 1);
    });

    await step("several documents can be deleted", async () => {
      for (const key of ["films:04", "films:05", "films:06"]) await page.locator(`[data-tick="${key}"]`).check();
      assert.equal(await text("docs-ticked"), "3 documents ticked");
      await page.locator("#docs-exist").click();
      await said("docs-said", "^All 3 ticked documents exist\\.$");
      await send("DELETE", doc("films:06"));
      await page.locator("#docs-exist").click();
      await said("docs-said", "^2 of 3 documents exist\\.");
      await page.locator("#docs-delete").click();
      await confirmed(/films:04\nfilms:05\nfilms:06/, false);
      assert.equal((await send("GET", doc("films:04"))).found, true);
      await page.locator("#docs-delete").click();
      await confirmed(/films:04/);
      await said("docs-said", "^Deleted 2 documents\\. The others were gone already\\.$");
      assert.equal((await send("GET", doc("films:04"))).found, false);
      assert.equal(await row("films:05").count(), 0);
      assert.equal(await row("films:07").count(), 1);
      assert.equal(await page.locator("#docs-delete").isDisabled(), true);
      // The last page goes when all of its documents do.
      await page.locator("#docs-limit").selectOption("10");
      await page.locator('[data-turn="next"]').click();
      await row("films:20").waitFor();
      await page.locator("[data-tick-all]").check();
      await page.locator("#docs-delete").click();
      await confirmed(/films:20/);
      await said("docs-said", "^Deleted ");
      await page.waitForFunction(() => document.querySelector("[data-page]").innerText === "Page 1");
    });

    await step("every field operation runs", async () => {
      await send("PUT", doc("films:10"), { fields: { title: "ten", year: "1999", price: "2.5", big: "9007199254740993" } });
      await openRow("films:10");
      const expectations = [
        ["get", { field: "title" }, /^title = ten$/],
        ["get-many", { fields: "title\nnope" }, /^title = ten\nnope: no such field$/],
        ["has", { field: "nope" }, /^The field nope does not exist\.$/],
        ["count", {}, /^4 fields$/],
        ["names", {}, ["big", "price", "title", "year"]],
        ["values", {}, ["1999", "2.5", "9007199254740993", "ten"]],
        ["length", { field: "title" }, /^The value of title has 3 bytes\.$/],
        ["random", { count: "4", with_values: true }, ["big = 9007199254740993", "price = 2.5", "title = ten", "year = 1999"]],
        ["matching", { pattern: "p*", no_values: false }, /^price = 2\.5$/],
        ["set-if-absent", { field: "title", value: "other" }, /^Not set: the record has a field title already\.$/],
        ["set-if-absent", { field: "note", value: "new" }, /^Set note\.$/],
        ["remove", { fields: "note\nnope" }, /^Removed 1 field\.$/],
        ["increment", { field: "big", by: "9007199254740993" }, /^big is now 18014398509481986\.$/],
        ["increment-float", { field: "price", by: "0.25" }, /^price is now 2\.75\.$/],
      ];
      const offered = await page.locator("#field-op option").evaluateAll((all) => all.map((node) => node.value));
      assert.deepEqual(offered, [...new Set(expectations.map(([op]) => op))]);
      for (const [op, inputs, expect] of expectations) {
        const got = await answer(op, inputs);
        // The server gives these in no order.
        if (Array.isArray(expect)) assert.deepEqual(got.split("\n").sort(), expect, op); else assert.match(got, expect, op);
      }
      assert.equal(await value("price").inputValue(), "2.75", "the record was read again");
      assert.equal(await value("big").inputValue(), "18014398509481986");
      await page.locator("#field-op").selectOption("increment");
      await page.fill("#field-op-field", "big");
      await page.fill("#field-op-by", "-9007199254740993");
      assert.match(await page.locator("#field-op-json").textContent(), /"by": "-9007199254740993"/);
      assert.equal(await page.locator("#field-op-value").isVisible(), false, "only the inputs it needs");
      await page.screenshot({ path: path.join(SHOTS, "document-fields.png") });
      // Taking the last field away takes the record away, and the panel says so.
      await page.keyboard.press("Escape");
      await openRow("films:11");
      await answer("count");
      await page.locator("#field-op").selectOption("remove");
      await page.fill("#field-op-fields", "id\ntitle\nyear");
      await page.locator("#field-op-run").click();
      await said("record-missing", "^Removed 3 fields\\. There is no record with the key films:11 any more\\.$");
      await page.keyboard.press("Escape");
    });

    await step("an increment reaches the index", async () => {
      await openRow("films:10");
      assert.equal(await answer("increment", { field: "year", by: "101" }), "year is now 2100.");
      assert.equal(await value("year").inputValue(), "2100");
      await page.keyboard.press("Escape");
      assert.deepEqual(await (await search("@year:[2100 2100]")).allInnerTexts(), ["films:10"]);
    });

    await step("a refused field operation shows why", async () => {
      await openPage("films");
      await openRow("films:10");
      for (const op of ["increment", "increment-float"]) {
        expected += 1;
        await runOp(op, { field: "title", by: "1" });
        assert.match(await text("field-op-error"), /not an? (integer|number|float|valid float)/i, op);
      }
      assert.equal((await stored("films:10")).title, "ten");
      // An increment does not make a record again that is gone.
      await send("DELETE", doc("films:10"));
      await runOp("increment", { field: "year", by: "1" });
      assert.match(await text("field-op-error"), /the record is gone/);
      assert.equal((await send("GET", doc("films:10"))).found, false);
      await page.keyboard.press("Escape");
    });

    await step("replace sends only what it can keep", async () => {
      await send("POST", "/api/lab/indexes", { name: "extra", prefixes: ["extra:"], fields: [{ name: "title", type: "text" }] });
      const mixed = "a\r\nb\nc";
      await send("PATCH", doc("extra:1"), { fields: { title: "one", mixed } });
      await openPage("extra");
      const puts = [];
      const count = (request) => { if (request.method() === "PUT" && request.url().includes("/api/lab/documents/")) puts.push(request.postDataJSON()); };
      page.on("request", count);
      // The routes write text only, so a value that is not text is put into the answer.
      const route = `**${doc("extra:1")}`;
      await page.route(route, async (call) => {
        if (call.request().method() !== "GET") { await call.continue(); return; }
        const response = await call.fetch();
        const json = await response.json();
        json.fields.cover = "\ufffdPNG";
        json.binary = ["cover"];
        await call.fulfill({ response, json });
      });
      await openRow("extra:1");
      assert.equal(await value("mixed").isEditable(), false);
      await value("title").fill("two");
      await page.locator("#record-replace").click();
      assert.match(await text("record-error"), /^Replace cannot send cover/);
      assert.deepEqual(puts, []);
      await page.locator('[data-record-field="cover"] [data-leave-out]').click();
      await page.locator("#record-replace").click();
      await said("record-said", "^Replaced\\.");
      assert.deepEqual(puts, [{ fields: { title: "two", mixed } }]);
      assert.deepEqual(await stored("extra:1"), { title: "two", mixed });
      await page.unroute(route);
      page.off("request", count);
      await page.keyboard.press("Escape");
      // A record that is gone is not made again.
      await openRow("extra:1");
      await send("DELETE", doc("extra:1"));
      await value("title").fill("three");
      await page.locator("#record-replace").click();
      await said("record-error", "the record is gone");
      assert.equal((await send("GET", doc("extra:1"))).found, false);
      await page.keyboard.press("Escape");
      await confirmed(/not saved/);
    });

    await step("a new field never takes the place of a stored one", async () => {
      await send("PATCH", doc("extra:2"), { fields: { title: "stored" } });
      await openPage("extra");
      await openRow("extra:2");
      await value("title").fill("half typed");
      await page.locator("#record-add").click();
      await page.keyboard.type("title");
      await page.fill("#record-ttl-seconds", "7200");
      await page.locator("#record-ttl-set").click();
      await said("record-ttl-said", "is set");
      assert.equal(await value("title").inputValue(), "half typed");
      assert.equal(await page.locator("[data-added] input").inputValue(), "title");
      for (const id of ["record-save", "record-replace"]) {
        await page.locator(`#${id}`).click();
        assert.equal(await text("record-error"), "The record has the field title already.");
      }
      assert.deepEqual(await stored("extra:2"), { title: "stored" });
      await page.locator('[aria-label="Remove the new field"]').click();
      await page.locator("#record-save").click();
      await said("record-said", "^Saved\\.");
      assert.deepEqual(await stored("extra:2"), { title: "half typed" });
      await page.keyboard.press("Escape");
    });

    // Lets a write through and fails the read of the record that follows it.
    const failReadAfter = async (key, method) => {
      let written = false;
      await page.route(`**${doc(key)}`, async (call) => {
        const asked = call.request().method();
        if (asked === method) written = true;
        if (asked === "GET" && written) await call.fulfill({ status: 400, json: { error: "no read now" } }); else await call.continue();
      });
      expected += 1;
    };

    await step("a write whose read fails is not written twice", async () => {
      await send("PATCH", doc("extra:3"), { fields: { title: "three", note: "old" } });
      await openPage("extra");
      await openRow("extra:3");
      await page.locator('[data-record-field="note"] [data-leave-out]').click();
      await failReadAfter("extra:3", "PUT");
      await page.locator("#record-replace").click();
      await said("record-error", "^Written, but the record could not be read again");
      await page.unroute(`**${doc("extra:3")}`);
      assert.deepEqual(await stored("extra:3"), { title: "three" });
      assert.equal(await page.locator('[data-record-field="note"]').count(), 0);
      await page.locator("#record-replace").click();
      await said("record-said", "^Replaced\\.");
      assert.deepEqual(await stored("extra:3"), { title: "three" });
      // A new field that was saved is a stored one, also before it was read again.
      await page.locator("#record-add").click();
      await page.keyboard.type("more");
      await page.locator("[data-added] textarea").fill("1");
      await failReadAfter("extra:3", "PATCH");
      await page.locator("#record-save").click();
      await said("record-error", "^Written, but the record could not be read again");
      await page.unroute(`**${doc("extra:3")}`);
      await page.locator("[data-added] textarea").fill("2");
      await page.fill("#record-ttl-seconds", "7200");
      await page.locator("#record-ttl-set").click();
      await said("record-ttl-said", "is set");
      assert.equal(await value("more").inputValue(), "2");
      await page.locator("#record-save").click();
      await said("record-said", "^Saved\\.");
      assert.deepEqual(await stored("extra:3"), { title: "three", more: "2" });
      await page.keyboard.press("Escape");
    });

    await step("every key is listed once, and a dictionary is no document", async () => {
      await send("POST", "/api/lab/indexes", { name: "nested", prefixes: ["a:", "a:b:"], fields: [{ name: "title", type: "text" }] });
      for (const key of ["a:1", "a:b:2"]) await send("PATCH", doc(key), { fields: { title: key } });
      await send("POST", "/api/lab/suggestions/add", { dict: "a:dict", text: "word", score: 1 });
      await openPage("nested");
      assert.equal(await page.locator(".dc-list").count(), 1);
      const listed = await page.locator(".dc-list [data-key]").evaluateAll((all) => all.map((node) => node.dataset.key));
      assert.deepEqual(listed.sort(), ["a:1", "a:b:2", "a:dict"]);
      const dictionary = page.locator('.dc-list [data-key="a:dict"]');
      assert.match(await dictionary.innerText(), /a suggestion dictionary, not a document/);
      assert.equal(await dictionary.locator("input, button").count(), 0);
      await page.locator("[data-tick-all]").check();
      assert.equal(await text("docs-ticked"), "2 documents ticked");
      assert.deepEqual(await page.evaluate(() => [...docs.ticked].sort()), ["a:1", "a:b:2"]);
      // A record deleted from the panel is not ticked any more.
      await openRow("a:1");
      await page.locator("#record-delete").click();
      await confirmed(/a:1/);
      await page.locator("#record-panel").waitFor({ state: "hidden" });
      assert.equal(await text("docs-ticked"), "1 document ticked");
    });

    // Holds the first call of a route that `match` picks until `go()`; `answered` holds the answer, not the call.
    // `here()` waits for that call and fails when it does not come in time.
    const hold = async (route, { answered = false, match = () => true } = {}) => {
      let go;
      let arrived;
      const held = new Promise((resolve) => { go = resolve; });
      const came = new Promise((resolve) => { arrived = resolve; });
      const here = () => new Promise((resolve, reject) => {
        const limit = setTimeout(() => reject(new Error(`no call of ${route} to hold came in 30 s`)), 30_000);
        came.then(() => { clearTimeout(limit); resolve(); });
      });
      let first = true;
      await page.route(route, async (call) => {
        if (!first || !match(call.request())) { await call.continue(); return; }
        first = false;
        const response = answered ? await call.fetch() : null;
        arrived();
        await held;
        if (response) await call.fulfill({ response }); else await call.continue();
      });
      return { go, here };
    };
    const add = async (key, title) => {
      if (!await page.locator("#docs-new").isVisible()) await page.locator("#docs-new-open").click();
      await page.fill("#docs-new-key", key);
      await page.fill('[data-new-field="title"]', title);
      await page.locator("#docs-new-go").click();
    };

    await step("a write overtakes the reads before it", async () => {
      // The first read of the list is answered before the document is added, and arrives after.
      const list = await hold("**/api/lab/keys?prefix=extra*", { answered: true });
      await page.locator("#tab-documents").click();
      await pickIndex(page, "extra");
      await list.here();
      // A read of the definition that is still on its way would be joined, and no call would come to hold.
      await page.waitForFunction(() => lab.index === "extra" && labIdx.reads.size === 0);
      const definition = await hold("**/api/lab/indexes/extra", { answered: true });
      await page.evaluate(() => { labReloadAll(); });
      await definition.here();
      await add("extra:4", "four");
      await said("docs-said", "^Added extra:4\\.$");
      list.go();
      definition.go();
      await row("extra:4").waitFor();
      await page.waitForFunction(() => labIdx.reads.size === 0 && labIdx.details.get("extra").num_docs === 3);
      await page.unroute("**/api/lab/keys?prefix=extra*");
      await page.unroute("**/api/lab/indexes/extra");
      const again = await hold("**/api/lab/indexes/extra", { answered: true });
      await page.evaluate(() => { labReloadAll(); });
      await again.here();
      await page.locator('[data-tick="extra:4"]').check();
      await page.locator("#docs-delete").click();
      await confirmed(/extra:4/);
      await said("docs-said", "^Deleted 1 document\\.$");
      again.go();
      await page.waitForFunction(() => labIdx.reads.size === 0 && labIdx.details.get("extra").num_docs === 2);
      await page.unroute("**/api/lab/indexes/extra");
    });

    await step("a slow write belongs to its dataset", async () => {
      const slow = await hold(`**${doc("extra:5")}`, { match: (request) => request.method() === "PATCH" });
      await add("extra:5", "five");
      await slow.here();
      for (const selector of ["#docs-new-key", '[data-new-field="title"]', "#docs-new-go"]) assert.equal(await page.locator(selector).isDisabled(), true, selector);
      slow.go();
      await said("docs-said", "^Added extra:5\\.$");
      await page.waitForFunction(() => document.activeElement.id === "docs-new-key");
      await page.unroute(`**${doc("extra:5")}`);
      // What fails after another dataset was chosen is told in a toast, not on the page of that one.
      const fails = async (route, start, pattern) => {
        let go;
        const held = new Promise((resolve) => { go = resolve; });
        const asked = page.waitForRequest(route);
        await page.route(route, async (call) => { await held; await call.fulfill({ status: 400, json: { error: "refused late" } }); });
        expected += 1;
        await start();
        await asked;
        await openPage("pets");
        go();
        await page.locator(".toast.bad", { hasText: pattern }).waitFor();
        assert.equal(await page.evaluate(() => lab.boxes.get("documents").hidden && document.querySelector("#docs-new-problem").hidden), true);
        await page.unroute(route);
        await openPage("extra");
      };
      await fails(`**${doc("extra:6")}`, () => add("extra:6", "six"), /^extra:6 was not added: .*refused late/);
      await page.locator('[data-tick="extra:5"]').check();
      await fails("**/api/lab/keys/exists", () => page.locator("#docs-exist").click(), /^[^:]*refused late/);
    });

    await step("a narrow window shows the page and the panel", async () => {
      await openPage("films");
      await page.setViewportSize({ width: 390, height: 800 });
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth) <= 390);
      await openRow("films:07");
      assert.ok(await page.locator("#record-panel").evaluate((node) => node.scrollWidth <= node.clientWidth));
      await page.screenshot({ path: path.join(SHOTS, "documents-narrow.png") });
    });

    assert.equal(problems.filter((text) => /status of 400/.test(text)).length, expected);
    assert.deepEqual(problems.filter((text) => !/status of 400/.test(text)), []);
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} documents steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
