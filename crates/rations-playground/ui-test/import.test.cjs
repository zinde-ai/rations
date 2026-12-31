// Browser test of the owner's rows in bulk: the tab "Your data" of "New dataset", the card "Add rows", and another
// index on a dataset, on a playground of its own that starts without any index. Run it with `ui-test/run.sh`.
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
  page.on("console", (m) => { if (m.type() === "error") problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const get = async (route) => (await fetch(url + route)).json();
  const definition = (name) => get(`/api/lab/indexes/${encodeURIComponent(name)}`);
  const document = async (key) => (await get(`/api/lab/documents/${encodeURIComponent(key)}`)).fields;
  const text = (selector) => page.locator(selector).innerText();
  const field = (number, part) => page.locator(`#lab-fields [data-row="${number}"] [data-f="${part}"]`);
  const fieldNames = () => page.locator('#lab-fields [data-f="name"]').evaluateAll((all) => all.map((node) => node.value));
  const upload = (source, name, content) => page.setInputFiles(`#${source}-file`, { name, mimeType: "text/plain", buffer: Buffer.from(content) });
  const previewed = (source) => page.locator(`#${source}-result`).waitFor({ state: "visible" });
  const paste = async (source, content) => {
    await page.fill(`#${source}-text`, content);
    await page.locator(`#${source}-read`).click();
    await previewed(source);
  };
  const create = async (name) => {
    await page.locator("#ds-new-go").click();
    await page.waitForFunction((n) => lab.index === n && !datasetsPage.busy && !document.querySelector("#ds-new-said").hidden, name);
  };
  const addRows = async () => {
    await page.waitForFunction(() => importCard.checked);
    await page.locator("#ds-rows-go").click();
    await page.waitForFunction(() => !datasetsPage.busy && !document.querySelector("#ds-rows-said").hidden);
  };
  const search = async (index, query) => {
    const response = await fetch(`${url}/api/lab/search`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ index, query }) });
    assert.ok(response.ok, await response.clone().text());
    return (await response.json()).total;
  };
  const total = async (prefix) => (await get(`/api/lab/keys?prefix=${encodeURIComponent(prefix)}`)).total;
  const chosenColumn = (source) => page.locator(`#${source}-column`).evaluate((node) => node.selectedOptions[0].text);
  // Holds the next call of an import route until `release`, which returns once the page had time to use the answer.
  const hold = async (name) => {
    let arrive;
    let go;
    const arrived = new Promise((resolve) => { arrive = resolve; });
    const free = new Promise((resolve) => { go = resolve; });
    const pattern = `**/import/${name}`;
    const wait = async (route) => { arrive(); await free; await route.fallback(); };
    await page.route(pattern, wait);
    return {
      arrived,
      async release() {
        const answered = page.waitForResponse((response) => response.url().endsWith(`/import/${name}`));
        go();
        await (await answered).finished();
        await page.waitForTimeout(100);
        await page.unroute(pattern, wait);
      },
    };
  };
  // A load that writes its rows, but the page is told that it failed.
  const failLoads = () => page.route("**/import/load", async (route) => {
    await route.fetch();
    await route.fulfill({ status: 503, contentType: "application/json", body: '{"error": "Unavailable: gone"}' });
  });
  const expectFailedCalls = () => assert.ok(problems.splice(0).every((p) => /Failed to load resource/.test(p)));

  try {
    await step("a csv becomes a searchable dataset", async () => {
      await page.goto(`${url}#datasets`);
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#ds-rows-card").isVisible(), false);
      await page.locator("#ds-tab-data").click();
      assert.equal(await page.locator("#ds-new-count").isVisible(), false, "no sample rows in this tab");
      await page.locator("#ds-new-go").click();
      assert.equal(await text("#ds-new-problem"), "Preview the rows first.");
      await upload("ds-import", "movies.csv", "id,title,genre,year\na1,Alien returns home at night,horror,1979\na2,Arrival of the quiet ships,drama,2016\na3,Heat in the big city,drama,1995\n");
      await previewed("ds-import");
      assert.equal(await text("#ds-import-summary"), "CSV · 3 rows");
      assert.equal(await page.locator("#ds-new-problem").isVisible(), false);
      assert.equal(await page.locator("#ds-import-table tbody tr").count(), 3);
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "movies");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "movies:");
      assert.deepEqual(await fieldNames(), ["id", "title", "genre", "year"]);
      assert.equal(await field(4, "type").inputValue(), "numeric");
      assert.match(await text('#lab-fields [data-row="4"] .sl-reason'), /^Suggested numeric: \S/);
      assert.deepEqual((await get("/api/lab/indexes")).names, [], "nothing is made before Create");
      assert.equal((await get("/api/lab/keys")).total, 0, "nothing is written before Create");
      await page.screenshot({ path: path.join(SHOTS, "import-preview.png"), fullPage: true });
      await create("movies");
      assert.match(await text("#ds-new-said"), /^Wrote 3 documents in \d+ ms\. movies now holds 3 documents\.$/);
      assert.match(await text("#ds-new-job-text"), /^import done · 3 \/ 3/);
      assert.equal((await document("movies:a1")).year, "1979");
      await page.locator("#ds-new-search").click();
      await page.waitForFunction(() => location.hash === "#search?index=movies");
      await page.fill("#lab-search-query", "alien");
      await page.locator("#lab-search-go").click();
      await page.locator("#lab-search-table tbody tr").first().waitFor();
      assert.match(await text("#lab-search-table tbody"), /movies:a1/);
      await page.locator("#tab-datasets").click();
    });

    await step("suggested fields can be changed", async () => {
      await upload("ds-import", "shops.csv", "id,city,stock,note\n1,Paris,5,x\n2,Rome,6,y\n");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "shops");
      await field(3, "type").selectOption("tag");
      await page.locator('#lab-fields [data-remove="4"]').click();
      // Another preview does not take the changes away without a question.
      await page.locator("#ds-import-read").click();
      await page.waitForSelector("#confirm[open]");
      await page.keyboard.press("Escape");
      await page.waitForFunction(() => !document.querySelector("#confirm").open);
      await page.fill("#ds-new-name", "stores");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "stores:");
      await page.locator("#ds-import-column").selectOption("city");
      await create("stores");
      const { prefixes, fields } = await definition("stores");
      assert.deepEqual(prefixes, ["stores:"]);
      assert.deepEqual(fields.map((f) => f.name), ["id", "city", "stock"]);
      assert.equal(fields[2].type, "tag");
      assert.deepEqual(await document("stores:Paris"), { id: "1", city: "Paris", stock: "5", note: "x" });
    });

    await step("json and json lines can be pasted", async () => {
      for (const [name, format, content] of [
        ["json", "JSON", '[{"title": "red kite over water"}, {"title": "blue kite", "n": 2}]'],
        ["lines", "JSON lines", '{"title": "red kite over water"}\n{"title": "blue kite", "n": 2}\n'],
      ]) {
        await paste("ds-import", content);
        assert.equal(await text("#ds-import-summary"), `${format} · 2 rows`);
        await page.waitForFunction(() => document.querySelector('#lab-fields [data-f="name"]').value === "title");
        await page.fill("#ds-new-name", name);
        await page.locator('#lab-fields [data-row="1"] [data-f="type"]').selectOption("text");
        await create(name);
        assert.equal(await search(name, "kite"), 2);
        assert.deepEqual(await document(`${name}:2`), { title: "blue kite", n: "2" }, "the row number is the id");
      }
      // A text that changed after its preview is not written.
      await paste("ds-import", '[{"a": 1}]');
      await page.fill("#ds-import-text", "a,a\n1,2");
      assert.equal(await page.locator("#ds-import-result").isVisible(), false);
      await page.locator("#ds-import-read").click();
      await page.locator("#ds-import-problem").waitFor({ state: "visible" });
      assert.match(await text("#ds-import-problem"), /the name "a" is there twice/);
      assert.ok(problems.splice(0).every((p) => /Failed to load resource/.test(p)));
      await page.setInputFiles("#ds-import-file", { name: "old.csv", mimeType: "text/csv", buffer: Buffer.from([0x61, 0x0a, 0xe9, 0x0a]) });
      await page.waitForFunction(() => /not UTF-8/.test(document.querySelector("#ds-import-problem").innerText));
      await page.fill("#ds-import-text", "");
    });

    await step("bulk rows join an existing dataset", async () => {
      const before = (await get("/api/lab/indexes")).names;
      await page.locator('#ds-list [data-ds="rows movies:"]').click();
      await page.waitForFunction(() => lab.index === "movies" && document.activeElement.id === "ds-more-text");
      assert.equal(await text("#ds-rows-prefix"), "movies:");
      await upload("ds-more", "more.csv", "id,title,studio\na2,Arrival again,north\nb1,Zodiac signs,south\n");
      await previewed("ds-more");
      await page.locator("#ds-rows-existing").waitFor({ state: "visible" });
      assert.match(await text("#ds-rows-existing"), /^1 row will change a document that exists: line 2 \(movies:a2\)\. /);
      assert.match(await text("#ds-rows-unknown"), /the column studio\./);
      await page.screenshot({ path: path.join(SHOTS, "import-add-rows.png"), fullPage: true });
      // Without ids the keys are row numbers, which are free here.
      await page.locator("#ds-more-column").selectOption({ index: 0 });
      await page.locator("#ds-rows-existing").waitFor({ state: "hidden" });
      await page.locator("#ds-more-column").selectOption("id");
      await page.locator("#ds-rows-existing").waitFor({ state: "visible" });
      await addRows();
      assert.match(await text("#ds-rows-said"), /^Wrote 2 documents in \d+ ms\. movies now holds 4 documents\.$/);
      assert.equal(await search("movies", "zodiac"), 1);
      assert.deepEqual(await document("movies:a2"), { id: "a2", title: "Arrival again", genre: "drama", year: "2016", studio: "north" });
      assert.deepEqual((await get("/api/lab/indexes")).names, before, "no index is made");
    });

    await step("a dataset with several prefixes takes rows under the chosen one", async () => {
      const response = await fetch(`${url}/api/lab/indexes`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ name: "both", prefixes: ["left:", "right:"], fields: [{ name: "t", type: "text" }] }) });
      assert.ok(response.ok);
      await page.locator("#dataset-refresh").click();
      await pickIndex(page, "both");
      await paste("ds-more", "t\nhello\n");
      await page.locator("#ds-rows-prefix").selectOption("right:");
      await addRows();
      assert.deepEqual(await document("right:1"), { t: "hello" });
      assert.deepEqual(await document("left:1"), {});
    });

    await step("the bulk request is shown", async () => {
      const long = `id,title\n1,${"word ".repeat(100)}\n`;
      await paste("ds-import", long);
      await page.fill("#ds-new-name", "it's");
      await page.locator("#ds-import details summary").click();
      const shown = await text("#ds-import-json");
      assert.match(shown, /^POST \/api\/datasets\/import\/load\n/);
      assert.match(shown, new RegExp(`… \\(${long.length} characters\\)`));
      assert.ok(!shown.includes(long.trim()), "the text is shortened");
      const curl = shown.split("\n").pop();
      assert.match(curl, /curl -X POST -H 'x-playground: 1'/);
      assert.ok(curl.endsWith(`'${url.replace(/\/$/, "")}/api/datasets/import/load'`), curl);
      assert.ok(curl.includes(`"prefix": "it'\\''s:"`), curl);
      assert.ok(curl.includes('"id_column": "id"'), curl);
      // The card "Add rows" shows its own.
      await pickIndex(page, "movies");
      await paste("ds-more", "id,title\nz1,Last\n");
      await page.locator("#ds-more details summary").click();
      assert.match((await text("#ds-more-json")).split("\n").pop(), /"prefix": "movies:".*\/api\/datasets\/import\/load'$/);
    });

    await step("a prefix in use gives a warning", async () => {
      await page.fill("#ds-new-prefixes", "movies:");
      assert.match(await text("#ds-new-note"), /^In use already \(movies:\)\..*your rows are mixed with them/);
      await page.fill("#ds-new-prefixes", "free:");
      assert.equal(await page.locator("#ds-new-note").isVisible(), false);
    });

    await step("skipped rows are reported", async () => {
      await paste("ds-import", "id,title,n\n1,one,1\nbad\n1,again,2\n3,three,3\n");
      assert.equal(await text("#ds-import-summary"), "CSV · 3 rows · 1 row with an error, left out");
      assert.match(await text("#ds-import-errors"), /^line 3 · the row has 1 cells, the header has 3$/);
      await page.waitForFunction(() => document.querySelectorAll("#lab-fields [data-row]").length === 3);
      assert.equal(await page.locator("#ds-import-column").evaluate((node) => node.selectedIndex), 0, "a column with a repeated value is not suggested");
      await page.locator("#ds-import-column").selectOption("id");
      await page.fill("#ds-new-name", "partly");
      await page.fill("#ds-new-prefixes", "partly:");
      await create("partly");
      assert.match(await text("#ds-new-said"), /^Wrote 2 documents in \d+ ms\. Skipped 2 rows\. partly now holds 2 documents\.$/);
      assert.deepEqual(await page.locator("#ds-new-skipped li").allInnerTexts(), [
        "line 3 · the row has 1 cells, the header has 3",
        "line 4 · partly:1 · the id is already used on line 2",
      ]);
      // A value that does not fit the index is refused by the server.
      await paste("ds-more", "id,n\n7,many\n8,8\n");
      await addRows();
      assert.match(await text("#ds-rows-said"), /^Wrote 1 document in \d+ ms\. Skipped 1 row\./);
      assert.match(await text("#ds-rows-skipped"), /^line 2 · partly:7 · \S/);
    });

    await step("a second index is searched on its own fields", async () => {
      await page.locator('#ds-list [data-ds="index movies:"]').click();
      await page.locator('#ds-new-names [data-name="studio"]').waitFor();
      assert.equal(await page.locator("#ds-tab-fields").getAttribute("aria-selected"), "true");
      assert.equal(await page.locator("#ds-new-prefixes").getAttribute("readonly"), "");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "movies:");
      assert.equal(await page.locator("#ds-new-count").inputValue(), "0", "no sample rows among the documents");
      await page.locator('#ds-new-names [data-name="studio"]').click();
      assert.deepEqual(await fieldNames(), ["studio"]);
      assert.equal(await page.locator('#ds-new-names [data-name="studio"]').count(), 0, "it is in the form now");
      await page.fill("#ds-new-name", "studios");
      await page.screenshot({ path: path.join(SHOTS, "import-another-index.png"), fullPage: true });
      await create("studios");
      const made = await definition("studios");
      assert.deepEqual([made.prefixes, made.fields.map((f) => f.name)], [["movies:"], ["studio"]]);
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["movies", "studios"]);
      assert.equal(await search("studios", "south"), 1);
      assert.equal(await search("studios", "zodiac"), 0);
      assert.equal(await search("movies", "south"), 0);
      assert.equal(await page.locator("#ds-new-prefixes").getAttribute("readonly"), null, "the form is free again");
      assert.equal(await page.locator("#ds-new-count").inputValue(), "1000");
    });

    await step("a failed load keeps the rows", async () => {
      await page.route("**/import/load", (route) => route.fulfill({ status: 503, contentType: "application/json", body: '{"error": "Unavailable: gone"}' }));
      await page.locator("#ds-tab-data").click();
      await upload("ds-import", "late.csv", "id,t\n1,late\n");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "late");
      await create("late");
      assert.match(await text("#ds-new-said"), /not all rows were written\. Your rows are in “Add rows”/);
      assert.match(await text("#lab-section-indexes .sl-error"), /Unavailable: gone/);
      await page.unroute("**/import/load");
      assert.match(await text("#ds-more-chosen"), /late\.csv/);
      await page.locator("#ds-more-read").click();
      await previewed("ds-more");
      await addRows();
      assert.deepEqual(await document("late:1"), { id: "1", t: "late" });
      assert.ok(problems.splice(0).every((p) => /Failed to load resource/.test(p)));
    });

    await step("spaces around a column name are not part of it", async () => {
      await paste("ds-import", "id, title\n1, Alien\n");
      await page.waitForFunction(() => document.querySelectorAll("#lab-fields [data-row]").length === 2);
      assert.deepEqual(await fieldNames(), ["id", "title"]);
      await field(2, "type").selectOption("text");
      await page.fill("#ds-new-name", "spaced");
      await create("spaced");
      assert.match(await text("#ds-new-said"), /^Wrote 1 document /);
      assert.equal(await search("spaced", "alien"), 1);
      assert.deepEqual(await document("spaced:1"), { id: "1", title: " Alien" });
    });

    await step("a preview that comes after a switch is not used", async () => {
      await pickIndex(page, "movies");
      const held = await hold("preview");
      await page.fill("#ds-more-text", "id,title\na2,Late\n");
      await page.locator("#ds-more-read").click();
      await held.arrived;
      await pickIndex(page, "stores");
      await held.release();
      assert.equal(await page.locator("#ds-more-result").isVisible(), false);
      await page.locator("#ds-rows-go").click();
      assert.equal(await text("#ds-rows-problem"), "Preview the rows first.");
    });

    await step("a check that comes after a switch gives no warning", async () => {
      await pickIndex(page, "movies");
      const held = await hold("check");
      await paste("ds-more", "id,title\na2,Late\n");
      await held.arrived;
      await pickIndex(page, "stores");
      await held.release();
      assert.equal(await page.locator("#ds-rows-existing").isVisible(), false);
      assert.equal(await page.locator("#ds-rows-unknown").isVisible(), false);
    });

    await step("text pasted during a load stays", async () => {
      await pickIndex(page, "movies");
      const before = await total("stores:");
      const held = await hold("load");
      await paste("ds-more", "id,title\nheld,Held back\n");
      await page.waitForFunction(() => importCard.checked);
      await page.locator("#ds-rows-go").click();
      await held.arrived;
      await pickIndex(page, "stores");
      const next = "id,city\n9,Oslo\n";
      await page.fill("#ds-more-text", next);
      await held.release();
      await page.waitForFunction(() => !datasetsPage.busy);
      assert.deepEqual(await document("movies:held"), { id: "held", title: "Held back" });
      assert.equal(await total("stores:"), before);
      assert.equal(await page.locator("#ds-more-text").inputValue(), next);
      // Without a change the box is emptied.
      await page.locator("#ds-more-read").click();
      await previewed("ds-more");
      await addRows();
      assert.equal(await total("stores:"), before + 1);
      assert.equal(await page.locator("#ds-more-text").inputValue(), "");
    });

    // Creates a dataset from "Your data" and puts `next` into the box while the load runs.
    const createAndChange = async (name, next) => {
      await paste("ds-import", "id,t\n1,one\n2,two\n");
      await page.waitForFunction(() => document.querySelectorAll("#lab-fields [data-row]").length === 2);
      await page.fill("#ds-new-name", name);
      const held = await hold("load");
      await page.locator("#ds-new-go").click();
      await held.arrived;
      await page.fill("#ds-import-text", next);
      await held.release();
      await page.waitForFunction((n) => lab.index === n && !datasetsPage.busy && !document.querySelector("#ds-new-said").hidden, name);
    };

    await step("text put into Your data during a create stays", async () => {
      const next = "id,t\n7,the next rows\n";
      await createAndChange("kept", next);
      assert.match(await text("#ds-new-said"), /^Wrote 2 documents /);
      assert.equal(await total("kept:"), 2);
      assert.deepEqual(await document("kept:2"), { id: "2", t: "two" });
      assert.equal(await page.locator("#ds-import-text").inputValue(), next);
    });

    await step("a failed create changes neither box when both hold other text", async () => {
      const next = "id,t\n8,newer rows\n";
      const more = "id,t\n9,rows to add\n";
      await page.fill("#ds-more-text", more);
      await failLoads();
      await createAndChange("lost", next);
      await page.unroute("**/import/load");
      expectFailedCalls();
      assert.ok((await text("#ds-new-said")).includes("“Your data” was changed meanwhile: choose your rows again to send them."));
      assert.equal(await page.locator("#ds-import-text").inputValue(), next);
      assert.equal(await page.locator("#ds-more-text").inputValue(), more);
      for (const source of ["ds-import", "ds-more"]) await page.fill(`#${source}-text`, "");
    });

    await step("the rows of a failed create go to a free Add rows, and newer text in Your data stays", async () => {
      const next = "id,t\n8,newer rows\n";
      await failLoads();
      await createAndChange("freed", next);
      await page.unroute("**/import/load");
      expectFailedCalls();
      assert.match(await text("#ds-new-said"), /Your rows are in “Add rows”/);
      assert.equal(await page.locator("#ds-more-text").inputValue(), "id,t\n1,one\n2,two\n");
      assert.equal(await page.locator("#ds-import-text").inputValue(), next);
      await page.locator("#ds-more-read").click();
      await previewed("ds-more");
      await addRows();
      assert.equal(await total("freed:"), 2, "the same keys again");
      assert.equal(await page.locator("#ds-import-text").inputValue(), next);
      await page.fill("#ds-import-text", "");
    });

    await step("a chosen id column goes when the whole text is replaced", async () => {
      const box = page.locator("#ds-more-text");
      const read = async () => { await page.locator("#ds-more-read").click(); await previewed("ds-more"); };
      await paste("ds-more", "id,code\n1,x1\n");
      assert.equal(await chosenColumn("ds-more"), "id");
      await page.locator("#ds-more-column").selectOption("code");
      await box.press("ControlOrMeta+End");
      await page.keyboard.insertText("2,x2\n");
      await read();
      assert.equal(await chosenColumn("ds-more"), "code", "the text was only mended");
      await box.press("ControlOrMeta+A");
      await page.keyboard.insertText("id,code\n3,x3\n");
      await read();
      assert.equal(await chosenColumn("ds-more"), "id");
      await page.fill("#ds-more-text", "");
    });

    await step("rows sent again after a failed load get the same keys", async () => {
      const rows = "id,code,t\n1,x1,one\n2,x2,two\n";
      const other = "id,t\n5,not sent yet\n";
      const send = async (name, prefixes) => {
        await page.locator("#ds-import-format").selectOption("csv");
        await upload("ds-import", `${name}.csv`, rows);
        await previewed("ds-import");
        await page.waitForFunction((n) => document.querySelector("#ds-new-name").value === n, name);
        assert.equal(await chosenColumn("ds-import"), "id");
        await page.locator("#ds-import-column").selectOption("code");
        if (prefixes) {
          await page.fill("#ds-new-prefixes", prefixes.join("\n"));
          await page.locator("#ds-new-prefix").selectOption(prefixes.at(-1));
        }
        await failLoads();
        await create(name);
        await page.unroute("**/import/load");
        expectFailedCalls();
      };

      // "Add rows" has other rows, so these stay in "Your data".
      await page.fill("#ds-more-text", other);
      await send("again");
      assert.match(await text("#ds-new-said"), /“Add rows” holds other rows, so your rows are still in “Your data”/);
      assert.equal(await page.locator("#ds-more-text").inputValue(), other);
      assert.match(await text("#ds-import-chosen"), /again\.csv/);
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "again:");
      assert.equal(await total("again:"), 2);
      await page.locator("#ds-import-read").click();
      await previewed("ds-import");
      assert.equal(await chosenColumn("ds-import"), "code");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "again");
      await page.fill("#ds-new-name", "again2");
      await create("again2");
      assert.match(await text("#ds-new-said"), /^Wrote 2 documents /);
      assert.equal(await total("again:"), 2, "no row is there twice");
      assert.deepEqual(await document("again:x2"), { id: "2", code: "x2", t: "two" });
      assert.equal(await page.locator("#ds-more-text").inputValue(), other);

      // The kept prefix goes with the rows: with another file it follows the name again.
      const prefixes = page.locator("#ds-new-prefixes");
      await send("old");
      assert.equal(await prefixes.inputValue(), "old:");
      await upload("ds-import", "fresh.csv", "id,t\n1,one\n");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "fresh");
      assert.equal(await prefixes.inputValue(), "fresh:");
      assert.equal(await chosenColumn("ds-import"), "id");
      // A prefix that the owner typed stays.
      await page.fill("#ds-new-prefixes", "typed:");
      await upload("ds-import", "newer.csv", "id,t\n1,one\n");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "newer");
      assert.equal(await prefixes.inputValue(), "typed:");
      await page.fill("#ds-new-prefixes", "");
      await page.locator("#ds-import-remove").click();

      // "Add rows" is free, so they go there, with the prefix that was chosen among several.
      await page.fill("#ds-more-text", "");
      await send("moved", ["m1:", "m2:"]);
      assert.match(await text("#ds-new-said"), /Your rows are in “Add rows”/);
      assert.equal(await page.locator("#ds-import-chosen").isVisible(), false);
      assert.equal(await page.locator("#ds-more-format").inputValue(), "csv");
      assert.equal(await page.locator("#ds-rows-prefix").inputValue(), "m2:");
      await page.locator("#ds-more-read").click();
      await previewed("ds-more");
      assert.equal(await chosenColumn("ds-more"), "code");
      await addRows();
      assert.deepEqual([await total("m1:"), await total("m2:")], [0, 2]);
      for (const source of ["ds-import", "ds-more"]) await page.locator(`#${source}-format`).selectOption("auto");
    });

    await step("rows do not go to the old dataset when the list cannot be read", async () => {
      await pickIndex(page, "movies");
      await upload("ds-import", "unseen.csv", "id,t\n1,one\n");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "unseen");
      await failLoads();
      await page.route("**/api/datasets", (route) => route.fulfill({ status: 503, contentType: "application/json", body: '{"error": "Unavailable: gone"}' }));
      await page.locator("#ds-new-go").click();
      await page.waitForFunction(() => !datasetsPage.busy && !document.querySelector("#ds-new-said").hidden);
      await page.unroute("**/import/load");
      await page.unroute("**/api/datasets");
      expectFailedCalls();
      assert.match(await text("#ds-new-said"), /could not open the new dataset, so your rows are still in “Your data”/);
      assert.equal(await page.evaluate(() => picked.index), "movies");
      assert.equal(await page.locator("#ds-more-chosen").isVisible(), false);
      assert.match(await text("#ds-import-chosen"), /unseen\.csv/);
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => datasetOf("unseen"));
      await page.locator("#ds-import-read").click();
      await previewed("ds-import");
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "unseen");
      await page.fill("#ds-new-name", "seen");
      await create("seen");
      assert.equal(await total("unseen:"), 1);
    });

    await step("of several dropped files the first is taken", async () => {
      const drop = (names) => page.evaluate((all) => {
        const dataTransfer = new DataTransfer();
        for (const name of all) dataTransfer.items.add(new File([`id,t\n1,${name}\n`], name));
        document.querySelector("#ds-more").dispatchEvent(new DragEvent("drop", { dataTransfer, bubbles: true, cancelable: true }));
      }, names);
      await drop(["one.csv", "two.csv", "three.csv"]);
      await previewed("ds-more");
      assert.match(await text("#ds-more-chosen"), /one\.csv.*Only this one of the 3 files was taken\./);
      await drop(["two.csv"]);
      await page.waitForFunction(() => /two\.csv/.test(document.querySelector("#ds-more-name").innerText));
      assert.equal(await text("#ds-more-only"), "");
      await page.locator("#ds-more-remove").click();
    });

    await step("imported text is escaped", async () => {
      const markup = '<img src=x onerror="window.hacked=1"><b>bold</b>';
      const row = JSON.stringify([{ id: markup, [markup]: markup }, { id: markup, t: "again" }]);
      const clean = async () => {
        assert.equal(await page.locator("#panel-datasets img, #panel-datasets b").count(), 0);
        assert.equal(await page.evaluate(() => window.hacked), undefined);
      };
      await upload("ds-import", "markup.json", row);
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "markup");
      assert.ok((await text("#ds-import-table")).includes(markup));
      await clean();
      await page.locator("#ds-import-column").selectOption("id");
      await create("markup");
      assert.ok((await text("#ds-new-skipped")).includes(markup));
      await clean();
      await upload("ds-more", `${"<b>x</b>"}.json`, row);
      await previewed("ds-more");
      await page.locator("#ds-more-column").selectOption("id");
      await page.locator("#ds-rows-existing").waitFor({ state: "visible" });
      assert.ok((await text("#ds-rows-existing")).includes(markup));
      await clean();
      await page.locator('#ds-list [data-ds="index markup:"]').click();
      await page.locator("#ds-new-names button").first().waitFor();
      await clean();
    });

    await step("the page fits a narrow window", async () => {
      await page.setViewportSize({ width: 420, height: 900 });
      await page.locator("#ds-tab-data").click();
      await page.screenshot({ path: path.join(SHOTS, "import-narrow.png"), fullPage: true });
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth) <= 0);
    });

    assert.deepEqual(problems, []);
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} import steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
