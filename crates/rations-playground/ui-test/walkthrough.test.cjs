// Browser test of the owner's whole path on the local playground, from a server without any dataset: own fields, own
// data, a ready schema, every page, a second index, a record, a time to live, suggestions, and the drop of it all.
// Every step uses only the controls of the page; nothing is called or read behind it. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_LOCAL_BIN (path of the local example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { addRows, fillDataset, offered, pickIndex } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_LOCAL_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");
const PAGES = ["datasets", "documents", "search", "aggregate", "suggestions"];

const BOOKS = `id,title,genre,pages
b1,The lighthouse keeper returns,mystery,310
b2,A lighthouse in the storm,mystery,250
b3,Cooking with herbs,food,180
b4,Bread for every morning,food,220
b5,The last mystery of the harbour,mystery,400
`;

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
  page.on("console", (m) => { if (["error", "warning"].includes(m.type())) problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));

  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `walkthrough-${name}.png`), fullPage: true });
  const text = (id) => page.locator(`#${id}`).innerText();
  const said = (id, pattern) => page.waitForFunction(([i, p]) => new RegExp(p).test(document.getElementById(i).textContent), [id, pattern]);
  const field = (number, part) => page.locator(`#lab-fields [data-row="${number}"] [data-f="${part}"]`);
  const fieldNames = () => page.locator('#lab-fields [data-f="name"]').evaluateAll((all) => all.map((node) => node.value));
  const listed = () => page.locator("#ds-list [data-dataset]").evaluateAll((all) => all.map((node) => node.dataset.dataset).sort());
  /** Opens a page; the Search page also waits for the fields of the index, if there is one. */
  const open = async (name) => {
    await page.locator(`#tab-${name}`).click();
    await page.locator(`#panel-${name}`).waitFor({ state: "visible" });
    if (name === "search") await page.waitForFunction(() => !lab.index || labSearch.def);
  };
  const upload = async (source, name, content) => {
    await page.setInputFiles(`#${source}-file`, { name, mimeType: "text/csv", buffer: Buffer.from(content) });
    await page.locator(`#${source}-result`).waitFor({ state: "visible" });
  };
  const create = async (name) => {
    await page.locator("#ds-new-go").click();
    await page.waitForFunction((n) => lab.index === n && !datasetsPage.busy && !document.querySelector("#ds-new-said").hidden, name);
  };
  /** Searches on the Search page and gives the keys of the first results. */
  const search = async (query) => {
    await open("search");
    await page.fill("#lab-search-query", query);
    const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search") && r.request().postDataJSON().query === query);
    await page.locator("#lab-search-go").click();
    await (await answered).finished();
    await page.locator("#lab-search-table tbody tr[data-key]").first().waitFor();
    return page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((row) => row.dataset.key));
  };
  const recordShown = (key) => page.waitForFunction((k) => record.key === k && record.fields && !record.busy && typeof record.place === "boolean", key);
  const closeRecord = async () => {
    await page.locator("#record-close").click();
    await page.locator("#record-panel").waitFor({ state: "hidden" });
  };
  /** Builds the pipeline "count by `group`, most first" out of empty steps, runs it, and gives the rows of the last step. */
  const countBy = async (group) => {
    await open("aggregate");
    const remove = page.locator("#lab-agg-steps [data-step-remove]");
    while (await remove.count()) await remove.first().click();
    await page.locator('[data-add-step="group_by"]').click();
    const card = (at) => page.locator("#lab-agg-steps > li").nth(at);
    await card(0).locator(`[data-group="${group}"]`).check();
    assert.equal(await card(0).locator('[data-reducer] [data-f="alias"]').inputValue(), "count");
    await page.locator('[data-add-step="sort_by"]').click();
    await card(1).locator('[data-f="field"]').fill("count");
    await card(1).locator('[data-f="order"]').selectOption("desc");
    await page.locator("#lab-agg-go").click();
    await said("lab-agg-said", "^Done: ");
    return card(1).locator("tbody tr").evaluateAll((rows, name) => rows.map((row) => [name, "count"].map((cell) => row.querySelector(`[data-field="${cell}"]`).textContent)), group);
  };

  try {
    await page.goto(url);
    await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");

    await step("own schema from fields to search", async () => {
      assert.deepEqual(await listed(), []);
      await fillDataset(page, { start: "", name: "plants", count: 60 });
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "plants:");
      const wanted = [["title", "text"], ["city", "tag"], ["price", "numeric"]];
      for (const [at, [name, type]] of wanted.entries()) {
        if (await field(at + 1, "name").count() === 0) await page.locator("#lab-field-add").click();
        await field(at + 1, "name").fill(name);
        await field(at + 1, "type").selectOption(type);
      }
      await create("plants");
      assert.match(await text("ds-new-said"), /^Wrote 60 documents/);
      // A word of a sample row, as the page shows it, finds rows of this dataset.
      await open("documents");
      const row = page.locator("#docs-lists tr:has([data-open-record])").first();
      const word = (await row.locator('td[data-field="title"]').innerText()).match(/[A-Za-z]{4,}/)[0];
      const keys = await search(word);
      assert.ok(keys.every((key) => key.startsWith("plants:")), keys.join());
      assert.match((await page.locator('#lab-search-table td[data-field="title"]').first().innerText()).toLowerCase(), new RegExp(word.slice(0, 4).toLowerCase()));
      await shot("own-schema");
    });

    await step("own data from upload to aggregation", async () => {
      await open("datasets");
      await page.locator("#ds-tab-data").click();
      await upload("ds-import", "books.csv", BOOKS);
      await page.waitForFunction(() => document.querySelector("#ds-new-name").value === "books");
      // The suggested fields are taken as they are.
      assert.deepEqual(await fieldNames(), ["id", "title", "genre", "pages"]);
      await create("books");
      assert.match(await text("ds-new-said"), /^Wrote 5 documents[^]*books now holds 5 documents\.$/);
      assert.deepEqual((await search("lighthouse")).sort(), ["books:b1", "books:b2"]);
      await shot("own-data-search");
      assert.deepEqual(await countBy("genre"), [["mystery", "3"], ["food", "2"]]);
      await shot("own-data-aggregate");
    });

    await step("a ready schema is changed before it is made", async () => {
      await open("datasets");
      await page.locator("#ds-tab-fields").click();
      await fillDataset(page, { start: "people", count: 40 });
      const before = await fieldNames();
      await field(1, "name").fill("nickname");
      await create("people");
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.textContent === "people");
      const made = await page.locator("#lab-def-fields tbody tr").evaluateAll((rows) => rows.map((row) => row.dataset.field));
      assert.deepEqual(made, ["nickname", ...before.slice(1)]);
      assert.deepEqual(await listed(), ["books:", "people:", "plants:"]);
      await addRows(page, 10);
      await open("documents");
      await page.locator('#docs-lists td[data-field="nickname"]').first().waitFor();
    });

    await step("more rows are sent in bulk", async () => {
      await open("datasets");
      await page.locator('#ds-list [data-ds="rows books:"]').click();
      await page.waitForFunction(() => lab.index === "books");
      await upload("ds-more", "more.csv", "id,title,genre,pages\nb6,Night train to the coast,travel,275\nb7,Walking the coast,travel,190\n");
      await page.waitForFunction(() => importCard.checked);
      await page.locator("#ds-rows-go").click();
      await said("ds-rows-said", "^Wrote 2 documents[^]*books now holds 7 documents\\.$");
      assert.deepEqual((await search("coast")).sort(), ["books:b6", "books:b7"]);
    });

    await step("a second index is searched on the same dataset", async () => {
      await open("datasets");
      await page.locator('#ds-list [data-ds="index books:"]').click();
      await page.locator('#ds-new-names [data-name="genre"]').click();
      await field(1, "type").selectOption("text");
      await page.fill("#ds-new-name", "genres");
      await create("genres");
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["books", "genres"]);
      // "mystery" is in one more title, but this index has the genre only.
      assert.deepEqual((await search("mystery")).sort(), ["books:b1", "books:b2", "books:b5"]);
      await pickIndex(page, "books");
    });

    await step("a record is edited where it was found", async () => {
      assert.deepEqual(await search("herbs"), ["books:b3"]);
      await page.locator('#lab-search-table [data-open-record="books:b3"]').click();
      await recordShown("books:b3");
      await page.locator('[data-record-field="title"] textarea').fill("Cooking with herbs and vegetables");
      await page.locator("#record-save").click();
      await said("record-said", "^Saved\\.");
      assert.equal(await page.locator('#lab-search-table tr[data-key="books:b3"] td[data-field="title"]').innerText(), "Cooking with herbs and vegetables");
      await closeRecord();
      assert.deepEqual(await search("vegetables"), ["books:b3"]);
    });

    await step("a document with a time to live goes away", async () => {
      await open("documents");
      await page.locator("#docs-new-open").click();
      await page.fill("#docs-new-key", "books:short");
      await page.fill('[data-new-field="title"]', "Gone tomorrow");
      await page.locator("#docs-new-go").click();
      await said("docs-said", "^Added books:short\\.$");
      await page.locator('#docs-lists [data-open-record="books:short"]').click();
      await recordShown("books:short");
      const expire = async (seconds) => {
        await page.fill("#record-ttl-seconds", String(seconds));
        await page.locator("#record-ttl-set").click();
        await said("record-ttl-said", "^The time to live is set\\.$");
      };
      await expire(7200);
      await said("record-ttl", "^Expires in ");
      await expire(1);
      await closeRecord();
      await page.waitForTimeout(1500);
      await open("search");
      await page.fill("#record-key", "books:short");
      await page.locator("#record-open button").click();
      await said("record-missing", "^There is no record with the key books:short\\.$");
      await closeRecord();
    });

    await step("a suggestion completes what is typed", async () => {
      await open("suggestions");
      await page.waitForFunction(() => document.querySelector("#sg-dict").value === "suggestions:books:");
      await page.fill("#sg-text", "lighthouse stories");
      await page.locator("#sg-add-go").click();
      await said("sg-said", "^Added lighthouse stories\\.$");
      await page.locator("#sg-prefix").pressSequentially("lig");
      await page.locator('#sg-list [data-suggestion="lighthouse stories"]').waitFor();
    });

    await step("switching changes every page", async () => {
      // What says that a page works on the chosen dataset by now.
      const arrived = {
        datasets: (n) => document.querySelector("#lab-definition h4")?.textContent === n && document.querySelector("#ds-sample-for").textContent.includes(n),
        documents: (n) => document.querySelector(`#docs-lists [data-open-record^="${n}:"]`),
        search: () => labSearch.def,
        aggregate: (n) => document.querySelector(`#lab-agg-steps [data-group="${n === "books" ? "pages" : "nickname"}"]`),
        suggestions: (n) => document.querySelector("#sg-dict").value === `suggestions:${n}:`,
      };
      const onlyOf = async (name, chosen) => {
        const shown = await page.locator(`#panel-${name}`).evaluate((node) => [node.innerText, ...[...node.querySelectorAll("input, textarea")].map((box) => box.value)].join("\n"));
        const others = ["books", "people", "plants"].filter((n) => n !== chosen).join("|");
        assert.doesNotMatch(shown, new RegExp(`\\b(${others}):\\w`), `${name} with ${chosen}`);
      };
      // Each page is open, with what it showed last, while the choice goes back and forth.
      await search("*");
      for (const name of PAGES) {
        await open(name);
        for (const chosen of ["people", "books", "people"]) {
          await pickIndex(page, chosen);
          await page.waitForFunction((n) => lab.index === n && location.hash.endsWith(`?index=${n}`), chosen);
          await page.waitForFunction(arrived[name], chosen);
          await onlyOf(name, chosen);
          if (name === "search") {
            await page.locator("#lab-search-go").click();
            await page.locator(`#lab-search-table tr[data-key^="${chosen}:"]`).first().waitFor();
            await onlyOf(name, chosen);
          }
          if (name === "aggregate") assert.equal(await page.locator(`#lab-agg-steps [data-group="${chosen === "books" ? "nickname" : "pages"}"]`).count(), 0);
        }
      }
      // The choice stays after the page is loaded again.
      await page.reload();
      await page.waitForFunction(() => lab.index === "people");
    });

    await step("every page fits a narrow window", async () => {
      await pickIndex(page, "books");
      for (const width of [900, 390]) {
        await page.setViewportSize({ width, height: 900 });
        const fits = async (what) => {
          const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
          assert.ok(wide <= 0, `${width} px, ${what}: the page scrolls sideways by ${wide} px`);
          await shot(`${width}-${what}`);
        };
        await open("datasets");
        await page.locator("#ds-tab-data").click();
        await upload("ds-import", "wide.csv", BOOKS);
        await fits("datasets-data");
        await page.fill("#ds-import-text", "");
        await page.locator("#ds-tab-fields").click();
        await fits("datasets-fields");
        await open("documents");
        await page.locator('#docs-lists [data-open-record^="books:"]').first().waitFor();
        await page.locator("#docs-new-open").click();
        await fits("documents");
        await page.locator("#docs-new-open").click();
        await search("lighthouse");
        await fits("search");
        await page.locator("#lab-search-table [data-open-record]").first().click();
        await page.locator("#record-tools").waitFor();
        await fits("record");
        await closeRecord();
        await page.locator("#search-way-form").check();
        await page.locator("#q-run").click();
        await page.locator("#res-table").waitFor();
        await fits("search-form");
        await page.locator("#search-way-query").check();
        assert.equal((await countBy("genre")).length, 3);
        await fits("aggregate");
        await open("suggestions");
        await page.fill("#sg-prefix", "");
        await page.locator("#sg-prefix").pressSequentially("lig");
        await page.locator('#sg-list [data-suggestion="lighthouse stories"]').waitFor();
        await fits("suggestions");
      }
      await page.setViewportSize({ width: 1440, height: 1000 });
    });

    await step("every dataset is dropped", async () => {
      await open("datasets");
      for (const label of ["books:", "people:", "plants:"]) {
        await page.locator(`#ds-list [data-ds="drop ${label}"]`).click();
        await page.waitForSelector("#confirm[open]");
        assert.match(await text("confirm-title"), new RegExp(`Drop the dataset ${label}`));
        await page.locator("#confirm-ok").click();
        await page.locator(`#ds-list [data-dataset="${label}"]`).waitFor({ state: "detached" });
      }
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.deepEqual(await offered(page), []);
      for (const name of PAGES.slice(1)) {
        await open(name);
        await page.locator(`#panel-${name} [data-no-dataset]`).waitFor();
        assert.doesNotMatch(await page.locator(`#panel-${name}`).innerText(), /\b(books|people|plants):\w/, name);
      }
    });

    assert.deepEqual(problems, [], "no console message");
  } catch (error) {
    await shot("failed").catch(() => {});
    if (problems.length) console.error(`\nconsole: ${problems.join("\n")}`);
    throw error;
  } finally {
    await browser.close();
    child.removeAllListeners("exit");
    child.kill();
  }
  console.log(`\nall ${steps} steps passed; screenshots in ${SHOTS}`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
