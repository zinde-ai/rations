// Browser test of the dataset picker and of the pages it serves: the choice, its place in the address and
// in the browser's memory, and the pages Datasets, Search and Aggregate. It starts its own playground (the
// `browser_test_cluster` example). Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const path = require("node:path");
const { chromium } = require("playwright");
const { addRows, createDataset, fillDataset } = require("./picker.cjs");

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

// Making, filling and dropping whole datasets, on a playground of its own that starts without any.
async function wholeDatasets(browser) {
  const { child, url } = await startServer();
  const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const get = async (route) => (await fetch(url + route)).json();
  const post = async (route, body) => {
    const response = await fetch(url + route, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    assert.ok(response.ok, `${route}: ${response.status}`);
    return response.json();
  };
  const docs = async (index) => (await get(`/api/lab/indexes/${index}`)).num_docs;
  const row = (label) => page.locator(`#ds-list [data-dataset="${label}"]`);
  const rows = () => page.locator("#ds-list [data-dataset]").evaluateAll((all) => all.map((node) => node.dataset.dataset));

  // The preview of the form shows five rows with these fields.
  const previewed = (names) => page.waitForFunction((want) => {
    const shown = [...document.querySelectorAll("#ds-new-preview li")];
    return shown.length === 5 && shown.every((li) => JSON.stringify([...li.querySelectorAll("[data-sample-value]")].map((node) => node.dataset.sampleValue)) === want);
  }, JSON.stringify(names));
  // The names of the fields of every hash under a prefix, each different set once.
  const shapes = async (prefix) => {
    const { keys } = await get(`/api/lab/keys?limit=500&prefix=${encodeURIComponent(prefix)}`);
    const all = await Promise.all(keys.map(async ({ key }) => JSON.stringify(Object.keys((await get(`/api/lab/documents/${encodeURIComponent(key)}`)).fields).sort())));
    return { count: keys.length, shapes: [...new Set(all)].map((shape) => JSON.parse(shape)) };
  };
  const field = (number, part) => page.locator(`#lab-fields [data-row="${number}"] [data-f="${part}"]`);
  const fieldNames = () => page.locator('#lab-fields [data-f="name"]').evaluateAll((all) => all.map((node) => node.value));
  const create = async (name, said) => {
    await page.locator("#ds-new-go").click();
    await page.waitForFunction(([n, text]) => lab.index === n && !datasetsPage.busy && document.querySelector("#ds-new-said").innerText.startsWith(text), [name, said]);
  };

  try {
    await step("empty pages lead to a new dataset", async () => {
      await page.goto(url);
      for (const name of ["search", "aggregate"]) {
        await page.locator(`#tab-${name}`).click();
        const empty = page.locator("[data-no-dataset]:visible");
        await empty.waitFor();
        assert.equal(await empty.count(), 1);
        assert.match(await empty.innerText(), /No dataset yet/);
        assert.equal(await page.locator(`#panel-${name} .sl-content`).isVisible(), false, "nothing else is on the page");
        await empty.locator("button").click();
        assert.equal(await page.locator("#panel-datasets").isVisible(), true);
        assert.equal(await page.evaluate(() => document.activeElement.id), "ds-new-start");
      }
    });

    await step("every ready schema creates a dataset", async () => {
      const { examples } = await get("/api/datasets/examples");
      assert.deepEqual(examples.map((e) => e.id), ["articles", "logs", "people"]);
      await page.locator('#ds-new-start option[value="people"]').waitFor({ state: "attached" });
      assert.doesNotMatch(await page.locator("#ds-new-card").innerText(), /product/i);
      assert.deepEqual(await page.locator("#ds-new-start option").evaluateAll((all) => all.map((o) => o.value)), ["", ...examples.map((e) => e.id)]);
      for (const { id, prefix, index } of examples) {
        await page.locator("#ds-new-start").selectOption(id);
        assert.deepEqual([await page.locator("#ds-new-name").inputValue(), await page.locator("#ds-new-prefixes").inputValue()], [id, prefix]);
        await previewed(index.fields.map((f) => f.name));
        assert.equal((await get("/api/lab/indexes")).names.includes(id), false, "nothing is made before Create");
        await createDataset(page, { start: id, count: 120 });
        assert.equal(await page.locator("#dataset-pick").evaluate((node) => node.selectedOptions[0].textContent), prefix);
        assert.equal(await docs(id), 120);
        assert.match(await page.locator("#ds-new-job-text").innerText(), /^seed done · 120 \/ 120/);
        await page.waitForFunction((n) => document.querySelectorAll("#lab-def-fields tbody tr").length === n, index.fields.length);
        const made = await get(`/api/lab/indexes/${id}`);
        for (const [at, field] of index.fields.entries()) for (const [name, value] of Object.entries(field)) assert.deepEqual(made.fields[at][name], value, `${id} ${field.name} ${name}`);
        assert.match(await row(prefix).innerText(), new RegExp(`${id} · 120 documents[^]*Working on this`));
        assert.equal(await page.locator("#ds-list .active").count(), 1);
      }
      assert.deepEqual((await rows()).sort(), examples.map((e) => e.prefix).sort());
      await page.locator("#tab-search").click();
      assert.equal(await page.locator("[data-no-dataset]:visible").count(), 0);
      assert.equal(await page.locator("#lab-search-query").isVisible(), true);
      await page.locator("#tab-datasets").click();
      await row("logs:").getByRole("button", { name: "Work on" }).click();
      await page.waitForFunction(() => lab.index === "logs" && location.hash === "#datasets?index=logs");
      assert.deepEqual(problems, []);
      await page.screenshot({ path: path.join(SHOTS, "datasets-page.png"), fullPage: true });
    });

    await step("a dataset shows its data size and index size", async () => {
      const units = { B: 1, KiB: 1024, MiB: 1024 ** 2, GiB: 1024 ** 3 };
      const line = row("logs:").locator("[data-ds-size]");
      const sizes = async () => {
        const said = (await line.innerText()).match(/^about ([\d.,]+) (\w+) data · ([\d.,]+) (\w+) index$/);
        assert.ok(said, await line.innerText());
        return [Number(said[1].replace(",", "")) * units[said[2]], Number(said[3].replace(",", "")) * units[said[4]]];
      };
      const grew = (from, to) => assert.ok(to[0] > from[0] && to[1] > from[1], `${from} to ${to}`);
      const changed = (old) => page.waitForFunction((text) => document.querySelector('#ds-list [data-dataset="logs:"] [data-ds-size]').innerText !== text, old);
      assert.match(await page.locator("#ds-size-hint").innerText(), /estimates of memory[^]*own copy[^]*no index holds are not counted/);
      const one = await sizes();
      assert.doesNotMatch(await row("logs:").locator("[data-ds-index]").innerText(), /data/, "one index: the row says it once");
      let old = await line.innerText();
      const { fields } = await get("/api/lab/indexes/logs");
      await post("/api/lab/indexes", { name: "logs again", prefixes: ["logs:"], fields: fields.slice(1) });
      await page.locator("#dataset-refresh").click();
      await changed(old);
      const two = await sizes();
      grew(one, two);
      for (const text of await row("logs:").locator("[data-ds-index]").allInnerTexts()) assert.match(text, /120 documents · about \S+ \w+ data · \S+ \w+ index$/);
      // Another field makes the index larger.
      old = await line.innerText();
      await page.locator("#index-pick").selectOption("logs again");
      await page.waitForFunction(() => lab.index === "logs again");
      await page.locator('#lab-add-fields [data-row="1"] [data-f="name"]').fill(fields[0].name);
      await page.locator('#lab-add-fields [data-row="1"] [data-f="type"]').selectOption(fields[0].type);
      await page.locator('#lab-add-card button[type="submit"]').click();
      await changed(old);
      assert.ok((await sizes())[1] > two[1], "the index part grew");
      // The page drops it itself: the numbers are read again.
      old = await line.innerText();
      await page.locator("#lab-drop").click();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-ok").click();
      await changed(old);
      grew(await sizes(), two);
      // An older server answers 0 and 0, and the route gives no sum then.
      await page.route("**/api/datasets", async (route) => {
        const response = await route.fetch();
        const body = await response.json();
        for (const dataset of body.datasets) {
          Object.assign(dataset, { data_bytes: null, index_bytes: null });
          for (const index of dataset.indexes) Object.assign(index, { data_bytes: 0, index_bytes: 0 });
        }
        await route.fulfill({ response, json: body });
      });
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => [...document.querySelectorAll("[data-ds-size]")].every((node) => node.innerText === "– data · – index"));
      await page.unroute("**/api/datasets");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("[data-ds-size]").innerText.startsWith("about "));
      assert.deepEqual(await page.evaluate(() => [0, 640, 1024, 1536, 1048000, 1048575, 92274688, 5 * 1024 ** 3, null].map(fmt.size)),
        ["0 B", "640 B", "1 KiB", "1.5 KiB", "1,023 KiB", "1 MiB", "88 MiB", "5 GiB", "–"]);
      await page.evaluate(() => { if (lab.index !== "logs") labPickIndex("logs"); });
      await page.waitForFunction(() => lab.index === "logs");
      assert.deepEqual(problems, []);
    });

    await step("a taken name writes nothing", async () => {
      const before = await docs("logs");
      const seeds = [];
      page.on("request", (r) => { if (r.url().endsWith("/generate/load")) seeds.push(r.url()); });
      await fillDataset(page, { start: "people", name: "logs", prefix: "taken:", count: 10 });
      await page.locator("#ds-new-go").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /already exists/i);
      await page.waitForFunction(() => !datasetsPage.busy);
      assert.deepEqual(seeds, []);
      assert.deepEqual((await get("/api/lab/keys?prefix=taken%3A")).total, 0);
      assert.equal(await docs("logs"), before);
      assert.deepEqual((await get("/api/lab/indexes/logs")).prefixes, ["logs:"]);
      assert.ok(problems.splice(0).every((p) => /Failed to load resource/.test(p)));
    });

    await step("a dataset from a ready schema can be kept busy", async () => {
      const go = async (what, amount, count) => {
        await page.fill(`#ds-sample-${what}`, String(amount));
        await page.locator(`#ds-sample-${what}-go`).click();
        await page.waitForFunction((n) => !datasetsPage.busy && document.querySelector("#lab-doc-count").innerText === `${n} documents`, count);
        assert.equal(await docs("logs"), count);
        assert.match(await row("logs:").innerText(), new RegExp(`logs · ${count} documents`));
      };
      await page.reload();
      await page.waitForFunction(() => lab.index === "logs" && !document.querySelector("#ds-sample-card").hidden);
      await page.locator("#lab-doc-count").waitFor();
      const values = async () => JSON.stringify((await post("/api/lab/search", { index: "logs", query: "*", limit: 1000 })).documents);
      await addRows(page, 30);
      assert.equal(await docs("logs"), 150);
      const before = await values();
      await go("update", 50, 150);
      assert.match(await page.locator("#ds-sample-said").innerText(), /^Changed 75 documents/);
      assert.notEqual(await values(), before);
      await go("delete", 40, 110);
      assert.equal(await docs("people"), 120, "other datasets are left alone");
      assert.deepEqual(problems, []);
    });

    await step("drop dataset asks and removes one", async () => {
      await post("/api/lab/indexes", { name: "logs too", prefixes: ["logs:"], fields: [{ name: "extra", type: "text" }] });
      await post("/api/lab/indexes", { name: "inner", prefixes: ["logs:1"], fields: [{ name: "extra", type: "text" }] });
      await page.locator("#dataset-refresh").click();
      await row("logs:1").waitFor();
      const drop = () => row("logs:").getByRole("button", { name: "Drop dataset" }).click();
      await drop();
      await page.waitForSelector("#confirm[open]");
      assert.match(await page.locator("#confirm-title").innerText(), /Drop the dataset logs:\?/);
      const text = await page.locator("#confirm-text").innerText();
      assert.match(text, /2 indexes \(logs, logs too\)/);
      assert.match(text, /110 keys/);
      assert.match(text, /logs:1 \(inner\)/);
      assert.doesNotMatch(text, /people/);
      await page.screenshot({ path: path.join(SHOTS, "datasets-drop.png") });
      await page.locator("#confirm-cancel").click();
      assert.equal(await docs("logs"), 110, "Cancel changes nothing");
      await drop();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-ok").click();
      await row("logs:").waitFor({ state: "detached" });
      assert.equal((await get("/api/lab/keys?prefix=logs%3A")).total, 0);
      assert.deepEqual((await rows()).sort(), ["articles:", "logs:1", "people:"]);
      for (const name of ["articles", "people"]) assert.equal(await docs(name), 120, name);
      await page.waitForFunction(() => lab.index !== "logs" && lab.index !== "");
      assert.equal(await page.locator(".error:visible").count(), 0);
      assert.deepEqual(problems, []);
    });

    await step("a ready schema can be edited before it is made", async () => {
      await page.locator("#ds-new-start").selectOption("people");
      assert.deepEqual(await fieldNames(), ["name", "biography", "city", "skills", "age", "salary"]);
      await page.locator('#lab-fields [data-remove="2"]').click();
      await page.locator("#lab-field-add").click();
      await field(6, "name").fill("country");
      await field(6, "type").selectOption("tag");
      await page.fill("#ds-new-name", "staff");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "staff:", "the prefix follows the name");
      await page.fill("#ds-new-count", "60");
      const want = ["name", "city", "skills", "age", "salary", "country"];
      await previewed(want);
      await page.screenshot({ path: path.join(SHOTS, "datasets-new.png"), fullPage: true });
      await create("staff", "Wrote 60 documents");
      const made = await get("/api/lab/indexes/staff");
      assert.deepEqual([made.num_docs, made.fields.map((f) => f.name), made.fields[5].type], [60, want, "tag"]);
      assert.deepEqual(await shapes("staff:"), { count: 60, shapes: [[...want].sort()] });
      assert.deepEqual([await fieldNames(), await page.locator("#ds-new-start").inputValue(), await page.locator("#ds-new-name").inputValue()], [[""], "", ""], "the form is ready for the next one");
      assert.deepEqual(problems, []);
    });

    await step("typed fields get sample rows", async () => {
      await page.fill("#ds-new-name", "films");
      await field(1, "name").fill("title");
      await page.locator("#lab-field-add").click();
      await field(2, "name").fill("year");
      await field(2, "type").selectOption("numeric");
      await previewed(["title", "year"]);
      const before = await page.locator("#ds-new-preview").innerText();
      await page.fill("#ds-new-seed", "5");
      await page.waitForFunction((old) => document.querySelector("#ds-new-preview").innerText !== old, before);
      const word = (await page.locator('#ds-new-preview [data-sample-value="title"]').first().innerText()).trim().split(" ").pop();
      // With several prefixes the rows go to the one that is chosen.
      await page.fill("#ds-new-prefixes", "films:\nmovies:");
      await page.locator("#ds-new-prefix").selectOption("movies:");
      await page.fill("#ds-new-count", "50");
      await create("films", "Wrote 50 documents");
      assert.deepEqual((await get("/api/lab/indexes/films")).prefixes.sort(), ["films:", "movies:"]);
      assert.deepEqual(await shapes("movies:"), { count: 50, shapes: [["title", "year"]] });
      await page.locator("#tab-search").click();
      await page.fill("#lab-search-query", word);
      await page.locator("#lab-search-go").click();
      await page.locator('#lab-search-table tr[data-key="movies:0"]').waitFor();
      await page.locator("#tab-datasets").click();
      assert.deepEqual(problems, []);
    });

    await step("an empty dataset can be made", async () => {
      const loads = [];
      page.on("request", (r) => { if (r.url().endsWith("/generate/load")) loads.push(r.url()); });
      await page.fill("#ds-new-name", "none");
      await field(1, "name").fill("title");
      await page.fill("#ds-new-count", "0");
      assert.equal(await page.locator("#ds-new-preview").isVisible(), false, "no rows, so none are shown");
      await create("none", "Created none without sample rows. none now holds 0 documents.");
      assert.deepEqual(loads, []);
      assert.equal(await docs("none"), 0);
      assert.equal((await get("/api/lab/keys?prefix=none%3A")).total, 0);
      assert.equal(await page.evaluate(() => document.activeElement.id), "ds-sample-count", "rows can be added at once");
      await page.fill("#ds-new-count", "10");
      assert.deepEqual(problems, []);
    });

    await step("another start asks before it replaces fields", async () => {
      const start = page.locator("#ds-new-start");
      const asked = () => page.locator("#confirm").evaluate((node) => node.open);
      await start.selectOption("logs");
      await start.selectOption("people");
      assert.equal(await asked(), false, "nothing was changed yet");
      await page.fill("#ds-new-name", "mine");
      await page.fill("#ds-new-prefixes", "own:");
      await start.selectOption("articles");
      assert.equal(await asked(), false, "a name is not a field");
      assert.deepEqual([await page.locator("#ds-new-name").inputValue(), await page.locator("#ds-new-prefixes").inputValue()], ["mine", "own:"], "what was typed stays");
      await field(1, "name").fill("headline");
      const changed = ["headline", "description", "tags", "price", "rating"];
      for (const next of ["people", ""]) {
        await start.selectOption(next);
        await page.waitForSelector("#confirm[open]");
        assert.match(await page.locator("#confirm-title").innerText(), /Replace your fields\?/);
        await page.locator("#confirm-cancel").click();
        await page.waitForFunction(() => document.querySelector("#ds-new-start").value === "articles");
        assert.deepEqual(await fieldNames(), changed, "Cancel keeps them");
      }
      await start.selectOption("people");
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => document.querySelector('#lab-fields [data-f="name"]').value === "name");
      assert.equal((await fieldNames()).length, 6);
      await start.selectOption("");
      assert.equal(await asked(), false);
      assert.deepEqual(await fieldNames(), [""]);
      assert.equal(await page.locator("#ds-new-name").inputValue(), "mine");
      assert.deepEqual(problems, []);
    });
  } finally {
    await page.close();
    child.kill();
  }
}

(async () => {
  const { child, url } = await startServer();
  const browser = await chromium.launch();
  const problems = [];
  const watch = (page) => {
    page.on("console", (m) => { if (m.type() === "error") problems.push(`${m.text()} ${m.location().url}`); });
    page.on("pageerror", (e) => problems.push(e.message));
    return page;
  };
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const page = watch(await context.newPage());

  const server = async (method, route, body) => {
    const response = await fetch(url + route, {
      method,
      headers: { "x-playground": "1", "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    assert.ok(response.ok, `${method} ${route}: ${response.status}`);
  };
  const makeIndex = (name, prefixes, field) => server("POST", "/api/lab/indexes", { name, prefixes, fields: [{ name: field, type: "text" }] });
  // Drops an index behind the page, once the page has read the definitions it asked for: a late answer would be a 404.
  const drop = async (name) => {
    await page.evaluate(async () => { await picked.reading; });
    await page.waitForFunction(() => labIdx.reads.size === 0);
    await server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
  };

  const hash = (on = page) => on.evaluate(() => location.hash);
  const chosen = (name, on = page) => on.waitForFunction((n) => picked.datasets.length > 0 && lab.index === n && document.querySelector("#index-pick").value === n, name);
  const sets = () => page.locator("#dataset-pick option").allInnerTexts();
  const chosenSet = (on = page) => on.locator("#dataset-pick").evaluate((node) => node.selectedOptions[0].textContent);
  const shown = (on = page) => on.evaluate(() => [...document.querySelectorAll("main > .panel, #lab-pages > .panel")].filter((p) => p.offsetParent !== null).map((p) => p.id));
  const open = async (name) => { await page.locator(`#tab-${name}`).click(); await page.waitForLoadState("networkidle"); };
  const errors = () => page.locator(".error:visible").count();

  try {
    await makeIndex("movies", ["movies:"], "title");
    await makeIndex("songs", ["songs:"], "artist");
    await server("PUT", "/api/lab/documents/movies:1", { fields: { title: "Metropolis" } });
    await server("PUT", "/api/lab/documents/songs:1", { fields: { artist: "Kraftwerk" } });

    await step("search, aggregate and datasets are pages", async () => {
      await page.goto(url);
      assert.deepEqual(await shown(), ["panel-cluster"]);
      assert.equal(await page.locator("#picker-bar").isVisible(), false, "the cluster page has no picker");
      for (const name of ["datasets", "search", "aggregate"]) {
        await open(name);
        assert.deepEqual(await shown(), [`panel-${name}`]);
        assert.equal(await hash(), `#${name}?index=movies`);
        assert.equal(await page.locator(`#tab-${name}`).getAttribute("aria-selected"), "true");
        assert.equal(await page.locator('.tab[aria-selected="true"]').count(), 1);
        assert.equal(await page.locator("#dataset-pick").isVisible(), true, `${name} has the picker`);
        const direct = watch(await context.newPage());
        await direct.goto(`${url}#${name}`);
        await chosen("movies", direct);
        assert.deepEqual(await shown(direct), [`panel-${name}`], `by its address: ${name}`);
        await direct.close();
      }
      await open("cluster");
      assert.deepEqual(await shown(), ["panel-cluster"]);
      assert.equal(await hash(), "#cluster");
      assert.equal(await page.locator("#picker-bar").isVisible(), false);
      const unknown = watch(await context.newPage());
      await unknown.goto(`${url}#nothing`);
      assert.deepEqual(await shown(unknown), ["panel-cluster"]);
      await unknown.close();
    });

    await step("the old address of the products query page opens the search", async () => {
      const old = watch(await context.newPage());
      await old.goto(`${url}#records-search`);
      await chosen("movies", old);
      assert.deepEqual(await shown(old), ["panel-search"]);
      await old.close();
    });

    await step("old addresses lead to datasets", async () => {
      for (const name of ["data", "record"]) {
        const old = watch(await context.newPage());
        await old.goto(`${url}#${name}`);
        await chosen("movies", old);
        assert.deepEqual(await shown(old), ["panel-datasets"], name);
        assert.equal(await hash(old), "#datasets?index=movies");
        await old.close();
      }
    });

    await step("the old lab address still opens", async () => {
      const old = watch(await context.newPage());
      await old.goto(`${url}#lab`);
      await chosen("movies", old);
      assert.deepEqual(await shown(old), ["panel-search"]);
      assert.equal(await hash(old), "#search?index=movies");
      await old.close();
    });

    await step("the picker switches every section", async () => {
      await open("datasets");
      assert.deepEqual(await sets(), ["movies:", "songs:"]);
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.textContent === "movies");
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.textContent === "songs");
      await page.waitForSelector('#lab-def-fields tr[data-field="artist"]');
      await open("search");
      await page.fill("#lab-search-query", "*");
      await page.locator("#lab-search-go").click();
      await page.waitForSelector('#lab-search-table tr[data-key="songs:1"]');
      assert.equal(await page.locator("#lab-search-table tr[data-key]").count(), 1, "only documents of the chosen dataset");
      assert.equal(JSON.parse(await page.locator("#lab-search-json").textContent()).index, "songs");
      await open("aggregate");
      await page.locator("#lab-agg-add button").first().click();
      assert.equal((await page.evaluate(() => labAgg.fields.map((f) => f.name))).join(), "artist");
      await page.locator("#dataset-pick").selectOption({ label: "movies:" });
      await chosen("movies");
      await page.waitForFunction(() => labAgg.fields?.map((f) => f.name).join() === "title");
      await open("search");
      assert.equal(await page.locator("#lab-search-table").count(), 0, "the rows of the other dataset are gone");
      await page.locator("#lab-search-go").click();
      await page.waitForSelector('#lab-search-table tr[data-key="movies:1"]');
      assert.equal(await errors(), 0);
      await page.screenshot({ path: path.join(SHOTS, "datasets-search.png"), fullPage: true });
    });

    const formFields = () => page.locator("#group-fields label").allInnerTexts();
    const pick = async (label) => { await page.locator("#dataset-pick").selectOption({ label }); };
    const formJson = async () => JSON.parse(await page.locator("#q-json").textContent());
    const formKeys = () => page.locator("#res-table button.key").allInnerTexts();

    await step("the form follows the dataset", async () => {
      await page.locator("#search-way-form").check();
      assert.deepEqual(await formFields(), ["title"]);
      await page.locator('#filter-root [data-add="cond"]').click();
      await page.fill('#filter-root input[aria-label="Value"]', "metropolis");
      await page.locator("#sort-add").click();
      await page.locator("#q-run").click();
      await page.waitForSelector("#res-table");
      assert.deepEqual(await formKeys(), ["movies:1"]);
      assert.deepEqual((await formJson()).filter, { eq: { field: "title", value: "metropolis" } });

      await pick("songs:");
      await chosen("songs");
      assert.deepEqual(await formFields(), ["artist"], "the fields of the other index");
      assert.deepEqual(await formJson(), { collection: "songs", limit: 20, read_preference: "master" }, "the form starts again");
      assert.equal(await page.locator("#res-table").isVisible(), false, "the rows of the other dataset are gone");
      assert.equal(await page.locator("#result-empty").isVisible(), true);
      await page.locator("#q-run").click();
      await page.waitForSelector("#res-table");
      assert.deepEqual(await formKeys(), ["songs:1"]);

      // An answer that comes after the choice changed is not shown.
      const held = [];
      await page.route("**/api/data/query", (route) => { held.push(route); });
      const asked = page.waitForRequest("**/api/data/query");
      await page.locator("#q-run").click();
      await asked;
      assert.equal(await page.locator("#q-run").isDisabled(), true);
      await pick("movies:");
      await chosen("movies");
      assert.equal(await page.locator("#q-run").isDisabled(), false);
      const late = page.waitForResponse("**/api/data/query");
      for (const route of held) await route.continue();
      await (await late).finished();
      await page.unroute("**/api/data/query");
      assert.equal(await page.locator("#result").isVisible(), false);
      assert.deepEqual(await formFields(), ["title"]);
      assert.equal(await errors(), 0);
    });

    await step("the form shows query names and leaves out fields that are not indexed", async () => {
      await server("POST", "/api/lab/indexes", { name: "cars", prefixes: ["cars:"], fields: [
        { name: "nm", alias: "model", type: "text" }, { name: "kinds", type: "tag", separator: ";" }, { name: "note", type: "text", no_index: true },
      ] });
      await server("PUT", "/api/lab/documents/cars:1", { fields: { nm: "Beetle", kinds: "small;old", note: "rusty" } });
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => datasetOf("cars"));
      await pick("cars:");
      await chosen("cars");
      assert.deepEqual(await formFields(), ["model", "kinds"]);
      await page.locator('#filter-root [data-add="cond"]').click();
      assert.deepEqual(await page.locator('#filter-root select[aria-label="Field"] option').allInnerTexts(), ["model", "kinds"]);
      await page.fill('#filter-root input[aria-label="Value"]', "beetle");
      await page.locator('#filter-root [data-add="cond"]').click();
      await page.locator('#filter-root select[aria-label="Field"]').nth(1).selectOption({ label: "kinds" });
      await page.locator('#filter-root input[aria-label="Value"]').nth(1).fill("new;old");
      await page.locator("#q-run").click();
      await page.waitForSelector("#res-table");
      assert.deepEqual(await formKeys(), ["cars:1"]);
      assert.deepEqual(await page.locator("#res-table th").allTextContents(), ["key", "model", "kinds", "note"]);
      // No field is numeric, so a group can only be counted.
      await page.locator("#reducer-add").click();
      assert.deepEqual(await page.locator("#reducer-list option").allInnerTexts(), ["count"]);
      // A field that is added is offered at once, and what was typed stays.
      await server("POST", "/api/lab/indexes/cars/fields", { fields: [{ name: "price", type: "numeric" }] });
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => searchForm.fields.length === 3);
      assert.equal(await page.locator('#filter-root input[aria-label="Value"]').first().inputValue(), "beetle");
      await page.locator("#reducer-list select").selectOption("max");
      await page.locator('#group-fields input[value="nm"]').check();
      assert.deepEqual((await formJson()).reducers, [{ kind: "max", field: "price" }]);
      await pick("movies:");
      await chosen("movies");
      await drop("cars");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => !datasetOf("cars"));
      assert.equal(await errors(), 0);
    });

    await step("query and form keep their input", async () => {
      await page.locator('#filter-root [data-add="cond"]').click();
      await page.fill('#filter-root input[aria-label="Value"]', "metropolis");
      await page.fill("#q-limit", "7");
      await page.locator("#q-run").click();
      await page.waitForSelector("#res-table");
      await page.locator("#search-way-query").check();
      assert.equal(await page.locator("#query-form").isVisible(), false);
      await page.fill("#lab-search-query", "@title:(");
      await page.fill("#lab-search-limit", "3");
      await page.locator("#lab-search-go").click();
      const box = page.locator("#lab-section-search .sl-error");
      await box.waitFor({ state: "visible" });
      const said = await box.innerText();
      await page.locator("#search-way-form").check();
      assert.equal(await page.locator("#lab-search-form").isVisible(), false);
      assert.equal(await page.locator('#filter-root input[aria-label="Value"]').inputValue(), "metropolis");
      assert.equal(await page.locator("#q-limit").inputValue(), "7");
      assert.deepEqual(await formKeys(), ["movies:1"], "the answer stays too");
      assert.equal(await errors(), 0, "the error of the query is not about the form");
      await page.screenshot({ path: path.join(SHOTS, "datasets-form.png"), fullPage: true });
      // Another page and back keeps both as well.
      await open("aggregate");
      await open("search");
      assert.equal(await page.locator("#q-limit").inputValue(), "7");
      await page.locator("#search-way-query").check();
      assert.equal(await page.locator("#lab-search-query").inputValue(), "@title:(");
      assert.equal(await page.locator("#lab-search-limit").inputValue(), "3");
      assert.equal(await box.innerText(), said, "with its error");
      // The browser logs the refused query itself.
      assert.equal(problems.length, 1);
      assert.match(problems.pop(), /status of 400 .*\/api\/lab\/search$/);
      await page.fill("#lab-search-query", "*");
      await page.fill("#lab-search-limit", "");
      await page.locator("#lab-search-go").click();
      await page.waitForSelector("#lab-search-table");
      assert.equal(await errors(), 0);
    });

    await step("the choice survives a reload", async () => {
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      assert.equal(await hash(), "#search?index=songs");
      await page.reload();
      await chosen("songs");
      assert.equal(await chosenSet(), "songs:");
      assert.deepEqual(await shown(), ["panel-search"]);
      // A visit without a choice in the address takes the remembered one.
      const later = watch(await context.newPage());
      await later.goto(`${url}#aggregate`);
      await chosen("songs", later);
      assert.equal(await hash(later), "#aggregate?index=songs");
      await later.close();
      // The copied address wins, also in a browser that remembers nothing.
      const other = await browser.newContext();
      const copied = watch(await other.newPage());
      await copied.goto(await page.evaluate(() => location.href));
      await chosen("songs", copied);
      assert.deepEqual(await shown(copied), ["panel-search"]);
      await other.close();
    });

    await step("back and forward follow the choice and the page", async () => {
      await page.locator("#dataset-pick").selectOption({ label: "movies:" });
      await chosen("movies");
      await open("aggregate");
      await page.goBack();
      await page.waitForFunction(() => !document.querySelector("#panel-search").hidden);
      await chosen("movies");
      await page.goBack();
      await chosen("songs");
      assert.deepEqual(await shown(), ["panel-search"]);
      await page.goForward();
      await chosen("movies");
      await page.goForward();
      await page.waitForFunction(() => !document.querySelector("#panel-aggregate").hidden);
      assert.equal(await hash(), "#aggregate?index=movies");
      // Back leaves an address whose index is not known yet, while the list is still being read.
      await open("search");
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      await page.waitForLoadState("networkidle");
      const held = [];
      await page.route("**/api/datasets", (route) => { held.push(route); });
      const asked = page.waitForRequest("**/api/datasets");
      await page.evaluate(() => { location.hash = "#search?index=new"; });
      await asked;
      await page.waitForFunction(() => picked.wish === "new");
      // The page listens first, so its own handler has run once this one is called.
      await page.evaluate(() => {
        window.wentBack = false;
        window.addEventListener("hashchange", () => { window.wentBack = true; }, { once: true });
      });
      await page.goBack();
      await page.waitForFunction(() => window.wentBack);
      const kept = async (when) => {
        assert.equal(await hash(), "#search?index=songs", when);
        assert.equal(await page.evaluate(() => lab.index), "songs", when);
      };
      await kept("before the list is read");
      for (const route of held) await route.continue();
      await page.unroute("**/api/datasets");
      await page.evaluate(() => datasetRead());
      await chosen("songs");
      await kept("after the list is read");
      await page.locator("#dataset-pick").selectOption({ label: "movies:" });
      await chosen("movies");
      await open("aggregate");
    });

    await step("a second index shows the index picker", async () => {
      await open("documents");
      assert.equal(await page.locator("#index-pick").isVisible(), false, "one index needs no picker");
      await makeIndex("movies by year", ["movies:"], "year");
      await page.locator("#dataset-refresh").click();
      await page.locator("#index-pick").waitFor({ state: "visible" });
      assert.deepEqual(await sets(), ["movies:", "songs:"], "still two datasets");
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["movies", "movies by year"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "movies", "the choice stays");
      await page.locator("#index-pick").selectOption("movies by year");
      await chosen("movies by year");
      assert.equal(await hash(), "#documents?index=movies%20by%20year");
      await page.reload();
      await chosen("movies by year");
      assert.equal(await chosenSet(), "movies:");
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      assert.equal(await page.locator("#index-pick").isVisible(), false);
      // An index over every key is a dataset too.
      await makeIndex("everything", [], "title");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "4 indexes");
      assert.deepEqual(await sets(), ["all keys", "movies:", "songs:"]);
      await drop("everything");
    });

    await step("the index is chosen automatically", async () => {
      const AUTO = "Choose automatically";
      const pick = page.locator("#index-pick");
      const entries = () => page.locator("#index-pick option").allInnerTexts();
      const auto = (on = page) => on.waitForFunction(() => datasetAuto() && document.querySelector("#index-pick").value === "" && labSearch.def);
      const text = { name: "name", type: "text" };
      const kind = { name: "kind", type: "tag" };
      const weight = { name: "weight", type: "numeric", sortable: true };
      const make = (name, fields, more) => server("POST", "/api/lab/indexes", { name, prefixes: ["zoo:"], fields, ...more });
      await make("zoo names", [text]);
      await make("zoo weights", [text, kind, weight]);
      const animals = [["Red panda", "mammal", "5"], ["Red kite", "bird", "1"], ["Bison", "mammal", "900"]];
      for (const [i, [name, group, kilos]] of animals.entries()) await server("PUT", `/api/lab/documents/zoo:${i + 1}`, { fields: { name, kind: group, weight: kilos } });

      const answered = () => page.locator("#lab-search-card [data-answered-by]").innerText();
      const search = async (query, index) => {
        await page.fill("#lab-search-query", query);
        await page.locator("#lab-search-go").click();
        await page.waitForFunction(([q, name]) => !labSearch.busy && labSearch.sent?.query === q && document.querySelector("#lab-search-card [data-answered-by]")?.dataset.answeredBy === name, [query, index]);
        assert.equal(await answered(), `answered by ${index}`);
      };

      // Only Search and Aggregate have the entry, also for one index, and for the indexes over all keys.
      await open("search");
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      assert.deepEqual(await entries(), [AUTO, "songs"]);
      assert.equal(await pick.isVisible(), true);
      await makeIndex("everything", [], "title");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => datasetOf("everything") && datasetOf("zoo names"));
      await page.locator("#dataset-pick").selectOption({ label: "all keys" });
      await chosen("everything");
      assert.deepEqual(await entries(), [AUTO, "everything"]);
      await pick.selectOption({ label: AUTO });
      await auto();
      await search("metropolis", "everything");
      assert.deepEqual(JSON.parse(await page.locator("#lab-search-json").textContent()), { key_prefix: "", query: "metropolis" });
      await page.evaluate(() => labCurNotOpened({ key_prefix: "", max_idle_ms: 60000 }, new TypeError("gone")));
      assert.match(await page.locator("#panel-aggregate").evaluate((node) => node.textContent), /whether a cursor was opened on all keys \(gone\)/);
      await pick.selectOption("everything");
      await chosen("everything");
      await page.locator("#dataset-pick").selectOption({ label: "zoo:" });
      await chosen("zoo names");
      await drop("everything");
      assert.deepEqual(await entries(), [AUTO, "zoo names", "zoo weights"]);
      await pick.selectOption({ label: AUTO });
      await auto();
      assert.equal(await hash(), "#search?index=zoo%20names&auto=1");

      // A dataset with several prefixes has no such entry, and neither a reload nor Back on it forgets the choice.
      await makeIndex("both", ["movies:", "songs:"], "title");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => datasetOf("both"));
      const zoo = () => page.locator("#dataset-pick").selectOption({ label: "zoo:" });
      await page.locator("#dataset-pick").selectOption({ label: "movies:, songs:" });
      await chosen("both");
      assert.equal(await pick.isVisible(), false);
      assert.equal(await hash(), "#search?index=both");
      await page.reload();
      await chosen("both");
      await zoo();
      await auto();
      await page.goBack();
      await chosen("both");
      await zoo();
      await auto();
      await drop("both");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => !datasetOf("both"));

      // The controls offer the fields of both indexes, and the fields asked for decide which one answers.
      const offered = (attribute) => page.locator(`#panel-search [${attribute}]`).evaluateAll((all, name) => all.map((node) => node.getAttribute(name)), attribute);
      assert.deepEqual(await offered("data-return"), ["name", "kind", "weight"]);
      assert.deepEqual(await page.locator("#lab-search-sort option").allInnerTexts(), ["Best match", "weight"]);
      await search("red", "zoo names");
      assert.deepEqual(JSON.parse(await page.locator("#lab-search-json").textContent()), { key_prefix: "zoo:", query: "red" });
      await page.screenshot({ path: path.join(SHOTS, "datasets-automatic.png"), fullPage: true });
      await search("@kind:{mammal}", "zoo weights");
      assert.equal(await page.locator("#lab-search-total").innerText(), "2 matches");

      // A record of the answer is judged by the index that answered, until an index is chosen.
      const judged = async (index, types) => {
        await page.waitForFunction((want) => document.querySelector("#record-place").innerText === want, `In the index ${index}`);
        assert.deepEqual(await page.locator('[data-record-field="kind"] .tag').allInnerTexts(), types);
        await page.locator("#record-read-go").click();
        await page.waitForFunction((want) => document.querySelector("#record-read-answer").innerText.startsWith(want), `Found in the index ${index}`);
      };
      await page.locator('#lab-search-table [data-open-record="zoo:1"]').click();
      await judged("zoo weights", ["tag"]);
      await pick.selectOption("zoo names");
      await chosen("zoo names");
      await judged("zoo names", ["not in this index"]);
      await page.locator("#record-close").click();
      await pick.selectOption({ label: AUTO });
      await auto();

      // Page by page with tokens.
      await page.locator("#lab-search-by-token").check();
      await page.fill("#lab-search-limit", "2");
      await search("*", "zoo names");
      await page.locator("#lab-search-token-next").click();
      await page.waitForFunction(() => /3 rows seen/.test(document.querySelector("#lab-search-page-text")?.innerText));
      assert.equal(await answered(), "answered by zoo names");
      await page.locator("#lab-search-by-offset").check();
      await page.fill("#lab-search-limit", "");

      // What no index covers is the server's own text.
      const refused = async (body) => (await (await fetch(`${url}/api/lab/search`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) })).json()).error;
      const quiet = problems.length;
      await page.fill("#lab-search-query", "@colour:red");
      await page.locator("#lab-search-go").click();
      const box = page.locator('[data-lab-error="search"]');
      await box.waitFor({ state: "visible" });
      assert.equal(await box.innerText(), await refused({ key_prefix: "zoo:", query: "@colour:red" }));
      assert.match(problems.splice(quiet).join("\n"), /^[^\n]*400[^\n]*$/, "the browser logs the refused call");

      // The form needs a named index.
      await page.locator("#search-way-form").check();
      assert.match(await page.locator("#sf-named").innerText(), /needs a named index/);
      assert.equal(await page.locator("#q-run").isDisabled(), true);
      assert.equal(await page.locator("#q-json").textContent(), `Nothing to send yet: ${await page.locator("#sf-named").textContent()}`);
      await pick.selectOption("zoo weights");
      await chosen("zoo weights");
      assert.equal(await page.locator("#sf-named").isVisible(), false);
      assert.equal(await page.locator("#q-run").isDisabled(), false);
      await page.locator("#search-way-query").check();
      await page.fill("#lab-search-query", "red");
      await page.locator("#lab-search-go").click();
      await page.waitForSelector("#lab-search-card");
      assert.equal(await page.locator("[data-answered-by]").count(), 0, "a named index needs no words");

      // Back, a reload and a visit without an address keep the choice; the other pages show the index beneath.
      await page.goBack();
      await auto();
      await page.reload();
      await auto();
      const later = watch(await context.newPage());
      await later.goto(`${url}#search`);
      await auto(later);
      await later.close();
      await open("datasets");
      assert.deepEqual(await entries(), ["zoo names", "zoo weights"]);
      assert.equal(await pick.inputValue(), "zoo names");
      assert.equal(await hash(), "#datasets?index=zoo%20names");

      // The priority shows in the definition, and decides between two that can answer.
      await page.locator('#ds-list [data-ds="index zoo:"]').click();
      await page.fill("#ds-new-name", "zoo first");
      await page.locator('#lab-fields [data-row="1"] [data-f="name"]').fill("name");
      await page.locator('#lab-fields [data-row="1"] [data-f="type"]').selectOption("text");
      await page.fill("#ds-new-priority", "1.5");
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /priority must be a whole number/);
      await page.fill("#ds-new-priority", "3");
      await page.locator("#ds-new-go").click();
      await page.waitForFunction(() => lab.index === "zoo first" && !datasetsPage.busy && document.querySelector("#lab-def-priority")?.innerText === "3");
      assert.equal(await page.locator("#ds-new-priority").inputValue(), "");
      await open("search");
      await auto();
      await search("red", "zoo first");

      // An aggregation: the steps decide too, and every step has the rows of one index.
      await open("aggregate");
      assert.equal(await hash(), "#aggregate?index=zoo%20first&auto=1");
      await page.locator('[data-agg-example="tag-lists"]').click();
      await page.locator("#lab-agg-go").click();
      await page.waitForSelector('#lab-agg-flow [data-answered-by="zoo weights"]');
      await page.locator("#lab-agg-mode-cursor").check();
      await page.fill("#lab-cur-count", "1");
      await page.locator("#lab-agg-go").click();
      await page.waitForSelector("#lab-cur-panel");
      assert.match(await page.locator("#lab-cur-panel .sl-meta").innerText(), /Answered by\s*zoo weights/);
      assert.equal(await page.locator("#lab-cur-note").isVisible(), false);
      await page.locator("#lab-cur-read").click();
      await page.waitForFunction(() => labCur.current.batches === 2);
      await pick.selectOption("zoo names");
      await chosen("zoo names");
      assert.match(await page.locator("#lab-cur-note").innerText(), /now zoo names, but this cursor belongs to zoo weights/);
      await page.locator("#lab-agg-mode-all").check();

      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      for (const name of ["zoo names", "zoo weights", "zoo first"]) await drop(name);
      assert.deepEqual(problems, []);
    });

    await step("a missing index falls back", async () => {
      // Its dataset still has an index: that one is chosen.
      await page.goto(`${url}#datasets?index=movies%20by%20year`);
      await chosen("movies by year");
      await drop("movies by year");
      await page.locator("#dataset-refresh").click();
      await chosen("movies");
      assert.equal(await hash(), "#datasets?index=movies");
      // Its dataset is gone with it: the first of all.
      await page.locator("#dataset-pick").selectOption({ label: "songs:" });
      await chosen("songs");
      await drop("songs");
      await open("search");
      await chosen("movies");
      assert.equal(await errors(), 0);
      // An address, and a remembered choice, that name an index that is gone.
      await page.goto(`${url}#search?index=songs`);
      await chosen("movies");
      await page.waitForFunction(() => location.hash === "#search?index=movies");
      await page.evaluate(() => localStorage.setItem("rations.playground.index", "songs"));
      const later = watch(await context.newPage());
      await later.goto(`${url}#datasets`);
      await chosen("movies", later);
      assert.equal(await later.locator(".error:visible").count(), 0);
      await later.close();
      // No index is left at all.
      await drop("movies");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.deepEqual(await sets(), ["No dataset yet"]);
      assert.equal(await hash(), "#search");
      assert.equal(await errors(), 0);
      assert.deepEqual(problems, []);
    });
    await step("synonym groups are edited and tried", async () => {
      await makeIndex("cars", ["cars:"], "title");
      await server("PUT", "/api/lab/documents/cars:1", { fields: { title: "car" } });
      await server("PUT", "/api/lab/documents/cars:2", { fields: { title: "auto" } });
      await page.goto(`${url}#datasets?index=cars`);
      await chosen("cars");
      const rows = page.locator("#lab-synonym-list [data-group]");
      await page.locator("#lab-synonym-list .sl-empty").waitFor();
      const save = async (name, words) => {
        await page.fill("#lab-synonym-name", name);
        await page.fill("#lab-synonym-words", words);
        await page.locator("#lab-synonym-save").click();
      };
      // What the server refuses shows, and nothing is made.
      await save("vehicles", "new car");
      const refused = page.locator("#lab-section-indexes .sl-error");
      await refused.waitFor({ state: "visible" });
      assert.match(await refused.innerText(), /a member is one word/);
      assert.equal(await rows.count(), 0);
      assert.ok(problems.splice(0).every((p) => /Failed to load resource/.test(p)));

      await save("vehicles", "car\nauto\n");
      await page.locator('#lab-synonym-list [data-group="vehicles"]').waitFor();
      assert.deepEqual(await rows.locator("code").allInnerTexts(), ["car", "auto"]);
      const found = async () => {
        await page.locator("#lab-synonym-try").click();
        await page.waitForFunction(() => location.hash === "#search?index=cars" && labSearch.def && !labSearch.busy);
        await page.fill("#lab-search-query", "car");
        const [answer] = await Promise.all([page.waitForResponse((r) => r.url().endsWith("/api/lab/search")), page.locator("#lab-search-go").click()]);
        const keys = (await answer.json()).documents.map((d) => d.key).sort();
        await page.waitForFunction((n) => !labSearch.busy && document.querySelectorAll("#lab-search-table tr[data-key]").length === n, keys.length);
        return keys;
      };
      assert.deepEqual(await found(), ["cars:1", "cars:2"]);

      await open("datasets");
      await page.locator('#lab-synonym-list [data-group="vehicles"] [data-act="edit"]').click();
      assert.deepEqual([await page.locator("#lab-synonym-name").inputValue(), await page.locator("#lab-synonym-words").inputValue()], ["vehicles", "car\nauto"]);
      await page.screenshot({ path: path.join(SHOTS, "datasets-synonyms.png"), fullPage: true });
      await page.locator("#lab-synonym-delete").click();
      await page.locator("#lab-synonym-list .sl-empty").waitFor();
      assert.deepEqual(await found(), ["cars:1"]);
      assert.equal(await errors(), 0);
      assert.deepEqual(problems, []);
    });
    await wholeDatasets(browser);
  } finally {
    await browser.close();
    child.kill();
  }
  console.log(`\nall ${steps} dataset steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
