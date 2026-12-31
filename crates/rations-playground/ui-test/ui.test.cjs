// Browser test of the playground UI (T053): Chromium through Playwright against the
// playground with a simulated cluster behind it (`examples/browser_test_cluster.rs`) and a real
// in-process rations server for the data pages. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (directory for
// the screenshots, default ./shots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { FIXED_INDEX, createDataset, fillDataset, offered, pickIndex, writeFixed } = require("./picker.cjs");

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

// ---- Search lab walkthrough ----
// What a new owner does, from an empty server to an empty server, with the page's own controls only: no
// call to the server from here, and no script that acts for the owner. It has its own playground and its
// own page; what that page logs goes to the same `problems` as everything else.
async function labWalkthrough(browser, problems) {
  const { child, url } = await startServer();
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, deviceScaleFactor: 2 });
  const page = await context.newPage();
  page.on("console", (m) => { if (m.type() === "error") problems.push(`walkthrough console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`walkthrough pageerror: ${e.message}`));
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `${name}.png`), fullPage: true });
  const section = async (id) => {
    await page.locator(id === "indexes" ? "#tab-datasets" : `#tab-${id}`).click();
    await page.locator(`#lab-section-${id}`).waitFor({ state: "visible" });
  };
  const keys = () => page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((row) => row.dataset.key));
  const search = async (query) => {
    await page.fill("#lab-search-query", query);
    const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
    await page.locator("#lab-search-go").click();
    const answer = await answered;
    await page.waitForSelector('#lab-search-results[aria-busy="false"]');
    return answer.status();
  };
  // The cells of the rows of a table, without the row numbers.
  const cells = (rows) => rows.evaluateAll((trs) => trs.map((tr) => [...tr.children].slice(1).map((td) => td.textContent)));

  try {
    await step("search lab walkthrough from a fresh server", async () => {
      await page.goto(url);
      await page.locator("#tab-datasets").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#ds-sample-card").isVisible(), false, "nothing to add to yet");
      await shot("15-lab-walk-empty");

      // A dataset from a ready schema.
      await createDataset(page, { name: "docs", prefix: "doc:", count: 200 });
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="docs"]').count(), 1);
      assert.equal(await page.locator("#index-pick").inputValue(), "docs");
      assert.match(await page.locator("#ds-new-said").innerText(), /^Wrote 200 documents/);
      await page.waitForFunction(() => document.querySelector("#lab-doc-count")?.innerText === "200 documents");
      assert.deepEqual(await page.locator("#lab-def-fields tbody tr").evaluateAll((rows) => rows.map((row) => row.dataset.field)), ["title", "description", "tags", "price", "rating"]);
      await shot("16-lab-walk-indexes");

      // A full-text query with scores and highlights.
      await section("search");
      await page.locator("#lab-search-scores").check();
      await page.locator("#lab-search-hl").check();
      assert.equal(await search("search index"), 200);
      const found = await page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((row) => ({
        score: Number(row.querySelector(".sl-score").textContent), marks: [...row.querySelectorAll("mark")].map((mark) => mark.textContent.toLowerCase()),
      })));
      assert.equal(found.length, 10);
      assert.ok(found.every(({ score }) => score > 0), JSON.stringify(found));
      assert.deepEqual(found.map(({ score }) => score), found.map(({ score }) => score).sort((a, b) => b - a), "best first");
      for (const { marks } of found) {
        // Both words are asked for, so both are marked in every document, and nothing else is.
        for (const word of ["search", "index"]) assert.ok(marks.some((mark) => mark.startsWith(word)), `${word} in ${marks}`);
        assert.ok(marks.every((mark) => /^(search|index)/.test(mark)), marks.join());
      }
      await shot("17-lab-walk-search");

      // An aggregation pipeline, with the rows of each step.
      await section("aggregate");
      await page.locator('[data-agg-example="tag-price"]').click();
      await page.locator("#lab-agg-go").click();
      await page.waitForFunction(() => /^Done: 8 rows/.test(document.querySelector("#lab-agg-said").textContent));
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 4, "every step shows its rows");
      const whole = await cells(page.locator("#lab-agg-steps > li").nth(3).locator("tbody tr"));
      assert.equal(whole.length, 8);
      await shot("18-lab-walk-aggregate");

      // The same rows through a cursor, three at a time, and the cursor deleted before its end.
      await page.locator("#lab-agg-mode-cursor").check();
      await page.fill("#lab-cur-count", "3");
      await page.locator("#lab-agg-go").click();
      await page.waitForSelector('#lab-cur-panel[data-state="open"][aria-busy="false"]');
      await page.locator("#lab-cur-read").click();
      await page.waitForFunction(() => document.querySelector('[data-cursor="showRows"]').textContent === "6");
      const read = await cells(page.locator("#lab-cur-table tr[data-row]"));
      assert.deepEqual(read.map((row) => row[1]), whole.slice(0, 6).map((row) => row[1]), "the counts, in the order of the pipeline");
      assert.ok(read.every((row) => whole.some((other) => other.join() === row.join())), "the rows are the pipeline's");
      assert.equal(new Set(read.map((row) => row[0])).size, 6, "no row twice");
      await shot("19-lab-walk-cursor");
      await page.locator("#lab-cur-delete").click();
      await page.waitForSelector('#lab-cur-panel[data-state="deleted"][aria-busy="false"]');
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Deleted/);
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      assert.deepEqual(problems, [], "the walk so far logs nothing at all");
    });

    await step("search lab walkthrough survives a wrong query", async () => {
      await section("search");
      const box = page.locator("#lab-section-search .sl-error");
      assert.equal(await search("@title:("), 400);
      assert.match(await box.innerText(), /^InvalidArgument: Syntax error/);
      assert.equal(await page.locator("#lab-search-table").count(), 0, "the rows of the query before are gone");
      await shot("20-lab-walk-error");
      // The browser logs the refused request itself: that one line, and no other, is expected.
      assert.deepEqual(problems.splice(0), ["walkthrough console: Failed to load resource: the server responded with a status of 400 (Bad Request)"]);
      assert.equal(await search("search index"), 200);
      assert.equal(await box.isVisible(), false);
      assert.equal((await keys()).length, 10);
      assert.equal(await page.locator("#lab-search-scores").isChecked(), true, "the options are kept");
      // The other sections still work.
      await section("aggregate");
      await page.locator("#lab-agg-mode-all").check();
      await page.locator("#lab-agg-go").click();
      await page.waitForFunction(() => /^Done: 8 rows/.test(document.querySelector("#lab-agg-said").textContent));
    });

    await step("search lab fits a narrow viewport", async () => {
      // A second index, so that the picker has something to switch to.
      await section("indexes");
      await page.fill("#ds-new-name", "articles");
      await page.fill("#ds-new-prefixes", "article:");
      await page.locator('#lab-fields [data-f="name"]').fill("title");
      await page.fill("#ds-new-count", "0");
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="articles"]');
      const fits = async (what) => {
        const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
        assert.equal(wide, 0, `${what}: the page scrolls sideways by ${wide} px`);
        for (const control of ["#dataset-pick", "#dataset-refresh", "#tab-datasets", "#tab-search", "#tab-aggregate"]) {
          const seen = await page.locator(control).evaluate((node) => {
            node.scrollIntoView({ block: "center" });
            const r = node.getBoundingClientRect();
            const hit = (x) => node.contains(document.elementFromPoint(x, (r.top + r.bottom) / 2));
            return { whole: r.left >= 0 && r.right <= document.documentElement.clientWidth, free: hit(r.left + 5) && hit(r.right - 5), height: r.height };
          });
          assert.ok(seen.whole && seen.free && seen.height >= 24, `${what}: ${control} ${JSON.stringify(seen)}`);
        }
      };
      for (const [width, colorScheme] of [[900, "light"], [900, "dark"], [390, "light"], [390, "dark"]]) {
        const what = `${width} px, ${colorScheme}`;
        await page.setViewportSize({ width, height: 900 });
        await page.emulateMedia({ colorScheme });
        await pickIndex(page, "docs");
        await section("indexes");
        await page.waitForFunction(() => document.querySelector("#lab-doc-count")?.innerText === "200 documents");
        await fits(`${what}, indexes`);
        await section("search");
        assert.equal(await search("search index"), 200);
        assert.equal((await keys()).length, 10);
        await fits(`${what}, search`);
        if (width === 900) await shot(`21-lab-walk-900-${colorScheme}`);
        await section("aggregate");
        await page.locator("#lab-agg-go").click();
        await page.waitForFunction(() => /^Done: 8 rows/.test(document.querySelector("#lab-agg-said").textContent));
        await fits(`${what}, aggregate`);
        await page.locator("#lab-agg-mode-cursor").check();
        await page.locator("#lab-agg-go").click();
        await page.waitForSelector('#lab-cur-panel[data-state="open"][aria-busy="false"]');
        await fits(`${what}, cursor`);
        await page.locator("#lab-agg-mode-all").check();
        await page.waitForFunction(() => /^Deleted cursor/.test(document.querySelector("#lab-agg-said").textContent));
        await pickIndex(page, "articles");
        await section("indexes");
        await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.textContent === "articles");
      }
      await page.setViewportSize({ width: 1440, height: 1000 });
      await page.emulateMedia({ colorScheme: "light" });
    });

    await step("search lab walkthrough drops its indexes and ends where it began", async () => {
      for (const name of ["docs", "articles"]) {
        await page.locator(`#lab-index-list .sl-index[data-index="${name}"]`).click();
        await page.waitForFunction((want) => document.querySelector("#lab-definition h4")?.textContent === want, name);
        await page.locator("#lab-drop").click();
        await page.waitForSelector("#confirm[open]");
        assert.match(await page.locator("#confirm-title").innerText(), new RegExp(`Drop the index ${name}`));
        await page.locator("#confirm-check").check();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction((gone) => !document.querySelector(`#lab-index-list [data-index="${gone}"]`), name);
      }
      assert.equal(await page.locator("#dataset-count").innerText(), "no index yet");
      assert.equal(await page.locator("#dataset-pick").isDisabled(), true);
      await section("search");
      assert.equal(await page.locator('#lab-search-results [data-state="no-index"]').count(), 1);
      await section("aggregate");
      assert.equal(await page.locator("#lab-agg-go").isDisabled(), true);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      await shot("22-lab-walk-end");
    });
  } finally {
    await context.close();
    child.kill();
  }
}

(async () => {
  assert.ok(BIN, "set PLAYGROUND_BIN to the browser_test_cluster binary");
  fs.mkdirSync(SHOTS, { recursive: true });
  const { child, url } = await startServer();
  const browser = await chromium.launch();
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, deviceScaleFactor: 2 });
  const page = await context.newPage();
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `${name}.png`) });
  const pod = (name) => page.locator(`.pod[data-pod="${name}"]`);

  try {
    await page.goto(url);

    await step("cluster tab renders every partition and pod, the leader badge is on the master", async () => {
      await page.waitForSelector(".partition .pod");
      assert.equal(await page.locator(".partition").count(), 2);
      assert.equal(await page.locator(".pod").count(), 6);
      for (const p of [0, 1]) {
        const part = page.locator(`.partition[data-partition="${p}"]`);
        assert.equal(await part.locator(".pod.master").count(), 1);
        assert.equal(await part.locator(".badge-leader").count(), 1);
        assert.equal(await part.locator(".pod.master .badge-leader").count(), 1);
        assert.equal(await part.locator(".pod.replica_in_sync").count(), 2);
      }
      assert.equal(await pod("rations-p0-0").getAttribute("data-role"), "master");
      const partition = (p) => page.locator(`.partition[data-partition="${p}"]`);
      assert.equal(await partition(0).locator(".p-memory").innerText(), "memory 96 MiB of 1,024 MiB");
      assert.doesNotMatch(await partition(0).locator(".p-title").innerText(), /refuses new data/);
      assert.equal(await partition(1).locator(".p-memory").innerText(), "memory 480 MiB of 1,024 MiB");
      assert.match(await partition(1).locator(".p-title").innerText(), /refuses new data/);
      assert.match(await page.locator("#summary").innerText(), /shards per collection\s*8/i);
      assert.match(await page.locator("footer").innerText(), /No authentication/);
      await shot("1-cluster-healthy");
    });

    await step("a partition that waits for its restore from S3 counts down to it", async () => {
      const now = {};
      const answer = async (route) => {
        const response = await route.fetch();
        const view = await response.json();
        Object.assign(view.partitions[0], { master: null, waiting_for_eligible_replica: true, restore_in_ms: now.left });
        view.minio.ready_replicas = now.minio;
        await route.fulfill({ response, json: view });
      };
      const recovers = page.locator('[data-partition="0"] .recovers');
      const shows = async (left, minio, text) => {
        Object.assign(now, { left, minio });
        await recovers.getByText(text, { exact: true }).waitFor();
      };
      Object.assign(now, { left: 39_500, minio: 1 });
      await page.route("**/api/cluster", answer);
      await shows(39_500, 1, "Recovers from S3 by itself in about 40s");
      assert.match(await page.locator("#banners").innerText(), /Partition 0 has no leader.*recovers from S3 by itself/);
      await shows(0, 1, "Recovers from S3 by itself any moment now");
      await shows(null, 1, "Recovers from S3 by itself after a while");
      await shows(12_000, 0, "Recovers from S3 by itself in about 12s, once MinIO runs again");
      assert.match(await page.locator('[data-partition="0"] [data-act="isolate-master"]').getAttribute("title"), /All pods keep running/);
      await page.unroute("**/api/cluster", answer);
      await recovers.waitFor({ state: "detached" });
    });

    await step("killing a master calls the API, the event appears and a new master takes over", async () => {
      const call = page.waitForRequest((r) => r.url().endsWith("/api/actions/delete-master") && r.method() === "POST");
      await page.locator('.partition[data-partition="0"] [data-act="delete-master"]').click();
      const request = await call;
      assert.deepEqual(JSON.parse(request.postData()), { partition: 0 });
      await page.waitForSelector('#timeline li[data-kind="action"]');
      assert.match(await page.locator("#timeline").innerText(), /deleting the master rations-p0-0 of partition 0/);
      await page.waitForSelector('#timeline li[data-kind="leader_changed"]', { timeout: 20000 });
      await page.waitForFunction(() => document.querySelector('.pod.master[data-pod="rations-p0-1"]'), null, { timeout: 20000 });
      assert.equal(await pod("rations-p0-1").locator(".badge-leader").count(), 1);
      assert.match(await page.locator('.partition[data-partition="0"] .p-title').innerText(), /generation 2/);
      assert.match(await page.locator('.partition[data-partition="0"] .p-title').innerText(), /failover/);
      await shot("2-cluster-after-failover");
    });

    await step("deleting one pod marks it down, then it returns", async () => {
      await pod("rations-p1-2").locator('[data-act="delete-pod"]').click();
      await page.waitForSelector('.pod[data-pod="rations-p1-2"][data-role="down"]', { timeout: 10000 });
      await page.waitForSelector('#timeline li[data-kind="pod_lost"]', { timeout: 10000 });
      await page.waitForSelector('.pod[data-pod="rations-p1-2"][data-role="replica_in_sync"]', { timeout: 20000 });
      await page.waitForSelector('#timeline li[data-kind="pod_returned"]');
    });

    await step("killing a whole partition shows the no-leader banner, then it is restored", async () => {
      await page.locator('.partition[data-partition="1"] [data-act="delete-partition"]').click();
      await page.waitForSelector("#banners .banner", { timeout: 10000 });
      assert.match(await page.locator("#banners").innerText(), /Partition 1 has no leader/);
      assert.equal(await page.locator('.partition[data-partition="1"] .pod.master').count(), 0);
      await shot("3-cluster-no-leader");
      await page.waitForFunction(() => document.querySelectorAll("#banners .banner").length === 0, null, { timeout: 30000 });
      assert.match(await page.locator('.partition[data-partition="1"] .p-title').innerText(), /restore/);
    });

    await step("MinIO can be stopped and started", async () => {
      await page.locator('[data-minio="stop"]').click();
      await page.waitForFunction(() => /stopped/.test(document.querySelector("#minio").innerText));
      assert.equal(await page.locator('[data-minio="start"]').isDisabled(), false);
      await page.waitForSelector(".p-s3 .bad", { timeout: 10000 });
      await page.locator('[data-minio="start"]').click();
      await page.waitForFunction(() => /running/.test(document.querySelector("#minio").innerText));
    });

    await step("delete every pod asks for confirmation first", async () => {
      await page.locator("#delete-all").click();
      assert.equal(await page.locator("#confirm").evaluate((d) => d.open), true);
      await page.locator("#confirm-cancel").click();
      assert.equal(await page.locator("#confirm").evaluate((d) => d.open), false);
      assert.doesNotMatch(await page.locator("#timeline").innerText(), /every rations pod/);
      await page.locator("#delete-all").click();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => /every rations pod/.test(document.querySelector("#timeline").innerText));
      await page.waitForFunction(() => document.querySelectorAll(".pod.master").length === 2, null, { timeout: 40000 });
    });

    // The form runs on an index of its own, filled with generated rows.
    const send = async (method, route, body) => {
      const response = await fetch(url + route, {
        method, headers: { "x-playground": "1", "content-type": "application/json" }, body: JSON.stringify(body),
      });
      assert.ok(response.ok, `${method} ${route}: ${response.status}`);
      return response.json();
    };
    const shopFields = [
      { name: "name", type: "text" },
      ...["category", "brand", "color", "country", "tags"].map((name) => ({ name, type: "tag", sortable: name !== "tags" })),
      ...["price", "stock", "rating"].map((name) => ({ name, type: "numeric", sortable: true })),
    ];
    await send("POST", "/api/lab/indexes", { name: "shop", prefixes: ["shop:"], fields: shopFields });
    await send("POST", "/api/datasets/generate/load", { index: "shop", count: 400, background: false });
    const openForm = async () => {
      await page.locator("#tab-search").click();
      await page.waitForFunction(() => lab.index === "shop");
      await page.locator("#search-way-form").check();
    };

    await step("the search page starts empty and every page shows only its own panel", async () => {
      for (const [name, tab] of [["search", "#tab-search"], ["cluster", "#tab-cluster"]]) {
        await page.locator(tab).click();
        for (const other of ["cluster", "datasets", "search", "aggregate"]) {
          assert.equal(await page.locator(`#panel-${other}`).isVisible(), other === name, `${name}: panel ${other}`);
        }
        assert.equal(await page.locator(tab).getAttribute("aria-selected"), "true");
      }
      await openForm();
      assert.equal(await page.locator("#result-empty").isVisible(), true);
      assert.equal(await page.locator("#result").isVisible(), false);
    });

    await step("a query built with the filter builder returns rows, a total and the generations", async () => {
      await page.locator('#filter-root [data-add="cond"]').first().click();
      await page.locator("#filter-root .fcond select").nth(0).selectOption("price");
      await page.locator("#filter-root .fcond select").nth(1).selectOption("range");
      await page.fill('#filter-root input[aria-label="Minimum"]', "1");
      await page.locator("#sort-add").click();
      await page.locator("#sort-list select").nth(0).selectOption("price");
      await page.locator("#sort-list select").nth(1).selectOption("desc");
      await page.fill("#q-limit", "10");
      const json = JSON.parse(await page.locator("#q-json").textContent());
      assert.equal(json.collection, "shop");
      assert.deepEqual(json.filter, { range: { field: "price", min: { inclusive: 1 } } });
      await page.locator("#q-run").click();
      await page.waitForSelector("#res-table tbody tr");
      assert.equal(await page.locator("#res-table tbody tr").count(), 10);
      assert.ok(Number((await page.locator("#res-total b").innerText()).replace(/,/g, "")) > 10);
      assert.match(await page.locator("#res-time").innerText(), /\d+ ms/);
      assert.match(await page.locator("#result-meta").innerText(), /p0 gen \d+/);
      const prices = (await page.locator("#res-table tbody tr td:nth-child(8)").allInnerTexts()).map((t) => Number(t.replace(/,/g, "")));
      assert.deepEqual(prices, [...prices].sort((a, b) => b - a));
      assert.equal(await page.locator("#result-empty").isVisible(), false);
      await shot("4-search");
    });

    await step("a result key opens the record beside the results", async () => {
      await page.locator("#res-table tbody button.key").first().click();
      await page.waitForFunction(() => /^In the index shop$/.test(document.querySelector("#record-place").innerText));
      assert.equal(await page.locator("#panel-search").isVisible(), true);
      assert.notEqual(await page.locator('[data-record-field="brand"] textarea').inputValue(), "");
      await page.locator("#record-close").click();
      assert.equal(await page.locator("#record-panel").isVisible(), false);
    });

    await step("paging and group-by with a reducer work", async () => {
      await openForm();
      await page.locator("#page-next").click();
      await page.waitForFunction(() => /rows 11–20/.test(document.querySelector("#page-text").innerText));
      await page.locator('#group-fields input[value="category"]').check();
      await page.locator("#reducer-add").click();
      await page.locator("#reducer-list select").nth(0).selectOption("avg");
      await page.fill("#q-offset", "0");
      await page.locator("#q-run").click();
      await page.waitForFunction(() => /groups/.test(document.querySelector("#res-total").innerText));
      assert.ok((await page.locator("#res-table tbody tr").count()) >= 2);
      assert.match(await page.locator("#res-table thead").innerText(), /1\. avg price/i);
    });

    await step("write load runs on the chosen dataset", async () => {
      // An index that sorts before the chosen one.
      await send("POST", "/api/lab/indexes", { name: "crew", prefixes: ["crew:"], fields: [{ name: "email", type: "text" }] });
      const docs = async (name) => (await (await fetch(`${url}/api/lab/indexes/${name}`)).json()).num_docs;
      const prices = async () => (await send("POST", "/api/data/query", { collection: "shop", limit: 1000, projection: { fields: ["price"] } })).rows.map((row) => `${row.key} ${row.fields.price}`).sort();
      const said = (text) => page.waitForFunction((t) => document.querySelector("#load-said").textContent.startsWith(t) && !datasetsPage.busy, text);
      await page.locator("#tab-cluster").click();
      await page.waitForFunction(() => document.querySelectorAll("#load-index option").length === 2);
      assert.deepEqual(await page.locator("#load-index option").allInnerTexts(), ["shop", "crew"]);
      assert.equal(await page.locator("#load-index").inputValue(), "shop");
      assert.equal(await page.locator("#load-prefix").innerText(), "shop:");
      assert.match(await page.locator("#load-card").innerText(), /default acks of the cluster, which DEFAULT_ACKS of deploy\/playground\/up\.sh sets/);

      // The master of partition 0 goes, and the load runs until another one leads.
      const before = await prices();
      const master = await page.locator('.partition[data-partition="0"] .pod.master').getAttribute("data-pod");
      await page.locator('.partition[data-partition="0"] [data-act="delete-master"]').click();
      await page.waitForSelector(`.pod[data-pod="${master}"]:not(.master)`);
      await page.fill("#load-count", "150");
      await page.locator("#load-add-go").click();
      await said("Added 150 documents");
      assert.match(await page.locator("#load-said").innerText(), /shop now holds 550 documents/);
      assert.match(await page.locator("#load-job-text").innerText(), /done · 150 \/ 150/);
      await shot("5-write-load");
      await page.fill("#load-share", "20");
      await page.locator("#load-update-go").click();
      await said("Changed 110 documents");
      await page.waitForFunction((old) => document.querySelector(`.partition[data-partition="0"] .pod.master:not([data-pod="${old}"])`), master, { timeout: 20000 });
      const after = await prices();
      assert.equal(after.length, 550);
      assert.ok(before.some((row) => !after.includes(row)), "rows changed");
      await page.fill("#load-count", "50");
      await page.locator("#load-delete-go").click();
      await said("Deleted 50 documents");
      assert.deepEqual([await docs("shop"), await docs("crew")], [500, 0]);

      // Enter in the box of the share changes rows, as its button does; it adds none.
      await page.locator("#load-share").press("Enter");
      await said("Changed 100 documents");
      assert.equal(await docs("shop"), 500);

      // Another index of the picker gets the rows, and the choice of the other pages stays.
      await page.locator("#load-index").selectOption("crew");
      assert.equal(await page.locator("#load-prefix").innerText(), "crew:");
      await page.fill("#load-count", "0");
      await page.locator("#load-add-go").click();
      assert.match(await page.locator("#load-problem").innerText(), /whole number from 1 to 5,000,000/);
      await page.fill("#load-count", "7");
      await page.locator("#load-add-go").click();
      await said("Added 7 documents");
      assert.equal(await page.locator("#load-problem").isVisible(), false);
      assert.deepEqual([await docs("shop"), await docs("crew")], [500, 7]);
      assert.equal(await page.locator("#load-index").inputValue(), "crew", "the picker keeps what was chosen in it");
      assert.equal(await page.evaluate(() => lab.index), "shop");
      await send("POST", "/api/datasets/drop", { prefixes: ["crew:"] });
    });

    await step("a write load that the cluster refuses shows its error, and the next one works", async () => {
      const total = async () => (await (await fetch(`${url}/api/lab/indexes/shop`)).json()).num_docs;
      const start = "**/api/datasets/generate/load";
      const before = await total();
      const logged = problems.length;
      await page.locator("#load-index").selectOption("shop");
      await page.route(start, (route) => route.fulfill({ status: 503, contentType: "application/json", body: '{"error":"UNAVAILABLE: no master"}' }));
      await page.fill("#load-count", "30");
      await page.fill("#load-share", "15");
      await page.fill("#load-seed", "9");
      await page.locator("#load-add-go").click();
      await page.waitForFunction(() => !document.querySelector("#load-problem").hidden && !datasetsPage.busy);
      assert.match(await page.locator("#load-problem").innerText(), /UNAVAILABLE: no master/);
      assert.equal(await page.locator("#load-said").isVisible(), false);
      assert.equal(await page.locator("#load-again").isVisible(), false, "the list was read");
      const buttons = await page.locator("#load-form [data-ds-go]").evaluateAll((all) => all.map((b) => b.getAttribute("aria-disabled")));
      assert.deepEqual(buttons, ["false", "false", "false"]);
      const typed = async () => [await page.locator("#load-index").inputValue(), await page.locator("#load-count").inputValue(), await page.locator("#load-share").inputValue(), await page.locator("#load-seed").inputValue()];
      assert.deepEqual(await typed(), ["shop", "30", "15", "9"]);
      assert.equal(await total(), before);
      // The browser logs the refused call, and nothing else went wrong.
      const refused = problems.splice(logged);
      assert.ok(refused.length === 1 && /503/.test(refused[0]), refused.join("\n"));

      await page.unroute(start);
      await page.locator("#load-add-go").click();
      await page.waitForFunction(() => document.querySelector("#load-said").textContent.startsWith("Added 30 documents") && !datasetsPage.busy);
      assert.equal(await page.locator("#load-problem").isVisible(), false);
      assert.equal(await total(), before + 30);
    });

    await step("the write load reads the list of indexes again after a failed first read", async () => {
      const fresh = await context.newPage();
      const list = "**/api/datasets";
      await fresh.route(list, (route) => route.fulfill({ status: 503, contentType: "application/json", body: '{"error":"UNAVAILABLE: no master"}' }));
      await fresh.goto(`${url}/#cluster`);
      await fresh.locator("#load-again").waitFor({ state: "visible" });
      assert.match(await fresh.locator("#load-problem").innerText(), /UNAVAILABLE: no master/);
      assert.equal(await fresh.locator("#load-form").isVisible(), false);
      await fresh.unroute(list);
      await fresh.locator("#load-again").click();
      await fresh.locator("#load-form").waitFor({ state: "visible" });
      await fresh.waitForFunction(() => document.activeElement.id === "load-index");
      assert.equal(await fresh.locator("#load-problem").isVisible(), false);
      assert.equal(await fresh.locator("#load-again").isVisible(), false);
      await fresh.close();
    });

    await step("sorting by a text field as a second key works", async () => {
      await openForm();
      await page.fill("#q-limit", "20");
      await page.locator("#sort-add").click();
      await page.locator("#sort-list select").nth(2).selectOption("brand");
      const sorted = page.waitForResponse((r) => r.url().endsWith("/api/data/query"));
      await page.locator("#q-run").click();
      assert.equal((await sorted).status(), 200);
      await page.waitForSelector("#res-table");
      await page.locator("#search-way-query").check();
      await send("POST", "/api/datasets/drop", { prefixes: ["shop:"] });
    });

    await step("without an index the write load leads to the Datasets page", async () => {
      await page.locator("#tab-cluster").click();
      await page.locator("#load-empty").waitFor({ state: "visible" });
      assert.equal(await page.locator("#load-form").isVisible(), false);
      await shot("6-write-load-empty");
      await page.locator("#load-new").click();
      assert.equal(await page.locator("#panel-datasets").isVisible(), true);
      assert.equal(await page.evaluate(() => document.activeElement.id), "ds-new-start");
    });

    // ---- Search lab (indexes) ----
    const labPanels = async () => page.evaluate(() => [...document.querySelectorAll(".panel")].filter((p) => !p.hidden).map((p) => p.id));
    // Fills the create form with one field row per [name, type] pair.
    const fillCreateForm = async (name, prefix, fields) => {
      await page.fill("#ds-new-name", name);
      await page.fill("#ds-new-prefixes", prefix);
      while ((await page.locator("#lab-fields .sl-field").count()) < fields.length) await page.locator("#lab-field-add").click();
      for (const [i, [field, type]] of fields.entries()) {
        const row = page.locator("#lab-fields .sl-field").nth(i);
        await row.locator('[data-f="name"]').fill(field);
        await row.locator('[data-f="type"]').selectOption(type);
      }
    };

    await step("search lab page opens from the sidebar", async () => {
      const before = problems.length;
      await page.locator("#tab-datasets").click();
      assert.deepEqual(await labPanels(), ["panel-datasets"]);
      assert.equal(await page.evaluate(() => location.hash), "#datasets");
      assert.equal(await page.locator("#tab-datasets").getAttribute("aria-selected"), "true");
      await page.waitForSelector("#tab-datasets.active");
      assert.match(await page.locator(".nav").innerText(), /Datasets/);
      await page.waitForFunction(() => /no index yet/.test(document.querySelector("#dataset-count").innerText));
      assert.match(await page.locator("#lab-index-list").innerText(), /No index yet/);
      assert.equal(await page.locator("#dataset-pick").isDisabled(), true);
      for (const [name, tab] of [["cluster", "#tab-cluster"], ["search", "#tab-search"], ["aggregate", "#tab-aggregate"], ["datasets", "#tab-datasets"]]) {
        await page.locator(tab).click();
        assert.deepEqual(await labPanels(), [`panel-${name}`]);
      }
      assert.equal(problems.length, before, "the lab page logged errors");
      await shot("8-lab-empty");
    });

    await step("lab create form validates before calling", async () => {
      const calls = [];
      const watch = (r) => { if (r.url().includes("/api/lab/indexes") && r.method() === "POST") calls.push(r.url()); };
      page.on("request", watch);
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /name/i);
      await page.fill("#ds-new-name", "t1");
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /Field 1 needs a name/);
      await page.locator('#lab-fields [data-remove="1"]').click();
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 0);
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /at least one field/i);
      await page.waitForTimeout(200);
      page.off("request", watch);
      assert.deepEqual(calls, [], "the form called the server");
      assert.equal(await page.locator("#lab-index-list .sl-index").count(), 0);
      await page.fill("#ds-new-name", "");
      assert.equal(await page.locator("#ds-new-count").inputValue(), "1000");
      await page.fill("#ds-new-count", "0");
    });

    await step("lab creates an index and shows its definition", async () => {
      await fillCreateForm("t1", "t1:", [["title", "text"], ["price", "numeric"]]);
      await page.locator('#lab-fields .sl-field >> nth=1 >> [data-f="sortable"]').check();
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="t1"]');
      assert.equal(await page.locator("#index-pick").inputValue(), "t1");
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["t1:"]);
      assert.equal(await page.locator("#ds-new-problem").isVisible(), false);
      assert.equal(await page.locator("#ds-new-name").inputValue(), "");
      await page.waitForSelector("#lab-def-fields");
      const definition = await page.locator("#lab-definition").innerText();
      assert.match(definition, /t1:/);
      assert.match(definition, /0 documents/);
      assert.match(await page.locator('#lab-def-fields tr[data-field="title"]').innerText(), /text/);
      assert.match(await page.locator('#lab-def-fields tr[data-field="price"]').innerText(), /numeric/);
      assert.match(await page.locator('#lab-def-fields tr[data-field="price"]').innerText(), /sortable/);
      assert.match(await page.locator("#lab-index-list").innerText(), /0 documents/);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      await shot("9-lab-index");
    });

    await step("lab shows the server error for a duplicate index", async () => {
      const mark = problems.length;
      await fillCreateForm("t1", "t1:", [["title", "text"]]);
      await page.locator("#ds-new-go").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match((await box.innerText()).toLowerCase(), /already exists/);
      // The browser logs the refused request itself; that one is expected here.
      const expected = problems.splice(mark).filter((p) => !/Failed to load resource/.test(p));
      assert.deepEqual(expected, []);
      // Nothing else broke: the list, the picker and the form still work.
      assert.equal(await page.locator("#lab-index-list .sl-index").count(), 1);
      assert.equal(await page.locator("#ds-new-name").inputValue(), "t1");
      await page.fill("#ds-new-name", "t2");
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="t2"]');
      assert.equal(await box.isVisible(), false);
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["t1", "t2"]);
      await page.locator('#lab-index-list .sl-index[data-index="t1"]').click();
      assert.equal(await page.locator("#index-pick").inputValue(), "t1");
      await page.waitForFunction(() => /t1/.test(document.querySelector("#lab-definition h4")?.innerText || ""));
      await shot("10-lab-two-indexes");
    });

    await step("lab makes a dataset from a ready schema", async () => {
      await createDataset(page, { name: "docs", prefix: "doc:", count: 200 });
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="docs"]').count(), 1);
      assert.equal(await page.locator("#index-pick").inputValue(), "docs");
      assert.match(await page.locator("#ds-new-said").innerText(), /Wrote 200 documents in [\d,]+ ms/);
      assert.equal(await page.locator("#ds-sample-update-go").isDisabled(), false);
      await page.waitForFunction(() => /200 documents/.test(document.querySelector("#lab-doc-count")?.innerText || ""));
      assert.match(await page.locator("#lab-definition").innerText(), /doc:/);
      assert.match(await page.locator('#lab-index-list .sl-index[data-index="docs"]').innerText(), /200 documents/);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      assert.equal(await page.locator("#lab-def-fields tbody tr").count(), 5);
      await shot("11-lab-sample");
    });

    await step("lab refuses the same dataset again and keeps the one there is", async () => {
      const mark = problems.length;
      await fillDataset(page, { name: "docs", prefix: "doc:" });
      await page.locator("#ds-new-go").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /already exists/i);
      assert.deepEqual(problems.splice(mark).filter((p) => !/Failed to load resource/.test(p)), []);
      assert.match(await page.locator("#lab-doc-count").innerText(), /200 documents/);
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["doc:", "t1:"]);
      assert.deepEqual(await offered(page), ["docs", "t1", "t2"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "docs");
    });

    await step("lab row count is validated", async () => {
      const calls = [];
      // A preview of the rows is a POST too, but writes nothing.
      const watch = (r) => { if (r.method() === "POST" && !r.url().endsWith("/preview")) calls.push(r.url()); };
      page.on("request", watch);
      for (const bad of ["-1", "5000001"]) {
        await page.fill("#ds-new-count", bad);
        await page.locator("#ds-new-go").click();
        assert.match(await page.locator("#ds-new-problem").innerText(), /whole number from 0 to 5,000,000/);
      }
      await page.waitForTimeout(200);
      page.off("request", watch);
      assert.deepEqual(calls, []);
      await page.fill("#ds-new-count", "200");
    });

    // The next steps work on rows that are the same each time, the first of them with markup.
    await send("DELETE", "/api/lab/indexes/docs?delete_documents=true");
    await send("POST", "/api/lab/indexes", FIXED_INDEX);
    await writeFixed(url, { count: 200 });
    await page.locator("#dataset-refresh").click();
    await page.waitForLoadState("networkidle");

    // ---- Search lab (add fields, tag values, aliases, drop) ----
    const labPick = async (name) => {
      await page.locator("#tab-datasets").click();
      await pickIndex(page, name);
      await page.waitForFunction((n) => document.querySelector("#lab-definition h4")?.textContent === n, name);
    };
    const labApi = (method, route, body) => page.evaluate(async ([m, r, b]) => {
      const response = await fetch(r, { method: m, headers: { "x-playground": "1", "content-type": "application/json" }, body: b === undefined ? undefined : JSON.stringify(b) });
      const text = await response.text();
      return { status: response.status, json: text ? JSON.parse(text) : null };
    }, [method, route, body]);

    await step("lab adds a field to an index", async () => {
      await labPick("t1");
      await page.locator('#lab-add-fields [data-f="name"]').fill("rating");
      await page.locator('#lab-add-fields [data-f="type"]').selectOption("numeric");
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="rating"]');
      assert.match(await page.locator('#lab-def-fields tr[data-field="rating"]').innerText(), /numeric/);
      assert.equal(await page.locator("#lab-def-fields tbody tr").count(), 3);
      assert.equal(await page.locator('#lab-add-fields [data-f="name"]').inputValue(), "", "the form starts over");
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      await shot("13-lab-manage");
    });

    await step("lab lists tag values", async () => {
      await labPick("docs");
      // Only the tag field has a button.
      assert.deepEqual(await page.locator("#lab-tags-fields [data-values]").evaluateAll((b) => b.map((x) => x.dataset.values)), ["tags"]);
      await page.locator('[data-values="tags"]').click();
      await page.waitForSelector("#lab-tags-values");
      const shown = await page.locator("#lab-tags-values .sl-value").allInnerTexts();
      const expected = (await labApi("GET", "/api/lab/indexes/docs/tags/tags")).json.values;
      assert.deepEqual(shown, expected);
      assert.deepEqual(shown, ["api", "design", "faq", "guide", "howto", "news", "ops", "release"]);
      assert.equal(await page.locator("#lab-tags-count").innerText(), "8 values");
    });

    await step("lab manages aliases", async () => {
      const mark = problems.length;
      await labPick("t1");
      await page.fill("#lab-alias-name", "live");
      await page.locator("#lab-alias-add").click();
      await page.waitForSelector('#lab-alias-list [data-alias="live"]');
      assert.match(await page.locator('[data-alias="live"]').innerText(), /live\s*→\s*t1\s*this index/);
      assert.match(await page.locator("#lab-alias-note").innerText(), /only the aliases this page added/);
      // Adding it again shows the server's text and keeps one row.
      await page.fill("#lab-alias-name", "live");
      await page.locator("#lab-alias-add").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /AlreadyExists/);
      assert.equal(await page.locator("#lab-alias-list [data-alias]").count(), 1);
      // The browser logs the refused request itself; that one is expected here.
      assert.deepEqual(problems.splice(mark).filter((p) => !/Failed to load resource/.test(p)), []);
      // Move it to t2, then delete it.
      await labPick("t2");
      await page.locator('[data-alias="live"] [data-act="move"]').click();
      await page.waitForFunction(() => /this index/.test(document.querySelector('[data-alias="live"]')?.innerText || ""));
      assert.match(await page.locator('[data-alias="live"]').innerText(), /→\s*t2/);
      assert.equal(await box.isVisible(), false);
      await page.locator('[data-alias="live"] [data-act="delete"]').click();
      await page.waitForFunction(() => !document.querySelector('[data-alias="live"]'));
      assert.equal((await labApi("POST", "/api/lab/aliases/live", { index: "t1" })).status, 200, "the alias is gone on the server");
      assert.equal((await labApi("DELETE", "/api/lab/aliases/live")).status, 200);
    });

    await step("lab drops an index with and without documents", async () => {
      const make = async (name, prefix) => {
        assert.equal((await labApi("POST", "/api/lab/indexes", { name, prefixes: [prefix], fields: [{ name: "title", type: "text" }] })).status, 201);
        await writeFixed(url, { prefix, count: 3 });
      };
      const drop = async (name, tick) => {
        await page.locator("#dataset-refresh").click();
        await labPick(name);
        await page.locator("#lab-drop").click();
        await page.waitForSelector("#confirm[open]");
        assert.equal(await page.locator("#confirm-option").isVisible(), true);
        if (tick) await page.locator("#confirm-check").check();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction((n) => !document.querySelector(`#lab-index-list [data-index="${n}"]`), name);
      };
      await make("keep", "keep:");
      await drop("keep", false);
      assert.equal((await offered(page)).includes("keep"), false);
      await make("gone", "gone:");
      await drop("gone", true);
      assert.equal((await offered(page)).includes("gone"), false);
      // Make both again: the documents of the one dropped without the box are still stored.
      const defs = ["keep", "gone"];
      for (const name of defs) await labApi("POST", "/api/lab/indexes", { name, prefixes: [`${name}:`], fields: [{ name: "title", type: "text" }] });
      assert.equal((await labApi("GET", "/api/lab/indexes/keep")).json.num_docs, 3);
      assert.equal((await labApi("GET", "/api/lab/indexes/gone")).json.num_docs, 0);
      for (const name of defs) await labApi("DELETE", `/api/lab/indexes/${name}?delete_documents=true`);
      // t1 (without documents) is dropped too, and the picker moves on.
      await page.locator("#dataset-refresh").click();
      await drop("t1", false);
      assert.equal((await offered(page)).includes("t1"), false);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      assert.ok(await page.locator("#index-pick").inputValue(), "an index is chosen");
      assert.equal(await page.evaluate(() => document.activeElement.id), "dataset-pick");
    });

    // ---- Search lab (search section) ----
    // The index docs and its 200 documents were made by the steps above.
    const labSearchOpen = async () => {
      await page.locator("#tab-search").click();
      await pickIndex(page, "docs");
      await page.waitForFunction(() => document.querySelector("#lab-search-returns-list [data-return]"));
    };
    const labSearchRun = async (query, options) => {
      await page.fill("#lab-search-query", query);
      await page.fill("#lab-search-limit", (options && options.limit) || "");
      await page.fill("#lab-search-offset", (options && options.offset) || "");
      const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
      await page.locator("#lab-search-go").click();
      await answered;
      await page.waitForFunction(() => document.querySelector("#lab-search-go").textContent === "Search");
    };
    const labColumn = (name) => page.evaluate((field) => {
      const heads = [...document.querySelectorAll("#lab-search-table thead th")].map((th) => th.dataset.field || th.textContent.trim().toLowerCase());
      const at = heads.indexOf(field);
      return [...document.querySelectorAll("#lab-search-table tbody tr[data-key]")].map((tr) => tr.children[at].textContent.trim());
    }, name);

    await step("lab search runs a query and pages", async () => {
      await labSearchOpen();
      await labSearchRun("search", { limit: "5" });
      await page.waitForSelector("#lab-search-table");
      const total = Number((await page.locator("#lab-search-total").innerText()).replace(/[^0-9]/g, ""));
      assert.ok(total > 10, `total ${total}`);
      assert.equal(await page.locator("#lab-search-table tbody tr[data-key]").count(), 5);
      assert.equal(await page.locator("#lab-search-prev").isDisabled(), true);
      assert.equal(await page.locator("#lab-search-showing").innerText(), "showing 1–5");
      assert.equal(await page.locator("#lab-search-page-text").innerText(), `Rows 1–5 of ${total}`);
      const first = await page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((r) => r.dataset.key));
      const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
      await page.locator("#lab-search-next").click();
      await answered;
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 6–10");
      const positions = await page.locator("#lab-search-table tbody td.sl-pos").allInnerTexts();
      assert.deepEqual(positions, ["6", "7", "8", "9", "10"]);
      const second = await page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((r) => r.dataset.key));
      assert.equal(second.filter((key) => first.includes(key)).length, 0, "the second page repeats the first");
      assert.equal(await page.locator("#lab-search-total").innerText(), `${total} matches`);
      // The total is the number of documents the query finds, all pages together.
      const all = await page.evaluate(async () => {
        const r = await fetch("/api/lab/search", { method: "POST", headers: { "x-playground": "1", "content-type": "application/json" }, body: JSON.stringify({ index: "docs", query: "search", limit: 1000 }) });
        return (await r.json()).documents.length;
      });
      assert.equal(all, total);
      await page.locator("#lab-search-prev").click();
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 1–5");
      assert.equal(await page.locator("#lab-section-search .sl-error").isVisible(), false);
    });

    await step("lab search scores and keys only", async () => {
      await labSearchOpen();
      await labSearchRun("search", { limit: "5" });
      assert.equal(await page.locator("#lab-search-table thead th", { hasText: "Score" }).count(), 0);
      assert.ok((await page.locator("#lab-search-table thead th").count()) >= 7, "key, position and the five fields");
      await page.locator("#lab-search-scores").check();
      await labSearchRun("search", { limit: "5" });
      const scores = (await labColumn("score")).map(Number);
      assert.equal(scores.length, 5);
      assert.ok(scores.every((s) => s > 0), scores.join());
      assert.deepEqual([...scores].sort((a, b) => b - a), scores, "best first");
      await page.locator("#lab-search-scores").uncheck();
      await page.locator("#lab-search-keys-only").check();
      await labSearchRun("search", { limit: "5" });
      assert.deepEqual(await page.locator("#lab-search-table thead th").evaluateAll((ths) => ths.map((th) => th.textContent)), ["#", "Key"]);
      assert.equal(await page.locator("#lab-search-table tbody tr[data-key]").count(), 5);
      assert.equal(await page.locator("#lab-search-returns").evaluate((n) => n.disabled), true);
      assert.equal(await page.locator("#lab-search-returns-list input").first().isDisabled(), true);
      await page.locator("#lab-search-keys-only").uncheck();
    });

    await step("lab search highlights matched words", async () => {
      await labSearchOpen();
      await page.locator("#lab-search-hl").check();
      await labSearchRun("search", { limit: "10" });
      await page.waitForSelector("#lab-search-table");
      const sent = JSON.parse(await page.locator("#lab-search-json").textContent());
      assert.deepEqual(sent.highlight, { open: "\ue000", close: "\ue001", fields: ["title", "description"] });
      const marked = await page.locator("#lab-search-table td[data-field=title] mark").allInnerTexts();
      assert.ok(marked.length >= 5, `only ${marked.length} marked words`);
      assert.ok(marked.every((word) => /^search/i.test(word)), marked.join());
      // The other words are outside the marks, and no marker character is left in the text.
      const unmarked = await page.locator("#lab-search-table td[data-field=title]").evaluateAll((cells) => cells.map((cell) => {
        const copy = cell.cloneNode(true);
        copy.querySelectorAll("mark").forEach((mark) => mark.remove());
        return copy.textContent;
      }));
      assert.ok(unmarked.every((text) => !/search/i.test(text)), unmarked.join("|"));
      assert.equal(await page.locator("#lab-search-table").evaluate((t) => /[\ue000\ue001]/.test(t.textContent)), false);
      await page.locator("#lab-search-hl").uncheck();
      await labSearchRun("search", { limit: "10" });
      assert.equal(await page.locator("#lab-search-table mark").count(), 0);
    });

    await step("lab search never renders document text as HTML", async () => {
      await labSearchOpen();
      await page.locator("#lab-search-hl").check();
      await labSearchRun("escaping", { limit: "10" });
      await page.waitForSelector("#lab-search-table");
      const row = page.locator('#lab-search-table tr[data-key="doc:1"]');
      assert.match(await row.locator("td[data-field=description]").textContent(), /<b>bold<\/b> & <script>x<\/script>/);
      assert.equal(await page.locator("#lab-search-table b, #lab-search-table script").count(), 0);
      assert.ok((await row.locator("mark").count()) >= 1, "the matched word is marked");
      await page.locator("#lab-search-hl").uncheck();
      await labSearchRun("escaping", { limit: "10" });
      assert.equal(await page.locator("#lab-search-table b, #lab-search-table script").count(), 0);
      assert.match(await page.locator('#lab-search-table tr[data-key="doc:1"] td[data-field=description]').textContent(), /<script>x<\/script>/);
    });

    await step("lab search summaries are shorter", async () => {
      await labSearchOpen();
      await page.locator("#lab-search-hl").uncheck();
      await labSearchRun("search", { limit: "5" });
      const byKey = () => page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((trs) => Object.fromEntries(trs.map((tr) => [tr.dataset.key, tr.querySelector("td[data-field=description]").textContent])));
      const full = await byKey();
      await page.locator("#lab-search-sm").check();
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = true; }));
      await page.fill("#lab-search-sm-frags", "1");
      await page.fill("#lab-search-sm-len", "5");
      await labSearchRun("search", { limit: "5" });
      const sent = JSON.parse(await page.locator("#lab-search-json").textContent());
      assert.deepEqual(sent.summarize, { fields: ["title", "description"], frags: 1, len: 5 });
      const short = await byKey();
      assert.deepEqual(Object.keys(short).sort(), Object.keys(full).sort());
      assert.equal(Object.keys(full).length, 5);
      assert.ok(Object.keys(full).every((key) => short[key].length < full[key].length), `${JSON.stringify(short)} / ${JSON.stringify(full)}`);
      await page.fill("#lab-search-sm-frags", "");
      await page.fill("#lab-search-sm-len", "");
      await page.locator("#lab-search-sm").uncheck();
      await page.locator("#lab-section-search details.sl-adv").evaluateAll((all) => all.forEach((d) => { d.open = false; }));
    });

    await step("lab search explains scores", async () => {
      await labSearchOpen();
      await page.locator("#lab-search-explain").check();
      await labSearchRun("search", { limit: "3" });
      await page.waitForSelector("#lab-search-table");
      const sent = JSON.parse(await page.locator("#lab-search-json").textContent());
      assert.equal(sent.explain_score, true);
      const buttons = page.locator("#lab-search-table .sl-score .sl-more");
      assert.equal(await buttons.count(), 3);
      const why = page.locator(".sl-why-row").first();
      assert.equal(await why.isVisible(), false);
      await buttons.first().click();
      assert.equal(await why.isVisible(), true);
      assert.equal(await buttons.first().getAttribute("aria-expanded"), "true");
      // The tree is shown whole: the root line is not empty, and its child lines are open under it.
      const root = why.locator(".sl-tree > li > .sl-why-text");
      assert.ok((await root.innerText()).trim().length > 0, "the root explanation is empty");
      const child = why.locator(".sl-tree > li > ul > li > .sl-why-text").first();
      assert.equal(await child.isVisible(), true);
      assert.ok((await child.innerText()).trim().length > 0, "the child explanation is empty");
      await buttons.first().click();
      assert.equal(await why.isVisible(), false);
      await page.locator("#lab-search-explain").uncheck();
    });

    await step("lab search cheat sheet", async () => {
      await labSearchOpen();
      const examples = await page.locator(".sl-cheat").evaluateAll((chips) => chips.map((c) => c.dataset.example));
      assert.ok(examples.length >= 9, examples.join());
      for (const example of examples) {
        const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
        await page.locator(`.sl-cheat[data-example="${example.replace(/"/g, '\\"')}"]`).click();
        const body = (await answered).request().postDataJSON();
        assert.equal(body.query, example);
        await page.waitForSelector("#lab-search-table");
        assert.equal(await page.locator("#lab-search-query").inputValue(), example);
        assert.ok((await page.locator("#lab-search-table tbody tr[data-key]").count()) >= 1, `${example} found nothing`);
        assert.equal(await page.locator("#lab-section-search .sl-error").isVisible(), false, example);
      }
    });

    await step("lab search numeric range, tag and sort", async () => {
      await labSearchOpen();
      await page.locator("#lab-search-sort").selectOption("price");
      await page.locator("#lab-search-order").selectOption("desc");
      await labSearchRun("@price:[10 50] @tags:{guide}", { limit: "20" });
      await page.waitForSelector("#lab-search-table");
      const prices = (await labColumn("price")).map(Number);
      assert.ok(prices.length >= 3, `only ${prices.length} rows`);
      assert.ok(prices.every((p) => p >= 10 && p <= 50), prices.join());
      assert.deepEqual([...prices].sort((a, b) => b - a), prices, "price, highest first");
      assert.ok((await labColumn("tags")).every((t) => t.split(",").includes("guide")));
      await page.locator("#lab-search-order").selectOption("asc");
      await labSearchRun("@price:[10 50]", { limit: "20" });
      const rising = (await labColumn("price")).map(Number);
      assert.deepEqual([...rising].sort((a, b) => a - b), rising, "price, lowest first");
      await page.locator("#lab-search-sort").selectOption("");
    });

    await step("lab search shows the server error and recovers", async () => {
      const mark = problems.length;
      await labSearchOpen();
      await page.fill("#lab-search-limit", "7");
      await page.locator("#lab-search-scores").check();
      await page.fill("#lab-search-query", "@title:(");
      const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
      await page.locator("#lab-search-go").click();
      assert.equal((await answered).status(), 400);
      const box = page.locator("#lab-section-search .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /^InvalidArgument: /);
      assert.equal(await page.locator('#lab-search-results [data-state="failed"]').count(), 1);
      // The options are kept, and the browser's own line about the refused request is the only log.
      assert.equal(await page.locator("#lab-search-limit").inputValue(), "7");
      assert.equal(await page.locator("#lab-search-scores").isChecked(), true);
      assert.equal(await page.locator("#lab-search-query").inputValue(), "@title:(");
      assert.deepEqual(problems.splice(mark).filter((p) => !/Failed to load resource/.test(p)), []);
      await labSearchRun("search", { limit: "7" });
      await page.waitForSelector("#lab-search-table");
      assert.equal(await box.isVisible(), false);
      assert.equal(await page.locator("#lab-search-table tbody tr[data-key]").count(), 7);
      await page.locator("#lab-search-scores").uncheck();
      await page.fill("#lab-search-limit", "");
      await shot("12-lab-search");
    });

    // ---- Search lab (aggregate section) ----
    // Like the search steps, these use the index docs and the 200 documents made above.
    const labAggOpen = async () => {
      await page.locator("#tab-aggregate").click();
      await pickIndex(page, "docs");
      await page.waitForFunction(() => labAgg.fields && labAgg.fields.some((field) => field.name === "tags"));
    };
    const labAggFill = async (id) => {
      await page.locator(`[data-agg-example="${id}"]`).click();
      if (await page.locator("#confirm").evaluate((d) => d.open)) await page.locator("#confirm-ok").click();
      await page.waitForFunction((want) => document.querySelector("#lab-agg-about strong")?.textContent.startsWith(want), await page.locator(`[data-agg-example="${id}"]`).innerText());
    };
    const labAggGo = async () => {
      await page.locator("#lab-agg-go").click();
      await page.waitForFunction(() => document.querySelector("#lab-agg-go").textContent === "Run pipeline");
    };
    const labAggJson = async () => JSON.parse(await page.locator("#lab-agg-json").textContent());
    const labAggCard = (at) => page.locator("#lab-agg-steps > li").nth(at);
    const labAggKinds = async () => (await labAggJson()).steps.map((s) => Object.keys(s)[0]);
    const labAggCount = async (at) => Number((await labAggCard(at).locator("[data-rows] > summary .tag").textContent()).replace(/[^0-9]/g, ""));

    await step("lab aggregate runs the example pipeline", async () => {
      await labAggOpen();
      await labAggFill("tag-price");
      // The page says that only documents with a single tag are counted.
      assert.match(await page.locator("#lab-agg-about").innerText(), /exactly one tag/);
      await labAggGo();
      const last = labAggCard(3);
      assert.equal(await last.locator("[data-rows]").evaluate((d) => d.open), true, "the last step is open");
      assert.deepEqual(await last.locator("thead th").evaluateAll((ths) => ths.map((th) => th.textContent)), ["#", "tags", "documents", "avg_price"]);
      const rows = await last.locator("tbody tr").evaluateAll((trs) => trs.map((tr) => [...tr.children].slice(1).map((td) => td.textContent)));
      // The same numbers, worked out here from the documents.
      const docs = await labApi("POST", "/api/lab/search", { index: "docs", query: "*", limit: 1000 });
      const prices = new Map();
      for (const doc of docs.json.documents) {
        const fields = Object.fromEntries(doc.fields.map((f) => [f.name, f.value]));
        if (fields.tags.includes(",")) continue;
        prices.set(fields.tags, [...(prices.get(fields.tags) || []), Number(fields.price)]);
      }
      assert.equal(prices.size, 8, "every sample tag is somewhere the only tag");
      assert.deepEqual(rows.map((r) => r[0]).sort(), [...prices.keys()].sort(), "one row per tag");
      for (const [tag, count, average] of rows) {
        const own = prices.get(tag);
        assert.equal(Number(count), own.length, tag);
        assert.ok(Math.abs(Number(average) - own.reduce((a, b) => a + b, 0) / own.length) < 1e-6, `${tag}: ${average}`);
      }
      const counts = rows.map((r) => Number(r[1]));
      assert.deepEqual([...counts].sort((a, b) => b - a), counts, "most documents first");
      await shot("13-lab-aggregate");
    });

    await step("lab aggregate edits the pipeline", async () => {
      await labAggOpen();
      await labAggFill("tag-price");
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "sort_by"]);
      await page.locator('[data-add-step="limit"]').click();
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "sort_by", "limit"]);
      await labAggCard(4).locator('[data-f="count"]').fill("3");
      await page.locator('[data-add-step="apply"]').click();
      await labAggCard(5).locator('[data-f="expression"]').fill("@documents * 2");
      await labAggCard(5).locator('[data-f="alias"]').fill("twice");
      const steps = (await labAggJson()).steps;
      assert.deepEqual(steps.slice(4), [{ limit: { count: 3 } }, { apply: { expression: "@documents * 2", alias: "twice" } }]);
      assert.deepEqual(steps[2], { group_by: { fields: ["tags"], reducers: [
        { function: "COUNT", args: [], alias: "documents" }, { function: "AVG", args: ["@price"], alias: "avg_price" }] } });
      // Moving keeps what was typed, and the keyboard focus on the step that moved.
      const focused = () => page.evaluate(() => ({ kind: document.activeElement.closest("li")?.dataset.kind, up: "stepUp" in document.activeElement.dataset }));
      await labAggCard(5).locator("[data-step-up]").focus();
      await page.keyboard.press("Enter");
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "sort_by", "apply", "limit"]);
      assert.deepEqual(await focused(), { kind: "apply", up: true });
      await page.keyboard.press("Enter");
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "apply", "sort_by", "limit"]);
      assert.deepEqual(await focused(), { kind: "apply", up: true });
      assert.deepEqual((await labAggJson()).steps[3], { apply: { expression: "@documents * 2", alias: "twice" } });
      await labAggCard(0).locator("[data-step-down]").click();
      assert.deepEqual(await labAggKinds(), ["filter", "load", "group_by", "apply", "sort_by", "limit"]);
      await labAggCard(1).locator("[data-step-up]").click();
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "apply", "sort_by", "limit"]);
      // At the top the button that was pressed is off: its twin has the focus.
      assert.deepEqual(await focused(), { kind: "load", up: false });
      // Without the limit step the sort step says that it keeps 10 rows.
      assert.match(await labAggCard(4).locator("[data-sort-note]").innerText(), /limit in step 6/);
      await labAggCard(5).locator("[data-step-remove]").click();
      assert.match(await labAggCard(4).locator("[data-sort-note]").innerText(), /only the first 10 rows/);
      await labAggCard(3).locator("[data-step-remove]").click();
      assert.deepEqual(await labAggKinds(), ["load", "filter", "group_by", "sort_by"]);
      assert.deepEqual(await page.evaluate(() => [document.activeElement.closest("li")?.dataset.kind, "stepRemove" in document.activeElement.dataset]), ["sort_by", true]);
      // The request that is sent is the one shown.
      const sent = page.waitForRequest((r) => r.url().endsWith("/api/lab/aggregate"));
      await labAggGo();
      assert.deepEqual((await sent).postDataJSON(), await labAggJson());
    });

    await step("lab aggregate shows rows after each step", async () => {
      await labAggOpen();
      await labAggFill("tag-price");
      await labAggGo();
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 4);
      assert.deepEqual(await page.locator("#lab-agg-steps [data-rows]").evaluateAll((all) => all.map((d) => d.open)), [false, false, false, true]);
      const [load, filter, group, sort] = [await labAggCount(0), await labAggCount(1), await labAggCount(2), await labAggCount(3)];
      assert.equal(load, 200);
      assert.ok(filter < load && group < filter, [load, filter, group].join());
      assert.equal(group, 8);
      assert.equal(sort, 8);
      // Each card has a table of its own: the first rows, and the rest on request.
      await labAggCard(0).locator("[data-rows] > summary").click();
      assert.deepEqual(await labAggCard(0).locator("thead th").evaluateAll((ths) => ths.map((th) => th.textContent)), ["#", "tags", "price"]);
      assert.equal(await labAggCard(0).locator("tbody tr").count(), 10);
      assert.equal(await labAggCard(0).locator("[data-rows-note]").innerText(), "190 more not shown");
      await labAggCard(0).locator("[data-rows-more]").click();
      assert.equal(await labAggCard(0).locator("tbody tr").count(), 60);
      assert.equal(await labAggCard(2).locator("tbody tr").count(), 8);
      // The server's own count is not the number of rows of a load step, and the page says so.
      assert.match(await labAggCard(0).locator("[data-rows-total]").innerText(), /not the number of rows/);
    });

    await step("lab aggregate shows the server error on the failing step", async () => {
      const mark = problems.length;
      await labAggOpen();
      await labAggFill("stars");
      await labAggCard(1).locator('[data-f="expression"]').fill("@rating *");
      await labAggGo();
      assert.match(await labAggCard(1).locator("[data-step-error]").innerText(), /^InvalidArgument: /);
      assert.equal(await page.locator("#lab-agg-steps [data-step-error]:visible").count(), 1, "only the failing step has an error");
      assert.equal(await labAggCount(0), 200);
      assert.equal(await labAggCard(0).locator("tbody tr").first().isVisible(), true, "the rows before the failing step are shown");
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 1);
      assert.match(await labAggCard(2).innerText(), /Not run: step 2 failed/);
      // A step that fails later than the middle, with a good apply step before it.
      await labAggCard(1).locator('[data-f="expression"]').fill("floor(@rating)");
      await labAggCard(3).locator('[data-f="field"]').fill("nope");
      await labAggGo();
      assert.match(await labAggCard(3).locator("[data-step-error]").innerText(), /nope/);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 3);
      // A wrong query is not the fault of step 1.
      await page.fill("#lab-agg-query", "@title:(");
      await labAggGo();
      assert.match(await page.locator("#lab-section-aggregate .sl-error").innerText(), /^InvalidArgument: /);
      assert.equal(await page.locator("#lab-agg-steps [data-step-error]:visible").count(), 0);
      // Fixed, it runs again and every error is gone.
      await page.fill("#lab-agg-query", "*");
      await labAggCard(3).locator('[data-f="field"]').fill("whole_rating");
      await labAggGo();
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 4);
      assert.equal(await page.locator("#lab-section-aggregate .sl-error").isVisible(), false);
      assert.deepEqual(problems.splice(mark).filter((p) => !/Failed to load resource/.test(p)), []);
    });

    // ---- Search lab (cursor mode of the aggregate section) ----
    // The example pipeline has 8 rows: 5 in the first batch, 3 in the last.
    const labCurOpen = async () => {
      await labAggOpen();
      await labAggFill("tag-price");
      await page.locator("#lab-agg-mode-cursor").check();
      assert.equal(await page.locator("#lab-agg-go").innerText(), "Open cursor");
      const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/cursors"));
      await page.locator("#lab-agg-go").click();
      const { id } = await (await answered).json();
      await page.waitForFunction((want) => document.querySelector('[data-cursor="showId"]')?.textContent === want, id);
      return id;
    };
    const labCurState = (state) => page.waitForSelector(`#lab-cur-panel[data-state="${state}"][aria-busy="false"]`);
    const labCurCells = () => page.locator("#lab-cur-table tr[data-row]").evaluateAll((trs) => trs.map((tr) => [...tr.children].map((td) => td.textContent)));

    await step("lab cursor reads batches to the end", async () => {
      const sent = page.waitForRequest((r) => r.url().endsWith("/api/lab/cursors"));
      const id = await labCurOpen();
      const body = (await sent).postDataJSON();
      assert.deepEqual([body.count, body.max_idle_ms, "trace" in body, "row_limit" in body], [5, 300000, false, false]);
      assert.deepEqual(body, await labAggJson(), "the request that is sent is the one shown");
      assert.match(id, /^[1-9][0-9]*$/);
      await labCurState("open");
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Open/);
      assert.equal(await page.locator('[data-cursor="showIndex"]').innerText(), "docs");
      assert.equal(await page.locator('[data-cursor="showTotal"]').innerText(), "8");
      const first = await labCurCells();
      assert.equal(first.length, 5);
      // The steps have no rows in this mode.
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      await page.locator("#lab-cur-read").click();
      await labCurState("finished");
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Finished.*last batch.*gone/);
      const all = await labCurCells();
      assert.deepEqual(all.slice(0, 5), first, "the rows read before stay");
      assert.deepEqual(all.map((row) => row[0]), ["1", "2", "3", "4", "5", "6", "7", "8"]);
      assert.deepEqual(await page.locator("#lab-cur-table .sl-cur-batch").allInnerTexts(), ["Batch 1: 5 rows", "Batch 2: 3 rows"]);
      assert.equal(await page.locator('[data-cursor="showRows"]').innerText(), "8");
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      assert.equal(await page.locator("#lab-cur-delete").isDisabled(), true);
      assert.equal(await page.evaluate(() => document.activeElement.id), "lab-cur-panel", "the focus leaves the button that went off");
      // The same rows as the pipeline gives in one piece.
      const whole = await labApi("POST", "/api/lab/aggregate", { index: "docs", query: "*", steps: body.steps });
      const tags = (rows) => rows.map((row) => row[1]).sort();
      assert.deepEqual(tags(all), whole.json.rows.map((row) => row.find((cell) => cell.name === "tags").value).sort());
      // More rows than there are in one batch: finished at once, without a cursor.
      await page.fill("#lab-cur-count", "100");
      await page.locator("#lab-agg-go").click();
      await page.waitForFunction(() => document.querySelector('[data-cursor="showId"]').textContent === "none");
      await labCurState("finished");
      assert.equal((await labCurCells()).length, 8);
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      await page.fill("#lab-cur-count", "5");
      await shot("14-lab-cursor");
    });

    await step("lab cursor can be deleted and shows a stale one", async () => {
      const mark = problems.length;
      const id = await labCurOpen();
      await page.locator("#lab-cur-delete").click();
      await labCurState("deleted");
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Deleted/);
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      assert.equal(await page.locator("#lab-cur-delete").isDisabled(), true);
      assert.equal((await labCurCells()).length, 5, "the rows that were read stay");
      assert.equal((await labApi("POST", "/api/lab/cursors/read", { index: "docs", id })).status, 404, "it is gone on the server");
      // Deleted behind the page's back, as another tab would.
      const stale = await labCurOpen();
      assert.notEqual(stale, id);
      assert.equal((await labApi("DELETE", `/api/lab/cursors/docs/${stale}`)).status, 200);
      await page.locator("#lab-cur-read").click();
      await labCurState("gone");
      assert.match(await page.locator("#lab-cur-state").innerText(), /^Gone/);
      assert.match(await page.locator("#lab-cur-error").innerText(), /^NotFound: Cursor not found/);
      assert.equal(await page.locator("#lab-cur-read").isDisabled(), true);
      assert.equal((await labCurCells()).length, 5);
      // Another cursor in its place deletes the open one.
      const third = await labCurOpen();
      assert.notEqual(await labCurOpen(), third);
      await page.waitForFunction((want) => document.querySelector("#lab-agg-said").textContent.includes(want), `Deleted cursor ${third} on docs`);
      assert.equal((await labApi("POST", "/api/lab/cursors/read", { index: "docs", id: third })).status, 404);
      // The cursor keeps its own index when another one is chosen.
      await page.evaluate(async () => { await picked.reading; datasetSet("elsewhere"); });
      assert.match(await page.locator("#lab-cur-note").innerText(), /now elsewhere.*belongs to docs/);
      await page.locator("#lab-cur-read").click();
      await labCurState("finished");
      assert.equal((await labCurCells()).length, 8);
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => labAgg.fields && lab.index !== "elsewhere" && !document.querySelector('#index-pick option[value="elsewhere"]'));
      assert.deepEqual(problems.splice(mark).filter((p) => !/Failed to load resource/.test(p)), []);
    });

    await step("lab cursor mode switches back", async () => {
      const id = await labCurOpen();
      await page.locator("#lab-agg-mode-all").check();
      assert.equal(await page.locator("#lab-cur-panel").count(), 0);
      assert.equal(await page.locator("#lab-cur-options").isVisible(), false);
      await page.waitForFunction((want) => document.querySelector("#lab-agg-said").textContent === want, `Deleted cursor ${id} on docs.`);
      assert.equal(await page.locator("#lab-agg-go").innerText(), "Run pipeline");
      const sent = page.waitForRequest((r) => r.url().endsWith("/api/lab/aggregate"));
      await labAggGo();
      assert.equal((await sent).postDataJSON().trace, true);
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 4);
      assert.equal(await labAggCount(3), 8);
      // Back in cursor mode the rows on the cards are gone: they are not the cursor's.
      await page.locator("#lab-agg-mode-cursor").check();
      assert.equal(await page.locator("#lab-agg-steps [data-rows]").count(), 0);
      await page.locator("#lab-agg-mode-all").check();
    });

    await page.locator("#tab-cluster").click();
    await page.waitForSelector(".partition .pod");
    await shot("7-cluster-final");

    await labWalkthrough(browser, problems);
  } finally {
    await browser.close();
    child.kill();
  }
  // Failed fetches the test provoked on purpose are not expected: the happy path is silent.
  assert.deepEqual(problems, [], `browser problems:\n${problems.join("\n")}`);
  console.log(`\nall ${steps} steps passed; screenshots in ${SHOTS}`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
