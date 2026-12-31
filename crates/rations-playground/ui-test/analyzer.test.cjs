// Browser test of analyzers, languages and the search for words in fields: the Analyzer page, the pickers of the form
// "New dataset" and of the card "Add fields", and the part "Words in fields" of the Search page. Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_LOCAL_BIN (path of the local example binary), SHOTS (directory for the screenshots).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { fillDataset, pickIndex } = require("./picker.cjs");

const BIN = process.env.PLAYGROUND_LOCAL_BIN;
const SHOTS = process.env.SHOTS || path.join(process.cwd(), "shots");

function startServer() {
  return new Promise((resolve, reject) => {
    // Without the dictionaries of Japanese and Korean, as `make playground-local` starts.
    const { RATIONS_DICTIONARY_DIR: _, ...env } = process.env;
    const child = spawn(BIN, ["127.0.0.1:0"], { env, stdio: ["ignore", "pipe", "inherit"] });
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
  page.on("console", (m) => { if (m.type() === "error" && !/status of 400/.test(m.text())) problems.push(m.text()); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));

  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `analyzer-${name}.png`), fullPage: true });
  const open = async (name) => {
    await page.locator(`#tab-${name}`).click();
    await page.locator(`#panel-${name}`).waitFor({ state: "visible" });
  };
  const errorOf = (section) => page.locator(`[data-lab-error="${section}"]`);
  /** Presses "Show terms" and gives `[position, term, made of, bytes]` of each term. */
  const terms = async () => {
    await page.locator("#an-go").click();
    await page.locator("#an-terms").waitFor();
    return page.locator("#an-terms tbody tr").evaluateAll((rows) => rows.map((row) => [...row.cells].map((cell) => cell.textContent)));
  };
  const field = (list, number) => page.locator(`#${list} [data-row="${number}"]`);
  const language = async (row, at, code, analyzer) => {
    await row.locator("[data-add-language]").click();
    await row.locator('[data-lang="code"]').nth(at).fill(code);
    await row.locator('[data-lang="analyzer"]').nth(at).selectOption({ label: analyzer });
  };
  const write = async (key, fields) => {
    const response = await fetch(`${url}/api/lab/documents/${key}`, { method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ fields }) });
    assert.ok(response.ok, await response.text());
  };
  /** Presses Search; gives the request and the keys of the answer. */
  const search = async (button = "#lab-search-go") => {
    const answered = page.waitForResponse((r) => r.url().endsWith("/api/lab/search"));
    await page.locator(button).click();
    const response = await answered;
    await response.finished();
    await page.waitForFunction(() => !labSearch.busy);
    const keys = await page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((row) => row.dataset.key).sort());
    return { sent: response.request().postDataJSON(), keys };
  };
  const fits = async (what) => {
    for (const width of [900, 390]) {
      await page.setViewportSize({ width, height: 900 });
      const wide = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
      assert.ok(wide <= 0, `${what} at ${width} px scrolls sideways by ${wide} px`);
      await shot(`${what}-${width}`);
    }
    await page.setViewportSize({ width: 1440, height: 1000 });
  };

  try {
    await page.goto(url);
    await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");

    await step("the terms of a text show without any dataset", async () => {
      await open("analyzer");
      assert.equal(await page.locator("#an-pick").evaluate((node) => node.value), "builtin:english");
      await page.fill("#an-text", "Running shoes");
      assert.deepEqual(await terms(), [
        ["0", "running", "Running", "0–7"], ["0", "+run", "Running", "0–7"], ["1", "shoes", "shoes", "8–13"], ["1", "+shoe", "shoes", "8–13"]]);
      await shot("page");
      await page.locator("#an-pick").selectOption("builtin:standard");
      assert.equal(await page.locator("#an-terms").count(), 0, "terms of another analyzer do not stay");
      // The places are bytes: the word after a letter of two bytes is still cut right.
      await page.fill("#an-text", "é shoes");
      assert.deepEqual((await terms()).map((row) => row.slice(1)), [["é", "é", "0–2"], ["shoes", "shoes", "3–8"]]);
      // Other languages: the lower case of Turkish, and Chinese words, the short ones with the place of the long one.
      await page.locator("#an-pick").selectOption("builtin:turkish");
      await page.fill("#an-text", "ISPARTA'da");
      assert.deepEqual((await terms())[0], ["0", "ısparta", "ISPARTA", "0–7"]);
      await page.locator("#an-pick").selectOption("builtin:chinese");
      await page.fill("#an-text", "北京的图书馆");
      assert.deepEqual(await terms(), [
        ["0", "北京", "北京", "0–6"], ["1", "图书", "图书", "9–15"], ["1", "书馆", "书馆", "12–18"], ["1", "图书馆", "图书馆", "9–18"]]);
      // Spanish leaves out its stopwords, and both forms have one stem.
      await page.locator("#an-pick").selectOption("builtin:spanish");
      await page.fill("#an-text", "¿Los zapatos? Un zapato");
      assert.deepEqual(await terms(), [
        ["0", "zapatos", "zapatos", "6–13"], ["0", "+zapat", "zapatos", "6–13"], ["1", "zapato", "zapato", "18–24"], ["1", "+zapat", "zapato", "18–24"]]);
      await shot("spanish");
      await page.fill("#an-text", "");
      await page.locator("#an-go").click();
      await page.locator("#an-result .sl-empty").waitFor();
    });

    await step("Japanese and Korean without a dictionary say what is missing", async () => {
      for (const [name, folder] of [["japanese", "lindera-ipadic"], ["korean", "lindera-ko-dic"]]) {
        await page.locator("#an-pick").selectOption(`builtin:${name}`);
        await page.fill("#an-text", "本");
        await page.locator("#an-go").click();
        await errorOf("analyzer").waitFor({ state: "visible" });
        assert.match(await errorOf("analyzer").innerText(), new RegExp(`^InvalidArgument: [^]*${name}[^]*has no dictionary[^]*${folder}`));
        assert.equal(await page.locator("#an-terms").count(), 0);
        await fits(`no-dictionary-${name}`);
      }
      await page.locator("#an-pick").selectOption("builtin:english");
      assert.equal(await errorOf("analyzer").isVisible(), false);
    });

    await step("sample rows are in the language of the analyzer, and a dataset that needs a dictionary is refused", async () => {
      await open("datasets");
      await fillDataset(page, { start: "", name: "libros", count: 2 });
      await field("lab-fields", 1).locator('[data-f="name"]').fill("title");
      await field("lab-fields", 1).locator('[data-f="type"]').selectOption("text");
      await language(field("lab-fields", 1), 0, "es", "spanish");
      await language(field("lab-fields", 1), 1, "ja", "japanese");
      await page.locator('#ds-new-preview [data-sample-value="title.ja"]').first().waitFor();
      const shown = await page.locator('#ds-new-preview [data-sample-value="title.ja"]').allInnerTexts();
      assert.ok(shown.length === 5 && shown.every((text) => /[\u3041-\u30ff]/.test(text)), shown.join());
      await page.locator("#ds-new-go").click();
      await errorOf("indexes").waitFor({ state: "visible" });
      assert.match(await errorOf("indexes").innerText(), /^InvalidArgument: [^]*japanese[^]*has no dictionary/);
      await shot("no-dictionary-dataset");
      await page.reload();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      await open("analyzer");
    });

    await step("an own definition is tried, and a wrong pattern shows the server's error", async () => {
      await page.locator("#an-pick").selectOption("own");
      await page.fill("#an-text", "AB-cd/ef");
      await page.locator("#an-own-tokenizer").selectOption("regex_split");
      assert.equal(await page.locator("#an-own-min").isVisible(), false);
      await page.fill("#an-own-pattern", "(");
      await page.locator("#an-go").click();
      await errorOf("analyzer").waitFor({ state: "visible" });
      assert.match(await errorOf("analyzer").innerText(), /^InvalidArgument: [^]*pattern/);
      await shot("wrong-pattern");
      await page.fill("#an-own-pattern", "[-/]");
      assert.equal(await errorOf("analyzer").isVisible(), false);
      assert.deepEqual((await terms()).map((row) => row[1]), ["ab", "cd", "ef"]);
      await page.locator("#an-own-tokenizer").selectOption("edge_ngram");
      await page.fill("#an-own-max", "");
      await page.locator("#an-go").click();
      assert.equal(await page.locator("#an-problem").innerText(), "Longest must be a whole number.");
      await page.fill("#an-own-max", "3");
      await page.fill("#an-text", "Shoes");
      await page.locator("#an-own-lowercase").uncheck();
      assert.deepEqual((await terms()).map((row) => row[1]), ["Sh", "Sho"]);
      await fits("page");
    });

    await step("a dataset is made with an own analyzer and languages", async () => {
      await open("datasets");
      await fillDataset(page, { start: "", name: "shop", count: 0 });
      const wanted = [["brand", "tag"], ["color", "tag"], ["price", "numeric"], ["sku", "text"], ["category", "text"], ["description", "text"]];
      for (const [at, [name, type]] of wanted.entries()) {
        if (at) await page.locator("#lab-field-add").click();
        await field("lab-fields", at + 1).locator('[data-f="name"]').fill(name);
        await field("lab-fields", at + 1).locator('[data-f="type"]').selectOption(type);
      }
      await page.locator("#ds-new-analyzers summary").click();
      await page.locator('[data-add-row="analyzer"]').click();
      const own = page.locator("[data-own-analyzer]");
      await own.locator("select").selectOption("regex_split");
      await own.locator('[data-part="pattern"] input').fill("(");
      await page.locator("#ds-new-go").click();
      assert.equal(await page.locator("#ds-new-problem").innerText(), "Give your analyzer a name.");
      const sku = field("lab-fields", 4);
      await sku.locator('[data-f="no_stem"]').check();
      await own.getByLabel("Analyzer name").pressSequentially("code");
      await sku.locator('[data-f="analyzer"]').selectOption({ label: "code" });
      assert.equal(await sku.locator('[data-f="no_stem"]').isVisible(), false);
      // The choice follows the name.
      await own.getByLabel("Analyzer name").fill("codes");
      assert.equal(await sku.locator('[data-f="analyzer"] option:checked').innerText(), "codes");
      for (const number of [5, 6]) {
        await language(field("lab-fields", number), 0, "en", "english");
        await language(field("lab-fields", number), 1, "es", "standard");
      }
      await page.locator("#ds-new-go").click();
      await errorOf("indexes").waitFor({ state: "visible" });
      assert.match(await errorOf("indexes").innerText(), /^InvalidArgument: [^]*codes/);
      await own.locator('[data-part="pattern"] input').fill("[-/]");
      await page.fill("#ds-new-count", "3");
      await page.locator('#ds-new-preview [data-sample-value="description.es"]').first().waitFor();
      await shot("form");
      await fits("form");
      const created = page.waitForRequest((r) => r.url().endsWith("/api/lab/indexes") && r.method() === "POST");
      await page.locator("#ds-new-go").click();
      const languages = [{ code: "en", analyzer: "english" }, { code: "es", analyzer: "standard" }];
      const body = (await created).postDataJSON();
      assert.deepEqual(body.analyzers, [{ name: "codes", definition: { tokenizer: { regex_split: { pattern: "[-/]" } }, filters: ["lowercase"] } }]);
      assert.deepEqual(body.fields.slice(3), [{ name: "sku", type: "text", analyzer: "codes" }, { name: "category", type: "text", languages }, { name: "description", type: "text", languages }]);
      await page.waitForFunction(() => lab.index === "shop" && !datasetsPage.busy && document.querySelector("#lab-def-analyzers"));
      assert.equal(await page.locator("#lab-def-analyzers").innerText(), "codes split at a pattern, [-/], lower case");
      assert.match(await page.locator('#lab-def-fields tr[data-field="description.es"]').innerText(), /language es\s*analyzer standard/);
      assert.equal(await page.locator("[data-own-analyzer]").count(), 0, "the form is empty for the next dataset");
    });

    await step("the Analyzer page offers the analyzers of the index", async () => {
      await open("analyzer");
      await page.locator('#an-pick option[value="index:codes"]').waitFor({ state: "attached" });
      await page.locator("#an-pick").selectOption("index:codes");
      await page.fill("#an-text", "RED-42");
      assert.deepEqual((await terms()).map((row) => row[1]), ["red", "42"]);
    });

    await step("words are searched in fields of one language, with filters", async () => {
      const x = { brand: "x", color: "y", price: "10" };
      await write("shop:en", { ...x, "description.en": "a red shoe", sku: "red-42" });
      await write("shop:es", { ...x, "description.es": "shoes rojos" });
      await write("shop:cat", { ...x, price: "20", "category.en": "shoes" });
      await write("shop:other", { ...x, brand: "z", "description.en": "shoes" });
      await open("search");
      await page.waitForFunction(() => labSearch.def);
      await page.locator("#lab-search-sum-text").click();
      const filter = async (name, value) => {
        await page.locator('[data-add-row="field filter"]').click();
        await page.locator('[data-field-filter="field"]').last().selectOption(name);
        await page.locator('[data-field-filter="value"]').last().fill(value);
      };
      await filter("brand", "x");
      await filter("color", "y");
      await page.fill("#lab-text-words", "shoes");
      assert.deepEqual(await page.locator("#lab-text-fields [data-text-field]").evaluateAll((all) => all.map((node) => node.dataset.textField)), ["sku", "category", "description"]);
      await page.locator('[data-text-field="description"]').check();
      const every = await search();
      assert.deepEqual(every.keys, ["shop:en", "shop:es"]);
      await page.locator("#lab-text-language").selectOption("en");
      assert.deepEqual((await search()).keys, ["shop:en"]);
      await page.locator('[data-text-field="category"]').check();
      const { sent, keys } = await search();
      assert.deepEqual(keys, ["shop:cat", "shop:en"]);
      assert.deepEqual(sent, { index: "shop", query: "*",
        field_filters: [{ tag: { field: "brand", values: ["x"] } }, { tag: { field: "color", values: ["y"] } }],
        text: { words: "shoes", fields: ["description", "category"], language: "en" } });
      assert.equal(await page.locator("#lab-search-sum-text").innerText(), "words, 2 filters");
      await shot("search");
      await fits("search");

      // The built-in analyzer without stems reads the words as they are.
      await page.locator("#lab-text-analyzer").selectOption("builtin:standard");
      const plain = await search();
      assert.deepEqual([plain.sent.text.analyzer, plain.keys], [{ builtin: "standard" }, ["shop:cat"]]);
      await page.locator("#lab-text-analyzer").selectOption("index:codes");
      assert.deepEqual((await search()).sent.text.analyzer, { index: { index: "shop", name: "codes" } });
      await page.locator("#lab-text-analyzer").selectOption("");

      // Should words find nothing more and nothing less, look in the same fields and raise what has them.
      const order = () => page.locator("#lab-search-table tbody tr[data-key]").evaluateAll((rows) => rows.map((row) => row.dataset.key));
      await page.fill("#lab-text-should", "red");
      const raised = await search();
      assert.deepEqual(raised.sent.should, { words: "red", fields: ["description", "category"], language: "en" });
      assert.deepEqual(raised.keys, ["shop:cat", "shop:en"]);
      assert.equal((await order())[0], "shop:en");
      assert.equal(await page.locator("#lab-search-sum-text").innerText(), "words, should words, 2 filters");
      // Other should words order the rows anew, so the next page is the first one of that search.
      await page.fill("#lab-search-limit", "1");
      for (const [paging, button] of [["offset", "next"], ["token", "token-next"]]) {
        await page.locator(`#lab-search-by-${paging}`).check();
        await page.fill("#lab-text-should", "red");
        assert.deepEqual((await search()).keys, ["shop:en"]);
        await page.fill("#lab-text-should", "nowhere");
        const { sent: moved, keys: first } = await search(`#lab-search-${button}`);
        assert.deepEqual([moved.after, moved.offset, moved.should.words], [undefined, undefined, "nowhere"], paging);
        assert.equal(first.length, 1);
        // With the same words it goes on.
        const { sent: second, keys: rest } = await search(`#lab-search-${button}`);
        assert.ok(paging === "token" ? second.after : second.offset === 1, paging);
        assert.deepEqual([...first, ...rest].sort(), ["shop:cat", "shop:en"]);
      }
      await page.locator("#lab-search-by-offset").check();
      await page.fill("#lab-search-offset", "");
      await page.fill("#lab-search-limit", "");
      await page.fill("#lab-text-should", "");
      assert.equal((await search()).sent.should, undefined);

      // A number is a value too, and another word than a number is told before any call.
      await filter("price", "20");
      assert.deepEqual((await search()).keys, ["shop:cat"]);
      await page.locator('[data-field-filter="value"]').last().fill("much");
      await page.locator("#lab-search-go").click();
      assert.match(await page.locator("#lab-search-problem").innerText(), /price is a number field/);
      await page.locator('[aria-label="Remove this field filter"]').last().click();

      // An empty query counts as none, and a field without the language is the server's error.
      await page.fill("#lab-search-query", "");
      assert.deepEqual((await search()).keys, ["shop:cat", "shop:en"]);
      await page.fill("#lab-text-words", "nowhere");
      await search();
      assert.match(await page.locator('[data-state="no-match"]').innerText(), /the words and the filters together/);
      await page.locator('[data-text-field="sku"]').check();
      await search();
      assert.match(await errorOf("search").innerText(), /^InvalidArgument: [^]*sku/);
    });

    await step("a field gets one more language", async () => {
      await open("datasets");
      const row = field("lab-add-fields", 1);
      assert.equal(await row.locator('[data-f="analyzer"] option', { hasText: "codes" }).count(), 1);
      await row.locator('[data-f="name"]').fill("description");
      await language(row, 0, "tr", "standard");
      await page.locator("#lab-add-go").click();
      await page.locator('#lab-def-fields tr.sl-new[data-field="description.tr"]').waitFor();
      await open("search");
      await page.locator('#lab-text-language option[value="tr"]').waitFor({ state: "attached" });
    });

    await step("a chosen analyzer stays while the definition cannot be read", async () => {
      await open("datasets");
      const row = field("lab-add-fields", 1);
      const analyzer = row.locator('[data-f="analyzer"]');
      const chosen = () => analyzer.locator("option:checked").innerText();
      const definition = "**/api/lab/indexes/shop";
      await row.locator('[data-f="name"]').fill("note");
      await analyzer.selectOption({ label: "codes" });
      await page.route(definition, (route) => (route.request().method() === "GET"
        ? route.fulfill({ status: 400, contentType: "application/json", body: '{"error":"no answer"}' }) : route.continue()));
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => labIdx.failed.has("shop") && !labIdx.details.has("shop"));
      await page.locator("#lab-add-go").click();
      assert.match(await page.locator("#lab-add-problem").innerText(), /^Field 1: the analyzers of the index are not known yet/);
      assert.equal(await chosen(), "codes");
      // Another row draws the list again.
      await page.locator("#lab-add-field-add").click();
      assert.equal(await chosen(), "codes");
      await page.locator('#lab-add-fields [data-remove="2"]').click();
      await page.unroute(definition);
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => labIdx.details.has("shop"));
      assert.equal(await chosen(), "codes");
      await page.locator("#lab-add-go").click();
      await page.locator('#lab-def-fields tr[data-field="note"]').waitFor();
      assert.match(await page.locator('#lab-def-fields tr[data-field="note"]').innerText(), /analyzer codes/);
      assert.deepEqual(problems, []);
    });

    await step("another dataset takes the fields, the language, the analyzer and the filters with it", async () => {
      const made = await fetch(`${url}/api/lab/indexes`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "plain", prefixes: ["plain:"], fields: [{ name: "kind", type: "tag" }, { name: "size", type: "numeric" }] }) });
      assert.ok(made.ok, await made.text());
      await page.locator("#dataset-refresh").click();
      await open("search");
      await page.fill("#lab-text-words", "shoes");
      await page.locator('[data-text-field="description"]').check();
      await page.locator("#lab-text-language").selectOption("en");
      await page.locator("#lab-text-analyzer").selectOption("index:codes");
      await page.locator('[data-field-filter="field"]').first().selectOption("brand");
      await page.locator('[data-field-filter="value"]').first().fill("x");
      const request = async () => JSON.parse(await page.locator("#lab-search-json").textContent());
      const before = await request();
      assert.ok(before.field_filters && before.text.fields && before.text.language && before.text.analyzer);
      await open("analyzer");
      await page.locator("#an-pick").selectOption("index:codes");
      await page.fill("#an-text", "RED-42");
      assert.equal((await terms()).length, 2);

      await pickIndex(page, "plain");
      await page.waitForFunction(() => lab.index === "plain" && labSearch.def?.name === "plain");
      assert.equal(await page.locator("#an-pick").evaluate((node) => node.value), "builtin:english");
      assert.equal(await page.locator("#an-terms").count(), 0);
      await open("search");
      assert.equal(await page.locator("#lab-text-fields").innerText(), "This index has no text fields.");
      assert.equal(await page.locator("#lab-text-language").isVisible(), false);
      assert.equal(await page.locator("#lab-text-analyzer option:checked").innerText(), "the one of each field");
      assert.equal(await page.locator("[data-field-filter]").count(), 0);
      await page.fill("#lab-text-words", "shoe");
      const after = await request();
      assert.equal(after.index, "plain");
      assert.equal(after.field_filters, undefined);
      assert.deepEqual(after.text, { words: "shoe" }, "no fields, language or analyzer");
    });

    await step("own analyzers alone are not dropped without a question", async () => {
      await open("datasets");
      await page.locator("#ds-new-analyzers").evaluate((node) => { node.open = true; });
      await page.locator('[data-add-row="analyzer"]').click();
      const own = page.locator("[data-own-analyzer]");
      await own.getByLabel("Analyzer name").fill("mine");
      // Another start keeps them, so there is nothing to ask.
      await page.locator("#ds-new-start").selectOption("people");
      await page.waitForFunction(() => datasetsPage.start === "people");
      assert.equal(await page.locator("#confirm[open]").count(), 0);
      assert.equal(await own.getByLabel("Analyzer name").inputValue(), "mine", "another start keeps it");
      const again = page.locator('[data-ds^="index "]').first();
      await again.click();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-cancel").click();
      await page.waitForSelector("#confirm:not([open])", { state: "attached" });
      assert.equal(await own.getByLabel("Analyzer name").inputValue(), "mine", "Cancel keeps it");
      await again.click();
      await page.waitForSelector("#confirm[open]");
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => datasetsPage.fixed);
      assert.equal(await own.count(), 0);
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
