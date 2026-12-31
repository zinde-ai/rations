// Browser test of the Suggestions page: a dictionary filled by hand and from a tag field, and the box that
// completes what is typed, on a playground of its own. Run it with `ui-test/run.sh`.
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
  const listed = () => page.locator("#sg-list [data-suggestion] strong").allInnerTexts();
  /** Waits until the box offers exactly these strings, in this order. */
  const offers = async (...texts) => {
    await page.waitForFunction((want) => JSON.stringify([...document.querySelectorAll("#sg-list [data-suggestion]")].map((row) => row.dataset.suggestion)) === want, JSON.stringify(texts))
      .catch(async () => assert.deepEqual(await listed(), texts));
  };
  const size = (text) => page.waitForFunction((want) => { const node = document.querySelector("#sg-size"); return !node.hidden && node.textContent === want; }, text);
  const said = (text) => page.waitForFunction((want) => document.querySelector("#sg-said").textContent === want && !suggest.busy, text);
  const json = async (id) => JSON.parse(await page.locator(`#${id}`).textContent());
  const add = async (text, score, { payload = "", incr = false } = {}) => {
    await page.fill("#sg-text", text);
    await page.fill("#sg-score", String(score));
    await page.fill("#sg-payload", payload);
    await page.locator("#sg-incr").setChecked(incr);
    await page.locator("#sg-add-go").click();
    await said(incr ? `Added ${score} to the score of ${text}.` : `Added ${text}.`);
  };
  const type = async (text) => {
    await page.fill("#sg-prefix", "");
    await page.locator("#sg-prefix").pressSequentially(text);
  };
  const FILMS = "suggestions:films:";
  const PAIR = "suggestions:films:,songs:";
  const put = (dict, text, score = 1) => send("POST", "/api/lab/suggestions/add", { dict, text, score });
  const len = async (dict) => (await send("POST", "/api/lab/suggestions/len", { dict })).len;
  const strings = (count) => `${count} string${count === 1 ? "" : "s"}`;
  const settle = () => page.evaluate(() => new Promise((go) => setTimeout(go, 100)));
  const focused = () => page.evaluate(() => document.activeElement.id);
  /** Holds the page's calls of one route for one dictionary: `asked` is the first; `release` lets them go and waits until the page has the answer. */
  const hold = async (call, dict) => {
    const route = `**/api/lab/suggestions/${call}`;
    let open;
    let seen;
    const gate = new Promise((go) => { open = go; });
    const asked = new Promise((go) => { seen = go; });
    await page.route(route, async (held) => {
      if (held.request().postDataJSON().dict === dict) {
        seen(held.request());
        await gate;
      }
      await held.continue();
    });
    return {
      asked,
      release: async () => {
        const request = await asked;
        const answered = page.waitForResponse((response) => response.request() === request);
        open();
        await (await answered).finished();
        await settle();
        await page.unroute(route);
      },
    };
  };

  try {
    await send("POST", "/api/lab/indexes", { name: "films", prefixes: ["films:"], fields: [
      { name: "title", type: "text" }, { name: "kind", alias: "genre", type: "tag" }] });
    await send("POST", "/api/lab/indexes", { name: "pair", prefixes: ["films:", "songs:"], fields: [{ name: "title", type: "text" }] });
    const rows = ["comedy", "western", "documentary", "comedy"].map((kind, i) => ({ id: `${i}`, title: `film ${i}`, kind }));
    await send("POST", "/api/datasets/import/load", { format: "json", text: JSON.stringify(rows), prefix: "films:", id_column: "id", background: false });

    await step("type-ahead shows the best first", async () => {
      await page.goto(`${url}#suggestions?index=films`);
      await size("0 strings");
      assert.equal(await page.locator("#tab-suggestions").getAttribute("aria-selected"), "true");
      assert.equal(await page.locator("#sg-dict").inputValue(), "suggestions:films:");
      await add("hello world", 1);
      assert.equal(await page.locator("#sg-text").inputValue(), "");
      await add("hello there", 5, { payload: "<b>greeting</b>" });
      await size("2 strings");
      const asked = [];
      const listen = (r) => { if (r.url().endsWith("/suggestions/get")) asked.push(r.postDataJSON().prefix); };
      page.on("request", listen);
      await type("hel");
      await offers("hello there", "hello world");
      page.off("request", listen);
      assert.deepEqual(asked, ["he", "hel"]);
      assert.deepEqual(await json("sg-ask-json"), { dict: "suggestions:films:", prefix: "hel" });
    });

    await step("the options reach the server and the page", async () => {
      assert.equal(await page.locator("#sg-list :is([data-score], [data-payload])").count(), 0);
      await page.locator("#sg-with_scores").check();
      await page.locator("#sg-with_payloads").check();
      await page.locator("#sg-list [data-payload]").waitFor();
      assert.equal(await page.locator("#sg-list [data-payload]").innerText(), "<b>greeting</b>"); // text, not markup
      const scores = (await page.locator("#sg-list [data-score]").allInnerTexts()).map(Number);
      assert.ok(scores.length === 2 && scores[0] > scores[1] && scores[1] > 0, String(scores));
      await page.fill("#sg-max", "1");
      await offers("hello there");
      assert.deepEqual(await json("sg-ask-json"), { dict: "suggestions:films:", prefix: "hel", max: 1, with_scores: true, with_payloads: true });
      await page.fill("#sg-max", "0");
      await page.locator("#sg-list [data-none]").waitFor();
      assert.equal(await page.locator("#sg-max").getAttribute("aria-invalid"), "true");
      await page.fill("#sg-max", "");
      await offers("hello there", "hello world");
      // Adding to the score puts the other string first; it replaces nothing.
      await add("hello world", 99, { incr: true });
      await offers("hello world", "hello there");
      await page.locator("#sg-trim").check();
      await offers("hello world");
      await page.locator("#sg-trim").uncheck();
      await page.screenshot({ path: path.join(SHOTS, "suggestions.png") });
      for (const name of ["with_scores", "with_payloads"]) await page.locator(`#sg-${name}`).uncheck();
    });

    await step("what cannot be added is said and stays typed", async () => {
      for (const [text, score, why] of [["", "1", /Type the string/], ["x".repeat(256), "1", /more than 255/], ["fine", "", /must be a number/]]) {
        await page.fill("#sg-text", text);
        await page.fill("#sg-score", score);
        await page.locator("#sg-add-go").click();
        assert.match(await page.locator("#sg-add-problem").innerText(), why);
        assert.equal(await page.locator("#sg-text").inputValue(), text);
      }
      await size("2 strings");
      // The key of a document is no dictionary: the server says so.
      await page.fill("#sg-prefix", "");
      expected += 1;
      await page.evaluate(() => suggestUse("films:0"));
      await page.locator("#sg-dict-problem").waitFor();
      expected += 2; // the write, and the size that is read again after it
      await page.fill("#sg-text", "fine");
      await page.fill("#sg-score", "1");
      await page.locator("#sg-add-go").click();
      await page.locator('[data-lab-error="suggestions"]').waitFor();
      await page.waitForFunction(() => !suggest.busy);
      assert.equal(await page.locator('[data-lab-error="suggestions"]').isVisible(), true);
      assert.equal(await page.locator("#sg-text").inputValue(), "fine");
      await page.evaluate(() => suggestUse("suggestions:films:"));
      await size("2 strings");
      assert.equal(await page.locator('[data-lab-error="suggestions"]').isVisible(), false);
    });

    await step("filled from a tag field, fuzzy finds it", async () => {
      assert.deepEqual(await page.locator("#sg-field option").allInnerTexts(), ["genre"]);
      assert.deepEqual(await json("sg-fill-json"), { dict: "suggestions:films:", index: "films", field: "genre" });
      await page.locator("#sg-fill-go").click();
      await said("Read 3 values of genre. The dictionary has 5 strings now.");
      await size("5 strings");
      await type("wastern");
      await page.locator("#sg-list [data-none]").waitFor();
      await offers();
      await page.locator("#sg-fuzzy").check();
      await offers("western");
      await page.locator("#sg-fuzzy").uncheck();
    });

    await step("a suggestion can be deleted", async () => {
      await type("hello");
      await offers("hello world", "hello there");
      await page.locator('[data-suggestion="hello world"] button').click();
      await said("Deleted hello world.");
      await offers("hello there");
      await size("4 strings");
      assert.equal(await page.evaluate(() => document.activeElement.getAttribute("aria-label")), "Delete hello there");
      await page.keyboard.press("Enter");
      await said("Deleted hello there.");
      await offers();
      await size("3 strings");
      assert.equal(await page.evaluate(() => document.activeElement.id), "sg-prefix");
    });

    await step("the last key press wins", async () => {
      // The answer to "co" comes long after the one to "do".
      let release;
      const held = new Promise((go) => { release = go; });
      await page.route("**/api/lab/suggestions/get", async (route) => {
        if (route.request().postDataJSON().prefix === "co") await held;
        await route.continue();
      });
      const asked = page.waitForRequest((r) => r.url().endsWith("/suggestions/get") && r.postDataJSON().prefix === "co");
      const late = page.waitForResponse((r) => r.url().endsWith("/suggestions/get") && r.request().postDataJSON().prefix === "co");
      await page.fill("#sg-prefix", "co");
      await asked;
      await page.fill("#sg-prefix", "do");
      await offers("documentary");
      release();
      const answer = await late;
      assert.equal((await answer.json()).suggestions[0].text, "comedy");
      await page.evaluate(() => new Promise((go) => setTimeout(go, 100)));
      await offers("documentary");
      await page.unroute("**/api/lab/suggestions/get");
    });

    await step("each dataset gets a dictionary of its own, and used names are offered", async () => {
      await pickIndex(page, "pair");
      await size("0 strings");
      assert.equal(await page.locator("#sg-dict").inputValue(), "suggestions:films:,songs:");
      await offers();
      assert.equal(await page.locator("#sg-fill-go").isVisible(), false);
      assert.match(await page.locator("#sg-fill-none").innerText(), /pair has no tag field/);
      // A name nobody filled is not remembered; the one filled before is, also after a reload.
      await page.reload();
      await size("0 strings");
      assert.deepEqual(await page.locator("#sg-used option").allInnerTexts(), ["Choose…", "suggestions:films:"]);
      await page.locator("#sg-used").selectOption("suggestions:films:");
      await size("3 strings");
      assert.equal(await page.locator("#sg-dict").inputValue(), "suggestions:films:");
    });

    await step("late answers of one dataset are not drawn under the next, chosen on another page", async () => {
      await put(PAIR, "country");
      await pickIndex(page, "films");
      await page.fill("#sg-prefix", "co");
      await offers("comedy");
      const [get, count] = [await hold("get", FILMS), await hold("len", FILMS)];
      await page.evaluate((dict) => { suggestUse(dict); }, FILMS);
      await Promise.all([get.asked, count.asked]);
      await page.locator("#tab-datasets").click();
      await pickIndex(page, "pair");
      await page.waitForFunction((dict) => document.querySelector("#sg-dict").value === dict, PAIR);
      await Promise.all([get.release(), count.release()]);
      assert.equal(await page.locator("#sg-list li").count(), 0);
      assert.equal(await page.evaluate(() => document.querySelector("#sg-size").hidden), true);
      await page.locator("#tab-suggestions").click();
      await offers("country");
      await size("1 string");
      assert.equal(await page.locator("#sg-dict").inputValue(), PAIR);
    });

    await step("late rows are not drawn under another name that was typed", async () => {
      await pickIndex(page, "films");
      await offers("comedy");
      const get = await hold("get", FILMS);
      await page.evaluate((dict) => { suggestUse(dict); }, FILMS);
      await get.asked;
      await page.fill("#sg-dict", PAIR);
      await offers("country");
      await get.release();
      await offers("country");
      await page.fill("#sg-dict", FILMS);
      await offers("comedy");
    });

    await step("a late answer to Add leaves the focus and what was typed meanwhile", async () => {
      let adding = await hold("add", FILMS);
      await page.fill("#sg-text", "slow one");
      await page.locator("#sg-add-go").click();
      await adding.asked;
      await page.locator("#sg-prefix").focus();
      await type("do");
      await offers("documentary");
      assert.equal(await page.locator('#sg-list button[aria-busy="true"]').count(), 1); // no other write can start now
      await adding.release();
      await said("Added slow one.");
      assert.equal(await focused(), "sg-prefix");
      await page.keyboard.type("cu");
      assert.equal(await page.locator("#sg-prefix").inputValue(), "docu");
      assert.equal(await page.locator("#sg-text").inputValue(), "");
      await offers("documentary");
      assert.equal(await page.locator('#sg-list button[aria-busy="true"]').count(), 0);
      // The same string with another payload is the next one to add.
      adding = await hold("add", FILMS);
      await page.fill("#sg-text", "slow two");
      await page.locator("#sg-add-go").click();
      await adding.asked;
      await page.fill("#sg-payload", "next");
      await adding.release();
      await said("Added slow two.");
      assert.deepEqual([await page.locator("#sg-text").inputValue(), await page.locator("#sg-payload").inputValue()], ["slow two", "next"]);
      await page.fill("#sg-text", "");
      await page.fill("#sg-payload", "");
      // Another field of the same form is elsewhere too: first only the focus moves, then the score changes.
      const score = await page.locator("#sg-score").inputValue();
      for (const [text, next] of [["slow four", ""], ["slow three", "5"]]) {
        adding = await hold("add", FILMS);
        await page.fill("#sg-text", text);
        await page.locator("#sg-text").press("Enter");
        await adding.asked;
        await page.locator("#sg-score").focus();
        if (next) {
          await page.keyboard.press("ControlOrMeta+a");
          await page.keyboard.type(next);
        }
        await adding.release();
        await said(`Added ${text}.`);
        await page.locator('#sg-add-go[aria-busy="false"]').waitFor();
        assert.equal(await focused(), "sg-score");
        assert.deepEqual([await page.locator("#sg-text").inputValue(), await page.locator("#sg-score").inputValue()], next ? [text, next] : ["", score]);
      }
      await page.fill("#sg-text", "");
      await page.fill("#sg-score", score);
    });

    await step("a write goes to the dictionary it was started on", async () => {
      await page.fill("#sg-prefix", "la");
      for (const [call, button, done] of [["add", "#sg-add-go", "Added late one."], ["delete", '[data-suggestion="late one"] button', "Deleted late one."]]) {
        await pickIndex(page, "films");
        if (call === "add") await page.fill("#sg-text", "late one"); else await offers("late one");
        const before = await len(FILMS);
        const writing = await hold(call, FILMS);
        await page.locator(button).click();
        const request = await writing.asked;
        await pickIndex(page, "pair");
        await size("1 string");
        await writing.release();
        await page.locator("[data-toast]", { hasText: `${FILMS}: ${done}` }).waitFor();
        assert.equal(request.postDataJSON().dict, FILMS);
        assert.equal(await len(FILMS), before + (call === "add" ? 1 : -1));
        assert.equal(await len(PAIR), 1);
        await size("1 string");
        await offers();
        assert.equal(await page.locator("#sg-said").isVisible(), false);
      }
      await page.fill("#sg-text", "");
    });

    await step("a double click and a held Enter delete one string", async () => {
      const dict = "suggestions:presses";
      for (let i = 1; i <= 5; i += 1) await put(dict, `row ${i}`, 10 - i);
      await page.fill("#sg-prefix", "row");
      await page.fill("#sg-dict", dict);
      await offers("row 1", "row 2", "row 3", "row 4", "row 5");
      let deletes = 0;
      const listen = (request) => { if (request.url().endsWith("/suggestions/delete")) deletes += 1; };
      page.on("request", listen);
      const first = page.locator("#sg-list button").first();
      await first.dblclick();
      await said("Deleted row 1.");
      await settle();
      await offers("row 2", "row 3", "row 4", "row 5");
      assert.equal(deletes, 1);
      // The second press of a double click comes after the next row moved up.
      await first.hover();
      await page.mouse.down();
      await page.mouse.up();
      await said("Deleted row 2.");
      await offers("row 3", "row 4", "row 5");
      await page.mouse.down({ clickCount: 2 });
      await page.mouse.up({ clickCount: 2 });
      await settle();
      assert.equal(deletes, 2);
      await first.focus();
      await page.keyboard.down("Enter");
      await said("Deleted row 3.");
      await page.waitForFunction(() => document.activeElement.getAttribute("aria-label") === "Delete row 4");
      for (let i = 0; i < 3; i += 1) await page.keyboard.down("Enter"); // the key is still down: repeats
      await page.keyboard.up("Enter");
      await settle();
      page.off("request", listen);
      assert.equal(deletes, 3);
      await offers("row 4", "row 5");
      await size("2 strings");
      assert.equal(await len(dict), 2);
    });

    await step("a fill that fails half way shows the error and what it added", async () => {
      await pickIndex(page, "films");
      await page.fill("#sg-dict", FILMS);
      await page.fill("#sg-prefix", "half");
      const before = await len(FILMS);
      await size(strings(before));
      await offers();
      await page.route("**/api/lab/suggestions/fill", async (route) => {
        await put(FILMS, "half way");
        await route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ error: "the leader is gone" }) });
      });
      expected += 1;
      await page.locator("#sg-fill-go").click();
      await size(strings(before + 1));
      await offers("half way");
      await page.waitForFunction(() => !suggest.busy);
      assert.match(await page.locator('[data-lab-error="suggestions"]').innerText(), /the leader is gone/);
      assert.equal(await page.locator("#sg-said").isVisible(), false);
      await page.unroute("**/api/lab/suggestions/fill");
    });

    await step("a narrow window holds the page", async () => {
      await page.setViewportSize({ width: 390, height: 800 });
      await page.fill("#sg-prefix", "do");
      await offers("documentary");
      assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "the page scrolls sideways");
      await page.screenshot({ path: path.join(SHOTS, "suggestions-narrow.png"), fullPage: true });
    });

    assert.equal(problems.length, expected, problems.join("\n"));
    assert.ok(problems.every((text) => /status of 503/.test(text)), problems.join("\n"));
    console.log(`\n${steps} steps passed`);
  } finally {
    await browser.close();
    child.kill();
  }
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
