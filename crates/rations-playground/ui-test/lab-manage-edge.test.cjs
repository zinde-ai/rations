// Edge-case browser test of the cards that work on the chosen index in the Search lab (Indexes
// section): adding fields, dropping an index, aliases and tag values. Odd and hostile names, many rows,
// repeated clicks, requests that overlap, indexes that vanish behind the page, the confirm dialog,
// keyboard use, a phone-width window, dark-mode contrast. It starts its own playground (fresh, no
// indexes). Run it with `ui-test/run.sh`.
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { offered, pickIndex, writeFixed } = require("./picker.cjs");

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
  page.setDefaultTimeout(6000); // a step that waits for something that never comes fails fast
  const problems = [];
  page.on("console", (m) => { if (m.type() === "error") problems.push(`console: ${m.text()}`); });
  page.on("pageerror", (e) => problems.push(`pageerror: ${e.message}`));
  // A native alert would be a script that ran; the confirm dialog of the page is an element, not this.
  page.on("dialog", (d) => { problems.push(`dialog: ${d.message()}`); d.dismiss(); });
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-manage-${name}.png`) });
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
  const enc = encodeURIComponent;
  // A POST whose path is sent as written (fetch would resolve a . or .. segment away first).
  const rawPost = (route, body) => new Promise((resolve, reject) => {
    const target = new URL(url);
    const request = require("node:http").request({ host: target.hostname, port: target.port, path: route, method: "POST", headers: { "x-playground": "1", "content-type": "application/json" } }, (response) => {
      let data = "";
      response.on("data", (chunk) => { data += chunk; });
      response.on("end", () => resolve({ status: response.statusCode, json: data ? JSON.parse(data) : null }));
    });
    request.on("error", reject);
    request.end(JSON.stringify(body));
  });
  const makeIndex = async (name, prefixes, fields) => {
    const made = await server("POST", "/api/lab/indexes", { name, prefixes, fields: fields || [{ name: "title", type: "text" }] });
    assert.equal(made.status, 201, JSON.stringify(made.json));
  };
  const writeDocs = (prefix, count) => writeFixed(url, { prefix, count });
  const dropAll = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await server("DELETE", `/api/lab/indexes/${enc(name)}?delete_documents=true`);
    assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names, [], "the test could not empty the server");
  };
  const docCount = async (name) => (await server("GET", `/api/lab/indexes/${enc(name)}`)).json.num_docs;
  const settle = async () => {
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(150);
  };
  const refresh = async () => {
    await page.locator("#dataset-refresh").click();
    await settle();
  };
  // Reload the page's list after the test changed the server, and show the Indexes section.
  const reset = async () => {
    await dropAll();
    await page.unrouteAll({ behavior: "ignoreErrors" });
    await page.evaluate(() => { const d = document.getElementById("confirm"); if (d.open) d.close(); });
    await page.locator("#tab-datasets").click();
    await refresh();
  };
  const pick = async (name) => {
    await pickIndex(page, name);
    await page.waitForFunction((n) => document.querySelector("#lab-definition h4")?.textContent === n, name);
    await page.waitForFunction(() => !document.querySelector("#lab-definition .muted")?.textContent.startsWith("Reading"));
  };
  // Records the requests to a path while `fn` runs.
  const watching = async (match, fn) => {
    const seen = [];
    const watch = (r) => { if (match(r)) seen.push({ method: r.method(), url: r.url(), body: r.postData() ? r.postDataJSON() : undefined }); };
    page.on("request", watch);
    try { await fn(); } finally { page.off("request", watch); }
    return seen;
  };
  const posts = (suffix) => (r) => r.method() === "POST" && r.url().endsWith(suffix);
  const method = (m, part) => (r) => r.method() === m && r.url().includes(part);
  // Makes answers of one kind slow, so two presses can overlap.
  const slow = async (pattern, verb, ms) => {
    await page.route(pattern, async (route) => {
      if (route.request().method() !== verb) { await route.fallback(); return; }
      await new Promise((resolve) => setTimeout(resolve, ms));
      await route.fallback();
    });
  };
  const errorBox = () => page.locator("#lab-section-indexes .sl-error");
  const text = (selector) => page.locator(selector).innerText();
  const overflowing = () => page.evaluate(() => {
    const limit = document.documentElement.clientWidth;
    return {
      scroll: document.documentElement.scrollWidth - limit,
      out: [...document.querySelectorAll("#lab-pages *, #picker-bar *")].filter((n) => n.offsetParent !== null && !n.parentElement.closest(".table-wrap, .sl-values") && n.getBoundingClientRect().right > limit + 1)
        .slice(0, 5).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className} right=${Math.round(n.getBoundingClientRect().right)}`),
    };
  });
  const active = () => page.evaluate(() => document.activeElement && (document.activeElement.id || document.activeElement.tagName));

  // The add-fields card: makes `n` rows and types into them.
  const addRows = async (rows) => {
    while ((await page.locator("#lab-add-fields .sl-field").count()) < rows.length) await page.locator("#lab-add-field-add").click();
    for (const [i, row] of rows.entries()) {
      const at = page.locator("#lab-add-fields .sl-field").nth(i);
      await at.locator('[data-f="type"]').selectOption(row.type || "text");
      await at.locator('[data-f="name"]').fill(row.name || "");
      if (row.alias) await at.locator('[data-f="alias"]').fill(row.alias);
      if (row.weight !== undefined) await at.locator('[data-f="weight"]').fill(row.weight);
      if (row.separator) await at.locator('[data-f="separator"]').fill(row.separator);
      for (const option of row.options || []) await at.locator(`[data-f="${option}"]`).check();
    }
  };
  const addProblem = () => text("#lab-add-problem");
  const fieldNames = () => page.locator("#lab-def-fields tbody tr").evaluateAll((rows) => rows.map((r) => r.dataset.field));
  const toasts = () => page.locator("#toasts .toast").allInnerTexts();

  // Drop dialog.
  const dialogOpen = () => page.locator("#confirm").evaluate((d) => d.open);
  const openDrop = async () => {
    await page.locator("#lab-drop").click();
    await page.waitForSelector("#confirm[open]");
  };

  // Aliases.
  const aliasRows = () => page.evaluate(() => [...document.querySelectorAll("#lab-alias-list [data-alias]")].map((r) => [r.dataset.alias, r.querySelector(".sl-alias-target").textContent]));
  const addAlias = async (name, button) => {
    await page.fill("#lab-alias-name", name);
    await page.locator(button || "#lab-alias-add").click();
  };
  const aliasShown = (name) => page.waitForFunction((a) => [...document.querySelectorAll("#lab-alias-list [data-alias]")].some((r) => r.dataset.alias === a), name);
  const aliasGone = (name) => page.waitForFunction((a) => ![...document.querySelectorAll("#lab-alias-list [data-alias]")].some((r) => r.dataset.alias === a), name);
  const rowButton = (alias, act) => page.evaluateHandle(([a, kind]) => [...document.querySelectorAll("#lab-alias-list [data-alias]")].find((r) => r.dataset.alias === a)?.querySelector(`[data-act="${kind}"]`) || null, [alias, act]).then((h) => h.asElement());

  // The status of a search through a name, asked of the server itself: 404 when it has no such alias.
  const aliasSearch = async (name) => (await server("POST", "/api/lab/search", { index: name, query: "*" })).status;

  // Tag values.
  const readTags = async (field) => {
    await page.locator(`#lab-tags-fields [data-values="${field}"]`).click();
    await page.waitForSelector("#lab-tags-result:not([hidden]) #lab-tags-count");
  };

  try {
    await page.goto(url);
    await page.locator("#tab-datasets").click();
    await page.waitForFunction(() => document.querySelector("#dataset-count")?.innerText !== "");

    // ------------------------------------------------------------ nothing chosen
    await step("no index: the manage cards and the drop button are not there, and nothing was requested", async () => {
      for (const id of ["lab-add-card", "lab-alias-card", "lab-tags-card"]) assert.equal(await page.locator(`#${id}`).isVisible(), false, id);
      assert.equal(await page.locator("#lab-drop").count(), 0);
      assert.match(await text("#lab-definition"), /No index selected/);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
    });

    // ------------------------------------------------------------ add fields
    await step("add fields: a card names the index, and appears with one empty row", async () => {
      await makeIndex("ix", ["ix:"], [{ name: "title", type: "text" }]);
      await refresh();
      assert.equal(await page.locator("#lab-add-card").isVisible(), true);
      assert.equal(await page.locator("#lab-alias-card").isVisible(), true);
      assert.match(await text("#lab-add-card .card-title"), /Add fields\s*·\s*ix/);
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 1);
      assert.equal(await page.locator("#lab-drop").count(), 1);
      // The create form has its own rows: typing in one does not change the other.
      await page.locator('#lab-fields [data-f="name"]').fill("only-in-create");
      assert.equal(await page.locator('#lab-add-fields [data-f="name"]').inputValue(), "");
      await page.locator("#lab-field-add").click();
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 1);
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 2);
      await page.locator('#lab-fields [data-remove="2"]').click();
      await page.locator('#lab-fields [data-f="name"]').fill("");
    });

    await step("add fields: options of the rows reach the server as typed, and the definition shows them", async () => {
      await addRows([
        { name: "body", type: "text", weight: "2.5", options: ["sortable", "no_stem"] },
        { name: "kinds", type: "tag", alias: "k", separator: ";", options: ["case_sensitive"] },
        { name: "views", type: "numeric", options: ["sortable"] },
      ]);
      const seen = await watching(posts("/fields"), async () => {
        await page.locator("#lab-add-go").click();
        await page.waitForSelector('#lab-def-fields tr[data-field="views"]');
      });
      assert.equal(seen.length, 1);
      assert.deepEqual(seen[0].body, { fields: [
        { name: "body", type: "text", weight: 2.5, sortable: true, no_stem: true },
        { name: "kinds", type: "tag", alias: "k", separator: ";", case_sensitive: true },
        { name: "views", type: "numeric", sortable: true },
      ] });
      assert.match(seen[0].url, /\/api\/lab\/indexes\/ix\/fields$/);
      assert.deepEqual(await fieldNames(), ["title", "body", "kinds", "views"]);
      const body = await text('#lab-def-fields tr[data-field="body"]');
      assert.match(body, /weight 2\.5/);
      assert.match(body, /sortable/);
      assert.match(body, /no stemming/);
      const kinds = await text('#lab-def-fields tr[data-field="kinds"]');
      assert.match(kinds, /separator “;”/);
      assert.match(kinds, /case sensitive/);
      assert.match(kinds, /\bk\b/);
      assert.match(await text("#lab-definition"), /fields \(4\)/i);
      assert.ok((await toasts()).some((t) => /Added 3 fields to ix/.test(t)), (await toasts()).join());
      assert.equal(await page.locator('#lab-def-fields tr.sl-new').count(), 3, "the new rows are marked for a moment");
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 1, "the form starts over with one empty row");
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("add fields: one field makes the toast say field, not fields", async () => {
      await addRows([{ name: "one" }]);
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="one"]');
      assert.ok((await toasts()).some((t) => /Added 1 field to ix/.test(t)), (await toasts()).join());
    });

    await step("add fields: the same name twice, and a name the index has, show the server's text and change nothing", async () => {
      const before = await fieldNames();
      await addRows([{ name: "dup" }, { name: "dup" }]);
      await page.locator("#lab-add-go").click();
      await errorBox().waitFor({ state: "visible" });
      assert.match((await errorBox().innerText()).toLowerCase(), /duplicate|already exists/);
      assert.deepEqual(await fieldNames(), before, "a refused request adds nothing");
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 2, "the rows are kept");
      assert.equal(await page.locator('#lab-add-fields [data-f="name"]').first().inputValue(), "dup");
      // A name the index already has.
      await page.locator('#lab-add-fields [data-f="name"]').first().fill("title");
      await page.locator('#lab-add-fields [data-remove="2"]').click();
      await page.locator("#lab-add-go").click();
      await page.waitForFunction(() => /already exists|duplicate/i.test(document.querySelector("#lab-section-indexes .sl-error").innerText));
      assert.deepEqual(await fieldNames(), before);
      // A name differing only in case is judged by the server, with its text (it is not the page's call).
      await page.locator('#lab-add-fields [data-f="name"]').first().fill("TITLE");
      await page.locator("#lab-add-go").click();
      await settle();
      const after = await fieldNames();
      assert.ok(after.length === before.length || after.includes("TITLE"), after.join());
      // Fixed, it goes through and the error goes away.
      await addRows([{ name: "fixed" }]);
      await page.locator('#lab-add-fields [data-f="name"]').first().fill("fixed");
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="fixed"]');
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("add fields: a bad weight, a blank name and an empty list are refused before any request", async () => {
      await page.reload();
      await page.locator("#tab-datasets").click();
      await pick("ix");
      const seen = await watching((r) => r.method() === "POST", async () => {
        await addRows([{ name: "w", type: "text", weight: "-1" }]);
        await page.locator("#lab-add-go").click();
        assert.match(await addProblem(), /Field 1: the weight must be a number, 0 or more/);
        assert.equal(await page.locator("#lab-add-problem").isVisible(), true);
        await page.locator('#lab-add-fields [data-f="weight"]').fill("-0.5");
        await page.locator("#lab-add-go").click();
        assert.match(await addProblem(), /weight/);
        await page.locator('#lab-add-fields [data-f="name"]').fill("   ");
        await page.locator('#lab-add-fields [data-f="weight"]').fill("");
        await page.locator("#lab-add-go").click();
        assert.match(await addProblem(), /Field 1 needs a name/);
        await page.locator('#lab-add-fields [data-remove="1"]').click();
        assert.equal(await active(), "lab-add-field-add", "after the last row goes, the focus is on + field");
        await page.locator("#lab-add-go").click();
        assert.match(await addProblem(), /Add at least one field/);
        await page.waitForTimeout(200);
      });
      assert.deepEqual(seen, [], "the page called the server");
      // The note goes away with the next good press.
      await page.locator("#lab-add-field-add").click();
      await addRows([{ name: "after-problem" }]);
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="after-problem"]');
      assert.equal(await page.locator("#lab-add-problem").isVisible(), false);
    });

    await step("add fields: names with markup or unicode are shown as text and never run", async () => {
      const names = ["<img src=x onerror=alert(1)>", "<b>bold</b>", "日本語 ünï 😀", "a&amp;b", "\"quoted\" 'single'"];
      await addRows(names.map((name) => ({ name })));
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="<b>bold</b>"]');
      const shown = await page.locator("#lab-def-fields tbody tr").evaluateAll((rows) => rows.map((r) => r.dataset.field));
      for (const name of names) assert.ok(shown.includes(name), name);
      assert.equal(await page.locator("#lab-definition img, #lab-definition b").count(), 0);
      assert.equal(await page.locator("#lab-def-fields tr strong").evaluateAll((n) => n.some((x) => x.textContent === "<b>bold</b>")), true);
      await page.waitForTimeout(150);
      assert.deepEqual(unexpected(), []);
    });

    await step("add fields: fifty rows go in one request and fill the definition", async () => {
      await page.evaluate(() => { for (let i = 0; i < 49; i++) document.getElementById("lab-add-field-add").click(); });
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 50);
      await page.evaluate(() => {
        document.querySelectorAll("#lab-add-fields .sl-field").forEach((row, i) => {
          const input = row.querySelector('[data-f="name"]');
          input.value = `bulk${String(i).padStart(2, "0")}`;
          input.dispatchEvent(new Event("input", { bubbles: true }));
        });
      });
      const started = Date.now();
      const seen = await watching(posts("/fields"), async () => {
        await page.locator("#lab-add-go").click();
        await page.waitForSelector('#lab-def-fields tr[data-field="bulk49"]');
      });
      assert.equal(seen.length, 1);
      assert.equal(seen[0].body.fields.length, 50);
      assert.ok(Date.now() - started < 8000, "slow");
      assert.equal((await fieldNames()).filter((n) => n.startsWith("bulk")).length, 50);
      assert.match(await text("#lab-definition"), /fields \(\d+\)/i);
      assert.ok((await toasts()).some((t) => /Added 50 fields to ix/.test(t)));
      assert.equal(await page.locator("#lab-add-fields .sl-field").count(), 1);
      const o = await overflowing();
      assert.equal(o.scroll <= 0, true, JSON.stringify(o));
    });

    await step("add fields: pressing the button twice quickly sends one request", async () => {
      await slow("**/api/lab/indexes/ix/fields", "POST", 400);
      await addRows([{ name: "twice" }]);
      const seen = await watching(posts("/fields"), async () => {
        await page.locator("#lab-add-go").dblclick();
        await page.waitForSelector('#lab-def-fields tr[data-field="twice"]');
        await settle();
      });
      assert.equal(seen.length, 1);
      assert.equal((await fieldNames()).filter((n) => n === "twice").length, 1);
      assert.equal(await errorBox().isVisible(), false, "a second request would say 'already exists'");
      await page.unroute("**/api/lab/indexes/ix/fields");
    });

    await step("add fields: Enter in a name field sends the form", async () => {
      await addRows([{ name: "by-enter" }]);
      await page.locator('#lab-add-fields [data-f="name"]').press("Enter");
      await page.waitForSelector('#lab-def-fields tr[data-field="by-enter"]');
    });

    await step("add fields: an index dropped behind the page gives the server's text, and the page keeps working", async () => {
      await makeIndex("ghost", ["ghost:"]);
      await refresh();
      await pick("ghost");
      await server("DELETE", "/api/lab/indexes/ghost");
      await addRows([{ name: "late" }]);
      await page.locator("#lab-add-go").click();
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /NotFound|not found|does not exist/i);
      assert.equal(await page.locator('#lab-add-fields [data-f="name"]').inputValue(), "late", "what was typed stays");
      await refresh();
      assert.equal((await offered(page)).includes("ghost"), false);
      await pick("ix");
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("add fields: a new field is there in Search and Aggregate at once, without Refresh", async () => {
      await makeIndex("grows", ["grows:"]);
      await refresh();
      await pick("grows");
      await addRows([{ name: "stock", type: "numeric", options: ["sortable"] }]);
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="stock"]');
      try {
        await page.locator("#tab-search").click();
        await settle();
        const sorts = await page.locator("#lab-search-sort option").allInnerTexts();
        await page.locator("#tab-aggregate").click();
        await page.locator('[data-add-step="group_by"]').click();
        await settle();
        const groups = await page.locator("#lab-agg-steps [data-group]").evaluateAll((all) => all.map((box) => box.dataset.group));
        assert.deepEqual({ sorts, groups }, { sorts: ["Best match", "stock"], groups: ["title", "stock"] });
      } finally {
        await page.locator("#lab-agg-steps [data-step-remove]").first().click();
        await page.locator("#tab-datasets").click();
        await server("DELETE", "/api/lab/indexes/grows");
        await refresh();
        await pick("ix");
      }
    });

    // ------------------------------------------------------------ drop
    await step("drop: Cancel and Escape change nothing, the box starts unticked each time, the focus returns", async () => {
      await reset();
      await makeIndex("a", ["a:"]);
      await writeDocs("a:", 3);
      await makeIndex("b", ["b:"]);
      await makeIndex("c", ["c:"]);
      await refresh();
      await pick("a");
      const seen = await watching(method("DELETE", "/api/lab/"), async () => {
        await openDrop();
        assert.equal(await text("#confirm-title"), "Drop the index a?");
        assert.match(await text("#confirm-text"), /holds 3 documents/);
        assert.equal(await page.locator("#confirm-option").isVisible(), true);
        assert.match(await text("#confirm-option"), /Also delete its documents/);
        assert.equal(await active(), "confirm-cancel", "the safe button has the focus");
        assert.equal(await page.locator("#confirm-check").isChecked(), false);
        await page.locator("#confirm-check").check();
        await page.locator("#confirm-cancel").click();
        assert.equal(await dialogOpen(), false);
        assert.equal(await active(), "lab-drop");
        await openDrop();
        assert.equal(await page.locator("#confirm-check").isChecked(), false, "the box is reset");
        await page.locator("#confirm-check").check();
        await page.keyboard.press("Escape");
        assert.equal(await dialogOpen(), false);
        assert.equal(await active(), "lab-drop");
        await openDrop();
        assert.equal(await page.locator("#confirm-check").isChecked(), false);
        await page.keyboard.press("Escape");
        await page.waitForTimeout(150);
      });
      assert.deepEqual(seen, []);
      assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names, ["a", "b", "c"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "a");
    });

    await step("drop: without the box the documents stay; the picker moves to the first other index", async () => {
      const seen = await watching(method("DELETE", "/api/lab/indexes/"), async () => {
        await openDrop();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="a"]'));
      });
      assert.equal(seen.length, 1);
      assert.match(seen[0].url, /\/api\/lab\/indexes\/a\?delete_documents=false$/);
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["b:", "c:"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "b");
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.textContent === "b");
      assert.ok((await toasts()).some((t) => /Dropped a; its documents stay stored/.test(t)));
      assert.equal(await active(), "dataset-pick");
      assert.equal(await errorBox().isVisible(), false);
      await makeIndex("a", ["a:"]);
      assert.equal(await docCount("a"), 3, "the documents are still stored");
      await server("DELETE", "/api/lab/indexes/a");
    });

    await step("drop: with the box the documents go too", async () => {
      await makeIndex("a", ["a:"]);
      await refresh();
      await pick("a");
      const seen = await watching(method("DELETE", "/api/lab/indexes/"), async () => {
        await openDrop();
        await page.locator("#confirm-check").check();
        await page.locator("#confirm-ok").click();
        await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="a"]'));
      });
      assert.match(seen[0].url, /\?delete_documents=true$/);
      assert.ok((await toasts()).some((t) => /Dropped a and deleted its documents/.test(t)));
      await makeIndex("a", ["a:"]);
      assert.equal(await docCount("a"), 0);
      await server("DELETE", "/api/lab/indexes/a");
    });

    await step("drop: an index with no documents is dropped the same way, and its text does not mention documents it lacks", async () => {
      await refresh();
      await pick("c");
      await openDrop();
      assert.doesNotMatch(await text("#confirm-text"), /holds/);
      await page.locator("#confirm-cancel").click();
    });

    await step("drop: the selected one goes, the others stay; one dropped behind the page leaves the list right", async () => {
      await reset();
      for (const name of ["x", "y", "z"]) await makeIndex(name, [`${name}:`]);
      await refresh();
      await pick("y");
      await openDrop();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="y"]'));
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["x:", "z:"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "x");
      // Another index vanishes behind the page; dropping the chosen one then shows the true list.
      await pick("z");
      await server("DELETE", "/api/lab/indexes/x");
      await openDrop();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["No index yet"]);
    });

    await step("drop: an index that is already gone gives the server's text and a fresh list", async () => {
      await reset();
      await makeIndex("p", ["p:"]);
      await makeIndex("q", ["q:"]);
      await refresh();
      await pick("p");
      await server("DELETE", "/api/lab/indexes/p");
      await openDrop();
      await page.locator("#confirm-ok").click();
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /NotFound|not found|does not exist/i);
      await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="p"]'));
      assert.equal(await page.locator("#index-pick").inputValue(), "q");
      assert.equal(await page.locator("#lab-drop").count(), 1);
    });

    await step("drop: the text about an index that is already gone stays while the list is read again", async () => {
      await reset();
      await makeIndex("p", ["p:"]);
      await makeIndex("q", ["q:"]);
      await refresh();
      await pick("p");
      await server("DELETE", "/api/lab/indexes/p");
      await openDrop();
      await errorBox().evaluate((box) => {
        window.__seen = [];
        new MutationObserver(() => window.__seen.push(box.hidden ? "" : box.textContent)).observe(box, { attributes: true, childList: true });
      });
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="p"]'));
      await settle();
      const seen = await page.evaluate(() => window.__seen);
      assert.equal(new Set(seen).size, 1, `the box showed in turn: ${JSON.stringify(seen)}`);
      assert.match(seen[0], /NotFound|not found|does not exist/i);
    });

    await step("drop: the last index leaves the empty page, the cards go, the focus is on the create form", async () => {
      await reset();
      await makeIndex("last", ["last:"]);
      await refresh();
      await pick("last");
      await openDrop();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#dataset-pick").isDisabled(), true);
      assert.match(await text("#lab-definition"), /No index selected/);
      assert.match(await text("#lab-index-list"), /No index yet/);
      for (const id of ["lab-add-card", "lab-alias-card", "lab-tags-card"]) assert.equal(await page.locator(`#${id}`).isVisible(), false, id);
      assert.equal(await page.locator("#lab-drop").count(), 0);
      assert.equal(await active(), "ds-new-start");
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("drop: a press while another change is running does nothing until it ends", async () => {
      await reset();
      await makeIndex("busy", ["busy:"]);
      await refresh();
      await pick("busy");
      await slow("**/api/lab/indexes/busy/fields", "POST", 700);
      await addRows([{ name: "f1" }]);
      const deletes = await watching(method("DELETE", "/api/lab/"), async () => {
        await page.locator("#lab-add-go").click();
        // The page marks the button busy; Playwright treats that as disabled, so the press is forced.
        await page.locator("#lab-drop").click({ force: true });
        await page.waitForTimeout(150);
        assert.equal(await dialogOpen(), false, "the dialog must not open while a change runs");
        assert.equal(await page.locator("#lab-drop").getAttribute("aria-disabled"), "true");
        assert.equal(await page.locator("#lab-add-card").getAttribute("aria-busy"), "true");
        await page.waitForSelector('#lab-def-fields tr[data-field="f1"]');
        await settle();
      });
      assert.deepEqual(deletes, []);
      assert.equal(await page.locator("#lab-drop").getAttribute("aria-disabled"), "false");
      await page.unroute("**/api/lab/indexes/busy/fields");
      await openDrop();
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
    });

    await step("drop: by keyboard alone, and a hostile name is only text in the dialog", async () => {
      await reset();
      const name = "<b>x</b> & \"q\" 日本";
      await makeIndex(name, ["h:"]);
      await makeIndex("other", ["o:"]);
      await refresh();
      await pick(name);
      await page.locator("#lab-drop").focus();
      await page.keyboard.press("Enter");
      await page.waitForSelector("#confirm[open]");
      assert.equal(await text("#confirm-title"), `Drop the index ${name}?`);
      assert.equal(await page.locator("#confirm b").count(), 0);
      assert.equal(await active(), "confirm-cancel");
      await page.keyboard.press("Shift+Tab");
      assert.equal(await active(), "confirm-check");
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#confirm-check").isChecked(), true);
      await page.keyboard.press("Tab");
      await page.keyboard.press("Tab");
      assert.equal(await active(), "confirm-ok");
      const seen = await watching(method("DELETE", "/api/lab/"), async () => {
        await page.keyboard.press("Enter");
        await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "1 index");
      });
      assert.equal(seen[0].url.endsWith(`/api/lab/indexes/${enc(name)}?delete_documents=true`), true, seen[0].url);
      assert.equal(await page.locator("#index-pick").inputValue(), "other");
      assert.deepEqual(unexpected(), []);
    });

    // ------------------------------------------------------------ aliases
    await step("aliases: add lists it under the index with the note, and the alias searches like the index", async () => {
      await reset();
      await makeIndex("al1", ["al1:"]);
      await writeDocs("al1:", 2);
      await makeIndex("al2", ["al2:"]);
      await writeDocs("al2:", 3);
      await refresh();
      await pick("al1");
      assert.match(await text("#lab-alias-list"), /No alias from this page yet/);
      const seen = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await addAlias("live");
        await aliasShown("live");
      });
      assert.equal(seen.length, 1);
      assert.deepEqual(seen[0].body, { index: "al1", replace: false });
      assert.match(seen[0].url, /\/api\/lab\/aliases\/live$/);
      assert.deepEqual(await aliasRows(), [["live", "al1"]]);
      assert.match(await text('[data-alias="live"]'), /this index/);
      assert.equal(await page.locator("#lab-alias-name").inputValue(), "", "the field is cleared after an add");
      assert.match(await text("#lab-alias-note"), /only the aliases this page added or moved since it was opened/);
      assert.match(await text("#lab-alias-note"), /server cannot list aliases/);
      assert.ok((await toasts()).some((t) => /Added the alias live for al1/.test(t)));
      const found = await server("POST", "/api/lab/search", { index: "live", query: "*", limit: 100 });
      assert.equal(found.status, 200, JSON.stringify(found.json));
      assert.equal(found.json.documents.length, 2);
    });

    await step("aliases: adding the same name again shows the server's text and keeps one row and the typed name", async () => {
      const seen = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await addAlias("live");
        await errorBox().waitFor({ state: "visible" });
      });
      assert.equal(seen.length, 1);
      assert.match(await errorBox().innerText(), /AlreadyExists: .*exists/i);
      assert.deepEqual(await aliasRows(), [["live", "al1"]]);
      assert.equal(await page.locator("#lab-alias-name").inputValue(), "live");
      await page.fill("#lab-alias-name", "");
    });

    await step("aliases: Move here points it at another index, from the row and from the form", async () => {
      await pick("al2");
      assert.equal(await text('[data-alias="live"]').then((t) => /this index/.test(t)), false);
      const seen = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await (await rowButton("live", "move")).click();
        await page.waitForFunction(() => /this index/.test(document.querySelector('[data-alias="live"]')?.innerText || ""));
      });
      assert.deepEqual(seen[0].body, { index: "al2", replace: true });
      assert.deepEqual(await aliasRows(), [["live", "al2"]]);
      assert.equal(await errorBox().isVisible(), false, "the earlier error goes away");
      assert.equal((await server("POST", "/api/lab/search", { index: "live", query: "*", limit: 100 })).json.documents.length, 3);
      assert.equal(await (await rowButton("live", "move")), null, "no Move here for an alias already here");
      // An alias made elsewhere (not on this page's list) is moved through the form.
      assert.equal((await server("POST", "/api/lab/aliases/elsewhere", { index: "al1" })).status, 200);
      const form = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await addAlias("elsewhere", "#lab-alias-move");
        await aliasShown("elsewhere");
      });
      assert.deepEqual(form[0].body, { index: "al2", replace: true });
      assert.deepEqual(await aliasRows(), [["elsewhere", "al2"], ["live", "al2"]]);
      assert.ok((await toasts()).some((t) => /Alias elsewhere now points at al2/.test(t)));
      // The same button creates an alias that does not exist.
      await addAlias("fresh", "#lab-alias-move");
      await aliasShown("fresh");
      assert.equal(await errorBox().isVisible(), false);
      for (const a of ["elsewhere", "fresh", "live"]) await server("DELETE", `/api/lab/aliases/${a}`);
      await page.evaluate(() => { lab.aliases.clear(); labRenderAliases(); });
    });

    await step("aliases: Delete removes the row and the alias, and the focus goes to the name field", async () => {
      await addAlias("gone-soon");
      await aliasShown("gone-soon");
      const seen = await watching(method("DELETE", "/api/lab/aliases/"), async () => {
        await (await rowButton("gone-soon", "delete")).click();
        await aliasGone("gone-soon");
      });
      assert.equal(seen.length, 1);
      assert.match(seen[0].url, /\/api\/lab\/aliases\/gone-soon$/);
      assert.equal(await active(), "lab-alias-name");
      assert.equal((await server("DELETE", "/api/lab/aliases/gone-soon")).status >= 400, true, "the server has no such alias any more");
      assert.match(await text("#lab-alias-list"), /No alias from this page yet/);
    });

    await step("aliases: deleting one that is already gone shows the server's text and drops the row", async () => {
      await addAlias("vanishing");
      await aliasShown("vanishing");
      await server("DELETE", "/api/lab/aliases/vanishing");
      await (await rowButton("vanishing", "delete")).click();
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /NotFound|not found|does not exist/i);
      await aliasGone("vanishing");
      await page.fill("#lab-alias-name", "after");
      await page.locator("#lab-alias-add").click();
      await aliasShown("after");
      assert.equal(await errorBox().isVisible(), false);
      await (await rowButton("after", "delete")).click();
      await aliasGone("after");
    });

    await step("aliases: names with markup, unicode, slashes, percent, question marks and spaces round-trip", async () => {
      const names = ["<img src=x onerror=alert(1)>", "<b>bold</b>", "ünï 日本 😀", "a/b", "100%", "a?b#c", "a b", "q\"uote", "back\\slash", "...", "a+b", "%2e%2e", "x".repeat(150)];
      for (const name of names) {
        await addAlias(name);
        await aliasShown(name);
        assert.equal(await errorBox().isVisible(), false, `${name}: ${await errorBox().innerText()}`);
        assert.equal((await server("POST", "/api/lab/search", { index: name, query: "*", limit: 1 })).status, 200, name);
      }
      assert.equal((await aliasRows()).length, names.length);
      assert.deepEqual((await aliasRows()).map(([a]) => a).sort(), [...names].sort());
      assert.equal(await page.locator("#lab-alias-list img, #lab-alias-list b").count(), 0);
      const o = await overflowing();
      assert.equal(o.scroll <= 0, true, JSON.stringify(o));
      for (const name of names) {
        await (await rowButton(name, "delete")).click();
        await aliasGone(name);
        assert.equal(await errorBox().isVisible(), false, name);
      }
      assert.match(await text("#lab-alias-list"), /No alias from this page yet/);
      assert.deepEqual(unexpected(), []);
    });

    await step("aliases: ., .., blank and a bare space are refused in the form before any request", async () => {
      const seen = await watching(method("POST", "/api/lab/aliases/"), async () => {
        for (const [name, button] of [[".", "#lab-alias-add"], ["..", "#lab-alias-add"], ["..", "#lab-alias-move"], ["", "#lab-alias-add"], ["   ", "#lab-alias-move"]]) {
          await addAlias(name, button);
          const expected = name.trim() === "" ? /Give the alias a name/ : /cannot be \. or \.\./;
          assert.match(await text("#lab-alias-problem"), expected, JSON.stringify(name));
          assert.equal(await page.locator("#lab-alias-name").getAttribute("aria-invalid"), "true");
        }
        await page.waitForTimeout(150);
      });
      assert.deepEqual(seen, []);
      assert.equal(await page.locator("#lab-alias-list [data-alias]").count(), 0);
      // The note goes with the next good press.
      await addAlias("good");
      await aliasShown("good");
      assert.equal(await page.locator("#lab-alias-problem").isVisible(), false);
      assert.equal(await page.locator("#lab-alias-name").getAttribute("aria-invalid"), "false");
      // Blanks around the name are not part of it.
      await addAlias("  padded  ");
      await aliasShown("padded");
      for (const a of ["good", "padded"]) { await (await rowButton(a, "delete")).click(); await aliasGone(a); }
      // The route refuses them too, for any client.
      for (const name of [".", ".."]) {
        const direct = await rawPost(`/api/lab/aliases/${name}`, { index: "al1" });
        assert.equal(direct.status, 400, name);
        assert.match(direct.json.error, /cannot be \. or \.\./);
      }
    });

    await step("aliases: a name that is an index's name is refused by the server, with its text and no row", async () => {
      await addAlias("al2");
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /^\w+: /);
      assert.equal(await page.locator("#lab-alias-list [data-alias]").count(), 0);
      await page.fill("#lab-alias-name", "");
    });

    await step("aliases: the list survives index changes, Refresh and other sections, and says it is a list of this page", async () => {
      await addAlias("stay");
      await aliasShown("stay");
      await addAlias("also");
      await aliasShown("also");
      await pick("al1");
      assert.deepEqual(await aliasRows(), [["also", "al2"], ["stay", "al2"]], "sorted by name when none points here");
      await page.locator("#dataset-refresh").click();
      await settle();
      await page.locator("#tab-search").click();
      await page.locator("#tab-datasets").click();
      await page.locator("#tab-cluster").click();
      await page.locator("#tab-datasets").click();
      await settle();
      assert.deepEqual(await aliasRows(), [["also", "al2"], ["stay", "al2"]]);
      assert.match(await text("#lab-alias-note"), /since it was opened/);
      // An alias that points here goes first.
      await (await rowButton("stay", "move")).click();
      await page.waitForFunction(() => document.querySelector("#lab-alias-list [data-alias]")?.dataset.alias === "stay" && /this index/.test(document.querySelector("#lab-alias-list [data-alias]").innerText));
      assert.deepEqual(await aliasRows(), [["stay", "al1"], ["also", "al2"]]);
      // A reload starts the list over (the server keeps the aliases).
      await page.reload();
      await page.locator("#tab-datasets").click();
      await pick("al1");
      assert.equal(await page.locator("#lab-alias-list [data-alias]").count(), 0);
      await addAlias("stay");
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /AlreadyExists/);
      await server("DELETE", "/api/lab/aliases/stay");
      await server("DELETE", "/api/lab/aliases/also");
    });

    await step("aliases: dropping an index takes its aliases off the list and off the server, and no others", async () => {
      await makeIndex("tmp", ["tmp:"]);
      await refresh();
      await pick("al1");
      await addAlias("kept");
      await aliasShown("kept");
      await pick("tmp");
      for (const alias of ["dangling", "dangling2"]) {
        await addAlias(alias);
        await aliasShown(alias);
        assert.equal(await aliasSearch(alias), 200, "the alias works before the drop");
      }
      await openDrop();
      assert.match(await text("#confirm-text"), /its aliases are deleted with it/);
      await page.locator("#confirm-ok").click();
      await page.waitForFunction(() => !document.querySelector('#lab-index-list [data-index="tmp"]'));
      await settle();
      assert.equal(await errorBox().isVisible(), false);
      assert.deepEqual(await aliasRows(), [["kept", "al1"]]);
      for (const alias of ["dangling", "dangling2"]) {
        assert.equal(await aliasSearch(alias), 404, `${alias} is gone on the server`);
        assert.equal((await server("DELETE", `/api/lab/aliases/${alias}`)).status, 404, alias);
      }
      assert.equal(await aliasSearch("kept"), 200);
    });

    await step("aliases: an index made again under the name of a dropped one does not get the old alias back", async () => {
      await makeIndex("again", ["again:"]);
      await refresh();
      await pick("again");
      await addAlias("old");
      await aliasShown("old");
      // The refresh after the drop fails, so only the drop itself can have taken the alias off.
      await page.route("**/api/datasets", (route) => route.abort());
      await openDrop();
      await page.locator("#confirm-ok").click();
      await aliasGone("old");
      await settle();
      await page.unroute("**/api/datasets");
      await makeIndex("again", ["again:"]);
      await refresh();
      await pick("again");
      assert.equal(await errorBox().isVisible(), false);
      assert.deepEqual(await aliasRows(), [["kept", "al1"]]);
      assert.equal(await aliasSearch("again"), 200, "the new index is there");
      assert.equal(await aliasSearch("old"), 404, "the server has no such alias");
      // The name is free: adding it is not refused.
      await addAlias("old");
      await aliasShown("old");
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await aliasSearch("old"), 200);
    });

    await step("aliases: dropping an index that is already gone takes its aliases off the list", async () => {
      // "old" points at "again", which goes and comes back behind the page's drop: the 404 is answered
      // first, so the list read after it has the name again and cannot be what removes the alias.
      await server("DELETE", "/api/lab/indexes/again");
      let made = false;
      await page.route("**/api/datasets", async (route) => {
        if (!made) { made = true; await makeIndex("again", ["again:"]); }
        await route.continue();
      });
      await openDrop();
      await page.locator("#confirm-ok").click();
      await errorBox().waitFor({ state: "visible" });
      await settle();
      assert.match(await errorBox().innerText(), /NotFound|not found|does not exist/i);
      assert.equal(await page.locator('#lab-index-list [data-index="again"]').count(), 1);
      assert.deepEqual(await aliasRows(), [["kept", "al1"]]);
      assert.equal(await aliasSearch("old"), 404, "the server has no such alias");
      await page.unroute("**/api/datasets");
      await refresh();
    });

    await step("aliases: Refresh takes off the aliases of an index dropped behind the page", async () => {
      await pick("again");
      await addAlias("behind");
      await aliasShown("behind");
      await pick("al2");
      assert.equal((await server("DELETE", "/api/lab/indexes/again")).status, 200);
      assert.deepEqual(await aliasRows(), [["behind", "again"], ["kept", "al1"]], "the page cannot know yet");
      await refresh();
      assert.equal(await errorBox().isVisible(), false);
      assert.deepEqual(await aliasRows(), [["kept", "al1"]]);
      assert.equal(await aliasSearch("behind"), 404, "the server has no such alias");
      assert.equal(await page.locator("#index-pick").inputValue(), "al2");
      await (await rowButton("kept", "delete")).click();
      await aliasGone("kept");
      assert.equal(await errorBox().isVisible(), false);
      await pick("al1");
    });

    await step("aliases: a quick double press sends one request, and moving needs the chosen index", async () => {
      await slow("**/api/lab/aliases/**", "POST", 400);
      await page.fill("#lab-alias-name", "dbl");
      const seen = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await page.locator("#lab-alias-add").dblclick();
        await aliasShown("dbl");
        await settle();
      });
      assert.equal(seen.length, 1);
      assert.equal(await errorBox().isVisible(), false);
      assert.equal(await page.locator("#lab-alias-list [data-alias]").count(), 1);
      const moves = await watching(method("POST", "/api/lab/aliases/"), async () => {
        await pick("al2");
        const button = await rowButton("dbl", "move");
        await button.dblclick();
        await page.waitForFunction(() => /this index/.test(document.querySelector('[data-alias="dbl"]')?.innerText || ""));
        await settle();
      });
      assert.equal(moves.length, 1);
      await page.unroute("**/api/lab/aliases/**");
      await server("DELETE", "/api/lab/aliases/dbl");
    });

    // ------------------------------------------------------------ tag values
    await step("tag values: zero values say so, with no chips and no more button", async () => {
      await reset();
      await makeIndex("t0", ["none:"], [{ name: "description", type: "tag", separator: "|" }, { name: "title", type: "text" }, { name: "rating", type: "numeric" }]);
      await refresh();
      await pick("t0");
      assert.deepEqual(await page.locator("#lab-tags-fields [data-values]").evaluateAll((b) => b.map((x) => x.dataset.values)), ["description"], "text and numeric fields have no button");
      assert.equal(await page.locator("#lab-tags-result").isVisible(), false, "nothing is read until asked");
      await readTags("description");
      assert.equal(await text("#lab-tags-count"), "0 values");
      assert.match(await text("#lab-tags-result"), /No values yet/);
      assert.equal(await page.locator("#lab-tags-result .sl-value").count(), 0);
      assert.equal(await page.locator("#lab-tags-more").count(), 0);
      assert.equal(await errorBox().isVisible(), false);
    });

    await step("tag values: one value says value, and markup in it is only text", async () => {
      await makeIndex("t1v", ["one:"], [{ name: "description", type: "tag", separator: "|" }]);
      await writeDocs("one:", 1);
      await refresh();
      await pick("t1v");
      await readTags("description");
      assert.equal(await text("#lab-tags-count"), "1 value");
      const chips = await page.locator("#lab-tags-values .sl-value").allInnerTexts();
      assert.equal(chips.length, 1);
      assert.match(chips[0], /escaping check: <b>bold<\/b> & <script>x<\/script>/i);
      assert.equal(await page.locator("#lab-tags-result b, #lab-tags-result script").count(), 0);
      assert.equal(await page.locator("#lab-tags-more").count(), 0);
      assert.deepEqual(unexpected(), []);
    });

    await step("tag values: a long list is clipped with a count and shows more, then all", async () => {
      await makeIndex("tm", ["many:"], [{ name: "description", type: "tag", separator: "|" }]);
      await writeDocs("many:", 2000);
      await refresh();
      await pick("tm");
      const expected = (await server("GET", "/api/lab/indexes/tm/tags/description")).json.values;
      assert.ok(expected.length > 500, `only ${expected.length} distinct values`);
      await readTags("description");
      assert.equal(await text("#lab-tags-count"), `${expected.length.toLocaleString("en-US")} values`);
      assert.equal(await page.locator("#lab-tags-values .sl-value").count(), 100);
      assert.equal(await text("#lab-tags-clip"), `Showing 100 of ${expected.length.toLocaleString("en-US")}.`);
      assert.equal(await text("#lab-tags-more"), "Show 200 more");
      assert.deepEqual(await page.locator("#lab-tags-values .sl-value").evaluateAll((n) => n.slice(0, 3).map((x) => x.textContent)), expected.slice(0, 3));
      await page.locator("#lab-tags-more").click();
      assert.equal(await page.locator("#lab-tags-values .sl-value").count(), 300);
      assert.equal(await active(), "lab-tags-more", "the focus stays on the button");
      assert.equal(await text("#lab-tags-clip"), `Showing 300 of ${expected.length.toLocaleString("en-US")}.`);
      await page.locator("#lab-tags-all").click();
      assert.equal(await page.locator("#lab-tags-values .sl-value").count(), expected.length);
      assert.equal(await page.locator("#lab-tags-more").count(), 0);
      assert.equal(await page.locator("#lab-tags-all").count(), 0);
      assert.equal(await page.locator("#lab-tags-clip").count(), 0);
      // The list keeps its height: it scrolls inside, the page does not grow without end.
      const box = await page.locator("#lab-tags-values").evaluate((n) => ({ client: n.clientHeight, scroll: n.scrollHeight }));
      assert.ok(box.client <= 340 && box.scroll > box.client, JSON.stringify(box));
      const o = await overflowing();
      assert.equal(o.scroll <= 0, true, JSON.stringify(o));
    });

    await step("tag values: another index clears the list; reading again starts at the first chips", async () => {
      await pick("t1v");
      assert.equal(await page.locator("#lab-tags-result").isVisible(), false);
      await pick("tm");
      assert.equal(await page.locator("#lab-tags-result").isVisible(), false);
      await readTags("description");
      assert.equal(await page.locator("#lab-tags-values .sl-value").count(), 100);
    });

    await step("tag values: a quick double press reads once, and by keyboard the focus stays on the button", async () => {
      await slow("**/tags/**", "GET", 300);
      await pick("t1v");
      const seen = await watching(method("GET", "/tags/"), async () => {
        await page.locator('[data-values="description"]').dblclick();
        await page.waitForSelector("#lab-tags-count");
        await settle();
      });
      assert.equal(seen.length, 1);
      await pick("t0");
      await page.locator('[data-values="description"]').focus();
      await page.keyboard.press("Enter");
      await page.waitForSelector("#lab-tags-count");
      assert.equal(await page.evaluate(() => document.activeElement.dataset.values), "description");
      await page.unroute("**/tags/**");
    });

    await step("tag values: an index with no tag field says so and has no button", async () => {
      await makeIndex("notags", ["nt:"], [{ name: "title", type: "text" }, { name: "n", type: "numeric" }]);
      await refresh();
      await pick("notags");
      assert.equal(await page.locator("#lab-tags-fields [data-values]").count(), 0);
      assert.match(await text("#lab-tags-none"), /notags has no tag field/);
      // Adding one gives it its button without a reload.
      await addRows([{ name: "labels", type: "tag" }]);
      await page.locator("#lab-add-go").click();
      await page.waitForSelector('#lab-tags-fields [data-values="labels"]');
      assert.equal(await page.locator("#lab-tags-none").count(), 0);
      await readTags("labels");
      assert.equal(await text("#lab-tags-count"), "0 values");
    });

    await step("tag values: an index dropped behind the page gives the server's text in the error box", async () => {
      await pick("t0");
      await server("DELETE", "/api/lab/indexes/t0");
      await page.locator('[data-values="description"]').click();
      await errorBox().waitFor({ state: "visible" });
      assert.match(await errorBox().innerText(), /NotFound|not found|does not exist/i);
      assert.equal(await page.locator("#lab-tags-result").isVisible(), false);
      await refresh();
      await pick("t1v");
      assert.equal(await errorBox().isVisible(), false);
      await readTags("description");
      assert.equal(await text("#lab-tags-count"), "1 value");
    });

    await step("tag values: read before the documents are loaded, the card does not go on saying that there are none", async () => {
      await reset();
      await makeIndex("labels", ["labels:"], [{ name: "tags", type: "tag" }]);
      await refresh();
      await pick("labels");
      await readTags("tags");
      assert.match(await text("#lab-tags-result"), /No document has a value for tags/);
      await page.locator("#ds-sample-go").click();
      await page.waitForFunction(() => /^[1-9]/.test(document.querySelector("#lab-doc-count")?.innerText || ""));
      await settle();
      assert.doesNotMatch(await page.locator("#lab-tags-card").innerText(), /No document has a value for tags/);
    });

    // ------------------------------------------------------------ looks
    await step("a phone-width window: nothing scrolls sideways, with every card full", async () => {
      await reset();
      const longName = "an-index-with-a-very-long-name-that-has-no-break-" + "x".repeat(60);
      await makeIndex(longName, ["long:"], [{ name: "description", type: "tag", separator: "|" }, { name: "title", type: "text" }]);
      await writeDocs("long:", 300);
      await refresh();
      await pick(longName);
      await addAlias("y".repeat(120));
      await aliasShown("y".repeat(120));
      await addAlias("<b>weird</b> alias with spaces and ünï");
      await aliasShown("<b>weird</b> alias with spaces and ünï");
      await readTags("description");
      await page.locator("#lab-tags-more").click();
      await addRows([{ name: "f".repeat(80) }, { name: "t", type: "tag", options: ["case_sensitive"], separator: ";" }, { name: "w", type: "text", weight: "1.5" }]);
      await page.evaluate((n) => toast(`Added the alias ${"y".repeat(120)} for ${n}`), longName);
      for (const [width, height] of [[390, 800], [320, 700], [1440, 1000]]) {
        await page.setViewportSize({ width, height });
        await page.waitForTimeout(120);
        const o = await overflowing();
        assert.equal(o.scroll <= 0, true, `${width}px: ${JSON.stringify(o)}`);
        assert.deepEqual(o.out, [], `${width}px`);
        const toastsOut = await page.evaluate(() => [...document.querySelectorAll(".toast")].filter((t) => t.getBoundingClientRect().right > document.documentElement.clientWidth + 1 || t.scrollWidth > t.clientWidth + 1).map((t) => t.textContent.slice(0, 30)));
        assert.deepEqual(toastsOut, [], `${width}px: a toast runs out of the window`);
      }
      await page.setViewportSize({ width: 390, height: 800 });
      await openDrop();
      const dialog = await page.locator("#confirm").evaluate((d) => { const r = d.getBoundingClientRect(); return { left: r.left, right: r.right, w: document.documentElement.clientWidth }; });
      assert.ok(dialog.left >= 0 && dialog.right <= dialog.w, JSON.stringify(dialog));
      await page.keyboard.press("Escape");
      await page.locator("#lab-add-card").scrollIntoViewIfNeeded();
      await shot("phone");
      await page.setViewportSize({ width: 1440, height: 1000 });
    });

    await step("light and dark mode: the manage cards, the chips, the aliases and the dialog read at 4.5:1 or more", async () => {
      const probe = () => page.evaluate(() => {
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
        const selectors = [
          "#lab-tags-card .card-title", "#lab-tags-card .hint", ".sl-tag-field strong", ".sl-tag-field .btn", ".sl-tag-field.on strong", ".sl-type", "#lab-tags-count", ".sl-tags-head strong",
          ".sl-value", ".sl-values-more .hint", ".sl-values-more .btn",
          "#lab-add-card .card-title", "#lab-add-card .hint", ".sl-for", "#lab-add-card label", "#lab-add-card .sl-field-opts label", "#lab-add-problem", "#lab-add-card .btn:not(.primary)",
          "#lab-alias-card .card-title", "#lab-alias-card .hint", "#lab-alias-card label", ".sl-alias-name", ".sl-arrow", ".sl-alias-target", ".sl-here", ".sl-alias-row .btn:not(.danger)", ".sl-alias-row .btn.danger", "#lab-alias-note", "#lab-alias-problem", "#lab-alias-move",
          "#lab-drop", "#lab-definition .sl-def-head h4", "#lab-def-fields .sl-new td",
          "#confirm h2", "#confirm p", ".confirm-option", "#confirm-cancel", "#confirm-ok",
        ];
        const out = [];
        for (const selector of selectors) {
          for (const node of document.querySelectorAll(selector)) {
            if (node.offsetParent === null && !node.closest("dialog[open]")) continue;
            if (!node.textContent.trim()) continue;
            const style = getComputedStyle(node);
            if (style.backgroundImage !== "none") continue;
            const back = background(node);
            const fg = over(parse(style.color), back);
            const [a, b] = [lum(fg), lum(back)];
            out.push({ what: `${selector} "${node.textContent.trim().slice(0, 18)}"`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
            break;
          }
        }
        for (const [selector, pseudo] of [["#lab-alias-name", "::placeholder"]]) {
          const node = document.querySelector(selector);
          if (!node || node.offsetParent === null) continue;
          const back = background(node);
          const [a, b] = [lum(over(parse(getComputedStyle(node, pseudo).color), back)), lum(back)];
          out.push({ what: `${selector} ${pseudo}`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
        }
        return out;
      });
      const primary = () => page.evaluate(() => {
        const canvas = document.createElement("canvas");
        canvas.width = canvas.height = 1;
        const g2d = canvas.getContext("2d", { willReadFrequently: true });
        const rgb = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2]]; };
        const lum = ([r, g, b]) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b); };
        const root = getComputedStyle(document.documentElement);
        const out = [];
        for (const id of ["lab-add-go", "lab-alias-add"]) {
          const text = rgb(getComputedStyle(document.getElementById(id)).color);
          for (const name of ["--accent", "--accent-2"]) {
            const [a, b] = [lum(text), lum(rgb(root.getPropertyValue(name).trim()))];
            out.push({ what: `${id} on ${name}`, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 });
          }
        }
        return out;
      });
      await reset();
      await makeIndex("docs", ["doc:"], [{ name: "title", type: "text" }, { name: "tags", type: "tag", separator: "," }, { name: "price", type: "numeric" }]);
      await writeDocs("doc:", 200);
      await makeIndex("other", ["o:"]);
      await refresh();
      for (const mode of ["light", "dark"]) {
        await page.emulateMedia({ colorScheme: mode });
        await pick("docs");
        await page.evaluate(() => { lab.aliases.clear(); labRenderAliases(); });
        await addAlias(`first-${mode}`);
        await aliasShown(`first-${mode}`);
        await pick("other");
        await addAlias(`second-${mode}`);
        await aliasShown(`second-${mode}`);
        await pick("docs");
        await readTags("tags");
        await addRows([{ name: "views", type: "numeric", options: ["sortable"] }]);
        await page.locator("#lab-add-go").click();
        await page.waitForSelector('#lab-def-fields tr[data-field="views"]');
        // The state with a refused add and an alias problem.
        await addAlias("..");
        await page.locator('#lab-add-fields [data-f="name"]').fill("");
        await page.locator("#lab-add-go").click();
        const looks = { cards: await probe(), buttons: await primary() };
        assert.ok(looks.cards.length >= 25, `${mode}: too few elements probed: ${looks.cards.length}\n${looks.cards.map((r) => r.what).join("\n")}`);
        assert.deepEqual([...looks.cards, ...looks.buttons].filter((r) => r.ratio < 4.5), [], `low contrast in ${mode} mode`);
        await page.evaluate(() => window.scrollTo(0, 0));
        await shot(`${mode}`);
        // The dialog, with its extra choice.
        await openDrop();
        await page.locator("#confirm-check").check();
        const dialog = await probe();
        assert.ok(dialog.some((r) => r.what.startsWith("#confirm h2")), "the dialog was probed");
        assert.deepEqual(dialog.filter((r) => r.ratio < 4.5), [], `low contrast in the ${mode} dialog`);
        await shot(`${mode}-dialog`);
        await page.keyboard.press("Escape");
        await page.locator('#lab-add-fields [data-remove="1"]').click().catch(() => {});
      }
      await page.emulateMedia({ colorScheme: "light" });
    });
  } finally {
    await browser.close();
    child.kill();
  }
  assert.deepEqual(unexpected(), [], `browser problems:\n${unexpected().join("\n")}`);
  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} steps FAILED:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} steps passed; screenshots in ${SHOTS}`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
