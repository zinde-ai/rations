// Edge-case browser test of the Search lab page (indexes section): hostile and odd names, big
// forms, many indexes, repeated clicks, indexes that vanish, keyboard use, dark mode, a phone-width
// window. It starts its own playground (fresh, no indexes), so it does not depend on the order of
// the steps in `ui.test.cjs`. Run it with `ui-test/run.sh` (which runs both files).
//
// Environment: PLAYGROUND_BIN (path of the browser_test_cluster example binary), SHOTS (screenshot directory).
"use strict";

const { spawn } = require("node:child_process");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const http = require("node:http");
const path = require("node:path");
const { chromium } = require("playwright");
const { offered, pickIndex } = require("./picker.cjs");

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
  const shot = (name) => page.screenshot({ path: path.join(SHOTS, `lab-edge-${name}.png`) });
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
  const makeIndex = async (name, fields) => {
    const made = await server("POST", "/api/lab/indexes", { name, prefixes: [`${name}:`], fields: fields || [{ name: "title", type: "text" }] });
    assert.equal(made.status, 201, JSON.stringify(made.json));
  };
  // Drops an index by name. A name of dots only has to travel as `%2E` and a URL parser would resolve
  // it away, so that call goes out as a raw HTTP request that keeps the path as written.
  const dropOne = (name) => {
    if (!/^\.+$/.test(name)) return server("DELETE", `/api/lab/indexes/${encodeURIComponent(name)}`);
    return new Promise((resolve, reject) => {
      const target = new URL(url);
      const request = http.request({ host: target.hostname, port: target.port, method: "DELETE", path: `/api/lab/indexes/${name.replace(/\./g, "%2E")}`, headers: { "x-playground": "1" } }, (response) => {
        response.resume();
        response.on("end", () => resolve(response.statusCode));
      });
      request.on("error", reject);
      request.end();
    });
  };
  const dropAll = async () => {
    for (const name of (await server("GET", "/api/lab/indexes")).json.names) await dropOne(name);
    assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names, [], "the test could not empty the server");
  };
  const refresh = async () => {
    await page.locator("#dataset-refresh").click();
    await page.evaluate(() => picked.reading);
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(150);
  };
  // Opens the lab and waits for its first list.
  const openLab = async () => {
    await page.locator("#tab-datasets").click();
    await page.waitForFunction(() => document.querySelector("#dataset-count")?.innerText !== "");
  };
  // Fills row `i` (0-based) of the create form, adding rows when needed.
  const fillRow = async (i, name, type) => {
    while ((await page.locator("#lab-fields .sl-field").count()) <= i) await page.locator("#lab-field-add").click();
    const row = page.locator("#lab-fields .sl-field").nth(i);
    await row.locator('[data-f="name"]').fill(name);
    if (type) await row.locator('[data-f="type"]').selectOption(type);
  };
  // Resets the create form to one empty row.
  const clearForm = async () => {
    await page.fill("#ds-new-name", "");
    await page.fill("#ds-new-prefixes", "");
    await page.fill("#ds-new-filter", "");
    while ((await page.locator("#lab-fields .sl-field").count()) > 1) await page.locator('#lab-fields [data-remove="1"]').click();
    await page.locator('#lab-fields [data-f="name"]').fill("");
    await page.locator('#lab-fields [data-f="alias"]').fill("");
    await page.locator('#lab-fields [data-f="type"]').selectOption("text");
  };
  const horizontalScroll = () => page.evaluate(() => ({
    doc: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    body: document.body.scrollWidth - document.documentElement.clientWidth,
  }));
  // The elements of the lab page whose box sticks out of the window on the right.
  const overflowing = () => page.evaluate(() => {
    const limit = document.documentElement.clientWidth;
    return [...document.querySelectorAll("#lab-pages *, #picker-bar *")]
      .filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
      .slice(0, 5)
      .map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className} right=${Math.round(n.getBoundingClientRect().right)} limit=${limit}`);
  });

  try {
    await page.goto(url);
    await openLab();
    // These steps are about the index; other tests write rows with it.
    await page.fill("#ds-new-count", "0");

    // ------------------------------------------------------------ hostile and odd text
    const EVIL = '<img src=x onerror="window.__xss=1">';
    await step("html and script in index, prefix, filter, field and alias names stay text", async () => {
      await clearForm();
      await page.fill("#ds-new-name", EVIL);
      await page.fill("#ds-new-prefixes", '<script>window.__xss=2</script>:\n"quoted\' & </script>:');
      await page.fill("#ds-new-filter", "@a > 0");
      await fillRow(0, '<b onmouseover="window.__xss=4">title</b>', "text");
      await page.locator('#lab-fields [data-f="alias"]').fill("</script><i>al'\"ias</i>");
      await page.locator("#lab-fields .sl-field").nth(0).locator('[data-f="sortable"]').check();
      await page.locator("#ds-new-go").click();
      await page.waitForFunction((name) => document.querySelector("#index-pick")?.value === name, EVIL);
      await page.waitForSelector("#lab-def-fields");
      assert.equal(await page.evaluate(() => window.__xss), undefined, "script ran");
      assert.equal(await page.locator("#lab-definition h4").innerText(), EVIL);
      assert.equal(await page.locator("#index-pick option").first().innerText(), EVIL);
      assert.equal(await page.locator('#lab-index-list .sl-index strong').first().innerText(), EVIL);
      assert.equal(await page.evaluate(() => document.querySelectorAll("#lab-pages img, #lab-pages svg, #lab-pages i, #lab-pages b[onmouseover], #lab-pages script").length), 0);
      const text = await page.locator("#lab-definition").innerText();
      assert.ok(text.includes('<script>window.__xss=2</script>:'), text);
      assert.ok(text.includes("</script>:"), text);
      assert.ok(text.includes("@a > 0"), text);
      assert.ok(text.includes('<b onmouseover="window.__xss=4">title</b>'), text);
      assert.ok(text.includes("</script><i>al'\"ias</i>"), text);
      // The toast carries the name too.
      assert.equal(await page.evaluate(() => document.querySelectorAll("#toasts img").length), 0);
      // The list item can be selected again by clicking it.
      await page.locator("#lab-index-list .sl-index").first().click();
      assert.equal(await page.locator("#lab-definition h4").innerText(), EVIL);
      await shot("evil");
    });

    await step("unicode names (accents, CJK, emoji, right-to-left) round-trip", async () => {
      await clearForm();
      const name = "índice-日本語-🚀-שלום";
      await page.fill("#ds-new-name", name);
      await page.fill("#ds-new-prefixes", "документ:");
      await fillRow(0, "заголовок-标题-🚀", "tag");
      await page.locator('#lab-fields [data-f="alias"]').fill("ürün");
      await page.locator("#ds-new-go").click();
      await page.waitForFunction((n) => document.querySelector("#index-pick")?.value === n, name);
      await page.waitForSelector('#lab-def-fields tr[data-field="заголовок-标题-🚀"]');
      const text = await page.locator("#lab-definition").innerText();
      assert.ok(text.includes("документ:") && text.includes("ürün") && text.includes("tag"), text);
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction((n) => document.querySelector("#lab-definition h4")?.innerText === n, name);
    });

    await step("names with slash, question mark, hash, percent and spaces can be read back", async () => {
      await clearForm();
      const name = "a/b?c#d%e f";
      await page.fill("#ds-new-name", name);
      await fillRow(0, "x", "text");
      await page.locator("#ds-new-go").click();
      await page.waitForFunction((n) => document.querySelector("#lab-definition h4")?.innerText === n, name);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      await page.waitForSelector("#lab-def-fields");
    });

    await step("an index named . or .. is refused before any request, and by the server with its own text", async () => {
      // A browser resolves these path segments away, so such an index could not be read back.
      const calls = [];
      const watch = (r) => { if (r.method() === "POST" && r.url().includes("/api/lab/indexes")) calls.push(r.url()); };
      page.on("request", watch);
      try {
        for (const name of ["..", "."]) {
          await clearForm();
          await page.fill("#ds-new-name", name);
          await fillRow(0, "x", "text");
          await page.locator("#ds-new-go").click();
          assert.match(await page.locator("#ds-new-problem").innerText(), /cannot be \. or \.\./, `index "${name}"`);
          assert.equal(await page.locator("#ds-new-go").isDisabled(), false);
        }
        await page.waitForTimeout(150);
      } finally {
        page.off("request", watch);
      }
      assert.deepEqual(calls, [], "the form sent a request for a refused name");
      for (const name of ["..", "."]) {
        const made = await server("POST", "/api/lab/indexes", { name, prefixes: [], fields: [{ name: "x", type: "text" }] });
        assert.equal(made.status, 400, JSON.stringify(made.json));
        assert.equal(made.json.error, "InvalidArgument: an index name cannot be . or ..");
      }
      assert.deepEqual((await server("GET", "/api/lab/indexes")).json.names.filter((n) => /^\.+$/.test(n)), []);
    });
    await clearForm();
    await page.fill("#ds-new-name", "");
    await refresh();

    await step("a very long name and field name do not widen the page (desktop)", async () => {
      await clearForm();
      const name = "n".repeat(300);
      await page.fill("#ds-new-name", name);
      await fillRow(0, "f".repeat(300), "text");
      await page.locator('#lab-fields [data-f="alias"]').fill("a".repeat(300));
      await page.fill("#ds-new-prefixes", `${"p".repeat(300)}:`);
      await page.locator("#ds-new-go").click();
      await page.waitForFunction((n) => document.querySelector("#index-pick")?.value === n, name);
      await page.waitForSelector("#lab-def-fields");
      assert.deepEqual(await overflowing(), [], "elements stick out of the window");
      const scroll = await horizontalScroll();
      assert.ok(scroll.doc <= 0 && scroll.body <= 0, `page scrolls sideways by ${JSON.stringify(scroll)}`);
      await shot("long-desktop");
    });

    await step("the same long names fit a 390 px window", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 } });
      const small = await phone.newPage();
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      try {
        await small.goto(`${url}#datasets`);
        await small.waitForSelector("#lab-index-list .sl-index");
        await small.locator(`#lab-index-list .sl-index[data-index="${"n".repeat(300)}"]`).click();
        await small.waitForSelector("#lab-def-fields");
        const sideways = (scope) => small.evaluate((within) => {
          const limit = document.documentElement.clientWidth;
          return {
            scroll: document.documentElement.scrollWidth - limit,
            out: [...document.querySelectorAll(within)]
              .filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
              .slice(0, 6).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className} right=${Math.round(n.getBoundingClientRect().right)}`),
          };
        }, scope);
        const issues = [];
        // `scope` limits which boxes are listed; the page's own sideways scroll is always reported.
        const expectFit = async (what, scope = "#lab-pages *") => { const got = await sideways(scope); if (got.out.length || (scope === "#lab-pages *" && got.scroll !== 0)) issues.push(`${what}: ${JSON.stringify(got)}`); };
        await expectFit("long names, list and definition");
        // The form with several rows of every type.
        for (let i = 0; i < 4; i++) await small.locator("#lab-field-add").click();
        const rows = small.locator("#lab-fields .sl-field");
        for (const [i, type] of ["text", "tag", "numeric", "text", "tag"].entries()) {
          await rows.nth(i).locator('[data-f="type"]').selectOption(type);
          await rows.nth(i).locator('[data-f="name"]').fill(`field-${i}-${"x".repeat(60)}`);
        }
        await expectFit("create form with five rows", "#ds-new-form, #ds-new-form *");
        // The error box with a very long text.
        await small.fill("#ds-new-count", "0");
        await small.fill("#ds-new-name", "dup-long");
        await small.locator("#lab-fields .sl-field").nth(1).locator('[data-f="name"]').fill(`field-0-${"x".repeat(60)}`);
        await small.locator("#ds-new-go").click();
        await small.waitForSelector("#lab-section-indexes .sl-error:not([hidden])");
        await expectFit("error box", "#lab-section-indexes .sl-error");
        await small.screenshot({ path: path.join(SHOTS, "lab-edge-phone.png"), fullPage: true });
        assert.deepEqual(smallProblems.filter((p) => !/Failed to load resource/.test(p)), []);
        assert.deepEqual(issues, []);
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ big form
    await step("fifty field rows: removing rows from the middle keeps the others (names, types, options) and renumbers", async () => {
      await dropAll();
      await refresh();
      await clearForm();
      const types = ["text", "tag", "numeric"];
      for (let i = 0; i < 50; i++) await fillRow(i, `f${i + 1}`, types[i % 3]);
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 50);
      // Tick "sortable" on row 30 (a tag... 30 % 3 == 0 -> text) and on row 11.
      await page.locator("#lab-fields .sl-field").nth(29).locator('[data-f="sortable"]').check();
      await page.locator("#lab-fields .sl-field").nth(10).locator('[data-f="sortable"]').check();
      // Remove row 25, then row 10, then the first and the last.
      await page.locator('#lab-fields [data-remove="25"]').click();
      await page.locator('#lab-fields [data-remove="10"]').click();
      await page.locator('#lab-fields [data-remove="1"]').click();
      await page.locator('#lab-fields [data-remove="47"]').click();
      const rows = await page.evaluate(() => [...document.querySelectorAll("#lab-fields .sl-field")].map((r) => ({
        n: r.querySelector(".step-no").textContent,
        name: r.querySelector('[data-f="name"]').value,
        type: r.querySelector('[data-f="type"]').value,
        sortable: r.querySelector('[data-f="sortable"]').checked,
        label: r.querySelector("[data-remove]").getAttribute("aria-label"),
      })));
      assert.equal(rows.length, 46);
      assert.deepEqual(rows.map((r) => r.n), Array.from({ length: 46 }, (_, i) => String(i + 1)));
      const kept = [...Array(50).keys()].map((i) => i + 1).filter((n) => ![25, 10, 1, 50].includes(n));
      assert.deepEqual(rows.map((r) => r.name), kept.map((n) => `f${n}`));
      assert.deepEqual(rows.map((r) => r.type), kept.map((n) => ["text", "tag", "numeric"][(n - 1) % 3]));
      assert.deepEqual(rows.filter((r) => r.sortable).map((r) => r.name), ["f11", "f30"]);
      assert.equal(rows[0].label, "Remove field 1");
      await page.fill("#ds-new-name", "wide");
      await page.locator("#ds-new-go").click();
      await page.waitForSelector("#lab-def-fields");
      assert.match(await page.locator("#lab-definition").innerText(), /fields \(46\)/i);
      assert.equal(await page.locator("#lab-def-fields tbody tr").count(), 46);
      assert.equal(await page.locator('#lab-def-fields tr[data-field="f25"]').count(), 0);
      assert.match(await page.locator('#lab-def-fields tr[data-field="f30"]').innerText(), /sortable/);
      assert.doesNotMatch(await page.locator('#lab-def-fields tr[data-field="f31"]').innerText(), /sortable/);
      await shot("wide");
    });

    await step("every option of every field type reaches the server and comes back as a chip", async () => {
      await clearForm();
      await page.fill("#ds-new-name", "opts");
      await fillRow(0, "t", "text");
      await fillRow(1, "g", "tag");
      await fillRow(2, "n", "numeric");
      const row = (i) => page.locator("#lab-fields .sl-field").nth(i);
      for (const key of ["sortable", "no_stem", "with_suffix_trie"]) await row(0).locator(`[data-f="${key}"]`).check();
      await row(0).locator('[data-f="weight"]').fill("2.5");
      for (const key of ["sortable", "case_sensitive"]) await row(1).locator(`[data-f="${key}"]`).check();
      await row(1).locator('[data-f="separator"]').fill(";");
      await row(2).locator('[data-f="sortable"]').check();
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-def-fields tr[data-field="n"]');
      const text = (name) => page.locator(`#lab-def-fields tr[data-field="${name}"]`).innerText();
      const t = await text("t");
      for (const word of ["sortable", "no stemming", "suffix search", "weight 2.5"]) assert.match(t, new RegExp(word), t);
      const g = await text("g");
      for (const word of ["sortable", "case sensitive", "separator “;”"]) assert.match(g, new RegExp(word), g);
      assert.match(await text("n"), /sortable/);
      // The raw definition has the same facts (what the page shows is what the server holds).
      const raw = (await server("GET", "/api/lab/indexes/opts")).json;
      assert.equal(raw.fields.find((f) => f.name === "t").weight, 2.5);
      assert.equal(raw.fields.find((f) => f.name === "g").separator, ";");
    });

    await step("a field type change keeps the name and the options that still apply, and the keyboard can walk the types", async () => {
      await clearForm();
      await fillRow(0, "kept", "text");
      const row = page.locator("#lab-fields .sl-field").first();
      await row.locator('[data-f="sortable"]').check();
      await row.locator('[data-f="type"]').selectOption("tag");
      assert.equal(await row.locator('[data-f="name"]').inputValue(), "kept");
      assert.equal(await row.locator('[data-f="sortable"]').isChecked(), true);
      await row.locator('[data-f="type"]').selectOption("text");
      // With the keyboard: focus the select and press the arrow key twice (text -> tag -> numeric).
      await page.locator('#lab-fields [data-f="type"]').focus();
      await page.keyboard.press("ArrowDown");
      await page.keyboard.press("ArrowDown");
      assert.equal(await page.locator('#lab-fields [data-f="type"]').inputValue(), "numeric", "the arrow keys stopped at the first change (the select was rebuilt and lost the focus)");
      assert.equal(await page.evaluate(() => document.activeElement?.getAttribute("data-f")), "type", "the focus left the select");
    });

    await step("a weight that is not a plain number is refused before any request", async () => {
      await clearForm();
      await page.fill("#ds-new-name", "w");
      await fillRow(0, "t", "text");
      const calls = [];
      const watch = (r) => { if (r.method() === "POST" && r.url().includes("/api/lab/indexes")) calls.push(r.url()); };
      page.on("request", watch);
      await page.locator('#lab-fields [data-f="weight"]').fill("-1");
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /weight/i);
      await page.locator('#lab-fields [data-f="weight"]').fill("");
      await page.fill("#ds-new-name", "   ");
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /name/i);
      await fillRow(0, "   ", "text");
      await page.fill("#ds-new-name", "w");
      await page.locator("#ds-new-go").click();
      assert.match(await page.locator("#ds-new-problem").innerText(), /Field 1 needs a name/);
      await page.waitForTimeout(150);
      page.off("request", watch);
      assert.deepEqual(calls, []);
    });

    // ------------------------------------------------------------ server errors
    await step("a server error with a very long message is shown whole, wrapped, and the form keeps the input", async () => {
      await clearForm();
      const long = "z".repeat(3000);
      await page.fill("#ds-new-name", "longerr");
      await fillRow(0, long, "text");
      await fillRow(1, long, "tag");
      await page.locator("#ds-new-go").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      const shown = await box.innerText();
      assert.ok(shown.includes(long), "the server text was cut");
      assert.match(shown, /Duplicate field/);
      const size = await box.evaluate((n) => ({ w: n.getBoundingClientRect().width, parent: n.parentElement.getBoundingClientRect().width, sw: n.scrollWidth, cw: n.clientWidth }));
      assert.ok(size.w <= size.parent + 1 && size.sw <= size.cw + 1, `the error box overflows: ${JSON.stringify(size)}`);
      assert.deepEqual(await overflowing(), []);
      assert.equal(await page.locator("#ds-new-name").inputValue(), "longerr");
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 2);
      assert.equal(await page.locator("#ds-new-go").isDisabled(), false, "the Create button stays disabled after an error");
      await shot("long-error");
      // The next good call clears the box.
      await page.locator('#lab-fields [data-remove="2"]').click();
      await page.locator('#lab-fields [data-f="name"]').fill("title");
      await page.locator("#ds-new-go").click();
      await page.waitForFunction(() => document.querySelector("#lab-section-indexes .sl-error").hidden);
    });

    await step("a duplicate name differing only in case or by surrounding blanks is judged by the server, with its text", async () => {
      await clearForm();
      await page.fill("#ds-new-name", "  wide  ");
      await fillRow(0, "x", "text");
      await page.locator("#ds-new-go").click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /already exists/i);
    });

    // ------------------------------------------------------------ repeated clicks
    await step("double-clicking Create sends one request", async () => {
      await clearForm();
      await dropAll();
      await refresh();
      const posts = [];
      page.on("request", (r) => { if (r.method() === "POST" && r.url().endsWith("/api/lab/indexes")) posts.push(Date.now()); });
      // The server answers slowly, so the second click lands while the first call is open.
      await page.route("**/api/lab/indexes", async (route) => {
        if (route.request().method() === "POST") await new Promise((r) => setTimeout(r, 400));
        await route.continue();
      });
      await page.fill("#ds-new-name", "dbl");
      await fillRow(0, "title", "text");
      await page.locator("#ds-new-go").dblclick();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="dbl"]');
      await page.waitForTimeout(700);
      assert.equal(posts.length, 1, `${posts.length} requests for one double-click`);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false, "the second request failed with 'already exists'");
      assert.equal(await page.locator("#ds-new-go").isDisabled(), false);
      await page.unroute("**/api/lab/indexes");
    });

    await step("pressing Enter twice quickly in the form sends one request", async () => {
      const posts = [];
      const watch = (r) => { if (r.method() === "POST" && r.url().endsWith("/api/lab/indexes")) posts.push(1); };
      page.on("request", watch);
      await page.route("**/api/lab/indexes", async (route) => {
        if (route.request().method() === "POST") await new Promise((r) => setTimeout(r, 400));
        await route.continue();
      });
      await clearForm();
      await page.fill("#ds-new-name", "enter2");
      await fillRow(0, "title", "text");
      await page.locator("#ds-new-name").focus();
      await page.keyboard.press("Enter");
      await page.keyboard.press("Enter");
      await page.waitForSelector('#lab-index-list .sl-index[data-index="enter2"]');
      await page.waitForTimeout(700);
      page.off("request", watch);
      await page.unroute("**/api/lab/indexes");
      assert.equal(posts.length, 1, `${posts.length} requests for two Enter presses`);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
    });

    // ------------------------------------------------------------ keyboard
    await step("Tab walks the create form in reading order and Enter in a text box submits it", async () => {
      await clearForm();
      await page.locator("#ds-new-name").focus();
      const order = [];
      const here = () => page.evaluate(() => {
        const a = document.activeElement;
        return a.id || a.closest("summary")?.parentNode.id || a.getAttribute("data-f") || (a.hasAttribute("data-remove") ? "remove" : a.tagName.toLowerCase());
      });
      order.push(await here());
      for (let i = 0; i < 19; i++) { await page.keyboard.press("Tab"); order.push(await here()); }
      // name, prefixes, filter, then the row (name, alias, type, remove, options...), add, the closed list of analyzers, the sample rows, create.
      assert.deepEqual(order.slice(0, 9), ["ds-new-name", "ds-new-prefixes", "ds-new-filter", "ds-new-priority", "name", "alias", "type", "remove", "sortable"], order.join(","));
      const add = order.indexOf("lab-field-add");
      const go = order.indexOf("ds-new-go");
      // No prefix means every hash, so the rows need a prefix of their own; with 0 rows it is not there.
      assert.ok(add > 7, order.join(","));
      assert.deepEqual(order.slice(add + 1, go), ["ds-new-analyzers", "ds-new-count", "ds-new-seed"], order.join(","));
      // Enter in the name box with an empty form asks for the missing parts and sends nothing.
      await page.locator("#ds-new-name").focus();
      await page.keyboard.press("Enter");
      assert.match(await page.locator("#ds-new-problem").innerText(), /name/i);
      // Enter in the textarea is a new line, not a submit.
      await page.fill("#ds-new-name", "kb");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "kb:", "the prefix follows the name");
      await page.fill("#ds-new-prefixes", "");
      await page.locator("#ds-new-prefixes").focus();
      await page.keyboard.type("kb:");
      await page.keyboard.press("Enter");
      await page.keyboard.type("kb2:");
      assert.equal(await page.locator("#ds-new-prefixes").inputValue(), "kb:\nkb2:");
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="kb"]').count(), 0, "Enter in the textarea submitted the form");
      // Enter in a field-name box submits a valid form.
      await page.locator('#lab-fields [data-f="name"]').fill("title");
      await page.keyboard.press("Enter");
      await page.waitForSelector('#lab-index-list .sl-index[data-index="kb"]');
      await page.waitForFunction(() => /kb:/.test(document.querySelector('#lab-index-list .sl-index[data-index="kb"]').innerText));
    });

    await step("the buttons of the form do not submit it, and a list item can be chosen with the keyboard", async () => {
      await clearForm();
      const before = await page.locator("#lab-index-list .sl-index").count();
      await page.locator("#lab-field-add").focus();
      await page.keyboard.press("Enter");
      await page.keyboard.press("Space");
      assert.equal(await page.locator("#lab-fields .sl-field").count(), 3);
      assert.equal(await page.locator("#ds-new-problem").isVisible(), false, "a button submitted the form");
      assert.equal(await page.locator("#lab-index-list .sl-index").count(), before);
      await page.locator('#lab-index-list .sl-index[data-index="dbl"]').focus();
      await page.keyboard.press("Enter");
      assert.equal(await page.locator("#index-pick").inputValue(), "dbl");
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="dbl"]').getAttribute("aria-pressed"), "true");
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="kb"]').getAttribute("aria-pressed"), "false");
      // The picker with the keyboard.
      await page.locator("#dataset-pick").focus();
      await page.keyboard.press("ArrowDown");
      const picked = await page.locator("#index-pick").inputValue();
      await page.waitForFunction((n) => document.querySelector("#lab-definition h4")?.innerText === n, picked);
    });

    await step("removing a field row with the keyboard leaves the focus in the form", async () => {
      await clearForm();
      await fillRow(0, "a", "text");
      await fillRow(1, "b", "text");
      await page.locator('#lab-fields [data-remove="1"]').focus();
      await page.keyboard.press("Enter");
      const where = await page.evaluate(() => {
        const a = document.activeElement;
        return a === document.body ? "body" : (a.closest("#ds-new-form") ? "form" : "elsewhere");
      });
      assert.equal(where, "form", "the focus fell to the page body after removing a row");
    });

    // ------------------------------------------------------------ many indexes and vanishing ones
    await step("thirty indexes: one list, one picker, sorted, counted, and each definition read once", async () => {
      await dropAll();
      for (let i = 30; i >= 1; i--) await makeIndex(`m${String(i).padStart(2, "0")}`, [{ name: "t", type: "text" }]);
      const gets = [];
      const watch = (r) => { if (r.method() === "GET" && /\/api\/lab\/indexes/.test(r.url())) gets.push(new URL(r.url()).pathname); };
      page.on("request", watch);
      await refresh();
      await page.waitForFunction(() => document.querySelectorAll("#lab-index-list .sl-index").length === 30);
      await page.waitForFunction(() => !/…/.test(document.querySelector("#lab-index-list").innerText));
      page.off("request", watch);
      assert.equal(await page.locator("#dataset-count").innerText(), "30 indexes");
      assert.equal(await page.locator("#dataset-pick option").count(), 30);
      const names = await page.locator("#dataset-pick option").allInnerTexts();
      assert.deepEqual(names, [...names].sort());
      assert.equal(await page.locator("#index-pick").inputValue(), "m01");
      // list + 30 definitions + the chosen one's own read; not a read per click or per render.
      assert.ok(gets.length <= 32, `${gets.length} reads for one refresh: ${gets.slice(0, 5).join(" ")}...`);
      await page.locator('#lab-index-list .sl-index[data-index="m17"]').click();
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.innerText === "m17");
      await shot("many");
    });

    await step("switching quickly between indexes ends on the last one chosen", async () => {
      await page.route("**/api/lab/indexes/m05", async (route) => { await new Promise((r) => setTimeout(r, 500)); await route.continue(); });
      await page.locator('#lab-index-list .sl-index[data-index="m05"]').click();
      await page.locator('#lab-index-list .sl-index[data-index="m06"]').click();
      await page.waitForTimeout(900);
      await page.unroute("**/api/lab/indexes/m05");
      assert.equal(await page.locator("#index-pick").inputValue(), "m06");
      assert.equal(await page.locator("#lab-definition h4").innerText(), "m06");
    });

    await step("an index that vanished behind the page: Refresh moves the choice to the first index, no error", async () => {
      await page.locator('#lab-index-list .sl-index[data-index="m06"]').click();
      await server("DELETE", "/api/lab/indexes/m06");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "29 indexes");
      await page.waitForFunction(() => document.querySelector("#lab-definition h4")?.innerText === "m01");
      assert.equal(await page.locator("#index-pick").inputValue(), "m01");
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="m06"]').count(), 0);
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
    });

    await step("clicking an index that vanished shows the server's text, and the next Refresh recovers", async () => {
      await server("DELETE", "/api/lab/indexes/m07");
      await page.locator('#lab-index-list .sl-index[data-index="m07"]').click();
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /not found|does not exist|no such/i);
      assert.equal(await page.locator("#index-pick").inputValue(), "m07");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "28 indexes");
      await page.waitForFunction(() => document.querySelector("#lab-section-indexes .sl-error").hidden);
      assert.notEqual(await page.locator("#index-pick").inputValue(), "m07");
    });

    await step("after a failed read of a definition the card does not keep saying it is reading", async () => {
      await server("DELETE", "/api/lab/indexes/m09");
      await page.locator('#lab-index-list .sl-index[data-index="m09"]').click();
      await page.locator("#lab-section-indexes .sl-error").waitFor({ state: "visible" });
      await page.waitForTimeout(300);
      assert.doesNotMatch(await page.locator("#lab-definition").innerText(), /Reading the definition/, "the card shows a spinner text forever next to the error");
      await page.locator("#dataset-refresh").click();
      await page.waitForFunction(() => document.querySelector("#lab-section-indexes .sl-error").hidden);
    });

    await step("Refresh says why a definition could not be read, also of an index that is not chosen", async () => {
      const box = page.locator("#lab-section-indexes .sl-error");
      const other = (await offered(page)).find((name) => name !== "m08");
      await pickIndex(page, other);
      await page.route(/\/api\/lab\/indexes\/m08$/, (route) => route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ error: "Unavailable: m08 is away" }) }));
      await refresh();
      await box.waitFor({ state: "visible" });
      assert.equal(await box.innerText(), "Unavailable: m08 is away");
      await page.unroute(/\/api\/lab\/indexes\/m08$/);
      await refresh();
      assert.equal(await box.isVisible(), false);
    });

    await step("leaving the page and coming back reads the indexes again", async () => {
      await page.locator("#tab-cluster").click();
      await server("DELETE", "/api/lab/indexes/m08");
      await makeIndex("zz-new");
      await page.locator("#tab-datasets").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="zz-new"]');
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="m08"]').count(), 0);
    });

    await step("dropping to zero indexes shows the empty state, and creating then works", async () => {
      await dropAll();
      await refresh();
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.locator("#dataset-pick").isDisabled(), true);
      assert.deepEqual(await page.locator("#index-pick option").allInnerTexts(), ["No index yet"]);
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["No dataset yet"]);
      assert.match(await page.locator("#lab-index-list").innerText(), /No index yet/);
      assert.match(await page.locator("#lab-definition").innerText(), /No index selected/);
      assert.equal(await page.locator("#index-pick").inputValue(), "");
      assert.equal(await page.locator("#lab-section-indexes .sl-error").isVisible(), false);
      await clearForm();
      await page.fill("#ds-new-name", "again");
      await fillRow(0, "title", "text");
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="again"]');
      assert.equal(await page.locator("#dataset-pick").isDisabled(), false);
      assert.equal(await page.locator("#index-pick").inputValue(), "again");
      assert.equal(await page.locator("#dataset-count").innerText(), "1 index");
      await page.waitForSelector("#lab-def-fields");
    });

    await step("the form is created into an index that vanished meanwhile: no crash, the list is right", async () => {
      // The index list the page knows is stale (an index was dropped behind it); creating still works.
      await server("DELETE", "/api/lab/indexes/again");
      await clearForm();
      await page.fill("#ds-new-name", "after-vanish");
      await fillRow(0, "title", "text");
      await page.locator("#ds-new-go").click();
      await page.waitForSelector('#lab-index-list .sl-index[data-index="after-vanish"]');
      assert.equal(await page.locator('#lab-index-list .sl-index[data-index="again"]').count(), 0);
      assert.deepEqual(await offered(page), ["after-vanish"]);
      assert.equal(await page.locator("#dataset-pick option").count(), 1);
    });

    // ------------------------------------------------------------ looks
    const contrastProbe = () => page.evaluate(() => {
      // Any CSS colour (rgb, color-mix, color(srgb ...)) is turned into r, g, b, a by painting one pixel.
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
      const out = [];
      const seen = new Set();
      for (const node of document.querySelectorAll("#lab-pages .tag, #lab-pages .chip, #picker-bar .chip, #lab-pages .sl-chips code, #lab-pages .sl-index strong, #lab-pages .hint, #lab-pages .muted, #lab-pages th, #lab-pages .sl-def dt, #lab-pages .error")) {
        if (node.offsetParent === null || !node.textContent.trim()) continue;
        const style = getComputedStyle(node);
        if (style.backgroundImage !== "none") continue; // a gradient: probed by its own step
        const fg = over(parse(style.color), background(node));
        const l1 = lum(fg); const l2 = lum(background(node));
        const ratio = (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
        const key = `${node.className}|${style.color}|${style.backgroundColor}`;
        if (seen.has(key)) continue;
        seen.add(key);
        out.push({ what: `${node.tagName.toLowerCase()}.${node.className} "${node.textContent.trim().slice(0, 20)}"`, ratio: Math.round(ratio * 100) / 100 });
      }
      return out;
    });
    // The tab of the open page is white text on a gradient from --accent to --accent-2.
    const gradientContrast = () => page.evaluate(() => {
      const canvas = document.createElement("canvas");
      canvas.width = canvas.height = 1;
      const g2d = canvas.getContext("2d", { willReadFrequently: true });
      const rgb = (c) => { g2d.clearRect(0, 0, 1, 1); g2d.fillStyle = c; g2d.fillRect(0, 0, 1, 1); const d = g2d.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2]]; };
      const lum = ([r, g, b]) => { const f = (v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }; return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b); };
      const button = document.querySelector(".tab.active");
      const text = rgb(getComputedStyle(button).color);
      const root = getComputedStyle(document.documentElement);
      return ["--accent", "--accent-2"].map((name) => {
        const back = rgb(root.getPropertyValue(name).trim());
        const [a, b] = [lum(text), lum(back)];
        return { end: name, ratio: Math.round(((Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05)) * 100) / 100 };
      });
    });
    const sample = async () => {
      await dropAll();
      await makeIndex("dark", [{ name: "t", type: "text", sortable: true, weight: 2 }, { name: "g", type: "tag", case_sensitive: true }, { name: "n", type: "numeric", sortable: true }]);
      await page.locator("#tab-cluster").click();
      await page.locator("#tab-datasets").click();
      await page.waitForSelector("#lab-def-fields");
      await page.waitForFunction(() => !/…/.test(document.querySelector("#lab-index-list").innerText));
    };

    await step("light mode: chips, tags, type badges and hints are readable (contrast at least 4.5)", async () => {
      await page.emulateMedia({ colorScheme: "light" });
      await sample();
      const rows = await contrastProbe();
      assert.ok(rows.length >= 8, `too few elements probed: ${rows.length}`);
      const weak = rows.filter((r) => r.ratio < 4.5);
      assert.deepEqual(weak, [], "low contrast in light mode");
      assert.deepEqual((await gradientContrast()).filter((r) => r.ratio < 4.5), [], "the text of the open page's tab on its gradient, light mode");
      await shot("light");
    });

    await step("dark mode: chips, tags, type badges and hints are readable (contrast at least 4.5)", async () => {
      await page.emulateMedia({ colorScheme: "dark" });
      await sample();
      const rows = await contrastProbe();
      assert.ok(rows.length >= 8, `too few elements probed: ${rows.length}`);
      const weak = rows.filter((r) => r.ratio < 4.5);
      assert.deepEqual(weak, [], "low contrast in dark mode");
      assert.deepEqual((await gradientContrast()).filter((r) => r.ratio < 4.5), [], "the text of the open page's tab on its gradient, dark mode");
      await shot("dark");
      await page.emulateMedia({ colorScheme: "light" });
    });

    await step("a 390 px window has no sideways scroll on the lab page, with an index, the form and an error", async () => {
      const phone = await browser.newContext({ viewport: { width: 390, height: 800 }, colorScheme: "dark" });
      const small = await phone.newPage();
      const smallProblems = [];
      small.on("console", (m) => { if (m.type() === "error") smallProblems.push(m.text()); });
      small.on("pageerror", (e) => smallProblems.push(e.message));
      try {
        await small.goto(`${url}#datasets`);
        await small.waitForSelector("#lab-def-fields");
        await small.locator("#ds-new-go").click(); // problem box
        await small.waitForSelector("#ds-new-problem:not([hidden])");
        const got = await small.evaluate(() => {
          const limit = document.documentElement.clientWidth;
          return {
            scroll: document.documentElement.scrollWidth - limit,
            out: [...document.querySelectorAll("#lab-pages *, #picker-bar *")].filter((n) => n.offsetParent !== null && n.getBoundingClientRect().right > limit + 1)
              .slice(0, 6).map((n) => `${n.tagName.toLowerCase()}${n.id ? "#" + n.id : ""}.${n.className}`),
            sidebar: document.querySelector(".sidebar").getBoundingClientRect().width,
          };
        });
        assert.equal(got.scroll, 0, JSON.stringify(got));
        assert.deepEqual(got.out, [], JSON.stringify(got));
        await small.screenshot({ path: path.join(SHOTS, "lab-edge-phone-dark.png"), fullPage: true });
        assert.deepEqual(smallProblems, []);
      } finally {
        await phone.close();
      }
    });

    // ------------------------------------------------------------ the whole page
    await step("a create the server refuses is seen: its text is in the window when the button was pressed far below", async () => {
      await dropAll();
      await makeIndex("taken");
      await refresh();
      await clearForm();
      await page.fill("#ds-new-name", "taken");
      await fillRow(0, "title", "text");
      const answered = page.waitForResponse((r) => r.request().method() === "POST" && r.url().endsWith("/api/lab/indexes"));
      await page.locator("#ds-new-go").click();
      assert.equal((await answered).status(), 409);
      const box = page.locator("#lab-section-indexes .sl-error");
      await box.waitFor({ state: "visible" });
      assert.match(await box.innerText(), /already exists/i);
      await page.waitForTimeout(500); // time for a scroll that moves smoothly
      const at = await box.evaluate((node) => ({ top: node.getBoundingClientRect().top, bottom: node.getBoundingClientRect().bottom, height: innerHeight }));
      assert.ok(at.top >= 0 && at.bottom <= at.height, `the server's text is outside the window: ${JSON.stringify(at)}`);
    });

    await step("a slow answer to Refresh does not take an index off the page that was created meanwhile", async () => {
      await dropAll();
      await makeIndex("first");
      await refresh();
      let release;
      let arrive;
      const gate = new Promise((resolve) => { release = resolve; });
      const arrived = new Promise((resolve) => { arrive = resolve; });
      let held = false;
      const list = /\/api\/datasets$/;
      await page.route(list, async (route) => {
        if (held || route.request().method() !== "GET") { await route.fallback(); return; }
        held = true;
        const response = await route.fetch();
        arrive();
        await gate;
        await route.fulfill({ response });
      });
      try {
        await page.locator("#dataset-refresh").click();
        await arrived;
        await clearForm();
        await page.fill("#ds-new-name", "second");
        await fillRow(0, "title", "text");
        await page.locator("#ds-new-go").click();
        await page.waitForFunction(() => document.querySelector("#index-pick").value === "second");
      } finally {
        release();
      }
      await page.waitForTimeout(300);
      await page.unroute(list);
      assert.deepEqual(await page.locator("#dataset-pick option").allInnerTexts(), ["first:", "second:"]);
      assert.equal(await page.locator("#index-pick").inputValue(), "second");
    });

    await step("by keyboard alone: a dataset from a ready schema, a search, a pipeline, a cursor, the index dropped", async () => {
      await dropAll();
      await page.reload();
      // Presses Tab until the wanted control has the focus, as a reader of the page would.
      const tabTo = async (selector, most = 80) => {
        for (let i = 0; i < most; i += 1) {
          if (await page.evaluate((want) => document.activeElement.matches(want), selector)) {
            const ring = await page.evaluate(() => { const s = getComputedStyle(document.activeElement); return { outline: s.outlineStyle !== "none" && parseFloat(s.outlineWidth) > 0, shadow: s.boxShadow !== "none" }; });
            assert.ok(ring.outline || ring.shadow, `${selector} does not show the focus`);
            return;
          }
          await page.keyboard.press("Tab");
        }
        assert.fail(`${selector} is not reached with ${most} presses of Tab`);
      };
      const press = async (selector, key = "Enter") => { await tabTo(selector); await page.keyboard.press(key); };
      await press("#tab-datasets");
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      await tabTo("#ds-new-start");
      await page.keyboard.type("Art");
      assert.equal(await page.locator("#ds-new-start").inputValue(), "articles");
      await press("#ds-new-go");
      await page.waitForFunction(() => /^Wrote 1,000 documents/.test(document.querySelector("#ds-new-said").innerText) && lab.index === "articles");
      await press("#tab-search");
      await tabTo("#lab-search-query");
      await page.keyboard.press("Control+a");
      await page.keyboard.type("search index");
      await press("#lab-search-go");
      await page.waitForSelector("#lab-search-table");
      await press("#lab-search-next");
      await page.waitForFunction(() => document.querySelector("#lab-search-showing")?.innerText === "showing 11–20");
      await press("#tab-aggregate");
      await press('[data-agg-example="tag-price"]');
      await tabTo("#lab-agg-mode-all");
      await page.keyboard.press("ArrowRight");
      await page.waitForFunction(() => document.querySelector("#lab-agg-go").innerText === "Open cursor");
      await press("#lab-agg-go");
      await page.waitForSelector('#lab-cur-panel[data-state="open"]');
      await press("#lab-cur-read");
      await page.waitForSelector('#lab-cur-panel[data-state="finished"]');
      await press("#tab-datasets");
      await press("#lab-drop");
      await page.waitForSelector("#confirm[open]");
      await press("#confirm-check", "Space");
      await press("#confirm-ok");
      await page.waitForFunction(() => document.querySelector("#dataset-count").innerText === "no index yet");
      assert.equal(await page.evaluate(() => document.activeElement.id), "ds-new-start");
    });

    await step("every other page still opens and the lab logged no error besides refused requests", async () => {
      for (const [name, tab] of [["cluster", "#tab-cluster"], ["search", "#tab-search"], ["aggregate", "#tab-aggregate"], ["datasets", "#tab-datasets"]]) {
        await page.locator(tab).click();
        assert.equal(await page.locator(`#panel-${name}`).isVisible(), true);
      }
      assert.equal(await page.evaluate(() => window.__xss), undefined);
      assert.deepEqual(unexpected(), []);
    });
  } finally {
    await browser.close();
    child.kill();
  }
  if (failures.length) {
    console.error(`\n${failures.length} of ${steps} edge steps failed:\n\n${failures.join("\n\n")}`);
    process.exit(1);
  }
  console.log(`\nall ${steps} edge steps passed`);
})().catch((error) => {
  console.error(`\nFAILED: ${error.stack || error}`);
  process.exit(1);
});
