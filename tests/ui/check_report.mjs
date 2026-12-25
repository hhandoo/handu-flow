/* Uses the load report in an installed Chromium browser, without a window.

   node check_report.mjs <browser> <folder with the pages of report_samples.py> <work folder>

   It really zooms, drags, searches and opens feeds. Needs Node 22 or later. */

import { spawn } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const [browserPath, pages, work] = process.argv.slice(2);
const shots = join(work, "shots"), profile = join(work, "profile");
mkdirSync(shots, { recursive: true });
rmSync(profile, { recursive: true, force: true }); // an old one names a port nobody listens on
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const browser = spawn(browserPath, ["--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "--no-first-run",
  "--disable-extensions", "--disable-background-networking", "--disable-sync", ...(process.env.CI ? ["--no-sandbox"] : []), "about:blank"], { stdio: "ignore" });
const gone = new Promise((done) => browser.on("exit", done));
let failures = 0;
try {
  let port = "";
  for (let i = 0; i < 150 && !port; i++) { await wait(200); try { port = readFileSync(join(profile, "DevToolsActivePort"), "utf8").split("\n")[0]; } catch { /* not yet */ } }
  const targets = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
  const socket = new WebSocket(targets.find((target) => target.type === "page").webSocketDebuggerUrl);
  await new Promise((done) => socket.addEventListener("open", done));
  let id = 0;
  const waiting = new Map(), problems = [], requests = [];
  const send = (method, params = {}) => new Promise((good, bad) => { waiting.set(++id, { good, bad }); socket.send(JSON.stringify({ id, method, params })); });
  socket.addEventListener("message", (event) => {
    const data = JSON.parse(event.data);
    if (data.id) { const { good, bad } = waiting.get(data.id); if (data.error) bad(new Error(data.error.message)); else good(data.result); }
    else if (data.method === "Runtime.exceptionThrown") problems.push(data.params.exceptionDetails.exception?.description);
    else if (data.method === "Log.entryAdded") problems.push(data.params.entry.text);
    else if (data.method === "Page.javascriptDialogOpening") { problems.push(`dialog: ${data.params.message}`); send("Page.handleJavaScriptDialog", { accept: true }); }
    else if (data.method === "Network.requestWillBeSent") requests.push(data.params.request.url);
  });
  const run = async (expression) => {
    const { result, exceptionDetails } = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
    if (exceptionDetails) throw new Error(exceptionDetails.exception?.description || exceptionDetails.text);
    return result.value;
  };
  const shot = async (name) => writeFileSync(join(shots, `${name}.png`), Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64"));
  const test = async (name, body) => { try { await body(); console.log(`ok    ${name}`); } catch (error) { failures++; console.log(`FAIL  ${name}\n      ${error.message}`); await shot(`fail_${failures}`); } };
  const equal = (a, b, what = "") => { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(`${what} got ${JSON.stringify(a)}, expected ${JSON.stringify(b)}`); };
  const ok = (value, what) => { if (!value) throw new Error(what); };
  const settle = () => wait(420); // longer than the glide
  const open = async (name, width = 1440, height = 900) => {
    await send("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile: false });
    await send("Page.navigate", { url: pathToFileURL(resolve(pages, `${name}.html`)).href });
    for (let i = 0; i < 100 && !(await run("document.readyState === 'complete' && Boolean(document.querySelector('.zoom output')?.textContent)")); i++) await wait(50);
    await settle();
  };
  const theme = (value) => send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value }] });
  const world = () => run("(() => { const m = new DOMMatrix(getComputedStyle(document.querySelector('.world')).transform); return { x: m.e, y: m.f, k: m.a }; })()");
  const box = (selector) => run(`(() => { const r = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return { x: r.x, y: r.y, w: r.width, h: r.height }; })()`);
  const mouse = (type, x, y, extra = {}) => send("Input.dispatchMouseEvent", { type, x, y, button: type === "mouseMoved" && !extra.buttons ? "none" : "left", clickCount: 1, ...extra });
  const click = async (x, y) => { await mouse("mousePressed", x, y); await mouse("mouseReleased", x, y); await settle(); };
  const key = async (name) => { for (const type of ["keyDown", "keyUp"]) await send("Input.dispatchKeyEvent", { type, key: name, code: name, text: type === "keyDown" && name.length === 1 ? name : undefined }); await settle(); };
  const tab = async (index) => { await run(`document.querySelectorAll('[role=tab]')[${index}].click()`); await wait(150); };
  const press = async (label) => { await run(`document.querySelector('.zoom [aria-label="${label}"]').click()`); await settle(); };
  /* No line may cross a block: samples points along every line against every block. */
  const crossings = () => run(`(() => {
    const spots = [...document.querySelectorAll('.block')].map((b) => [parseFloat(b.style.left), parseFloat(b.style.top)]);
    const rows = new Map(); for (const [x, y] of spots) { const list = rows.get(y) || []; list.push(x); rows.set(y, list); }
    const tops = [...rows.keys()]; let bad = 0;
    for (const path of document.querySelectorAll('.lines .wire, .lines .casing')) {
      const length = path.getTotalLength();
      for (let at = 4; at < length - 4; at += 12) { const p = path.getPointAtLength(at); if (tops.some((y) => p.y > y + 2 && p.y < y + 194 && rows.get(y).some((x) => p.x > x + 2 && p.x < x + 298))) { bad++; break; } }
    }
    return bad; })()`);
  const overlaps = () => run("(() => { const seen = new Set(); return [...document.querySelectorAll('.block')].filter((b) => { const k = b.style.left + b.style.top; if (seen.has(k)) return true; seen.add(k); return false; }).length; })()");
  const contrast = () => run(`(() => {
    const parse = (c) => { const m = c.match(/[\\d.]+/g).map(Number); return m.length < 4 ? [...m, 1] : m; };
    const lum = ([r, g, b]) => { const f = (v) => { v /= 255; return v <= .03928 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4; }; return .2126 * f(r) + .7152 * f(g) + .0722 * f(b); };
    const low = new Set();
    for (const node of document.querySelectorAll("body *")) {
      if (![...node.childNodes].some((c) => c.nodeType === 3 && c.data.trim()) || !node.checkVisibility() || node.closest("script, style, .faded, noscript, option")) continue;
      let at = node, back = [0, 0, 0, 0];
      while (at && back[3] === 0) { back = parse(getComputedStyle(at).backgroundColor); at = at.parentElement; }
      const [a, b] = [lum(parse(getComputedStyle(node).color)), lum(back)].sort((x, y) => y - x), ratio = (a + .05) / (b + .05);
      if (ratio < 4.5) low.add(node.tagName + "." + node.className + " " + node.textContent.slice(0, 24) + " " + ratio.toFixed(2));
    }
    return [...low].slice(0, 8); })()`);

  for (const domain of ["Runtime", "Page", "Log", "Network"]) await send(`${domain}.enable`);

  for (const [name, count] of [["small", 7], ["mixed300", 300], ["series120", 120], ["parallel400", 400], ["empty", 0]]) {
    await test(`${name}: every feed has a place, no line crosses a block`, async () => {
      await open(name);
      equal(await run("document.querySelectorAll('.block').length"), count, "blocks");
      equal(await overlaps(), 0, "blocks on top of each other");
      equal(await crossings(), 0, "lines through blocks");
      await press("Show everything");
      const inside = await run(`(() => { const c = document.querySelector('.canvas').getBoundingClientRect(); return [...document.querySelectorAll('.block')].every((b) => { const r = b.getBoundingClientRect(); return r.left >= c.left && r.top >= c.top && r.right <= c.right && r.bottom <= c.bottom; }); })()`);
      ok(inside, "Fit leaves blocks outside the view");
      await shot(`${name}_fit`);
    });
  }

  await test("the wheel zooms at the pointer, in and out", async () => {
    await open("mixed300");
    await press("Show everything");
    const c = await box(".canvas"), px = Math.round(c.x + 500), py = Math.round(c.y + 300);
    const before = await world(), point = [(px - c.x - before.x) / before.k, (py - c.y - before.y) / before.k];
    for (let i = 0; i < 6; i++) await mouse("mouseWheel", px, py, { deltaX: 0, deltaY: -240, button: "none" });
    await settle();
    const after = await world();
    ok(after.k > before.k * 5, `zoomed only from ${before.k} to ${after.k}`);
    const now = [(px - c.x - after.x) / after.k, (py - c.y - after.y) / after.k];
    ok(Math.hypot(now[0] - point[0], now[1] - point[1]) < 1, "the point under the pointer moved");
    ok(await run("document.querySelectorAll('.block .full').length > 0"), "no detailed blocks after zooming in");
    for (let i = 0; i < 60; i++) await mouse("mouseWheel", px, py, { deltaX: 0, deltaY: 240, button: "none" });
    ok((await world()).k >= .0199, "no lower limit");
    for (let i = 0; i < 60; i++) await mouse("mouseWheel", px, py, { deltaX: 0, deltaY: -240, button: "none" });
    ok((await world()).k <= 2.501, "no upper limit");
  });
  await test("dragging moves the diagram and does not open a feed", async () => {
    await open("small");
    const b = await box(".block"), from = await world();
    await mouse("mousePressed", b.x + 40, b.y + 40);
    for (let i = 1; i <= 5; i++) await mouse("mouseMoved", b.x + 40 + i * 20, b.y + 40 + i * 10, { buttons: 1 });
    await mouse("mouseReleased", b.x + 140, b.y + 90);
    const to = await world();
    ok(Math.abs(to.x - from.x - 100) < 6 && Math.abs(to.y - from.y - 50) < 6, `moved by ${to.x - from.x}, ${to.y - from.y}`);
    ok(await run("document.querySelector('.details').hidden"), "the drag opened a feed");
  });
  await test("a click opens the details, Escape closes them", async () => {
    await open("small");
    const b = await box(".block");
    await click(b.x + 60, b.y + 60);
    equal(await run("document.querySelector('.details h2').textContent === document.querySelector('.block.chosen .name').textContent"), true);
    await shot("details");
    await key("Escape");
    equal(await run("document.querySelector('.details').hidden"), true);
  });
  await test("buttons and keys zoom", async () => {
    await open("small");
    const start = (await world()).k;
    await press("Zoom in"); ok((await world()).k > start, "Zoom in");
    await press("Show at actual size"); equal((await world()).k, 1);
    await run("document.querySelector('.canvas').focus()");
    await key("-"); ok((await world()).k < 1, "minus key");
    await key("0");
    ok(Math.abs((await world()).k - start) < .001, "0 fits again");
  });
  await test("arrow keys go from block to block", async () => {
    await open("series120");
    await run("document.querySelector('.block[tabindex=\"0\"]').focus()");
    const first = await run("document.activeElement.getAttribute('aria-label')");
    await key("ArrowRight");
    ok(await run("document.activeElement.classList.contains('block')") && (await run("document.activeElement.getAttribute('aria-label')")) !== first, "focus did not move");
  });
  await test("search finds a feed among 300 and goes to it", async () => {
    await open("mixed300");
    await run("(() => { const i = document.querySelector('.tools input'); i.value = '_217'; i.dispatchEvent(new Event('input')); i.focus(); })()");
    equal(await run("document.querySelectorAll('.block:not(.faded)').length"), 1);
    await key("Enter");
    const c = await box(".canvas"), b = await box(".block:not(.faded)");
    ok(b.x > c.x && b.y > c.y && b.x + b.w < c.x + c.w && b.y + b.h < c.y + c.h, "the feed is not in view");
    await shot("search");
  });
  await test("the overview map moves the view", async () => {
    await open("mixed300");
    const m = await box(".map"), before = await world();
    const hit = await run(`document.elementFromPoint(${m.x + 25}, ${m.y + 25})?.outerHTML.slice(0, 120)`);
    await click(m.x + 25, m.y + 25);
    const after = await world();
    ok(Math.abs(after.x - before.x) + Math.abs(after.y - before.y) > 100 && after.k === before.k, `nothing moved: ${hit} ${JSON.stringify([m, before, after])}`);
  });
  await test("text from the data stays text", async () => {
    await open("mixed300");
    await run("document.querySelector('.problem .link').click()"); await settle();
    ok((await run("document.querySelector('.message').textContent")).includes("</script><script>alert(2)</script> {{data}}"), "the message changed");
    equal(await run("document.querySelectorAll('.message img, .message script').length"), 0);
    await shot("failed_feed");
  });
  for (const [width, height] of [[1440, 900], [390, 800]]) {
    await test(`all tabs, light and dark, ${width} wide`, async () => {
      await open("mixed300", width, height);
      for (let index = 0; index < 5; index++) {
        await tab(index);
        for (const mode of ["light", "dark"]) {
          await theme(mode); await wait(80);
          equal(await contrast(), [], `tab ${index} ${mode} contrast`);
          await shot(`tab${index}_${mode}_${width}`);
        }
        await theme("light");
        equal(await run("document.documentElement.scrollWidth <= innerWidth"), true, `tab ${index} fits`);
        equal(await run("[...document.querySelectorAll('input, select, button')].filter((c) => c.checkVisibility() && !(c.getAttribute('aria-label') || c.textContent.trim())).length"), 0, "unnamed controls");
      }
    });
  }
  await test("tables sort and filter", async () => {
    await open("mixed300"); await tab(1);
    await run("[...document.querySelectorAll('th button')].find((b) => b.textContent === 'Inserted').click()");
    const values = await run("[...document.querySelectorAll('tbody tr')].map((r) => r.cells[7].textContent).filter((t) => t !== '–').map((t) => Number(t.replaceAll(',', '')))");
    ok(values.length > 50 && values.every((v, i) => !i || values[i - 1] >= v), "not sorted by size");
    await run("(() => { const s = document.querySelector('.filters select'); s.value = 'failed'; s.dispatchEvent(new Event('change')); })()");
    equal(await run("document.querySelectorAll('tbody tr').length"), 1);
  });
  await test("a slow click on a block at the edge opens it", async () => {
    await open("mixed300"); await press("Show at actual size");
    const spot = await run(`(() => { const c = document.querySelector('.canvas').getBoundingClientRect();
      for (const b of document.querySelectorAll('.block')) { const r = b.getBoundingClientRect(); if (r.left < c.right - 20 && r.right > c.right + 20 && r.top > c.top + 60 && r.bottom < c.bottom - 160) return { x: r.left + 10, y: r.top + 60, name: b.getAttribute("aria-label").split(",")[0] }; } return null; })()`);
    ok(spot, "no block lies across the edge");
    await mouse("mousePressed", spot.x, spot.y); await wait(200); await mouse("mouseReleased", spot.x, spot.y); await settle();
    equal(await run("document.querySelector('.details h2')?.textContent"), spot.name);
  });
  await test("Enter opens a feed after the diagram was dragged", async () => {
    await open("small");
    const b = await box(".block");
    await mouse("mousePressed", b.x + 40, b.y + 40);
    for (let i = 1; i <= 5; i++) await mouse("mouseMoved", b.x + 40 + i * 20, b.y + 40, { buttons: 1 });
    await mouse("mouseReleased", b.x + 140, b.y + 40);
    await run("document.querySelector('.block[tabindex=\"0\"]').focus()");
    await send("Input.dispatchKeyEvent", { type: "keyDown", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, text: "\r" });
    await send("Input.dispatchKeyEvent", { type: "keyUp", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13 }); await settle();
    equal(await run("document.querySelector('.details').hidden"), false);
  });
  await test("feeds with one identifier, long names, tiny percentages, results that are not known", async () => {
    await open("odd"); await tab(1);
    equal(await run("[...document.querySelectorAll('td .link')].every((l) => l.getBoundingClientRect().right <= l.closest('td').getBoundingClientRect().right)"), true, "names stay in their cell");
    const file = await run("(() => { const row = [...document.querySelectorAll('tbody tr')].find((r) => r.cells[0].textContent === 'twice'); const target = row.cells[4].textContent; row.querySelector('.link').click(); return target; })()");
    await settle(); await settle();
    ok((await run("document.querySelector('.details').textContent")).includes(file), "the link opened the other feed");
    equal(await run("document.activeElement === document.querySelector('.details h2')"), true, "focus is in the details");
    await tab(2);
    const cells = await run("[...document.querySelectorAll('tbody tr')].map((r) => r.cells[8].textContent)");
    ok(cells.length > 0 && cells.every((text) => text === "<0.0001%"), `shown as ${cells[0]}`);
    await tab(3);
    equal(await run("[...document.querySelectorAll('.lane .who')].every((w) => w.querySelector('svg'))"), true, "every feed has its result as a sign");
    ok(await run("[...document.querySelectorAll('.lane .who .link')].every((l) => l.getBoundingClientRect().width > 30 && l.getBoundingClientRect().right <= l.closest('.who').getBoundingClientRect().right + 1)"), "names in the timeline are cut away");
    await tab(0); await press("Show at actual size");
    const text = await run("[...document.querySelectorAll('.block')].map((b) => b.textContent).join('\\n')");
    ok(text.includes("the target may have changed") && text.includes("The data was written"), "unknown results look like nothing happened");
  });
  await test("on paper: the diagram fits, tables are whole, bars show", async () => {
    for (const [name, index] of [["small", 0], ["mixed300", 0], ["mixed300", 1], ["mixed300", 2], ["small", 3]]) {
      await open(name); await tab(index);
      const { data } = await send("Page.printToPDF", { preferCSSPageSize: true, printBackground: false });
      writeFileSync(join(shots, `print_${name}_${index}.pdf`), Buffer.from(data, "base64"));
    }
    for (const name of ["small", "mixed300"]) {
      await open(name);
      await send("Emulation.setDeviceMetricsOverride", { width: 1046, height: 718, deviceScaleFactor: 1, mobile: false });
      await run("dispatchEvent(new Event('beforeprint'))");
      await send("Emulation.setEmulatedMedia", { media: "print" }); await wait(200);
      const bottom = await run("Math.max(...[...document.querySelectorAll('.block')].map((b) => b.getBoundingClientRect().bottom))");
      ok(bottom > 200 && bottom <= 718, `${name}: the diagram ends at ${Math.round(bottom)} on a page of 718`);
      await send("Emulation.setEmulatedMedia", { media: "" });
    }
    await open("mixed300"); await tab(1);
    await send("Emulation.setEmulatedMedia", { media: "print" });
    await send("Emulation.setDeviceMetricsOverride", { width: 1046, height: 718, deviceScaleFactor: 1, mobile: false });
    await wait(200);
    const right = await run("Math.max(...[...document.querySelectorAll('td, th')].map((c) => c.getBoundingClientRect().right))");
    await send("Emulation.setEmulatedMedia", { media: "" });
    ok(right <= 1046, `the table is ${Math.round(right)} px wide on a page of 1046`);
  });
  await test("no script error, no policy violation, no request to anywhere", async () => {
    equal(problems, []);
    equal(requests.filter((url) => !url.startsWith("file:") && !url.startsWith("data:")), []);
  });
} finally { browser.kill(); await gone; }
console.log(failures ? `${failures} failed` : "all passed");
process.exit(failures ? 1 : 0);
