/* Drives the real page in an installed Chromium browser without a window.

   node check.mjs <browser.exe> <python.exe> <example handuflow_dir> <empty work folder>

   Uses the real App and pywebview's own injected script, so the content security policy and
   the bridge are covered. The WebView2 window itself is not. Needs Node 22 or later. */

import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const [browserPath, python, example, work] = process.argv.slice(2);
const here = dirname(fileURLToPath(import.meta.url));
const shots = join(work, "shots");
mkdirSync(shots, { recursive: true });
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const backend = spawn(python, ["-X", "utf8", join(here, "backend.py"), example, work], {
  stdio: ["pipe", "pipe", "inherit"],
  env: { ...process.env, HANDUFLOW_CONFIGURATOR_HOME: join(work, "data") },
});
const lines = createInterface({ input: backend.stdout })[Symbol.asyncIterator]();
const setup = JSON.parse((await lines.next()).value);
writeFileSync(join(work, "page.html"), setup.page);

const profile = join(work, "profile");
const browser = spawn(browserPath, ["--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`,
  "--no-first-run", "--disable-extensions", "--disable-background-networking", "--disable-sync", "about:blank"], { stdio: "ignore" });
let failures = 0;
const slow = {}; // command -> milliseconds its answer is held back
try {
  let port = "";
  for (let i = 0; i < 100 && !port; i++) {
    await wait(200);
    try { port = readFileSync(join(profile, "DevToolsActivePort"), "utf8").split("\n")[0]; } catch { /* not yet */ }
  }
  const targets = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
  const socket = new WebSocket(targets.find((target) => target.type === "page").webSocketDebuggerUrl);
  await new Promise((resolve) => socket.addEventListener("open", resolve));
  let id = 0;
  const waiting = new Map();
  const problems = [];
  const requests = [];
  const sent = []; // the commands the page sent, at once and not when they are answered
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    waiting.set(++id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
  let queue = Promise.resolve();
  socket.addEventListener("message", (event) => {
    const data = JSON.parse(event.data);
    if (data.id) {
      const { resolve, reject } = waiting.get(data.id);
      if (data.error) reject(new Error(data.error.message)); else resolve(data.result);
    } else if (data.method === "Runtime.bindingCalled") {
      sent.push(JSON.parse(JSON.parse(data.params.payload)[1])[0]);
      queue = queue.then(async () => {
        backend.stdin.write(`${data.params.payload}\n`);
        const answer = JSON.parse((await lines.next()).value);
        await wait(slow[JSON.parse(JSON.parse(data.params.payload)[1])[0]] || 0);
        // As pywebview's evaluate_js: through eval.
        await run(`eval(${JSON.stringify(answer)})`);
      });
    } else if (data.method === "Runtime.exceptionThrown") problems.push(data.params.exceptionDetails.exception?.description);
    else if (data.method === "Log.entryAdded") problems.push(data.params.entry.text);
    else if (data.method === "Network.requestWillBeSent") requests.push(data.params.request.url);
  });
  /* What goes wrong in Python from now on: "note", "after save" or "". */
  const fault = (name) => (queue = queue.then(async () => { backend.stdin.write(`${JSON.stringify(["fault", name, ""])}\n`); await lines.next(); }));
  const run = async (expression) => {
    const { result, exceptionDetails } = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
    if (exceptionDetails) throw new Error(exceptionDetails.exception?.description || exceptionDetails.text);
    return result.value;
  };
  const until = async (expression, what) => {
    for (let i = 0; i < 100; i++) { if (await run(`Boolean(${expression})`)) return; await wait(100); }
    throw new Error(`timed out: ${what || expression}`);
  };
  const press = (text, scope = "document") => run(`(() => { const b = [...${scope}.querySelectorAll("button")].find((b) => b.textContent.trim().startsWith(${JSON.stringify(text)})); if (!b) throw new Error("no button " + ${JSON.stringify(text)}); b.focus(); b.click(); })()`);
  const type = (label, text) => run(`(() => { const l = [...document.querySelectorAll("label")].find((l) => l.textContent.trim().startsWith(${JSON.stringify(label)})); const c = document.getElementById(l.htmlFor); c.value = ${JSON.stringify(text)}; c.dispatchEvent(new Event("input", { bubbles: true })); })()`);
  const key = async (name, code, extra = {}) => {
    for (const kind of ["keyDown", "keyUp"]) await send("Input.dispatchKeyEvent", { type: kind, key: name, code: name, windowsVirtualKeyCode: code, ...extra });
  };
  const shot = async (name) => {
    const { data } = await send("Page.captureScreenshot", { format: "png" });
    writeFileSync(join(shots, `${name}.png`), Buffer.from(data, "base64"));
  };
  const test = async (name, work) => {
    try { await work(); console.log(`ok    ${name}`); } catch (error) { failures++; console.log(`FAIL  ${name}\n      ${error.message}`); await shot(`fail_${failures}`);
      // The next test starts without what this one left behind.
      for (const command of Object.keys(slow)) slow[command] = 0;
      await run("document.getElementById('dialog').close()");
    }
  };
  const equal = (a, b, what = "") => { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(`${what} got ${JSON.stringify(a)}, expected ${JSON.stringify(b)}`); };
  const theme = (value) => send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value }] });
  /* Contrast of every visible text with the background behind it. */
  const contrast = () => run(`(() => {
    const parse = (c) => { const m = c.match(/[\\d.]+/g).map(Number); return m.length < 4 ? [...m, 1] : m; };
    const lum = ([r, g, b]) => { const f = (v) => { v /= 255; return v <= .03928 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4; }; return .2126 * f(r) + .7152 * f(g) + .0722 * f(b); };
    const low = [];
    for (const node of document.querySelectorAll("body *")) {
      if (![...node.childNodes].some((c) => c.nodeType === 3 && c.data.trim()) || !node.checkVisibility() || node.closest(":disabled, .hide, script, style, datalist")) continue;
      let at = node, back = [0, 0, 0, 0];
      while (at && back[3] === 0) { back = parse(getComputedStyle(at).backgroundColor); at = at.parentElement; }
      const [a, b] = [lum(parse(getComputedStyle(node).color)), lum(back)].sort((x, y) => y - x);
      const ratio = (a + .05) / (b + .05);
      if (ratio < 4.5) low.push(node.tagName + " " + node.textContent.slice(0, 30) + " " + ratio.toFixed(2));
    }
    return low;
  })()`);
  /* Controls without a name for a screen reader. */
  const unnamed = () => run(`[...document.querySelectorAll("input, select, textarea, button")].filter((c) => c.checkVisibility() && !(c.getAttribute("aria-label") || c.textContent.trim() && c.tagName === "BUTTON" || c.labels && c.labels.length)).map((c) => c.outerHTML.slice(0, 90))`);
  const look = async (name) => {
    for (const mode of ["light", "dark"]) {
      await theme(mode);
      equal(await contrast(), [], `${name} ${mode} contrast`);
      await shot(`${name}_${mode}`);
    }
    await theme("light");
    equal(await unnamed(), [], `${name} names`);
    equal(await run("document.documentElement.scrollWidth <= innerWidth"), true, `${name} fits`);
  };

  for (const domain of ["Runtime", "Page", "Log", "Network"]) await send(`${domain}.enable`);
  await send("Runtime.addBinding", { name: "toPython" });
  await send("Emulation.setDeviceMetricsOverride", { width: 1180, height: 800, deviceScaleFactor: 1, mobile: false });
  await send("Page.navigate", { url: pathToFileURL(join(work, "page.html")).href });
  await until("document.readyState === 'complete' && document.getElementById('app')");
  await run("window.chrome = window.chrome || {}; window.chrome.webview = { postMessage: (m) => toPython(JSON.stringify(m)) };");
  await run(setup.script);
  await run(setup.finish);

  await test("welcome page starts through pywebview's bridge", async () => {
    equal(await run("Boolean(document.getElementById('splash').checkVisibility())"), true, "splash screen");
    await shot("splash");
    await until("document.querySelector('.recent button')");
    await until("!document.getElementById('splash')", "the splash screen goes away");
    await look("welcome");
  });
  await test("a project opens and hostile names stay text", async () => {
    await run("document.querySelector('.recent button').click()");
    await until("document.querySelector('.side')");
    equal(await run("[...document.querySelectorAll('.side .name')].some((n) => n.textContent.includes('<img src=x'))"), true);
    equal(await run("document.querySelectorAll('.side img, .side b').length"), 0);
    await until("document.querySelector('.notice.good')", "project is valid");
    await look("overview");
  });
  await test("every step of a feed can be shown", async () => {
    await run("[...document.querySelectorAll('.side li button')].find((b) => b.textContent.startsWith('a')).click()");
    await until("document.getElementById('steps')");
    const count = await run("document.querySelectorAll('#steps button').length");
    equal(count, 7);
    for (let i = 0; i < count; i++) {
      await run(`document.querySelectorAll('#steps button')[${i}].click()`);
      equal(await run("document.activeElement.id"), "step-title");
      await look(`feed_step_${i + 1}`);
    }
  });
  await test("a wrong value shows its code and the step to go to", async () => {
    await type("Keep old versions", "1");
    await until("document.querySelector('#problems .code')?.textContent === 'HF-VALIDATION-028'");
    await press("1. Basics");
    await run("goTo(0)");
    await run("drawProblems()");
    equal(await run("[...document.querySelectorAll('#steps li')].at(-1).textContent"), "7. Maintenance1 problems");
    equal(await run("document.getElementById('state').textContent"), "1 problem");
    await press("Go to Maintenance");
    equal(await run("document.getElementById('step-title').textContent"), "Maintenance");
    await look("problem");
  });
  await test("optional parts can be added, by keyboard too", async () => {
    await press("5. Keys and columns");
    await press("Add column");
    await send("Input.insertText", { text: "event_ts" });
    await run("document.querySelector('[data-toggle=\"feed_specs.enforce_schema\"]').focus()");
    await key(" ", 32, { text: " " });
    await until("document.querySelector('.schema')");
    await look("schema");
    await key(" ", 32, { text: " " });
    await until("!document.querySelector('.schema')");
    await press("6. Quality checks");
    await press("Add check");
    await run("(() => { const s = [...document.querySelectorAll('.check .choice')].pop(); s.value = 'range_check'; s.dispatchEvent(new Event('change')); })()");
    await look("range_check");
    await run("(() => { const s = [...document.querySelectorAll('.check .choice')].at(-2); s.value = 'custom_check'; s.dispatchEvent(new Event('change')); })()");
    await run("(() => { const s = [...document.querySelectorAll('.check .choice')].at(-1); s.value = 'custom_check'; s.dispatchEvent(new Event('change')); })()");
    await until("document.querySelectorAll('.check textarea').length === 2");
    await press("Remove check", "document.querySelectorAll('.check')[1]");
    await press("7. Maintenance");
    await type("Keep old versions", "720");
  });
  await test("the text view shows the form's changes", async () => {
    await press("Text");
    await until("document.getElementById('text')");
    const text = await run("document.getElementById('text').value");
    if (!text.includes("vacuum_hours: 720") || !text.includes('composite_key:\n    - "event_ts"')) throw new Error(text);
    await look("text");
    await press("Form");
    await until("document.getElementById('steps')");
  });
  await test("Ctrl+S reviews the exact change and saves it", async () => {
    await key("s", 83, { modifiers: 2 });
    await until("document.getElementById('dialog').open && document.querySelector('.diff')");
    const rows = await run("[...document.querySelectorAll('.diff .added, .diff .removed')].map((r) => r.className + r.cells[3].textContent)");
    equal(rows, ["removed  vacuum_hours: 168", "added  vacuum_hours: 720", "added  composite_key:", 'added    - "event_ts"']);
    await look("review");
    await key("Enter", 13, { text: "\r" });
    await until("!document.getElementById('dialog').open && !document.getElementById('status').hidden");
    const saved = readFileSync(join(setup.project, "feed_configuration/scenario_parallel/a.yml"), "utf8");
    if (!saved.includes("vacuum_hours: 720")) throw new Error(saved);
    await look("saved");
  });
  await test("a change by another program blocks saving", async () => {
    await type("Keep old versions", "800");
    const path = join(setup.project, "feed_configuration/scenario_parallel/a.yml");
    writeFileSync(path, `${readFileSync(path, "utf8")}# theirs\n`);
    await run("review()");
    await until("document.getElementById('dialog').open && document.querySelector('.diff')");
    await press("Save", "document.getElementById('dialog')");
    await until("document.querySelector('#dialog [role=alert]:not([hidden])')");
    await shot("conflict");
    await press("Load the file from disk", "document.getElementById('dialog')");
    await until("document.getElementById('dialog-title').textContent === 'Discard your changes?'");
    await press("Discard changes", "document.getElementById('dialog')");
    await until("!document.getElementById('dialog').open && doc && doc.text.includes('# theirs')");
  });
  const feed = (name) => `feed_configuration/scenario_parallel/${name}.yml`;
  const open = async (name) => {
    await run(`openFile(${JSON.stringify(feed(name))}); 0`);
    await until(`doc && doc.file === ${JSON.stringify(feed(name))} && !document.getElementById("main").inert`);
  };
  const hours = "doc.model.feed_meta.vacuum_hours.text";
  const dialogOpen = () => run("document.getElementById('dialog').open");
  const discard = async () => { await run("setDirty(false); loadFile(doc.file); 0"); await wait(300); await until("!dirty && !document.getElementById('main').inert"); };
  await test("saving while another file opens slowly touches neither file", async () => {
    const before = ["a", "b"].map((name) => readFileSync(join(setup.project, feed(name)), "utf8"));
    slow.open_file = 900;
    await run(`openFile(${JSON.stringify(feed("b"))}); 0`);
    await key("s", 83, { modifiers: 2 });
    await wait(100);
    equal(await run("document.getElementById('main').inert"), true, "editor is locked");
    await until(`doc.file === ${JSON.stringify(feed("b"))}`);
    slow.open_file = 0;
    await run("check()");
    await wait(500);
    equal(await dialogOpen(), false, "review dialog");
    equal([await run("doc.changed_on_disk"), await run("dirty"), await run("doc.error")], [false, false, null]);
    equal(await run("doc.model.feed_meta.unique_identifier.includes('<img src=x')"), true, "values of b");
    equal(["a", "b"].map((name) => readFileSync(join(setup.project, feed(name)), "utf8")), before);
    await open("a");
  });
  await test("the last of two slow openings wins", async () => {
    slow.open_file = 300;
    await run(`openFile(${JSON.stringify(feed("b"))}); openFile(${JSON.stringify(feed("c"))}); 0`);
    await wait(1200);
    slow.open_file = 0;
    equal(await run("doc.file"), feed("c"));
    equal(await run("check()"), true, "the page and Python agree");
    equal(await run("doc.error"), null);
    await open("a");
  });
  await test("edits typed during a slow review are kept", async () => {
    await run("goTo(6)");
    slow.review = 700;
    await type("Keep old versions", "801");
    await key("s", 83, { modifiers: 2 });
    await wait(200);
    await type("Keep old versions", "802");
    await wait(1500);
    equal(await dialogOpen(), false, "review dialog");
    equal([await run(hours), await run("dirty")], ["802", true]);
    await press("Text");
    await until("document.getElementById('text')");
    equal(await run("document.getElementById('text').value.includes('vacuum_hours: 802')"), true, "text");
    const put = (value) => run(`(() => { const t = document.getElementById("text"); t.value = t.value.replace(/vacuum_hours: \\d+/, "vacuum_hours: ${value}"); t.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await put(803);
    await key("s", 83, { modifiers: 2 });
    await wait(200);
    await put(804);
    await wait(1500);
    slow.review = 0;
    equal(await dialogOpen(), false, "review dialog in the text view");
    await press("Form");
    await until("document.getElementById('steps')");
    equal(await run(hours), "804");
  });
  await test("the text view never opens with an older text", async () => {
    slow.check = 500;
    await type("Keep old versions", "805");
    await press("Text");
    await wait(100);
    await run("window.dispatchEvent(new Event('focus'))"); // a newer check overtakes
    await until("document.getElementById('text')");
    slow.check = 0;
    equal(await run("document.getElementById('text').value.includes('vacuum_hours: 805')"), true);
    await discard();
  });
  await test("a change the form cannot make leads to the text view", async () => {
    await press("Text");
    await until("document.getElementById('text')");
    await run(`(() => { const t = document.getElementById("text"); t.value += "x_more: [\\n  p,  # note\\n  q]\\n"; t.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await press("Form");
    await until("document.getElementById('steps')");
    await run("write(['x_more'], ['p', 'z'])");
    await until("doc.error && document.querySelector('#banner .bad')");
    await look("impossible_edit");
    await press("Text");
    await until("document.getElementById('dialog').open");
    await press("Go to the text", "document.getElementById('dialog')");
    await until("document.getElementById('text')");
    equal(await run("document.getElementById('text').value.includes('p,  # note')"), true);
    await until("doc.error === null");
    await discard();
  });
  await test("unsaved changes are reported during a slow check", async () => {
    await run("goTo(6)");
    slow.check = 900;
    await run("check(); 0");
    await wait(100);
    sent.length = 0;
    await type("Keep old versions", "806");
    await wait(200);
    slow.check = 0;
    equal(sent, ["dirty"]);
    await discard();
  });
  const title = "document.getElementById('dialog').open && document.getElementById('dialog-title').textContent";
  const saveHours = async (value) => {
    await run("goTo(6)");
    await type("Keep old versions", value);
    await run("review(); 0");
    await until("document.getElementById('dialog').open && document.querySelector('.diff')");
    await run("[...document.querySelectorAll('#dialog button')].find((b) => b.textContent.startsWith('Save')).click()");
  };
  await test("a problem after saving is shown as saved, and saving goes on", async () => {
    await fault("after save");
    await saveHours("810");
    await until(`(${title} || "").startsWith("Saved ")`);
    equal(await run("document.getElementById('dialog').textContent.includes('the folder is gone')"), true);
    await fault("");
    await press("OK", "document.getElementById('dialog')");
    equal(await run("dirty"), false);
    await saveHours("811");
    await until("!document.getElementById('dialog').open && !dirty && !busy");
    if (!readFileSync(join(setup.project, feed("a")), "utf8").includes("vacuum_hours: 811")) throw new Error("not saved");
  });
  await test("the note about permissions is shown although another file is opened", async () => {
    await fault("note");
    slow.save = 700;
    await saveHours("812");
    await key("Escape", 27);
    await run(`setDirty(false); openFile(${JSON.stringify(feed("b"))}); 0`);
    await until(`(${title} || "").startsWith("Saved ") && doc.file === ${JSON.stringify(feed("b"))}`);
    equal(await run("document.getElementById('dialog').textContent.includes('chmod')"), true);
    slow.save = 0;
    await fault("");
    await press("OK", "document.getElementById('dialog')");
    await open("a");
  });
  await test("a draft whose name was taken is not discarded without a question", async () => {
    await press("New feed");
    await run("document.getElementById('new-name').value = 'taken'");
    await key("Enter", 13);
    await until("doc && doc.new");
    const path = join(setup.project, feed("taken"));
    writeFileSync(path, "# theirs\n");
    await run("check()");
    await press("Load the file from disk");
    await until(`${title} === "Discard your changes?"`);
    await press("Keep editing", "document.getElementById('dialog')");
    equal(await run("doc.new && dirty"), true);
    await press("Load the file from disk");
    await press("Discard changes", "document.getElementById('dialog')");
    await until("doc && !doc.new && doc.text === '# theirs\\n'");
    rmSync(path);
    await press("Check again");
    await until("doc === null && document.querySelector('.notice.good')");
  });
  await test("a file deleted meanwhile leaves no dead editor", async () => {
    await open("c");
    const path = join(setup.project, feed("c"));
    const content = readFileSync(path);
    rmSync(path);
    await run("check()");
    await press("Load the file from disk");
    await until("document.getElementById('dialog').open");
    await press("OK", "document.getElementById('dialog')");
    await until("doc === null && !document.getElementById('state') && !document.getElementById('main').inert");
    equal(await run(`project.feeds.some((f) => f.file === ${JSON.stringify(feed("c"))})`), false);
    writeFileSync(path, content);
    await press("Check again");
    await until("project.feeds.length === 3 && document.querySelector('.notice.good')");
  });
  await test("a project with an unread link is not called valid", async () => {
    const link = join(setup.project, "feed_configuration", "linked");
    mkdirSync(join(work, "outside"), { recursive: true });
    symlinkSync(join(work, "outside"), link, "junction");
    await press("Check again");
    await until("document.getElementById('problems').textContent.includes('Not fully checked')");
    equal(await run("document.querySelectorAll('.notice.good').length"), 0);
    await open("a");
    equal(await run("document.getElementById('state').textContent"), "Not fully checked");
    await look("not_fully_checked");
    rmSync(link);
    await press("Check again");
    await until("document.getElementById('state')?.textContent === 'Valid'");
  });
  await test("a dropped file is refused by the page", async () => {
    for (const name of ["dragover", "drop"]) equal(await run(`document.body.dispatchEvent(new DragEvent("${name}", { bubbles: true, cancelable: true }))`), false, name);
  });
  await test("a folder without a project offers to create one", async () => {
    await press("Other folder");
    await until("document.querySelector('.welcome')");
    await press("Open a folder");
    await until("document.querySelector('.folders button')");
    await look("folder_dialog");
    await run(`(() => { const p = document.getElementById("folder-path"); p.value = ${JSON.stringify(setup.fresh)}; })()`);
    await press("Open this folder", "document.getElementById('dialog')");
    await until("document.getElementById('dialog-title').textContent === 'No project in this folder'");
    await look("no_project");
    await press("Create a project", "document.getElementById('dialog')");
    await until("document.querySelector('.side') && project.name === 'fresh' && document.querySelector('.notice.good')");
    await press("Other folder");
    await until("document.querySelector('.recent')");
    await run("[...document.querySelectorAll('.recent button')].find((b) => b.textContent.endsWith('project')).click()");
    await until("project.name === 'project' && document.querySelector('.side')");
  });
  await test("a new feed starts as an unsaved file", async () => {
    await press("New feed");
    await run("document.getElementById('new-name').value = 'orders'");
    await look("new_feed");
    await key("Enter", 13);
    await until("doc && doc.new");
    await run("goTo(1)");
    await look("new_feed_opened");
    await press("Project settings");
    await until("document.getElementById('dialog').open");
    await key("Escape", 27);
    await until("!document.getElementById('dialog').open");
    equal(await run("doc.new"), true);
    await press("Project settings");
    await press("Discard changes", "document.getElementById('dialog')");
    await until("doc && doc.file === 'config.ini'");
  });
  await test("config.ini can be edited", async () => {
    for (let i = 0; i < 4; i++) { await run(`goTo(${i})`); await look(`config_step_${i + 1}`); }
    await run("(() => { doc.model.LOAD_LEASE = { enabled: 'Yes' }; drawStep(); })()");
    equal(await run("[...document.querySelectorAll('#body .choice')].some((s) => s.textContent === 'true (written as Yes)')"), true, "yes means true");
    await type("Lease duration", "5");
    await until("[...document.querySelectorAll('#problems .code')].some((c) => c.textContent === 'HF-CONFIGURATION-006')");
    await look("config_problem");
  });
  await test("a list is chosen from by keyboard and by mouse", async () => {
    await run("setDirty(false); 0");
    await open("a");
    await run("goTo(5)");
    const first = "document.querySelector('#body .check .choice')";
    await run(`${first}.focus()`);
    await key("ArrowDown", 40);
    await until("!document.getElementById('popup').hidden");
    await look("list");
    const names = await run("[...document.querySelectorAll('#popup li')].map((l) => l.textContent)");
    equal(names, await run("info.options.check_names"));
    const marked = () => run("[popup.active, document.getElementById('main').scrollTop]");
    const [, place] = await marked();
    for (const [name, code, to] of [["End", 35, names.length - 1], ["PageUp", 33, Math.max(0, names.length - 9)], ["PageDown", 34, names.length - 1], ["Home", 36, 0]]) {
      await key(name, code);
      await wait(200); // the page would scroll slowly
      equal(await marked(), [to, place], `${name} in the list`);
    }
    await key("Escape", 27);
    equal(await run("document.getElementById('popup').hidden"), true, "Escape closes it");
    const before = await run(`${first}.value`);
    await key(" ", 32, { text: " " });
    await key(names.indexOf(before) ? "ArrowUp" : "ArrowDown", names.indexOf(before) ? 38 : 40);
    await key("Enter", 13);
    equal(await run(`${first}.value`), names[names.indexOf(before) + (names.indexOf(before) ? -1 : 1)], "by keyboard");
    await run(`${first}.click()`);
    await run(`[...document.querySelectorAll('#popup li')].find((l) => l.textContent === ${JSON.stringify(before)}).dispatchEvent(new MouseEvent("mousedown", { bubbles: true, cancelable: true }))`);
    equal(await run(`${first}.value`), before, "by mouse");
    await run("goTo(3)");
    const text = "[...document.querySelectorAll('#body input[role=combobox]')].at(0)";
    await run(`${text}.focus(); ${text}.value = ""; ${text}.dispatchEvent(new Event("input", { bubbles: true }))`);
    await until("!document.getElementById('popup').hidden");
    await key("ArrowDown", 40);
    await key("Enter", 13);
    equal(await run(`${text}.value`), "delta", "suggestion");
    equal(await run("doc.model.target.format"), "delta", "in the model");
    await type("Table name", "new_customers");
    equal(await run("document.querySelector('#flow .end:last-child').textContent"), "target_test.new_customers", "the flow line follows");
    await type("Table name", "");
    equal(await run("document.querySelector('#flow .end:last-child').textContent"), "target_test");
    await run("document.querySelector('#flow .pipe button').click()");
    equal(await run("document.getElementById('step-title').textContent"), "Load type", "the flow line leads to its step");
    await discard();
  });
  await test("the window's own buttons and edges send their commands", async () => {
    sent.length = 0;
    for (const name of ["minimize", "maximize"]) await run(`document.getElementById("window-${name}").click()`);
    await until("document.body.classList.contains('maximized')");
    equal(await run("document.getElementById('window-maximize').getAttribute('aria-label')"), "Restore");
    await run("document.getElementById('titlebar').dispatchEvent(new MouseEvent('dblclick', { bubbles: true }))");
    await until("!document.body.classList.contains('maximized')");
    equal(sent, ["window_minimize", "window_maximize", "window_maximize"]);
    sent.length = 0;
    const mouse = (type, x, y) => send("Input.dispatchMouseEvent", { type, x, y, button: "left", buttons: type === "mouseReleased" ? 0 : 1, clickCount: 1 });
    // A press that moves is a move of the window; a click alone is not.
    await mouse("mousePressed", 700, 18);
    await mouse("mouseReleased", 700, 18);
    await wait(100);
    equal(sent, []);
    await mouse("mousePressed", 700, 18);
    await mouse("mouseMoved", 710, 25);
    await mouse("mouseReleased", 710, 25);
    await wait(100);
    equal(sent, ["window_move"]);
    sent.length = 0;
    await mouse("mousePressed", 1178, 400);
    await mouse("mouseMoved", 1150, 420);
    await mouse("mouseReleased", 1150, 420);
    await wait(200);
    equal(sent, ["window_resize"]);
    equal(await run("document.body.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true }))"), false, "no system menu");
  });
  const mouse = (type, x, y, clickCount = 1) => send("Input.dispatchMouseEvent", { type, x, y, button: "left", buttons: type === "mouseReleased" ? 0 : 1, clickCount });
  /* A real click with a real pause; the page may change meanwhile. */
  const click = async (element, between = async () => {}, clickCount = 1) => {
    const [x, y] = await run(`(() => { const r = ${element}.getBoundingClientRect(); return [r.left + Math.min(r.width / 2, 30), r.top + r.height / 2]; })()`);
    await mouse("mousePressed", x, y, clickCount);
    await between();
    await mouse("mouseReleased", x, y, clickCount);
  };
  await test("a click counts although the page is drawn again under it", async () => {
    await press("Check again");
    await until("doc && !busy");
    await run("doc = null; showProject(); 0");
    await click("document.querySelectorAll('.lane')[0]", async () => {
      await run("window.dispatchEvent(new Event('focus')); 0");
      await wait(400);
    });
    await until("doc && doc.file.endsWith('/a.yml') && !busy", "the feed opens");
    await click("document.querySelectorAll('#steps button')[2]", async () => { await run("check(); 0"); await wait(400); });
    await until("document.getElementById('step-title').textContent === 'Source'");
    // And with the focus in a field, whose own blur comes during the press.
    await run("document.querySelector('#body input').focus()");
    await click("document.querySelectorAll('#steps button')[3]", async () => { await run("check(); 0"); await wait(400); });
    await until("document.getElementById('step-title').textContent === 'Target'");
  });
  await test("the file list stays where it is when a file opens", async () => {
    await run("document.getElementById('side').style.maxHeight = '120px'; document.getElementById('side').scrollTop = 60; 0");
    const set = "document.styleSheets[0].insertRule('.side { max-height: 120px }', document.styleSheets[0].cssRules.length)";
    const rule = await run(set);
    const target = "[...document.querySelectorAll('.side li button')].at(-1)";
    await run(`document.getElementById('side').scrollTop = 60; ${target}.focus(); ${target}.click()`);
    await until("doc.file.endsWith('/c.yml') && !busy");
    equal(await run("document.activeElement.getAttribute('aria-current')"), "true", "focus");
    if (!(await run("document.getElementById('side').scrollTop")) ) throw new Error("scrolled to the top");
    await run(`document.styleSheets[0].deleteRule(${rule})`);
    await open("a");
  });
  await test("a file added by another program appears beside the open one", async () => {
    const added = join(setup.project, feed("ai_new"));
    writeFileSync(added, readFileSync(join(setup.project, feed("a")), "utf8").replace('"a"', '"ai_new"').replaceAll("parallel_customers", "ai_new"));
    await run("window.dispatchEvent(new Event('focus'))");
    await until("[...document.querySelectorAll('.side .name')].some((n) => n.textContent.startsWith('ai_new'))");
    equal(await run("doc.file"), feed("a"));
    await run(`document.querySelector('[data-file="${feed("c")}"]').focus()`);
    rmSync(added);
    await run("window.dispatchEvent(new Event('focus'))");
    await until("![...document.querySelectorAll('.side .name')].some((n) => n.textContent.startsWith('ai_new'))");
    equal(await run("document.activeElement.dataset.file"), feed("c"), "the focus stays at its file");
  });
  await test("the text view keeps the place after saving", async () => {
    await run("document.querySelector('[data-view=text]').click()");
    await until("document.getElementById('text')");
    await run("(() => { const t = document.getElementById('text'); t.value = '# top\\n' + t.value; t.dispatchEvent(new Event('input')); t.focus(); t.setSelectionRange(3, 3); })()");
    await run("review(); 0");
    await until("document.getElementById('dialog').open");
    await press("Save", "document.getElementById('dialog')");
    await until("!document.getElementById('dialog').open && !dirty");
    equal(await run("[document.activeElement.id, document.getElementById('text').selectionStart]"), ["text", 3]);
    await run("document.querySelector('[data-view=form]').click()");
    await until("document.getElementById('steps')");
  });
  await test("a failed save is told although another dialog is open", async () => {
    await run("goTo(6)");
    await type("Keep old versions", "901");
    await until("dirty");
    await run("review(); 0");
    await until("document.getElementById('dialog').open");
    await fault("save fails");
    slow.save = 700;
    await press("Save", "document.getElementById('dialog')");
    await key("Escape", 27);
    await run("exportZip(); 0");
    await press("Export", "document.getElementById('dialog')");
    await until("document.querySelector('.folders')");
    await wait(900);
    equal(await run("Boolean(document.querySelector('.folders').checkVisibility())"), true, "the other dialog stays");
    await press("Cancel", "document.getElementById('dialog')");
    await until("document.getElementById('dialog').open && document.getElementById('dialog').textContent.includes('disk full')");
    // What the other dialog goes on to ask waits until this was read.
    await run("window.later = choose('Later', 'x', [['Fine', true]]); 0");
    await wait(100);
    equal(await run("document.getElementById('dialog').textContent.includes('disk full')"), true);
    await fault("");
    slow.save = 0;
    await press("OK", "document.getElementById('dialog')");
    await until("document.getElementById('dialog').open && document.getElementById('dialog-title').textContent === 'Later'");
    await press("Fine", "document.getElementById('dialog')");
    equal(await run("dirty"), true);
    slow.review = 600;
    await run("review(); 0");
    await run("showConnection(); 0");
    await until("document.getElementById('connect-json')");
    await wait(900);
    equal(await run("document.getElementById('dialog-title').textContent"), "Connect an AI application", "a late review replaces nothing");
    slow.review = 0;
    await press("Close", "document.getElementById('dialog')");
    await discard();
  });
  await test("a double click in the folder dialog goes one level down", async () => {
    mkdirSync(join(work, "pick", "one", "inner"), { recursive: true });
    await press("Export zip");
    await until("document.querySelector('.folders button')");
    await run(`(() => { const p = document.getElementById("folder-path"); p.value = ${JSON.stringify(join(work, "pick"))}; p.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })); })()`);
    await until("document.querySelector('.folders button')?.textContent === 'one'");
    const spot = "document.querySelector('.folders li')";
    await click(spot);
    await wait(140);
    await click(spot, undefined, 2);
    await wait(300);
    equal(await run("document.getElementById('folder-path').value"), join(work, "pick", "one"));
    await press("Cancel", "document.getElementById('dialog')");
  });
  await test("closing with unsaved changes asks in the page", async () => {
    await run("goTo(6)");
    await type("Keep old versions", "900");
    await until("dirty");
    sent.length = 0;
    await run("document.getElementById('window-close').click()");
    await until("document.getElementById('leave').open");
    equal(sent, ["window_asked"]);
    equal(await run("document.activeElement.textContent"), "Keep editing");
    equal(await run("document.getElementById('app').inert && !document.getElementById('titlebar').inert"), true, "only the title bar still works");
    await look("leave");
    await key("Escape", 27);
    equal(await run("document.getElementById('leave').open || document.getElementById('app').inert"), false);
    await run("review(); 0");
    await until("document.getElementById('dialog').open && document.querySelector('.diff')");
    await run("askClose()");
    await until("document.getElementById('leave').open");
    await press("Keep editing", "document.getElementById('leave')");
    equal(await run("document.getElementById('dialog').open && document.getElementById('app').inert && !document.getElementById('dialog').inert"), true, "the dialog below is back");
    await run("askClose()");
    sent.length = 0;
    await press("Close without saving", "document.getElementById('leave')");
    equal(sent, ["window_close"]);
    await run("document.getElementById('leave').close(); document.getElementById('dialog').close()");
    await discard();
    sent.length = 0;
    await run("document.getElementById('window-close').click()");
    await wait(100);
    equal(sent, ["window_asked", "window_close"], "nothing unsaved, no question");
  });
  await test("the configuration is exported as a zip", async () => {
    await press("Export zip");
    await until("document.querySelector('.folders button')");
    await run(`document.getElementById("folder-path").value = ${JSON.stringify(work)}`);
    await look("export");
    await press("Save here", "document.getElementById('dialog')");
    await until(`${title} === "Configuration exported"`);
    equal(readFileSync(join(work, "project.zip")).subarray(0, 2).toString(), "PK");
    await press("OK", "document.getElementById('dialog')");
    await press("Export zip");
    await until("document.querySelector('.folders button')");
    await run(`document.getElementById("folder-path").value = ${JSON.stringify(work)}`);
    await press("Save here", "document.getElementById('dialog')");
    await until(`${title} === "Replace the file?"`);
    await press("Replace", "document.getElementById('dialog')");
    await until(`${title} === "Configuration exported"`);
    await press("OK", "document.getElementById('dialog')");
  });
  await test("an AI application can be connected", async () => {
    await press("Connect AI");
    await until("document.getElementById('connect-json')");
    const servers = JSON.parse(await run("document.getElementById('connect-json').value")).mcpServers;
    const [[name, entry]] = Object.entries(servers);
    if (!name.startsWith("handu-flow-project-")) throw new Error(name);
    equal(entry.args.slice(-2), ["--mcp", setup.project]);
    equal(await run("document.getElementById('connect-command').value.startsWith('claude mcp add ')"), true);
    await look("connect");
    await press("Close", "document.getElementById('dialog')");
  });
  await test("a file changed by an AI application shows up without a click", async () => {
    await press("Check again");
    await until("doc && !busy");
    const path = join(setup.project, feed("a"));
    const content = readFileSync(path, "utf8");
    writeFileSync(path, content.replace(/vacuum_hours: \d+/, "vacuum_hours: 1"));
    await run("doc = null; showProject(); window.dispatchEvent(new Event('focus'))");
    await until("document.querySelector('#problems .code')?.textContent === 'HF-VALIDATION-028'");
    await look("overview_problem");
    writeFileSync(path, content);
    await run("window.dispatchEvent(new Event('focus'))");
    await until("document.querySelector('.notice.good')");
  });
  await test("a narrow window still fits", async () => {
    await send("Emulation.setDeviceMetricsOverride", { width: 720, height: 520, deviceScaleFactor: 1, mobile: false });
    await look("narrow");
  });
  await test("no script ran from a file, nothing was requested, no errors", async () => {
    equal(await run("window.hacked === undefined"), true);
    equal(requests.filter((url) => !url.startsWith("file:") && !url.startsWith("data:")), [], "requests"); // data: is the logo in the page
    equal(problems, [], "browser log");
  });
  await send("Browser.close").catch(() => {});
} finally {
  browser.kill();
  backend.kill();
}
console.log(failures ? `${failures} failed` : "all passed");
process.exit(failures ? 1 : 0);
