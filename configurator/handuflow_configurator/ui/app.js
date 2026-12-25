"use strict";
/* Everything from a file reaches the page as text nodes or input values, never as HTML. */

const $ = (id) => document.getElementById(id);
let info = null; // what the app offers: options, steps, help
let project = null; // the opened folder
let doc = null; // the opened file
let view = "form";
let step = 0;
let dirty = false;
let timer = 0;
let checking = 0; // number of the newest check or review; answers to older ones are dropped
let edited = 0; // number of the newest edit; an answer computed before it is dropped
let loading = 0; // number of the newest request that will replace the open file
let busy = false; // that request is running: the shown file must not be edited or saved
let switching = 0;
let dirtyNumber = 0;
let nextId = 0;

/** The handu-flow logo, from the page's own icon. It says nothing a heading does not. */
const logo = (size) => h("img", { src: $("logo").href, width: size, height: size, alt: "" });

// ---- Talking to Python

let queue = Promise.resolve();

/** Send a command after the one before was answered: Python runs calls in threads, in any order. */
function ask(command, args) {
  const answer = queue.then(() => send(command, args));
  queue = answer.catch(() => {});
  return answer;
}

async function send(command, args) {
  const answer = JSON.parse(await window.pywebview.api.call(command, JSON.stringify(args || {})));
  if (answer.ok) return answer.result;
  const error = new Error(answer.message);
  error.code = answer.code;
  throw error;
}

async function attempt(work) {
  try {
    return await work();
  } catch (error) {
    await message("This did not work", error.message);
    return undefined;
  }
}

// ---- Building the page

function h(tag, props, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(props || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else if (name === "value" || name === "checked" || name === "disabled") node[name] = value;
    else node.setAttribute(name, value === true ? "" : value);
  }
  node.append(...children.flat().filter((child) => child !== null && child !== undefined && child !== false));
  return node;
}

const button = (label, onclick, props) => h("button", { type: "button", onclick, ...props }, label);

function say(text) {
  const status = $("status");
  status.textContent = text;
  status.hidden = false;
  clearTimeout(say.timer);
  say.timer = setTimeout(() => { status.hidden = true; }, 9000);
}

function openDialog(title, body, actions, narrow) {
  const dialog = $("dialog");
  dialog.oncancel = null;
  dialog.className = narrow ? "narrow" : "";
  dialog.replaceChildren(h("h2", { id: "dialog-title" }, title), ...body, h("div", { class: "actions" }, actions));
  if (!dialog.open) dialog.showModal();
}

/** A question with buttons; answers the chosen value, or null when closed with Escape. */
function choose(title, text, options) {
  return new Promise((resolve) => {
    const dialog = $("dialog");
    const pick = (value) => () => { dialog.close(); resolve(value); };
    openDialog(title, [h("p", null, text)],
      options.map(([label, value, main]) => button(label, pick(value), main ? { class: "main", autofocus: true } : {})), true);
    dialog.oncancel = () => resolve(null);
  });
}

/** Tell something that must not get lost: after the open dialog, if there is one. */
function tell(title, text) {
  if ($("dialog").open) $("dialog").addEventListener("close", () => tell(title, text), { once: true });
  else return message(title, text);
}

const message = (title, text) => choose(title, text, [["OK", true, true]]);

async function mayLeave() {
  if (!dirty) return true;
  return (await choose("Discard your changes?", `The changes to ${doc.file} are not saved.`,
    [["Keep editing", false, true], ["Discard changes", true]])) === true;
}

function setDirty(value) {
  if (dirty === value) return;
  dirty = value;
  // Not in the queue: closing the window must ask, even while a slow check runs.
  send("dirty", { value, number: ++dirtyNumber }).catch(() => {});
}

// ---- Folder

function showWelcome(error) {
  const recent = info.recent.length ? h("div", null, h("h3", null, "Recent folders"),
    h("ul", { class: "recent" }, info.recent.map((folder, index) =>
      h("li", null, button(folder, () => openProject("open_recent", { index }), { class: "link" }))))) : null;
  $("app").replaceChildren(h("main", { class: "welcome" }, logo(72),
    h("h1", null, "Set up a handu-flow project"),
    h("p", null, "Open the folder that holds config.ini and feed_configuration, or create a new project."),
    error && h("p", { class: "notice bad", role: "alert" }, error),
    h("div", { class: "actions" },
      button("Open a folder", () => openProject("open_folder"), { class: "main" }),
      button("Create a project", () => openProject("create_project")),
      project && button("Back", () => showProject())),
    recent,
    h("p", { class: "soft small" }, `This app only edits configuration files. It runs no loads and uses no network. Version ${info.version}, with the checks of handu-flow ${info.library_version}.`)));
}

async function openProject(command, args) {
  let opened;
  try {
    opened = await ask(command, args);
  } catch (error) {
    if (error.code !== "no_project") { await message("This did not work", error.message); return; }
    if (!(await choose("No project in this folder", error.message, [["Create a project", true, true], ["Cancel", false]]))) return;
    opened = await attempt(() => ask("create_here"));
  }
  if (!opened) return;
  project = opened;
  doc = null;
  setDirty(false);
  showProject();
}

async function refresh() {
  if (await mayLeave()) await reopen(doc && !doc.new ? doc.file : null);
}

/** Read the folder again and show the given file, or the overview when it is gone. */
async function reopen(file) {
  const fresh = await replaceFile(() => ask("refresh"));
  if (!fresh) return;
  project = fresh;
  if (file && (file === "config.ini" || project.feeds.some((feed) => feed.file === file))) await loadFile(file);
  else { doc = null; setDirty(false); showProject(); }
}

function setBusy(value) {
  busy = value;
  const main = $("main");
  if (main) { main.inert = value; main.setAttribute("aria-busy", String(value)); }
}

/** Run a request whose answer replaces the open file. Until then the file is locked: what is
    typed or saved now would be lost, or meant for another file. Undefined: failed or outdated. */
async function replaceFile(work) {
  const mine = ++loading;
  clearTimeout(timer);
  checking += 1;
  setBusy(true);
  let answer;
  let failure = null;
  try { answer = await work(); } catch (error) { failure = error; }
  if (mine !== loading) return undefined;
  setBusy(false);
  if (!failure) return answer;
  await message("This did not work", failure.message);
  if (failure.code === "missing") await reopen(null);
  else if (doc) check();
  return undefined;
}

const report = () => (doc ? doc.report : project.report);

function showProject() {
  const main = h("main", { class: "main-area", id: "main" });
  $("app").replaceChildren(h("div", { class: "workspace" },
    h("header", { class: "top" }, logo(34),
      h("div", { class: "where" }, h("h1", { class: "hide" }, "handu-flow configurator"),
        h("p", null, h("b", null, project.name)), h("p", { class: "soft small", title: project.folder }, project.folder)),
      button("Check again", refresh),
      button("Other folder", async () => {
        const fresh = (await mayLeave()) && (await replaceFile(() => ask("start")));
        if (!fresh) return;
        doc = null;
        setDirty(false);
        info.recent = fresh.recent;
        showWelcome();
      })),
    h("nav", { class: "side", id: "side", "aria-label": "Files" }), main));
  drawSide();
  if (doc) drawEditor(); else drawOverview();
}

function drawSide() {
  const counts = new Map();
  for (const problem of report().problems) counts.set(problem.file, (counts.get(problem.file) || 0) + 1);
  const entry = (file, name, sub) => h("li", null, button(
    [h("span", { class: "name" }, name, sub && h("span", { class: "soft small" }, sub)),
      counts.has(file) && h("span", { class: "count" }, String(counts.get(file)), h("span", { class: "hide" }, " problems"))],
    () => openFile(file), doc && doc.file === file ? { "aria-current": "true" } : {}));
  const folders = new Map();
  for (const feed of project.feeds) {
    const folder = feed.file.split("/").slice(1, -1).join("/") || "feed_configuration";
    if (!folders.has(folder)) folders.set(folder, []);
    folders.get(folder).push(feed);
  }
  if (doc && doc.new) folders.set("Not saved yet", [{ file: doc.file, identifier: null, load_type: null }]);
  const held = $("side").contains(document.activeElement) ? [...$("side").querySelectorAll("button")].indexOf(document.activeElement) : -1;
  $("side").replaceChildren(
    h("ul", null, entry("config.ini", "Project settings", "config.ini")),
    ...[...folders].flatMap(([folder, feeds]) => [h("h3", null, folder),
      h("ul", null, feeds.map((feed) => entry(feed.file, feed.identifier || feed.file.split("/").pop(), feed.load_type || (feed.identifier ? null : "feed"))))]),
    button("New feed", askNewFeed, { class: "new" }));
  if (held >= 0) $("side").querySelectorAll("button")[held]?.focus();
}

function drawOverview() {
  const feeds = project.feeds.length;
  $("main").replaceChildren(h("div", { class: "editor" },
    h("div", null, h("h2", null, "Project check"), h("p", { class: "soft" }, `${feeds} feed${feeds === 1 ? "" : "s"}. Choose a file on the left to edit it.`)),
    h("div", { class: "card", id: "problems" })));
  drawProblems();
}

async function askNewFeed() {
  if (!(await mayLeave())) return;
  const folders = [...new Set(project.feeds.map((feed) => feed.file.split("/").slice(1, -1).join("/")).filter(Boolean))];
  const folder = h("input", { type: "text", id: "new-folder", list: "new-folders", value: folders[0] || "", spellcheck: "false" });
  const name = h("input", { type: "text", id: "new-name", spellcheck: "false", "aria-describedby": "new-help" });
  const problem = h("p", { class: "notice bad", role: "alert", hidden: true });
  const create = async () => {
    setBusy(true);
    try {
      const opened = await ask("new_feed", { folder: folder.value, name: name.value });
      $("dialog").close();
      showFile(opened);
      setDirty(true);
    } catch (error) { problem.textContent = error.message; problem.hidden = false; }
    setBusy(false);
  };
  name.addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); create(); } });
  openDialog("New feed", [
    h("div", { class: "field" }, h("label", { for: "new-folder" }, "Folder in feed_configuration"), folder,
      h("datalist", { id: "new-folders" }, folders.map((value) => h("option", { value })))),
    h("div", { class: "field" }, h("label", { for: "new-name" }, "File name"), name,
      h("p", { class: "help", id: "new-help" }, "Small letters, digits and underscores, starting with a letter, for example orders.")),
    problem], [button("Continue", create, { class: "main" }), button("Cancel", () => $("dialog").close())], true);
  name.focus();
}

// ---- File

async function openFile(file) {
  if (doc && doc.file === file) return;
  if (await mayLeave()) await loadFile(file);
}

async function loadFile(file) {
  const opened = await replaceFile(() => ask("open_file", { file }));
  if (!opened) return;
  setDirty(false);
  showFile(opened);
}

function showFile(opened) {
  clearTimeout(timer);
  checking += 1;
  if (!doc || (doc.file === "config.ini") !== (opened.file === "config.ini")) step = 0;
  doc = opened;
  doc.source = doc.text; // what the form's values are written into
  doc.base = structuredClone(doc.model);
  doc.error = null;
  view = doc.form_blocker ? "text" : "form";
  showProject();
}

const steps = () => (doc.file === "config.ini" ? info.config_steps : info.feed_steps);

function drawEditor() {
  const main = $("main");
  const switchTo = async (next) => {
    const mine = ++switching;
    if (next === view || busy) return;
    const target = doc;
    // Go on only from an answer that covers the last edit: the other view starts from it.
    while (!(await check())) if (mine !== switching || target !== doc || busy) return;
    if (mine !== switching || target !== doc) return;
    if (doc.error) {
      if (next !== "text") return;
      if (!(await choose("Go to the text without the last change?", doc.error, [["Keep editing", false, true], ["Go to the text", true]]))) return;
      doc.error = null;
    }
    if (next === "form" && doc.form_blocker) { await message("The form cannot show this file", `Edit it as text, because ${doc.form_blocker}.`); return; }
    view = next;
    drawEditor();
    $("main").querySelector(`[data-view=${next}]`).focus();
    check();
  };
  const tab = (name, label) => button(label, () => switchTo(name), { "aria-pressed": String(view === name), "data-view": name });
  main.replaceChildren(h("div", { class: "editor" },
    h("div", { class: "head" },
      h("div", null, h("p", { class: "soft small" }, doc.new ? "New file, not saved yet" : "Editing"), h("p", null, h("b", null, doc.file))),
      button("", () => { $("problems").scrollIntoView(); $("problems").focus(); }, { class: "link state", id: "state" }),
      h("div", { class: "views", role: "group", "aria-label": "View" }, tab("form", "Form"), tab("text", "Text")),
      button("Review and save", review, { class: "main", title: "Ctrl+S" })),
    h("div", { id: "banner", "aria-live": "polite" }),
    view === "form" ? h("ol", { class: "steps", id: "steps", "aria-label": "Steps" }) : null,
    h("section", { class: "card", id: "body", "aria-label": view === "form" ? "Form" : "Text" }),
    h("section", { class: "card", id: "problems", tabindex: "-1", "aria-label": "Problems" })));
  if (view === "form") drawStep(); else drawText();
  drawProblems();
}

function drawText() {
  const area = h("textarea", { class: "text-view", id: "text", spellcheck: "false", wrap: "off", "aria-label": `Text of ${doc.file}`,
    oninput: () => { doc.text = area.value; changed(); } });
  area.value = doc.text;
  $("body").replaceChildren(doc.form_blocker ? h("p", { class: "notice" }, `This file is shown as text because ${doc.form_blocker}.`) : "", area);
}

function drawStep(focus) {
  const all = steps();
  drawSteps();
  const current = all[step];
  $("body").replaceChildren(
    h("div", null, h("h2", { tabindex: "-1", id: "step-title" }, current.title), h("p", { class: "soft" }, current.intro)),
    ...current.fields.map(field), current.note ? h("p", { class: "notice small" }, current.note) : "",
    h("div", { class: "foot" }, button("Back", () => goTo(step - 1), { disabled: step === 0 }),
      h("span", { class: "space" }),
      step < all.length - 1 ? button("Next", () => goTo(step + 1), { class: "main" }) : button("Review and save", review, { class: "main" })));
  if (focus) { $("step-title").focus(); $("main").scrollTop = 0; }
}

function drawSteps() {
  const counts = steps().map(() => 0);
  for (const problem of report().problems) if (problem.file === doc.file) counts[stepOf(problem)] += 1;
  const had = document.activeElement && document.activeElement.closest("#steps li");
  const at = had ? [...$("steps").children].indexOf(had) : -1;
  $("steps").replaceChildren(...steps().map((entry, index) => h("li", null,
    button([`${index + 1}. ${entry.title}`, counts[index] ? h("span", { class: "count" }, String(counts[index]), h("span", { class: "hide" }, " problems")) : null],
      () => goTo(index), index === step ? { "aria-current": "step" } : {}))));
  if (at >= 0) $("steps").children[at].firstChild.focus();
}

function goTo(index) { step = index; drawStep(true); }

// ---- Values in the model

const isMap = (value) => value !== null && typeof value === "object" && !Array.isArray(value) && !("$" in value);
const shown = (value) => (value === null || value === undefined ? "" : typeof value === "object" ? ("$" in value ? value.text : JSON.stringify(value)) : String(value));
const isNumber = (value) => value !== null && typeof value === "object" && value.$ === "number";
const number = (text) => ({ $: "number", text });
const own = (map, key) => (map !== null && typeof map === "object" && Object.hasOwn(map, key) ? map[key] : undefined);
const read = (path, from) => path.reduce((value, key) => own(value, key), from === undefined ? doc.model : from);

/** Set a value; undefined removes the key. A key that was empty in the file stays, empty. */
function write(path, value) {
  let at = doc.model;
  for (const key of path.slice(0, -1)) {
    if (own(at, key) === null || typeof own(at, key) !== "object") at[key] = {};
    at = at[key];
  }
  const key = path[path.length - 1];
  if (value !== undefined) at[key] = value;
  else if (read(path, doc.base) === null) at[key] = null;
  else if (Array.isArray(at)) at.splice(key, 1);
  else delete at[key];
  changed();
}

function redraw(path, last) {
  drawStep();
  const row = last && [...document.querySelectorAll(`[data-at="${CSS.escape(JSON.stringify(path))}"]`)].pop();
  if (row) row.focus();
}

// ---- Fields

function labelled(spec, control, extra) {
  const id = `f${++nextId}`;
  control.id = id;
  if (spec.help) control.setAttribute("aria-describedby", `${id}h`);
  if (spec.required) control.setAttribute("aria-required", "true");
  return h("div", { class: "field" + (spec.wide ? " wide" : "") },
    h("label", { for: id }, spec.label, " ", spec.required && h("span", { class: "tag" }, "required")),
    control, extra, spec.help && h("p", { class: "help", id: `${id}h` }, spec.help));
}

function framed(spec, ...content) {
  const id = `f${++nextId}h`;
  return h("fieldset", { class: "field wide", "aria-describedby": spec.help ? id : null },
    h("legend", null, spec.label, " ", spec.required && h("span", { class: "tag" }, "required")),
    spec.help && h("p", { class: "help", id }, spec.help), ...content);
}

function field(spec) { return FIELDS[spec.kind](spec); }

function suggestions(values) {
  const id = `f${++nextId}s`;
  return [id, h("datalist", { id }, values.map((value) => h("option", { value })))];
}

function box(value, label, oninput, more) {
  return h("input", { type: "text", value: shown(value), "aria-label": label, spellcheck: "false", autocomplete: "off",
    oninput: (event) => oninput(event.target.value), ...more });
}

function picker(value, options, onchange, empty, same) {
  const current = shown(value);
  const pairs = options.map((option) => (Array.isArray(option) ? option : [option, option]));
  if (empty || !current) pairs.unshift(["", empty || "Choose…"]);
  const meaning = own(same, current.trim().toLowerCase());
  if (current && !pairs.some(([key]) => key === current)) pairs.push([current, meaning ? `${meaning} (written as ${current})` : `${current} (not known)`]);
  const select = h("select", { onchange: () => onchange(select.value) }, pairs.map(([key, text]) => h("option", { value: key }, text)));
  select.value = current;
  return select;
}

const FIELDS = {
  text(spec) {
    const list = spec.suggestions ? suggestions(spec.suggestions) : null;
    const control = box(read(spec.path), null, (text) =>
      write(spec.path, text === "" && !spec.required && !spec.keep_empty ? undefined : text), list && { list: list[0] });
    return labelled(spec, control, list && list[1]);
  },

  number(spec) {
    return labelled(spec, box(read(spec.path), null, (text) =>
      write(spec.path, text.trim() === "" ? undefined : number(text)), { inputmode: "decimal" }));
  },

  select(spec) {
    const options = typeof spec.options === "string" ? info.options[spec.options] : spec.options;
    return labelled(spec, picker(read(spec.path), options, (value) => write(spec.path, value === "" ? undefined : value),
      spec.required ? null : "Default", spec.same));
  },

  choice(spec) {
    const name = `f${++nextId}`;
    const current = shown(read(spec.path));
    const known = info.options[spec.options];
    return framed(spec,
      current && !known.includes(current) && h("p", { class: "notice bad" }, `The file says ${current}, which handu-flow does not know.`),
      known.map((value) => h("label", { class: "option" },
        h("input", { type: "radio", name, value, checked: value === current, onchange: () => write(spec.path, value) }),
        h("span", null, h("b", null, value), h("span", { class: "soft" }, own(spec.descriptions, value) || "")))));
  },

  list(spec) {
    const value = read(spec.path);
    const items = Array.isArray(value) ? value : value === undefined || value === null || value === "" ? [] : [value];
    const list = spec.suggest === "feeds" ? suggestions(project.feeds.map((feed) => feed.identifier).filter((id) => id && id !== read(["feed_meta", "unique_identifier"]))) : null;
    const put = (next) => write(spec.path, next.length ? next : undefined);
    return framed(spec, list && list[1],
      items.map((item, index) => h("div", { class: "row" },
        box(item, `${spec.item} ${index + 1}`, (text) => { items[index] = text; put(items.slice()); }, { "data-at": JSON.stringify(spec.path), list: list && list[0] }),
        button("Remove", () => { put(items.filter((_, i) => i !== index)); redraw(spec.path, true); }, { "aria-label": `Remove ${spec.item.toLowerCase()} ${index + 1}` }))),
      h("div", null, button(`Add ${spec.item.toLowerCase()}`, () => { put([...items, ""]); redraw(spec.path, true); })));
  },

  map(spec) {
    const value = read(spec.path);
    const rows = isMap(value) ? Object.entries(value) : [];
    const put = () => {
      const filled = rows.filter(([key]) => key !== "");
      write(spec.path, filled.length ? Object.fromEntries(filled) : undefined);
    };
    const line = (row, index) => h("div", { class: "row" },
      box(row[0], `Column ${index + 1}`, (text) => { row[0] = text; put(); }, { placeholder: "Column", "data-at": JSON.stringify(spec.path) }),
      box(row[1], `Value ${index + 1}`, (text) => { row[1] = isNumber(row[1]) ? number(text) : text; put(); }, { placeholder: "Value" }),
      button("Remove", () => { rows.splice(index, 1); put(); redraw(spec.path); }, { "aria-label": `Remove column ${index + 1}` }));
    const lines = h("div", { class: "field" }, rows.map(line));
    return framed(spec, lines, h("div", null, button("Add column", () => {
      rows.push(["", ""]);
      lines.append(line(rows[rows.length - 1], rows.length - 1));
      lines.lastChild.querySelector("input").focus();
    })));
  },

  group(spec) {
    const value = read(spec.path);
    const on = own(value, "enabled") === true;
    return h("div", { class: "field wide" },
      toggle(spec, on, (checked) => {
        if (checked) write([...spec.path, "enabled"], true);
        else if (isMap(read(spec.path, doc.base))) write([...spec.path, "enabled"], false);
        else write(spec.path, undefined);
        drawStep();
        focusToggle(spec);
      }),
      on && h("div", { class: "nested" }, spec.fields.map(field)));
  },

  schema(spec) {
    const value = read(spec.path);
    const fields = Array.isArray(own(value, "fields")) ? value.fields : [];
    const at = [...spec.path, "fields"];
    const types = suggestions([...info.options.schema_types, "decimal(18,2)"]);
    const add = () => write(at, [...fields, { name: "", type: "string", nullable: true, metadata: {} }]);
    return h("div", { class: "field wide" },
      toggle(spec, isMap(value), (checked) => {
        if (checked) { write([...spec.path, "type"], "struct"); add(); } else write(spec.path, undefined);
        drawStep();
        focusToggle(spec);
      }),
      isMap(value) && h("div", { class: "nested" }, types[1],
        h("table", { class: "schema" },
          h("thead", null, h("tr", null, ["Column", "Type", "May be NULL", ""].map((text) => h("th", { scope: "col" }, text)))),
          h("tbody", null, fields.map((entry, index) => h("tr", null,
            h("td", null, box(own(entry, "name"), `Name of column ${index + 1}`, (text) => write([...at, index, "name"], text), { "data-at": JSON.stringify(at) })),
            h("td", null, box(own(entry, "type"), `Type of column ${index + 1}`, (text) => write([...at, index, "type"], text), { list: types[0] })),
            h("td", null, h("input", { type: "checkbox", checked: own(entry, "nullable") === true, "aria-label": `Column ${index + 1} may be NULL`, onchange: (event) => write([...at, index, "nullable"], event.target.checked) })),
            h("td", null, button("Remove", () => { write(at, fields.filter((_, i) => i !== index)); redraw(at, true); }, { "aria-label": `Remove column ${index + 1}` })))))),
        h("div", null, button("Add column", () => { add(); redraw(at, true); }))));
  },

  checks(spec) {
    const value = read(spec.path);
    const groups = Array.isArray(value) ? value : [];
    return framed(spec, groups.map((group, index) => checkGroup(spec, groups, group, index)),
      h("div", null, button("Add group", () => {
        write(spec.path, [...groups, { check_group_identifier: "", description: "", run_type: "PRE_LOAD", column: "", checks: [{ name: "null_check" }] }]);
        redraw(spec.path, true);
      })));
  },
};

function toggle(spec, on, onchange) {
  const id = `f${++nextId}`;
  return [h("div", { class: "row" },
    h("input", { type: "checkbox", id, checked: on, "aria-describedby": `${id}h`, "data-toggle": spec.path.join("."), onchange: (event) => onchange(event.target.checked) }),
    h("label", { for: id, class: "label" }, h("b", null, spec.label))), h("p", { class: "help", id: `${id}h` }, spec.help)];
}

function focusToggle(spec) { document.querySelector(`[data-toggle="${spec.path.join(".")}"]`).focus(); }

function checkGroup(spec, groups, group, index) {
  const at = [...spec.path, index];
  const checks = Array.isArray(own(group, "checks")) ? group.checks : [];
  const text = (key, label, help, more) => {
    const control = box(own(group, key), null, (typed) => write([...at, key], typed), more);
    return labelled({ label, help, required: true }, control);
  };
  return h("fieldset", { class: "group" },
    h("legend", { class: "small" }, `Group ${index + 1}`),
    h("div", { class: "pair" },
      text("check_group_identifier", "Group identifier", "Unique within the feed.", { "data-at": JSON.stringify(spec.path) }),
      text("column", "Column", "The column the checks read.")),
    text("description", "Description", null),
    labelled({ label: "When", required: true }, picker(own(group, "run_type"),
      info.options.run_types.map((type) => [type, type === "PRE_LOAD" ? "PRE_LOAD – the source, before loading" : type === "POST_LOAD" ? "POST_LOAD – the target, after loading" : type]),
      (value) => write([...at, "run_type"], value))),
    FIELDS.list({ path: [...at, "dependency_datasets"], label: "Dependency datasets", item: "Dataset", help: "Optional: datasets this group depends on." }),
    checks.map((check, number) => checkForm(spec, [...at, "checks", number], check, number, () => {
      write([...at, "checks"], checks.filter((_, i) => i !== number));
      drawStep();
    })),
    h("div", { class: "actions" },
      button("Add check", () => { write([...at, "checks"], [...checks, { name: "null_check" }]); drawStep(); }),
      button("Remove group", () => { write(spec.path, groups.filter((_, i) => i !== index)); redraw(spec.path, true); }, { "aria-label": `Remove group ${index + 1}` })));
}

function checkForm(spec, at, check, index, remove) {
  const name = shown(own(check, "name"));
  const range = own(check, "range");
  const typed = (path, label, help, kind) => labelled({ label, help, required: kind !== "optional" },
    box(read(path), null, (text) => write(path, text === "" && kind === "optional" ? undefined : kind === "number" || (kind === "optional" && path.at(-1) === "threshold") ? number(text) : text)));
  const area = (key, label, help) => {
    const control = h("textarea", { spellcheck: "false", oninput: () => write([...at, key], control.value) });
    control.value = shown(own(check, key));
    return labelled({ label, help, required: true }, control);
  };
  const parts = [];
  if (name === "range_check") {
    const bounds = [own(range, "from_inc"), own(range, "to_exc")];
    const kind = bounds.some(isNumber) || bounds.every((bound) => bound === undefined) ? "number" : "text";
    parts.push(labelled({ label: "The bounds are" }, picker(kind, [["number", "Numbers"], ["text", "Dates or text"]], (next) => {
      for (const key of ["from_inc", "to_exc"]) {
        const bound = shown(own(read([...at, "range"]), key));
        write([...at, "range", key], next === "number" ? number(bound) : bound);
      }
      if (next === "number") write([...at, "range", "spark_timestamp_format"], undefined);
      drawStep();
    })),
    h("div", { class: "pair" }, typed([...at, "range", "from_inc"], "From (included)", null, kind), typed([...at, "range", "to_exc"], "To (not included)", null, kind)));
    if (kind === "text") parts.push(typed([...at, "range", "spark_timestamp_format"], "Timestamp format", "Needed for dates and timestamps, for example yyyy-MM-dd HH:mm:ss.", "optional"));
  } else if (name === "custom_check") {
    parts.push(area("sql_query_full_dataset", "Query for all rows", "One read-only query. Its rows are the total."),
      area("sql_query_fail_dataset", "Query for failing rows", "One read-only query. Its rows are the failures."));
  }
  return h("div", { class: "check", role: "group", "aria-label": `Check ${index + 1}` },
    h("div", { class: "pair" },
      labelled({ label: `Check ${index + 1}`, help: own(spec.descriptions, name), required: true }, picker(name, info.options.check_names, (next) => {
        const fresh = { name: next };
        if (own(check, "threshold") !== undefined) fresh.threshold = check.threshold;
        if (next === "range_check") fresh.range = { from_inc: number("0"), to_exc: number("100") };
        if (next === "custom_check") Object.assign(fresh, { sql_query_full_dataset: "", sql_query_fail_dataset: "" });
        write(at, fresh);
        drawStep();
      })),
      typed([...at, "threshold"], "Tolerated share of failing rows", "0.1 means 10%. Empty: one failing row fails the check.", "optional")),
    parts, h("div", null, button("Remove check", remove, { "aria-label": `Remove check ${index + 1}` })));
}

// ---- Checking and saving

function changed() {
  edited += 1;
  setDirty(true);
  clearTimeout(timer);
  timer = setTimeout(check, 450);
}

/** Which file a command is for, and its content. */
const edits = () => ({ file: doc.file, id: doc.id, ...(view === "form" ? { text: doc.source, model: doc.model } : { text: doc.text }) });

/** Validate what is on the page. True when the answer covers the last edit. */
async function check() {
  clearTimeout(timer);
  if (!doc || busy) return false;
  const [mine, edit, target, fromText] = [++checking, edited, doc, view === "text"];
  let state = null;
  let error = null;
  try { state = await ask("check", edits()); } catch (failure) { error = failure.message; }
  if (mine !== checking || edit !== edited || target !== doc) return false;
  doc.error = error;
  if (state) accept(state, fromText);
  drawProblems();
  drawSide();
  return true;
}

function accept(state, fromText) {
  doc.report = state.report;
  doc.changed_on_disk = state.changed_on_disk;
  doc.form_blocker = state.form_blocker;
  if (fromText) { doc.source = state.text; doc.model = state.model; doc.base = structuredClone(state.model); } else doc.text = state.text;
  setDirty(state.changed);
}

function stepOf(problem) {
  const text = `${problem.message} ${problem.detail}`;
  const ids = steps().map((entry) => entry.id);
  const word = info.step_words.find(([part, id]) => text.includes(part) && ids.includes(id));
  return ids.indexOf(word ? word[1] : own(info.step_of_rule, problem.rule));
}

const unread = (all) => all.skipped_links.length ? `Not read, because these links lead out of the folder or cannot be followed here: ${all.skipped_links.join(", ")}. A run of handu-flow would read them.` : "";

function drawProblems() {
  const problems = report().problems;
  const file = doc && doc.file;
  const here = problems.filter((problem) => problem.file === file);
  const other = problems.filter((problem) => problem.file !== file);
  const item = (problem) => {
    const inFile = file && problem.file === file;
    const target = inFile && view === "form" ? stepOf(problem) : -1;
    const known = problem.file === "config.ini" || project.feeds.some((feed) => feed.file === problem.file);
    return h("li", null, h("p", null, h("span", { class: "code mono" }, problem.code), " ", problem.message),
      problem.detail && h("p", { class: "soft small" }, problem.detail),
      target >= 0 && target !== step && button(`Go to ${steps()[target].title}`, () => goTo(target), { class: "link" }),
      !inFile && known && button(`Open ${problem.file}`, () => openFile(problem.file), { class: "link" }));
  };
  const part = (title, list) => list.length ? h("div", null, h("h3", null, title), h("ul", { class: "problems" }, list.map(item))) : "";
  const all = report();
  $("problems").replaceChildren(
    problems.length
      ? h("p", { role: "status" }, `${problems.length} problem${problems.length === 1 ? "" : "s"} found by handu-flow's validation. A run would stop before loading anything.`)
      : all.complete ? h("p", { class: "notice good", role: "status" }, "handu-flow's validation accepts this configuration.")
      : h("p", { class: "notice", role: "status" }, "Not fully checked. What could be read has no problems."),
    all.stopped_at_config ? h("p", { class: "notice" }, "Feeds are not checked until config.ini can be read.") : "",
    part(file ? "In this file" : "Found", file ? here : problems), file ? part("In other files", other) : "",
    all.skipped_links.length ? h("p", { class: "notice" }, unread(all)) : "",
    h("details", null, h("summary", null, "What only a real run can check"), h("ul", { class: "small" }, info.not_checked.map((text) => h("li", null, text)))));
  if (!doc) return;
  if (view === "form") drawSteps();
  const state = $("state");
  state.textContent = problems.length ? `${problems.length} problem${problems.length === 1 ? "" : "s"}` : all.complete ? "Valid" : "Not fully checked";
  state.className = `link state ${problems.length ? "bad" : all.complete ? "good" : ""}`;
  const banner = [];
  if (doc.error) banner.push(h("p", { class: "notice bad" }, `${doc.error} The problems below are from before this change.`));
  if (doc.changed_on_disk) banner.push(h("div", { class: "notice bad" }, h("p", null, "Another program changed this file. Saving is blocked so that its changes are not lost."), button("Load the file from disk", reload)));
  $("banner").replaceChildren(...banner);
}

async function reload() {
  if ($("dialog").open) $("dialog").close();
  if (await mayLeave()) await (doc.new ? reopen(doc.file) : loadFile(doc.file));
}

async function review() {
  if (!doc || busy) return;
  clearTimeout(timer);
  checking += 1;
  const [edit, target, fromText] = [edited, doc, view === "text"];
  let result;
  try { result = await ask("review", edits()); } catch (error) {
    if (target === doc && !busy) await message("This did not work", error.message);
    return;
  }
  if (target !== doc || busy) return;
  if (edit !== edited) { say("You changed the file while it was being checked. Choose Review and save again."); return; }
  accept(result, fromText);
  drawProblems();
  drawSide();
  if (!result.changed) { say("Nothing to save: the file has not changed."); return; }
  const count = result.report.problems.length;
  const file = { file: doc.file, id: doc.id };
  const sign = { added: "+", removed: "−", same: " ", gap: "…" };
  const word = { added: "added ", removed: "removed ", same: "", gap: "" };
  const rows = result.diff.map((row) => h("tr", { class: row.kind },
    h("td", { class: "n" }, shown(row.old)), h("td", { class: "n" }, shown(row.new)),
    h("td", null, h("span", { "aria-hidden": "true" }, sign[row.kind]), h("span", { class: "hide" }, word[row.kind])),
    h("td", null, row.text, row.note && h("span", { class: "soft" }, `  (${row.note})`))));
  const failure = h("div", { class: "notice bad", role: "alert", hidden: true });
  const save = button(count ? "Save with problems" : "Save", async () => {
    save.disabled = true;
    const mine = ++loading;
    setBusy(true); // Escape closes the dialog, but what is typed now would be replaced
    try {
      const saved = await ask("save", { ...file, token: result.token });
      if (saved.project) project = saved.project;
      const notes = [saved.problem && `The project could not be checked again: ${saved.problem}`, saved.note].filter(Boolean);
      const note = () => notes.length && tell(`Saved ${file.file}, but…`, notes.join(" "));
      if (mine !== loading) { note(); return; } // another file is being opened
      setBusy(false);
      $("dialog").close();
      dirty = true;
      setDirty(false);
      if (saved.opened) {
        const [oldView, oldStep] = [view, step];
        showFile(saved.opened);
        if (!doc.form_blocker) view = oldView;
        step = oldStep;
        drawEditor();
      } else {
        Object.assign(doc, { id: saved.id, new: false, changed_on_disk: false });
        drawEditor();
      }
      if (view === "form") $("step-title").focus(); else $("text").focus();
      await note();
      say(saved.backup ? `Saved ${file.file}. The previous version is kept in ${saved.backup}` : `Saved ${file.file}.`);
    } catch (error) {
      if (mine !== loading) { tell(`${file.file} was not saved`, error.message); return; }
      setBusy(false);
      if (!$("dialog").open) { await message("Not saved", error.message); check(); return; }
      failure.replaceChildren(h("p", null, error.message));
      if (error.code === "conflict") failure.append(button("Load the file from disk", reload));
      failure.hidden = false;
    }
  }, { class: "main" });
  openDialog(`Changes to ${doc.file}`, [
    count ? h("p", { class: "notice bad" }, `handu-flow's validation finds ${count} problem${count === 1 ? "" : "s"} in the project with this change. A run would not start.`)
      : result.report.complete ? h("p", { class: "notice good" }, "handu-flow's validation accepts the project with this change.")
      : h("p", { class: "notice" }, `No problems found, but the project is not fully checked. ${unread(result.report)}`),
    h("div", { class: "diff-box", tabindex: "0", role: "region", "aria-label": "Changed lines" }, h("table", { class: "diff" }, h("tbody", null, rows))),
    failure], [save, button("Keep editing", () => $("dialog").close())]);
  save.focus();
}

document.addEventListener("keydown", (event) => {
  if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "s") {
    event.preventDefault();
    if (doc && !$("dialog").open) review();
  }
});
// A dropped file must not open in place of the page. Python refuses that as well (window.py).
for (const name of ["dragover", "drop"]) window.addEventListener(name, (event) => event.preventDefault());
window.addEventListener("focus", () => { if (doc && !$("dialog").open) check(); });

async function begin() {
  if (info) return;
  try {
    info = await ask("start");
  } catch (error) {
    $("app").replaceChildren(h("p", { class: "loading", role: "alert" }, error.message));
    return;
  }
  project = info.project;
  if (project) showProject(); else showWelcome(info.error);
}
if (window.pywebview && window.pywebview.api && window.pywebview.api.call) begin();
else window.addEventListener("pywebviewready", begin);
