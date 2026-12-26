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

/** One list for every field that offers values, drawn by the page and not by the system. */
const popup = { owner: null, items: [], active: -1, pick: null };

function openPopup(owner, items, active, pick) {
  closePopup();
  if (!items.length) return;
  Object.assign(popup, { owner, items, pick });
  const list = $("popup");
  list.replaceChildren(...items.map(([, text], index) => h("li", { role: "option", id: `popup-${index}`,
    // Not click: the field must keep the focus.
    onmousedown: (event) => { event.preventDefault(); pickPopup(index); } }, text)));
  list.hidden = false;
  owner.setAttribute("aria-expanded", "true");
  owner.setAttribute("aria-controls", "popup");
  placePopup();
  movePopup(active);
}

function placePopup() {
  const [list, at] = [$("popup"), popup.owner.getBoundingClientRect()];
  popup.top = at.top;
  const [below, above] = [innerHeight - at.bottom - 12, at.top - 46];
  const up = below < Math.min(list.scrollHeight, 200) && above > below;
  list.style.maxHeight = `${Math.max(80, Math.min(320, up ? above : below))}px`;
  list.style.minWidth = `${at.width}px`;
  list.style.left = `${Math.max(8, Math.min(at.left, innerWidth - list.offsetWidth - 8))}px`;
  list.style.top = up ? `${at.top - list.offsetHeight - 4}px` : `${at.bottom + 4}px`;
}

function movePopup(index) {
  popup.active = index;
  [...$("popup").children].forEach((entry, i) => entry.setAttribute("aria-selected", String(i === index)));
  if (index < 0) { popup.owner.removeAttribute("aria-activedescendant"); return; }
  popup.owner.setAttribute("aria-activedescendant", `popup-${index}`);
  $("popup").children[index].scrollIntoView({ block: "nearest" });
}

function closePopup() {
  if (!popup.owner) return;
  popup.owner.setAttribute("aria-expanded", "false");
  popup.owner.removeAttribute("aria-activedescendant");
  popup.owner.removeAttribute("aria-controls");
  popup.owner = null;
  $("popup").hidden = true;
}

function pickPopup(index) {
  const [pick, item] = [popup.pick, popup.items[index]];
  closePopup();
  pick(item[0]);
}

/** The keys every list understands. True: the key was used. */
function popupKey(event, owner) {
  if (popup.owner !== owner) return false;
  const last = popup.items.length - 1;
  const [down, up] = [(by) => Math.min(last, popup.active + by), (by) => Math.max(0, popup.active - by)];
  const to = { ArrowDown: down(1), ArrowUp: up(1), PageDown: down(8), PageUp: up(8),
    // In a text field these two move the cursor. Elsewhere they would scroll the page away.
    ...(owner.tagName === "INPUT" ? {} : { Home: 0, End: last }) }[event.key];
  if (to !== undefined) movePopup(to);
  else if (event.key === "Enter" && popup.active >= 0) pickPopup(popup.active);
  else if (event.key === "Escape") closePopup();
  else return false;
  event.preventDefault();
  return true;
}
// The list follows its field while that can be seen. Focusing a field can scroll it as well.
document.addEventListener("scroll", (event) => {
  if (!popup.owner || event.target === $("popup")) return;
  const at = popup.owner.getBoundingClientRect();
  if (at.top < 36 || at.bottom > innerHeight) closePopup();
  else if (at.top !== popup.top) placePopup();
}, true);
window.addEventListener("resize", closePopup);
window.addEventListener("blur", closePopup);

/** A choice from a fixed list. ``value`` and "change" work as for a select element. */
function choiceBox(pairs, current, onchange) {
  let value = current;
  let typed = "";
  let typedAt = 0;
  const at = () => pairs.findIndex(([key]) => key === value);
  const put = (next) => { if (next !== value) { node.value = next; node.dispatchEvent(new Event("change")); } };
  const show = () => openPopup(node, pairs, at(), put);
  const node = h("button", { type: "button", class: "choice", role: "combobox", "aria-haspopup": "listbox", "aria-expanded": "false",
    onclick: () => (popup.owner === node ? closePopup() : show()), onblur: closePopup, onchange: () => onchange(value),
    onkeydown: (event) => {
      if (popup.owner === node && event.key === " ") { event.preventDefault(); if (popup.active >= 0) pickPopup(popup.active); return; }
      if (popupKey(event, node)) return;
      if (event.key === "ArrowDown" || event.key === "ArrowUp") { event.preventDefault(); show(); return; }
      if (event.key.length !== 1 || event.key === " " || event.ctrlKey || event.metaKey || event.altKey) return;
      typed = (event.timeStamp - typedAt < 800 ? typed : "") + event.key.toLowerCase();
      typedAt = event.timeStamp;
      const found = pairs.findIndex(([, text]) => text.toLowerCase().startsWith(typed));
      if (found < 0) return;
      if (popup.owner !== node) show();
      movePopup(found);
    } });
  Object.defineProperty(node, "value", { get: () => value, set: (next) => { value = next; node.textContent = own(pairs[at()], 1) || ""; } });
  node.value = current;
  return node;
}

/** Offer ``values`` below a text field; anything else can still be typed. */
function offer(input, values) {
  const show = (all) => {
    const text = input.value.trim().toLowerCase();
    const found = values.filter((value) => all || value.toLowerCase().includes(text));
    if (found.length === 1 && found[0] === input.value) { closePopup(); return; }
    openPopup(input, found.map((value) => [value, value]), -1, (value) => {
      input.value = value;
      input.dispatchEvent(new Event("input", { bubbles: true }));
      closePopup();
    });
  };
  for (const [name, value] of Object.entries({ role: "combobox", "aria-autocomplete": "list", "aria-haspopup": "listbox", "aria-expanded": "false" })) input.setAttribute(name, value);
  input.addEventListener("input", () => { if (document.activeElement === input) show(false); });
  input.addEventListener("click", () => { if (popup.owner !== input) show(true); });
  input.addEventListener("blur", closePopup);
  input.addEventListener("keydown", (event) => {
    if (popupKey(event, input) || (event.key !== "ArrowDown" && event.key !== "ArrowUp")) return;
    event.preventDefault();
    show(true);
  });
}

const button = (label, onclick, props) => h("button", { type: "button", onclick, ...props }, label);

function say(text) {
  const status = $("status");
  status.textContent = text;
  status.hidden = false;
  clearTimeout(say.timer);
  say.timer = setTimeout(() => { status.hidden = true; }, 9000);
}

$("status").addEventListener("click", () => { $("status").hidden = true; });

/* The dialogs are not modal for the browser: that would lock the title bar as well. So the
   rest of the page is made inert here, and Escape is handled here. */
for (const id of ["dialog", "leave"]) {
  const dialog = $(id);
  const close = dialog.close.bind(dialog);
  dialog.showAbove = () => {
    if (dialog.open) return;
    dialog.before = document.activeElement;
    if (id === "leave") $("dialog").inert = true;
    $("app").inert = true;
    dialog.show();
  };
  dialog.close = () => {
    if (!dialog.open) return;
    closePopup();
    if (id === "leave") $("dialog").inert = false;
    $("app").inert = $(id === "leave" ? "dialog" : "leave").open;
    close();
    if (dialog.before && dialog.before.isConnected) dialog.before.focus();
  };
}
document.addEventListener("keydown", (event) => {
  if (event.key !== "Escape" || event.defaultPrevented) return;
  const dialog = [$("leave"), $("dialog")].find((entry) => entry.open);
  if (!dialog) return;
  event.preventDefault();
  if (dialog.dispatchEvent(new Event("cancel", { cancelable: true }))) dialog.close();
});

function openDialog(title, body, actions, narrow) {
  const dialog = $("dialog");
  const wasOpen = dialog.open;
  dialog.oncancel = null;
  dialog.className = narrow ? "narrow" : "";
  dialog.replaceChildren(h("h2", { id: "dialog-title" }, title), ...body.filter(Boolean), h("div", { class: "actions" }, actions));
  dialog.showAbove();
  if (wasOpen) (dialog.querySelector("[autofocus]") || dialog.querySelector("button")).focus();
}

/** A question with buttons; answers the chosen value, or null when closed with Escape. */
async function choose(title, text, options) {
  while (telling) await telling; // it must be read before its dialog is used again
  return question(title, text, options);
}

let telling = null; // the message of ``tell`` that is shown now
function question(title, text, options) {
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
  else {
    telling = question(title, text, [["OK", true, true]]).then(() => { telling = null; });
    return telling;
  }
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
  $("app").replaceChildren(h("div", { class: "workspace" },
    h("aside", { class: "rail brand" }, logo(112),
      h("p", { class: "brand-name" }, "handu-flow"),
      h("p", null, "Framework for Lakehouse Orchestration and Workflows"),
      h("p", { class: "soft small foot-note" }, `Developed by Harsh Handoo. Version ${info.version}, with the checks of handu-flow ${info.library_version}.`)),
    h("main", { class: "main-area welcome" },
    h("h1", null, "Which project do you want to work on?"),
    h("p", null, "Open the folder that holds config.ini and feed_configuration, or create a new project."),
    error && h("p", { class: "notice bad", role: "alert" }, error),
    h("div", { class: "actions" },
      button("Open a folder", () => pickProject("open_folder"), { class: "main" }),
      button("Create a project", () => pickProject("create_project")),
      project && button("Back", () => showProject())),
    recent,
    h("p", { class: "soft small" }, "This app only edits configuration files. It runs no loads and uses no network."))));
}

/** The app's own folder dialog. Answers the folder (and the file name, when one is asked for) or null. */
function pickFolder({ title, help, action, name, usable }) {
  return new Promise((resolve) => {
    let here = null;
    const path = h("input", { type: "text", id: "folder-path", spellcheck: "false", autocomplete: "off" });
    const places = h("div", { class: "actions places", role: "group", "aria-label": "Places" });
    const list = h("ul", { class: "folders", "aria-label": "Folders" });
    const failure = h("p", { class: "notice bad", role: "alert", hidden: true });
    const file = name && h("input", { type: "text", id: "folder-file", spellcheck: "false", autocomplete: "off", value: name });
    const fresh = h("input", { type: "text", id: "folder-new", spellcheck: "false", autocomplete: "off" });
    const freshRow = h("div", { class: "field", hidden: true }, h("label", { for: "folder-new" }, "Name of the new folder"),
      h("div", { class: "row" }, fresh, button("Create folder", () => go("make_folder", { parent: here.path, name: fresh.value }))));
    const enter = (node, work) => node.addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); work(); } });
    const fail = (error) => { failure.textContent = error.message; failure.hidden = false; };
    const go = async (command, args) => {
      const inside = list.contains(document.activeElement);
      try { here = await ask(command, args); } catch (error) { fail(error); return false; }
      failure.hidden = true;
      freshRow.hidden = true;
      fresh.value = "";
      // The first answer must not replace what was typed while it was on its way.
      if (command !== "browse" || args.path || !path.value) path.value = here.path;
      up.disabled = here.parent === null;
      done.disabled = false;
      places.replaceChildren(...here.places.map((place) => button(place.name, () => go("browse", { path: place.path }))));
      list.replaceChildren(...here.folders.map((entry) => h("li", null, button(entry.name, (event) => {
        // After the first click of a double click, another folder lies under the pointer.
        if (event.detail < 2) go("browse", { path: entry.path });
      }))),
        ...(here.folders.length ? [] : [h("li", { class: "soft" }, "No folders in here.")]),
        ...(here.more ? [h("li", { class: "soft" }, `${here.more} more are not shown. Type the path above.`)] : []));
      list.scrollTop = 0;
      state.textContent = usable ? usable(here) : "";
      if (inside) (list.querySelector("button") || path).focus();
      return true;
    };
    const finish = async () => {
      // What was typed counts, also when Enter was not pressed after it.
      if (path.value.trim() !== here?.path && !(await go("browse", { path: path.value }))) return;
      $("dialog").close();
      resolve({ path: here.path, name: file && file.value });
    };
    const up = button("Up", () => go("browse", { path: here.parent }), { disabled: true, "aria-label": "Go to the folder above" });
    const done = button(action, finish, { class: "main", disabled: true });
    const state = h("p", { class: "soft small", role: "status" });
    enter(path, () => go("browse", { path: path.value }));
    enter(fresh, () => go("make_folder", { parent: here.path, name: fresh.value }));
    if (file) enter(file, finish);
    openDialog(title, [
      h("p", { class: "soft" }, help), places,
      h("div", { class: "field wide" }, h("label", { for: "folder-path" }, "Folder"), h("div", { class: "row" }, path, up)),
      list, state, freshRow,
      file && h("div", { class: "field wide" }, h("label", { for: "folder-file" }, "File name"), file),
      failure,
    ], [done, button("New folder", () => { freshRow.hidden = false; fresh.focus(); }), button("Cancel", () => { $("dialog").close(); resolve(null); })]);
    $("dialog").oncancel = () => resolve(null);
    path.focus();
    go("browse", {});
  });
}

async function pickProject(command) {
  const open = command === "open_folder";
  const chosen = await pickFolder({
    title: open ? "Open a folder" : "Create a project",
    help: open ? "Choose the folder that holds config.ini and feed_configuration." : "Choose an empty folder for the project, or make a new one.",
    action: open ? "Open this folder" : "Create it here",
    usable: (here) => (here.project ? "This folder holds a handu-flow project." : open ? "This folder holds no config.ini." : ""),
  });
  if (chosen) await openProject(command, { path: chosen.path });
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

async function exportZip() {
  const unsaved = dirty && doc.file;
  if (unsaved && !(await choose("Export without your last changes?", `The zip holds the files as they are saved. The changes to ${unsaved} are not saved yet.`,
    [["Keep editing", false, true], ["Export", true]]))) return;
  const chosen = await pickFolder({ title: "Export the configuration", help: "Choose where to save the zip.", action: "Save here", name: `${project.name}.zip` });
  if (!chosen) return;
  const where = { folder: chosen.path, name: chosen.name };
  let done;
  try { done = await ask("export", where); } catch (error) {
    if (error.code !== "exists") { await message("Not exported", error.message); return; }
    if (!(await choose("Replace the file?", error.message, [["Keep it", false, true], ["Replace", true]]))) return;
    done = await attempt(() => ask("export", { ...where, replace: true }));
  }
  if (!done) return;
  const count = `${done.files} file${done.files === 1 ? "" : "s"}`;
  const skipped = done.skipped.length ? ` Not included, because these links lead out of the folder or cannot be followed here: ${done.skipped.join(", ")}.` : "";
  await tell("Configuration exported", `${count} saved to ${done.path}. Logs, load reports and hidden files are left out.${skipped}`);
}

/** How an AI application on this computer can work on the open project. */
async function showConnection() {
  const how = await attempt(() => ask("connection"));
  if (!how) return;
  const copyable = (id, label, text, help) => {
    const area = h("textarea", { class: "copy mono", id, readonly: true, spellcheck: "false", rows: String(Math.min(12, text.split("\n").length + 1)), "aria-describedby": `${id}-help` });
    area.value = text;
    return h("div", { class: "field" }, h("label", { for: id }, label), h("p", { class: "help", id: `${id}-help` }, help), area,
      h("div", { "aria-live": "polite" }, button("Copy", (event) => {
        area.focus();
        area.select();
        event.target.textContent = document.execCommand("copy") ? "Copied" : "Selected: copy it with the keyboard";
      })));
  };
  openDialog("Connect an AI application", [
    h("p", null, "Claude Code, Claude Desktop and other applications that support MCP can read, check and change this project for you. They start this app in the background; the window can be closed."),
    how.note && h("p", { class: "notice bad" }, how.note),
    copyable("connect-command", "Claude Code", how.command, `Run this in ${how.shell}, in the folder you work in.`),
    copyable("connect-json", "Claude Desktop and others", how.json, "Add this to the application's MCP settings. In Claude Desktop: Settings, Developer, Edit Config. Then restart it."),
    h("p", { class: "soft small" }, `It can reach config.ini and the feed files of ${project.folder} and nothing else. Every change is checked by handu-flow's validation first, and the previous version of the file is kept. Your AI application decides whether it asks you before saving. What it reads goes to that application.`),
  ], [button("Close", () => $("dialog").close(), { class: "main" })]);
}

const report = () => (doc ? doc.report : project.report);

function showProject() {
  $("tip").hidden = true; // what it belongs to is drawn again
  const old = $("side");
  const [scrolled, inside] = [old ? old.scrollTop : 0, Boolean(old) && old.contains(document.activeElement)];
  const main = h("main", { class: "main-area", id: "main" });
  $("app").replaceChildren(h("div", { class: "workspace" },
    h("div", { class: "rail" },
      h("header", { class: "where" }, h("h1", { class: "hide" }, "handu-flow configurator"),
        h("p", { class: "project-name" }, project.name), h("p", { class: "soft small path", "data-tip": project.folder }, project.folder)),
      h("nav", { class: "side", id: "side", "aria-label": "Files" }),
      h("div", { class: "tasks", role: "group", "aria-label": "Project" },
        button("Export zip", exportZip),
        button("Connect AI", showConnection),
        button("Check again", refresh),
        button("Other folder", async () => {
          const fresh = (await mayLeave()) && (await replaceFile(() => ask("start")));
          if (!fresh) return;
          doc = null;
          setDirty(false);
          info.recent = fresh.recent;
          showWelcome();
        }))), main));
  drawSide();
  $("side").scrollTop = scrolled;
  if (inside) $("side").querySelector("[aria-current]")?.focus();
  if (doc) drawEditor(); else drawOverview();
}

function drawSide() {
  const counts = new Map();
  for (const problem of report().problems) counts.set(problem.file, (counts.get(problem.file) || 0) + 1);
  const entry = (file, name, sub) => h("li", null, button(
    [h("span", { class: "name" }, name, sub && h("span", { class: "soft small" }, sub)),
      counts.has(file) && h("span", { class: "count" }, String(counts.get(file)), h("span", { class: "hide" }, " problems"))],
    () => openFile(file), { "data-file": file, "aria-current": doc && doc.file === file ? "true" : null }));
  const folders = new Map();
  for (const feed of project.feeds) {
    const folder = feed.file.split("/").slice(1, -1).join("/") || "feed_configuration";
    if (!folders.has(folder)) folders.set(folder, []);
    folders.get(folder).push(feed);
  }
  if (doc && doc.new) folders.set("Not saved yet", [{ file: doc.file, identifier: null, load_type: null }]);
  const buttons = () => [...$("side").querySelectorAll("button")];
  const held = buttons().indexOf(document.activeElement);
  const heldFile = held >= 0 && document.activeElement.dataset.file;
  $("side").replaceChildren(
    h("ul", null, entry("config.ini", "Project settings", "config.ini")),
    ...[...folders].flatMap(([folder, feeds]) => [h("h3", null, folder),
      h("ul", null, feeds.map((feed) => entry(feed.file, feed.identifier || feed.file.split("/").pop(), feed.load_type || (feed.identifier ? null : "feed"))))]),
    button("New feed", askNewFeed, { class: "new" }));
  if (held >= 0) (buttons().find((entry) => entry.dataset.file === heldFile) || buttons()[held])?.focus();
}

/** A long table name breaks after a dot or an underscore, not inside a word. */
const breakable = (text) => text.split(/(?<=[._])/).flatMap((part, index) => (index ? [h("wbr"), part] : [part]));

/** The feed as handu-flow runs it: from the source table, through the load, to the target. */
function flowLine(source, type, target, go) {
  const end = (text, missing, id) => {
    const content = [h("i", { class: "joint", "aria-hidden": "true" }), h("span", null, text ? breakable(text) : missing)];
    const kind = `end${text ? "" : " missing"}`;
    return go ? h("button", { type: "button", class: kind, onclick: () => go(id), "data-tip": `Go to ${id === "source" ? "Source" : "Target"}` }, content) : h("span", { class: kind }, content);
  };
  const load = h("span", { class: "load" }, type || "no load type");
  return h("span", { class: "flow" }, end(source, "no source table", "source"),
    h("span", { class: `pipe${type ? "" : " missing"}` }, go ? h("button", { type: "button", onclick: () => go("load"), "data-tip": "Go to Load type" }, load) : load),
    end(target, "no target table", "target"));
}

const tableName = (side) => {
  const namespace = read([side, "namespace"]);
  return [read([side, "catalog"]), ...(Array.isArray(namespace) ? namespace : [namespace]), read([side, "name"])].map(shown).filter(Boolean).join(".");
};

/** Drawn again on every change, but only when it says something new: it may hold the focus. */
function drawFlow() {
  const place = $("flow");
  if (!place) return;
  const parts = isMap(doc.model) ? [tableName("source"), shown(read(["load_details", "type"])), tableName("target")] : null;
  if (place.dataset.shown === JSON.stringify(parts)) return;
  place.dataset.shown = JSON.stringify(parts);
  place.replaceChildren(...(parts ? [flowLine(...parts, view === "form" ? (id) => goTo(steps().findIndex((entry) => entry.id === id)) : null)] : []));
}

function drawOverview() {
  const feeds = project.feeds.length;
  $("main").replaceChildren(h("div", { class: "editor" },
    h("div", null, h("h2", null, `${feeds} feed${feeds === 1 ? "" : "s"}`), h("p", { class: "soft" }, feeds ? "What each one reads, how it loads, and what it writes. Choose one to edit it." : "Add the first one with New feed.")),
    h("ul", { class: "lanes" }, project.feeds.map((feed) => h("li", null, h("button", { type: "button", class: "lane", onclick: () => openFile(feed.file) },
      h("b", null, feed.identifier || feed.file.split("/").pop()), flowLine(feed.source, feed.load_type, feed.target))))),
    h("div", { class: "card", id: "problems" })));
  drawProblems();
}

async function askNewFeed() {
  if (!(await mayLeave())) return;
  const folders = [...new Set(project.feeds.map((feed) => feed.file.split("/").slice(1, -1).join("/")).filter(Boolean))];
  const folder = h("input", { type: "text", id: "new-folder", value: folders[0] || "", spellcheck: "false", autocomplete: "off" });
  offer(folder, folders);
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
    h("div", { class: "field" }, h("label", { for: "new-folder" }, "Folder in feed_configuration"), folder),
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
  $("tip").hidden = true;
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
      h("div", null, h("p", { class: "file-name" }, doc.file === "config.ini" ? "Project settings" : doc.file.split("/").pop()), h("p", { class: "soft small" }, doc.new ? `${doc.file}, not saved yet` : doc.file)),
      button("", () => { $("problems").scrollIntoView(); $("problems").focus(); }, { class: "link state", id: "state" }),
      h("div", { class: "views", role: "group", "aria-label": "View" }, tab("form", "Form"), tab("text", "Text")),
      button("Review and save", review, { class: "main", "data-tip": "Ctrl+S" })),
    h("div", { id: "banner", "aria-live": "polite" }),
    doc.file === "config.ini" ? null : h("div", { id: "flow" }),
    view === "form" ? h("ol", { class: "steps", id: "steps", "aria-label": "Steps" }) : null,
    h("section", { class: "card", id: "body", "aria-label": view === "form" ? "Form" : "Text" }),
    h("section", { class: "card", id: "problems", tabindex: "-1", "aria-label": "Problems" })));
  if (view === "form") drawStep(); else drawText();
  drawFlow();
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

/** Draw the step again after a change of its fields, and stay at the same control. */
function redrawStep() {
  const controls = () => [...$("body").querySelectorAll("button, input, textarea")];
  const [at, scrolled] = [controls().indexOf(document.activeElement), $("main").scrollTop];
  drawStep();
  if (at >= 0) controls()[at]?.focus();
  $("main").scrollTop = scrolled;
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

function box(value, label, oninput, { values, ...more } = {}) {
  const input = h("input", { type: "text", value: shown(value), "aria-label": label, spellcheck: "false", autocomplete: "off",
    oninput: (event) => oninput(event.target.value), ...more });
  if (values && values.length) offer(input, values);
  return input;
}

function picker(value, options, onchange, empty, same) {
  const current = shown(value);
  const pairs = options.map((option) => (Array.isArray(option) ? option : [option, option]));
  if (empty || !current) pairs.unshift(["", empty || "Choose…"]);
  const meaning = own(same, current.trim().toLowerCase());
  if (current && !pairs.some(([key]) => key === current)) pairs.push([current, meaning ? `${meaning} (written as ${current})` : `${current} (not known)`]);
  return choiceBox(pairs, current, onchange);
}

const FIELDS = {
  text(spec) {
    const control = box(read(spec.path), null, (text) =>
      write(spec.path, text === "" && !spec.required && !spec.keep_empty ? undefined : text), { values: spec.suggestions });
    return labelled(spec, control);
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
    const values = spec.suggest === "feeds" ? project.feeds.map((feed) => feed.identifier).filter((id) => id && id !== read(["feed_meta", "unique_identifier"])) : null;
    const put = (next) => write(spec.path, next.length ? next : undefined);
    return framed(spec,
      items.map((item, index) => h("div", { class: "row" },
        box(item, `${spec.item} ${index + 1}`, (text) => { items[index] = text; put(items.slice()); }, { "data-at": JSON.stringify(spec.path), values }),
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
    const types = [...info.options.schema_types, "decimal(18,2)"];
    const add = () => write(at, [...fields, { name: "", type: "string", nullable: true, metadata: {} }]);
    return h("div", { class: "field wide" },
      toggle(spec, isMap(value), (checked) => {
        if (checked) { write([...spec.path, "type"], "struct"); add(); } else write(spec.path, undefined);
        drawStep();
        focusToggle(spec);
      }),
      isMap(value) && h("div", { class: "nested" },
        h("table", { class: "schema" },
          h("thead", null, h("tr", null, ["Column", "Type", "May be NULL", ""].map((text) => h("th", { scope: "col" }, text)))),
          h("tbody", null, fields.map((entry, index) => h("tr", null,
            h("td", null, box(own(entry, "name"), `Name of column ${index + 1}`, (text) => write([...at, index, "name"], text), { "data-at": JSON.stringify(at) })),
            h("td", null, box(own(entry, "type"), `Type of column ${index + 1}`, (text) => write([...at, index, "type"], text), { values: types })),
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
      redrawStep();
    })),
    h("div", { class: "actions" },
      button("Add check", () => { write([...at, "checks"], [...checks, { name: "null_check" }]); redrawStep(); }),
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
      redrawStep();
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
        redrawStep();
      })),
      typed([...at, "threshold"], "Tolerated share of failing rows", "0.1 means 10%. Empty: one failing row fails the check.", "optional")),
    parts, h("div", null, button("Remove check", remove, { "aria-label": `Remove check ${index + 1}` })));
}

// ---- Checking and saving

function changed() {
  edited += 1;
  drawFlow();
  setDirty(true);
  clearTimeout(timer);
  timer = setTimeout(check, 450);
}

/** Which file a command is for, and its content. */
const edits = () => ({ file: doc.file, id: doc.id, ...(view === "form" ? { text: doc.source, model: doc.model } : { text: doc.text }) });

/* A button that is replaced while the mouse is down on it never gets its click. So what an
   answer changes is drawn after the button of the mouse is up. */
let pressed = false;
const letGo = [];
function released() {
  return pressed ? new Promise((resolve) => letGo.push(resolve)) : Promise.resolve();
}
function endPress() {
  pressed = false;
  // After the click, which comes behind this event.
  setTimeout(() => { for (const go of letGo.splice(0)) go(); });
}
addEventListener("pointerdown", () => { pressed = true; }, true);
for (const name of ["pointerup", "pointercancel"]) addEventListener(name, endPress, true);
addEventListener("blur", endPress); // of the window: that of a field does not come here
addEventListener("pointermove", (event) => { if (pressed && !event.buttons) endPress(); }, true);

/** Validate what is on the page. True when the answer covers the last edit. ``feeds``: list
    the project's files again too, for another program may have added some. */
async function check(feeds) {
  clearTimeout(timer);
  if (!doc || busy) return false;
  const [mine, edit, target, fromText, shownProject] = [++checking, edited, doc, view === "text", project];
  let state = null;
  let error = null;
  try { state = await ask("check", { ...edits(), feeds: feeds === true }); } catch (failure) { error = failure.message; }
  await released();
  if (state?.feeds && project === shownProject) project.feeds = state.feeds;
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
  drawFlow();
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
  if ($("dialog").open || $("leave").open) { say("Another dialog was opened meanwhile. Choose Review and save again."); return; }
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
  const shownHere = () => $("dialog").open && save.isConnected; // and not another dialog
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
      if (shownHere()) $("dialog").close();
      const old = view === "text" && $("text");
      const typing = old && [old.selectionStart, old.selectionEnd, old.scrollTop, old.scrollLeft, $("main").scrollTop];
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
      if (view === "form") $("step-title").focus();
      else {
        const area = $("text");
        area.focus();
        if (typing) {
          area.setSelectionRange(typing[0], typing[1]);
          [area.scrollTop, area.scrollLeft, $("main").scrollTop] = typing.slice(2);
        }
      }
      await note();
      say(saved.backup ? `Saved ${file.file}. The previous version is kept as a backup.` : `Saved ${file.file}.`);
    } catch (error) {
      if (mine !== loading) { tell(`${file.file} was not saved`, error.message); return; }
      setBusy(false);
      if (!shownHere()) { await tell(`${file.file} was not saved`, error.message); check(); return; }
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
    if (doc && !$("dialog").open && !$("leave").open) review();
  }
});
// A dropped file must not open in place of the page. Python refuses that as well (window.py).
for (const name of ["dragover", "drop"]) window.addEventListener(name, (event) => event.preventDefault());
/** Back in the window: another program, such as an AI application, may have changed files. */
window.addEventListener("focus", async () => {
  if (!project || busy || $("dialog").open || $("leave").open || !$("main")) return;
  if (doc) { check(true); return; }
  const [shownProject, request] = [project, loading];
  let fresh = null;
  try { fresh = await ask("refresh"); } catch { return; } // "Check again" shows the reason
  await released();
  if (doc || busy || request !== loading || project !== shownProject || $("dialog").open || !$("main")) return;
  project = fresh;
  drawSide();
  drawOverview();
});

// ---- The window: its frame is part of this page

const frame = (command, args) => send(command, args).catch((error) => say(error.message));

async function toggleMaximized() {
  const now = await frame("window_maximize");
  if (now) showMaximized(now.maximized);
}

function showMaximized(value) {
  document.body.classList.toggle("maximized", value);
  $("window-maximize").setAttribute("aria-label", value ? "Restore" : "Maximize");
}

/** The user wants to close the window, by the button here or by the system. */
function askClose() {
  frame("window_asked");
  if (!dirty) { frame("window_close"); return; }
  const dialog = $("leave");
  dialog.replaceChildren(h("h2", { id: "leave-title" }, "Close without saving?"),
    h("p", { id: "leave-text" }, `The changes to ${doc ? doc.file : "the file"} are not saved.`),
    h("div", { class: "actions" }, button("Keep editing", () => dialog.close(), { class: "main", autofocus: true }),
      button("Close without saving", () => frame("window_close"))));
  dialog.showAbove();
}

$("window-close").addEventListener("click", askClose);
$("window-minimize").addEventListener("click", () => frame("window_minimize"));
$("window-maximize").addEventListener("click", toggleMaximized);
$("titlebar").addEventListener("dblclick", (event) => { if (!event.target.closest("button")) toggleMaximized(); });
$("titlebar").addEventListener("pointerdown", (event) => {
  if (event.button !== 0 || event.target.closest("button")) return;
  // Only a real movement starts moving: otherwise a double click would never arrive.
  const [x, y] = [event.screenX, event.screenY];
  const stop = () => { removeEventListener("pointermove", move); removeEventListener("pointerup", stop); };
  const move = (now) => {
    if (!(now.buttons & 1)) { stop(); return; }
    if (Math.hypot(now.screenX - x, now.screenY - y) < 4) return;
    stop();
    endPress(); // from here on the system has the mouse
    frame("window_move");
  };
  addEventListener("pointermove", move);
  addEventListener("pointerup", stop);
});
for (const edge of ["n", "s", "e", "w", "ne", "nw", "se", "sw"]) {
  $("edges").append(h("div", { class: `edge ${edge}`, onpointerdown: (event) => {
    if (event.button !== 0) return;
    event.preventDefault();
    endPress(); // from here on the system has the mouse
    frame("window_resize", { edge });
  } }));
}
// The desktop can maximize and restore the window too, without telling the page.
addEventListener("resize", () => {
  clearTimeout(showMaximized.timer);
  showMaximized.timer = setTimeout(async () => {
    if (!info) return;
    try { showMaximized((await send("window_state")).maximized); } catch { /* the next change asks again */ }
  }, 150);
});
// The browser's own menu would be the system's.
document.addEventListener("contextmenu", (event) => event.preventDefault());

for (const [show, hide] of [["mouseover", "mouseout"], ["focusin", "focusout"]]) {
  document.addEventListener(show, (event) => {
    const owner = event.target.closest?.("[data-tip]");
    if (!owner) return;
    const at = owner.getBoundingClientRect();
    const tip = $("tip");
    tip.textContent = owner.dataset.tip;
    tip.hidden = false;
    tip.style.left = `${Math.max(8, Math.min(at.left, innerWidth - tip.offsetWidth - 8))}px`;
    tip.style.top = `${at.bottom + 6}px`;
  });
  document.addEventListener(hide, () => { $("tip").hidden = true; });
}
document.addEventListener("pointerdown", () => { $("tip").hidden = true; });

const SPLASH_MS = 1400; // long enough to be seen and not to flash
async function endSplash() {
  const splash = $("splash");
  if (!splash) return;
  await new Promise((resolve) => setTimeout(resolve, Math.max(0, SPLASH_MS - performance.now())));
  splash.classList.add("gone");
  setTimeout(() => splash.remove(), 520);
}

async function begin() {
  if (info) return;
  document.body.classList.toggle("mac", window.pywebview.platform === "cocoa");
  try {
    info = await ask("start");
  } catch (error) {
    $("app").replaceChildren(h("p", { class: "loading", role: "alert" }, error.message));
    endSplash();
    return;
  }
  project = info.project;
  if (project) showProject(); else showWelcome(info.error);
  endSplash();
}
if (window.pywebview && window.pywebview.api && window.pywebview.api.call) begin();
else window.addEventListener("pywebviewready", begin);
