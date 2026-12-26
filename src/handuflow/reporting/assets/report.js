"use strict";
(() => {
const report = JSON.parse(document.getElementById("data").textContent);
const { run, totals, stages, feeds, settings, system, validation } = report;
const byId = new Map(feeds.map((feed) => [feed.id, feed]));
const byKey = new Map(feeds.map((feed) => [feed.key, feed]));

/* ---- small helpers: text is only ever set as text, never as markup ---- */
const SVG = "http://www.w3.org/2000/svg";
function make(node, props, children) {
  for (const [name, value] of Object.entries(props || {})) {
    if (value === null || value === undefined || value === false) continue;
    if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else node.setAttribute(name, value === true ? "" : String(value));
  }
  node.append(...children.flat(3).filter((c) => c !== null && c !== undefined && c !== false));
  return node;
}
const h = (tag, props, ...children) => make(document.createElement(tag), props, children);
const s = (tag, props, ...children) => make(document.createElementNS(SVG, tag), props, children);
const ICONS = {
  ok: "M4 12.5 9.5 18 20 6.5", bad: "M6 6 18 18M18 6 6 18", same: "M5 9h14M5 15h14", idle: "M6 12h12",
  FULL_LOAD: "M4 5h16v14H4zM4 10h16M10 10v9", APPEND_LOAD: "M4 5h16M4 10h16M12 14v7M8.5 17.5h7",
  INCREMENTAL_CDC: "M4 8h13l-3.5-3.5M20 16H7l3.5 3.5", SCD_TYPE_2: "M12 7v5l3.5 2M4.5 8A8.5 8.5 0 1 1 3.5 13M4 3.5V8h4.5",
  close: "M6 6 18 18M18 6 6 18",
};
const icon = (name) => s("svg", { class: "icon", viewBox: "0 0 24 24", "aria-hidden": "true" }, s("path", { d: ICONS[name] || ICONS.FULL_LOAD }));
const STATE_ICON = { loaded: "ok", passed: "ok", tested: "ok", completed: "ok", failed: "bad", error: "bad", outside: "bad", unchanged: "same", accepted: "same", not_run: "idle", unknown: "idle" };
const state = (status, text) => h("span", { class: "state", "data-status": status }, icon(STATE_ICON[status]), text);
const count = (value) => (value === null || value === undefined ? "–" : Number(value).toLocaleString("en-US"));
const short = (value) => value < 1e6 ? count(value) : new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 2 }).format(value);
const plural = (n, word) => `${count(n)} ${word}${n === 1 ? "" : "s"}`;
function lasted(seconds) {
  if (seconds === null || seconds === undefined) return "–";
  if (seconds < 1) return `${Math.round(seconds * 1000)} ms`;
  if (seconds < 60) return `${seconds.toFixed(1)} s`;
  const whole = Math.round(seconds), hours = Math.floor(whole / 3600), minutes = Math.floor((whole % 3600) / 60);
  return hours ? `${hours} h ${minutes} min` : `${minutes} min${whole % 60 ? ` ${whole % 60} s` : ""}`;
}
/* Shown as the run recorded it, with its own UTC offset, not in the reader's time zone. */
function moment(iso) {
  const parts = /^(\S+)T(\d\d:\d\d:\d\d)[.\d]*(.*)$/.exec(iso || "");
  return parts ? `${parts[1]} ${parts[2]} (UTC${parts[3] === "+00:00" || parts[3] === "Z" ? "" : parts[3]})` : "–";
}
const LOAD_TYPES = { FULL_LOAD: "Full load", APPEND_LOAD: "Append load", INCREMENTAL_CDC: "Incremental CDC", SCD_TYPE_2: "SCD type 2" };
const typeName = (feed) => LOAD_TYPES[feed.load_type] || feed.load_type || "No load type";
const MODES = {
  INITIAL: "First load: the target was created", INCREMENTAL: "Changes since the last load", RELOAD: "The source changed: loaded in full again",
  SNAPSHOT_COMPARISON: "Changes worked out by comparing two versions of the source", UNCHANGED: "Nothing new: the target was not written",
};
/* What a count means depends on the load type (docs/load-types.md, "Load results"). */
function rowFigures(feed) {
  const load = feed.load;
  if (!load || !load.success) return [];
  if (feed.load_type === "FULL_LOAD") return [["Rows written", load.rows_written]];
  if (feed.load_type === "APPEND_LOAD") return [["Rows appended", load.rows_inserted]];
  if (feed.load_type === "SCD_TYPE_2") return [["New versions", load.rows_inserted], ["Replaced", load.rows_updated], ["Ended", load.rows_deleted]];
  return [["Inserted", load.rows_inserted], ["Updated", load.rows_updated], ["Deleted", load.rows_deleted]];
}
function checkSummary(feed, runType) {
  const checks = feed.checks.filter((check) => check.run_type === runType);
  const passed = checks.filter((check) => check.status === "passed").length;
  return { total: checks.length, passed, bad: checks.some((c) => c.status === "failed" || c.status === "error") };
}
const checkText = (sum) => sum.total ? `${sum.passed}/${sum.total} passed` : "none";

const tip = document.getElementById("tip");
function hint(node, text) {
  const show = (x, y) => {
    tip.textContent = typeof text === "function" ? text() : text;
    if (!tip.textContent) return;
    tip.hidden = false;
    const box = tip.getBoundingClientRect();
    tip.style.left = `${Math.max(6, Math.min(x + 14, innerWidth - box.width - 6))}px`;
    tip.style.top = `${y + 18 + box.height > innerHeight ? y - box.height - 10 : y + 18}px`;
  };
  node.addEventListener("pointermove", (event) => show(event.clientX, event.clientY));
  node.addEventListener("focus", () => { if (node.matches(":focus-visible")) { const r = node.getBoundingClientRect(); show(r.left, r.top); } });
  for (const name of ["pointerleave", "blur", "pointerdown"]) node.addEventListener(name, () => { tip.hidden = true; });
  return node;
}

/* ---- header ---- */
function headline() {
  if (run.status === "succeeded") {
    if (!totals.feeds_loaded) return `${plural(totals.feeds, "feed")} checked, nothing new to load`;
    const rest = totals.feeds_unchanged ? `, ${count(totals.feeds_unchanged)} had nothing new` : "";
    return `${plural(totals.feeds_loaded, "feed")} loaded${rest}`;
  }
  if (run.status === "interrupted") return "The run was interrupted";
  const stage = stages.find((item) => item.status === "failed");
  return `The run stopped at: ${stage ? stage.title.toLowerCase() : run.stage}`;
}
document.getElementById("headline").append(
  h("h1", null, headline()),
  h("p", null, `${run.system_name}, ${run.environment}. Started ${moment(run.started_at)}, run ${run.id}`),
  run.restore_point_id ? h("p", null, `Restore point ${run.restore_point_id}`) : "");
const checksRun = totals.checks_passed + totals.checks_failed + totals.checks_error;
document.getElementById("figures").append(...[
  ["Feeds", count(totals.feeds)], ["Rows written", short(totals.rows_written)], ["Rows deleted", short(totals.rows_deleted)],
  ["Checks passed", `${count(totals.checks_passed)}/${count(checksRun + totals.checks_not_run)}`], ["Duration", lasted(run.duration_seconds)],
].map(([label, value]) => h("div", null, h("dt", null, label), h("dd", null, value))));
document.getElementById("rail").append(...stages.map((stage) =>
  h("li", { "data-status": stage.status }, h("div", { class: "joint" }, stage.status === "not_run" ? null : icon(STATE_ICON[stage.status])),
    `${stage.title} `, h("span", null, stage.status === "not_run" ? "not reached" : `${stage.status === "failed" ? "stopped after " : ""}${lasted(stage.duration_seconds)}`))));

function problem() {
  if (run.status === "succeeded") return null;
  const rules = validation.filter((rule) => !rule.passed);
  const failed = feeds.filter((feed) => feed.status === "failed");
  return h("div", { class: "problem", role: "note" },
    h("b", null, "Why the run stopped"), h("pre", null, run.reason || "No reason was recorded."),
    rules.map((rule) => h("pre", null, rule.message)),
    failed.length ? h("p", null, "Affected: ", failed.slice(0, 20).map((feed) => h("button", { class: "link", type: "button", onclick: () => openFeed(feed) }, feed.id)), failed.length > 20 ? ` and ${failed.length - 20} more` : null) : null,
    totals.feeds_not_run && totals.feeds_loaded + totals.feeds_unchanged ? h("p", null, "Feeds that had already loaded stay loaded. Fix the cause and run again; feeds that are up to date are not loaded twice.") : null);
}

/* ---- diagram: a grid, so that lines can run between blocks and never across one ---- */
const W = 300, H = 196, GX = 104, GY = 46, HEAD = 54, EDGE = 60;
const PX = W + GX, PY = H + GY;
function layout() {
  const waves = [];
  for (const feed of feeds) (waves[feed.wave] ||= []).push(feed);
  const largest = Math.max(1, ...waves.map((wave) => wave.length));
  /* Many parallel feeds take several columns; a long series continues in the next band. */
  let best = null;
  for (let rows = Math.min(largest, 6); rows <= largest; rows += rows < 20 ? 1 : 5) {
    const widths = waves.map((wave) => Math.ceil(wave.length / rows));
    const total = widths.reduce((a, b) => a + b, 0);
    for (const limit of total <= 10 ? [total] : [8, 10, 12, 16, 20, 26, 34, 45, 60, 80, total]) {
      if (limit > total || Math.max(...widths) > limit) continue;
      const bands = [[]];
      let used = 0;
      waves.forEach((wave, index) => {
        if (used && used + widths[index] > limit) { bands.push([]); used = 0; }
        bands.at(-1).push(index); used += widths[index];
      });
      const height = bands.reduce((sum, band) => sum + Math.min(rows, Math.max(...band.map((i) => waves[i].length))) * PY + HEAD + GY, 0);
      const width = Math.max(...bands.map((band) => band.reduce((sum, i) => sum + widths[i], 0))) * PX;
      const score = Math.max(width / 1.9, height);
      if (!best || score < best.score - 1) best = { score, rows, bands, widths };
    }
  }
  const place = new Map(), heads = [];
  let top = EDGE;
  for (const band of best ? best.bands : []) {
    const depth = Math.min(best.rows, Math.max(...band.map((i) => waves[i].length)));
    let column = 0;
    for (const index of band) {
      const wave = waves[index], columns = best.widths[index];
      const wish = (feed) => {
        const parents = feed.depends_on.map((id) => byId.get(id)).filter((p) => p && place.has(p.key)).map((p) => place.get(p.key).row);
        return parents.length ? parents.reduce((a, b) => a + b, 0) / parents.length : wave.indexOf(feed) % depth;
      };
      const wishes = new Map(wave.map((feed) => [feed, wish(feed)]));
      const sorted = [...wave].sort((a, b) => wishes.get(a) - wishes.get(b) || (a.id < b.id ? -1 : 1));
      if (columns === 1) {
        /* Each feed goes to the free row nearest its parents, in order. */
        let row = 0;
        sorted.forEach((feed, i) => {
          row = Math.min(Math.max(row, Math.round(wishes.get(feed))), depth - (sorted.length - i));
          place.set(feed.key, { column, row, top }); row += 1;
        });
      } else sorted.forEach((feed, i) => place.set(feed.key, { column: column + (i % columns), row: Math.floor(i / columns), top }));
      heads.push({ index, count: wave.length, x: EDGE + column * PX, y: top });
      column += columns;
    }
    top += HEAD + depth * PY + GY;
  }
  for (const spot of place.values()) { spot.x = EDGE + spot.column * PX; spot.y = spot.top + HEAD + spot.row * PY; }
  const spots = [...place.values()];
  return { place, heads, width: Math.max(W, ...spots.map((p) => p.x + W)) + EDGE, height: Math.max(H, ...spots.map((p) => p.y + H)) + EDGE };
}
function rounded(points) {
  const list = points.filter((p, i) => !i || Math.abs(p[0] - points[i - 1][0]) + Math.abs(p[1] - points[i - 1][1]) > .5);
  let path = `M${list[0][0]} ${list[0][1]}`;
  for (let i = 1; i < list.length - 1; i++) {
    const [a, b, c] = [list[i - 1], list[i], list[i + 1]];
    const before = Math.hypot(b[0] - a[0], b[1] - a[1]), after = Math.hypot(c[0] - b[0], c[1] - b[1]);
    const r = Math.min(13, before / 2, after / 2);
    path += `L${b[0] - (b[0] - a[0]) / before * r} ${b[1] - (b[1] - a[1]) / before * r}Q${b[0]} ${b[1]} ${b[0] + (c[0] - b[0]) / after * r} ${b[1] + (c[1] - b[1]) / after * r}`;
  }
  return `${path}L${list.at(-1)[0]} ${list.at(-1)[1]}`;
}
function route(from, to, lane) {
  const start = [from.x + W, from.y + H / 2], end = [to.x - 9, to.y + H / 2];
  const shift = ((lane * 7) % 5 - 2) * 11;
  const leave = from.x + W + GX / 2 + shift;
  if (to.column === from.column + 1) return rounded([start, [leave, start[1]], [leave, end[1]], end]);
  const arrive = to.x - GX / 2 + shift;
  /* The free strip above or below the target's row, whichever is nearer the start. */
  const strip = (start[1] > end[1] ? to.y + H + GY / 2 : to.y - (to.row ? GY / 2 : 15)) + ((lane * 5) % 5 - 2) * 4;
  return rounded([start, [leave, start[1]], [leave, strip], [arrive, strip], [arrive, end[1]], end]);
}

let chosen = null;
const relatives = (feed) => {
  const found = new Set([feed.key]);
  const walk = (key, next) => { for (const other of next(key)) if (!found.has(other)) { found.add(other); walk(other, next); } };
  const parents = (key) => byKey.get(key).depends_on.map((id) => byId.get(id)).filter(Boolean).map((p) => p.key);
  const children = new Map();
  for (const item of feeds) for (const parent of parents(item.key)) children.set(parent, [...(children.get(parent) || []), item.key]);
  const up = new Set(), down = new Set();
  const spread = (set, next) => { const stack = [feed.key]; while (stack.length) for (const other of next(stack.pop())) if (!set.has(other)) { set.add(other); stack.push(other); } };
  spread(up, parents); spread(down, (key) => children.get(key) || []);
  return new Set([...found, ...up, ...down]);
};

function blockContent(feed) {
  const before = checkSummary(feed, "PRE_LOAD"), after = checkSummary(feed, "POST_LOAD");
  const figures = rowFigures(feed);
  return h("div", { class: "full" },
    h("div", { class: "type" }, icon(feed.load_type), typeName(feed), h("span", { class: "state" }, icon(STATE_ICON[feed.status]), feed.status_text)),
    h("div", { class: "body" },
      h("div", { class: "name" }, feed.id),
      h("div", { class: "table" }, h("span", null, "From"), h("span", null, feed.source.table || "–")),
      h("div", { class: "table" }, h("span", null, "To"), h("span", null, feed.target.table || "–")),
      h("div", { class: "checks" },
        h("span", { class: before.bad && "bad" }, "Pre-load ", h("b", { class: before.bad && "bad" }, before.total ? `${before.passed}/${before.total}` : "none")),
        h("span", { class: after.bad && "bad" }, "Post-load ", h("b", { class: after.bad && "bad" }, after.total ? `${after.passed}/${after.total}` : "none")),
        feed.load && h("span", null, lasted(feed.load.duration_seconds)))),
    h("div", { class: "rows" }, figures.length
      ? figures.map(([label, value]) => h("div", null, h("b", null, short(value)), h("span", null, label)))
      : h("div", null, h("b", null, "–"), h("span", null, loadText(feed)))));
}

const loadText = (feed) => feed.cut_off ? "Interrupted; the target may have changed" : !feed.load ? "Not loaded in this run" : feed.load.data_written ? "The data was written; open for the reason" : "The load failed; open for the reason";

let diagram = null;
function buildDiagram() {
  const plan = layout();
  const view = { x: 0, y: 0, k: 1 };
  const MIN = .02, MAX = 2.5;
  const world = h("div", { class: "world" }), lines = s("svg", { class: "lines", width: 1, height: 1, "aria-hidden": "true" });
  const canvas = h("div", { class: "canvas", tabindex: "0", role: "group", "aria-label": "Feed diagram. Plus and minus zoom, 0 fits everything, arrow keys move." }, world);
  const panel = h("aside", { class: "details", "aria-label": "Feed details", hidden: true });
  const edges = [], blocks = new Map(), full = new Set();
  world.append(lines);
  const lanes = new Map();
  for (const feed of feeds) for (const id of feed.depends_on) {
    const parent = byId.get(id);
    if (!parent || parent === feed) continue;
    const from = plan.place.get(parent.key), to = plan.place.get(feed.key);
    const lane = lanes.get(to.column) || 0;
    lanes.set(to.column, lane + 1);
    const d = route(from, to, lane), data = feed.data_from === id;
    const y = to.y + H / 2;
    const group = s("g", null, data ? [s("path", { class: "casing", d }), s("path", { class: "core", d })] : s("path", { class: "wire", d }),
      s("path", { class: data ? "head data" : "head", d: `M${to.x - 1} ${y}l-15 -9v18z` }));
    /* Pipes last, so that they lie over the thin lines. */
    if (data) lines.append(group); else lines.prepend(group);
    edges.push({ from: parent.key, to: feed.key, group });
  }
  for (const head of plan.heads) world.append(place(h("div", { class: "wave" }, h("b", null, `Wave ${head.index}`), ` ${head.count === 1 ? "1 feed" : `${count(head.count)} feeds in parallel`}`), head.x, head.y));
  function place(node, x, y) { node.style.left = `${x}px`; node.style.top = `${y}px`; return node; }
  for (const feed of feeds) {
    const spot = plan.place.get(feed.key);
    const block = h("button", { class: "block", type: "button", tabindex: "-1", "data-status": feed.status, "aria-label": `${feed.id}, ${typeName(feed)}, ${feed.status_text}` },
      h("div", { class: "brief" }, h("b", null, feed.id), h("span", null, icon(STATE_ICON[feed.status]), h("i", null, feed.status_text))));
    hint(block, () => view.k < .5 ? `${feed.id}\n${typeName(feed)}: ${feed.status_text}\n${feed.source.table || "–"} to ${feed.target.table || "–"}` : "");
    block.addEventListener("click", (event) => { if (!dragged || !event.detail) choose(feed); });
    block.addEventListener("dblclick", () => focusOn(feed));
    block.addEventListener("focus", () => { if (!pointers.size) reveal(feed); });
    block.addEventListener("keydown", (event) => walk(event, feed));
    blocks.set(feed.key, block);
    world.append(place(block, spot.x, spot.y));
  }
  const firstBlock = feeds.length ? blocks.get(feeds.reduce((a, b) => { const p = plan.place.get(a.key), q = plan.place.get(b.key); return q.y < p.y - 1 || (Math.abs(q.y - p.y) < 1 && q.x < p.x) ? b : a; }).key) : null;
  if (firstBlock) firstBlock.tabIndex = 0;

  const level = h("output", { "aria-live": "off" });
  const minimap = s("svg", { class: "map", role: "img", "aria-label": "Overview of the diagram" });
  const seen = s("rect", { class: "seen" });
  minimap.setAttribute("viewBox", `0 0 ${plan.width} ${plan.height}`);
  minimap.append(...feeds.map((feed) => { const p = plan.place.get(feed.key); return s("rect", { class: feed.status, x: p.x, y: p.y, width: W, height: H }); }), seen);

  let queued = false;
  function apply(glide) {
    world.classList.toggle("glide", Boolean(glide));
    world.style.transform = `translate(${view.x}px, ${view.y}px) scale(${view.k})`;
    if (!queued) { queued = true; requestAnimationFrame(paint); }
  }
  function paint() {
    queued = false;
    const { clientWidth: cw, clientHeight: ch } = canvas;
    if (!cw) return;
    world.classList.toggle("far", view.k < .5);
    world.classList.toggle("dots", view.k < .17);
    /* Lines keep a visible width when zoomed out, but stay narrower than the gaps. */
    world.style.setProperty("--k", String(Math.min(2, Math.max(1, .55 / view.k))));
    let gap = 28 * view.k;
    while (gap < 16) gap *= 4;
    canvas.style.backgroundSize = `${gap}px ${gap}px`;
    canvas.style.backgroundPosition = `${view.x}px ${view.y}px`;
    level.textContent = `${Math.round(view.k * 100)}%`;
    const left = -view.x / view.k, top = -view.y / view.k, right = left + cw / view.k, bottom = top + ch / view.k;
    if (view.k >= .5) for (const feed of feeds) {
      const p = plan.place.get(feed.key);
      /* The detailed content is built when a block first comes into view. */
      if (!full.has(feed.key) && p.x < right + 400 && p.x + W > left - 400 && p.y < bottom + 400 && p.y + H > top - 400) { full.add(feed.key); blocks.get(feed.key).prepend(blockContent(feed)); }
    }
    minimap.toggleAttribute("hidden", left <= 0 && top <= 0 && right >= plan.width && bottom >= plan.height);
    for (const [name, value] of Object.entries({ x: left, y: top, width: right - left, height: bottom - top })) seen.setAttribute(name, value);
  }
  function zoom(factor, x = canvas.clientWidth / 2, y = canvas.clientHeight / 2, glide = false) {
    const k = Math.min(MAX, Math.max(MIN, view.k * factor));
    view.x = x - (x - view.x) * k / view.k; view.y = y - (y - view.y) * k / view.k; view.k = k;
    apply(glide);
  }
  function fit(glide = true) {
    const { clientWidth: cw, clientHeight } = canvas, top = 50, ch = clientHeight - (cw > 760 ? 44 : 0);
    view.k = Math.min(1, Math.max(MIN, Math.min(cw / plan.width, (ch - top) / plan.height)));
    view.x = (cw - plan.width * view.k) / 2; view.y = top + Math.max(0, (ch - top - plan.height * view.k) / 2);
    apply(glide);
  }
  function center(feed, k, glide = true) {
    const p = plan.place.get(feed.key);
    view.k = k; view.x = canvas.clientWidth / 2 - (p.x + W / 2) * k; view.y = canvas.clientHeight / 2 - (p.y + H / 2) * k;
    apply(glide);
  }
  const focusOn = (feed) => center(feed, Math.max(1, view.k));
  function reveal(feed) {
    const p = plan.place.get(feed.key), x = view.x + p.x * view.k, y = view.y + p.y * view.k;
    if (x < 0 || y < 50 || x + W * view.k > canvas.clientWidth || y + H * view.k > canvas.clientHeight) center(feed, view.k);
  }
  function walk(event, feed) {
    const step = { ArrowUp: [0, -1], ArrowDown: [0, 1], ArrowLeft: [-1, 0], ArrowRight: [1, 0] }[event.key];
    if (!step) return;
    event.preventDefault(); event.stopPropagation();
    const here = plan.place.get(feed.key);
    let next = null, near = Infinity;
    for (const other of feeds) {
      const p = plan.place.get(other.key), dx = (p.x - here.x) / PX, dy = (p.y - here.y) / PY;
      const ahead = dx * step[0] + dy * step[1], aside = Math.abs(dx * step[1]) + Math.abs(dy * step[0]);
      if (ahead > .2 && ahead + aside * 3 < near) { near = ahead + aside * 3; next = other; }
    }
    if (next) { blocks.get(feed.key).tabIndex = -1; const block = blocks.get(next.key); block.tabIndex = 0; block.focus({ preventScroll: true }); }
  }

  /* pointers: one drags, two pinch */
  const pointers = new Map();
  let dragged = false, origin = null;
  canvas.addEventListener("pointerdown", (event) => {
    if (event.target.closest(".tools, .map, .key") || event.button > 1) return;
    pointers.set(event.pointerId, [event.clientX, event.clientY]);
    origin = [event.clientX, event.clientY]; dragged = false;
  });
  addEventListener("pointermove", (event) => {
    const old = pointers.get(event.pointerId);
    if (!old) return;
    if (event.pointerType === "mouse" && !event.buttons) { release(event); return; }
    const now = [event.clientX, event.clientY];
    if (Math.hypot(now[0] - origin[0], now[1] - origin[1]) > 4) dragged = true;
    if (pointers.size === 2) {
      const other = [...pointers].find(([id]) => id !== event.pointerId)[1], box = canvas.getBoundingClientRect();
      const was = Math.hypot(old[0] - other[0], old[1] - other[1]), is = Math.hypot(now[0] - other[0], now[1] - other[1]);
      if (was > 0) zoom(is / was, (now[0] + other[0]) / 2 - box.left, (now[1] + other[1]) / 2 - box.top);
    } else if (dragged) { canvas.classList.add("moving"); view.x += now[0] - old[0]; view.y += now[1] - old[1]; apply(); }
    if (dragged || pointers.size === 2) pointers.set(event.pointerId, now);
  });
  const release = (event) => { pointers.delete(event.pointerId); if (!pointers.size) canvas.classList.remove("moving"); };
  addEventListener("pointerup", release); addEventListener("pointercancel", release);
  canvas.addEventListener("wheel", (event) => {
    if (event.target.closest("select, input")) return;
    event.preventDefault();
    const box = canvas.getBoundingClientRect(), unit = event.deltaMode === 1 ? 24 : event.deltaMode === 2 ? 400 : 1;
    const delta = Math.max(-240, Math.min(240, event.deltaY * unit));
    zoom(Math.exp(-delta * (event.ctrlKey ? .01 : .0018)), event.clientX - box.left, event.clientY - box.top);
  }, { passive: false });
  canvas.addEventListener("click", (event) => { if (!dragged && (event.target === canvas || event.target === world)) choose(null); });
  canvas.addEventListener("keydown", (event) => {
    if (event.target.matches("input, select") || event.ctrlKey || event.metaKey || event.altKey) return;
    const step = { ArrowUp: [0, 80], ArrowDown: [0, -80], ArrowLeft: [80, 0], ArrowRight: [-80, 0] }[event.key];
    if (event.key === "+" || event.key === "=") zoom(1.25, undefined, undefined, true);
    else if (event.key === "-") zoom(.8, undefined, undefined, true);
    else if (event.key === "0") fit();
    else if (step) { view.x += step[0]; view.y += step[1]; apply(true); }
    else return;
    event.preventDefault();
  });
  const jump = (event) => {
    if (event.type === "pointermove" && !event.buttons) return;
    const point = new DOMPoint(event.clientX, event.clientY).matrixTransform(minimap.getScreenCTM().inverse());
    view.x = canvas.clientWidth / 2 - point.x * view.k; view.y = canvas.clientHeight / 2 - point.y * view.k; apply();
  };
  minimap.addEventListener("pointerdown", jump); minimap.addEventListener("pointermove", jump);

  /* search and filter */
  const hits = h("span", { class: "hits", role: "status" });
  const search = h("input", { type: "search", placeholder: "Find a feed or table", "aria-label": "Find a feed or table" });
  const filter = statusFilter();
  let found = [], at = -1;
  const mark = () => {
    const term = search.value.trim().toLowerCase(), wanted = filter.value;
    const active = Boolean(term || wanted);
    found = active ? feeds.filter((feed) => (!wanted || feed.status === wanted) && matches(feed, term)) : [];
    at = -1;
    const near = !active && chosen ? relatives(chosen) : null;
    const lit = new Set(active ? found.map((feed) => feed.key) : near || []);
    for (const feed of feeds) {
      const block = blocks.get(feed.key);
      block.classList.toggle("faded", (active || Boolean(near)) && !lit.has(feed.key));
      block.classList.toggle("chosen", feed === chosen);
    }
    for (const edge of edges) {
      edge.group.classList.toggle("faded", (active || Boolean(near)) && !(lit.has(edge.from) && lit.has(edge.to)));
      edge.group.classList.toggle("lit", Boolean(chosen) && (edge.from === chosen.key || edge.to === chosen.key));
    }
    hits.textContent = active ? (found.length ? `${found.length} found, Enter shows the next` : "No feed matches") : "";
  };
  const next = () => { if (!found.length) return; at = (at + 1) % found.length; focusOn(found[at]); hits.textContent = `${at + 1} of ${found.length}: ${found[at].id}`.slice(0, 60); };
  search.addEventListener("input", mark); filter.addEventListener("change", () => { mark(); });
  search.addEventListener("keydown", (event) => { if (event.key === "Enter") next(); else if (event.key === "Escape") { search.value = ""; mark(); } });

  function choose(feed, move) {
    chosen = feed;
    panel.replaceChildren(...(feed ? details(feed, () => { choose(null); (blocks.get(feed.key) || canvas).focus({ preventScroll: true }); }) : []));
    panel.hidden = !feed; panel.scrollTop = 0;
    if (feed && firstBlock) { for (const block of blocks.values()) block.tabIndex = -1; blocks.get(feed.key).tabIndex = 0; }
    mark();
    /* Whoever came by a link goes on reading in the details. */
    if (feed && (move || !document.activeElement || document.activeElement === document.body)) panel.querySelector("h2").focus({ preventScroll: true });
    if (feed) requestAnimationFrame(() => (move ? focusOn(feed) : reveal(feed)));
  }
  const button = (label, text, action) => h("button", { type: "button", "aria-label": label, title: label, onclick: action }, text);
  canvas.append(
    h("div", { class: "tools" }, h("div", null, search, hits), h("div", null, filter),
      h("div", { class: "zoom" }, button("Zoom out", "−", () => zoom(.8, undefined, undefined, true)), level, button("Zoom in", "+", () => zoom(1.25, undefined, undefined, true)),
        button("Show everything", "Fit", () => fit()), button("Show at actual size", "100%", () => zoom(1 / view.k, undefined, undefined, true)))),
    h("div", { class: "key" },
      h("span", null, s("svg", { "aria-hidden": "true" }, s("path", { class: "casing", d: "M0 5h34" }), s("path", { class: "core", d: "M0 5h34" })), "loads from that feed's target"),
      h("span", null, s("svg", { "aria-hidden": "true" }, s("path", { class: "wire", d: "M0 5h34" })), "waits for that feed")),
    minimap);
  if (!feeds.length) canvas.append(h("p", { class: "empty" }, "No feed files were found under feed_configuration."));
  const root = h("div", { class: "diagram" }, h("div", { class: "notice" }, problem()), canvas, panel);
  let width = 0;
  new ResizeObserver(() => { if (!canvas.clientWidth) return; if (!width) { width = 1; start(); } else apply(); }).observe(canvas);
  function start() {
    fit(false);
    /* A large diagram opens at the first feed that failed, or readable at its start. */
    if (view.k < .3) {
      const failed = feeds.find((feed) => feed.status === "failed");
      if (failed) center(failed, .8, false);
    }
  }
  /* On paper the whole diagram is fitted into one landscape page. */
  let screen = null;
  addEventListener("beforeprint", () => {
    screen = { ...view };
    const cw = 1000, ch = 405; // what the header and a problem leave of an A4 page
    view.k = Math.min(1, cw / plan.width, ch / plan.height); view.x = 0; view.y = 0;
    world.classList.remove("glide");
    world.style.transform = `scale(${view.k})`;
    canvas.style.setProperty("--paper", `${Math.ceil(plan.height * view.k) + 8}px`);
    world.classList.toggle("far", view.k < .5); world.classList.toggle("dots", view.k < .17);
    if (view.k >= .5) for (const feed of feeds) if (!full.has(feed.key)) { full.add(feed.key); blocks.get(feed.key).prepend(blockContent(feed)); }
  });
  addEventListener("afterprint", () => { if (screen) { Object.assign(view, screen); screen = null; apply(); } });
  return { root, choose };
}

/* ---- details of one feed ---- */
const facts = (rows) => h("dl", { class: "facts" }, rows.filter((row) => row && row[1] !== null && row[1] !== undefined && row[1] !== "").map(([name, value]) => [h("dt", null, name), h("dd", null, value)]));
const linkTo = (feed) => h("button", { class: "link", type: "button", onclick: () => openFeed(feed) }, feed.id);
const feedLink = (id) => byId.has(id) ? linkTo(byId.get(id)) : `${id} (not in this project)`;
const links = (ids) => ids.length ? ids.map(feedLink) : null;
const CHECK_STATE = { passed: "Passed", failed: "Failed", error: "Could not run", not_run: "Not run" };
function details(feed, close) {
  const load = feed.load, pin = feed.pin;
  const readBy = feeds.filter((other) => other.depends_on.includes(feed.id)).map((other) => other.id);
  const PIN = { PINNED: "Fixed at one version for the whole run", CHAINED: "Written earlier in this run", UNPINNED: { VIEW: "Latest data: a view has no version", NOT_DELTA: "Latest data: not a Delta table", MISSING: "Did not exist when the run started" } };
  const pinText = pin ? (pin.kind === "UNPINNED" ? PIN.UNPINNED[pin.reason] : PIN[pin.kind]) : null;
  const checks = (runType, title, empty) => {
    const list = feed.checks.filter((check) => check.run_type === runType);
    return [h("h3", null, `${title}: ${checkText(checkSummary(feed, runType))}`), list.length ? list.map(checkItem) : h("p", { class: "note" }, empty)];
  };
  return [
    h("header", null, h("h2", { tabindex: "-1" }, feed.id), h("button", { class: "close", type: "button", "aria-label": "Close details", onclick: close }, icon("close"))),
    state(feed.status, feed.status_text),
    load && load.error ? h("div", { class: "message" }, load.error_code && !load.error.includes(load.error_code) ? `[${load.error_code}] ` : null, load.error) : null,
    h("h3", null, "Result"),
    facts([
      ["Load type", typeName(feed)], ["What it did", load && load.success ? MODES[load.mode] || load.mode : load && load.data_written ? "The data was written; a later step failed" : load ? "The load failed" : loadText(feed)],
      ...(load && load.success ? [["Rows read", count(load.rows_read)], ...rowFigures(feed).map(([name, value]) => [name, count(value)])] : []),
      ["Duration", load && lasted(load.duration_seconds)], ["Started", load && moment(load.started_at)], ["Finished", load && moment(load.finished_at)],
      ["Wave", String(feed.wave)],
    ]),
    h("h3", null, "Source"),
    facts([["Table", feed.source.table], ["Format", feed.source.format], ["Loaded version", load && load.source_version !== null ? String(load.source_version) : null],
      ["Pre-load version", pin && pin.version !== null ? String(pin.version) : null], ["Read as", pinText], ["Written by", feed.data_from && feedLink(feed.data_from)], ["Selection file", feed.selection_file]]),
    h("h3", null, "Target"),
    facts([["Table", feed.target.table], ["Format", feed.target.format], ["Version after load", load && load.target_version !== null ? String(load.target_version) : null],
      ["Key columns", feed.keys.join(", ")], ["Partitioned by", feed.partition_columns.join(", ")]]),
    checks("PRE_LOAD", "Pre-load checks", "No check runs on the source before the load."),
    checks("POST_LOAD", "Post-load checks", "No check runs on the target after the load."),
    feed.schema.length ? [h("h3", null, "Enforced schema"), facts(feed.schema.map((field) => [field.name, `${field.type}${field.nullable ? "" : ", not null"}`]))] : null,
    h("h3", null, "Settings"),
    facts([["Waits for", links(feed.depends_on)], ["Followed by", links(readBy)], ["Pipeline", feed.pipeline], ["Feed file", feed.file],
      ["Optimize", feed.optimize.enabled ? ["After each load", feed.optimize.zorder_by.length ? `, Z-order by ${feed.optimize.zorder_by.join(", ")}` : "", feed.optimize.where.length ? `, where ${feed.optimize.where.join(" and ")}` : ""].join("") : "Off"],
      ["Vacuum", feed.vacuum_hours && `Keeps ${feed.vacuum_hours} hours`],
      ["Target lease", load && load.lease_epoch !== null ? `Number ${load.lease_epoch}${load.lease_waited_seconds ? `, waited ${lasted(load.lease_waited_seconds)}` : ""}` : null],
      ["Took over from", load && load.lease_taken_over_from && `Run ${load.lease_taken_over_from}, whose lease had expired`]]),
  ].flat(3).filter(Boolean);
}
const percent = (value) => value > 0 && value < .0001 ? "<0.0001%" : `${Number(value).toLocaleString("en-US", { maximumFractionDigits: 4 })}%`;
const checkNumbers = (check) => check.rows_checked === undefined ? null : `${count(check.rows_failed)} of ${plural(check.rows_checked, "row")} failed (${percent(check.failed_percent)}, ${percent(check.allowed_percent)} allowed)`;
function checkItem(check) {
  return h("div", { class: "check" }, state(check.status, CHECK_STATE[check.status]), ` ${check.name}${check.column ? ` on ${check.column}` : ""}`,
    h("p", null, checkNumbers(check)), h("p", null, `Group ${check.group}${check.description ? `: ${check.description}` : ""}`),
    check.range.length ? h("p", null, check.range.join(", ")) : null, check.sql ? h("code", null, check.sql) : null);
}

/* ---- tables ---- */
const STATUS = { loaded: "Loaded", unchanged: "Nothing new", failed: "Failed", not_run: "Not loaded" };
const statusFilter = () => h("select", { "aria-label": "Show feeds by result" }, h("option", { value: "" }, "All results"),
  Object.entries(STATUS).filter(([name]) => totals[`feeds_${name}`]).map(([name, text]) => h("option", { value: name }, `${text} (${totals[`feeds_${name}`]})`)));
const matches = (feed, term) => !term || [feed.id, feed.source.table, feed.target.table, feed.pipeline, feed.file].some((text) => text && text.toLowerCase().includes(term));
function sortable(columns, rows, cells, label) {
  let sort = null;
  const body = h("tbody"), heads = columns.map(([title, , numeric], index) => h("th", { scope: "col", class: numeric && "number", "aria-sort": "none" },
    h("button", { type: "button", onclick: () => { sort = { index, down: sort && sort.index === index ? !sort.down : Boolean(numeric) }; draw(); } }, title)));
  let shown = rows;
  const draw = () => {
    heads.forEach((head, index) => head.setAttribute("aria-sort", sort && sort.index === index ? (sort.down ? "descending" : "ascending") : "none"));
    const list = [...shown];
    if (sort) {
      const value = columns[sort.index][1], sign = sort.down ? -1 : 1;
      list.sort((a, b) => { const x = value(a), y = value(b); if (x === y) return 0; if (x === null || x === undefined) return 1; if (y === null || y === undefined) return -1; return (x < y ? -1 : 1) * sign; });
    }
    body.replaceChildren(...(list.length ? list.map(cells) : [h("tr", null, h("td", { colspan: columns.length }, "Nothing matches."))]));
  };
  draw();
  return { node: h("div", { class: "scroll", tabindex: "0", role: "region", "aria-label": label }, h("table", null, h("thead", null, h("tr", null, heads)), body)), show: (list) => { shown = list; draw(); } };
}
const loaded = (name) => (feed) => feed.load && feed.load.success ? feed.load[name] : null;
function feedsView() {
  const columns = [["Feed", (f) => f.id.toLowerCase()], ["Result", (f) => f.status_text], ["Load type", typeName], ["Source", (f) => f.source.table], ["Target", (f) => f.target.table], ["Wave", (f) => f.wave, true],
    ["Rows read", loaded("rows_read"), true], ["Inserted", loaded("rows_inserted"), true], ["Updated", loaded("rows_updated"), true], ["Deleted", loaded("rows_deleted"), true],
    ["Pre-load checks", (f) => checkSummary(f, "PRE_LOAD").passed, true], ["Post-load checks", (f) => checkSummary(f, "POST_LOAD").passed, true], ["Duration", (f) => f.load ? f.load.duration_seconds : null, true]];
  const table = sortable(columns, feeds, (feed) => h("tr", null, h("td", { class: "wide" }, linkTo(feed)), h("td", null, state(feed.status, feed.status_text)), h("td", null, typeName(feed)),
    h("td", { class: "wide" }, feed.source.table || "–"), h("td", { class: "wide" }, feed.target.table || "–"), h("td", { class: "number" }, feed.wave),
    ["rows_read", "rows_inserted", "rows_updated", "rows_deleted"].map((name) => h("td", { class: "number" }, count(loaded(name)(feed)))),
    ["PRE_LOAD", "POST_LOAD"].map((type) => { const sum = checkSummary(feed, type); return h("td", { class: `number${sum.bad ? " bad-text" : ""}` }, checkText(sum)); }),
    h("td", { class: "number" }, feed.load ? lasted(feed.load.duration_seconds) : "–")), "Feeds");
  const search = h("input", { type: "search", placeholder: "Find a feed or table", "aria-label": "Find a feed or table" }), filter = statusFilter();
  const update = () => table.show(feeds.filter((feed) => (!filter.value || feed.status === filter.value) && matches(feed, search.value.trim().toLowerCase())));
  search.addEventListener("input", update); filter.addEventListener("change", update);
  return h("div", { class: "view" }, h("div", { class: "filters" }, search, filter),
    h("p", { class: "note" }, "For a full load, inserted is the number of rows the target was written with. For SCD type 2, updated counts versions that a new version replaced, and deleted counts versions that ended because their key was deleted."), table.node);
}
function checksView() {
  const rows = feeds.flatMap((feed) => feed.checks.map((check) => ({ feed, check })));
  if (!rows.length) return h("div", { class: "view" }, h("p", { class: "note" }, "No feed has data quality checks. Add them under data_quality_checks in a feed file."));
  const when = (row) => row.check.run_type === "POST_LOAD" ? "Post-load, target" : "Pre-load, source";
  const table = sortable([["Result", (r) => ["error", "failed", "not_run", "passed"].indexOf(r.check.status)], ["Feed", (r) => r.feed.id.toLowerCase()], ["When", when], ["Check", (r) => r.check.name], ["Column", (r) => r.check.column], ["Group", (r) => r.check.group],
    ["Rows checked", (r) => r.check.rows_checked, true], ["Rows failed", (r) => r.check.rows_failed, true], ["Failed", (r) => r.check.failed_percent, true], ["Allowed", (r) => r.check.allowed_percent, true]], rows,
  ({ feed, check }) => h("tr", null, h("td", null, state(check.status, CHECK_STATE[check.status])), h("td", { class: "wide" }, linkTo(feed)), h("td", null, when({ check })), h("td", null, check.name), h("td", null, check.column || "–"), h("td", { class: "wide" }, check.group),
    h("td", { class: "number" }, count(check.rows_checked)), h("td", { class: "number" }, count(check.rows_failed)), h("td", { class: "number" }, check.failed_percent === undefined ? "–" : percent(check.failed_percent)), h("td", { class: "number" }, check.allowed_percent === undefined ? "–" : percent(check.allowed_percent))), "Data quality checks");
  return h("div", { class: "view" }, h("p", { class: "note" }, "Pre-load checks read the source before anything is loaded; one failure stops the run. Post-load checks read the target after the load; a failure fails the run, but the loads stay."), table.node);
}

/* ---- timeline ---- */
function timelineView() {
  const zero = Date.parse(run.started_at), span = Math.max(Date.parse(run.finished_at) - zero, 1);
  const raw = span / 1000 / 6, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((n) => n * power).find((n) => n >= raw);
  const ticks = []; for (let t = 0; t * 1000 <= span; t += step) ticks.push(t);
  const left = (t) => `${(t * 1000 / span) * 100}%`;
  const at = (node, x, width) => { node.style.left = x; if (width) node.style.width = width; return node; };
  const lane = (label, item, bar, first) => {
    const start = Date.parse(item.started_at) - zero, length = Date.parse(item.finished_at) - zero - start;
    return h("div", { class: `lane${first ? " wave-start" : ""}` }, label, h("div", { class: "track" }, ticks.map((t) => at(h("i"), left(t))),
      hint(at(bar, `${Math.max(0, start / span * 100)}%`, `${Math.max(0, length / span * 100)}%`), () => `${bar.getAttribute("aria-label")}\nStarted ${lasted(start / 1000)} into the run\nTook ${lasted(item.duration_seconds)}`)),
    h("span", { class: "number" }, lasted(item.duration_seconds)));
  };
  const ran = feeds.filter((feed) => feed.load).sort((a, b) => a.wave - b.wave || Date.parse(a.load.started_at) - Date.parse(b.load.started_at));
  return h("div", { class: "view" }, h("p", { class: "note" }, "When each stage and feed ran, counted from the start of the run. Feeds of one wave run at the same time; the next wave starts when all of them have finished. Waves are numbered from 0, as in the run log."),
    h("div", { class: "gantt" },
      h("div", { class: "lane axis" }, h("span", null, "Since start"), h("div", { class: "track" }, ticks.map((t) => at(h("span", null, t ? lasted(t) : "0"), left(t))))),
      stages.filter((stage) => stage.finished_at).map((stage) => lane(h("span", null, stage.title), stage, h("div", { class: "bar stage", "aria-label": stage.title }))),
      ran.map((feed, i) => lane(h("span", { class: "who", "data-status": feed.status }, icon(STATE_ICON[feed.status]), linkTo(feed)), feed.load, h("button", { type: "button", class: "bar", "data-status": feed.status, "aria-label": `${feed.id}, wave ${feed.wave}: ${feed.status_text}`, onclick: () => openFeed(feed) }), !i || ran[i - 1].wave !== feed.wave))));
}

/* ---- system ---- */
function systemView() {
  const SUPPORT = { tested: "Tested version", accepted: "Supported, not tested by us", outside: "Outside the supported range", unknown: "Version not readable" };
  const lease = settings.lease;
  return h("div", { class: "view" },
    h("h2", null, "Versions"),
    h("p", { class: "note" }, `This run used handu-flow ${system.handuflow_version}. Delta Lake decides which Spark versions it works with: Delta 4.5.0 needs PySpark 4.1.0 to 4.3.0. pandas is not needed.`),
    h("div", { class: "scroll" }, h("table", null, h("thead", null, h("tr", null, ["Component", "Used for", "This run", "Supported", "Tested", "Result"].map((t) => h("th", { scope: "col" }, t)))),
      h("tbody", null, system.components.map((c) => h("tr", null, h("td", null, c.name), h("td", null, c.purpose), h("td", null, c.installed || "–"), h("td", null, c.accepted), h("td", null, c.tested), h("td", null, state(c.status, SUPPORT[c.status]))))))),
    h("br"), h("p", { class: "note" }, `Not verified yet: ${system.not_verified.join(", ")}. Runs on Linux and macOS; on Windows, use WSL2.`),
    h("div", { class: "columns" },
      h("section", null, h("h2", null, "Spark session"), facts([["Operating system", system.operating_system], ...system.session.map((fact) => [fact.name, fact.value])])),
      h("section", null, h("h2", null, "Project settings"), facts([["System name", run.system_name], ["Environment", run.environment], ["Project folder", run.project], ["Staging tables", settings.staging.namespace], ["Staging names", settings.staging.table_name], ["Staging format", settings.staging.format],
        ["Target leases", lease.enabled ? `On, ${lasted(lease.duration_seconds)} each; ${lease.wait_seconds ? `a run waits up to ${lasted(lease.wait_seconds)} for one` : "a run does not wait for one that is held"}` : "Off: overlapping runs are not kept apart"], ["Run log", settings.log_file], ["Logs kept", settings.log_retention_days > 0 ? plural(settings.log_retention_days, "day") : "Always"]])),
      h("section", null, h("h2", null, "What a load guarantees"), h("p", { class: "note" }, "Each target changes in one commit or not at all, and a run can be repeated safely. There is no transaction across tables: when one feed fails, targets that already loaded stay loaded."),
        facts([["Load types", Object.values(LOAD_TYPES).join(", ")], ["Checks", "null, not blank, duplicate, range and custom SQL"]]))),
    h("h2", null, "Validation"),
    validation.length ? h("div", { class: "scroll" }, h("table", null, h("tbody", null, validation.map((rule) => h("tr", null, h("td", null, state(rule.passed ? "passed" : "failed", rule.passed ? "Passed" : "Failed")), h("td", null, rule.rule), h("td", { class: "wide" }, rule.message)))))) : h("p", { class: "note" }, "Validation did not finish."));
}

/* ---- tabs ---- */
const TABS = [["Diagram", () => (diagram ||= buildDiagram()).root], [`Feeds (${count(feeds.length)})`, feedsView], [`Checks (${count(checksRun + totals.checks_not_run)})`, checksView], ["Timeline", timelineView], ["System", systemView]];
const main = document.getElementById("main"), views = new Map();
main.setAttribute("role", "tabpanel");
const tabs = TABS.map(([title], index) => h("button", { type: "button", role: "tab", onclick: () => openTab(index), onkeydown: (event) => {
  const step = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
  if (step) { const next = (index + step + TABS.length) % TABS.length; openTab(next); tabs[next].focus(); }
} }, title));
document.getElementById("tabs").append(...tabs);
function openTab(index) {
  tabs.forEach((tab, i) => { tab.setAttribute("aria-selected", String(i === index)); tab.tabIndex = i === index ? 0 : -1; });
  if (!views.has(index)) views.set(index, TABS[index][1]());
  main.setAttribute("aria-label", TABS[index][0]);
  main.replaceChildren(views.get(index));
  tip.hidden = true;
}
function openFeed(feed) { openTab(0); requestAnimationFrame(() => requestAnimationFrame(() => diagram.choose(feed, true))); }
addEventListener("keydown", (event) => { if (event.key === "Escape" && chosen && !event.target.matches("input")) diagram.choose(null); });
openTab(0);
})();
