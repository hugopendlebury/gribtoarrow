// The grid of gribtoarrow.table_widget (an anywidget ES module: no build step, no network).
// Python holds the table; this file only draws the rows it is sent. Rows are requested with custom messages:
//   -> {type: "rows", start, stop, request}      <- {type: "rows", start, cells, request, version}
// The pure helpers are exported so that node can test them (tests/js/table_widget.test.mjs).

/** The tallest scrolling area drawn: browsers give up at 17M (Firefox) to 33M (Chrome) pixels. */
export const MAX_SPACER_PX = 8e6;
const HEADER_PX = 44;
const MIN_COL_PX = 70;
const MAX_COL_PX = 320;
const CHAR_PX = 7.5;

/**
 * The sort after a click on a column header. Plain click: ascending, then descending, then no sort, and it replaces
 * the other keys. Shift-click: add the column as the last key, or cycle its direction in place and drop it after
 * descending.
 * @param {[string, string][]} sort
 * @param {string} column
 * @param {boolean} shift
 * @returns {[string, string][]}
 */
export function nextSort(sort, column, shift) {
  const keys = sort.map(([name, order]) => [name, order]);
  const at = keys.findIndex(([name]) => name === column);
  if (shift) {
    if (at < 0) return [...keys, [column, "ascending"]];
    if (keys[at][1] === "ascending") {
      keys[at] = [column, "descending"];
    } else {
      keys.splice(at, 1);
    }
    return keys;
  }
  if (at >= 0 && keys.length === 1) {
    return keys[0][1] === "ascending" ? [[column, "descending"]] : [];
  }
  return [[column, "ascending"]];
}

/**
 * The rows to ask for: those in the viewport plus ``buffer`` rows each side, clamped to the table.
 * @returns {{start: number, stop: number}}
 */
export function windowFor(scrollTop, rowHeight, viewportPx, total, buffer) {
  const first = Math.floor(scrollTop / rowHeight);
  const last = Math.ceil((scrollTop + viewportPx) / rowHeight);
  const start = Math.max(0, Math.min(total, first - buffer));
  const stop = Math.max(start, Math.min(total, last + buffer));
  return { start, stop };
}

/**
 * The height of the scrolling area and the number of rows per scrolled pixel. Up to MAX_SPACER_PX it is the true
 * height (scale 1). A taller table gets a capped area and the scroll position is scaled: the scrollbar then moves
 * through more than one row per pixel.
 */
export function scrollMetrics(total, rowHeight, viewportPx, maxPx = MAX_SPACER_PX) {
  const full = total * rowHeight;
  if (full <= maxPx) return { spacer: full, scale: 1 };
  return { spacer: maxPx, scale: (full - viewportPx) / (maxPx - viewportPx) };
}

/** Column widths in pixels, from the names, the types and the cells of the rows at hand. */
export function columnWidths(names, types, rows) {
  return names.map((name, i) => {
    let longest = Math.max(name.length, (types[i] || "").length);
    for (const row of rows) longest = Math.max(longest, (row[i] || "").length);
    return Math.max(MIN_COL_PX, Math.min(MAX_COL_PX, Math.round(longest * CHAR_PX + 22)));
  });
}

const NUMERIC = /^(u?int|float|double|decimal|halffloat)/;

const STYLE = `
.gta { font: 13px var(--jp-ui-font-family, system-ui, sans-serif); color: var(--jp-ui-font-color1, inherit);
  position: relative; max-width: 100%; }
.gta * { box-sizing: border-box; }
.gta-bar { display: flex; gap: 8px; align-items: center; margin-bottom: 4px; }
.gta-filter { flex: 1; min-width: 8em; padding: 3px 6px; font: inherit; color: inherit;
  background: var(--jp-layout-color0, transparent); border: 1px solid var(--jp-border-color1, #999); border-radius: 3px; }
.gta-filter.gta-bad { border-color: var(--jp-error-color1, #c00); }
.gta-btn { padding: 3px 8px; font: inherit; color: inherit; cursor: pointer; border-radius: 3px;
  background: var(--jp-layout-color2, #eee); border: 1px solid var(--jp-border-color1, #999); }
.gta-status { margin-bottom: 4px; color: var(--jp-ui-font-color2, #555); }
.gta-error { margin-bottom: 4px; color: var(--jp-error-color1, #c00); white-space: pre-wrap; font-family: monospace; }
.gta-error:empty { display: none; }
.gta-scroller { overflow: auto; position: relative; border: 1px solid var(--jp-border-color2, #ccc);
  background: var(--jp-layout-color0, transparent); }
.gta-head { position: sticky; top: 0; z-index: 2; display: flex; height: ${HEADER_PX}px;
  background: var(--jp-layout-color2, #eee); border-bottom: 1px solid var(--jp-border-color1, #999); }
.gta-th { padding: 3px 6px; overflow: hidden; white-space: nowrap; cursor: pointer; user-select: none;
  border-right: 1px solid var(--jp-border-color2, #ccc); line-height: 1.3; }
.gta-th b { display: block; overflow: hidden; text-overflow: ellipsis; }
.gta-th i { display: block; overflow: hidden; text-overflow: ellipsis; font-style: normal; font-size: 11px;
  color: var(--jp-ui-font-color2, #666); }
.gta-space { position: relative; overflow: hidden; }
.gta-layer { position: absolute; left: 0; }
.gta-row { display: flex; }
.gta-row:nth-child(even) { background: var(--jp-layout-color1, rgba(128, 128, 128, 0.08)); }
.gta-td { padding: 0 6px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.gta-num { text-align: right; font-variant-numeric: tabular-nums; }
.gta-null { color: var(--jp-ui-font-color3, #888); font-style: italic; }
.gta-pick { position: absolute; right: 0; top: 30px; z-index: 5; max-height: 260px; overflow: auto; min-width: 12em;
  padding: 6px; background: var(--jp-layout-color0, #fff); border: 1px solid var(--jp-border-color1, #999);
  border-radius: 3px; box-shadow: 0 2px 8px rgba(0, 0, 0, 0.3); }
.gta-pick label { display: block; white-space: nowrap; padding: 1px 0; }
.gta-pick[hidden] { display: none; }
`;

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function render({ model, el: root }) {
  const style = el("style");
  style.textContent = STYLE;
  const box = el("div", "gta");
  const bar = el("div", "gta-bar");
  const filter = el("input", "gta-filter");
  filter.type = "text";
  filter.placeholder = "Filter: level > 500 and variable in (\"t\", \"u\"), or words (Enter applies, Esc clears)";
  const pickButton = el("button", "gta-btn", "Columns");
  pickButton.type = "button";
  const picker = el("div", "gta-pick");
  picker.hidden = true;
  const status = el("div", "gta-status");
  const error = el("div", "gta-error");
  const scroller = el("div", "gta-scroller");
  const head = el("div", "gta-head");
  const space = el("div", "gta-space");
  const layer = el("div", "gta-layer");
  space.append(layer);
  scroller.append(head, space);
  bar.append(filter, pickButton);
  box.append(bar, picker, status, error, scroller);
  root.append(style, box);

  let cacheStart = 0;
  let cache = [];
  let widths = [];
  let inflight = false;
  let requestId = 0;
  let scale = 1;
  let frame = 0;

  const rowHeight = () => model.get("row_height") || 24;
  const total = () => model.get("num_rows") || 0;
  const viewport = () => model.get("page_rows") * rowHeight();
  const realTop = () => scroller.scrollTop * scale;
  const visibleRows = () => Math.ceil(viewport() / rowHeight()) + 1;

  function drawHeader() {
    const names = model.get("columns");
    const types = model.get("types");
    const sort = model.get("sort");
    head.replaceChildren();
    names.forEach((name, i) => {
      const th = el("div", "gta-th");
      const at = sort.findIndex(([column]) => column === name);
      let mark = "";
      if (at >= 0) {
        mark = (sort[at][1] === "ascending" ? " ▲" : " ▼") + (sort.length > 1 ? at + 1 : "");
      }
      th.append(el("b", "", name + mark), el("i", "", types[i] || ""));
      th.title = `${name}: ${types[i] || ""}\nClick to sort, shift-click to add a sort key`;
      th.style.flex = `0 0 ${widths[i] || 120}px`;
      th.addEventListener("click", (event) => {
        model.set("sort", nextSort(model.get("sort"), name, event.shiftKey));
        model.save_changes();
        drawHeader();
      });
      head.append(th);
    });
    const wide = (widths.length ? widths : names.map(() => 120)).reduce((a, b) => a + b, 0);
    head.style.width = layer.style.width = `${wide}px`;
  }

  function layout() {
    const metrics = scrollMetrics(total(), rowHeight(), viewport());
    scale = metrics.scale;
    space.style.height = `${metrics.spacer}px`;
    scroller.style.height = `${HEADER_PX + viewport()}px`;
  }

  function drawRows() {
    frame = 0;
    const n = total();
    const types = model.get("types");
    const top = realTop();
    const first = Math.min(Math.floor(top / rowHeight()), Math.max(0, n - 1));
    const stop = Math.min(n, first + visibleRows());
    layer.style.top = `${scroller.scrollTop - top + first * rowHeight()}px`;
    const rows = document.createDocumentFragment();
    for (let i = first; i < stop; i++) {
      const row = el("div", "gta-row");
      row.style.height = `${rowHeight()}px`;
      row.style.lineHeight = `${rowHeight()}px`;
      const cells = cache[i - cacheStart];
      types.forEach((type, c) => {
        const text = cells ? cells[c] : "…";
        const td = el("div", "gta-td" + (NUMERIC.test(type) ? " gta-num" : "") + (text === "null" ? " gta-null" : ""), text);
        td.style.flex = `0 0 ${widths[c] || 120}px`;
        if (cells) td.title = text;
        row.append(td);
      });
      rows.append(row);
    }
    layer.replaceChildren(rows);
  }

  function schedule() {
    if (!frame) frame = requestAnimationFrame(drawRows);
  }

  function ensureRows() {
    const n = total();
    if (inflight || n === 0) return;
    const first = Math.floor(realTop() / rowHeight());
    const stop = Math.min(n, first + visibleRows());
    const margin = Math.floor(model.get("page_rows") / 2);
    const end = cacheStart + cache.length;
    const covered = cache.length > 0 && first >= cacheStart && stop <= end;
    const nearStart = cacheStart > 0 && first < cacheStart + margin;
    const nearEnd = end < n && stop > end - margin;
    if (covered && !nearStart && !nearEnd) return;
    const { start, stop: until } = windowFor(realTop(), rowHeight(), viewport(), n, model.get("page_rows"));
    inflight = true;
    requestId += 1;
    model.send({ type: "rows", start, stop: until, request: requestId });
  }

  function drawPicker() {
    const shown = new Set(model.get("visible_columns"));
    picker.replaceChildren();
    for (const name of model.get("all_columns")) {
      const label = el("label");
      const box = el("input");
      box.type = "checkbox";
      box.checked = shown.has(name);
      box.addEventListener("change", () => {
        const chosen = [...picker.querySelectorAll("input")]
          .map((input, i) => (input.checked ? model.get("all_columns")[i] : null))
          .filter((column) => column !== null);
        model.set("visible_columns", chosen);
        model.save_changes();
      });
      label.append(box, " " + name);
      picker.append(label);
    }
  }

  function drawStatus() {
    status.textContent = model.get("busy") ? "Working…" : model.get("description");
    const message = model.get("error");
    error.textContent = message;
    filter.classList.toggle("gta-bad", message !== "");
  }

  function onVersion() {
    cache = [];
    cacheStart = 0;
    widths = [];
    inflight = false;
    requestId += 1; // (a reply to an earlier request is for the old view)
    layout();
    scroller.scrollTop = 0;
    drawHeader();
    drawPicker();
    drawStatus();
    if (document.activeElement !== filter) filter.value = model.get("filter");
    drawRows();
    ensureRows();
  }

  function onMessage(message) {
    if (!message || message.type !== "rows") return;
    if (message.request !== requestId || message.version !== model.get("version")) return;
    inflight = false;
    cacheStart = message.start;
    cache = message.cells;
    if (widths.length === 0) {
      widths = columnWidths(model.get("columns"), model.get("types"), cache);
      drawHeader();
    }
    drawRows();
    ensureRows();
  }

  scroller.addEventListener("scroll", () => {
    schedule();
    ensureRows();
  });
  filter.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      model.set("filter", filter.value);
      model.save_changes();
    } else if (event.key === "Escape") {
      filter.value = "";
      model.set("filter", "");
      model.save_changes();
    }
  });
  pickButton.addEventListener("click", () => {
    picker.hidden = !picker.hidden;
  });

  model.on("change:version", onVersion);
  model.on("change:sort", drawHeader);
  model.on("change:busy", drawStatus);
  model.on("change:error", drawStatus);
  model.on("change:description", drawStatus);
  model.on("msg:custom", onMessage);
  onVersion();

  return () => {
    model.off("change:version", onVersion);
    model.off("change:sort", drawHeader);
    model.off("change:busy", drawStatus);
    model.off("change:error", drawStatus);
    model.off("change:description", drawStatus);
    model.off("msg:custom", onMessage);
  };
}

export default { render };
