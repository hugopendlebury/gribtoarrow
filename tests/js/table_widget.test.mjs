// node --test tests/js/    (the pure helpers of gribtoarrow/_notebook.js; the DOM part is checked in a browser)
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

// The file is a package data file, not a module of a package.json: load it from a data URL.
const source = readFileSync(new URL("../../gribtoarrow/_notebook.js", import.meta.url), "utf8");
const { nextSort, windowFor, scrollMetrics, columnWidths, default: widget } = await import(
  "data:text/javascript;base64," + Buffer.from(source).toString("base64")
);

test("a click cycles ascending, descending, none", () => {
  let sort = [];
  sort = nextSort(sort, "a", false);
  assert.deepEqual(sort, [["a", "ascending"]]);
  sort = nextSort(sort, "a", false);
  assert.deepEqual(sort, [["a", "descending"]]);
  sort = nextSort(sort, "a", false);
  assert.deepEqual(sort, []);
});

test("a click on another column replaces the keys", () => {
  assert.deepEqual(nextSort([["a", "descending"], ["b", "ascending"]], "b", false), [["b", "ascending"]]);
  assert.deepEqual(nextSort([["a", "descending"]], "b", false), [["b", "ascending"]]);
});

test("shift-click adds a key, flips it, then removes it", () => {
  let sort = [["a", "ascending"]];
  sort = nextSort(sort, "b", true);
  assert.deepEqual(sort, [["a", "ascending"], ["b", "ascending"]]);
  sort = nextSort(sort, "b", true);
  assert.deepEqual(sort, [["a", "ascending"], ["b", "descending"]]);
  sort = nextSort(sort, "b", true);
  assert.deepEqual(sort, [["a", "ascending"]]);
});

test("nextSort does not change its argument", () => {
  const sort = [["a", "ascending"]];
  nextSort(sort, "a", true);
  nextSort(sort, "b", true);
  assert.deepEqual(sort, [["a", "ascending"]]);
});

test("windowFor adds the buffer and clamps to the table", () => {
  assert.deepEqual(windowFor(0, 24, 240, 1000, 10), { start: 0, stop: 20 });
  assert.deepEqual(windowFor(2400, 24, 240, 1000, 10), { start: 90, stop: 120 });
  assert.deepEqual(windowFor(24 * 995, 24, 240, 1000, 10), { start: 985, stop: 1000 });
  assert.deepEqual(windowFor(0, 24, 240, 5, 10), { start: 0, stop: 5 });
  assert.deepEqual(windowFor(0, 24, 240, 0, 10), { start: 0, stop: 0 });
  assert.deepEqual(windowFor(1e9, 24, 240, 100, 10), { start: 100, stop: 100 });
});

test("a small table scrolls at its true height", () => {
  assert.deepEqual(scrollMetrics(1000, 24, 360), { spacer: 24000, scale: 1 });
});

test("a huge table gets a capped height and a scaled scroll", () => {
  const { spacer, scale } = scrollMetrics(100_000_000, 24, 360, 8e6);
  assert.equal(spacer, 8e6);
  // the last scroll position (spacer - viewport) is the last screenful of rows
  assert.ok(Math.abs((spacer - 360) * scale - (100_000_000 * 24 - 360)) < 1e-3);
  assert.ok(scale > 1);
});

test("column widths follow the longest text within bounds", () => {
  const widths = columnWidths(["a", "a_long_column_name"], ["int64", "string"], [["1", "x"], ["22", "y".repeat(500)]]);
  assert.equal(widths[0], 70);
  assert.equal(widths[1], 320);
});

test("the module has a render function for anywidget", () => {
  assert.equal(typeof widget.render, "function");
});
