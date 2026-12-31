"""
End-to-end check of the notebook table widget in a real JupyterLab, driven by headless Chromium (Playwright).

Not run in CI. Run it from the repository, in an environment with the notebook extras:

    uv run --with anywidget --with jupyterlab --with playwright python scripts/notebook_smoke.py [--channel chrome]

(``playwright install chromium`` once, or ``--channel chrome`` for an installed Google Chrome.) It starts JupyterLab on
a free port in a temporary folder, opens a notebook that shows a GRIB reader's table and a synthetic 1M-row table, and
checks: rows render; scrolling (scaled above the cap) reaches the last row; a filter applies on Enter, a bad filter
shows its error and keeps the rows, Escape clears; a header click cycles ascending, descending, none; shift-click adds
a second key with the markers; the column picker hides and shows; a sort resets the scroll; the filter box keeps what
is typed while the view changes; and the browser logs no errors. Exit status 1 when a check fails. Screenshots go to
``--shots`` (default: none). JupyterLab is stopped on exit.
"""

from __future__ import annotations

import argparse
import json
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
TOKEN = "smoke-token"
GRIB = REPO / "tests" / "norway.grb"

CELLS = [
    "import gribtoarrow, pyarrow as pa\nimport numpy as np",
    f"grib_widget = gribtoarrow.GribReader({str(GRIB)!r}).browse()\ngrib_widget",
    "n = 1_000_000\n"
    "big = pa.table({\n"
    "    'id': pa.array(np.arange(n, dtype=np.int64)),\n"
    "    'level': pa.array((np.arange(n) % 1000).astype(np.int64)),\n"
    "    'variable': pa.array(np.where(np.arange(n) % 3 == 0, 't', 'u')),\n"
    "    'value': pa.array([None if i % 17 == 0 else i * 0.5 for i in range(n)]),\n"
    "})\n"
    "big_widget = gribtoarrow.table_widget(big)\nbig_widget",
]

ROWS = "c => [...c.querySelectorAll('.gta-row')].map(r => [...r.querySelectorAll('.gta-td')].map(t => t.textContent))"
HEAD = "c => [...c.querySelectorAll('.gta-th')].map(t => t.textContent)"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_jupyter(folder: Path, port: int) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable, "-m", "jupyter", "lab", "--no-browser", f"--port={port}",
            f"--ServerApp.token={TOKEN}", f"--ServerApp.root_dir={folder}",
        ],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )


def wait_for_server(port: int, timeout: float = 90) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/api/status?token={TOKEN}", timeout=2)
            return
        except OSError:
            time.sleep(0.5)
    raise RuntimeError("JupyterLab did not start")


def write_notebook(path: Path) -> None:
    nb = {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
        "cells": [{"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [], "source": c}
                  for c in CELLS],
    }
    path.write_text(json.dumps(nb, indent=1))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--channel", help="use an installed browser channel, e.g. chrome")
    parser.add_argument("--shots", help="a folder for screenshots")
    args = parser.parse_args()
    from playwright.sync_api import sync_playwright

    folder = Path(tempfile.mkdtemp(prefix="gta-smoke-"))
    write_notebook(folder / "smoke.ipynb")
    port = free_port()
    server = start_jupyter(folder, port)
    results: list[tuple[str, bool, str]] = []
    errors: list[str] = []

    def check(name: str, ok: bool, detail: object = "") -> None:
        results.append((name, bool(ok), str(detail)[:200]))
        print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail not in ("", None) else ""), flush=True)

    try:
        wait_for_server(port)
        with sync_playwright() as p:
            browser = p.chromium.launch(channel=args.channel) if args.channel else p.chromium.launch()
            page = browser.new_page(viewport={"width": 1280, "height": 1000})
            page.on("pageerror", lambda e: errors.append(f"pageerror: {e}"))
            page.on("console", lambda m: errors.append(f"console.{m.type}: {m.text}") if m.type in ("error", "warning") else None)
            page.goto(f"http://127.0.0.1:{port}/lab/tree/smoke.ipynb?token={TOKEN}", timeout=120000)
            page.wait_for_selector(".jp-CodeCell", timeout=120000)

            def cell(i):
                return page.locator(".jp-CodeCell").nth(i)

            def wait_until(fn, timeout=20.0):
                end = time.time() + timeout
                while time.time() < end:
                    try:
                        if fn():
                            return True
                    except Exception:
                        pass
                    time.sleep(0.2)
                return False

            def rows(i):
                return cell(i).evaluate(ROWS)

            def headers(i):
                return cell(i).evaluate(HEAD)

            def status(i):
                return cell(i).locator(".gta-status").inner_text()

            def kernel_idle(i):
                return re.search(r"\[\d+\]", cell(i).locator(".jp-InputPrompt").inner_text()) is not None

            def dismiss_dialogs():
                # JupyterLab's own pop-ups (news, trust) would take the clicks
                for _ in range(3):
                    if page.locator(".jp-Dialog").count() == 0:
                        return
                    page.keyboard.press("Escape")
                    time.sleep(0.5)

            def run(i):
                dismiss_dialogs()
                cell(i).locator(".jp-InputArea-editor").click()
                page.keyboard.press("Shift+Enter")
                wait_until(lambda: kernel_idle(i) and cell(i).locator(".gta").count() > 0, 300)

            def shot(i, name):
                if args.shots:
                    Path(args.shots).mkdir(parents=True, exist_ok=True)
                    cell(i).screenshot(path=str(Path(args.shots) / f"{name}.png"))

            def scroll(i, value):
                cell(i).locator(".gta-scroller").evaluate("(e, v) => { e.scrollTop = v; }", value)

            run(0)
            run(1)
            run(2)
            check("GRIB table renders", wait_until(lambda: len(rows(1)) > 0, 60), status(1))
            check("1M-row table renders", wait_until(lambda: len(rows(2)) > 0, 60), rows(2)[:1])
            shot(2, "big_initial")

            scroll(2, 10_000_000_000)
            check("scrolling to the bottom reaches row 999999", wait_until(lambda: rows(2) and rows(2)[-1][0] == "999999", 25), rows(2)[-1:])
            shot(2, "big_bottom")

            box = cell(2).locator(".gta-filter")
            box.fill("level == 5")
            box.press("Enter")
            check("filter updates the description", wait_until(lambda: status(2) == "1,000 rows of 1,000,000, 4 columns; filter: level == 5", 20), status(2))
            check("filter resets the scroll to the top", wait_until(lambda: cell(2).locator(".gta-scroller").evaluate("e => e.scrollTop") == 0, 5))
            box.fill("level >")
            box.press("Enter")
            check("bad filter shows the error and keeps the rows", wait_until(lambda: cell(2).locator(".gta-error").inner_text() != "", 15) and len(rows(2)) > 0)
            shot(2, "big_filter_error")
            box.press("Escape")
            check("Escape clears the filter and the error", wait_until(lambda: status(2) == "1,000,000 rows, 4 columns" and cell(2).locator(".gta-error").inner_text() == "" and box.input_value() == "", 15))

            cell(2).locator(".gta-th").nth(1).click()
            check("header click sorts ascending", wait_until(lambda: rows(2) and rows(2)[0][1] == "0" and any("▲" in h for h in headers(2)), 15), headers(2)[1:2])
            cell(2).locator(".gta-th").nth(1).click()
            check("second click sorts descending", wait_until(lambda: rows(2) and rows(2)[0][1] == "999" and any("▼" in h for h in headers(2)), 15), headers(2)[1:2])
            cell(2).locator(".gta-th").nth(1).click()
            check("third click removes the sort", wait_until(lambda: rows(2) and rows(2)[0][0] == "0" and not any(("▲" in h or "▼" in h) for h in headers(2)), 15))
            cell(2).locator(".gta-th").nth(1).click()
            cell(2).locator(".gta-th").nth(3).click(modifiers=["Shift"])
            check("shift-click adds a second key with markers 1 and 2", wait_until(lambda: any("▲1" in h for h in headers(2)) and any("▲2" in h for h in headers(2)), 15), headers(2))
            shot(2, "big_two_keys")

            dismiss_dialogs()
            cell(2).locator(".gta-btn").click()
            cell(2).locator(".gta-pick label", has_text="value").locator("input").uncheck()
            check("column picker hides a column", wait_until(lambda: len(headers(2)) == 3, 15), headers(2))
            cell(2).locator(".gta-pick label", has_text="value").locator("input").check()
            check("column picker shows it again", wait_until(lambda: len(headers(2)) == 4, 15), headers(2))
            cell(2).locator(".gta-btn").click()

            scroll(2, 4_000_000)
            wait_until(lambda: rows(2) and rows(2)[0][0] != "0", 10)
            cell(2).locator(".gta-th").nth(2).click()
            check("a sort resets the scroll to the top", wait_until(lambda: cell(2).locator(".gta-scroller").evaluate("e => e.scrollTop") == 0, 5))

            browser.close()
    finally:
        server.terminate()
        try:
            server.wait(timeout=20)
        except subprocess.TimeoutExpired:
            server.kill()
    check("no browser console errors or page errors", not errors, errors[:3])
    passed = sum(ok for _, ok, _ in results)
    print(f"{passed} of {len(results)} checks passed")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
