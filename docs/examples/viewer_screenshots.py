"""The screenshots of docs/browsing.md: docs/images/viewer_*.png, taken from the real viewers.

    pip install 'gribtoarrow[tui,notebook]' marimo playwright      # and Google Chrome
    python docs/examples/viewer_screenshots.py tests/ecmwfaifs0h.grib

The terminal viewer is driven by Textual's test pilot, the notebook widget runs in a marimo notebook in Chrome.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

import gribtoarrow
from gribtoarrow import TableView
from gribtoarrow._browse import BrowserApp

OUT = Path(__file__).resolve().parents[1] / "images"
COLUMNS = ["shortName", "step", "level", "typeOfLevel", "datetime", "Latitudes", "Longitudes", "Values"]
FILTER = "shortName == '2t' and Values > 300"
PORT = 27183

NOTEBOOK = """
import marimo
app = marimo.App(width="medium")

@app.cell
def _():
    import gribtoarrow
    ds = gribtoarrow.open({path!r}).where(shortName="2t")
    gribtoarrow.table_widget(ds, columns={columns!r}, filter="Values > 300", sort=[("Values", "descending")], page_rows=12)
    return

if __name__ == "__main__":
    app.run()
"""


async def terminal(path: str) -> dict[str, str]:
    view = TableView(gribtoarrow.open(path).where(shortName="2t").to_table()).select_columns(COLUMNS)
    shots = {}
    app = BrowserApp(view.filtered(FILTER).sorted("Values", descending=True))
    async with app.run_test(size=(124, 26)) as pilot:
        await pilot.pause()
        await app.workers.wait_for_complete()
        await pilot.pause()
        shots["viewer_terminal"] = app.export_screenshot(title="gribtoarrow view")
        await pilot.press("c")
        await pilot.pause()
        shots["viewer_columns"] = app.export_screenshot(title="gribtoarrow view")
    return shots


def main(path: str) -> None:
    path = str(Path(path).resolve())
    shots = asyncio.run(terminal(path))
    with tempfile.TemporaryDirectory() as tmp, sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome")
        for name, svg in shots.items():
            page = browser.new_page(viewport={"width": 1500, "height": 900}, device_scale_factor=1.5)
            page.set_content(f"<body style='margin:0;width:1200px'>{svg}</body>")
            page.wait_for_timeout(500)
            page.locator("svg").first.screenshot(path=OUT / f"{name}.png", omit_background=True)
        notebook = Path(tmp) / "viewer.py"
        notebook.write_text(NOTEBOOK.format(path=path, columns=["shortName", "level", "datetime", "Latitudes", "Longitudes", "Values"]))
        server = subprocess.Popen(
            [sys.executable, "-m", "marimo", "run", str(notebook), "--headless", "--no-token", "--port", str(PORT)]
        )
        try:
            url = f"http://127.0.0.1:{PORT}"
            for _ in range(60):
                try:
                    urllib.request.urlopen(url)
                    break
                except OSError:
                    time.sleep(0.5)
            page = browser.new_page(viewport={"width": 1240, "height": 700}, device_scale_factor=1.5)
            page.goto(url)
            widget = page.locator("marimo-anywidget").first
            widget.wait_for(state="attached", timeout=20_000)  # the host has no box, its content does
            page.wait_for_timeout(3000)
            page.screenshot(path=OUT / "viewer_notebook.png", clip={"x": 70, "y": 30, "width": 1100, "height": 405})
        finally:
            server.terminate()
        browser.close()


if __name__ == "__main__":
    main(sys.argv[1])
