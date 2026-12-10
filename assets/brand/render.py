"""Render the README animations and title banner from the HTML scenes in this folder.

Usage: python3 assets/brand/render.py [scene ...]   (default: every scene and the title)
Needs Playwright's Chromium (`pip install playwright && playwright install chromium`) and ffmpeg.
"""

import argparse
import logging
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from playwright.sync_api import Page, ViewportSize, sync_playwright

log = logging.getLogger("render")

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
GIF_DIR = REPO / "assets" / "gifs"
TITLE_DIR = REPO / "docs" / "images"
SCENES = ("guardrail", "two-streams", "contract", "record-replay", "terminal-run")
FPS = 20
GIF_VIEWPORT = ViewportSize(width=960, height=540)
TITLE_VIEWPORT = ViewportSize(width=1280, height=320)


class Renderer:
    def __init__(self, page: Page) -> None:
        self.page = page

    def open(self, name: str, query: str) -> None:
        source = HERE / f"{name}.html"
        if not source.is_file():
            raise FileNotFoundError(f"no scene file {source}")
        self.page.goto(f"{source.as_uri()}?{query}")
        self.page.wait_for_function("window.__ready === true")

    def gif(self, name: str) -> Path:
        self.open(name, "drive=1")
        duration = self.page.evaluate("window.__duration")
        frames = round(duration * FPS)
        out = GIF_DIR / f"{name}.gif"
        with tempfile.TemporaryDirectory() as tmp:
            for i in range(frames):
                self.page.evaluate("t => window.render(t)", i / FPS)
                self.page.screenshot(path=f"{tmp}/f{i:04d}.png")
            log.info("scene=%s frames=%d, encoding", name, frames)
            palette = f"{tmp}/palette.png"
            pattern = f"{tmp}/f%04d.png"
            subprocess.run(
                [
                    "ffmpeg",
                    "-v",
                    "error",
                    "-y",
                    "-framerate",
                    str(FPS),
                    "-i",
                    pattern,
                    "-vf",
                    "palettegen=max_colors=96:stats_mode=full",
                    palette,
                ],
                check=True,
            )
            subprocess.run(
                [
                    "ffmpeg",
                    "-v",
                    "error",
                    "-y",
                    "-framerate",
                    str(FPS),
                    "-i",
                    pattern,
                    "-i",
                    palette,
                    "-lavfi",
                    "paletteuse=dither=none:diff_mode=rectangle",
                    "-loop",
                    "0",
                    str(out),
                ],
                check=True,
            )
        return out

    def title(self) -> list[Path]:
        outs = []
        for theme in ("paper", "enamel"):
            self.open("title", f"drive=1&theme={theme}")
            out = TITLE_DIR / f"title-{theme}.png"
            self.page.locator("body").screenshot(path=str(out))
            outs.append(out)
        return outs


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "scenes", nargs="*", help=f"any of {', '.join([*SCENES, 'title'])}"
    )
    scenes = parser.parse_args().scenes or [*SCENES, "title"]
    unknown = sorted(set(scenes) - {*SCENES, "title"})
    if unknown:
        parser.error(f"unknown scene(s) {unknown}; choose from {[*SCENES, 'title']}")
    if shutil.which("ffmpeg") is None:
        log.error("ffmpeg not found on PATH")
        return 1
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        gif_page = browser.new_page(viewport=GIF_VIEWPORT)
        title_page = browser.new_page(viewport=TITLE_VIEWPORT, device_scale_factor=2)
        for name in scenes:
            written = (
                Renderer(title_page).title()
                if name == "title"
                else [Renderer(gif_page).gif(name)]
            )
            for path in written:
                log.info(
                    "wrote %s (%d KiB)",
                    path.relative_to(REPO),
                    path.stat().st_size // 1024,
                )
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
