"""Build deck/FreshMart_Stockout_Prevention.pdf from the rendered Markdown deck without npm.

Strips the Marp front matter, splits slides on lines that are exactly `---`, renders each slide with mistune
(table plugin, raw HTML kept), wraps it in a print-styled <section>, and prints the HTML with headless Chrome.
An alternative is `npx @marp-team/marp-cli deck/FreshMart_Stockout_Prevention.md --pdf`.
"""
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import mistune

ROOT = Path(__file__).resolve().parents[1]
DECK_MD = ROOT / "deck/FreshMart_Stockout_Prevention.md"
DECK_PDF = ROOT / "deck/FreshMart_Stockout_Prevention.pdf"
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"

CSS = """
@page { size: 13.33in 7.5in; margin: 0; }
* { box-sizing: border-box; }
html, body { margin: 0; padding: 0; }
body { font-family: "Helvetica Neue", Helvetica, Arial, sans-serif; color: #1b1b1b; }
section.slide { position: relative; width: 13.33in; height: 7.5in; padding: 0.5in 0.7in 0.6in; overflow: hidden;
  font-size: 22px; line-height: 1.3; page-break-after: always; break-after: page; }
section.slide:last-of-type { page-break-after: auto; break-after: auto; }
h1 { font-size: 40px; line-height: 1.15; margin: 0 0 0.25in; color: #1b3139; }
h3 { font-size: 26px; margin: 0 0 0.2in; color: #555; font-weight: 600; }
ul, ol { margin: 0.1in 0; padding-left: 1.2em; }
li { margin: 0.06in 0; }
table { border-collapse: collapse; font-size: 18px; margin: 0.12in 0; width: 100%; }
th, td { border: 1px solid #999; padding: 4px 8px; text-align: left; vertical-align: top; }
th { background: #eef1f3; }
code { font-size: 0.9em; background: #f3f3f3; padding: 0 3px; }
.note { font-size: 16px; color: #555; }
.slide-number { position: absolute; right: 0.5in; bottom: 0.25in; font-size: 14px; color: #777; }
"""


def strip_front_matter(md: str) -> str:
    """Remove a leading `---` ... `---` YAML block (the Marp header); leave other text unchanged."""
    lines = md.splitlines(keepends=True)
    if not lines or lines[0].rstrip("\n") != "---":
        return md
    for i in range(1, len(lines)):
        if lines[i].rstrip("\n") == "---":
            return "".join(lines[i + 1:])
    return md


def split_slides(body: str) -> list[str]:
    """Split on lines that are exactly `---`."""
    return re.split(r"(?m)^---\n", body if body.endswith("\n") else body + "\n") if body else []


def build_html(slides: list[str]) -> str:
    md = mistune.create_markdown(escape=False, plugins=["table"])
    n = len(slides)
    sections = [f'<section class="slide">\n{md(s)}\n<div class="slide-number">{i} / {n}</div>\n</section>'
                for i, s in enumerate(slides, 1)]
    return ('<!DOCTYPE html>\n<html><head><meta charset="utf-8"><title>FreshMart Stockout Prevention</title>'
            f"<style>{CSS}</style></head><body>\n" + "\n".join(sections) + "\n</body></html>\n")


def count_pdf_pages(pdf: bytes) -> int:
    """Count page objects (`/Type /Page`, not `/Type /Pages`)."""
    return len(re.findall(rb"/Type\s*/Page(?![a-zA-Z])", pdf))


def print_pdf(html_path: Path, pdf_path: Path) -> None:
    for headless in ("--headless=new", "--headless"):
        cmd = [CHROME, headless, "--disable-gpu", "--no-pdf-header-footer", f"--print-to-pdf={pdf_path}",
               html_path.as_uri()]
        if subprocess.run(cmd, capture_output=True, timeout=180).returncode == 0 and pdf_path.exists():
            return
    raise RuntimeError("headless Chrome failed to print the deck")


def main() -> int:
    slides = split_slides(strip_front_matter(DECK_MD.read_text()))
    with tempfile.TemporaryDirectory() as tmp:
        html_path = Path(tmp) / "deck.html"
        html_path.write_text(build_html(slides))
        print_pdf(html_path, DECK_PDF)
    pages = count_pdf_pages(DECK_PDF.read_bytes())
    print(f"wrote {DECK_PDF.relative_to(ROOT)}: {pages} pages, {len(slides)} slides, {DECK_PDF.stat().st_size:,} bytes")
    return 0 if pages == len(slides) else 1


if __name__ == "__main__":
    sys.exit(main())
