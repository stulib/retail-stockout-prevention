from scripts.build_deck_pdf import ROOT, build_html, count_pdf_pages, split_slides, strip_front_matter

DECK = """---
marp: true
style: |
  h1 { font-size: 40px; }
---

# Slide one

- a bullet

---

# Slide two

| a | b |
|---|---|
| 1 | 2 |

<p class="note">note</p>
"""


def test_strip_front_matter_removes_marp_header_only():
    body = strip_front_matter(DECK)
    assert "marp: true" not in body and body.lstrip().startswith("# Slide one")
    assert strip_front_matter("# no front matter\n") == "# no front matter\n"


def test_split_slides_on_exact_separator_lines_only():
    slides = split_slides(strip_front_matter(DECK))
    assert len(slides) == 2
    assert slides[0].strip().startswith("# Slide one") and slides[1].strip().startswith("# Slide two")
    assert split_slides("a\n---x\n--- \nb\n") == ["a\n---x\n--- \nb\n"]   # not exactly '---'


def test_build_html_wraps_slides_renders_tables_and_keeps_raw_html():
    html = build_html(split_slides(strip_front_matter(DECK)))
    assert html.count('<section class="slide">') == 2
    assert "<table>" in html and "<td>1</td>" in html
    assert '<p class="note">note</p>' in html
    assert "13.33in 7.5in" in html and "page-break-after: always" in html
    assert 'class="slide-number">1 / 2<' in html and 'class="slide-number">2 / 2<' in html


def test_count_pdf_pages_counts_page_objects_not_pages_tree():
    pdf = b"<< /Type /Pages /Count 2 >> << /Type /Page >> << /Type/Page /Parent 1 0 R >>"
    assert count_pdf_pages(pdf) == 2


def test_committed_deck_splits_into_expected_slide_count():
    deck = (ROOT / "deck/FreshMart_Stockout_Prevention.md").read_text()
    body = strip_front_matter(deck)
    assert len(split_slides(body)) == sum(1 for line in body.splitlines() if line == "---") + 1
