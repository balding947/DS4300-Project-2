"""Build the final report deck on the course's slide template, from the evidence the pipeline generated.

    python report/build_report.py

Reads   report/template/DS4300_Project2_Report_Template.pptx  (the instructor's template, kept unchanged)
        docs/generated/*.json, docs/generated/pipeline_run_timings.csv, docker-compose.yml
Writes  report/DS4300_Project2_Bluebikes_ELT.pptx
        report/DS4300_Project2_Bluebikes_ELT.pdf     (when LibreOffice is installed)
        docs/generated/business_answers.md            (answers computed from the query results)

The template's own slides are filled in place, as its instructions ask: the step labels, slide titles, box
headings, header band and footer stay; the guidance text in each dashed box is replaced with content and
the box becomes a solid card; the instructions slide is deleted. A step that needs more room gets an extra
slide with the same step label, and the appendix opens with a table of contents. Every number is read from
the evidence files, so re-running the pipeline and then this script refreshes the deck.
"""
from __future__ import annotations

import copy
import csv
import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from lxml import etree
from PIL import ImageFont
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION, XL_TICK_LABEL_POSITION
from pptx.enum.dml import MSO_LINE_DASH_STYLE
from pptx.enum.shapes import MSO_SHAPE, PP_PLACEHOLDER
from pptx.enum.text import MSO_ANCHOR, MSO_AUTO_SIZE, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "docs" / "generated"
TEMPLATE = ROOT / "report" / "template" / "DS4300_Project2_Report_Template.pptx"
OUT = ROOT / "report" / "DS4300_Project2_Bluebikes_ELT.pptx"

AUTHORS = ["Oscar Peng"]          # add your teammate here if you worked in a pair
REPORT_DATE = "December 14, 2026"
CONTEXT = "Bike share (Boston)"   # the dataset option's context, as on the template's title slide
DATASET_PAIR = "1, Bluebikes trip history, Bluebikes GBFS feed (station_information.json)"
BQ1 = ("How much does wet or extreme weather reduce Bluebikes demand, and which municipalities lose the most "
       "rides per dock on wet days compared with dry days?")
BQ2 = ("On good riding days (dry, high of 65–89 °F), which stations are under the most pressure — highest "
       "turnover per dock and largest net imbalance between departures and arrivals relative to capacity — "
       "and should be prioritized for rebalancing or dock expansion?")

# ----------------------------------------------------------------------------- the template's palette
NAVY = RGBColor(0x1F, 0x3A, 0x5F)        # accent 1: slide titles
STEEL = RGBColor(0x3D, 0x5A, 0x80)       # accent 2: step labels
RED = RGBColor(0xC6, 0x28, 0x28)         # accent 3
INK = RGBColor(0x1A, 0x1F, 0x2B)         # accent 4: box headings and body text
SLATE = RGBColor(0x3A, 0x42, 0x50)       # accent 6
GRAY = RGBColor(0x5B, 0x64, 0x72)        # theme text colour, used for secondary text
PALE = RGBColor(0xE3, 0xE7, 0xED)        # accent 5: table headers and diagram boxes
LINE = RGBColor(0xB5, 0xB9, 0xBD)        # table borders
CARD_LINE = RGBColor(0xC9, 0xCE, 0xD6)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
SKY = RGBColor(0x9D, 0xB0, 0xC8)         # light tint of accent 2, for a second chart series
FONT, MONO = "Arial", "Courier New"
NBSP = "\u00a0"   # a no-break space: the line never wraps there
L, R, C = PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.CENTER

# One-line purpose of each saved query, and the lines of its SQL quoted on the Step 7 slide. Each excerpt
# entry names lines that must exist in the saved SQL (matched by substring), so the slide quotes real SQL.
QUERY_NOTES = {
    "bq1_ridership_by_precip": ("trips per day by rain category vs. dry days, same month",
                                [["ON b.trip_month = d.trip_month", "AND b.day_type = d.day_type"],
                                 ["AS pct_vs_dry_same_month"]]),
    "bq1_ridership_by_temperature": ("dry days by daily high vs. 65–89 °F days, same month",
                                     [["WHERE temp_band IN ('Pleasant (65-79F)', 'Warm (80-89F)')"]]),
    "bq1_hot_days_vs_expected": ("each dry 90 °F+ day vs. its same-month expectation",
                                 [["AS pct_vs_expected"]]),
    "bq1_region_weather_sensitivity": ("wet vs. dry departures per dock, by municipality",
                                       [["GROUP BY region_name, trip_month, day_type"],
                                        ["AS pct_change_wet_vs_dry"]]),
    "bq2_station_turnover_good_days": ("top 15 stations by dock turnover, good days",
                                       [["WHERE is_good_riding_day", "HAVING COUNT(*) >="], ["AS turnover_rank"]]),
    "bq2_rebalancing_hotspots_good_days": ("top 15 net inflow/outflow per dock, good days",
                                           [["AS net_flow_per_dock"], ["AS imbalance_rank"]]),
}
STEP_LABELS = {"pipeline.preflight": "check Floci, credentials, bucket",
               "pipeline.step2_bootstrap_sources": "bootstrap PostgreSQL + MongoDB",
               "pipeline.step3_extract_load": "extract sources to S3 bronze",
               "pipeline.step4_clean": "clean with Spark → Iceberg silver",
               "pipeline.step5_integrate": "integrate → Iceberg gold",
               "pipeline.step6_validate": "validate counts, keys, traces",
               "pipeline.step7_serve": "Glue catalog + Athena saved queries"}
NUMBER_WORDS = {2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven", 8: "eight", 9: "nine", 10: "ten"}
# A Bluebikes station code starts with a letter for its municipality. GBFS gives no region_id to the
# stations of these three (checked against the station names in the feed).
CODE_LETTER_TOWNS = {"T": "Salem", "F": "Medford", "G": "Malden"}


# ----------------------------------------------------------------------------- data loading and formatting
def load(name: str):
    return json.loads((GEN / name).read_text(encoding="utf-8"))


def f(x) -> float:
    return float(x) if x not in (None, "") else 0.0


def n(x) -> str:
    return f"{int(round(f(x))):,}"


def half_up(v: float, digits: int) -> str:
    """Round half away from zero, like SQL ROUND (Python's own rounding sends 34.5 to 34)."""
    q = Decimal(1).scaleb(-digits)
    return str(Decimal(str(abs(v))).quantize(q, rounding=ROUND_HALF_UP))


def pct(x, digits=0) -> str:
    v = f(x)
    return f"{'+' if v > 0 else '−' if v < 0 else ''}{half_up(v, digits)}%"


def signed(x, digits=0) -> str:
    """+38 / −19 with a real minus sign."""
    v = f(x)
    return f"{'+' if v > 0 else '−' if v < 0 else ''}{half_up(v, digits)}"


def short_name(name: str) -> str:
    """'Government Center - Cambridge St at Court St' -> 'Government Center' (display only)."""
    return name.split(" - ")[0].strip()


def on_mass_ave(name: str) -> bool:
    low = name.lower()
    return "mass ave" in low or "massachusetts ave" in low


def clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def and_list(items: list[str]) -> str:
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def size_txt(b: int) -> str:
    if b >= 1_000_000:
        return f"{b / 1e6:.1f} MB"
    return f"{b / 1e3:.0f} KB" if b >= 1_000 else f"{b} B"


def condense(line: str) -> str:
    """Keep a SQL line's indentation but collapse the alignment padding inside it."""
    body = line.rstrip()
    indent = len(body) - len(body.lstrip(" "))
    return " " * indent + re.sub(r" {2,}", " ", body.lstrip(" "))


# ----------------------------------------------------------------------------- measuring text
# Line breaks are estimated from the fonts' real glyph widths (PowerPoint and LibreOffice both set the deck in
# Arial and Courier New), so text can be placed below text and the build warns when a box would overflow.
FONT_FILES = {("Arial", False): ("arial.ttf", "Arial.ttf", "LiberationSans-Regular.ttf"),
              ("Arial", True): ("arialbd.ttf", "Arial Bold.ttf", "LiberationSans-Bold.ttf"),
              ("Courier New", False): ("cour.ttf", "Courier New.ttf", "LiberationMono-Regular.ttf"),
              ("Courier New", True): ("courbd.ttf", "Courier New Bold.ttf", "LiberationMono-Bold.ttf")}
FONT_DIRS = (Path(os.environ.get("WINDIR", r"C:\Windows")) / "Fonts", Path("/Library/Fonts"),
             Path("/System/Library/Fonts/Supplemental"), Path("/usr/share/fonts/truetype/msttcorefonts"),
             Path("/usr/share/fonts/truetype/liberation"))
_FONTS: dict = {}
WARNINGS: list[str] = []
CELL_X, CELL_Y = 0.08, 0.03          # table cell margins, inches


def _font(name: str, bold: bool):
    key = ("Courier New" if name == "Courier New" else "Arial", bool(bold))
    if key not in _FONTS:
        found = next((d / fn for d in FONT_DIRS for fn in FONT_FILES[key] if (d / fn).exists()), None)
        _FONTS[key] = ImageFont.truetype(str(found), 100) if found else None
    return _FONTS[key]


def text_w(text: str, size: float, font="Arial", bold=False) -> float:
    """Width of a run of text in inches (an average glyph width if the font file is not installed)."""
    fnt = _font(font, bold)
    if fnt is None:
        return len(text) * size * (0.6 if font == "Courier New" else 0.55 if bold else 0.5) / 72
    return fnt.getlength(text) * size / 7200


def n_lines(runs, width: float, first: float | None = None) -> int:
    """Lines a paragraph wraps to in a box `width` inches wide (`first`: the first line's width, if different);
    runs = [(text, size, font, bold)]. Breaks at spaces, as PowerPoint and LibreOffice do."""
    text, styles = "", []
    for t, size, font, bold in runs:
        text += t
        styles += [(size, font, bold)] * len(t)
    if not text:
        return 1
    lead = len(text) - len(text.lstrip(" "))          # indentation counts on the first line
    lines, cap, i = 1, (first if first is not None else width), lead
    cur = text_w(" " * lead, *styles[0]) if lead else 0.0
    for word in text[lead:].split(" "):
        j, w, k = i + len(word), 0.0, i
        while k < j:                                   # measure the word one style at a time
            m = k
            while m < j and styles[m] == styles[k]:
                m += 1
            w += text_w(text[k:m], *styles[k])
            k = m
        space = text_w(" ", *styles[i - 1]) if i > lead else 0.0
        if i > lead and cur + space + w > cap:
            lines, cur, cap = lines + 1, w, width
        else:
            cur += space + w
        while cur > cap:                               # a word longer than the line breaks anywhere
            lines, cur, cap = lines + 1, cur - cap, width
        i = j + 1
    return lines


def runs_of(v, size, font="Arial", bold=False) -> list:
    """A text value (a string, a (text, options) pair or a list of them) as [(text, size, font, bold)]."""
    out = []
    for it in (v if isinstance(v, list) else [v]):
        text, o = it if isinstance(it, tuple) else (str(it), {})
        out.append((str(text), o.get("size", size), o.get("font", font), o.get("bold", bold)))
    return out


def code_lines(text: str, per: int) -> tuple[int, int]:
    """Lines a monospace code line wraps to at `per` characters, with wrapped parts indented 4 characters
    past the line's own indentation; returns (lines, that hanging indent in characters)."""
    lead = len(text) - len(text.lstrip(" "))
    hang = min(lead + 4, per // 2)
    lines, col = 1, lead
    for k, word in enumerate(text.strip().split(" ")):
        need = len(word) + (1 if k else 0)
        if k and col + need > per:
            lines, col = lines + 1, hang + len(word)
        else:
            col += need
        while col > per:
            lines, col = lines + 1, hang + col - per
    return lines, hang


def cell_text(v) -> str:
    return "".join(t if isinstance(t, str) else t[0] for t in v) if isinstance(v, list) else str(v)


def row_heights(rows, col_w, size, row_h, fonts=None, bold=False) -> list[float]:
    """Estimated height of each table row: its tallest cell, and at least row_h."""
    out = []
    for row in rows:
        lines = max(n_lines(runs_of(v, size, fonts[j] if fonts and fonts[j] else "Arial", bold), w - 2 * CELL_X)
                    for j, (v, w) in enumerate(zip(row, col_w)))
        out.append(max(row_h, lines * round(size * 1.15, 1) / 72 + 2 * CELL_Y + 0.01))
    return out


def table_height(rows, col_w, size, row_h, fonts=None) -> float:
    """Estimated height of table rows (the header row is not included)."""
    return sum(row_heights(rows, col_w, size, row_h, fonts))


def pages(rows, col_w, size, row_h, avail, header=None, fonts=None):
    """Split table rows into chunks whose estimated height, header row included, fits `avail` inches,
    with the rows spread evenly over the chunks rather than leaving a short last one."""
    head = row_heights([header], col_w, size, row_h, fonts, bold=True)[0] if header else row_h
    heights = row_heights(rows, col_w, size, row_h, fonts)

    def split(limit):
        out, cur, used = [], [], head
        for row, rh in zip(rows, heights):
            if cur and used + rh > limit:
                out.append(cur)
                cur, used = [], head
            cur.append(row)
            used += rh
        return out + ([cur] if cur else [])
    chunks = split(avail)
    if len(chunks) > 1:                                # try an even share per chunk, plus one row of slack
        even = split(min(avail, head + sum(heights) / len(chunks) + max(heights)))
        if len(even) == len(chunks):
            chunks = even
    return chunks


class Data:
    def __init__(self):
        self.baseline = load("step2_baseline_counts.json")
        self.bronze = load("step3_extract_load.json")
        self.clean = load("step4_cleaning_report.json")
        self.integ = load("step5_integration_report.json")
        self.valid = load("step6_validation_report.json")
        self.serve = load("step7_query_results.json")
        self.timings = list(csv.DictReader(open(GEN / "pipeline_run_timings.csv", encoding="utf-8"))) \
            if (GEN / "pipeline_run_timings.csv").exists() else []
        self.queries = {q["name"]: [dict(zip(q["headers"], r)) for r in q["rows"]] for q in self.serve["queries"]}
        self.on_floci = bool(self.serve.get("endpoint"))   # AWS services emulated locally by Floci
        self.bucket = self.bronze["manifests"][0]["s3_prefix"].split("/")[2]   # s3://<bucket>/raw/...
        self.compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")

    @property
    def engine_note(self) -> str:
        return ("Results: Athena on Floci (local AWS emulator) · Glue database bluebikes_gold"
                if self.on_floci else "Results: Amazon Athena · Glue database bluebikes_gold")

    def query(self, name):
        return self.queries[name]


# ----------------------------------------------------------------------------- text, tables, charts
@dataclass
class P:
    """A paragraph. Runs are strings or (text, options) pairs; options: font size bold italic color link."""
    runs: list
    bullet: bool = False
    level: int = 0
    size: float | None = None
    color: RGBColor | None = None
    bold: bool | None = None
    italic: bool | None = None
    font: str | None = None
    before: float | None = None
    align: PP_ALIGN | None = None
    line: float | None = None
    hang: float | None = None          # hanging indent (inches) for the wrapped part of a line


def para(*runs, **kw) -> P:
    return P(list(runs), **kw)


def bullet(*runs, **kw) -> P:
    return P(list(runs), bullet=True, **kw)


def B(text: str, **o):
    return (text, {"bold": True, **o})


def M(text: str, size: float | None = None, **o):
    """A monospace run."""
    return (text, {"font": MONO, **({"size": size} if size else {}), **o})


def set_bullet(p, level=0):
    pPr = p._p.get_or_add_pPr()
    pPr.set("marL", str(int(Inches(0.17 + 0.2 * level))))
    pPr.set("indent", str(-int(Inches(0.17))))
    for tag in ("a:buClrTx", "a:buClr", "a:buSzTx", "a:buSzPct", "a:buFontTx", "a:buFont", "a:buNone",
                "a:buAutoNum", "a:buChar"):
        for el in pPr.findall(qn(tag)):
            pPr.remove(el)
    anchor = next((el for el in pPr if el.tag in (qn("a:tabLst"), qn("a:defRPr"), qn("a:extLst"))), None)
    clr = etree.Element(qn("a:buClr"))
    etree.SubElement(clr, qn("a:srgbClr")).set("val", str(GRAY))
    size = etree.Element(qn("a:buSzPct"))
    size.set("val", "100000")
    font = etree.Element(qn("a:buFont"))
    font.set("typeface", FONT)
    char = etree.Element(qn("a:buChar"))
    char.set("char", "•" if level == 0 else "–")
    for el in (clr, size, font, char):
        if anchor is not None:
            anchor.addprevious(el)
        else:
            pPr.append(el)


def write_paras(tf, paras, size=12, color=INK, bold=False, italic=False, font=FONT, align=L, line=1.3, before=4):
    for i, spec in enumerate(paras if isinstance(paras, list) else [paras]):
        if not isinstance(spec, P):
            spec = P(spec if isinstance(spec, list) else [spec])
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        psize = spec.size or size
        p.alignment = spec.align if spec.align is not None else align
        p.line_spacing = Pt(round(psize * (spec.line or line), 1))
        if i:
            p.space_before = Pt(spec.before if spec.before is not None else before)
        for run in spec.runs:
            text, o = (run, {}) if isinstance(run, str) else run
            r = p.add_run()
            r.text = text
            fnt = r.font
            fnt.name = o.get("font", spec.font or font)
            fnt.size = Pt(o.get("size", psize))
            fnt.bold = o.get("bold", bold if spec.bold is None else spec.bold)
            fnt.italic = o.get("italic", italic if spec.italic is None else spec.italic)
            fnt.color.rgb = o.get("color", spec.color or color)
            if o.get("link"):
                r.hyperlink.address = o["link"]
        if spec.bullet:
            set_bullet(p, spec.level)
        elif spec.hang:
            pPr = p._p.get_or_add_pPr()
            pPr.set("marL", str(int(Inches(spec.hang))))
            pPr.set("indent", str(-int(Inches(spec.hang))))


def as_paras(paras) -> list[P]:
    return [s if isinstance(s, P) else P(s if isinstance(s, list) else [s])
            for s in (paras if isinstance(paras, list) else [paras])]


def paras_h(paras, width, size=12, line=1.3, before=4, font=FONT, bold=False, **_) -> float:
    """Estimated height of paragraphs that write_paras sets with the same options."""
    total = 0.0
    for i, spec in enumerate(as_paras(paras)):
        psize = spec.size or size
        runs = runs_of(spec.runs, psize, spec.font or font, bold if spec.bold is None else spec.bold)
        if spec.bullet:                                # every line starts after the bullet's indent
            lines = n_lines(runs, width - 0.17 - 0.2 * spec.level)
        else:                                          # a hanging indent shortens only the wrapped lines
            lines = n_lines(runs, width - (spec.hang or 0.0), first=width)
        total += lines * round(psize * (spec.line or line), 1) / 72
        if i:
            total += (spec.before if spec.before is not None else before) / 72
    return total


def warn(slide, msg: str):
    title = slide.shapes.title
    WARNINGS.append(f"[{title.text_frame.text if title is not None else 'title slide'}] {msg}")


def add_text(slide, x, y, w, h, paras, anchor=MSO_ANCHOR.TOP, **kw):
    """A text box with no insets; warns when its paragraphs are estimated not to fit."""
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    tf.auto_size = MSO_AUTO_SIZE.NONE
    tf.vertical_anchor = anchor
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    write_paras(tf, paras, **kw)
    need = paras_h(paras, w, **kw)
    if need > h + 0.02:
        first = "".join(r if isinstance(r, str) else r[0] for r in as_paras(paras)[0].runs)
        warn(slide, f"text needs {need:.2f} in but its box is {h:.2f} in: {first[:48]!r}")
    return box


def style_card(shape):
    """The template's dashed placeholder box, made a solid card."""
    shape.fill.solid()
    shape.fill.fore_color.rgb = WHITE
    shape.line.color.rgb = CARD_LINE
    shape.line.width = Pt(0.75)
    shape.line.dash_style = MSO_LINE_DASH_STYLE.SOLID


def add_card(slide, x, y, w, h, heading=None):
    """A card like the template's boxes; returns its content area (x, y, w, h)."""
    shp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    shp.adjustments[0] = 0.0136
    style_card(shp)
    shp.shadow.inherit = False
    if heading:
        add_text(slide, x + 0.22, y + 0.2, w - 0.44, 0.3, heading, size=14, bold=True, line=1.2)
        return x + 0.22, y + 0.55, w - 0.44, h - 0.69
    return x + 0.22, y + 0.2, w - 0.44, h - 0.4


def add_panel(slide, x, y, w, h, paras, fill=PALE, radius=0.08, inset=0.1, anchor=MSO_ANCHOR.MIDDLE, **kw):
    shp = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    shp.adjustments[0] = radius
    shp.fill.solid()
    shp.fill.fore_color.rgb = fill
    shp.line.fill.background()
    shp.shadow.inherit = False
    tf = shp.text_frame
    tf.word_wrap = True
    tf.auto_size = MSO_AUTO_SIZE.NONE
    tf.vertical_anchor = anchor
    tf.margin_left = tf.margin_right = Inches(inset)
    tf.margin_top = tf.margin_bottom = Inches(0.03)
    write_paras(tf, paras, **kw)
    return shp


def set_cell_border(cell, color=LINE, width=Pt(1)):
    tcPr = cell._tc.get_or_add_tcPr()
    for tag in ("a:lnL", "a:lnR", "a:lnT", "a:lnB"):
        for el in tcPr.findall(qn(tag)):
            tcPr.remove(el)
    for idx, tag in enumerate(("a:lnL", "a:lnR", "a:lnT", "a:lnB")):   # borders come before the cell fill
        ln = etree.Element(qn(tag), w=str(int(width)), cap="flat", cmpd="sng", algn="ctr")
        etree.SubElement(etree.SubElement(ln, qn("a:solidFill")), qn("a:srgbClr")).set("val", str(color))
        etree.SubElement(ln, qn("a:prstDash")).set("val", "solid")
        tcPr.insert(idx, ln)


def add_table(slide, x, y, col_w, header, rows, size=11, row_h=0.3, align=None, fonts=None, bold_col0=False,
              head_h=None, max_h=None) -> float:
    """A table styled like the template's: pale header row, white body, thin grey borders, Arial.
    Returns the table's estimated height (rows grow to fit their text) and warns when it exceeds max_h."""
    head_h = head_h or row_h
    gf = slide.shapes.add_table(len(rows) + 1, len(col_w), Inches(x), Inches(y), Inches(sum(col_w)),
                                Inches(head_h + row_h * len(rows)))
    tbl = gf.table
    tblPr = tbl._tbl.tblPr
    for attr in ("firstRow", "bandRow"):
        tblPr.attrib.pop(attr, None)
    style_id = tblPr.find(qn("a:tableStyleId"))
    if style_id is not None:
        tblPr.remove(style_id)
    for j, cw in enumerate(col_w):
        tbl.columns[j].width = Inches(cw)
    for i, row in enumerate([header] + rows):
        tbl.rows[i].height = Inches(head_h if i == 0 else row_h)
        for j, val in enumerate(row):
            cell = tbl.cell(i, j)
            cell.margin_left = cell.margin_right = Inches(CELL_X)
            cell.margin_top = cell.margin_bottom = Inches(CELL_Y)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            cell.fill.solid()
            cell.fill.fore_color.rgb = PALE if i == 0 else WHITE
            set_cell_border(cell)
            p = cell.text_frame.paragraphs[0]
            cell.text_frame.word_wrap = True
            p.alignment = align[j] if align else L
            p.line_spacing = Pt(round(size * 1.15, 1))
            for text, o in (val if isinstance(val, list) else [(str(val), {})]):
                if not text:
                    continue
                r = p.add_run()
                r.text = text
                fnt = r.font
                fnt.name = o.get("font", fonts[j] if fonts and fonts[j] else FONT)
                fnt.size = Pt(o.get("size", size))
                fnt.bold = o.get("bold", i == 0 or (bold_col0 and j == 0))
                fnt.italic = o.get("italic", False)
                fnt.color.rgb = o.get("color", INK)
            # the end-of-paragraph mark sets an empty cell's line height, which otherwise defaults to 18 pt
            p._p.get_or_add_endParaRPr().set("sz", str(int(size * 100)))
            runs = runs_of(val, size, fonts[j] if fonts and fonts[j] else FONT, i == 0 or (bold_col0 and j == 0))
            wide, word = max(((text_w(wd, sz, fn, bd), wd) for t, sz, fn, bd in runs for wd in re.split(r"[\s-]+", t)
                              if wd), default=(0.0, ""))
            if wide > col_w[j] - 2 * CELL_X:
                warn(slide, f"{word!r} is wider than its {col_w[j]:.2f} in column, so it breaks mid-word")
    est = (row_heights([header], col_w, size, head_h, fonts, bold=True)[0]
           + table_height(rows, col_w, size, row_h, fonts))
    if max_h is not None and est > max_h + 0.02:
        warn(slide, f"table needs {est:.2f} in but has {max_h:.2f} in: {cell_text(header[0])!r} ...")
    return est


def style_chart(chart, legend=False, num_fmt="#,##0", size=10):
    chart.font.name = FONT
    chart.font.size = Pt(size)
    chart.font.color.rgb = INK
    chart.has_title = False
    chart.has_legend = legend
    if legend:
        chart.legend.position = XL_LEGEND_POSITION.TOP
        chart.legend.include_in_layout = False
        chart.legend.font.size = Pt(size)
    plot = chart.plots[0]
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format, dl.number_format_is_linked = num_fmt, False
    dl.font.size, dl.font.color.rgb = Pt(size), INK
    va = chart.value_axis
    va.has_major_gridlines = True
    va.major_gridlines.format.line.color.rgb = PALE
    va.format.line.fill.background()
    va.tick_labels.font.size, va.tick_labels.font.color.rgb = Pt(size - 1), GRAY
    va.tick_labels.number_format, va.tick_labels.number_format_is_linked = num_fmt, False
    ca = chart.category_axis
    ca.tick_labels.font.size, ca.tick_labels.font.color.rgb = Pt(size), INK
    ca.format.line.color.rgb = LINE
    ca.has_major_gridlines = False
    return plot


def hide_value_axis(chart):
    chart.value_axis.visible = False
    chart.value_axis.has_major_gridlines = False


def color_points(series, colors):
    """Color bars one by one. Each <c:dPt> also gets invertIfNegative=0: without it LibreOffice draws
    negative bars as positive ones (absolute values) when it exports the PDF."""
    for idx, col in enumerate(colors):
        pt = series.points[idx]
        pt.format.fill.solid()
        pt.format.fill.fore_color.rgb = col
    for dpt in series._element.findall(qn("c:dPt")):
        if dpt.find(qn("c:invertIfNegative")) is None:
            inv = etree.Element(qn("c:invertIfNegative"))
            inv.set("val", "0")
            dpt.find(qn("c:idx")).addnext(inv)


# ----------------------------------------------------------------------------- the template
class Template:
    """The instructor's deck: its slides, found by position, and their shapes, found by name."""

    def __init__(self, path: Path):
        self.prs = Presentation(str(path))
        self.slides = list(self.prs.slides)

    def __getitem__(self, i):
        return self.slides[i]

    @staticmethod
    def shape(slide, name):
        for shp in slide.shapes:
            if shp.name == name:
                return shp
        raise KeyError(f"shape {name!r} is not on the slide: has the template changed?")

    @staticmethod
    def remove(*shapes):
        for shp in shapes:
            shp._element.getparent().remove(shp._element)

    @staticmethod
    def geom(shp):
        return tuple(Emu(v or 0).inches for v in (shp.left, shp.top, shp.width, shp.height))

    @staticmethod
    def move(shp, x=None, y=None, w=None, h=None):
        if x is not None:
            shp.left = Inches(x)
        if y is not None:
            shp.top = Inches(y)
        if w is not None:
            shp.width = Inches(w)
        if h is not None:
            shp.height = Inches(h)

    @classmethod
    def area(cls, box, top=0.52, bottom=0.14, side=0.22):
        """Content area of a template box, below its heading."""
        x, y, w, h = cls.geom(box)
        return x + side, y + top, w - 2 * side, h - top - bottom

    @staticmethod
    def set_text(shp, text):
        """Replace a template text shape's text, keeping the formatting of its first run."""
        tf = shp.text_frame
        first = tf.paragraphs[0]
        for p in tf.paragraphs[1:]:
            p._p.getparent().remove(p._p)
        if first.runs:
            first.runs[0].text = text
            for r in first.runs[1:]:
                r._r.getparent().remove(r._r)
            return
        r = first.add_run()               # an empty template line: format the run like its end-of-line mark
        r.text = text
        end = first._p.find(qn("a:endParaRPr"))
        if end is not None:
            rPr = r._r.get_or_add_rPr()
            for k, v in end.attrib.items():
                rPr.set(k, v)
            for child in end:
                rPr.append(copy.deepcopy(child))

    def role(self, shp):
        """Which part of the slide frame a shape is: band, label, title, footer, page (or None)."""
        x, y, w, h = self.geom(shp)
        if shp.is_placeholder and shp.placeholder_format.type in (PP_PLACEHOLDER.TITLE, PP_PLACEHOLDER.CENTER_TITLE):
            return "title"
        if y < 0.05 and w > 13 and h < 1.6:
            return "band"
        if shp.has_text_frame and abs(y - 0.39) < 0.06:
            return "label"
        if shp.has_text_frame and abs(y - 6.86) < 0.06:
            return "page" if shp.text_frame.text.strip().isdigit() else "footer"
        return None

    def find(self, slide, role):
        return next((shp for shp in slide.shapes if self.role(shp) == role), None)

    def clone_frame(self, src, label, title):
        """A new slide with src's header band, step label, title and footer, and an empty body."""
        new = self.prs.slides.add_slide(src.slide_layout)
        for shp in list(new.shapes):
            self.remove(shp)
        bg = src._element.cSld.find(qn("p:bg"))
        if bg is not None:
            new._element.cSld.insert(0, copy.deepcopy(bg))
        for shp in src.shapes:
            if self.role(shp):
                new.shapes._spTree.append(copy.deepcopy(shp._element))
        self.set_text(self.find(new, "label"), label)
        self.set_text(self.find(new, "title"), title)
        return new

    def delete(self, slide):
        ids = self.prs.slides._sldIdLst
        for sld in list(ids):
            if self.prs.part.related_part(sld.rId) is slide.part:
                rid = sld.rId
                ids.remove(sld)
                self.prs.part.drop_rel(rid)
                return
        raise ValueError("slide is not in the deck")

    def reorder(self, slides):
        ids = self.prs.slides._sldIdLst
        by_part = {self.prs.part.related_part(sld.rId): sld for sld in ids}
        wanted = [by_part[s.part] for s in slides]
        if len(wanted) != len(ids) or len(set(map(id, wanted))) != len(wanted):
            raise ValueError("the new order must list every slide exactly once")
        for sld in list(ids):
            ids.remove(sld)
        for sld in wanted:
            ids.append(sld)

    def renumber(self):
        for i, slide in enumerate(self.prs.slides, 1):
            page = self.find(slide, "page")
            if page is not None:
                self.set_text(page, str(i))

    def finish(self, title, subject):
        """Drop the template's editing history and preview image, and describe the report."""
        part = self.prs.part
        for rid, rel in list(part.rels.items()):
            if rel.reltype.rsplit("/", 1)[-1] in ("changesInfo", "revisionInfo"):
                part.drop_rel(rid)
        pkg_rels = getattr(part.package, "_rels", None)
        if pkg_rels is not None:
            for rid, rel in list(pkg_rels.items()):
                if rel.reltype.endswith("/thumbnail"):
                    pkg_rels.pop(rid)
        cp = self.prs.core_properties
        cp.title, cp.subject = title, subject
        cp.author = cp.last_modified_by = ", ".join(AUTHORS)
        cp.revision = 1
        cp.modified = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def band_label(band: str) -> str:
    """'Pleasant (65-79F)' -> '65–79 °F', '<65F' -> '< 65 °F', '90F+' -> '≥ 90 °F' (the table header says 'Daily high')."""
    m = re.search(r"\((.*)\)", band)
    inner = m.group(1) if m else band
    if inner.startswith("<"):
        return f"< {inner[1:].rstrip('F')} °F"
    if inner.endswith("F+"):
        return f"≥ {inner[:-2]} °F"
    return inner.replace("-", "–").rstrip("F") + " °F"


def heat_summary(hot_days: list[dict]) -> dict:
    """The hot-day query's spread: worst and best day, and the rest without the two worst days."""
    ranked = sorted(hot_days, key=lambda r: f(r["pct_vs_expected"]))
    worst, rest = ranked[:2], ranked[2:]

    def label(r):
        dt = datetime.strptime(r["trip_date"], "%Y-%m-%d")
        day = f"{dt:%b} {dt.day}"
        holiday = r["day_type"] != "Weekday" and r["day_of_week"] not in ("Saturday", "Sunday")
        return f"{day}, {r['tmax_f']} °F" + (", a holiday" if holiday else "")
    rest_pct = (100 * (sum(f(r["total_trips"]) for r in rest) / sum(f(r["expected_at_65_89F"]) for r in rest) - 1)
                if rest else 0.0)
    return {"days": len(ranked), "worst_pct": f(ranked[0]["pct_vs_expected"]) if ranked else 0.0,
            "best_pct": f(ranked[-1]["pct_vs_expected"]) if ranked else 0.0,
            "worst_txt": label(ranked[0]) if ranked else "", "worst_two": [label(r) for r in worst],
            "worst_two_pct": [f(r["pct_vs_expected"]) for r in worst],
            "rest_days": len(rest), "rest_pct": rest_pct}


# ----------------------------------------------------------------------------- the report
class Report:
    def __init__(self, d: Data):
        self.d = d
        self.T = Template(TEMPLATE)
        q = d.query
        self.precip = {(r["day_type"], r["precip_category"]): r for r in q("bq1_ridership_by_precip")}
        self.temp = q("bq1_ridership_by_temperature")
        self.hot_days = q("bq1_hot_days_vs_expected")
        self.hot = next((r for r in self.temp if r["temp_band"].startswith("Hot")), None)
        self.heat = heat_summary(self.hot_days)
        self.region = q("bq1_region_weather_sensitivity")
        self.turnover = q("bq2_station_turnover_good_days")
        self.hotspots = q("bq2_rebalancing_hotspots_good_days")
        self.wk_heavy, self.we_heavy = self.precip[("Weekday", "Heavy rain")], self.precip[("Weekend/Holiday", "Heavy rain")]
        self.wk_light, self.we_light = self.precip[("Weekday", "Light rain")], self.precip[("Weekend/Holiday", "Light rain")]
        named = [r for r in self.region if not r["region_name"].startswith("Unassigned")]
        by_pct = sorted(named, key=lambda r: f(r["pct_change_wet_vs_dry"]))
        self.most3, self.least = by_pct[:3], by_pct[-1]
        self.by_loss = sorted(named, key=lambda r: -f(r["departures_lost_per_wet_day"]))
        self.top_turn = self.turnover[0]
        self.lo_turn = f(self.turnover[-1]["turnover_per_dock_good_days"])
        self.hi_turn = f(self.top_turn["turnover_per_dock_good_days"])
        lead = 0                                     # how many top-turnover stations in a row are on Mass Ave
        for r in self.turnover:
            if not on_mass_ave(r["station_name"]):
                break
            lead += 1
        self.mass_txt = f"; the top {NUMBER_WORDS.get(lead, lead)} all sit on Mass Ave" if lead >= 3 else ""
        self.fills = sorted((r for r in self.hotspots if f(r["avg_daily_net_flow"]) > 0), key=lambda r: -f(r["avg_daily_net_flow"]))
        self.empties = sorted((r for r in self.hotspots if f(r["avg_daily_net_flow"]) < 0), key=lambda r: f(r["avg_daily_net_flow"]))
        self.top_fill = max(self.hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
        self.top_empty = min(self.hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
        ds = d.baseline["datasets"]
        self.trips = ds["bluebikes_trips"]["count"]
        self.n_st = ds["gbfs_station_information"]["count"]
        self.n_days = ds["noaa_daily_weather"]["count"]
        self.recompute = d.valid.get("source_recomputation", [])
        self.checks = d.valid["key_checks"] + d.valid["reconciliation"] + self.recompute
        self.passed = sum(1 for c_ in self.checks if c_["result"] == "PASS")
        self.j = d.integ["joins"]
        self.scope = d.integ["scope"]
        crossing = [m["rows"] for m in d.baseline["datasets"]["bluebikes_trips"]["rows_by_start_and_end_month"]
                    if m["start_month"] != m["end_month"]]       # trips that ran past midnight into a new month
        self.cross_lo, self.cross_hi = (min(crossing), max(crossing)) if crossing else (0, 0)
        by_letter = self.j["stations_to_regions"].get("stations_null_region_id_by_code_letter", {})
        towns = [(CODE_LETTER_TOWNS[k], v) for k, v in sorted(by_letter.items(), key=lambda kv: -kv[1])
                 if k in CODE_LETTER_TOWNS]
        rest = sum(by_letter.values()) - sum(v for _, v in towns)     # codes whose letter names no town
        self.unassigned = (", ".join(f"{t} {v}" for t, v in towns) + (f", {rest} others" if rest else "")
                           if towns else "newer service areas")
        self.unassigned_towns = ((("mostly " if rest else "") + and_list([t for t, _ in towns]))
                                 if towns else "newer service areas")
        self.gold = d.integ["gold_row_counts"]
        self.tc, self.sc = d.clean["bluebikes_trips"], d.clean["gbfs_station_information"]
        self.run_secs = sum(int(r["seconds"]) for r in d.timings)
        self.trip_bytes = sum(dl["bytes"] for dl in d.baseline["downloads"] if "tripdata" in dl["file"])
        self.nq = len(d.serve["queries"])
        self.nq_word = NUMBER_WORDS.get(self.nq, str(self.nq))

    # ---- helpers
    def box(self, s, box_name, head_name=None, *, x=None, y=None, w=None, h=None, heading=None):
        """Restyle and resize a template box (its heading follows it); return its content area."""
        T = self.T
        bx = T.shape(s, box_name)
        ox, oy, _, _ = T.geom(bx)
        T.move(bx, x, y, w, h)
        style_card(bx)
        if head_name:
            hd = T.shape(s, head_name)
            hx, hy, _, _ = T.geom(hd)
            T.move(hd, hx + ((x - ox) if x is not None else 0), hy + ((y - oy) if y is not None else 0))
            if heading:
                T.set_text(hd, heading)
        return T.area(bx)

    def drop(self, s, *names):
        self.T.remove(*(self.T.shape(s, nm) for nm in names))

    @staticmethod
    def stats(s, x, y, w, items, big=26, label_size=11) -> float:
        """Big numbers side by side, each with a label under it; returns the height used."""
        gap = 0.25
        cw = (w - gap * (len(items) - 1)) / len(items)
        top = big / 72 * 1.15
        lab_h = max(paras_h(label, cw, size=label_size, line=1.2) for _, label in items)
        for i, (num, label) in enumerate(items):
            cx = x + i * (cw + gap)
            add_text(s, cx, y, cw, big / 72 * 1.2, num, size=big, bold=True, color=NAVY, line=1.05)
            add_text(s, cx, y + top, cw, lab_h + 0.02, label, size=label_size, color=GRAY, line=1.2)
        return top + lab_h

    @staticmethod
    def chip(s, x, y, w, h, text, fill):
        return add_panel(s, x, y, w, h, para(text), fill=fill, radius=0.3, inset=0, size=10, bold=True,
                         color=WHITE, align=C, line=1.0)

    def excerpt(self, q) -> list[str]:
        lines = [condense(ln).strip() for ln in q["sql"].splitlines()]
        out = []
        for needles in QUERY_NOTES[q["name"]][1]:
            found = []
            for needle in needles:
                match = next((ln for ln in lines if needle in ln), None)
                if match is None:
                    raise ValueError(f"excerpt line {needle!r} not found in saved query {q['name']}")
                found.append(match.rstrip(","))
            out.append("  ".join(found))
        return out

    @staticmethod
    def elide(line: str, limit: int) -> str:
        """Shorten a SQL line to `limit` characters, keeping its AS alias: 'ROUND(... / … AS name'."""
        if len(line) <= limit:
            return line
        cut = line.rfind(" AS ")
        tail = line[cut:] if cut > 0 and len(line) - cut < limit // 2 else ""
        head = line[:limit - len(tail) - 2]
        head = head[:head.rfind(" ")] if " " in head else head
        return f"{head} …{tail}"

    # ---- 1 title
    def title(self, s):
        T = self.T
        T.set_text(T.shape(s, "Text 1"), CONTEXT)
        T.set_text(T.shape(s, "Text 2"), f"Dataset pair: {DATASET_PAIR}")
        T.set_text(T.shape(s, "Text 3"), f"{'Authors' if len(AUTHORS) > 1 else 'Author'}: {and_list(AUTHORS)}")
        T.set_text(T.shape(s, "Text 4"), f"Date: {REPORT_DATE}")
        T.set_text(T.shape(s, "Text 7"), "Not used. The pipeline downloads the public trip data itself (see Setup).")
        return s

    # ---- 2 executive summary
    def summary(self, s):
        a1 = self.box(s, "Shape 3", "Text 4", h=3.2, heading="Business question 1 · Weather sensitivity")
        a2 = self.box(s, "Shape 6", "Text 7", h=3.2, heading="Business question 2 · Peak-day station pressure")
        a3 = self.box(s, "Shape 9", "Text 10", y=5.03, h=1.35)
        self.drop(s, "Text 5", "Text 8", "Text 11")
        m3, tf_, te_ = self.most3, self.top_fill, self.top_empty
        blocks = [
            (a1, [(pct(self.wk_heavy["pct_vs_dry_same_month"]), "weekday trips on heavy-rain days vs. dry weekdays "
                                                                 "of the same month"),
                  (pct(self.we_heavy["pct_vs_dry_same_month"]), "weekend and holiday trips on heavy-rain days vs. dry ones")],
             [f"Light rain costs {pct(self.wk_light['pct_vs_dry_same_month'])[1:]} of weekday trips and "
              f"{pct(self.we_light['pct_vs_dry_same_month'])[1:]} of weekend trips; dry 90{NBSP}°F+ days lose "
              f"{pct(self.hot['pct_vs_65_89F_same_month'])[1:]}",
              f"Per dock, {and_list([r['region_name'] for r in m3])} lose the most on wet days "
              f"({pct(m3[0]['pct_change_wet_vs_dry'])} to {pct(m3[-1]['pct_change_wet_vs_dry'])}); "
              f"{self.least['region_name']} loses the least ({pct(self.least['pct_change_wet_vs_dry'])})"]),
            (a2, [(f"{self.hi_turn:.1f}×", f"daily dock turnover at {short_name(self.top_turn['station_name'])} "
                                           "on good riding days"),
                  (signed(tf_["avg_daily_net_flow"]), f"bikes a day piling up at {short_name(tf_['station_name'])} "
                                                       "on good days")],
             [f"The busiest docks turn over {self.lo_turn:.0f}–{self.hi_turn:.0f}× a day on good riding days{self.mass_txt}",
              f"{short_name(tf_['station_name'])} gains {f(tf_['avg_daily_net_flow']):.0f} bikes a day and "
              f"{short_name(te_['station_name'])} loses {abs(f(te_['avg_daily_net_flow'])):.0f}: the first stops "
              "for rebalancing crews"]),
        ]
        for (x, y, w, h), items, lines in blocks:
            top = 0.02 + self.stats(s, x, y + 0.02, w, items) + 0.18
            add_text(s, x, y + top, w, h - top, [bullet(t) for t in lines], size=12, before=6)
        add_text(s, *a3, [
            "One docker compose up bootstraps PostgreSQL (trips) and MongoDB (GBFS stations, NOAA weather), copies each "
            "dataset untouched to S3, cleans and joins them with Spark into Apache Iceberg tables registered in the Glue "
            f"Data Catalog, and answers both questions with {self.nq_word} saved Athena queries. S3, Glue and Athena run "
            f"on Floci, the class's local AWS emulator; {self.passed} of {len(self.checks)} validation checks pass."],
            size=12)
        return s

    # ---- 3 step 1: datasets and business questions
    def plan(self, s):
        a1 = self.box(s, "Shape 3", "Text 4")
        x, y, w, h = self.box(s, "Shape 6", "Text 7")
        self.drop(s, "Text 5", "Text 8")
        noaa_url = next(dl["url"] for dl in self.d.baseline["downloads"] if dl["file"].startswith("noaa"))
        add_text(s, *a1, [
            para(B("Dataset pair: option 1, Bike share (Boston)", color=NAVY)),
            bullet(B("Bluebikes trip history: "), f"Q3 2026 monthly CSVs, {self.trips:,} trips"),
            bullet(B("GBFS station_information.json: "), f"{self.n_st} stations, plus system_regions.json for "
                                                         "municipality names"),
            para(B("Third dataset: NOAA GHCN-Daily daily summaries", color=NAVY), before=10),
            bullet(B("Source: "), "NOAA NCEI Access Data Service"),
            bullet(B("Station: "), f"Boston Logan Airport (USW00014739), {self.n_days} days"),
            bullet(B("Link: "), ("ncei.noaa.gov/access/services/data/v1", {"link": noaa_url, "color": STEEL})),
            para(B("Join keys", color=NAVY), before=10),
            bullet(B("NOAA ↔ trips: "), "DATE = the trip's start date (trip_date)"),
            bullet(B("Trips ↔ GBFS: "), "start/end_station_id = short_name, trimmed and upper-cased"),
            bullet(B("GBFS ↔ regions: "), "region_id (gives the municipality)"),
        ], size=12, before=4)
        needs = {
            "BQ1": [("Trips", "departures per station and day, member vs. casual"),
                    ("GBFS", "dock capacity and municipality of each station"),
                    ("NOAA", "dry, light-rain and heavy-rain days; temperature bands")],
            "BQ2": [("Trips", "departures and arrivals per station and day"),
                    ("GBFS", "capacity for per-dock metrics, station name, municipality"),
                    ("NOAA", "picks out the good riding days (dry, high 65–89 °F)")],
        }
        cy = y
        for key, head, text in (("BQ1", "BQ1 · Weather sensitivity", BQ1), ("BQ2", "BQ2 · Peak-day station pressure", BQ2)):
            add_text(s, x, cy, w, 0.24, head, size=13, bold=True, color=NAVY, line=1.2)
            qh = paras_h(para(text, italic=True), w, size=11.5, line=1.25)
            add_text(s, x, cy + 0.28, w, qh, text, size=11.5, italic=True, color=SLATE, line=1.25)
            ry = cy + 0.28 + qh + 0.1
            for i, (tag, what) in enumerate(needs[key]):
                self.chip(s, x, ry + i * 0.29, 0.7, 0.23, tag, [NAVY, STEEL, SLATE][i])
                add_text(s, x + 0.82, ry + i * 0.29, w - 0.82, 0.23, what, size=11, anchor=MSO_ANCHOR.MIDDLE, line=1.15)
            cy = ry + 2 * 0.29 + 0.23 + 0.22
        if cy - 0.22 > y + h + 0.02:
            warn(s, f"business questions need {cy - 0.22 - y:.2f} in but the box has {h:.2f} in")
        return s

    # ---- 4 step 1: architecture
    def architecture(self, s):
        T = self.T
        style_card(T.shape(s, "Shape 3"))
        T.set_text(T.shape(s, "Text 5"), "Everything runs in Docker Compose on one machine. Floci, the class's local "
                                         "AWS emulator, serves S3, Glue, Athena and STS on port 4566.")
        cat = self.d.serve["catalog"]
        silver = sum(1 for t in cat if t["database"].endswith("silver"))
        gold = sum(1 for t in cat if t["database"].endswith("gold"))
        stages = [
            ("Text 6", "Source systems", "PostgreSQL · MongoDB", "Step 2 · bootstrap", "postgres · mongo",
             "Trips in PostgreSQL 16; GBFS and NOAA in MongoDB 7, loaded from data/downloads"),
            ("Text 7", "S3 raw/ (Bronze)", "Floci S3", "Step 3 · extract, load", "floci",
             "raw/<dataset>/<date>/: gzip CSV, JSON Lines and a manifest"),
            ("Text 8", "Spark cleaning", "PySpark 3.5", "Steps 4–5 · transform", "pipeline",
             "Types, flattens, normalizes keys, removes duplicates, joins"),
            ("Text 9", "Iceberg tables (clean and curated)", "Apache Iceberg 1.10", "Steps 4–5 · write",
             "floci (S3 warehouse)", f"{silver} silver and {gold} gold tables, registered in the Glue catalog"),
            ("Text 10", "Glue and Athena", "Floci Glue · Athena", "Step 7 · serve", "floci · floci-duck",
             f"{self.nq_word.capitalize()} saved queries; Floci runs the SQL in DuckDB"),
        ]
        dy = -0.5
        for name, head, tool, step, containers, detail in stages:
            shp = T.shape(s, name)
            x, y, w, h = T.geom(shp)
            T.move(shp, y=y + dy)
            shp.text_frame.clear()
            write_paras(shp.text_frame, [para(head, bold=True, color=NAVY, size=12), para(tool, size=10, before=3)],
                        align=C, line=1.2)
            add_text(s, x - 0.1, y + dy - 0.32, w + 0.2, 0.25, step, size=10.5, bold=True, color=STEEL, align=C, line=1.2)
            add_text(s, x - 0.1, y + dy + h + 0.08, w + 0.2, 0.22, containers, size=9.5, font=MONO, color=SLATE,
                     align=C, line=1.2)
            add_text(s, x - 0.05, y + dy + h + 0.34, w + 0.1, 0.9, detail, size=10.5, align=C, line=1.25)
        for i in range(4):
            img = T.shape(s, f"Image {i}")
            T.move(img, y=T.geom(img)[1] + dy)
        add_panel(s, 1.12, 5.6, 11.09, 0.64, para(
            B("docker compose up: "), "postgres, mongo and floci (with its floci-duck sidecar) start and pass their health checks; "
            "then the "
            "one-shot ", M("pipeline"), " container runs ", M("run_pipeline.sh"), ", Steps 2 → 7, and Step 6 checks counts, "
            "keys and record traces across every layer."), size=11, line=1.25, inset=0.15)
        return s

    # ---- 5 setup
    def setup(self, s):
        a1 = self.box(s, "Shape 3", "Text 4", h=4.7)
        x, y, w, h = self.box(s, "Shape 6", "Text 7", h=4.7)
        self.drop(s, "Text 5", "Text 8", "Text 9")
        ax, ay, aw, ah = a1
        add_text(s, ax, ay, aw, 0.3, "Not used.", size=16, bold=True, color=NAVY, line=1.1)
        add_text(s, ax, ay + 0.36, aw, 0.22, "No shared data folder, and nothing to download by hand.", size=12, line=1.2)
        rows = [[dl["file"], size_txt(dl["bytes"]), "Step 2 downloads it" if "tripdata" in dl["file"] else "in the repo"]
                for dl in self.d.baseline["downloads"]]
        ty = ay + 0.7
        ty += add_table(s, ax, ty, [3.02, 0.76, 1.46], ["File in data/downloads/", "Size", "How it gets there"], rows,
                        size=10, row_h=0.26, align=[L, R, L]) + 0.16
        add_text(s, ax, ty, aw, ay + ah - ty, [
            para(B("Trip files: "), "fetched once from the public Bluebikes bucket (s3.amazonaws.com/hubway-data), then "
                                    "cached; git ignores them."),
            para(B("GBFS and NOAA: "), "small snapshots committed to the repo, so their APIs are not called again.",
                 before=5)], size=11.5, line=1.25)
        mins, secs = divmod(self.run_secs, 60)
        before_run = [
            para(B("Before you run")),
            bullet("Docker Desktop with about 8 GB of memory for Docker, and internet for the first run"),
            bullet("No API keys, AWS account or .env file: Floci's dummy credentials are in docker-compose.yml")]
        bh = paras_h(before_run, w, size=11.5, before=3)
        add_text(s, x, y, w, bh, before_run, size=11.5, before=3)
        cy = y + bh + 0.12
        add_text(s, x, cy, w, 0.2, B("Command"), size=11.5, line=1.2)
        add_panel(s, x, cy + 0.25, w, 0.34, para(M("docker compose up --build --exit-code-from pipeline", 11)),
                  inset=0.12, line=1.1)
        cy += 0.25 + 0.34 + 0.14
        add_text(s, x, cy, w, y + h - cy, [
            para(B("Run time")),
            bullet(f"{mins} min {secs} s of pipeline steps in the recorded run; the first run also pulls images, builds "
                   f"the pipeline image and downloads ≈{self.trip_bytes / 1e6:.0f} MB of trip files"),
            para(B("The whole pipeline, nothing by hand"), before=7),
            bullet("Starts PostgreSQL, MongoDB and Floci (with its DuckDB sidecar), waits for their health checks, then sets up "
                   f"both source systems and runs Steps 2 to 7; exit code 0 means all {len(self.checks)} checks passed"),
            para(("Containers and step times: Appendix D", {"italic": True, "color": GRAY}), before=6),
        ], size=11.5, before=3)
        return s

    # ---- 6 step 2: source systems
    def sources(self, s):
        ds = self.d.baseline["datasets"]
        why = {
            "bluebikes_trips": "Fixed 13-column tabular CSV fits a typed relational table; COPY … HEADER MATCH rejects "
                               "a file whose header drifts",
            "gbfs_station_information": "Nested JSON (objects and arrays) is stored exactly as published, one document "
                                        "per station",
            "gbfs_system_regions": "Small JSON feed that names each region_id; kept next to the station feed",
            "noaa_daily_weather": "JSON from the NOAA API; flag fields appear only on days they occur, which a document "
                                  "store keeps as-is",
        }
        labels = {"bluebikes_trips": ("Bluebikes trips (Q3 2026)", "rows"),
                  "gbfs_station_information": ("GBFS station_information", "documents"),
                  "gbfs_system_regions": ("GBFS system_regions (lookup)", "documents"),
                  "noaa_daily_weather": ("NOAA daily weather (third dataset)", "documents")}
        rows = []
        for key, v in ds.items():
            system = re.match(r"(\w+) (\d+)", v["source_system"])
            obj = v["object"].split(".", 1)[-1] if system.group(1) == "PostgreSQL" else v["object"]
            label, unit = labels.get(key, (key, "rows"))
            rows.append([label, [(f"{system.group(1)} {system.group(2)} · ", {}), (obj, {"font": MONO, "size": 9.5})],
                         why.get(key, ""), f"{v['count']:,} {unit}"])
        col_w, header = [2.4, 2.65, 4.7, 1.35], ["Dataset", "Source system", "Why this system", "Baseline count"]
        table_h = row_heights([header], col_w, 10.5, 0.3, bold=True)[0] + table_height(rows, col_w, 10.5, 0.3)
        top_h = 0.52 + 0.01 + table_h + 0.16           # the box grows to fit the table
        x, y, w, h = self.box(s, "Shape 3", "Text 4", h=top_h)
        notes_y = 1.68 + top_h + 0.15
        a2 = self.box(s, "Shape 5", "Text 6", y=notes_y, h=6.38 - notes_y)
        self.drop(s, "Table 0", "Text 7")
        add_table(s, x, y + 0.01, col_w, header, rows, size=10.5, row_h=0.3, align=[L, L, L, R], max_h=h)
        pf = ds["bluebikes_trips"]["per_file"]
        month = {p["file"]: datetime.strptime(p["file"][:6], "%Y%m").strftime("%B") for p in pf}
        plain = [month[p["file"]] for p in pf if p["file"].endswith(".csv")]
        feed = ds["gbfs_station_information"]["details"]["feed_last_updated_utc"][:10]
        add_text(s, *a2, [bullet(t) for t in (
            f"Trips: {NUMBER_WORDS.get(len(pf), len(pf))} monthly files ("
            + ", ".join(f"{month[p['file']]} {p['rows_loaded']:,}" for p in pf) + " rows)"
            + (f"; {and_list(plain)} is a plain CSV, the others zipped" if plain else ""),
            f"Each file holds the trips that ended in its month (July: {self.scope['started_before_period']} started "
            "June 30). October's is cut by start month, so trips from Sep 30 into Oct 1 are in no file "
            f"(other month ends: {self.cross_lo}–{self.cross_hi})",
            "Every row and document loads unchanged; downloads are cached, so re-runs never request the sources again",
            f"GBFS is a snapshot from {feed}: summer-only stations missing from it are counted in Step 5",
        )], size=11.5, before=4)
        return s

    # ---- 7 step 3: bronze
    def bronze(self, s):
        a1 = self.box(s, "Shape 3", "Text 4", h=2.45)
        a2 = self.box(s, "Shape 6", "Text 7", h=2.45)
        a3 = self.box(s, "Shape 9", "Text 10", y=4.28, h=2.1)
        a4 = self.box(s, "Shape 12", "Text 13", y=4.28, h=2.1)
        self.drop(s, "Text 5", "Text 8", "Text 11", "Text 14")
        man = self.d.bronze["manifests"]
        add_text(s, *a1, [
            para(M("pipeline/step3_extract_load.py", 10.5), " (Python and boto3) copies each source to S3 unchanged:"),
            bullet(B("PostgreSQL: "), M("COPY (SELECT * FROM public.trips) TO STDOUT", 10), " → gzip CSV"),
            bullet(B("MongoDB: "), "pymongo find() writes each document as is, one per line"),
            bullet(B("Reruns: "), "part of every docker compose up (right); alone: ",
                   M("python -m pipeline.step3_extract_load", 10), " in the pipeline container"),
        ], size=11.5, before=4)
        x, y, w, h = a2
        load_date = self.d.bronze["load_date"]
        rows = [[(m["dataset"] + "/", {"font": MONO, "size": 10}), (m["files"][0]["file_name"], {"font": MONO, "size": 10})]
                for m in man]
        th = add_table(s, x, y, [2.6, 2.64], [[(f"raw/<dataset>/{load_date}/", {"font": MONO})],
                       "Data file (+ _manifest.json)"], [[[c_] for c_ in row] for row in rows], size=10, row_h=0.25,
                       max_h=h)
        add_text(s, x, y + th + 0.1, w, h - th - 0.1,
                 [para("Bucket ", M(f"s3://{self.d.bucket}", 10.5), " on Floci. Gzip CSV keeps the table as exported; "
                       "JSON Lines keeps each document whole, nested fields included.")], size=11, line=1.25)
        x, y, w, h = a3
        add_text(s, x, y, 2.05, h, [
            para(B("_manifest.json per load")), bullet("source system and object"), bullet("extract query"),
            bullet("start and finish (UTC)"), bullet("files, S3 keys, bytes, MD5"), bullet("rows at each stage"),
            para(("Full manifests: Appendix A", {"italic": True, "color": GRAY}), before=3)], size=11, before=0, line=1.2)
        short = {"bluebikes_trips": "trips", "gbfs_station_information": "stations", "gbfs_system_regions": "regions",
                 "noaa_daily_weather": "weather"}
        rows = [[short.get(m["dataset"], m["dataset"]), f"{m['row_count_step2_baseline']:,}", f"{m['row_count_in_s3']:,}",
                 "yes" if m["counts_match_baseline"] else "NO"] for m in man]
        add_table(s, x + 2.15, y, [0.75, 0.87, 0.87, 0.6], ["Dataset", "Step 2", "In S3", "Match"], rows, size=10.5,
                  row_h=0.25, align=[L, R, R, C], max_h=h)
        replaced = [m["objects_replaced_in_prefix"] for m in man]
        in_prefix = list(self.d.bronze["objects_in_prefix"].values())
        if any(replaced) and len(set(replaced)) == 1 and len(set(in_prefix)) == 1:
            evidence = (f"Evidence: the recorded run was a same-day re-run; each of the {len(replaced)} prefixes had its "
                        f"{replaced[0]} objects replaced and still holds exactly {in_prefix[0]}")
        elif any(replaced):
            evidence = (f"Evidence: {sum(replaced)} existing objects replaced; objects per prefix now: "
                        + ", ".join(map(str, in_prefix)))
        else:
            evidence = "First load of the day: nothing to replace; a second run replaces each prefix's files"
        add_text(s, *a4, [
            bullet("Step 3 first deletes today's prefix raw/<dataset>/<date_loaded>/, then writes fixed file names, so a "
                   "same-day rerun replaces the files instead of adding copies"),
            bullet(evidence),
            bullet("Later layers do the same: Iceberg tables are created or replaced, saved queries updated in place")],
            size=11, before=4, line=1.25)
        return s

    # ---- 8 step 4: cleaning
    def cleaning(self, s):
        a1 = self.box(s, "Shape 3", "Text 4", h=2.45)
        a2 = self.box(s, "Shape 6", "Text 7", h=2.45)
        a3 = self.box(s, "Shape 9", "Text 10", y=4.28, h=2.1)
        x, y, w, h = self.box(s, "Shape 12", "Text 13", y=4.28, h=2.1)
        self.drop(s, "Text 5", "Text 8", "Text 11", "Text 14")
        t, st = self.tc, self.sc
        casts = sum(sum(v["cast_failures"].values()) for v in self.d.clean.values())
        ncols = sum(len(v["cast_failures"]) for v in self.d.clean.values())
        child = {k.split(".")[-1]: v for k, v in st["child_tables"].items()}
        add_text(s, *a1, [
            bullet("Spark reads each raw file with an all-string schema, then casts explicitly to TIMESTAMP_NTZ, DATE, "
                   f"DOUBLE, INT or BOOLEAN: {casts}{NBSP}failures in {ncols} typed columns"),
            bullet(B("Nested JSON: "), "rental_uris {android, ios} → rental_uri_android, rental_uri_ios"),
            bullet(B("Arrays → child tables: "), f"rental_methods[] → station_rental_methods "
                   f"({child.get('station_rental_methods', 0):,} rows); eightd_station_services[] → station_eightd_services "
                   f"({child.get('station_eightd_services', 0)} rows: every array is empty)"),
        ], size=11.5, before=5)
        kc = t["keys_changed_by_normalization"]
        st_changed = sum(st["keys_changed_by_normalization"].values())
        raw = self.d.valid["traces"]["chosen"]["station_short_name_raw"]
        add_text(s, *a2, [
            bullet(M("normalize_key()", 10.5), " on every station code (trip start and end, GBFS short_name): remove "
                   "diacritics, strip whitespace, upper-case"),
            bullet(f"Changed {kc['start_station_id']:,} trip starts, {kc['end_station_id']:,} trip ends and {st_changed} "
                   f"GBFS station{'' if st_changed == 1 else 's'}, e.g. "
                   f"'{raw.replace(' ', NBSP)}'{NBSP}→{NBSP}'{raw.strip().upper()}'"),
            bullet(B("Missing codes: "), f"{t['end_station_ids_restored']:,} trip ends and "
                   f"{t['start_station_ids_restored']:,} starts had a station name but no code; restored from the one "
                   "code the trip files use for that name"),
            bullet(f"Leading zeros: {t['numeric_only_station_codes']} numeric-only codes, none to restore. NOAA values "
                   f"trimmed in all {self.d.clean['noaa_daily_weather']['rows_with_space_padded_values_trimmed']} rows"),
        ], size=11, before=4, line=1.25)
        add_text(s, *a3, [
            bullet(B("Removed: "), "exact duplicates and rows repeating a key (ride_id; station short_name; region_id; "
                   f"station + date): {t['duplicate_key_rows_removed']} found"),
            bullet(B("Flagged, kept: "), f"{t['probable_duplicates_flagged']} probable duplicates (same times to the "
                   f"millisecond, route, bike and rider, new ride_id); {t['near_duplicates_flagged']} near duplicates "
                   f"(same route within {t['near_duplicate_seconds']}{NBSP}s, likely people riding together)"),
            bullet(B("Also flagged: "), f"{t['duration_outliers_flagged']:,} trips over 24 h "
                   f"({t['duration_outliers_without_end_station']:,} never docked); "
                   f"{t['rows_started_before_study_period']} that started June 30, counted only as July 1 arrivals"),
        ], size=11, before=4, line=1.25)
        cl = self.d.clean
        stations = [("stations", st["clean_rows"]), ("station_rental_methods", child.get("station_rental_methods", 0)),
                    ("station_eightd_services", child.get("station_eightd_services", 0))]
        others = [("trips", t["clean_rows"]), ("regions", cl["gbfs_system_regions"]["clean_rows"]),
                  ("weather_daily", cl["noaa_daily_weather"]["clean_rows"])]
        rows = [[[(a, {"font": MONO, "size": 9.5})], f"{an:,}", [(b, {"font": MONO, "size": 9.5})], f"{bn:,}"]
                for (a, an), (b, bn) in zip(stations, others)]
        th = add_table(s, x, y, [2.0, 0.6, 1.6, 1.04], ["Table", "Rows", "Table", "Rows"], rows, size=10.5, row_h=0.26,
                       align=[L, R, L, R], max_h=h - 0.32)
        add_text(s, x, y + th + 0.1, w, 0.22, [para("Glue database ", M("bluebikes_silver", 10.5),
                 " · Apache Iceberg format v2, Parquet")], size=11, line=1.2)
        return s

    # ---- 9 step 5: integration (+ a second slide for every join failure)
    def integration(self, s):
        a1 = self.box(s, "Shape 3", "Text 4")
        a2 = self.box(s, "Shape 6", "Text 7")
        a3 = self.box(s, "Shape 9", "Text 10")
        self.drop(s, "Text 5", "Text 8", "Text 11")
        j, total = self.j, self.j["total_trips"]
        st_s, st_e, tw, sr = j["trips_to_gbfs_start"], j["trips_to_gbfs_end"], j["trips_to_weather"], j["stations_to_regions"]
        add_text(s, *a1, [
            bullet(B("Trips → GBFS stations: "), "start_station_id and end_station_id = station_short_name, both "
                   "normalized; two LEFT joins"),
            bullet(B("Stations → regions: "), "region_id; LEFT join, and stations without one become 'Unassigned'"),
            bullet(B("Trips → NOAA: "), "trip_date = weather_date; LEFT join"),
            bullet(B("Station-days: "), "each station × the days from its first to its last trip of the quarter (its "
                   "service window), then that day's departures and arrivals by LEFT join; 0 on quiet days"),
            bullet(B("Why LEFT joins: "), "every trip stays in gold, and *_matched flags count the failures instead of "
                   "hiding them"),
        ], size=11.5, before=6, line=1.25)
        start_lost = st_s["trip_rows_code_not_in_gbfs"] + st_s["trip_rows_null_station_id"]
        end_lost = st_e["trip_rows_code_not_in_gbfs"] + st_e["trip_rows_null_station_id"]
        add_text(s, *a2, [
            bullet(B("Trips → GBFS start: "), f"{start_lost:,} trips ({start_lost / total:.1%}): "
                   f"{st_s['trip_rows_code_not_in_gbfs']:,} at {st_s['distinct_codes_not_in_gbfs']} codes missing from the "
                   f"December GBFS snapshot, likely summer-only stations; {st_s['trip_rows_null_station_id']:,} e-bike "
                   "trips with no start station"),
            bullet(B("Trips → GBFS end: "), f"{end_lost:,}: the same missing codes plus {st_e['trip_rows_null_station_id']:,} "
                   "trips with no end station"),
            bullet(B("Trips → NOAA: "), f"{tw['trip_rows_without_weather_day']} trips that started on "
                   f"{next(iter(tw['unmatched_by_trip_date']), 'another day')}, before the study period, and ended on "
                   f"{next(iter(tw['unmatched_by_end_date']), 'a study day')}"),
            bullet(B("GBFS → trips: "), f"{st_s['gbfs_stations_with_no_trip_rows']} stations had no Q3 trips (opened later or not in service)"),
            bullet(B("Stations → regions: "), f"{sr['stations_null_region_id']} without a region_id ({self.unassigned})"),
            para(("Every join, both sides: next slide", {"italic": True, "color": GRAY}), before=6),
        ], size=11.5, before=6, line=1.25)
        desc = [("trips_enriched", "one trip, with its start and end stations' municipality and docks and its day's weather",
                 "both BQs: the trip-level base the other two are aggregated from"),
                ("station_day_weather", "one station on one day of its service window: departures, arrivals, net "
                 "flow, per-dock metrics and the weather", "BQ1 by municipality per dock; BQ2 turnover and imbalance"),
                ("daily_weather_ridership", "one study day, system-wide: trips, rider and bike mix, trips per dock, weather",
                 "BQ1: rain and heat")]
        paras = []
        for i, (name, row, serves) in enumerate(desc):
            paras += [para(M(name, 11, bold=True, color=NAVY), (f"  {self.gold[name]:,} rows", {"color": GRAY, "size": 10.5}),
                           before=0 if i == 0 else 12),
                      para(B("Row: "), row, before=2), para(B("Serves: "), serves, before=2)]
        add_text(s, *a3, paras, size=11.5, line=1.25)
        cont = self.T.clone_frame(s, "STEP 5", "Data Integration: Rows That Fail to Join")
        x, y, w, h = add_card(cont, 0.90, 1.68, 11.54, 4.70, heading="Rows on each side of each join that fail to match")
        codes = ", ".join(c_["station_code"] for c_ in st_s["top_codes_not_in_gbfs"][:3])
        warehouse = next((c_ for c_ in st_s["top_codes_not_in_gbfs"]
                          if "warehouse" in (c_.get("name_in_trip_file") or "").lower()), None)
        start_types = st_s["trip_rows_null_station_id_by_bike_type"]
        end_types = st_e["trip_rows_null_station_id_by_bike_type"]
        start_reason = ("No start station: e-bikes unlocked away from a dock (all are e-bikes)"
                        if set(start_types) == {"electric_bike"} else
                        "No start station: " + ", ".join(f"{v:,} {k.replace('_', ' ')}s" for k, v in start_types.items()))
        end_reason = (f"No end station: {end_types.get('electric_bike', 0):,} e-bikes parked off-dock, "
                      f"{end_types.get('classic_bike', 0):,} classic bikes (likely lost or force-ended); "
                      f"{st_e['trip_rows_null_station_id_missing_coordinates']:,} lack end coordinates")
        rows = [
            ["Trips → GBFS (start)", "trips", f"{st_s['trip_rows_null_station_id']:,}", start_reason],
            ["Trips → GBFS (start)", "trips", f"{st_s['trip_rows_code_not_in_gbfs']:,}",
             f"{st_s['distinct_codes_not_in_gbfs']} codes missing from the December snapshot: likely seasonal stations "
             f"removed for winter ({codes})" + (f", plus the {warehouse['station_code']} warehouse" if warehouse else "")],
            ["Trips → GBFS (end)", "trips", f"{st_e['trip_rows_null_station_id']:,}", end_reason],
            ["Trips → GBFS (end)", "trips", f"{st_e['trip_rows_code_not_in_gbfs']:,}", "The same missing station codes"],
            ["GBFS → trips", "stations", f"{st_s['gbfs_stations_with_no_trip_rows']}",
             "Opened after Q3 (e.g. Cambridge M32102–M32105) or not in service"],
            ["Trips → NOAA", "trips", f"{tw['trip_rows_without_weather_day']}",
             "Started June 30 and ended July 1: Bluebikes files a trip under the month it ends. Kept for July 1 "
             "arrivals; no weather day, by design"],
            ["NOAA → trips", "days", f"{tw['weather_days_without_trips']}", "Every study day has trips"],
            ["Stations → regions", "stations", f"{sr['stations_null_region_id']}",
             f"No region_id: newer areas ({self.unassigned}) → 'Unassigned'"],
            ["Regions → stations", "regions", f"{len(sr['regions_with_no_stations'])}",
             "Operator, legacy or placeholder regions (Unassigned, Lyft, Motivate, 8D, Quincy, Hingham twice)"],
        ]
        th = add_table(cont, x, y, [2.3, 1.0, 1.05, 6.75], ["Join", "Side", "Rows", "Hypothesized reason"], rows,
                       size=11, row_h=0.33, align=[L, L, R, L], max_h=h - 0.36)
        add_text(cont, x, y + th + 0.12, w, 0.24, [para(("Left joins keep every trip in gold.trips_enriched; "
                 "the *_matched flags record which joins succeeded, so these rows are counted, not dropped.",
                 {"italic": True}))], size=11, color=GRAY, line=1.2)
        return [s, cont]

    # ---- 10 step 6: validation
    def validation(self, s):
        x, y, w, h = self.box(s, "Shape 3", "Text 4", h=2.2)
        a2 = self.box(s, "Shape 5", "Text 6", y=4.0, h=2.38)
        a3 = self.box(s, "Shape 7", "Text 8", y=4.0, h=2.38)
        self.drop(s, "Table 0", "Table 1", "Text 9")
        counts = {}
        for r in self.d.valid["counts"]:
            counts.setdefault((r["dataset"], r["stage"][:1]), []).append(r["count"])
        n_child = sum(self.sc["child_tables"].values())
        diffs = {"bluebikes_trips": f"None: {self.tc['duplicate_key_rows_removed']} duplicates removed; near "
                                    "duplicates, long and pre-quarter trips flagged",
                 "gbfs_station_information": f"None; rental_methods exploded into {n_child:,} child rows",
                 "gbfs_system_regions": "None", "noaa_daily_weather": "None"}
        names = {"bluebikes_trips": "Bluebikes trips", "gbfs_station_information": "GBFS stations",
                 "gbfs_system_regions": "GBFS regions", "noaa_daily_weather": "NOAA weather"}
        rows = [[names[k], f"{counts[(k, '1')][0]:,}", f"{counts[(k, '2')][0]:,}", f"{counts[(k, '3')][0]:,}", diffs[k]]
                for k in names]
        add_table(s, x, y + 0.01, [2.0, 1.15, 1.15, 1.15, 5.65], ["Dataset", "Source", "Raw (S3)", "Clean",
                  "Differences explained"], rows, size=11, row_h=0.3, align=[L, R, R, R, L], max_h=h)
        ax, ay, aw, ah = a2
        sw = self.d.integ["service_windows"]
        rows = [[("trips_enriched", {"font": MONO, "size": 9.5}), "silver trips + stations, regions, weather",
                 f"{self.gold['trips_enriched']:,}", "= clean trips: left joins keep every trip"
                 if not self.scope["out_of_scope"] else f"= clean trips − {self.scope['out_of_scope']:,} outside Q3"],
                [("station_day_weather", {"font": MONO, "size": 9.5}), "silver stations × days + trips",
                 f"{self.gold['station_day_weather']:,}", f"= {sw['stations']} stations × their days in service"],
                [("daily_weather_ridership", {"font": MONO, "size": 9.5}), "weather_daily + trips",
                 f"{self.gold['daily_weather_ridership']:,}", f"= {self.n_days} study days, Jul 1–Sep 30"]]
        add_table(s, ax, ay + 0.01, [2.12, 1.75, 0.85, 1.66], ["Curated table", "Built from", "Rows",
                  "Expected rows and why"], [[[r[0]], r[1], r[2], r[3]] for r in rows], size=10.5, row_h=0.3,
                  align=[L, L, R, L], max_h=ah)
        bx, by, bw, bh = a3
        top = self.stats(s, bx, by, bw, [(f"{self.passed} / {len(self.checks)}",
                                          "key, reconciliation and source recount checks pass")],
                         big=22, label_size=11) + 0.14
        uniq = [kc for kc in self.d.valid["key_checks"] if kc["unique_expected"] and kc["table"].split(".")[1].endswith("gold")]
        add_text(s, bx, by + top, bw, bh - top, [
            bullet("No NULL join keys in any gold table"),
            bullet("Unique where expected: " + "; ".join(f"{kc['key'].replace(', ', ' + ')} ({kc['rows']:,} rows)"
                                                          for kc in uniq) + ": 0 duplicates"),
            bullet("All counts and checks: Appendix C")], size=11, before=3, line=1.2)
        return s

    # ---- 11 step 6: record traces
    def traces(self, s):
        tr = self.d.valid["traces"]
        ch, trip, sta, wea = tr["chosen"], tr["trip"], tr["station"], tr["weather"]
        src_t, sil_t, gte = trip["source_postgresql"], trip["silver_trips"], trip["gold_trips_enriched"]
        src_s, sil_s, gsd = sta["source_mongodb"], sta["silver_stations"], sta["gold_station_day_weather"]
        src_w, sil_w, gdw = wea["source_mongodb"], wea["silver_weather_daily"], wea["gold_daily_weather_ridership"]
        raw = ch["station_short_name_raw"]
        space = "trailing space" if raw.endswith(" ") else "leading space" if raw.startswith(" ") else "as stored"

        def raw_file(rec):
            return rec["raw_s3_line"].split("\n", 1)[0].rsplit("/", 1)[-1]
        records = [
            ("Shape 3", "Text 4", "Record 1 · a trip", [
                ("Key", f"ride_id {ch['ride_id']}"),
                ("Source · PostgreSQL public.trips", f"{src_t['rideable_type'].replace('_', ' ')}, {src_t['member_casual']} "
                 f"rider, started {src_t['started_at'][:19]}; start_station_id '{src_t['start_station_id']}' ({space})"),
                (f"S3 raw · {raw_file(trip)}", "the same CSV line, the space still in the station code"),
                ("Clean · silver.trips", f"start_station_id '{sil_t['start_station_id']}', trip_date {sil_t['trip_date']}, "
                 f"{sil_t['duration_minutes']} min, no flags set"),
                ("Curated · gold.trips_enriched", f"start municipality {gte['start_region']}, {gte['start_capacity']} "
                 f"docks; {gte['precip_category']} ({gte['prcp_in']} in), {gte['day_type']}"),
            ]),
            ("Shape 6", "Text 7", "Record 2 · its start station", [
                ("Key", f"short_name '{src_s['short_name']}' → station_id '{sil_s['station_short_name']}'"),
                ("Source · MongoDB gbfs.station_information", f"{src_s['name']}, capacity {src_s['capacity']}, "
                 f"rental_methods [{', '.join(src_s['rental_methods'])}], nested rental_uris"),
                (f"S3 raw · {raw_file(sta)}", "the identical JSON document on one line"),
                ("Clean · silver.stations", f"station_short_name '{sil_s['station_short_name']}', rental_uri_android and "
                 f"_ios columns, region_id {sil_s['region_id'] or 'null'}; {len(sta['silver_station_rental_methods'])} "
                 "rows in station_rental_methods"),
                ("Curated · gold.station_day_weather", f"on {gsd['trip_date']}: {gsd['departures']} departures, "
                 f"{gsd['arrivals']} arrivals, net flow {signed(gsd['net_flow'])}, turnover {f(gsd['turnover_per_dock']):.2f} "
                 f"per dock, {gsd['precip_category']}"),
            ]),
            ("Shape 9", "Text 10", "Record 3 · that day's weather", [
                ("Key", f"DATE {src_w['DATE']}, station {src_w['STATION']}"),
                ("Source · MongoDB noaa.daily_summaries", f"strings as published: PRCP \"{src_w['PRCP']}\", TMAX "
                 f"\"{src_w['TMAX']}\", WDF2 \"{src_w['WDF2']}\" (space-padded)"),
                (f"S3 raw · {raw_file(wea)}", "the identical JSON line, values still padded"),
                ("Clean · silver.weather_daily", f"prcp_in {sil_w['prcp_in']}, tmax_f {sil_w['tmax_f']}, wind direction "
                 f"{sil_w['fastest_2min_wind_dir_deg']} (trimmed and typed)"),
                ("Curated · gold.daily_weather_ridership", f"{int(gdw['total_trips']):,} trips that day, "
                 f"{gdw['precip_category']}, {gdw['day_type']}, {f(gdw['trips_per_dock']):.2f} trips per dock"),
            ]),
        ]
        for box, head, heading, items in records:
            paras = []
            for i, (label, value) in enumerate(items):
                paras += [para(B(label, color=NAVY), before=0 if i == 0 else 8), para(value, before=1)]
            add_text(s, *self.box(s, box, head, heading=heading), paras, size=11, line=1.25)
        self.drop(s, "Text 5", "Text 8", "Text 11")
        rc = self.recompute
        recount = (f" {sum(r['result'] == 'PASS' for r in rc)} of {len(rc)} gold numbers match a recount in "
                   "PostgreSQL." if rc else "")
        add_text(s, 0.9, 6.46, 11.54, 0.28, [para((f"All three records meet in gold on {ch['date']}.{recount} "
                 "Records: docs/generated/step6_record_traces.md", {"italic": True}))], size=11, color=GRAY)
        return s

    # ---- 12 step 7: serving
    def serving(self, s):
        x, y, w, h = self.box(s, "Shape 3", "Text 4")
        a2 = self.box(s, "Shape 6", "Text 7")
        self.drop(s, "Text 5", "Text 8")
        dbs: dict[str, list[str]] = {}
        for t in self.d.serve["catalog"]:
            dbs.setdefault(t["database"], []).append(t["table"])
        gold_db = next(db for db in dbs if db.endswith("gold"))
        silver_db = next(db for db in dbs if db.endswith("silver"))
        gold_order = ["trips_enriched", "station_day_weather", "daily_weather_ridership"]
        gold_tables = sorted(dbs[gold_db], key=lambda t: gold_order.index(t) if t in gold_order else 99)
        add_text(s, x, y, w, h, [
            para(B("Database "), M(gold_db, 11.5, bold=True), " (curated, read by the queries)", color=NAVY),
            *[bullet(M(t, 10.5)) for t in gold_tables],
            para(B("Database "), M(silver_db, 11.5, bold=True), " (clean)", color=NAVY, before=10),
            para(M(", ".join(sorted(dbs[silver_db])), 10)),
            para(B("How tables are registered", color=NAVY), before=12),
            bullet("Spark writes every table through Iceberg's GlueCatalog, so its Glue entry (table type ICEBERG and the "
                   "metadata location) is created as the table is written"),
            bullet("Step 7 lists the catalog with boto3 as evidence; Glue runs on Floci"),
        ], size=11.5, before=4, line=1.25)
        x, y, w, h = a2
        paras = []
        for i, q in enumerate(self.d.serve["queries"]):
            purpose = QUERY_NOTES.get(q["name"], (q["title"], []))[0]
            paras.append(para(M(q["name"], 10.5, bold=True, color=NAVY), (f"   {purpose}", {"size": 10.5}),
                              before=0 if i == 0 else 7, line=1.2))
            limit = int(w / text_w("M", 8.5, MONO)) - 1
            paras += [para(M(self.elide(line, limit), 8.5, color=SLATE), before=1, line=1.15) for line in self.excerpt(q)]
        paras.append(para((f"Saved as Athena named queries in workgroup {self.d.serve['workgroup']}; the first run creates them, "
                           "re-runs update them in place, and each run executes the stored SQL. Floci keeps no CREATE VIEW, so saved queries stand in for "
                           "views. Full SQL: Appendix B.", {"italic": True}), size=10.5, color=GRAY, before=10, line=1.2))
        add_text(s, x, y, w, h, paras, size=10.5)
        return s

    # ---- 13 findings (+ one detail slide per business question)
    def findings(self, s):
        T = self.T
        a1 = self.box(s, "Shape 3", "Text 4", h=3.55, heading="Business question 1 · Weather sensitivity")
        a2 = self.box(s, "Shape 6", "Text 7", h=3.55, heading="Business question 2 · Peak-day station pressure")
        a3 = self.box(s, "Shape 9", "Text 10", y=5.33, h=1.05)
        self.drop(s, "Text 5", "Text 8", "Text 11")
        x, y, w, h = a1
        add_text(s, x, y, w, 0.4, "Average trips per day by rain category, Q3 2026 (saved query bq1_ridership_by_precip)",
                 size=10.5, color=GRAY, line=1.2)
        cats = ["Dry", "Light rain", "Heavy rain"]
        cd = CategoryChartData()
        cd.categories = cats
        for dt in ("Weekday", "Weekend/Holiday"):
            cd.add_series(dt, [f(self.precip[(dt, c_)]["avg_daily_trips"]) for c_ in cats])
        gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(x), Inches(y + 0.38), Inches(w), Inches(1.65), cd)
        plot = style_chart(gf.chart, legend=True)
        plot.gap_width, plot.overlap = 60, -5
        plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
        for ser, col in zip(plot.series, (NAVY, SKY)):
            ser.format.fill.solid()
            ser.format.fill.fore_color.rgb = col
        hide_value_axis(gf.chart)
        add_text(s, x, y + 2.12, w, h - 2.12, [
            f"Heavy rain cuts trips {pct(self.wk_heavy['pct_vs_dry_same_month'])[1:]} on weekdays and "
            f"{pct(self.we_heavy['pct_vs_dry_same_month'])[1:]} on weekends, light rain "
            f"{pct(self.wk_light['pct_vs_dry_same_month'])[1:]} and {pct(self.we_light['pct_vs_dry_same_month'])[1:]}, "
            "each vs. dry days of the same month. Per dock, "
            f"{and_list([r['region_name'] for r in self.most3])} lose the most on wet days."], size=12, line=1.25)
        x, y, w, h = a2
        add_text(s, x, y, w, 0.4, "Daily dock turnover on good riding days, top 6; dark = on Mass Ave "
                 "(saved query bq2_station_turnover_good_days)", size=10.5, color=GRAY, line=1.2)
        top = self.turnover[:6][::-1]                       # bar charts draw the first category at the bottom
        cd = CategoryChartData()
        cd.categories = [clip(short_name(r["station_name"]), 30) for r in top]
        cd.add_series("Turnover per dock", [f(r["turnover_per_dock_good_days"]) for r in top])
        gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(x), Inches(y + 0.38), Inches(w), Inches(1.65), cd)
        plot = style_chart(gf.chart, num_fmt='0.0"×"')
        plot.gap_width = 40
        plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
        color_points(plot.series[0], [NAVY if on_mass_ave(r["station_name"]) else SKY for r in top])
        hide_value_axis(gf.chart)
        tf_, te_ = self.top_fill, self.top_empty
        add_text(s, x, y + 2.12, w, h - 2.12, [
            f"The busiest docks turn over {self.lo_turn:.0f}–{self.hi_turn:.0f}× a day on good days{self.mass_txt}. "
            f"{short_name(tf_['station_name'])} gains {f(tf_['avg_daily_net_flow']):.0f} bikes a day while "
            f"{short_name(te_['station_name'])} loses {abs(f(te_['avg_daily_net_flow'])):.0f}."], size=12, line=1.25)
        x, y, w, h = a3
        miss = self.j["trips_to_gbfs_start"]["trip_rows_code_not_in_gbfs"] / self.j["total_trips"]
        heavy = sum(int(r["days"]) for (_, cat), r in self.precip.items() if cat == "Heavy rain")
        lims = [f"GBFS is a December snapshot: {miss:.0%} of Q3 trips start at codes missing from it",
                "One weather station (Logan) and daily rain totals",
                f"Few extreme days ({heavy} heavy-rain, {self.hot['dry_days']} hot), summer only",
                "Daily net flow hides intra-day swings (morning drain, evening fill)"]
        cw = (w - 0.3) / 2
        add_text(s, x, y, cw, h, [bullet(t) for t in lims[:2]], size=11, before=2, line=1.2)
        add_text(s, x + cw + 0.3, y, cw, h, [bullet(t) for t in lims[2:]], size=11, before=2, line=1.2)
        return [s, self.findings_bq1(s), self.findings_bq2(s)]

    def findings_bq1(self, src):
        sl = self.T.clone_frame(src, "FINDINGS", "Business Question 1 in Detail: Weather and Demand")
        x, y, w, h = add_card(sl, 0.90, 1.68, 6.95, 4.70, heading="Wet-day change in departures per dock, by municipality")
        reg = sorted(self.region, key=lambda r: f(r["pct_change_wet_vs_dry"]), reverse=True)   # smallest drop at the bottom
        cd = CategoryChartData()
        cd.categories = [r["region_name"].replace(" (no region_id)", "*") for r in reg]
        cd.add_series("Change vs. dry days", [abs(f(r["pct_change_wet_vs_dry"])) for r in reg])
        gf = sl.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(x), Inches(y), Inches(w), Inches(3.3), cd)
        plot = style_chart(gf.chart, num_fmt='"−"0"%"')
        plot.gap_width = 45
        plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
        most = {r["region_name"] for r in self.most3}
        color_points(plot.series[0], [RED if r["region_name"] in most else NAVY for r in reg])
        hide_value_axis(gf.chart)
        add_text(sl, x, y + 3.38, w, 0.6, "Departures per dock on wet days (at least 0.01 in of rain at Logan) vs. dry days "
                 "of the same month and day type. Red: the three most rain-sensitive municipalities. * Unassigned = stations without a "
                 f"GBFS region_id ({self.unassigned_towns}). Saved query bq1_region_weather_sensitivity.", size=10,
                 color=GRAY, line=1.2)
        x, y, w, h = add_card(sl, 8.0, 1.68, 4.44, 4.70, heading="Who stops riding, and heat")
        cy = y + 0.14 + self.stats(sl, x, y, w, [
            (f"{pct(self.wk_heavy['pct_casual_vs_dry'])} / {pct(self.wk_heavy['pct_member_vs_dry'])}",
             "casual / member trips, heavy-rain weekdays vs. dry"),
            (f"{pct(self.wk_light['pct_vs_dry_same_month'])} / {pct(self.we_light['pct_vs_dry_same_month'])}",
             "light rain: weekday / weekend trips vs. dry")], big=20, label_size=10.5)
        bl = self.by_loss
        volume = (f"In volume, {bl[0]['region_name']} loses ≈{n(bl[0]['departures_lost_per_wet_day'])} departures per wet "
                  f"day and {bl[1]['region_name']} ≈{n(bl[1]['departures_lost_per_wet_day'])}: smaller drops in percent, "
                  "on far more docks.")
        vh = paras_h(volume, w, size=11, line=1.25)
        add_text(sl, x, cy, w, vh, volume, size=11, line=1.25)
        cy += vh + 0.16
        add_text(sl, x, cy, w, 0.22, B("Heat (dry days only)", color=NAVY), size=11.5, line=1.2)
        cy += 0.28
        rows = [[band_label(r["temp_band"]), r["dry_days"], n(r["avg_daily_trips"]), n(r["expected_at_65_89F"]),
                 pct(r["pct_vs_65_89F_same_month"], 1)] for r in self.temp]
        cy += add_table(sl, x, cy, [1.0, 0.55, 0.78, 0.9, 0.77], ["Daily high", "Days", "Trips", "Expected", "vs."],
                        rows, size=10, row_h=0.25, align=[L, R, R, R, R]) + 0.08
        hs = self.heat
        note = (f"Expected = average dry 65–89 °F day of the same month and day type. Hot days range from "
                f"{pct(hs['worst_pct'], 1)} ({hs['worst_txt']}) to {pct(hs['best_pct'], 1)}; without the two worst the "
                f"other {hs['rest_days']} average {pct(hs['rest_pct'], 1)}. Queries bq1_ridership_by_temperature, "
                "bq1_hot_days_vs_expected.")
        add_text(sl, x, cy, w, y + h - cy, note, size=9.5, color=GRAY, line=1.2)
        if cy + paras_h(note, w, size=9.5, line=1.2) > y + h + 0.02:
            warn(sl, "the heat note does not fit the card")
        return sl

    def findings_bq2(self, src):
        sl = self.T.clone_frame(src, "FINDINGS", "Business Question 2 in Detail: Station Pressure on Good Days")
        x, y, w, h = add_card(sl, 0.90, 1.68, 6.95, 4.70, heading="Highest daily dock turnover on good riding days")
        shown = self.turnover[:10]
        rows = [[r["turnover_rank"], [(r["station_name"], {"bold": True, "color": NAVY} if on_mass_ave(r["station_name"])
                                       else {})], r["region_name"], r["capacity"],
                 f"{f(r['turnover_per_dock_good_days']):.1f}×", f"{f(r['turnover_per_dock_other_days']):.1f}×"]
                for r in shown]
        col_w = [0.35, 2.86, 1.2, 0.6, 0.75, 0.75]
        th = add_table(sl, x, y, col_w, ["#", "Station", "Municipality", "Docks", "Good days", "Other days"], rows,
                       size=10.5, row_h=0.29, align=[C, L, L, R, R, R], max_h=h - 0.45)
        add_text(sl, x, y + th + 0.12, w, 0.36, f"Turnover = (departures + arrivals) / docks, averaged over the "
                 f"{shown[0]['good_days']} good riding days (dry, high 65–89 °F). Bold = on Mass Ave. Saved query "
                 "bq2_station_turnover_good_days.", size=10, color=GRAY, line=1.2)
        x, y, w, h = add_card(sl, 8.0, 1.68, 4.44, 4.70, heading="Where bikes pile up and run out")
        hs = sorted(self.hotspots[:8], key=lambda r: f(r["net_flow_per_dock"]))      # most negative at the bottom
        vals = [f(r["net_flow_per_dock"]) for r in hs]
        cd = CategoryChartData()
        cd.categories = [clip(short_name(r["station_name"]), 24) for r in hs]
        cd.add_series("Net flow per dock", vals)
        gf = sl.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(x), Inches(y), Inches(w), Inches(2.3), cd)
        plot = style_chart(gf.chart, num_fmt='+0.00;"−"0.00')
        plot.gap_width = 40
        plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
        ser = plot.series[0]
        ser.invert_if_negative = False
        color_points(ser, [NAVY if v > 0 else RED for v in vals])
        va = gf.chart.value_axis                      # leave room beside the bars for their labels
        lo, hi = min(vals + [0]), max(vals + [0])
        va.minimum_scale = lo - 0.45 * (hi - lo) if lo < 0 else 0
        va.maximum_scale = hi + 0.35 * (hi - lo)
        gf.chart.category_axis.tick_label_position = XL_TICK_LABEL_POSITION.LOW
        hide_value_axis(gf.chart)
        def flows(rows):     # a no-break space keeps each number on the line of its station's last word
            return ", ".join(f"{short_name(r['station_name'])}{NBSP}{signed(r['avg_daily_net_flow'])}" for r in rows[:3])
        lists = [para(B("Fills, remove bikes: ", color=NAVY), flows(self.fills)),
                 para(B("Empties, deliver bikes: ", color=RED), flows(self.empties), before=6)]
        lh = paras_h(lists, w, size=10.5, line=1.25)
        add_text(sl, x, y + 2.38, w, lh, lists, size=10.5, line=1.25)
        note = ("Bars: net flow per dock per good day, (arrivals − departures) / docks; lists: bikes a day. Saved query "
                "bq2_rebalancing_hotspots_good_days.")
        nh = paras_h(note, w, size=10, line=1.2)
        add_text(sl, x, max(y + 2.38 + lh + 0.14, y + h - nh), w, nh, note, size=10, color=GRAY, line=1.2)
        if y + 2.38 + lh + 0.14 + nh > y + h + 0.02:
            warn(sl, "the rebalancing lists and their note do not fit the card")
        return sl

    # ---- appendix
    def appendix(self, s):
        self.toc_area = self.box(s, "Shape 3", "Text 4", heading="Appendix contents")
        self.drop(s, "Text 5", "Text 6")
        self.toc_slide = s
        a, b, c_, d_ = [self.app_manifests(s)], self.app_sql(s), self.app_checks(s), [self.app_run(s)]
        self.app_groups = [
            ("Appendix A", "Dataset manifests: source, extract query, time window, S3 file, size, MD5 and row counts "
                           "for each bronze load", a),
            ("Appendix B", f"Complete SQL of the {self.nq_word} saved Athena queries", b),
            ("Appendix C", "Row counts at every stage, every validation check and the reconciliations", c_),
            ("Appendix D", "Containers, step run times, how the results were verified, and next steps", d_),
        ]
        return [s] + a + b + c_ + d_

    def fill_toc(self, order, supports):
        pos = {sl.part: i + 1 for i, sl in enumerate(order)}
        rows = []
        for (label, what, slides), (step, main) in zip(self.app_groups, supports):
            first, last = pos[slides[0].part], pos[slides[-1].part]
            rows.append([[(label, {"bold": True})], what, f"{first}" if first == last else f"{first}–{last}",
                         f"{step} (slide {pos[main.part]})"])
        x, y, w, h = self.toc_area
        th = add_table(self.toc_slide, x, y + 0.02, [1.35, 6.5, 1.0, 2.25], ["Appendix", "Contents", "Slides", "Supports"],
                       rows, size=12, row_h=0.5, align=[L, L, C, L], max_h=h)
        add_text(self.toc_slide, x, y + 0.02 + th + 0.22, w, 0.24, [para(("Each appendix slide carries its letter in the "
                 "step label, and the main slide it supports points to it.", {"italic": True}))], size=11.5, color=GRAY,
                 line=1.2)

    def app_manifests(self, src):
        sl = self.T.clone_frame(src, "APPENDIX A", "Dataset Manifests")
        man = self.d.bronze["manifests"]
        transforms = sorted({m["transformation_applied"] for m in man})
        note = [para((f"Transformation applied to all {len(man)} datasets: {'; '.join(transforms)}. Copies of the "
                      "manifests: docs/generated/manifests/.", {"italic": True}))]
        nh = paras_h(note, 11.54, size=10, line=1.2)
        note_y = 6.74 - nh                              # the note ends just above the footer
        card_h = (note_y - 0.12 - 1.68 - 0.15) / 2
        for k, m in enumerate(man):
            bx, by = 0.90 + (k % 2) * 5.86, 1.68 + (k // 2) * (card_h + 0.15)
            add_card(sl, bx, by, 5.68, card_h)
            x, y, w, h = bx + 0.22, by + 0.16, 5.24, card_h - 0.28
            fl, t0, t1 = m["files"][0], m["extract_started_at_utc"], m["extract_finished_at_utc"]
            add_text(sl, x, y, w, h, [
                para(B(m["dataset"]), size=12.5, line=1.2),
                para(B("Source: "), f"{m['source_system']}, {m['source_object']}", before=4),
                para(B("Extract: "), M(m["extract_query"], 9)),
                para(B("Extracted: "), f"{t0[:10]} {t0[11:19]} → {t1[11:19]} UTC"),
                para(B("File: "), M(fl["s3_key"], 9)),
                para(f"{fl['format']} · {fl['bytes']:,} bytes · MD5 ", M(fl["md5"], 9)),
                para(B("Rows: "), f"Step 2 {m['row_count_step2_baseline']:,} · at extract {m['row_count_in_source_at_extract']:,}"
                     f" · extracted {m['row_count_extracted']:,} · in S3 {m['row_count_in_s3']:,} · "
                     f"{'match' if m['counts_match_baseline'] else 'MISMATCH'}"),
            ], size=10, before=2, line=1.2)
        add_text(sl, 0.9, note_y, 11.54, nh, note, size=10, color=GRAY, line=1.2)
        return sl

    def app_sql(self, src):
        size, avail, width = 8, 4.3, 5.24
        char_w = text_w("M", size, MONO)               # Courier New: every character has the same width
        per = int(width / char_w) - 1
        line_h = round(size * 1.15, 1) / 72
        items = []                                      # (kind, text, query, height, hanging indent)
        for q in self.d.serve["queries"]:
            items.append(("head", f"{q['name']} · {q['bq']}", q["name"], 0.24, 0.0))
            for raw in q["sql"].splitlines():
                if raw.strip():
                    text = condense(raw)
                    lines, hang = code_lines(text, per)
                    items.append(("code", text, q["name"], lines * line_h, hang * char_w))
            items.append(("gap", "", q["name"], 0.09, 0.0))
        columns, cur, used = [], [], 0.0
        for item in items:
            kind, _, name, hgt, _ = item
            if kind == "gap" and not cur:
                continue
            if cur and used + hgt > avail:
                columns.append(cur)
                cur, used = [], 0.0
                if kind == "gap":
                    continue
                if kind == "code":
                    cur, used = [("head", f"{name} (continued)", name, 0.24, 0.0)], 0.24
            cur.append(item)
            used += hgt
        if cur:
            columns.append(cur)
        pairs = [columns[i:i + 2] for i in range(0, len(columns), 2)]
        slides = []
        for p_i, cols in enumerate(pairs):
            sl = self.T.clone_frame(src, "APPENDIX B", f"Saved Query SQL ({p_i + 1} of {len(pairs)})")
            for c_i, col in enumerate(cols):
                x, y, w, h = add_card(sl, 0.90 + c_i * 5.86, 1.68, 5.68, 4.70)
                paras = []
                for kind, text, _, _, hang in col:
                    if kind == "head":
                        paras.append(para(B(text, color=NAVY), size=10, before=0 if not paras else 4, line=1.3))
                    elif kind == "gap":
                        paras.append(para(" ", size=4, before=0, line=1.0))
                    else:
                        paras.append(para(M(text, size, color=INK), size=size, before=0, line=1.15, hang=hang))
                add_text(sl, x, y, w, h, paras)
            slides.append(sl)
        add_text(slides[-1], 0.9, 6.47, 11.54, 0.3, [para(("Exactly the SQL stored in Athena, with alignment spaces "
                 "condensed. Source files: pipeline/sql/; the run's copy: results/athena/saved_queries.sql.",
                 {"italic": True}))], size=10.5, color=GRAY)
        return slides

    def app_checks(self, src):
        T, v = self.T, self.d.valid
        names = {"bluebikes_trips": "Trips", "gbfs_station_information": "GBFS stations",
                 "gbfs_system_regions": "GBFS regions", "noaa_daily_weather": "NOAA weather"}
        def frames(title, chunks):
            """One slide per chunk of rows, each with a full-width card; yields (slide, rows, content area)."""
            for i, chunk in enumerate(chunks):
                sl = T.clone_frame(src, "APPENDIX C", title + (f" ({i + 1} of {len(chunks)})" if len(chunks) > 1 else ""))
                slides.append(sl)
                yield sl, chunk, add_card(sl, 0.90, 1.68, 11.54, 4.70)

        slides = []
        rows = [[names.get(r["dataset"], r["dataset"]), r["stage"], f"{r['count']:,}", r["note"]] for r in v["counts"]]
        col_w, head = [1.3, 4.0, 0.95, 4.85], ["Dataset", "Stage", "Count", "Note"]
        for sl, chunk, (x, y, w, h) in frames("Row Counts at Every Stage", pages(rows, col_w, 10, 0.24, 4.3, head)):
            add_table(sl, x, y, col_w, head, chunk, size=10, row_h=0.24, align=[L, L, R, L], max_h=h)
        keys = v["key_checks"]
        rows = [[kc["table"].replace("lake.", ""), kc["key"], kc["filter"] or "–", f"{kc['rows']:,}", kc["null_keys"],
                 "–" if kc["duplicate_keys"] is None else kc["duplicate_keys"], kc["result"],
                 kc["note"].replace("`", "")] for kc in keys]   # notes carry markdown code marks
        col_w = [2.65, 1.95, 1.5, 0.8, 0.55, 0.6, 0.62, 2.43]
        head = ["Table", "Key", "Filter", "Rows", "Nulls", "Dupes", "Result", "Note"]
        title = f"Key Checks: {sum(kc['result'] == 'PASS' for kc in keys)} of {len(keys)} Pass"
        for sl, chunk, (x, y, w, h) in frames(title, pages(rows, col_w, 9.5, 0.22, 4.3, head)):
            add_table(sl, x, y, col_w, head, chunk, size=9.5, row_h=0.22, align=[L, L, L, R, R, R, C, L], max_h=h)
        recon = v["reconciliation"]
        shows = {"trips_enriched rows": "the left joins neither drop nor duplicate a trip",
                 "SUM(daily.total_trips)": "the daily table counts every study-period trip exactly once",
                 "SUM(station_day.departures)": "each matched departure lands in exactly one station-day",
                 "SUM(station_day.arrivals)": "the same for arrivals, on the day they ended",
                 "SUM(daily.trips_from_gbfs_stations)": "the two gold aggregates agree with each other",
                 "station_day rows =": "every station has one row per day of its service window",
                 "station_day rows outside": "and none outside it",
                 "SUM(daily.docks_in_service)": "docks in service per day agree with the station-days",
                 "daily rows": "one row for every day of the study period"}
        rows = [[r["check"], f"{r['left']:,}", f"{r['right']:,}", r["result"],
                 next((t for k, t in shows.items() if r["check"].startswith(k)), "")] for r in recon]
        col_w, head = [4.65, 1.05, 1.05, 0.8, 3.55], ["Check (left = right)", "Left", "Right", "Result", "What it shows"]
        title = f"Reconciliation Checks: {sum(r['result'] == 'PASS' for r in recon)} of {len(recon)} Pass"
        for sl, chunk, (x, y, w, h) in frames(title, [rows]):
            th = add_table(sl, x, y, col_w, head, chunk, size=10, row_h=0.3, align=[L, R, R, C, L], max_h=h - 0.5)
            add_text(sl, x, y + th + 0.14, w, 0.36, [para((
                "Each check computes the same quantity two independent ways; Step 6 stops the pipeline with a "
                f"non-zero exit code if any of the {len(self.checks)} checks fails.", {"italic": True}))],
                size=10.5, color=GRAY, line=1.2)
        if self.recompute:
            rows = [[r["check"].split("  vs  ")[0], r["check"].split("  vs  ")[1], f"{r['source_count']:,}",
                     f"{r['gold']:,}", r["result"]] for r in self.recompute]
            col_w, head = [4.2, 4.6, 0.85, 0.85, 0.6], ["Counted in PostgreSQL (plain SQL)", "Gold number", "Source",
                                                         "Gold", "Result"]
            title = (f"Source Recounts: {sum(r['result'] == 'PASS' for r in self.recompute)} of {len(self.recompute)} "
                     "Pass")
            for sl, chunk, (x, y, w, h) in frames(title, [rows]):
                th = add_table(sl, x, y, col_w, head, chunk, size=10, row_h=0.32, align=[L, L, R, R, C], max_h=h - 0.9)
                add_text(sl, x, y + th + 0.16, w, 0.7, [para((
                    "The traced records' gold numbers counted again from the trips table in PostgreSQL, with no "
                    "pipeline code: station codes trimmed and upper-cased in SQL, missing end codes restored from the "
                    "station name by the same rule as Step 4, probable duplicates subtracted. The SQL of each count: "
                    "docs/generated/step6_record_traces.md.", {"italic": True}))], size=10.5, color=GRAY, line=1.25)
        return slides

    def app_run(self, src):
        sl = self.T.clone_frame(src, "APPENDIX D", "Pipeline Run and Verification")
        roles = {"postgres": "Trips source system", "mongo": "GBFS and NOAA source system",
                 "floci": "S3, Glue, Athena, STS on :4566", "floci-duck": "DuckDB engine for Floci's Athena",
                 "pipeline": "Runs Steps 2–7 (PySpark, Iceberg)"}
        services = re.findall(r"image:\s*(\S+)\s*\n\s*container_name:\s*(\S+)", self.d.compose)
        rows = [[[(cname.replace("bluebikes-", ""), {"font": MONO, "size": 10})], [(img, {"font": MONO, "size": 9})],
                 roles.get(cname.replace("bluebikes-", ""), "")] for img, cname in services]
        col_w, head = [1.05, 2.3, 2.41], ["Service", "Image", "Role"]
        card_h = 0.55 + row_heights([head], col_w, 10, 0.27, bold=True)[0] + table_height(rows, col_w, 10, 0.27) + 0.16
        x, y, w, h = add_card(sl, 0.90, 1.68, 6.2, card_h, heading="Containers (docker-compose.yml)")
        add_table(sl, x, y, col_w, head, rows, size=10, row_h=0.27, max_h=h)
        ty = 1.68 + card_h + 0.15
        x, y, w, h = add_card(sl, 0.90, ty, 6.2, 6.38 - ty, heading="Step run times, recorded run")
        tags = {"pipeline.preflight": "Preflight", "pipeline.step2_bootstrap_sources": "Step 2 sources",
                "pipeline.step3_extract_load": "Step 3 bronze", "pipeline.step4_clean": "Step 4 silver",
                "pipeline.step5_integrate": "Step 5 gold", "pipeline.step6_validate": "Step 6 checks",
                "pipeline.step7_serve": "Step 7 Athena"}
        mins, secs = divmod(self.run_secs, 60)
        steps = self.d.timings
        tw = [(w - 0.85) / len(steps)] * len(steps) + [0.85]
        th = add_table(sl, x, y, tw, [[(tags.get(r["module"], r["step"].split("|")[0].strip()), {"size": 9.5})]
                                      for r in steps] + ["Total"],
                       [[f"{int(r['seconds'])} s" for r in steps] + [[(f"{mins} min {secs} s", {"bold": True})]]],
                       size=10, row_h=0.3, align=[C] * (len(steps) + 1), max_h=h)
        slow = max(steps, key=lambda r: int(r["seconds"]))
        add_text(sl, x, y + th + 0.14, w, h - th - 0.14, [para(
            f"{slow['step'].split('|')[0].strip()} ({STEP_LABELS.get(slow['module'], 'the slowest step')}) takes the "
            f"longest: {int(slow['seconds'])} of {self.run_secs} s. The run started "
            f"{steps[0]['started_utc'][:16].replace('T', ' ')} UTC; the Pipeline Architecture slide (Step 1) describes "
            "each step.")], size=10.5, color=GRAY, line=1.25)
        x, y, w, h = add_card(sl, 7.25, 1.68, 5.19, 4.70, heading="How the results were verified")
        when = self.d.timings[0]["started_utc"][:10] if self.d.timings else self.d.bronze["load_date"]
        rerun = any(m["objects_replaced_in_prefix"] for m in self.d.bronze["manifests"])
        refs = [dl.get("matches_reference") for dl in self.d.baseline["downloads"]]
        sha_note = (f"All {len(refs)} source files match the SHA-256 of the copies behind these results"
                    if refs and all(r is True for r in refs) else
                    f"{sum(r is not True for r in refs)} of {len(refs)} source files differ from (or have no) "
                    "reference SHA-256: the counts may differ from the documented run")
        add_text(sl, x, y, w, h, [
            bullet(f"{when}: run from a fresh copy on empty volumes, then re-run the same day"
                   + (" (recorded)" if rerun else "") + "; both exit 0 with identical results"),
            bullet(f"{self.passed} of {len(self.checks)} validation checks pass; any failure stops the run with a "
                   "non-zero exit code"),
            bullet("Athena's results (DuckDB inside Floci) match Spark SQL on the same gold tables, cell by cell"),
            bullet(sha_note),
            bullet("An emulator shows the code is correct, not how fast or cheap it would be on real AWS"),
            para(B("Next steps", color=NAVY), size=14, before=14),
            bullet("Snapshot GBFS daily so station attributes match each trip date"),
            bullet("Extend to a full year for winter and shoulder seasons"),
            bullet("Hourly weather and hourly net flow for rebalancing schedules"),
            bullet("Map unassigned stations to municipalities with a boundary file"),
            bullet("Schedule the pipeline and alert on the validation checks"),
        ], size=11, before=5, line=1.25)
        return sl

    # ---- assemble
    def build(self) -> Presentation:
        T = self.T
        title, summary, plan, arch, setup = (self.title(T[1]), self.summary(T[2]), self.plan(T[3]),
                                             self.architecture(T[4]), self.setup(T[5]))
        sources, bronze, cleaning = self.sources(T[6]), self.bronze(T[7]), self.cleaning(T[8])
        integration = self.integration(T[9])
        validation, traces, serving = self.validation(T[10]), self.traces(T[11]), self.serving(T[12])
        findings = self.findings(T[13])
        appendix = self.appendix(T[14])
        T.delete(T[0])                                  # "Delete this slide before submitting your deck."
        order = [title, summary, plan, arch, setup, sources, bronze, cleaning, *integration, validation, traces,
                 serving, *findings, *appendix]
        T.reorder(order)
        T.renumber()
        self.fill_toc(order, [("Step 3", bronze), ("Step 7", serving), ("Step 6", validation), ("Setup", setup)])
        T.finish(f"{CONTEXT}: DS 4300 Project 2 report", "Bluebikes ELT pipeline: trips, GBFS stations and NOAA weather")
        return T.prs


# ----------------------------------------------------------------------------- answers markdown
def answers_markdown(d: Data) -> str:
    precip = {(r["day_type"], r["precip_category"]): r for r in d.query("bq1_ridership_by_precip")}
    region = d.query("bq1_region_weather_sensitivity")
    temp = d.query("bq1_ridership_by_temperature")
    turnover = d.query("bq2_station_turnover_good_days")
    hotspots = d.query("bq2_rebalancing_hotspots_good_days")
    wk, we = precip[("Weekday", "Heavy rain")], precip[("Weekend/Holiday", "Heavy rain")]
    wl, wel = precip[("Weekday", "Light rain")], precip[("Weekend/Holiday", "Light rain")]
    reg_lines = "\n".join(f"| {r['region_name']} | {r['docks']} | {r['dry_departures_per_dock']} | "
                          f"{r['light_rain_departures_per_dock']} | {r['heavy_rain_departures_per_dock']} | "
                          f"{pct(r['pct_change_wet_vs_dry'], 1)} | {n(r['departures_lost_per_wet_day'])} |" for r in region)
    def months(r):
        return r["first_month"] if r["first_month"] == r["last_month"] else f"{r['first_month']} to {r['last_month']}"
    temp_lines = "\n".join(f"| {r['temp_band']} | {r['dry_days']} | {months(r)} | "
                           f"{n(r['avg_daily_trips'])} | {n(r['expected_at_65_89F'])} | "
                           f"{pct(r['pct_vs_65_89F_same_month'], 1)} | {pct(r['worst_day_pct'], 1)} to "
                           f"{pct(r['best_day_pct'], 1)} | {f(r['casual_share']):.1%} |" for r in temp)
    hot_days = d.query("bq1_hot_days_vs_expected")
    hot_day_lines = "\n".join(f"| {r['trip_date']} | {r['day_of_week']} | {r['day_type']} | {r['tmax_f']} | "
                               f"{n(r['total_trips'])} | {n(r['expected_at_65_89F'])} | {pct(r['pct_vs_expected'], 1)} |"
                               for r in hot_days)
    hs = heat_summary(hot_days)
    turn_lines = "\n".join(f"| {r['turnover_rank']} | {r['station_name']} | {r['region_name']} | {r['capacity']} | "
                           f"{r['turnover_per_dock_good_days']} | {r['turnover_per_dock_other_days']} |" for r in turnover)
    hot_lines = "\n".join(f"| {r['imbalance_rank']} | {r['station_name']} | {r['region_name']} | {r['capacity']} | "
                          f"{r['avg_daily_net_flow']} | {r['net_flow_per_dock']} | {r['rebalancing_action']} |" for r in hotspots)
    hot = max(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    cold = min(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    hot_temp = next(r for r in temp if r["temp_band"].startswith("Hot"))
    named = [r for r in region if not r["region_name"].startswith("Unassigned")]
    by_pct = sorted(named, key=lambda r: f(r["pct_change_wet_vs_dry"]))
    by_loss = sorted(named, key=lambda r: -f(r["departures_lost_per_wet_day"]))
    every = all(f(r["pct_change_wet_vs_dry"]) < 0 for r in region)

    def names(rows):
        return ", ".join(f"{r['region_name']} ({pct(r['pct_change_wet_vs_dry'], 1)})" for r in rows)
    hotter = sum(1 for r in turnover if f(r["turnover_per_dock_good_days"]) > f(r["turnover_per_dock_other_days"]))
    hotter_txt = "All of them" if hotter == len(turnover) else f"{hotter} of the {len(turnover)}"
    return f"""# Business answers (generated from the query results)

_Source: {d.engine_note}. Regenerated by `python report/build_report.py`; tables are copies of the saved-query results._

## BQ1 - How much does wet or extreme weather reduce demand, and which municipalities lose the most rides per dock?

Every weather day is compared with its *expected* demand: the average dry day (for heat: dry 65-89 F day) of the
same month and day type. Riding grows from July to September as students return, most wet days fall in September
and every hot day in July or August, so a plain average per weather category would partly measure the month.

* **Rain.** On heavy-rain days (>= 0.25 in) the system averaged {n(wk['avg_daily_trips'])} trips per weekday against
  {n(wk['expected_if_dry'])} expected from dry weekdays of the same months (**{pct(wk['pct_vs_dry_same_month'], 1)}**), and
  {n(we['avg_daily_trips'])} against {n(we['expected_if_dry'])} on weekends/holidays (**{pct(we['pct_vs_dry_same_month'], 1)}**).
  Light rain cost less: {pct(wl['pct_vs_dry_same_month'], 1)} on weekdays and {pct(wel['pct_vs_dry_same_month'], 1)} on
  weekends. Casual riders drop more than members on heavy-rain weekdays
  ({pct(wk['pct_casual_vs_dry'], 1)} vs {pct(wk['pct_member_vs_dry'], 1)}). Against all dry days instead of same-month ones
  the light-rain weekday effect would look smaller ({pct(wl['pct_vs_all_dry_days'], 1)}).
* **Heat.** Dry days with a high of 90 F or more averaged {n(hot_temp['avg_daily_trips'])} trips against
  {n(hot_temp['expected_at_65_89F'])} expected (**{pct(hot_temp['pct_vs_65_89F_same_month'], 1)}**, {hot_temp['dry_days']} days). The
  effect is uneven: the two worst days ({'; '.join(hs['worst_two'])}) fell {pct(hs['worst_two_pct'][0], 1)} and
  {pct(hs['worst_two_pct'][1], 1)}, while the other {hs['rest_days']} hot days averaged {pct(hs['rest_pct'], 1)}. Heat costs
  demand, but with {hs['days']} hot days, a holiday among them, the size of the effect is uncertain.
* **Municipalities.** {'Every' if every else 'Almost every'} municipality loses demand on wet days (>= 0.01 in) compared with
  dry days of the same month and day type. Per dock, the most weather-sensitive are {names(by_pct[:3])}; the least are
  {names(by_pct[::-1][:3])}. In absolute terms
  {by_loss[0]['region_name']} and {by_loss[1]['region_name']} lose the most departures (about
  {n(by_loss[0]['departures_lost_per_wet_day'])} and {n(by_loss[1]['departures_lost_per_wet_day'])} per wet day) because they
  hold most of the docks.

The departures-per-dock columns are plain averages over the quarter; "wet vs dry" compares each wet day with the
municipality's dry days of the same month and day type.

| Municipality | Docks | Dry dep./dock | Light-rain dep./dock | Heavy-rain dep./dock | Wet vs dry | Departures lost per wet day |
|---|---|---|---|---|---|---|
{reg_lines}

Dry days only, by daily high (expected = average dry 65-89 F day of the same month and day type):

| Daily high | Dry days | Months | Trips/day | Expected | vs. expected | Single days | Casual share |
|---|---|---|---|---|---|---|---|
{temp_lines}

Every dry day of 90 F or more:

| Date | Day | Day type | High (F) | Trips | Expected | vs. expected |
|---|---|---|---|---|---|---|
{hot_day_lines}

## BQ2 - On good riding days, which stations are under the most pressure?

* **Turnover.** On good riding days (dry, high 65-89 F) the busiest docks turn over
  {f(turnover[-1]['turnover_per_dock_good_days']):.1f}-{f(turnover[0]['turnover_per_dock_good_days']):.1f} times a day, led by
  {turnover[0]['station_name']} ({turnover[0]['region_name']}). {hotter_txt} run hotter on good days than on other days;
  they are the candidates for extra docks or valet service.
* **Imbalance.** {hot['station_name']} gains {f(hot['avg_daily_net_flow']):.1f} bikes a day ({hot['net_flow_per_dock']} per dock) and
  needs bikes removed; {cold['station_name']} loses {abs(f(cold['avg_daily_net_flow'])):.1f} a day and needs deliveries.

| Rank | Station | Municipality | Docks | Turnover/dock (good days) | Turnover/dock (other days) |
|---|---|---|---|---|---|
{turn_lines}

| Rank | Station | Municipality | Docks | Net flow/day | Net flow/dock | Action |
|---|---|---|---|---|---|---|
{hot_lines}
"""


# ----------------------------------------------------------------------------- main
def find_soffice() -> str | None:
    for cand in (shutil.which("soffice"), shutil.which("libreoffice"),
                 r"C:\Program Files\LibreOffice\program\soffice.exe", "/Applications/LibreOffice.app/Contents/MacOS/soffice"):
        if cand and Path(cand).exists():
            return cand
    return None


def main() -> None:
    d = Data()
    prs = Report(d).build()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    prs.save(OUT)
    print(f"wrote {OUT.relative_to(ROOT)} ({len(prs.slides)} slides, on the course template)")
    if None in _FONTS.values():
        print("note: Arial or Courier New is not installed, so text fit was estimated from average glyph widths")
    for msg in WARNINGS:
        print(f"layout warning: {msg}")
    (GEN / "business_answers.md").write_text(answers_markdown(d), encoding="utf-8")
    print("wrote docs/generated/business_answers.md")
    soffice = find_soffice()
    if soffice:
        subprocess.run([soffice, "--headless", "--convert-to", "pdf", "--outdir", str(OUT.parent), str(OUT)],
                       check=True, capture_output=True, timeout=300)
        print(f"wrote {OUT.with_suffix('.pdf').relative_to(ROOT)}")
    else:
        print("LibreOffice not found - open the PPTX and export it to PDF manually")


if __name__ == "__main__":
    main()
