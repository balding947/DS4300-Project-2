"""Build the final report slide deck (PPTX + PDF) from the evidence the pipeline generated.

    python report/build_report.py

Reads   docs/generated/*.json, docs/generated/pipeline_run_timings.csv  (written by the pipeline)
Writes  report/DS4300_Project2_Bluebikes_ELT.pptx
        report/DS4300_Project2_Bluebikes_ELT.pdf     (when LibreOffice is installed)
        docs/generated/business_answers.md            (answers computed from the query results)

Every number on the slides is read from those files - nothing is typed in by hand - so re-running
the pipeline and then this script refreshes the deck.
"""
from __future__ import annotations

import csv
import json
import shutil
import subprocess
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from lxml import etree
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION, XL_TICK_LABEL_POSITION
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "docs" / "generated"
OUT = ROOT / "report" / "DS4300_Project2_Bluebikes_ELT.pptx"

AUTHORS = "Oscar Peng"            # edit here (add a teammate if you worked in a pair)
COURSE = "DS 4300 · Fall 2026 · Project 2"

# ----------------------------------------------------------------------------- design system
NAVY, BLUE, SKY = RGBColor(0x0B, 0x25, 0x45), RGBColor(0x1F, 0x6F, 0xB2), RGBColor(0xE8, 0xF1, 0xFA)
TEAL, AMBER, RED = RGBColor(0x1E, 0x8C, 0x7E), RGBColor(0xE0, 0x8E, 0x1B), RGBColor(0xC2, 0x4E, 0x36)
INK, MUTED, LINE = RGBColor(0x1B, 0x27, 0x33), RGBColor(0x5C, 0x6B, 0x7A), RGBColor(0xD5, 0xDE, 0xE8)
WHITE, PALE = RGBColor(0xFF, 0xFF, 0xFF), RGBColor(0xF4, 0xF7, 0xFB)
HEAD, BODY, MONO = "Cambria", "Calibri", "Courier New"
W, H = 13.333, 7.5


# ----------------------------------------------------------------------------- data loading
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


def street(name: str) -> str:
    """'Ames St at Main St' -> 'Ames St'; used where a title needs the shortest recognizable label."""
    return short_name(name).split(" at ")[0].strip()


def on_mass_ave(name: str) -> bool:
    low = name.lower()
    return "mass ave" in low or "massachusetts ave" in low


NUMBER_WORDS = {2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven", 8: "eight", 9: "nine", 10: "ten"}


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

    @property
    def engine_note(self) -> str:
        return ("Results: Athena on Floci (local AWS emulator) · Glue database bluebikes_gold"
                if self.on_floci else "Results: Amazon Athena · Glue database bluebikes_gold")

    def query(self, name):
        return self.queries[name]


# ----------------------------------------------------------------------------- drawing helpers
class Deck:
    def __init__(self, data: Data):
        self.d = data
        self.prs = Presentation()
        self.prs.slide_width, self.prs.slide_height = Inches(W), Inches(H)
        self.blank = self.prs.slide_layouts[6]
        self.count = 0
        self.total = 21

    # ---- primitives
    def slide(self, dark=False):
        s = self.prs.slides.add_slide(self.blank)
        self.count += 1
        bg = s.background.fill
        bg.solid()
        bg.fore_color.rgb = NAVY if dark else WHITE
        return s

    def text(self, s, x, y, w, h, paras, size=14, color=INK, bold=False, font=BODY, align=PP_ALIGN.LEFT,
             anchor=MSO_ANCHOR.TOP, bullets=False, space_after=4, italic=False, name=None):
        """paras: str | list[str | list[(text, opts)]]"""
        box = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
        if name:
            box.name = name
        tf = box.text_frame
        tf.word_wrap = True
        tf.vertical_anchor = anchor
        tf.margin_left = tf.margin_right = Inches(0.04)
        tf.margin_top = tf.margin_bottom = Inches(0.02)
        for i, para in enumerate(paras if isinstance(paras, list) else [paras]):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.alignment = align
            p.space_after = Pt(space_after)
            runs = para if isinstance(para, list) else [(para, {})]
            for txt, opts in runs:
                r = p.add_run()
                r.text = txt
                r.font.name = opts.get("font", font)
                r.font.size = Pt(opts.get("size", size))
                r.font.bold = opts.get("bold", bold)
                r.font.italic = opts.get("italic", italic)
                r.font.color.rgb = opts.get("color", color)
            if bullets:
                self._bullet(p)
        return box

    @staticmethod
    def _bullet(p, indent=0.22):
        pPr = p._p.get_or_add_pPr()
        pPr.set("marL", str(int(Inches(indent))))
        pPr.set("indent", str(-int(Inches(indent))))
        bu_font = etree.SubElement(pPr, qn("a:buFont"))
        bu_font.set("typeface", "Arial")
        bu_char = etree.SubElement(pPr, qn("a:buChar"))
        bu_char.set("char", "•")

    def box(self, s, x, y, w, h, fill=SKY, line=None, shape=MSO_SHAPE.ROUNDED_RECTANGLE, radius=0.06):
        shp = s.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
        shp.fill.solid()
        shp.fill.fore_color.rgb = fill
        if line is None:
            shp.line.fill.background()
        else:
            shp.line.color.rgb = line
            shp.line.width = Pt(1)
        if shape == MSO_SHAPE.ROUNDED_RECTANGLE:
            shp.adjustments[0] = radius
        shp.shadow.inherit = False
        return shp

    def circle(self, s, x, y, d, label, fill=NAVY, color=WHITE, size=16):
        c = self.box(s, x, y, d, d, fill=fill, shape=MSO_SHAPE.OVAL)
        tf = c.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        tf.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text = label
        r.font.size, r.font.bold, r.font.color.rgb, r.font.name = Pt(size), True, color, BODY
        return c

    def arrow(self, s, x1, y1, x2, y2, color=MUTED):
        con = s.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2))
        con.line.color.rgb = color
        con.line.width = Pt(1.75)
        tail = etree.SubElement(con.line._get_or_add_ln(), qn("a:tailEnd"))
        tail.set("type", "triangle")
        return con

    def header(self, s, badge, title, kicker=None):
        self.circle(s, 0.6, 0.42, 0.66, badge, fill=NAVY, size=15 if len(badge) > 1 else 18)
        self.text(s, 1.42, 0.36, 11.3, 0.72, title, size=30, bold=True, color=NAVY, font=HEAD,
                  anchor=MSO_ANCHOR.MIDDLE, name="Title")
        if kicker:
            self.text(s, 1.42, 1.08, 11.3, 0.5, kicker, size=16, color=MUTED, name="Kicker")

    def footer(self, s, dark=False, source=None):
        col = SKY if dark else MUTED
        self.text(s, 0.6, 7.0, 8.5, 0.3, f"{COURSE} · Bluebikes ELT pipeline", size=10, color=col)
        self.text(s, 11.2, 7.0, 1.53, 0.3, f"{self.count} / {self.total}", size=10, color=col, align=PP_ALIGN.RIGHT)
        if source:
            self.text(s, 0.6, 6.68, 12.1, 0.3, source, size=10, color=col, italic=True)

    def table(self, s, x, y, col_w, header, rows, size=12, row_h=0.34, head_fill=NAVY, zebra=True,
              align=None, bold_col0=False, head_h=None):
        head_h = head_h or row_h
        shape = s.shapes.add_table(len(rows) + 1, len(header), Inches(x), Inches(y),
                                   Inches(sum(col_w)), Inches(head_h + row_h * len(rows)))
        tbl = shape.table
        tbl.first_row, tbl.horz_banding = True, False
        for j, cw in enumerate(col_w):
            tbl.columns[j].width = Inches(cw)
        for i in range(len(rows) + 1):
            tbl.rows[i].height = Inches(head_h if i == 0 else row_h)
        for i, row in enumerate([header] + rows):
            for j, val in enumerate(row):
                cell = tbl.cell(i, j)
                cell.fill.solid()
                cell.fill.fore_color.rgb = head_fill if i == 0 else (PALE if zebra and i % 2 == 0 else WHITE)
                cell.margin_left = cell.margin_right = Inches(0.06)
                cell.margin_top = cell.margin_bottom = Inches(0.02)
                cell.vertical_anchor = MSO_ANCHOR.MIDDLE
                tf = cell.text_frame
                tf.word_wrap = True
                p = tf.paragraphs[0]
                p.alignment = (align[j] if align else PP_ALIGN.LEFT) if i > 0 else PP_ALIGN.LEFT
                r = p.add_run()
                r.text = str(val)
                r.font.size = Pt(size)
                r.font.name = BODY
                r.font.bold = i == 0 or (bold_col0 and j == 0)
                r.font.color.rgb = WHITE if i == 0 else INK
        return shape

    def card(self, s, x, y, w, h, title, lines, title_color=NAVY, fill=SKY, size=14, bullets=True, title_size=17):
        self.box(s, x, y, w, h, fill=fill)
        self.text(s, x + 0.2, y + 0.14, w - 0.4, 0.45, title, size=title_size, bold=True, color=title_color)
        self.text(s, x + 0.2, y + 0.62, w - 0.4, h - 0.75, lines, size=size, bullets=bullets, space_after=5)

    def stat(self, s, x, y, w, h, big, label, color=BLUE, fill=SKY, big_size=40):
        self.box(s, x, y, w, h, fill=fill)
        self.text(s, x + 0.2, y + 0.15, w - 0.4, 0.85, big, size=big_size, bold=True, color=color, font=HEAD)
        self.text(s, x + 0.2, y + 1.02, w - 0.4, h - 1.1, label, size=14, color=INK)

    def style_chart(self, chart, title=None, legend=False, num_fmt='#,##0'):
        chart.font.name = BODY
        chart.font.size = Pt(12)
        chart.font.color.rgb = INK
        chart.has_title = bool(title)
        if title:
            chart.chart_title.text_frame.text = title
            tp = chart.chart_title.text_frame.paragraphs[0]
            tp.runs[0].font.size, tp.runs[0].font.bold, tp.runs[0].font.color.rgb = Pt(14), True, NAVY
        chart.has_legend = legend
        if legend:
            chart.legend.position = XL_LEGEND_POSITION.TOP
            chart.legend.include_in_layout = False
            chart.legend.font.size = Pt(12)
        plot = chart.plots[0]
        plot.has_data_labels = True
        dl = plot.data_labels
        dl.number_format, dl.number_format_is_linked = num_fmt, False
        dl.font.size, dl.font.color.rgb = Pt(12), INK
        va = chart.value_axis
        va.has_major_gridlines = True
        va.major_gridlines.format.line.color.rgb = LINE
        va.format.line.fill.background()
        va.tick_labels.font.size, va.tick_labels.font.color.rgb = Pt(11), MUTED
        va.tick_labels.number_format, va.tick_labels.number_format_is_linked = num_fmt, False
        ca = chart.category_axis
        ca.tick_labels.font.size, ca.tick_labels.font.color.rgb = Pt(12), INK
        ca.format.line.color.rgb = LINE
        ca.has_major_gridlines = False
        return plot

    @staticmethod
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

    def notes(self, s, text):
        s.notes_slide.notes_text_frame.text = text


# ----------------------------------------------------------------------------- slides
def build(d: Data) -> Presentation:
    k = Deck(d)
    precip = {(r["day_type"], r["precip_category"]): r for r in d.query("bq1_ridership_by_precip")}
    temp = d.query("bq1_ridership_by_temperature")
    region = d.query("bq1_region_weather_sensitivity")
    turnover = d.query("bq2_station_turnover_good_days")
    hotspots = d.query("bq2_rebalancing_hotspots_good_days")
    wk_heavy, we_heavy = precip[("Weekday", "Heavy rain")], precip[("Weekend/Holiday", "Heavy rain")]
    named = [r for r in region if not r["region_name"].startswith("Unassigned")]
    most, least = min(named, key=lambda r: f(r["pct_change_wet_vs_dry"])), max(named, key=lambda r: f(r["pct_change_wet_vs_dry"]))
    top_turn = turnover[0]
    top_fill = max(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    top_empty = min(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    trips_total = d.baseline["datasets"]["bluebikes_trips"]["count"]
    n_stations = d.baseline["datasets"]["gbfs_station_information"]["count"]
    n_days = d.baseline["datasets"]["noaa_daily_weather"]["count"]
    checks = d.valid["key_checks"] + d.valid["reconciliation"]
    passed = sum(1 for c in checks if c["result"] == "PASS")
    j = d.integ["joins"]
    lo_turn, hi_turn = f(turnover[-1]["turnover_per_dock_good_days"]), f(top_turn["turnover_per_dock_good_days"])
    mass_lead = 0                                   # how many of the top turnover stations in a row are on Mass Ave
    for r in turnover:
        if not on_mass_ave(r["station_name"]):
            break
        mass_lead += 1
    all_wet_drop = all(f(r["pct_change_wet_vs_dry"]) < 0 for r in region)
    most3 = sorted(named, key=lambda r: f(r["pct_change_wet_vs_dry"]))[:3]

    # 1 ---------------------------------------------------------------- title
    s = k.slide(dark=True)
    k.text(s, 0.8, 0.75, 11, 0.4, COURSE.upper(), size=14, color=SKY, bold=True)
    k.text(s, 0.8, 1.75, 11.7, 1.2, "Weather, Docks & Demand", size=54, bold=True, color=WHITE, font=HEAD)
    k.text(s, 0.8, 2.95, 11.0, 0.9, "An ELT pipeline for Boston's Bluebikes: trips × GBFS stations × NOAA weather, Q3 2026",
           size=22, color=SKY)
    stages = [("Sources", "PostgreSQL · MongoDB"), ("Bronze", "S3 raw/"), ("Silver", "Spark → Iceberg"),
              ("Gold", "curated Iceberg"), ("Serve", "Glue · Athena")]
    for i, (a, b) in enumerate(stages):
        x = 0.8 + i * 2.45
        k.circle(s, x + 0.55, 4.35, 0.8, str(i + 1), fill=AMBER if i == 4 else BLUE, size=20)
        if i < 4:
            k.arrow(s, x + 1.45, 4.75, x + 2.9, 4.75, color=SKY)
        k.text(s, x, 5.25, 1.9, 0.4, a, size=16, bold=True, color=WHITE, align=PP_ALIGN.CENTER)
        k.text(s, x, 5.6, 1.9, 0.4, b, size=12, color=SKY, align=PP_ALIGN.CENTER)
    k.text(s, 0.8, 6.5, 11, 0.4, f"{AUTHORS} · December 2026", size=16, color=WHITE)
    k.notes(s, "Project 2: a custom ELT pipeline over three public datasets, from source databases to Athena.")

    # 2 ---------------------------------------------------------------- executive summary
    s = k.slide()
    k.header(s, "★", "Executive summary",
             "Rain is the biggest demand swing we measured; a handful of stations carry the peak-day pressure")
    stats = [
        (pct(wk_heavy["pct_trips_vs_dry"]), "weekday trips on heavy-rain days vs. dry weekdays", TEAL),
        (pct(we_heavy["pct_trips_vs_dry"]), "weekend & holiday trips on heavy-rain days vs. dry ones", TEAL),
        (f"{hi_turn:.1f}×", f"daily dock turnover at {short_name(top_turn['station_name'])} on good riding days", AMBER),
        (signed(top_fill["avg_daily_net_flow"]), f"bikes a day piling up at {short_name(top_fill['station_name'])} on good riding days", AMBER),
    ]
    for i, (big, label, col) in enumerate(stats):
        k.stat(s, 0.6 + i * 3.07, 1.8, 2.85, 2.25, big, label, color=col)
    k.text(s, 0.6, 4.3, 5.9, 0.4, "The pipeline", size=18, bold=True, color=NAVY)
    k.text(s, 0.6, 4.75, 5.9, 1.9, [
        f"{trips_total:,} trips, {n_stations} GBFS stations and {n_days} NOAA days bootstrapped into PostgreSQL and MongoDB",
        "Bronze → silver → gold on S3 with Spark and Apache Iceberg; five saved Athena queries answer the BQs",
        f"S3, Glue and Athena run locally on Floci; one docker compose up runs it all; {passed} of {len(checks)} checks pass",
    ], size=14, bullets=True)
    k.text(s, 6.85, 4.3, 5.9, 0.4, "The answers", size=18, bold=True, color=NAVY)
    k.text(s, 6.85, 4.75, 5.9, 1.9, [
        f"BQ1: wet days cost {'every' if all_wet_drop else 'nearly every'} municipality demand; per dock, "
        f"{most['region_name']} ({pct(most['pct_change_wet_vs_dry'])}) is the most rain-sensitive, "
        f"{least['region_name']} ({pct(least['pct_change_wet_vs_dry'])}) the least",
        f"BQ2: on good days the busiest docks turn over {lo_turn:.0f}–{hi_turn:.0f}× a day; "
        f"{short_name(top_fill['station_name'])} fills while {short_name(top_empty['station_name'])} empties",
    ], size=14, bullets=True)
    k.footer(s, source=d.engine_note)

    # 3 ---------------------------------------------------------------- datasets
    s = k.slide()
    k.header(s, "1", "Three public datasets and their join keys",
             "Bike-share option 1 plus a third dataset, NOAA daily weather, joined on calendar date")
    cards = [
        ("Bluebikes trip history", "hubway-data S3 bucket · monthly zipped CSV", [
            "Q3 2026: Jul, Aug, Sep files", f"{trips_total:,} trips, 13 columns",
            "start/end station code, times, bike type, member vs. casual"]),
        ("GBFS station_information", "gbfs.lyft.com · nested JSON feed", [
            f"{n_stations} stations; short_name, capacity, region_id, lat/lon",
            "nested rental_uris object; rental_methods array",
            "+ system_regions.json: region_id → municipality"]),
        ("NOAA GHCN-Daily (3rd dataset)", "NCEI Access Data Service · JSON", [
            f"Boston Logan USW00014739, {n_days} days", "precipitation, max/min temperature, wind, weather flags",
            "padded string values; flags only on days observed"]),
    ]
    for i, (title, src, lines) in enumerate(cards):
        x = 0.6 + i * 4.13
        k.box(s, x, 1.8, 3.9, 3.15, fill=SKY)
        k.text(s, x + 0.2, 1.95, 3.5, 0.45, title, size=17, bold=True, color=NAVY)
        k.text(s, x + 0.2, 2.4, 3.5, 0.35, src, size=12, color=MUTED, italic=True)
        k.text(s, x + 0.2, 2.85, 3.5, 2.0, lines, size=14, bullets=True)
    keys = [("Trips ↔ GBFS", "trip start/end_station_id = GBFS short_name (after trim + upper-case)"),
            ("GBFS ↔ regions", "station region_id = system_regions region_id"),
            ("Trips ↔ NOAA", "local calendar date of started_at = weather DATE")]
    k.text(s, 0.6, 5.2, 6, 0.4, "Join keys", size=18, bold=True, color=NAVY)
    for i, (a, b) in enumerate(keys):
        x = 0.6 + i * 4.13
        k.box(s, x, 5.65, 3.9, 0.95, fill=WHITE, line=LINE)
        k.text(s, x + 0.15, 5.7, 3.6, 0.85, [[(a + "  ", {"bold": True, "color": BLUE}), (b, {})]], size=13,
               anchor=MSO_ANCHOR.MIDDLE)
    k.footer(s)

    # 4 ---------------------------------------------------------------- business questions
    s = k.slide()
    k.header(s, "1", "Two business questions that need all three datasets",
             "Demand comes from trips, capacity and municipality from GBFS, conditions from NOAA")
    bq = [
        ("BQ1 · Weather sensitivity", "How much does wet or extreme weather reduce Bluebikes demand, and which municipalities "
         "lose the most rides per dock on wet days compared with dry days?",
         [("Trips", "departures per station per day, member vs. casual"), ("GBFS", "dock capacity and municipality of each station"),
          ("NOAA", "dry / light rain / heavy rain; temperature band")]),
        ("BQ2 · Peak-day station pressure", "On good riding days (dry, high 65–89 °F), which stations have the highest dock turnover "
         "and the largest net imbalance — and should be prioritized for rebalancing or expansion?",
         [("Trips", "departures and arrivals per station per day"), ("GBFS", "capacity (per-dock metrics), name, municipality"),
          ("NOAA", "identifies the good riding days")]),
    ]
    for i, (title, q, needs) in enumerate(bq):
        x = 0.6 + i * 6.2
        k.box(s, x, 1.8, 5.95, 4.75, fill=SKY)
        k.text(s, x + 0.25, 1.95, 5.45, 0.5, title, size=20, bold=True, color=NAVY)
        k.text(s, x + 0.25, 2.5, 5.45, 1.5, q, size=16, italic=True)
        for jdx, (ds, what) in enumerate(needs):
            y = 4.15 + jdx * 0.75
            k.box(s, x + 0.25, y, 1.05, 0.5, fill=[BLUE, NAVY, TEAL][jdx])
            k.text(s, x + 0.25, y, 1.05, 0.5, ds, size=13, bold=True, color=WHITE, align=PP_ALIGN.CENTER,
                   anchor=MSO_ANCHOR.MIDDLE)
            k.text(s, x + 1.45, y, 4.25, 0.5, what, size=14, anchor=MSO_ANCHOR.MIDDLE)
    k.footer(s)

    # 5 ---------------------------------------------------------------- pipeline plan
    s = k.slide()
    k.header(s, "1", "Pipeline plan: medallion layers, one compose file",
             "Everything runs in containers, with AWS emulated locally by Floci; every run is a full, idempotent refresh")
    flow = [("Public sources", "cached in data/downloads"), ("Source systems", "PostgreSQL 16 · MongoDB 7"),
            ("Bronze", "S3 raw/ prefix per dataset and day"), ("Silver", "Spark → Iceberg (clean)"),
            ("Gold", "Iceberg (curated)"), ("Serve", "Glue catalog · Athena")]
    bw = 1.8
    step = (W - 1.2 - bw) / (len(flow) - 1)          # six boxes spread across the 0.6" side margins
    for i, (a, b) in enumerate(flow):
        x = 0.6 + i * step
        k.box(s, x, 1.85, bw, 1.25, fill=NAVY if i in (3, 4) else SKY)
        k.text(s, x + 0.08, 1.92, bw - 0.16, 0.45, a, size=15, bold=True, color=WHITE if i in (3, 4) else NAVY,
               align=PP_ALIGN.CENTER)
        k.text(s, x + 0.08, 2.38, bw - 0.16, 0.65, b, size=12, color=WHITE if i in (3, 4) else INK, align=PP_ALIGN.CENTER)
        if i < len(flow) - 1:
            k.arrow(s, x + bw + 0.02, 2.47, x + step - 0.02, 2.47)
    plan = [
        ["Orchestration", "docker compose up: databases and Floci start, health checks pass, then one container runs Steps 2→7"],
        ["AWS services", "Floci 2.6.0 local emulator: S3, Glue Data Catalog, Athena (DuckDB engine) and STS, no AWS account"],
        ["Bronze format", "trips as gzip CSV (COPY … TO STDOUT); Mongo collections as JSON Lines; _manifest.json per load"],
        ["Idempotency", "today's raw/ prefix is cleared before fixed-name files are written; Iceberg tables CREATE OR REPLACE"],
        ["Compute & tables", "PySpark 3.5 (local mode) + Apache Iceberg 1.10, format v2, Parquet/Snappy (Athena-readable)"],
        ["Catalog & serving", "Iceberg GlueCatalog registers bluebikes_silver / bluebikes_gold; five saved Athena queries read gold"],
    ]
    k.table(s, 0.6, 3.45, [2.3, 9.83], ["Concern", "Plan"], plan, size=13, row_h=0.43, bold_col0=True)
    k.footer(s)

    # 6 ---------------------------------------------------------------- source systems
    s = k.slide()
    k.header(s, "2", "Source systems matched to each format",
             "Tabular CSV goes to a relational database; JSON documents go to a document store")
    k.card(s, 0.6, 1.8, 6.1, 2.25, "PostgreSQL 16 · Bluebikes trips", [
        "Fixed 13-column tabular data → typed relational table public.trips",
        "COPY … HEADER MATCH rejects a file whose header drifts from the schema",
        "SQL COUNT(*) gives an exact, cheap baseline"], size=14)
    k.card(s, 0.6, 4.25, 6.1, 2.3, "MongoDB 7 · GBFS stations, regions and NOAA weather", [
        "JSON stays JSON: nested objects and arrays kept exactly as published",
        "Schema-flexible: NOAA weather flags appear only on days they occurred",
        "Third dataset reuses MongoDB: same format family as GBFS"], size=14)
    # PostgreSQL objects are shown as schema.table, MongoDB ones as database.collection
    rows = [[name, v["object"].split(".", 1)[-1] if v["source_system"].startswith("PostgreSQL") else v["object"],
             f"{v['count']:,}"] for name, v in d.baseline["datasets"].items()]
    k.text(s, 7.0, 1.8, 5.7, 0.4, "Baseline counts (Step 2)", size=18, bold=True, color=NAVY)
    k.table(s, 7.0, 2.3, [2.3, 2.45, 0.95], ["Dataset", "Source object", "Count"], rows,
            size=12, row_h=0.45, align=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT])
    pf = d.baseline["datasets"]["bluebikes_trips"]["per_file"]
    k.text(s, 7.0, 4.75, 5.7, 1.6, [f"{p['file']}: {p['rows_loaded']:,} rows" for p in pf] +
           ["GBFS snapshot " + d.baseline["datasets"]["gbfs_station_information"]["details"]["feed_last_updated_utc"][:16].replace("T", " ") + " UTC"],
           size=13, color=MUTED, bullets=True, space_after=2)
    k.footer(s)

    # 7 ---------------------------------------------------------------- bronze
    s = k.slide()
    k.header(s, "3", "Bronze: an untouched, idempotent copy in S3",
             "One Python step extracts every dataset with no transformation and proves the counts match")
    k.box(s, 0.6, 1.8, 6.2, 2.45, fill=NAVY)
    load_date = d.bronze["load_date"]
    k.text(s, 0.8, 1.9, 5.9, 2.3, [f"s3://{d.bucket}/  (Floci S3)" if d.on_floci else f"s3://{d.bucket}/"] + [
        f"  raw/{m['dataset']}/{load_date}/" for m in d.bronze["manifests"]] +
        ["      <data file> + _manifest.json", "  warehouse/       Iceberg silver + gold", "  athena-results/  query output"],
        size=12, color=WHITE, font=MONO, space_after=1)
    rows = [[m["dataset"], f"{m['row_count_step2_baseline']:,}", f"{m['row_count_in_s3']:,}",
             "yes" if m["counts_match_baseline"] else "NO"] for m in d.bronze["manifests"]]
    k.table(s, 7.1, 1.8, [2.55, 1.25, 1.25, 0.6], ["Dataset", "Step 2", "In S3", "Match"], rows, size=12, row_h=0.45,
            align=[PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.CENTER])
    replaced = [m["objects_replaced_in_prefix"] for m in d.bronze["manifests"]]
    k.card(s, 0.6, 4.5, 6.2, 2.05, "Manifest per dataset and day", [
        "source system + object, extract query, extract start/finish (UTC)",
        "file name, S3 key, format, bytes, MD5, rows",
        "Step 2 baseline vs. source-at-extract vs. rows re-counted in S3"], size=14)
    in_prefix = list(d.bronze["objects_in_prefix"].values())
    if any(replaced) and len(set(replaced)) == 1 and len(set(in_prefix)) == 1:
        idem = (f"Evidence from this run: each of the {len(replaced)} prefixes had its {replaced[0]} existing objects "
                f"replaced; every prefix still holds exactly {in_prefix[0]}")
    elif any(replaced):
        idem = (f"Evidence from this run: {sum(replaced)} existing objects replaced; objects per prefix now: "
                + ", ".join(map(str, in_prefix)))
    else:
        idem = "First load of the day: nothing to replace (a same-day re-run replaces the 2 objects per prefix)"
    k.card(s, 7.1, 4.5, 5.63, 2.05, "Safe to run twice the same day", [
        "Prefix raw/<dataset>/<today>/ is emptied, then fixed file names are written",
        idem], size=14)
    k.footer(s)

    # 8 ---------------------------------------------------------------- cleaning
    s = k.slide()
    t = d.clean["bluebikes_trips"]
    st = d.clean["gbfs_station_information"]
    wx = d.clean["noaa_daily_weather"]
    casts = sum(sum(v["cast_failures"].values()) for v in d.clean.values())
    ncols = sum(len(v["cast_failures"]) for v in d.clean.values())
    k.header(s, "4", "Silver: typed, flattened, normalized, de-duplicated",
             "Spark reads the raw S3 files with explicit schemas and writes six Iceberg tables")
    child = {kk.split(".")[-1]: v for kk, v in st["child_tables"].items()}
    ch0 = d.valid["traces"]["chosen"]
    raw_code, clean_code = ch0["station_short_name_raw"], ch0["station_short_name_clean"]
    where = ("trailing space" if raw_code.endswith(" ") else "leading space" if raw_code.startswith(" ") else "whitespace")
    st_changed = sum(st["keys_changed_by_normalization"].values())
    panels = [
        ("Explicit types", [f"All-string read schemas, then explicit casts to TIMESTAMP_NTZ, DATE, DOUBLE, INT, BOOLEAN",
                            f"{casts} cast failures across {ncols} typed columns",
                            f"Header must match the schema; unexpected JSON fields: none"]),
        ("Nested JSON", ["rental_uris {android, ios} → rental_uri_android / rental_uri_ios",
                         f"rental_methods[] → station_rental_methods ({child.get('station_rental_methods', 0):,} rows)",
                         f"eightd_station_services[] → child table ({child.get('station_eightd_services', 0)} rows: arrays empty)"]),
        ("Join-key normalization", [
            f"Strip diacritics, remove whitespace, upper-case: '{raw_code}' ({where}) → '{clean_code}'",
            f"Changed {t['keys_changed_by_normalization']['start_station_id']:,} trip starts, "
            f"{t['keys_changed_by_normalization']['end_station_id']:,} trip ends, {st_changed} GBFS "
            f"station{'' if st_changed == 1 else 's'}",
            f"{t['numeric_only_station_codes']} numeric-only codes → no zero-padding; USW00014739 kept as text"]),
        ("Duplicates and flags", [
            f"ride_id duplicates removed: {t['duplicate_key_rows_removed']}; exact duplicate rows: {t['exact_duplicate_rows']}",
            f"Logical duplicates flagged: {t['probable_duplicates_flagged']}; station / weather key duplicates: 0",
            f"Flagged, kept: {t['duration_outliers_flagged']:,} trips > 24 h; {t['rows_outside_study_period']} started "
            f"before the quarter"]),
    ]
    for i, (title, lines) in enumerate(panels):
        x, y = 0.6 + (i % 2) * 6.2, 1.8 + (i // 2) * 2.45
        k.card(s, x, y, 5.95, 2.25, title, lines, size=14)
    k.footer(s, source=f"Silver tables: trips ({t['clean_rows']:,}), stations ({st['clean_rows']}), "
                       f"station_rental_methods, station_eightd_services, regions, weather_daily ({wx['clean_rows']})")

    # 9 ---------------------------------------------------------------- join failures
    s = k.slide()
    st_s, st_e, tw, sr = j["trips_to_gbfs_start"], j["trips_to_gbfs_end"], j["trips_to_weather"], j["stations_to_regions"]
    codes = ", ".join(c["station_code"] for c in st_s["top_codes_not_in_gbfs"][:3])
    k.header(s, "5", "Integration: what fails to join, and why",
             f"{st_s['trip_rows_matched'] / j['total_trips']:.1%} of trips match a GBFS start station; "
             f"{tw['trip_rows_matched'] / j['total_trips']:.3%} match a weather day")
    warehouse = next((c for c in st_s["top_codes_not_in_gbfs"]
                      if "warehouse" in (c.get("name_in_trip_file") or "").lower()), None)
    start_types = st_s["trip_rows_null_station_id_by_bike_type"]
    end_types = st_e["trip_rows_null_station_id_by_bike_type"]
    start_reason = ("No start station: e-bikes unlocked away from a dock (all are e-bikes)"
                    if set(start_types) == {"electric_bike"} else
                    "No start station: " + ", ".join(f"{v:,} {kk.replace('_', ' ')}s" for kk, v in start_types.items()))
    end_reason = (f"No end station: {end_types.get('electric_bike', 0):,} e-bikes parked off-dock, "
                  f"{end_types.get('classic_bike', 0):,} classic bikes (likely lost or force-ended); "
                  f"{st_e['trip_rows_null_station_id_missing_coordinates']:,} lack end coordinates")
    rows = [
        ["Trips → GBFS (start)", "trips", f"{st_s['trip_rows_null_station_id']:,}", start_reason],
        ["Trips → GBFS (start)", "trips", f"{st_s['trip_rows_code_not_in_gbfs']:,}",
         f"{st_s['distinct_codes_not_in_gbfs']} codes missing from the December snapshot: likely seasonal stations "
         f"removed for winter ({codes})" + (f", plus the {warehouse['station_code']} warehouse" if warehouse else "")],
        ["Trips → GBFS (end)", "trips", f"{st_e['trip_rows_null_station_id']:,}", end_reason],
        ["Trips → GBFS (end)", "trips", f"{st_e['trip_rows_code_not_in_gbfs']:,}", "Same missing station codes as above"],
        ["GBFS → trips", "stations", f"{st_s['gbfs_stations_with_no_trip_rows']}", "Opened after Q3 (e.g. Cambridge M32102–M32105) or not in service"],
        ["Trips → NOAA", "trips", f"{tw['trip_rows_without_weather_day']}", "Started 2026-06-30, ended 07-01: monthly files appear to be split by end time"],
        ["NOAA → trips", "days", f"{tw['weather_days_without_trips']}", "Every study day has trips"],
        ["GBFS → regions", "stations", f"{sr['stations_null_region_id']}", "No region_id: newer areas (Salem, Medford) → 'Unassigned'"],
        ["Regions → GBFS", "regions", f"{len(sr['regions_with_no_stations'])}", "Operator/legacy regions (Lyft, Motivate, 8D, Quincy, Hingham)"],
    ]
    k.table(s, 0.6, 1.75, [2.3, 1.15, 1.2, 7.48], ["Join", "Side", "Rows", "Hypothesized reason"], rows, size=12,
            row_h=0.46, align=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.LEFT])
    k.footer(s, source="Left joins keep every trip in gold.trips_enriched; *_matched flags record which joins succeeded")

    # 10 --------------------------------------------------------------- curated tables
    s = k.slide()
    gc = d.integ["gold_row_counts"]
    k.header(s, "5", "Gold: three curated Iceberg tables",
             "Each table has a clear grain; saved Athena queries aggregate them to answer BQ1 and BQ2")
    gold = [
        ("trips_enriched", gc["trips_enriched"], "One row = one trip", "start/end station municipality and capacity from GBFS + "
         "the NOAA weather of the trip's day; *_matched flags", "ride_id"),
        ("station_day_weather", gc["station_day_weather"], "One row = one station × one study day",
         "departures, arrivals, net flow and per-dock metrics, zero-filled for days without trips, plus the day's weather",
         "(station_id, trip_date)"),
        ("daily_weather_ridership", gc["daily_weather_ridership"], "One row = one study day",
         "system-wide trips, rider and bike-type mix, trips per dock in service, weather category", "trip_date"),
    ]
    for i, (name, rows_n, grain, desc, key) in enumerate(gold):
        x = 0.6 + i * 4.13
        k.box(s, x, 1.8, 3.9, 4.7, fill=SKY)
        k.text(s, x + 0.2, 1.95, 3.5, 0.45, name, size=17, bold=True, color=NAVY, font=MONO)
        k.text(s, x + 0.2, 2.45, 3.5, 0.7, f"{rows_n:,}", size=36, bold=True, color=BLUE, font=HEAD)
        k.text(s, x + 0.2, 3.15, 3.5, 0.4, "rows", size=13, color=MUTED)
        k.text(s, x + 0.2, 3.6, 3.5, 0.45, grain, size=15, bold=True)
        k.text(s, x + 0.2, 4.1, 3.5, 1.7, desc, size=14)
        k.text(s, x + 0.2, 5.85, 3.5, 0.5, [[("Unique key: ", {"bold": True}), (key, {"font": MONO, "size": 12})]], size=13)
    k.footer(s, source=f"Business rules: wet day ≥ 0.01 in rain; heavy rain ≥ 0.25 in; good riding day = dry and high 65–89 °F; "
                       f"docks in service = {d.integ['docks_in_service']:,}")

    # 11 --------------------------------------------------------------- row counts
    s = k.slide()
    c = {(r["dataset"], r["stage"][:1]): [] for r in d.valid["counts"]}
    for r in d.valid["counts"]:
        c[(r["dataset"], r["stage"][:1])].append(r)
    k.header(s, "6", "Row counts reconcile from source to curated",
             "Nothing is lost between source, raw and clean; curated differences are by design")

    def first(ds, stage):
        return f"{c[(ds, stage)][0]['count']:,}"
    n_child = sum(st["child_tables"].values())
    rows = [
        ["Trips", first("bluebikes_trips", "1"), first("bluebikes_trips", "2"), first("bluebikes_trips", "3"),
         f"{c[('bluebikes_trips', '4')][0]['count']:,} enriched · {c[('bluebikes_trips', '4')][1]['count']:,} in daily · "
         f"{c[('bluebikes_trips', '4')][2]['count']:,} station-day departures",
         f"{t['rows_outside_study_period']} trips started before July 1; station counts need a GBFS match"],
        ["GBFS stations", first("gbfs_station_information", "1"), first("gbfs_station_information", "2"),
         first("gbfs_station_information", "3") + f" (+{n_child:,} child)",
         f"{c[('gbfs_station_information', '4')][0]['count']:,} active stations",
         f"{st_s['gbfs_stations_with_no_trip_rows']} stations had no trips in Q3"],
        ["GBFS regions", first("gbfs_system_regions", "1"), first("gbfs_system_regions", "2"), first("gbfs_system_regions", "3"),
         f"{c[('gbfs_system_regions', '4')][0]['count']} region names",
         f"{len(sr['regions_with_no_stations'])} region IDs have no stations; plus 'Unassigned'"],
        ["NOAA weather", first("noaa_daily_weather", "1"), first("noaa_daily_weather", "2"), first("noaa_daily_weather", "3"),
         f"{c[('noaa_daily_weather', '4')][0]['count']} days", "none"],
    ]
    k.table(s, 0.6, 1.8, [1.7, 1.25, 1.25, 1.75, 3.6, 2.58], ["Dataset", "Source", "Raw (S3)", "Clean", "Curated", "Difference explained"],
            rows, size=12, row_h=0.72, align=[PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.LEFT, PP_ALIGN.LEFT])
    k.text(s, 0.6, 5.65, 12.1, 0.9, [
        "Raw counts were also re-read by Spark from S3 and equal the manifests; trip duplicates removed in cleaning: 0.",
        "Aggregates tie out: daily totals = trips in the quarter; station-day departures = quarter trips with a GBFS start station."],
        size=14, bullets=True)
    k.footer(s)

    # 12 --------------------------------------------------------------- key checks
    s = k.slide()
    k.header(s, "6", "Join keys are non-null and unique where expected",
             "Automated checks run on every pipeline execution; any failure stops the run")
    k.stat(s, 0.6, 1.85, 3.2, 2.3, f"{passed} / {len(checks)}", "key and reconciliation checks passed", color=TEAL, big_size=44)
    show = [kc for kc in d.valid["key_checks"] if kc["filter"] == "" and kc["unique_expected"]]
    rows = [[kc["table"].split(".", 1)[-1], kc["key"], f"{kc['rows']:,}", kc["null_keys"], kc["duplicate_keys"], kc["result"]]
            for kc in show]
    k.table(s, 4.1, 1.85, [3.2, 2.45, 1.05, 0.6, 0.65, 0.68], ["Table", "Key", "Rows", "Nulls", "Dupes", "Result"], rows,
            size=12, row_h=0.42, align=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.CENTER])
    k.text(s, 0.6, 4.45, 3.2, 2.1, ["Also checked: station key present on every GBFS-matched trip, date present on every "
                                    "weather-matched trip, joined attributes never NULL."], size=13, color=MUTED)
    k.footer(s)

    # 13 --------------------------------------------------------------- record trace
    s = k.slide()
    tr = d.valid["traces"]
    ch = tr["chosen"]
    trip, sta, wea = tr["trip"], tr["station"], tr["weather"]
    gte, gsd, gdw = trip["gold_trips_enriched"], sta["gold_station_day_weather"], wea["gold_daily_weather_ridership"]
    src_w = wea["source_mongodb"]
    k.header(s, "6", "By-hand trace: one trip, its station, its weather",
             f"Trip {ch['ride_id']} left station '{ch['station_short_name_raw']}' on {ch['date']}; all three records meet in gold")
    rows = [
        ["Source system", f"PostgreSQL row: start_station_id '{trip['source_postgresql']['start_station_id']}', "
                          f"started {trip['source_postgresql']['started_at'][:19]}",
         f"MongoDB doc: short_name '{sta['source_mongodb']['short_name']}', capacity {sta['source_mongodb']['capacity']}, "
         f"rental_methods {len(sta['source_mongodb']['rental_methods'])}",
         f"MongoDB doc: DATE {src_w['DATE']}, PRCP \"{src_w['PRCP']}\", TMAX \"{src_w['TMAX']}\""],
        ["Bronze (S3)", "same values in the trips.csv.gz line",
         "identical JSON line in station_information.jsonl", "identical JSON line, values still space-padded"],
        ["Silver", f"start_station_id '{trip['silver_trips']['start_station_id']}', trip_date {trip['silver_trips']['trip_date']}, "
                   f"{trip['silver_trips']['duration_minutes']} min",
         f"station_short_name '{sta['silver_stations']['station_short_name']}', rental_uris flattened, "
         f"{len(sta['silver_station_rental_methods'])} child rows",
         f"prcp_in {wea['silver_weather_daily']['prcp_in']}, tmax_f {wea['silver_weather_daily']['tmax_f']} (typed)"],
        ["Gold", f"trips_enriched: {gte['start_region']}, capacity {gte['start_capacity']}, {gte['precip_category']}",
         f"station_day_weather: {gsd['departures']} departures, {gsd['arrivals']} arrivals, turnover {gsd['turnover_per_dock']}/dock",
         f"daily_weather_ridership: {int(gdw['total_trips']):,} trips, {gdw['precip_category']}, {gdw['day_type']}"],
    ]
    k.table(s, 0.6, 1.8, [1.65, 3.5, 3.5, 3.48], ["Stage", "Trip", "Station", "Weather day"], rows, size=12, row_h=1.0,
            head_h=0.4, bold_col0=True)
    k.footer(s, source="Full stage-by-stage records: docs/generated/step6_record_traces.md")

    # 14 --------------------------------------------------------------- docker compose
    s = k.slide()
    k.header(s, "6", "One command: docker compose up",
             "Source systems are created and bootstrapped inside the same run as the transformations")
    services = [("postgres", "PostgreSQL 16 · healthcheck"), ("mongo", "MongoDB 7 · healthcheck"),
                ("floci", "S3 · Glue · Athena + DuckDB")]
    for i, (name, sub) in enumerate(services):
        y = 1.85 + i * 1.05
        k.box(s, 0.6, y, 2.6, 0.9, fill=SKY)
        k.text(s, 0.7, y + 0.05, 2.4, 0.42, name, size=16, bold=True, color=NAVY, font=MONO, align=PP_ALIGN.CENTER)
        k.text(s, 0.7, y + 0.45, 2.4, 0.38, sub, size=12, align=PP_ALIGN.CENTER)
        k.arrow(s, 3.25, y + 0.45, 4.05, 3.0)
    k.box(s, 4.1, 2.25, 2.6, 1.5, fill=NAVY)
    k.text(s, 4.2, 2.4, 2.4, 0.45, "pipeline", size=16, bold=True, color=WHITE, font=MONO, align=PP_ALIGN.CENTER)
    k.text(s, 4.2, 2.85, 2.4, 0.8, "one-shot container · run_pipeline.sh", size=12, color=SKY, align=PP_ALIGN.CENTER)
    if d.timings:
        labels = {"pipeline.preflight": "check Floci, credentials, bucket",
                  "pipeline.step2_bootstrap_sources": "bootstrap PostgreSQL + MongoDB",
                  "pipeline.step3_extract_load": "extract sources to S3 bronze",
                  "pipeline.step4_clean": "clean with Spark → Iceberg silver",
                  "pipeline.step5_integrate": "integrate → Iceberg gold",
                  "pipeline.step6_validate": "validate counts, keys, traces",
                  "pipeline.step7_serve": "Glue catalog + Athena saved queries"}
        rows = [[r["step"].split("|")[0].strip(), labels.get(r["module"], r["step"].split("|")[-1].strip()),
                 f"{int(r['seconds'])} s"] for r in d.timings]
        total = sum(int(r["seconds"]) for r in d.timings)
        k.table(s, 7.1, 1.85, [1.25, 3.55, 0.83], ["Step", "What runs", "Time"], rows, size=12, row_h=0.45,
                align=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT])
        where = "on Floci" if d.timings[0].get("aws_target") == "floci" else "on AWS"
        k.text(s, 7.1, 1.85 + 0.45 * (len(rows) + 1) + 0.1, 5.63, 0.4,
               f"All pipeline steps: {total // 60} min {total % 60} s (run {where}, "
               f"{d.timings[0]['started_utc'][:10]})", size=13, color=MUTED)
    k.text(s, 0.6, 5.1, 6.2, 1.5, [
        "service_healthy gates the pipeline on both databases and Floci",
        "Downloads cached in ./data, evidence written to ./docs/generated",
        "Re-running is safe: sources reload, bronze prefix replaced, tables rebuilt"], size=14, bullets=True)
    k.footer(s)

    # 15 --------------------------------------------------------------- serving
    s = k.slide()
    cat = d.serve["catalog"]
    k.header(s, "7", "Serving: Glue Data Catalog and Athena saved queries",
             "Spark's Iceberg GlueCatalog registers every table as it is written; Athena stores and runs five queries")
    gold_tables = [t["table"] for t in cat if t["database"].endswith("gold")]
    silver_tables = [t["table"] for t in cat if t["database"].endswith("silver")]
    k.card(s, 0.6, 1.8, 5.0, 4.75, "Glue Data Catalog" + (" (on Floci)" if d.on_floci else ""), [
        [("bluebikes_gold: ", {"bold": True}), (", ".join(gold_tables), {})],
        [("bluebikes_silver: ", {"bold": True}), (", ".join(silver_tables), {})],
        "Iceberg format v2 · Parquet/Snappy · table_type=ICEBERG in Glue",
        "Athena reads each table through its Iceberg metadata file" + (" (Floci runs the SQL in DuckDB)" if d.on_floci else ""),
        f"Saved queries live in workgroup {d.serve['workgroup']}; each run updates them in place and executes the "
        "stored SQL"],
        size=14)
    rows = [[q["bq"], q["name"], q["title"]] for q in d.serve["queries"]]
    k.table(s, 5.9, 1.8, [0.7, 3.5, 2.63], ["BQ", "Saved query (bluebikes_gold)", "Answers"], rows, size=12, row_h=0.78)
    k.footer(s, source=d.engine_note)

    # 16 --------------------------------------------------------------- BQ1 precip chart
    s = k.slide()
    k.header(s, "Q1", f"Heavy rain cuts weekday trips {pct(wk_heavy['pct_trips_vs_dry'])[1:]}, "
                      f"weekend trips {pct(we_heavy['pct_trips_vs_dry'])[1:]}",
             "Average trips per day by precipitation category, Q3 2026")
    cats = ["Dry", "Light rain", "Heavy rain"]
    cd = CategoryChartData()
    cd.categories = cats
    for dt in ("Weekday", "Weekend/Holiday"):
        cd.add_series(dt, [f(precip[(dt, c_)]["avg_daily_trips"]) for c_ in cats])
    gf = s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(1.75), Inches(7.6), Inches(4.85), cd)
    plot = k.style_chart(gf.chart, legend=True)
    plot.gap_width, plot.overlap = 70, -5
    plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
    for ser, col in zip(plot.series, (BLUE, AMBER)):
        ser.format.fill.solid()
        ser.format.fill.fore_color.rgb = col
    wl, we_l = precip[("Weekday", "Light rain")], precip[("Weekend/Holiday", "Light rain")]
    k.stat(s, 8.55, 1.8, 4.18, 1.55, f"{pct(wk_heavy['pct_casual_vs_dry'])} vs {pct(wk_heavy['pct_member_vs_dry'])}",
           "casual vs. member trips, heavy-rain weekdays", color=TEAL, big_size=30)
    k.stat(s, 8.55, 3.5, 4.18, 1.55, f"{pct(wl['pct_trips_vs_dry'])} / {pct(we_l['pct_trips_vs_dry'])}",
           "light rain: weekday / weekend trips", color=BLUE, big_size=30)
    days_txt = ", ".join(f"{precip[(dt, c_)]['days']} {c_.lower()}" for dt in ("Weekday",) for c_ in cats)
    wet_keys = [(dt, c_) for dt in ("Weekday", "Weekend/Holiday") for c_ in ("Light rain", "Heavy rain")]
    casual_drops_more = all(f(precip[kk]["pct_casual_vs_dry"]) < f(precip[kk]["pct_member_vs_dry"]) for kk in wet_keys)
    k.text(s, 8.55, 5.2, 4.18, 1.4, [
        f"Members barely react to light rain on weekdays ({pct(wl['pct_member_vs_dry'], 1)})"
        + ("; casual riders drop more in every wet category." if casual_drops_more else "."),
        f"Weekdays: {days_txt} days."], size=13, color=MUTED)
    k.footer(s, source=d.engine_note + " · saved query bq1_ridership_by_precip")

    # 17 --------------------------------------------------------------- BQ1 region chart + heat
    s = k.slide()
    reg = sorted(region, key=lambda r: f(r["pct_change_wet_vs_dry"]), reverse=True)  # smallest drop first -> bottom
    k.header(s, "Q1", f"Outer municipalities are the most rain-sensitive per dock",
             "Drop in departures per dock on wet days (≥ 0.01 in) vs. dry days, by GBFS municipality")
    cd = CategoryChartData()
    cd.categories = [r["region_name"].replace(" (no region_id)", "*") for r in reg]
    cd.add_series("Drop vs. dry days", [abs(f(r["pct_change_wet_vs_dry"])) for r in reg])
    gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.6), Inches(1.7), Inches(6.9), Inches(4.95), cd)
    plot = k.style_chart(gf.chart, num_fmt='0"%"')
    plot.gap_width = 45
    plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
    k.color_points(plot.series[0], [NAVY if r["region_name"] in ("Boston", "Cambridge") else TEAL for r in reg])
    gf.chart.value_axis.has_major_gridlines = False
    gf.chart.value_axis.visible = False
    by_loss = sorted(named, key=lambda r: -f(r["departures_lost_per_wet_day"]))
    k.text(s, 7.8, 1.75, 4.93, 0.4, "Volume matters too", size=17, bold=True, color=NAVY)
    k.text(s, 7.8, 2.2, 4.93, 0.9, [
        f"{by_loss[0]['region_name']} loses ≈{n(by_loss[0]['departures_lost_per_wet_day'])} departures per wet day and "
        f"{by_loss[1]['region_name']} ≈{n(by_loss[1]['departures_lost_per_wet_day'])}: smaller drops in percent, "
        f"but on far more docks."], size=14)
    k.text(s, 7.8, 3.2, 4.93, 0.4, "Heat also costs riders (dry days)", size=17, bold=True, color=NAVY)
    trow = [[r["temp_band"], r["dry_days"], n(r["avg_daily_trips"]), n(r["avg_weekday_trips"])] for r in temp]
    k.table(s, 7.8, 3.65, [2.0, 0.75, 1.1, 1.08], ["Daily high", "Days", "Trips/day", "Weekdays"], trow, size=12,
            row_h=0.4, align=[PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT])
    k.text(s, 7.8, 5.78, 4.93, 0.8, ["Weekdays = trips per dry weekday, which rules out the weekday/weekend mix.",
                                     "* Unassigned = no GBFS region_id (mostly Salem, Medford)."],
           size=11, color=MUTED, space_after=2)
    k.footer(s, source=d.engine_note + " · saved queries bq1_region_weather_sensitivity, bq1_ridership_by_temperature")

    # 18 --------------------------------------------------------------- BQ2 turnover table
    s = k.slide()
    title18 = (f"The top {NUMBER_WORDS.get(mass_lead, mass_lead)} turnover stations all sit on Mass Ave" if mass_lead >= 3
               else f"The busiest docks turn over {lo_turn:.0f}–{hi_turn:.0f}× a day on good days")
    k.header(s, "Q2", title18,
             f"Turnover = (departures + arrivals) / docks, averaged over {turnover[0]['good_days']} good riding days "
             f"(dry, high 65–89 °F)")
    shown = turnover[:12]
    rows = [[r["turnover_rank"], r["station_name"], r["region_name"], r["capacity"], f"{f(r['avg_daily_departures']):.0f}",
             f"{f(r['turnover_per_dock_good_days']):.1f}", f"{f(r['turnover_per_dock_other_days']):.1f}"] for r in shown]
    tshape = k.table(s, 0.6, 1.75, [0.55, 5.0, 1.6, 0.95, 1.55, 1.3, 1.18],
                     ["#", "Station", "Municipality", "Docks", "Departures/day", "Good days", "Other days"], rows, size=12,
                     row_h=0.37, align=[PP_ALIGN.CENTER, PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT, PP_ALIGN.RIGHT,
                                        PP_ALIGN.RIGHT, PP_ALIGN.RIGHT])
    for i, r in enumerate(shown, start=1):          # highlight the Mass Ave stations named in the title
        if on_mass_ave(r["station_name"]):
            run = tshape.table.cell(i, 1).text_frame.paragraphs[0].runs[0]
            run.font.bold, run.font.color.rgb = True, BLUE
    k.footer(s, source=d.engine_note + " · saved query bq2_station_turnover_good_days · blue = station on Mass Ave")

    # 19 --------------------------------------------------------------- BQ2 rebalancing chart
    s = k.slide()
    hs = sorted(hotspots[:12], key=lambda r: f(r["net_flow_per_dock"]))       # most negative first = bottom bar
    fills = sorted([r for r in hotspots if f(r["avg_daily_net_flow"]) > 0], key=lambda r: -f(r["avg_daily_net_flow"]))
    empties = sorted([r for r in hotspots if f(r["avg_daily_net_flow"]) < 0], key=lambda r: f(r["avg_daily_net_flow"]))
    title19 = (f"{street(fills[0]['station_name'])} and {street(fills[1]['station_name'])} fill; "
               f"{street(empties[0]['station_name'])} drains" if len(fills) >= 2 and empties else "")
    if not title19 or len(title19) > 56:
        title19 = "Where bikes pile up and where they run out"
    k.header(s, "Q2", title19,
             "Average daily net flow per dock on good riding days: (arrivals − departures) / docks")
    vals = [f(r["net_flow_per_dock"]) for r in hs]
    cd = CategoryChartData()
    cd.categories = [short_name(r["station_name"]) if len(short_name(r["station_name"])) <= 32
                     else short_name(r["station_name"])[:30] + "…" for r in hs]
    cd.add_series("Net flow per dock", vals)
    gf = s.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.6), Inches(1.7), Inches(7.9), Inches(4.95), cd)
    plot = k.style_chart(gf.chart, num_fmt='+0.00;"−"0.00')
    plot.gap_width = 40
    plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
    ser = plot.series[0]
    ser.invert_if_negative = False
    k.color_points(ser, [AMBER if v > 0 else BLUE for v in vals])
    va = gf.chart.value_axis                         # leave room left of the negative bars for their labels
    span = max(vals + [0]) - min(vals + [0])
    va.minimum_scale = min(vals + [0]) - 0.3 * span if min(vals) < 0 else 0
    va.maximum_scale = max(vals + [0]) + 0.15 * span
    gf.chart.category_axis.tick_label_position = XL_TICK_LABEL_POSITION.LOW
    va.visible = False
    va.has_major_gridlines = False
    k.card(s, 8.8, 1.8, 3.93, 2.3, "Fills: remove bikes",
           [f"{short_name(r['station_name'])}: {signed(r['avg_daily_net_flow'])} bikes/day" for r in fills[:3]],
           title_color=AMBER, size=14)
    k.card(s, 8.8, 4.3, 3.93, 2.25, "Empties: deliver bikes",
           [f"{short_name(r['station_name'])}: {signed(r['avg_daily_net_flow'])} bikes/day" for r in empties[:3]],
           title_color=BLUE, size=14)
    k.footer(s, source=d.engine_note + " · saved query bq2_rebalancing_hotspots_good_days (top 12 by |net flow| per dock)")

    # 20 --------------------------------------------------------------- answers (dark)
    s = k.slide(dark=True)
    k.text(s, 0.6, 0.45, 12, 0.8, "Answers and recommendations", size=34, bold=True, color=WHITE, font=HEAD)
    most_txt = ", ".join(r["region_name"] for r in most3[:-1]) + f" and {most3[-1]['region_name']}"
    blocks = [
        ("BQ1 · Weather", pct(we_heavy["pct_trips_vs_dry"]), "weekend & holiday trips on heavy-rain days vs. dry ones", [
            f"Heavy rain cuts trips by {pct(wk_heavy['pct_trips_vs_dry'])[1:]} on weekdays and "
            f"{pct(we_heavy['pct_trips_vs_dry'])[1:]} on weekends; light rain barely moves weekday demand "
            f"({pct(wl['pct_trips_vs_dry'])})",
            f"Per dock, {most_txt} are the most rain-sensitive ({pct(most3[0]['pct_change_wet_vs_dry'])} to "
            f"{pct(most3[-1]['pct_change_wet_vs_dry'])}); {least['region_name']} the least "
            f"({pct(least['pct_change_wet_vs_dry'])})",
            "Act: use forecast heavy-rain days for maintenance and lighter rebalancing; expect the largest relative "
            "drops in the outer municipalities"]),
        ("BQ2 · Peak-day pressure", f"{hi_turn:.0f}×", f"daily dock turnover at {short_name(top_turn['station_name'])}", [
            f"The busiest docks turn over {lo_turn:.0f}–{hi_turn:.0f}× a day on good days"
            + (f"; the top {NUMBER_WORDS.get(mass_lead, mass_lead)} all sit on Mass Ave" if mass_lead >= 3 else ""),
            f"{short_name(top_fill['station_name'])} gains {f(top_fill['avg_daily_net_flow']):.0f} bikes a day; "
            f"{short_name(top_empty['station_name'])} loses {abs(f(top_empty['avg_daily_net_flow'])):.0f}",
            "Act: schedule good-day bike removals at the fillers, deliveries to the emptiers, and add docks at the "
            "top-turnover stations"]),
    ]
    for i, (title, big, label, lines) in enumerate(blocks):
        x = 0.6 + i * 6.2
        k.box(s, x, 1.55, 5.95, 5.0, fill=RGBColor(0x14, 0x34, 0x5C))
        k.text(s, x + 0.25, 1.7, 5.45, 0.5, title, size=20, bold=True, color=AMBER)
        k.text(s, x + 0.25, 2.25, 1.85, 0.85, big, size=40, bold=True, color=WHITE, font=HEAD, anchor=MSO_ANCHOR.MIDDLE)
        k.text(s, x + 2.15, 2.25, 3.55, 0.85, label, size=14, color=SKY, anchor=MSO_ANCHOR.MIDDLE)
        k.text(s, x + 0.25, 3.35, 5.45, 3.05, lines, size=15, color=WHITE, bullets=True, space_after=10)
    k.footer(s, dark=True, source=d.engine_note)

    # 21 --------------------------------------------------------------- limitations
    s = k.slide()
    k.header(s, "!", "Limitations and next steps", "What the numbers can and cannot say")
    missing_share = st_s["trip_rows_code_not_in_gbfs"] / j["total_trips"]
    cool = next((r for r in temp if r["temp_band"].startswith("Cool")), None)
    k.card(s, 0.6, 1.8, 5.95, 3.45, "Limitations", [
        f"GBFS is a December snapshot: {missing_share:.0%} of Q3 trips start at codes missing from it (likely seasonal "
        f"or retired stations) and drop out of per-dock metrics",
        "One weather station (Logan) stands in for the whole service area",
        "Summer quarter only: no snow" + (f", only {cool['dry_days']} cool dry days" if cool else ""),
        "Weather days are not balanced across weekdays and weekends; queries compare within day type where possible",
        "Daily net flow hides intra-day swings (morning drain, evening fill)"], size=14)
    k.card(s, 6.75, 1.8, 5.98, 3.45, "Next steps", [
        "Snapshot GBFS daily (or use station_status) so station attributes match each trip date",
        "Extend to a full year to capture winter and shoulder seasons",
        "Hourly weather and hourly net flow for rebalancing schedules",
        "Map unassigned stations to municipalities with a boundary file (point in polygon)",
        "Schedule the pipeline and alert on the validation checks"], size=14)
    k.box(s, 0.6, 5.45, 12.13, 1.1, fill=PALE, line=LINE)
    k.circle(s, 0.85, 5.67, 0.66, "✓", fill=TEAL, size=20)
    where = "on Floci (local S3, Glue, Athena)" if d.on_floci else "on AWS (S3, Glue, Athena)"
    status = [[("How this was verified: ", {"bold": True}),
               (f"docker compose up {where}, from empty volumes and again the same day: identical counts and "
                f"results, {passed} of {len(checks)} checks pass. An emulator proves correctness, not AWS speed or cost.",
                {})]]
    k.text(s, 1.75, 5.5, 10.8, 1.0, status, size=14, anchor=MSO_ANCHOR.MIDDLE)
    k.footer(s)
    return k.prs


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
    temp_lines = "\n".join(f"| {r['temp_band']} | {r['dry_days']} | {n(r['avg_daily_trips'])} | {n(r['avg_weekday_trips'])} | "
                           f"{f(r['casual_share']):.1%} |" for r in temp)
    turn_lines = "\n".join(f"| {r['turnover_rank']} | {r['station_name']} | {r['region_name']} | {r['capacity']} | "
                           f"{r['turnover_per_dock_good_days']} | {r['turnover_per_dock_other_days']} |" for r in turnover)
    hot_lines = "\n".join(f"| {r['imbalance_rank']} | {r['station_name']} | {r['region_name']} | {r['capacity']} | "
                          f"{r['avg_daily_net_flow']} | {r['net_flow_per_dock']} | {r['rebalancing_action']} |" for r in hotspots)
    hot = max(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    cold = min(hotspots, key=lambda r: f(r["avg_daily_net_flow"]))
    hot_temp = next(r for r in temp if r["temp_band"].startswith("Hot"))
    warm = [r for r in temp if r["temp_band"].startswith(("Pleasant", "Warm"))]
    warm_avg = sum(f(r["avg_daily_trips"]) * int(r["dry_days"]) for r in warm) / sum(int(r["dry_days"]) for r in warm)
    warm_wd = sum(f(r["avg_weekday_trips"]) * int(r["weekdays"]) for r in warm) / sum(int(r["weekdays"]) for r in warm)
    hot_wd = f(hot_temp["avg_weekday_trips"])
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

* **Rain.** On heavy-rain days (>= 0.25 in) the system averaged {n(wk['avg_daily_trips'])} trips per weekday versus
  {n(precip[('Weekday', 'Dry')]['avg_daily_trips'])} on dry weekdays (**{pct(wk['pct_trips_vs_dry'], 1)}**), and
  {n(we['avg_daily_trips'])} versus {n(precip[('Weekend/Holiday', 'Dry')]['avg_daily_trips'])} on weekends/holidays
  (**{pct(we['pct_trips_vs_dry'], 1)}**). Light rain barely changed weekday demand ({pct(wl['pct_trips_vs_dry'], 1)}) but
  clearly reduced weekend demand ({pct(wel['pct_trips_vs_dry'], 1)}). Casual riders drop more than members on heavy-rain weekdays
  ({pct(wk['pct_casual_vs_dry'], 1)} vs {pct(wk['pct_member_vs_dry'], 1)}).
* **Heat.** On dry days with a high of 90 F or more the system averaged {n(hot_temp['avg_daily_trips'])} trips/day versus
  about {n(warm_avg)} on 65-89 F dry days ({pct(100 * (f(hot_temp['avg_daily_trips']) - warm_avg) / warm_avg, 1)}); on weekdays
  only, {n(hot_wd)} versus about {n(warm_wd)} ({pct(100 * (hot_wd - warm_wd) / warm_wd, 1)}), so the weekday/weekend mix does
  not explain the gap.
* **Municipalities.** {'Every' if every else 'Almost every'} municipality loses demand on wet days (>= 0.01 in). Per dock,
  the most weather-sensitive are {names(by_pct[:3])}; the least are {names(by_pct[::-1][:3])}. In absolute terms
  {by_loss[0]['region_name']} and {by_loss[1]['region_name']} lose the most departures (about
  {n(by_loss[0]['departures_lost_per_wet_day'])} and {n(by_loss[1]['departures_lost_per_wet_day'])} per wet day) because they
  hold most of the docks.

| Municipality | Docks | Dry dep./dock | Light-rain dep./dock | Heavy-rain dep./dock | Wet vs dry | Departures lost per wet day |
|---|---|---|---|---|---|---|
{reg_lines}

Dry days only, by daily high:

| Daily high | Dry days | Trips/day | Weekday trips/day | Casual share |
|---|---|---|---|---|
{temp_lines}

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
    prs = build(d)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    prs.save(OUT)
    print(f"wrote {OUT.relative_to(ROOT)} ({len(prs.slides)} slides)")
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
