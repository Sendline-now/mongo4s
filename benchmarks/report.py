"""Turns a results directory of run-linux.sh into the charts and tables of BENCHMARKS.md.

python3 benchmarks/report.py target/jmh-<date> > tables.md
"""

import json
import sys
from html import escape
from pathlib import Path

results = Path(sys.argv[1])
charts = Path(__file__).parent / "charts"

SCHEMES = {
    "light": dict(text="#11151a", muted="#56606c", line="#aab4bf", accent="#367148", other="#8a96a3"),
    "dark": dict(text="#f1f3f5", muted="#959fab", line="#3f4a57", accent="#5bbf7a", other="#667382"),
}
NO_BREAK = "\u00a0"
NS = {"ns/op": 1, "us/op": 1e3, "ms/op": 1e6}


def load(suite):
    found = {}
    for row in json.loads((results / f"{suite}.json").read_text()):
        metric = row["primaryMetric"]
        unit = NS[metric["scoreUnit"]]
        key = (row["benchmark"].rsplit(".", 1)[1], *row.get("params", {}).values())
        found[key] = dict(
            time=metric["score"] * unit,
            error=metric["scoreError"] * unit,
            memory=row["secondaryMetrics"]["gc.alloc.rate.norm"]["score"],
        )
    return found


def digits(value):
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def scaled(values, steps):
    size, unit = next((step for step in steps if max(values) >= step[0]), steps[-1])
    return [f"{digits(value / size)} {unit}" for value in values]


def times(values):
    return scaled(values, [(1e6, "ms"), (1e3, "µs"), (1, "ns")])


def millis(values):
    return [f"{value / 1e6:.2f} ms" if value < 1e7 else f"{value / 1e6:.1f} ms" if value < 1e8 else f"{value / 1e6:,.0f} ms" for value in values]


def sizes(values):
    return scaled(values, [(1 << 30, "GB"), (1 << 20, "MB"), (1 << 10, "KB"), (1, "B")])


def table(corner, columns, rows):
    print(f"| {corner} | {' | '.join(columns)} |")
    print(f"| --- |{' ---: |' * len(columns)}")
    for name, cells in rows:
        print(f"| {name} | {' | '.join(cell.replace(' ', NO_BREAK) for cell in cells)} |")
    print()


def chart(name, title, description, panels):
    width, left, right, bar, step = 480, 176, 72, 18, 30
    for scheme, ink in SCHEMES.items():
        y, body = 26, []
        for heading, rows, shown in panels:
            body.append(f'<text x="0" y="{y}" font-size="15" font-weight="600" fill="{ink["text"]}">{escape(heading)}</text>')
            top = y + 14
            longest = max(value for _, value in rows)
            for i, (label, value) in enumerate(rows):
                row = top + i * step
                ours = label.startswith("mongo4s")
                length = max(4, value / longest * (width - left - right))
                weight = ' font-weight="600"' if ours else ""
                body.append(f'<text x="{left - 12}" y="{row + 14}" text-anchor="end" font-size="15"{weight} fill="{ink["text"]}">{escape(label)}</text>')
                body.append(
                    f'<path d="M{left} {row}h{length - 4:.1f}a4 4 0 0 1 4 4v{bar - 8}a4 4 0 0 1 -4 4H{left}z" fill="{ink["accent" if ours else "other"]}"/>'
                )
                body.append(f'<text x="{left + length + 8:.1f}" y="{row + 14}" font-size="15"{weight} fill="{ink["text"]}">{escape(shown[i])}</text>')
            bottom = top + len(rows) * step - (step - bar)
            body.append(f'<path d="M{left} {top - 4}V{bottom + 4}" stroke="{ink["line"]}"/>')
            y = bottom + 46
        height = y - 34
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" '
            f"font-family=\"'IBM Plex Sans', 'Segoe UI', Helvetica, Arial, sans-serif\">\n"
            f"<title>{escape(title)}</title>\n<desc>{escape(description)}</desc>\n" + "\n".join(body) + "\n</svg>\n"
        )
        charts.mkdir(exist_ok=True)
        (charts / f"{name}-{scheme}.svg").write_text(svg, encoding="utf8", newline="\n")


client = load("Client")
operations = [
    ("findOne", "Read one order by id"),
    ("findHundred", "Read 100 orders"),
    ("findThousand", "Read 1,000 orders"),
    ("streamThousand", "Stream 1,000 orders"),
    ("streamHundredThousand", "Stream 100,000 orders"),
    ("insertOne", "Insert one order"),
    ("insertHundred", "Insert 100 orders"),
    ("updateOne", "Update one order"),
]


def clients(heading, stacks):
    for measure, shown in (("time", millis), ("memory", sizes)):
        print(f"{heading}, {measure}\n")
        rows = [(title, shown([client[(op, stack)][measure] for stack, _ in stacks])) for op, title in operations]
        table("Operation", [label for _, label in stacks], rows)


for runtime, name in (("cats", "cats-effect"), ("zio", "ZIO")):
    clients(
        name,
        [
            ("driver", "Plain Java driver"),
            (f"mongo4s-{runtime}", "**mongo4s**"),
            (f"mongo4cats-{runtime}-circe", "mongo4cats + circe"),
            (f"mongo4cats-{runtime}-ziojson", "mongo4cats + zio-json"),
        ],
    )
clients("Runtimes", [("driver", "Plain Java driver"), *((f"mongo4s-{r}", n) for r, n in (("cats", "cats-effect"), ("zio", "ZIO"), ("rapid", "rapid"), ("kyo", "Kyo")))])

stacks = [
    ("driver", "Plain Java driver"),
    ("mongo4s-cats", "mongo4s"),
    ("mongo4cats-cats-ziojson", "mongo4cats + zio-json"),
    ("mongo4cats-cats-circe", "mongo4cats + circe"),
]
picked = [(label, client[("findThousand", stack)]) for stack, label in stacks]
chart(
    "clients",
    "Reading 1,000 orders from MongoDB on cats-effect",
    "Time and memory for the plain Java driver, mongo4s and mongo4cats. Shorter bars are better.",
    [
        ("Time to read 1,000 orders", [(label, r["time"]) for label, r in picked], times([r["time"] for _, r in picked])),
        ("Memory allocated on the way", [(label, r["memory"]) for label, r in picked], sizes([r["memory"] for _, r in picked])),
    ],
)

codecs = [
    ("handWritten", "Hand-written code"),
    ("wire", "mongo4s WireCodec"),
    ("calypso", "calypso"),
    ("medeia", "medeia"),
    ("zioBson", "zio-bson"),
    ("zioJson", "mongo4cats + zio-json"),
    ("circe", "mongo4cats + circe"),
]
for suite, what in (("OrderCodec", "Order, ten items"), ("WireFreeCodec", "Person, seven fields")):
    if not (results / f"{suite}.json").exists():
        continue
    found = load(suite)
    columns = []
    for way in ("Decode", "Encode"):
        for measure, shown in (("time", times), ("memory", sizes)):
            columns.append(shown([found[(codec + way,)][measure] for codec, _ in codecs]))
    print(f"{what}\n")
    rows = [(f"**{label}**" if codec == "wire" else label, [column[i] for column in columns]) for i, (codec, label) in enumerate(codecs)]
    table("Codec", ["Read: time", "Read: memory", "Write: time", "Write: memory"], rows)
    if suite == "OrderCodec":
        panels = []
        for way, heading in (("Decode", "BSON bytes to a case class"), ("Encode", "A case class to BSON bytes")):
            values = [found[(codec + way,)]["time"] for codec, _ in codecs]
            panels.append((heading, [(label, value) for (_, label), value in zip(codecs, values)], times(values)))
        chart("codecs", "Encoding and decoding one order", "Time per order for seven codecs. Shorter bars are better.", panels)

for path in sorted(results.glob("*.json")):
    if path.stem in ("ping", "smoke"):
        continue
    print(f"{path.stem}\n")
    table(
        "Benchmark",
        ["Time", "± 99.9%", "Memory"],
        [(f"`{' '.join(key)}`", [times([r['time']])[0], times([r['error']])[0], sizes([r['memory']])[0]]) for key, r in load(path.stem).items()],
    )
