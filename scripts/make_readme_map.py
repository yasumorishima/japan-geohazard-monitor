"""Writes the map that GitHub shows inside README.md (a ```geojson block: drag to move, zoom, press a mark for details).

python3 scripts/make_readme_map.py   -> replaces the block between the MAP markers of README.md

Marks: the first (isolated) M6+ mainshocks of docs/3d/quakes.csv (processed from the JMA catalogue), coloured by depth.
quakes.csv keeps whole km from 36N 136E (azimuthal equidistant), so places are good to about 1 km."""
import csv
import datetime
import json
import math
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
START, END = "<!-- MAP_START -->", "<!-- MAP_END -->"
MINMAG = 60                                       # magnitude * 10
DEPTH = [(30, "#ff7350"), (70, "#f2b134"), (1e9, "#1d7f87")]


def lonlat(x, y, r=6371.):
    d = math.hypot(x, y)
    if d == 0:
        return 136., 36.
    c, a = d / r, math.radians(36)
    la = math.asin(math.cos(c) * math.sin(a) + y * math.sin(c) * math.cos(a) / d)
    lo = math.atan2(x * math.sin(c), d * math.cos(a) * math.cos(c) - y * math.sin(a) * math.sin(c))
    return round(136 + math.degrees(lo), 2), round(math.degrees(la), 2)


def main():
    out = []
    for q in csv.DictReader(open(os.path.join(ROOT, "docs", "3d", "quakes.csv"))):
        m, z = int(q["mag10"]), float(q["depth"])
        if q["first"] != "1" or m < MINMAG:
            continue
        day = datetime.date(1983, 1, 1) + datetime.timedelta(int(float(q["day"])))
        out.append({"type": "Feature", "properties": {
            "date": day.isoformat(), "M": m / 10, "depth km": int(z),
            "marker-color": next(c for lim, c in DEPTH if z < lim),
            "marker-size": "small" if m < 65 else "medium" if m < 70 else "large"},
            "geometry": {"type": "Point", "coordinates": lonlat(float(q["x"]), float(q["y"]))}})
    s = '{"type":"FeatureCollection","features":[\n' + ",\n".join(
        json.dumps(f, separators=(",", ":")) for f in out) + "\n]}"
    p = os.path.join(ROOT, "README.md")
    md = open(p, encoding="utf-8").read()
    assert md.count(START) == 1 and md.count(END) == 1, "MAP markers missing in README.md"
    md = md[:md.index(START) + len(START)] + "\n\n```geojson\n" + s + "\n```\n\n" + md[md.index(END):]
    open(p, "w", encoding="utf-8").write(md)
    print(len(out), "marks,", len(md.encode()), "bytes in README.md")


if __name__ == "__main__":
    main()
