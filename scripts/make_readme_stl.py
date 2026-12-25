"""Writes the small 3-D model that GitHub shows inside README.md (a ```stl block: drag to turn it, no program needed).

python3 scripts/make_readme_stl.py          -> replaces the block between the STL markers of README.md
python3 scripts/make_readme_stl.py OUT.stl  -> writes the model alone

The main islands of Japan (coast: docs/3d/coast.json, Natural Earth; heights: docs/3d/height.png, NOAA ETOPO 2022,
both public domain; heights drawn EX times, on a slab SLAB km thick) and, hanging below, the first (isolated) M6+
mainshocks of docs/3d/quakes.csv (processed from the JMA catalogue) as small solids at their true depth.
Units: km / 10. x = east, y = north, z = up. Needs numpy, scipy, shapely, pillow."""
import csv
import json
import os
import sys

import numpy as np
from PIL import Image
from scipy.interpolate import LinearNDInterpolator
from scipy.ndimage import maximum_filter, uniform_filter
from scipy.spatial import Delaunay
from shapely import contains_xy
from shapely.geometry import Point, Polygon

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D3 = os.path.join(ROOT, "docs", "3d")
EX, SLAB, MINMAG, POINTS = 16, 12, 60, 620
X0, X1, Y0, Y1 = -700, 950, -700, 1050          # km from 36N 136E
START, END = "<!-- STL_START -->", "<!-- STL_END -->"


def islands():
    for r in json.load(open(os.path.join(D3, "coast.json"))):
        if len(r) < 4 or r[0] != r[-1]:
            continue
        g = Polygon(r).buffer(0)
        c = g.centroid
        if g.area > 400 and X0 < c.x < X1 and Y0 < c.y < Y1 and c.x > -640 + max(0, c.y + 200) * 1.05:
            g = g.simplify(5)
            yield g if g.geom_type == "Polygon" else max(g.geoms, key=lambda q: q.area)


def surface():
    """Coast corners plus the inland grid points where the mesh is most wrong (greedy), and the walls of the slab."""
    h = np.asarray(Image.open(os.path.join(D3, "height.png"))).astype(float) * .056 - 10.2
    h = np.maximum(uniform_filter(h, 3), 0) * EX
    jj, ii = np.mgrid[:h.shape[0], :h.shape[1]]
    x, y = -1550 + ii * 5., 1300 - jj * 5.
    isl = list(islands())
    total, out = sum(g.area for g in isl), []
    for g in isl:
        ring = np.array(g.exterior.coords)[:-1]
        if not g.exterior.is_ccw:
            ring = ring[::-1]
        p = np.c_[ring, np.zeros(len(ring))]
        inner = contains_xy(g.buffer(-7), x, y)
        left = int(POINTS * g.area / total)
        while left > 0 and inner.any():
            f = LinearNDInterpolator(p[:, :2], p[:, 2])
            e = np.where(inner, np.abs(np.nan_to_num(f(x, y)) - h), 0)
            top = (e == maximum_filter(e, 5)) & (e > 0)
            k = min(25, left, top.sum())
            if k == 0:
                break
            top &= e >= np.sort(e[top])[-k]
            p = np.r_[p, np.c_[x[top], y[top], h[top]]]
            inner &= ~top
            left -= top.sum()
        for t in Delaunay(p[:, :2]).simplices:
            a, b, c = p[t]
            if g.contains(Point((a + b + c)[:2] / 3)):
                out.append((a, b, c) if np.cross(b - a, c - a)[2] > 0 else (a, c, b))
        for a, b in zip(ring, np.roll(ring, -1, 0)):
            a0, b0, a1, b1 = (*a, -SLAB), (*b, -SLAB), (*a, 0), (*b, 0)
            out += [(a0, b0, b1), (a0, b1, a1)]
    return out


def shocks():
    out, n = [], 0
    t = [(1, 1, 1), (1, -1, -1), (-1, 1, -1), (-1, -1, 1)]
    for q in csv.DictReader(open(os.path.join(D3, "quakes.csv"))):
        x, y, z = float(q["x"]), float(q["y"]), -float(q["depth"])
        if q["first"] != "1" or int(q["mag10"]) < MINMAG or not (X0 < x < X1 and Y0 < y < Y1):
            continue
        r = 13 * 1.4 ** (int(q["mag10"]) / 10 - 6)
        p = [np.array((x + a * r, y + b * r, z + c * r)) for a, b, c in t]
        out += [(p[0], p[1], p[2]), (p[0], p[2], p[3]), (p[0], p[3], p[1]), (p[1], p[3], p[2])]
        n += 1
    return out, n


def num(v):
    s = ("%.1f" % v).rstrip("0").rstrip(".")
    return "0" if s in ("-0", "") else s


def ascii_stl(tri):
    L = ["solid japan"]
    for t in tri:
        t = np.array(t) / 10
        n = np.cross(t[1] - t[0], t[2] - t[0])
        L += ["facet normal " + " ".join(num(v) for v in n / np.linalg.norm(n)), "outer loop"]
        L += ["vertex " + " ".join(num(v) for v in p) for p in t]
        L += ["endloop", "endfacet"]
    return "\n".join(L + ["endsolid japan"])


def main():
    a, (b, n) = surface(), shocks()
    s = ascii_stl(a + b)
    print(json.dumps({"surface facets": len(a), "shocks": n, "bytes": len(s)}))
    if len(sys.argv) > 1:
        open(sys.argv[1], "w").write(s + "\n")
        return
    p = os.path.join(ROOT, "README.md")
    md = open(p, encoding="utf-8").read()
    assert md.count(START) == 1 and md.count(END) == 1, "STL markers missing in README.md"
    md = md[:md.index(START) + len(START)] + "\n\n```stl\n" + s + "\n```\n\n" + md[md.index(END):]
    assert len(md.encode()) < 480_000, "README.md would pass GitHub's display size (500 kB)"
    open(p, "w", encoding="utf-8").write(md)


if __name__ == "__main__":
    main()
