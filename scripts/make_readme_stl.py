"""Writes the small 3-D model that GitHub shows inside README.md (a ```stl block: drag to turn it, no program needed).

python3 scripts/make_readme_stl.py          -> replaces the block between the STL markers of README.md
python3 scripts/make_readme_stl.py OUT.stl  -> writes the model alone

From above: land and sea floor around the main islands, docs/3d/height.png (NOAA ETOPO 2022, public domain; heights
drawn EX times, land lifted by LIFT km so that the coast shows in one colour). From below: the first (isolated) M6+
mainshocks of docs/3d/quakes.csv (processed from the JMA catalogue) as small solids at their true depth.
Units: km / 10. x = east, y = north, z = up. Needs numpy, scipy, pillow."""
import csv
import json
import os
import sys

import numpy as np
from PIL import Image
from scipy.interpolate import LinearNDInterpolator
from scipy.ndimage import maximum_filter, uniform_filter
from scipy.spatial import Delaunay

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D3 = os.path.join(ROOT, "docs", "3d")
EX, LIFT, MINMAG, POINTS = 10, 14, 60, 1150
X0, X1, Y0, Y1 = -700, 950, -700, 1050          # km from 36N 136E
START, END = "<!-- STL_START -->", "<!-- STL_END -->"


def surface():
    """Greedy triangulation: keep adding the grid points where the mesh is most wrong, until POINTS corners."""
    h = np.asarray(Image.open(os.path.join(D3, "height.png"))).astype(float) * .056 - 10.2
    h = h[(1300 - Y1) // 5:(1300 - Y0) // 5 + 1, (X0 + 1550) // 5:(X1 + 1550) // 5 + 1]
    land = uniform_filter((h > .03).astype(float), 3) >= .5
    z = np.where(land, np.maximum(uniform_filter(h, 3), 0) * EX + LIFT, np.minimum(uniform_filter(h, 5), 0) * EX)
    ny, nx = z.shape
    jj, ii = np.mgrid[:ny, :nx]
    x, y = X0 + ii * 5., Y1 - jj * 5.
    use = np.zeros(z.shape, bool)
    use[::ny - 1, ::50] = use[::50, ::nx - 1] = use[::ny - 1, ::nx - 1] = True
    while use.sum() < POINTS:
        f = LinearNDInterpolator(np.c_[x[use], y[use]], z[use])
        e = np.nan_to_num(np.abs(f(x, y) - z)) * np.where(maximum_filter(land, 5), 2., 1.)
        top = (e == maximum_filter(e, 7)) & (e > 0) & ~use
        k = min(60, POINTS - use.sum(), top.sum())
        if k == 0:
            break
        use |= top & (e >= np.sort(e[top])[-k])
    p = np.c_[x[use], y[use], z[use]]
    out = []
    for t in Delaunay(p[:, :2]).simplices:
        a, b, c = p[t]
        out.append((a, b, c) if np.cross(b - a, c - a)[2] > 0 else (a, c, b))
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
