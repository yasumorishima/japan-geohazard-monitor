# -*- coding: utf-8 -*-
"""Pictures for the top README (plain-language overview of the sudden-earthquake research).

Writes, under docs/img/ (each in a light and a dark version):
  skill_gauge_{light,dark}.png     where the skill stands: chance level 0.5, now 0.778 (honest axis), goal 0.90
  activity_map_{light,dark}.gif    animated world map 2019-2024: a SIMPLE ACTIVITY-BASED SCORE (for illustration
                                   only, not the research model) and where first (isolated) M>=6 mainshocks happened
  fair_test_{light,dark}.png       how predictions are checked: sealed before the answer, scored on unseen periods
  tested_sources_{light,dark}.png  non-earthquake data sources tested, effect size against coverage
                                   (rows of research/sudden_axis/pilots.csv)

Sources (all public domain / open):
  - USGS ComCat (earthquake.usgs.gov FDSN event service), M>=5, 1970-2024, fetched by this script and cached.
  - Natural Earth 1:110m land polygons (public domain) for the map outline.
  - research/sudden_axis/stand.csv and pilots.csv (numbers copied from the run logs).
Nothing here uses the research model's scores: the production models contain columns built from inputs whose
licences do not allow redistribution of per-cell fields, so the map shows only a score computed here from ComCat.

Definitions used on the map (same rules as the research arena, recomputed here from ComCat alone):
  arena cells   1-degree cells that held at least two M>=5 shocks in 1970-1984
  first M>=6    an M>=6 shock not inside the Gardner-Knopoff (1974) space-time window of any earlier M>=5 shock of
                at least the same magnitude (the "isolated mainshock" of the research)
  map score     number of M>=5 shocks in the cell during the previous 10 years (only past data at each frame)

Run:  python scripts/make_readme_visuals.py [--cache DIR]
Needs numpy, matplotlib, pillow.  The ComCat fetch takes a few minutes the first time.
"""
import argparse
import csv
import io
import json
import math
import os
import time
import urllib.request
from datetime import date, datetime

import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Polygon, Rectangle
from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "docs", "img")
UA = {"User-Agent": "research-client"}
FDSN = ("https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime={a}&endtime={b}"
        "&minmagnitude=5&orderby=time-asc")
LAND = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/geojson/ne_110m_land.geojson"

# numbers shown in the gauge (copied from research/sudden_axis/stand.csv, checked below)
HONEST, MAIN, START, GOAL = 0.777844, 0.787474, 0.752753, 0.90

THEMES = {
    "light": dict(bg="#ffffff", ink="#191919", ink2="#666666", grid="#e7e7e7", axis="#c2c2c2", land="#eeeeec",
                  coast="#c9c9c4", blue="#257de0", orange="#f47230", ramp=["#cce3fd", "#84b9f3", "#338ced",
                                                                            "#1b64be", "#0e3d7e"],
                  zone="#e6f4ea", zone_ink="#006c10", track="#efefef"),
    "dark": dict(bg="#191919", ink="#efefef", ink2="#9c9c9c", grid="#303030", axis="#474747", land="#2a2a2a",
                 coast="#4a4a4a", blue="#338ced", orange="#e76624", ramp=["#0f4a96", "#1b64be", "#338ced",
                                                                           "#6aabf1", "#b6d5f8"],
                 zone="#112417", zone_ink="#53c556", track="#383838"),
}


def style(th):
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 12, "axes.edgecolor": th["axis"], "axes.labelcolor": th["ink2"],
        "xtick.color": th["ink2"], "ytick.color": th["ink2"], "text.color": th["ink"],
        "figure.facecolor": th["bg"], "axes.facecolor": th["bg"], "savefig.facecolor": th["bg"],
    })


# ----------------------------------------------------------------------------------------------- data
def get(url, path):
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return
    for k in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=180) as r:
                data = r.read()
            with open(path + ".part", "wb") as f:
                f.write(data)
            os.replace(path + ".part", path)
            return
        except OSError as e:
            print("retry", k + 1, url[:90], e, flush=True)
            time.sleep(10 * (k + 1))
    raise SystemExit("could not fetch " + url)


def catalogue(cache):
    """ComCat M>=5, 1970-01-01 .. 2025-01-01, as arrays (t in days since 1970-01-01, lat, lon, mag)."""
    t, la, lo, mg = [], [], [], []
    d0 = date(1970, 1, 1).toordinal()
    for y in range(1970, 2025, 5):
        b = min(y + 5, 2025)
        p = os.path.join(cache, "comcat_m5_%d_%d.csv" % (y, b))
        get(FDSN.format(a="%d-01-01" % y, b="%d-01-01" % b), p)
        n = 0
        with open(p, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                try:
                    m = float(r["mag"])
                    d = datetime.strptime(r["time"][:19], "%Y-%m-%dT%H:%M:%S")
                    y_, x_ = float(r["latitude"]), float(r["longitude"])
                except (ValueError, KeyError):
                    continue
                t.append(d.toordinal() - d0 + (d.hour * 3600 + d.minute * 60 + d.second) / 86400.0)
                la.append(y_)
                lo.append(x_)
                mg.append(m)
                n += 1
        assert n > 3000, ("too few events in", p, n)  # about 1,300-1,700 M>=5 per year
    o = np.argsort(np.array(t), kind="stable")
    return tuple(np.array(v)[o] for v in (t, la, lo, mg))


def km(la1, lo1, la2, lo2):
    p1, p2 = np.radians(la1), np.radians(la2)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.sqrt(np.minimum(a, 1.0)))


def gk_isolated(idx, t, la, lo, mg):
    """Gardner-Knopoff 1974: True where shock idx[k] is not inside the window of an earlier shock >= its size."""
    L = 10.0 ** (0.1238 * mg + 0.983)
    T = np.where(mg >= 6.5, 10.0 ** (0.032 * mg + 2.7389), 10.0 ** (0.5409 * mg - 0.547))
    reach = float(T.max())
    keep = np.ones(len(idx), bool)
    for k, i in enumerate(idx):
        a = np.searchsorted(t, t[i] - reach, side="left")
        s = np.arange(a, i)
        s = s[(mg[s] >= mg[i]) & (t[i] - t[s] <= T[s])]
        if len(s) and (km(la[s], lo[s], la[i], lo[i]) <= L[s]).any():
            keep[k] = False
    return keep


def land_polygons(cache):
    p = os.path.join(cache, "ne_110m_land.geojson")
    get(LAND, p)
    with open(p, encoding="utf-8") as f:
        g = json.load(f)
    polys = []
    for ft in g["features"]:
        geo = ft["geometry"]
        parts = geo["coordinates"] if geo["type"] == "MultiPolygon" else [geo["coordinates"]]
        for part in parts:
            polys.append(np.array(part[0]))
    assert len(polys) > 100, "land outline looks wrong"
    return polys


# ----------------------------------------------------------------------------------------------- figures
def gauge(th, mode):
    style(th)
    fig, ax = plt.subplots(figsize=(10, 3.6), dpi=110)
    lo_, hi_ = 0.5, 1.0
    ax.add_patch(FancyBboxPatch((lo_, -0.16), hi_ - lo_, 0.32, boxstyle="round,pad=0,rounding_size=0.02",
                                fc=th["track"], ec="none", mutation_aspect=0.5))
    ax.add_patch(FancyBboxPatch((lo_, -0.16), HONEST - lo_, 0.32, boxstyle="round,pad=0,rounding_size=0.02",
                                fc=th["blue"], ec="none", mutation_aspect=0.5))
    ax.plot([GOAL, GOAL], [-0.16, 0.30], color=th["orange"], lw=3, solid_capstyle="round")
    ax.text(lo_, 0.36, "0.5\ncoin toss", ha="left", va="bottom", color=th["ink2"], fontsize=11)
    ax.text(HONEST, 0.36, "now  0.778", ha="center", va="bottom", color=th["ink"], fontsize=15, fontweight="bold")
    ax.text(GOAL, 0.36, "goal  0.90\nnot reached by anyone yet", ha="center", va="bottom", color=th["ink"],
            fontsize=11)
    ax.text(hi_, 0.36, "1.0\nperfect", ha="right", va="bottom", color=th["ink2"], fontsize=11)
    ax.plot([START, START], [-0.16, -0.24], color=th["ink2"], lw=1.5)
    ax.plot([MAIN, MAIN], [-0.16, -0.24], color=th["ink2"], lw=1.5)
    ax.text(START + 0.004, -0.27, "0.753  starting point:\n'quakes happen where\nthey happened before'",
            ha="right", va="top", color=th["ink2"], fontsize=10)
    ax.text(MAIN - 0.004, -0.27, "0.787  same model on the main axis\n(days near other large quakes\nleft out)",
            ha="left", va="top", color=th["ink2"], fontsize=10)
    ax.set_xlim(0.49, 1.01)
    ax.set_ylim(-0.85, 0.85)
    ax.axis("off")
    fig.suptitle("How well are first large earthquakes told apart in advance?", x=0.02, ha="left",
                 fontsize=15, fontweight="bold", color=th["ink"])
    fig.text(0.02, 0.02, "Score = chance that a day shortly before a first M6+ mainshock ranks above a quiet day\n"
             "(ROC AUC; 2,280 one-degree cells worldwide, 25 past test periods).", fontsize=9.5, color=th["ink2"])
    fig.subplots_adjust(left=0.02, right=0.98, top=0.87, bottom=0.12)
    fig.savefig(os.path.join(OUT, "skill_gauge_%s.png" % mode))
    plt.close(fig)


def fair_test(th, mode):
    style(th)
    fig, ax = plt.subplots(figsize=(10, 4.2), dpi=110)
    ax.set_xlim(0, 100)
    ax.set_ylim(-2, 42)
    ax.axis("off")
    steps = [
        (2, "1  Learn", "only from earthquakes\nbefore a cut-off date", th["blue"]),
        (27, "2  Seal", "write down the rule and\nthe predictions; publish\na fingerprint (hash) first", th["blue"]),
        (52, "3  Wait", "the future period\nhappens; nobody can\nchange the sealed file", th["ink2"]),
        (77, "4  Score", "open the seal and compare\nwith what actually\nhappened", th["orange"]),
    ]
    for x, head, body, col in steps:
        ax.add_patch(FancyBboxPatch((x, 12), 21, 22, boxstyle="round,pad=0.4,rounding_size=1.5", fc=th["bg"],
                                    ec=col, lw=2.2))
        ax.text(x + 10.5, 30.5, head, ha="center", va="center", fontsize=14, fontweight="bold", color=th["ink"])
        ax.text(x + 10.5, 21, body, ha="center", va="center", fontsize=10.5, color=th["ink2"],
                linespacing=1.35)
    for x in (23.6, 48.6, 73.6):
        ax.annotate("", xy=(x + 3.0, 23), xytext=(x, 23),
                    arrowprops=dict(arrowstyle="-|>", color=th["ink2"], lw=1.8, mutation_scale=16))
    ax.text(1, 5.5, "Also: shuffled data must score about zero, planted test signals must be found, and every "
            "result is recorded,\nincluding the ones that did not help.", fontsize=10, color=th["ink2"])
    ax.text(1, -0.5, "Next sealed checks: 2026 (scored from March 2027) and 2027 (sealed before 2027-02-01, "
            "scored in 2028).", fontsize=10, color=th["ink2"])
    fig.suptitle("How the numbers are kept honest", x=0.02, ha="left", fontsize=15, fontweight="bold",
                 color=th["ink"])
    fig.subplots_adjust(left=0.01, right=0.99, top=0.88, bottom=0.02)
    fig.savefig(os.path.join(OUT, "fair_test_%s.png" % mode))
    plt.close(fig)


GATE_GAIN, GAIN_K = 0.0006, 0.018  # pilot gate of research/sudden_axis/make_figs.py


def s_needed(c):
    return (GATE_GAIN / (GAIN_K * c)) ** 0.5


NAMES = {"972": ("GRACE gravity", -95, 6), "983": ("sea-surface height", -118, -14),
         "1074": ("ocean hydrophones", 8, -3), "973": ("ionosphere (TEC)", 10, 14)}


def tested_sources(th, mode):
    rows = list(csv.DictReader(open(os.path.join(ROOT, "research", "sudden_axis", "pilots.csv"),
                                    newline="", encoding="utf-8")))
    assert rows and {"group", "c", "s", "s_upper"} <= set(rows[0]), "pilots.csv columns changed"
    style(th)
    fig, ax = plt.subplots(figsize=(10, 6), dpi=110)
    cs = np.linspace(0.02, 1.0, 300)
    ax.fill_between(cs * 100, s_needed(cs), 1.0, color=th["zone"], lw=0, zorder=0)
    ax.plot(cs * 100, s_needed(cs), color=th["zone_ink"], lw=1.6, ls="--", zorder=1)
    ax.text(55, 0.62, "signal big enough to be worth a full test", color=th["zone_ink"], fontsize=12,
            ha="center", fontweight="bold")
    n = 0
    for r in rows:
        c, s, u = float(r["c"]) * 100, abs(float(r["s"])), float(r["s_upper"])
        ax.plot([c, c], [s, u], color=th["ink2"], lw=1, alpha=0.45, zorder=2)
        ax.plot([c], [s], "o", ms=8, color=th["blue"], mec=th["bg"], mew=1.5, zorder=3)
        if r["group"] in NAMES:
            name, dx, dy = NAMES[r["group"]]
            ax.annotate(name, (c, s), xytext=(dx, dy), textcoords="offset points", fontsize=9.5,
                        color=th["ink2"], zorder=4)
        n += 1
    ax.set_xlim(0, 102)
    ax.set_ylim(0, 0.70)
    ax.set_xlabel("share of first-mainshock days the source could see (%)")
    ax.set_ylabel("largest difference found (standard deviations)")
    ax.grid(color=th["grid"], lw=0.8)
    ax.set_axisbelow(True)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    fig.suptitle("%d non-earthquake data sources tested: none showed a big enough signal" % n, x=0.02,
                 ha="left", fontsize=15, fontweight="bold", color=th["ink"])
    fig.text(0.02, 0.905, "Dots: the largest effect each source showed; grey line: how large it could still be "
             "(95% interval). A 'no' is a result too.", fontsize=10, color=th["ink2"])
    fig.text(0.02, 0.015, "Satellites, ionosphere, ocean, atmosphere, gravity, gas... Data: "
             "research/sudden_axis/pilots.csv", fontsize=9, color=th["ink2"])
    fig.subplots_adjust(left=0.09, right=0.98, top=0.86, bottom=0.14)
    fig.savefig(os.path.join(OUT, "tested_sources_%s.png" % mode))
    plt.close(fig)


BINS = [1, 3, 10, 30]  # score bins: 1-2, 3-9, 10-29, 30+ M>=5 shocks in the previous 10 years (0 = not drawn)
BIN_TXT = ["1-2", "3-9", "10-29", "30+"]


def activity_map(th, mode, ev, polys, first):
    t, la, lo, mg, cells = ev
    style(th)
    d0 = date(1970, 1, 1).toordinal()
    months = [(y, m) for y in range(2019, 2025) for m in range(1, 13)]
    gid = (np.floor(la).astype(int) + 90) * 360 + (np.floor(lo).astype(int) + 180)
    clat = cells // 360 - 90
    clon = cells % 360 - 180
    cmap = matplotlib.colors.ListedColormap(th["ramp"][1:])
    frames = []
    fi_t, fi_la, fi_lo, fi_m = first
    for k, (y, m) in enumerate(months):
        t0 = date(y, m, 1).toordinal() - d0
        t1 = (date(y + (m == 12), m % 12 + 1, 1).toordinal()) - d0
        w = (t >= t0 - 3652.5) & (t < t0)
        u, cnt = np.unique(gid[w], return_counts=True)
        sc = dict(zip(u.tolist(), cnt.tolist()))
        fig = plt.figure(figsize=(9.6, 5.4), dpi=100)
        ax = fig.add_axes([0.01, 0.15, 0.98, 0.74])
        for p in polys:
            ax.add_patch(Polygon(p, closed=True, fc=th["land"], ec=th["coast"], lw=0.5, zorder=0))
        grid = np.full((180, 360), np.nan)
        val = np.array([sc.get(c, 0) for c in cells.tolist()])
        grid[clat + 90, clon + 180] = np.digitize(val, BINS) - 1.0  # -1 = no M5+ in 10 years
        grid[grid < 0] = np.nan
        ax.imshow(grid, origin="lower", extent=(-180, 180, -90, 90), cmap=cmap, vmin=-0.5, vmax=3.5,
                  interpolation="nearest", zorder=1)
        # first mainshocks: this month large, previous two months smaller and fainter
        for age, (size, alpha) in enumerate([(150, 1.0), (60, 0.55), (30, 0.3)]):
            mm = m - age
            yy = y
            while mm < 1:
                mm += 12
                yy -= 1
            s0 = date(yy, mm, 1).toordinal() - d0
            s1 = date(yy + (mm == 12), mm % 12 + 1, 1).toordinal() - d0
            q = (fi_t >= s0) & (fi_t < s1)
            if q.any():
                ax.scatter(fi_lo[q], fi_la[q], s=size, facecolor=th["orange"], edgecolor=th["bg"], lw=1.5,
                           alpha=alpha, zorder=3 + (2 - age))
        ax.set_xlim(-180, 180)
        ax.set_ylim(-60, 75)
        ax.set_aspect("equal")
        ax.axis("off")
        nmon = int(((fi_t >= t0) & (fi_t < t1)).sum())
        fig.text(0.02, 0.955, "Where first large earthquakes struck, month by month", fontsize=14,
                 fontweight="bold", color=th["ink"], va="top")
        fig.text(0.02, 0.905, "Blue cells: a simple activity score (M5+ shocks in the cell in the past 10 years) "
                 "- for illustration, not the research model", fontsize=9, color=th["ink2"], va="top")
        fig.text(0.98, 0.955, "%d-%02d" % (y, m), fontsize=16, fontweight="bold", color=th["ink"], ha="right",
                 va="top")
        # legend
        lx = 0.02
        fig.text(lx, 0.085, "M5+ in past 10 years:", fontsize=9, color=th["ink2"], va="center")
        for b in range(4):
            x = lx + 0.17 + b * 0.075
            fig.patches.append(Rectangle((x, 0.07), 0.018, 0.032, transform=fig.transFigure,
                                         fc=th["ramp"][b + 1], ec="none"))
            fig.text(x + 0.022, 0.085, BIN_TXT[b], fontsize=9, color=th["ink2"], va="center")
        fig.patches.append(plt.Circle((0.52, 0.086), 0.009, transform=fig.transFigure, fc=th["orange"],
                                      ec="none"))
        fig.text(0.535, 0.085, "first M6+ mainshocks this month: %d (faded: 1-2 months ago)" % nmon, fontsize=9, color=th["ink2"],
                 va="center")
        fig.text(0.02, 0.025, "Data: USGS ComCat (public domain). Research log, not a forecast or warning.",
                 fontsize=8.5, color=th["ink2"])
        # progress bar
        fig.patches.append(Rectangle((0.70, 0.022), 0.28, 0.012, transform=fig.transFigure, fc=th["track"],
                                     ec="none"))
        fig.patches.append(Rectangle((0.70, 0.022), 0.28 * (k + 1) / len(months), 0.012,
                                     transform=fig.transFigure, fc=th["ink2"], ec="none"))
        buf = io.BytesIO()
        fig.savefig(buf, format="png")
        plt.close(fig)
        buf.seek(0)
        frames.append(Image.open(buf).convert("RGB"))
    pal = frames[len(frames) // 2].quantize(colors=48, method=Image.Quantize.MEDIANCUT)
    q = [f.quantize(palette=pal, dither=Image.Dither.NONE) for f in frames]
    path = os.path.join(OUT, "activity_map_%s.gif" % mode)
    q[0].save(path, save_all=True, append_images=q[1:], duration=[450] * (len(q) - 1) + [2500], loop=0,
              optimize=True, disposal=1)
    return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=os.path.join(ROOT, ".cache_readme_visuals"))
    a = ap.parse_args()
    os.makedirs(a.cache, exist_ok=True)
    os.makedirs(OUT, exist_ok=True)

    with open(os.path.join(ROOT, "research", "sudden_axis", "stand.csv"), newline="", encoding="utf-8") as f:
        stand = {r["arena"]: float(r["auc"]) for r in csv.DictReader(f)}
    assert abs(stand["Day-level model DMBHFI (honest axis)"] - HONEST) < 1e-9, "stand.csv honest axis moved"
    assert abs(stand["Day-level model DMBHFI (main axis)"] - MAIN) < 1e-9, "stand.csv main axis moved"
    assert abs(stand["Starting point N0"] - START) < 1e-9, "stand.csv N0 moved"

    t, la, lo, mg = catalogue(a.cache)
    print("ComCat M>=5 events %d" % len(t), flush=True)
    gid = (np.floor(la).astype(int) + 90) * 360 + (np.floor(lo).astype(int) + 180)
    yr = 1970 + t / 365.25
    u, cnt = np.unique(gid[yr < 1985], return_counts=True)
    cells = u[cnt >= 2]
    big = np.flatnonzero(mg >= 6.0)
    iso = gk_isolated(big, t, la, lo, mg)
    fi = big[iso]
    inar = np.isin(gid[fi], cells)
    w = (yr[fi] >= 1990) & (yr[fi] < 2025)
    print("arena cells %d   first M>=6 1990-2024: %d, in arena %d (share %.3f)"
          % (len(cells), int(w.sum()), int((w & inar).sum()), (w & inar).sum() / max(w.sum(), 1)), flush=True)
    first = (t[fi], la[fi], lo[fi], mg[fi])
    polys = land_polygons(a.cache)
    for mode, th in THEMES.items():
        gauge(th, mode)
        fair_test(th, mode)
        tested_sources(th, mode)
        p = activity_map(th, mode, (t, la, lo, mg, cells), polys, first)
        print(mode, "gif %.2f MB" % (os.path.getsize(p) / 1e6), flush=True)


if __name__ == "__main__":
    main()
