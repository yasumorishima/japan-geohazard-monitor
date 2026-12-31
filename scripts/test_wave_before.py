"""Offline test of wave_before.py with made-up waves: python scripts/test_wave_before.py"""
import os
import sys
import zlib
from datetime import datetime, timedelta

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wave_before as W  # noqa: E402

ST = {"N.AAAH": (36.0, 139.0), "N.BBBH": (36.1, 139.15), "N.CCCH": (35.9, 139.1), "N.DDDH": (36.05, 138.9), "N.EEEH": (37.0, 140.0)}
EV = {"t": "2015-06-01T12:34:56.700", "lat": 36.02, "lon": 139.05, "dep": 8.0, "mag": 4.2, "days": [20, 40, 60],
      "tpl": [{"t": "2014-01-0%dT03:04:0%d.250" % (k, k), "lat": 36.02, "lon": 139.05, "dep": 8.0, "mag": 2.0} for k in (1, 2, 3)]}
HIDDEN = [datetime(2015, 6, 1, 10, 20, 30), datetime(2015, 6, 1, 12, 1, 5)]
rng = np.random.default_rng(1)
SHAPE = {(s, c): rng.normal(size=400) * np.exp(-np.arange(400) / 90) for s in ST for c in "UNE"}


YOUNG = set()  # stations without data


def fake_fetch(cl, codes, start, minutes):
    W.state["req"] += 1
    n, out = minutes * 60 * W.FS, {}
    quakes = [(datetime.fromisoformat(t["t"]), 2.0) for t in EV["tpl"]] + [(h, 1.2) for h in HIDDEN]
    for s in set(codes) - YOUNG:
        d = np.linalg.norm(W.xyz(EV["lat"], EV["lon"], EV["dep"]) - W.xyz(*ST[s]))
        for c in "UNE":
            x = np.random.default_rng(zlib.crc32(repr((s, c, start)).encode())).normal(size=n)
            for t, m in quakes:
                k = int(((t - start).total_seconds() + d / (W.VP if c == "U" else W.VS)) * W.FS)
                if 0 <= k < n - 400:
                    x[k: k + 400] += 20 * 10 ** (m - 2.0) * SHAPE[s, c]
            out.setdefault(s, {})[c] = x.astype("f4")
    return out


calls = []
W.fetch_once = lambda *a: calls.append(a) or (None if len(calls) < 3 else {"x": 1})
assert W.fetch(None, [], None, 3, waits=(0, 0)) == {"x": 1} and len(calls) == 3
calls.clear()
W.fetch_once = lambda *a: calls.append(a)
assert W.fetch(None, [], None, 3, waits=(0, 0)) is None and len(calls) == 3
W.fetch = fake_fetch
r = W.one_event(None, 0, EV, ST)
assert W.state["req"] == 15, W.state
assert "N.EEEH" not in r["stations"] and min(r["tpl_channels"]) >= 5
end = datetime(2015, 6, 1, 12, 33)
want = [(h - (end - timedelta(minutes=180))).total_seconds() for h in HIDDEN]
got = r["win"][0]["t"][0]["fw"]
assert all(abs(g - w) < .1 for g, w in zip(sorted(g[0] for g in got[:2]), sorted(want))), (got[:3], want)  # the two strongest, in either order
assert got[1][2] > 12 and all(w["t"][0]["fw"][0][2] < 9 if w["t"][0]["fw"] else True for w in r["win"][1:]), "hidden earthquakes only on the event day"
assert all((w["t"][0]["rv"] or [[0, 0, 0]])[0][2] < 9 for w in r["win"])
p = np.array(r["win"][1]["t"][0]["plant"])
assert p[p[:, 0] == 1.0, 1].min() > 9 > p[p[:, 0] == 0.0, 1].min() - 20
print("found", got[:3], "expected", want, "| planted", {m: p[p[:, 0] == m, 1].tolist() for m in (0., .5, 1.)})
YOUNG.add("N.AAAH")
q = W.one_event(None, 0, EV, ST)
assert "N.AAAH" not in q["stations"] and "N.EEEH" in q["stations"] and len(q["win"]) == 4, q["stations"]
print("OK")
