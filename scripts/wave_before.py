"""Hidden small earthquakes in the 3 hours before silent first earthquakes (research/wave_before).

For every earthquake of plan.json: Hi-net waves of the last 3 hours before it and of the same
hours on 3 usual days are searched with the waves of 3 older small earthquakes of the same place
(matched filter).  Only peak times and heights of the correlation leave the runner.  NIED forbids
redistributing waveforms, so no waveform file is ever stored, uploaded or committed.

The NIED account holds one station selection for everybody who uses it.  The regular backfill
needs it for a few minutes, so every request first waits until no backfill run is fetching Hi-net
or S-net, and the old selection is put back at the end.
"""
import glob
import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta

import numpy as np
from scipy import signal
from scipy.fft import irfft, rfft

NET, FS, BAND = "0101", 50, (2.0, 16.0)
VERSION = 2  # of the rules an event was fetched with; older files are fetched again
VP, VS = 6.0, 3.46
OUT = os.environ.get("WAVE_OUT", "out")
MAX_REQ = int(os.environ.get("WAVE_MAX_REQUESTS", "100"))
BUDGET = float(os.environ.get("WAVE_BUDGET_SEC", "14400"))
REPO = os.environ.get("GITHUB_REPOSITORY", "")
T0 = time.time()
state = {"req": 0, "fail": 0}


class Stop(Exception):
    """The run has to end here; what is finished is kept."""


class NoAnswer(Exception):
    """the service did not answer: unlike an answer without data, nothing is known about the waves"""


def xyz(la, lo, dep=0.0):
    a, o, r = np.radians(la), np.radians(lo), 6371.0 - dep
    return r * np.array([np.cos(a) * np.cos(o), np.cos(a) * np.sin(o), np.sin(a)])


def gh(path):
    r = subprocess.run(["gh", "api", f"repos/{REPO}/{path}"], capture_output=True, text=True, timeout=60)
    if r.returncode:
        raise Stop("cannot read the state of the backfill: " + r.stderr[:200])
    return json.loads(r.stdout)


def backfill_busy():
    for run in gh("actions/workflows/backfill.yml/runs?status=in_progress&per_page=10")["workflow_runs"]:
        jobs = gh(f"actions/runs/{run['id']}/jobs?per_page=60")["jobs"]
        named = [j for j in jobs if j["name"] in ("fetch-hinet", "fetch-snet")]
        if not named or any(j["status"] != "completed" for j in named):
            return True
    return False


def wait_free():
    while REPO and backfill_busy():
        if time.time() - T0 > BUDGET:
            raise Stop("time is up while the backfill holds the account")
        print("backfill is using the account, waiting", flush=True)
        time.sleep(120)


def fetch(cl, codes, start, minutes, waits=(30, 120)):
    """fetch_once, asked again after each wait when the service gives no data"""
    for w in (*waits, None):
        try:
            out = fetch_once(cl, codes, start, minutes)
        except NoAnswer:
            if w is None:
                raise
            out = None
        if out is not None or w is None:
            return out
        time.sleep(w)


def fetch_once(cl, codes, start, minutes):
    """{station: {component: samples at FS}} of one request, in memory only"""
    from HinetPy import win32
    from obspy import read
    if state["req"] >= MAX_REQ:
        raise Stop("request budget of this run is used")
    if time.time() - T0 > BUDGET:
        raise Stop("time budget is used")
    wait_free()
    with tempfile.TemporaryDirectory(prefix="wave_") as work:
        try:
            cl.select_stations(NET, codes)
            state["req"] += 1
            data = cl.get_continuous_waveform(NET, start, minutes, outdir=work)
        except (OSError, TimeoutError) as e:  # requests' errors are OSErrors; a slow server counts as no data
            print("no answer:", repr(e)[:120], flush=True)
            state["fail"] += 1
            if state["fail"] >= 9:
                raise Stop("9 requests in a row without an answer")
            raise NoAnswer
        time.sleep(2)
        if not (isinstance(data, tuple) and len(data) == 2 and data[0] and data[1]):
            state["fail"] += 1
            if state["fail"] >= 9:
                raise Stop("9 requests in a row without data (daily limit or the service is down)")
            return None
        state["fail"] = 0
        win32.extract_sac(data[0], data[1], outdir=work)
        out, n = {}, minutes * 60 * FS
        for f in glob.glob(os.path.join(work, "*.SAC")):
            sta, comp = os.path.basename(f).rsplit(".", 2)[0], os.path.basename(f).rsplit(".", 2)[1]
            if sta not in codes or comp not in ("U", "N", "E"):
                continue
            tr = read(f)[0]
            x = np.nan_to_num(tr.data.astype("f8"))
            fs = int(round(tr.stats.sampling_rate))
            if fs < FS or fs % FS:
                continue
            x = signal.sosfiltfilt(signal.butter(4, BAND, "bandpass", fs=fs, output="sos"), x - x.mean())[:: fs // FS]
            y = np.zeros(n, "f4")
            y[: min(n, len(x))] = x[:n]
            out.setdefault(sta, {})[comp] = y
        return out


def cut_template(waves, ev, t_rel, stations):
    """channels [(station, component, samples, offset from the origin time)] with signal at least 3 times the noise"""
    ch = []
    for sta, comps in waves.items():
        d = np.linalg.norm(xyz(ev["lat"], ev["lon"], ev["dep"]) - xyz(*stations[sta]))
        for comp, x in comps.items():
            a, b = (d / VP - 1, d / VP + 3) if comp == "U" else (d / VS - 1, d / VS + 5)
            i, j = int((t_rel + a) * FS), int((t_rel + b) * FS)
            noise = x[max(0, int((t_rel - 12) * FS)): int((t_rel - 1) * FS)]
            if i < 0 or j > len(x) or len(noise) < 5 * FS or noise.std() == 0:
                continue
            w = x[i:j]
            if w.std() >= 3 * noise.std():
                ch.append((sta, comp, (w - w.mean()).astype("f8"), i - int(t_rel * FS)))
    return ch


def network_cc(day, ch, reverse=False):
    """mean correlation over the channels at every possible origin sample, and the number of channels used"""
    n = max(len(x) for c in day.values() for x in c.values())
    tot, used = np.zeros(n), 0
    for sta, comp, w, off in ch:
        x = day.get(sta, {}).get(comp)
        if x is None or not np.any(x):
            continue
        w = w[::-1] if reverse else w
        m = len(w)
        w = w / np.sqrt((w ** 2).sum())
        nf = n + m
        num = irfft(rfft(x, nf) * np.conj(rfft(w, nf)), nf)[: n - m + 1]
        c1, c2 = np.cumsum(np.r_[0.0, x]), np.cumsum(np.r_[0.0, x.astype("f8") ** 2])
        var = np.maximum((c2[m:] - c2[:-m]) - (c1[m:] - c1[:-m]) ** 2 / m, 0)
        ok = var > 1e-6 * var.max()
        cc = np.where(ok, num / np.sqrt(np.where(ok, var, 1)), 0)
        k = np.arange(len(cc)) - off                                  # origin sample of every start sample
        q = (k >= 0) & (k < n)
        tot[k[q]] += cc[q]
        used += 1
    return tot / max(used, 1), used


def peaks(cc, floor=6.0, top=40):
    mad = np.median(np.abs(cc - np.median(cc)))
    if mad == 0:
        return 0.0, []
    p, _ = signal.find_peaks(cc, height=floor * mad, distance=3 * FS)
    p = p[np.argsort(-cc[p])][:top]
    return float(mad), [[round(float(i / FS), 2), round(float(cc[i]), 3), round(float(cc[i] / mad), 1)] for i in p]


def planted(day, ch, ev, rng, mags=(0.0, 0.5, 1.0)):
    """the template scaled down to small magnitudes and added at random times: height found there (in MAD)"""
    n, res = max(len(x) for c in day.values() for x in c.values()), []
    at = np.sort(rng.integers(60 * FS, n - 60 * FS, len(mags) * 4))
    mg = np.tile(mags, 4)
    copy = {s: {c: x.astype("f8").copy() for c, x in v.items()} for s, v in day.items()}
    for sta, comp, w, off in ch:
        x = copy.get(sta, {}).get(comp)
        if x is None:
            continue
        for k, m in zip(at, mg):
            if 0 <= k + off and k + off + len(w) <= n:
                x[k + off: k + off + len(w)] += w * 10 ** (m - ev["mag"])
    cc, _ = network_cc(copy, ch)
    mad = np.median(np.abs(cc - np.median(cc)))
    for k, m in zip(at, mg):
        res.append([float(m), round(float(cc[max(0, k - 10): k + 11].max() / max(mad, 1e-9)), 1)])
    return res


def one_event(cl, i, ev, stations_all):
    here = xyz(ev["lat"], ev["lon"])
    near8 = sorted(stations_all, key=lambda s: np.linalg.norm(xyz(*stations_all[s]) - here))[:8]
    waves = []
    for t in ev["tpl"]:
        o = datetime.fromisoformat(t["t"])
        s = o.replace(second=0, microsecond=0) - timedelta(minutes=1)
        waves.append((t, (o - s).total_seconds(), fetch(cl, near8, s, 3) or {}))
    # many stations are younger than the earthquake: the 4 nearest that hold data in the most templates
    near = sorted(near8, key=lambda s: -sum(s in w for _, _, w in waves))[:4]
    st, tpl = {s: stations_all[s] for s in near}, []
    for t, rel, w in waves:
        ch = cut_template({s: c for s, c in w.items() if s in near}, t, rel, st)
        tpl.append(ch if len({c[0] for c in ch}) >= 3 and len(ch) >= 5 else [])
    rec = {"v": VERSION, "i": i, "stations": near, "tpl_channels": [len(c) for c in tpl], "win": []}
    if not any(tpl):
        return rec
    m0 = datetime.fromisoformat(ev["t"]).replace(second=0, microsecond=0)
    rng = np.random.default_rng(1412 + i)
    for back in [0] + ev["days"]:
        end, parts = m0 - timedelta(days=back, minutes=1), []
        for h in range(3):
            parts.append(fetch(cl, near, end - timedelta(minutes=180 - 60 * h), 60))
        n = 3600 * FS
        day = {s: {c: np.concatenate([(p or {}).get(s, {}).get(c, np.zeros(n, "f4")) for p in parts]) for c in "UNE"} for s in near}
        w = {"back": back, "hours": sum(p is not None for p in parts), "stations": [s for s in near if any(np.any(day[s][c]) for c in "UNE")], "t": []}
        if w["stations"]:
            for ev_t, ch in zip(ev["tpl"], tpl):
                if not ch:
                    w["t"].append(None)
                    continue
                cc, used = network_cc(day, ch)
                mad, fw = peaks(cc)
                rcc, _ = network_cc(day, ch, reverse=True)
                rmad, rv = peaks(rcc)
                w["t"].append({"used": used, "mad": round(mad, 5), "fw": fw, "rmad": round(rmad, 5), "rv": rv, "plant": planted(day, ch, ev_t, rng)})
        rec["win"].append(w)
    return rec


def main():
    from HinetPy import Client
    plan = json.load(open("research/wave_before/plan.json"))
    os.makedirs(OUT, exist_ok=True)
    for f in glob.glob(f"{OUT}/*.json"):
        if json.load(open(f)).get("v") != VERSION:
            os.remove(f)
    todo = [i for i in range(len(plan)) if not os.path.exists(f"{OUT}/{i:03d}.json")]
    k = int(os.environ.get("GITHUB_RUN_NUMBER", "0")) * 7 % max(len(todo), 1)
    todo = todo[k:] + todo[:k]  # an event whose waves are missing cannot hold up every run
    print("events", len(plan), "left", len(todo), flush=True)
    if not todo:
        return
    cl = Client(os.environ["HINET_USER"], os.environ["HINET_PASS"], retries=3)
    wait_free()
    stations = {str(s.name): (float(s.latitude), float(s.longitude)) for s in cl.get_station_list(NET)}
    before = [str(s.name) for s in cl.get_selected_stations(NET)]
    done = 0
    try:
        for i in todo:
            if state["req"] + 15 > MAX_REQ:
                print("not enough requests left for another event", flush=True)
                break
            try:
                rec = one_event(cl, i, plan[i], stations)
            except NoAnswer:  # not written, so a later run asks for it again
                print("event", i, "skipped, the service did not answer", flush=True)
                continue
            with open(f"{OUT}/{i:03d}.json", "w") as f:
                json.dump(rec, f, separators=(",", ":"))
            done += 1
            print("event", i, "templates", rec["tpl_channels"], "windows", len(rec["win"]), "requests", state["req"], flush=True)
    except Stop as e:
        print("stopped:", e, flush=True)
    finally:
        if 0 < len(before) < len(stations):
            try:
                wait_free()
                cl.select_stations(NET, before)
                print("station selection put back:", len(before), flush=True)
            except Exception as e:  # the backfill selects its own stations at its start
                print("could not put the selection back:", repr(e)[:120], flush=True)
    print("finished", done, "events,", state["req"], "requests", flush=True)
    if not done:
        sys.exit(1)


if __name__ == "__main__":
    main()
