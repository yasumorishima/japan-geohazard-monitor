"""Sea-floor tilt from the resting value of the S-net accelerometers (Takagi et al. 2019, SRL): one 5-minute request a day for the whole net.
Per station and axis only the median and the spread of the five minutes are kept, encrypted for the owner (NIED: no redistribution; the repository is public).
usage: tilt_snet.py DATES.txt OUTDIR PUBLIC.pem   (HINET_USER / HINET_PASS in the environment; TILT_MAX_REQUESTS, default 30)"""
import glob, gzip, json, os, subprocess, sys, tempfile, time
from datetime import datetime, timedelta
import numpy as np

NET, HOUR, MIN = "0120A", 3, 5            # 03:00 JST, five minutes


def reduce(files, read):
    out = {}
    for f in sorted(files):
        try: x = read(f)[0].data.astype("f8")
        except Exception as e: print("unreadable", os.path.basename(f), os.path.getsize(f) if os.path.exists(f) else "", type(e).__name__, flush=True); continue
        p = os.path.basename(f).rsplit(".", 2); x = x[np.isfinite(x)]
        if len(x) > 1000: h = np.array_split(x, 10); m = [float(np.mean(v)) for v in h]; out.setdefault(p[0], {})[p[1]] = [float(np.median(m)), float(np.std(m)), float(np.median(abs(x - np.median(x))))]
    return out


def seal(obj, path, pem):                 # random key for the data, the key sealed with the public key
    with tempfile.TemporaryDirectory() as w:
        k = os.path.join(w, "k"); open(k, "w").write(os.urandom(32).hex()); d = os.path.join(w, "d"); open(d, "wb").write(gzip.compress(json.dumps(obj).encode()))
        subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-salt", "-in", d, "-out", path + ".enc", "-pass", "file:" + k], check=True)
        subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", pem, "-pkeyopt", "rsa_padding_mode:oaep", "-in", k, "-out", path + ".key"], check=True)


def unseal(path, prv):
    with tempfile.TemporaryDirectory() as w:
        k = os.path.join(w, "k"); subprocess.run(["openssl", "pkeyutl", "-decrypt", "-inkey", prv, "-pkeyopt", "rsa_padding_mode:oaep", "-in", path + ".key", "-out", k], check=True)
        b = subprocess.run(["openssl", "enc", "-d", "-aes-256-cbc", "-pbkdf2", "-in", path + ".enc", "-pass", "file:" + k], check=True, capture_output=True).stdout
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def allowed(led, today, per_run, per_day, total):
    """requests this run may still make: the ledger holds one line 'day-of-request date result' per request"""
    return max(0, min(per_run, per_day - sum(x[0] == today for x in led), total - len(led)))


def todo(dates, have, led):               # a day without data is asked twice at most
    n = {}
    for x in led: n[x[1]] = n.get(x[1], 0) + 1
    return [d for d in dates if d not in have and n.get(d, 0) < 2]


def main(dates, outdir, pem):
    from HinetPy import Client, win32
    from obspy import read
    from wave_before import Stop, wait_free          # the account is shared with the daily fetches: wait until they are done
    env = lambda k, v: int(os.environ.get(k, v)); os.makedirs(outdir, exist_ok=True); lp = os.path.join(outdir, "requests.txt")
    led = [x.split() for x in open(lp)] if os.path.exists(lp) else []; today = str((datetime.utcnow() + timedelta(hours=9)).date())
    have = {f[:-4] for f in os.listdir(outdir) if f.endswith(".enc")}; left = allowed(led, today, env("TILT_MAX_REQUESTS", 30), env("TILT_PER_DAY", 100), env("TILT_TOTAL", 3409)); D = todo(open(dates).read().split(), have, led)[:left]
    print("days held", len(have), "requests so far", len(led), "now", len(D), flush=True)
    if not D: return
    cl = Client(os.environ["HINET_USER"], os.environ["HINET_PASS"]); bad = 0
    for d in D:
        if bad >= 6: print("6 in a row without data: stop"); break
        try: wait_free()
        except Stop as e: print(e); break
        with tempfile.TemporaryDirectory(prefix="tilt_") as w:
            t = datetime.strptime(d, "%Y-%m-%d").replace(hour=HOUR); o = {}
            try:
                r = cl.get_continuous_waveform(NET, t, MIN, outdir=w)
                if isinstance(r, tuple) and len(r) == 2 and r[0] and r[1]: win32.extract_sac(r[0], r[1], outdir=w); o = reduce(glob.glob(os.path.join(w, "*.SAC")), read)
            except Exception as e: print(d, type(e).__name__, str(e)[:100], flush=True)
            open(lp, "a").write("%s %s %d\n" % (today, d, len(o))); time.sleep(5); bad = 0 if o else bad + 1
            if o: seal(o, os.path.join(outdir, d), pem)
            print(d, "stations", len(o), flush=True)


if __name__ == "__main__": main(*sys.argv[1:])
