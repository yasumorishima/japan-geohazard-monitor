"""Sea-floor tilt from the resting value of the S-net accelerometers (Takagi et al. 2019, SRL): one 5-minute request a day for the whole net.
Per station and axis only the median and the spread of the five minutes are kept, encrypted for the owner (NIED: no redistribution; the repository is public).
usage: tilt_snet.py DATES.txt OUTDIR PUBLIC.pem   (HINET_USER / HINET_PASS in the environment; TILT_MAX_REQUESTS, default 30)"""
import glob, json, os, subprocess, sys, tempfile, time
from datetime import datetime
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
        k = os.path.join(w, "k"); open(k, "w").write(os.urandom(32).hex()); d = os.path.join(w, "d"); open(d, "w").write(json.dumps(obj))
        subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-salt", "-in", d, "-out", path + ".enc", "-pass", "file:" + k], check=True)
        subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", pem, "-pkeyopt", "rsa_padding_mode:oaep", "-in", k, "-out", path + ".key"], check=True)


def unseal(path, prv):
    with tempfile.TemporaryDirectory() as w:
        k = os.path.join(w, "k"); subprocess.run(["openssl", "pkeyutl", "-decrypt", "-inkey", prv, "-pkeyopt", "rsa_padding_mode:oaep", "-in", path + ".key", "-out", k], check=True)
        return json.loads(subprocess.run(["openssl", "enc", "-d", "-aes-256-cbc", "-pbkdf2", "-in", path + ".enc", "-pass", "file:" + k], check=True, capture_output=True).stdout)


def main(dates, outdir, pem):
    from HinetPy import Client, win32
    from obspy import read
    from wave_before import Stop, wait_free          # the account is shared with the daily fetches: wait until they are done
    os.makedirs(outdir, exist_ok=True); cl = Client(os.environ["HINET_USER"], os.environ["HINET_PASS"]); n = bad = 0
    for d in open(dates).read().split():
        p = os.path.join(outdir, d)
        if os.path.exists(p + ".enc"): continue
        if n >= int(os.environ.get("TILT_MAX_REQUESTS", "30")) or bad >= 3: break
        try: wait_free()
        except Stop as e: print(e); break
        n += 1
        with tempfile.TemporaryDirectory(prefix="tilt_") as w:
            t = datetime.strptime(d, "%Y-%m-%d").replace(hour=HOUR); r = cl.get_continuous_waveform(NET, t, MIN, outdir=w); time.sleep(5)
            if not (isinstance(r, tuple) and len(r) == 2 and r[0] and r[1]): bad += 1; print(d, "no data", flush=True); continue
            bad = 0; win32.extract_sac(r[0], r[1], outdir=w); o = reduce(glob.glob(os.path.join(w, "*.SAC")), read); seal(o, p, pem); print(d, "stations", len(o), flush=True)


if __name__ == "__main__": main(*sys.argv[1:])
