import os, subprocess, tempfile
import numpy as np
import tilt_snet as t
class S: pass
def fake(tilt): 
    rng = np.random.default_rng(1); g = 9.8e9
    def read(f): s = S(); a = os.path.basename(f).split(".")[2]; s.data = (g * {"X": np.sin(.3 + tilt), "Y": np.cos(.3 + tilt), "Z": 0}[a] + rng.normal(0, 2e5, 30000)).astype("f4"); return [s]
    return read
F = ["/x/N.S1N01.%s.SAC" % a for a in "XYZ"]; a, b = (t.reduce(F, fake(v)) for v in (0, 5e-6)); ang = lambda o: np.arctan2(o["N.S1N01"]["X"][0], o["N.S1N01"]["Y"][0]); print("5 microradian read as %.2f" % ((ang(b) - ang(a)) * 1e6)); assert abs(ang(b) - ang(a) - 5e-6) < 1e-6
with tempfile.TemporaryDirectory() as w:
    subprocess.run(["openssl", "genrsa", "-out", w + "/p", "3072"], check=True, capture_output=True); subprocess.run(["openssl", "rsa", "-in", w + "/p", "-pubout", "-out", w + "/q"], check=True, capture_output=True); t.seal(a, w + "/2020-01-01", w + "/q"); assert t.unseal(w + "/2020-01-01", w + "/p") == a; assert b"N.S1N01" not in open(w + "/2020-01-01.enc", "rb").read()
def broken(f):
    if f.endswith("Y.SAC"): raise TypeError("Unknown format")
    return fake(0)(f)
assert set(t.reduce(F, broken)["N.S1N01"]) == {"X", "Z"}
L = [["2027-01-03", "2016-09-01", "0"]] * 2 + [["2027-01-03", "2016-09-02", "0"]]
assert t.allowed(L, "2027-01-03", 50, 100, 3409) == 50 and t.allowed(L, "2027-01-03", 50, 40, 3409) == 37 and t.allowed(L, "2027-01-04", 50, 100, 5) == 2 and t.allowed(L * 2000, "x", 50, 100, 3409) == 0
assert t.todo(["2016-09-01", "2016-09-02", "2016-09-03", "2016-09-04"], {"2016-09-04"}, L) == ["2016-09-02", "2016-09-03"]
print("PASS")
