"""Hızlı (scipy) DSP, kurs helper'larıyla aynı sonucu vermeli."""
import json
import os
import random
import sys

import numpy as np

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from pulse import dsp_fast as fast  # noqa: E402
import seismohelpers as sh  # noqa: E402


def _signal(n, seed=0):
    g = random.Random(seed)
    return [int(g.gauss(0, 300) + (40000 * np.sin(i / 7.0) if 9000 < i < 9400 else 0)) for i in range(n)]


def test_chunked_equals_reference():
    """Parça parça beslenen hızlı zincir = parça parça beslenen referans zincir (state taşınarak)."""
    x = _signal(12_000)
    bp_r, sl_r = sh.bandpass_init(), sh.stalta_init()
    bp_f, sl_f = sh.bandpass_init(), sh.stalta_init()
    i, g = 0, random.Random(1)
    while i < len(x):
        k = g.choice([1, 7, 199, 200, 345])
        part = x[i:i + k]
        r_ref = sh.recursive_stalta(sh.bandpass(sh.counts_to_velocity(part, 6.2e8), bp_r), sl_r)
        r_fast = fast.recursive_stalta(fast.bandpass(fast.counts_to_velocity(part, 6.2e8), bp_f), sl_f)
        np.testing.assert_allclose(r_fast, r_ref, rtol=1e-9, atol=1e-12)
        i += k
    np.testing.assert_allclose(bp_f.z, bp_r.z, rtol=1e-9, atol=1e-25)
    assert sl_f.n == sl_r.n
    np.testing.assert_allclose([sl_f.sta, sl_f.lta], [sl_r.sta, sl_r.lta], rtol=1e-9)


def _pieces(x, sizes):
    i = 0
    for k in sizes:
        yield x[i:i + k]
        i += k


def test_course_vectors():
    """test_vectors/bandpass.json ve stalta.json: girdi verilen parçalarla beslenir, tolerans 1e-9 (göreli)."""
    tv = os.path.join(ROOT, "test_vectors")
    bp = json.load(open(os.path.join(tv, "bandpass.json")))
    st = sh.bandpass_init()
    y = np.concatenate([fast.bandpass(p, st) for p in _pieces(bp["input"], bp["pieces"])])
    np.testing.assert_allclose(y, bp["expected"], rtol=bp["tolerance_rel"], atol=1e-300)

    v = json.load(open(os.path.join(tv, "stalta.json")))
    st = sh.stalta_init()
    r = np.concatenate([fast.recursive_stalta(p, st) for p in _pieces(v["input"], v["pieces"])])
    np.testing.assert_allclose(r, v["expected_ratios"], rtol=v["tolerance_rel"], atol=1e-12)
