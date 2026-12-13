"""seismohelpers.dsp'nin vektörize (scipy) karşılıkları: aynı katsayılar, aynı state, aynı sonuç.

Kurs helper'ları her örneği saf Python döngüsüyle işler (~birkaç µs/örnek). 14 gün x 40 istasyon
4,8 milyar örnek demek; bu yüzden aynı IIR filtreleri scipy.signal ile (C içinde) çalıştırıyoruz.
State biçimi helper'larla aynıdır (SosState.z, StaLtaState), yani ikisi birbirinin yerine geçebilir.
Eşdeğerlik testleri: tests/test_dsp_fast.py (test vektörleri + rastgele parçalı sinyal + fixture tetikleri).
"""
from __future__ import annotations

import numpy as np
from scipy.signal import lfilter, sosfilt

from . import ROOT  # noqa: F401
from seismohelpers import dsp as ref

BANDPASS_SOS = np.array(ref.BANDPASS_SOS, dtype=float)


def bandpass(x, state: ref.SosState) -> np.ndarray:
    """ref.bandpass ile aynı: DF2T, state.z yerinde güncellenir."""
    zi = np.array(state.z, dtype=float)
    y, zf = sosfilt(BANDPASS_SOS, np.asarray(x, dtype=float), zi=zi)
    state.z = zf.tolist()
    return y


def recursive_stalta(x, state: ref.StaLtaState, fs: float = ref.SAMPLING_RATE) -> np.ndarray:
    """ref.recursive_stalta ile aynı: sta/lta üstel ortalamalar, ilk 30 s (n <= nlta) oran 0."""
    x = np.asarray(x, dtype=float)
    if x.size == 0:
        return x
    csta = 1.0 / (ref.STA_SECONDS * fs)
    clta = 1.0 / (ref.LTA_SECONDS * fs)
    nlta = int(ref.LTA_SECONDS * fs)
    e = x * x
    # y[n] = c*e[n] + (1-c)*y[n-1];  DF2T başlangıç durumu z0 = (1-c)*y[-1]
    sta, _ = lfilter([csta], [1.0, -(1.0 - csta)], e, zi=[(1.0 - csta) * state.sta])
    lta, _ = lfilter([clta], [1.0, -(1.0 - clta)], e, zi=[(1.0 - clta) * state.lta])
    n = state.n + np.arange(1, x.size + 1)
    with np.errstate(divide="ignore", invalid="ignore"):
        r = np.where((n > nlta) & (lta > 0.0), sta / lta, 0.0)
    state.sta, state.lta, state.n = float(sta[-1]), float(lta[-1]), int(n[-1])
    return r


def counts_to_velocity(counts, sensitivity: float) -> np.ndarray:
    return np.asarray(counts, dtype=float) / sensitivity
