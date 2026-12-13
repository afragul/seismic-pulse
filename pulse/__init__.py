"""Seismic Pulse — motordan bağımsız çekirdek.

Buradaki modüller Spark'a hiç dokunmaz: saf Python, deterministik, küçük state.
Spark job'ları (jobs/) bu fonksiyonları keyed state içinde çağırır. Böylece
canlı (live) çalışma, sınırlı (bounded) çalışma ve UC4 eğitim koşusu aynı kodu
kullanır (Kappa kuralı).
"""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
COURSE = ROOT  # kurs paketi kök dizinde; dosyaları değiştirilmez (SHA256SUMS)
DATA = os.path.join(COURSE, "data")
_HELPERS = os.path.join(COURSE, "seismohelpers", "python")
if _HELPERS not in sys.path:
    sys.path.insert(0, _HELPERS)
