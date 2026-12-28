"""Ortak ML platformu (ödev 4.5): tek model biçimi (JSON) ve tek skorlama fonksiyonu.

Model dosyası: models/<model_name>/<model_version>.json
  {"model_name", "model_version", "type": "linear" | "logistic", "feature_version",
   "features": [...], "coefficients": {"intercept": a, "<feature>": b, ...}, ...isteğe bağlı alanlar}
Eğitim (bounded job) aynı biçimi yazar; canlı skorlama ve değerlendirme aynı fonksiyonu kullanır.
"""
from __future__ import annotations

import json
import math
import os
from typing import Dict

from . import ROOT

MODELS_DIR = os.path.join(ROOT, "models")
DEFAULT_ALERT_TIER = "STANDARD"  # config/avro/predictions_avro_v2.avsc içindeki varsayılanla aynı


def load_model(name: str, version: str) -> dict:
    with open(os.path.join(MODELS_DIR, name, f"{version}.json")) as f:
        m = json.load(f)
    assert m["model_name"] == name and m["model_version"] == version, "dosya adı ile içerik uyuşmuyor"
    assert m["type"] in ("linear", "logistic")
    missing = [f for f in m["features"] if f not in m["coefficients"]]
    assert not missing, f"katsayısı olmayan özellik: {missing}"
    return m


def score(model: dict, features: Dict[str, float]) -> float:
    """linear -> değer, logistic -> olasılık. Eksik özellik hata verir (sessizce 0 sayılmaz)."""
    c = model["coefficients"]
    z = c.get("intercept", 0.0) + sum(c[f] * float(features[f]) for f in model["features"])
    if model["type"] == "linear":
        return z
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    e = math.exp(z)
    return e / (1.0 + e)


def alert_tier(model: dict, prediction: float) -> str:
    """Tahminin alarm kademesi. Kademeler modelden gelir: "alert_tiers": [{"tier": "HIGH", "min": 5.0}, ...];
    tahminin ulaştığı en yüksek eşikli kademe seçilir. Alanı olmayan modeller (v0, v1) hep STANDARD verir."""
    reached = [t for t in model.get("alert_tiers", []) if prediction >= t["min"]]
    return max(reached, key=lambda t: t["min"])["tier"] if reached else DEFAULT_ALERT_TIER
