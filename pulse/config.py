"""Kural dosyaları: config/rules/<rule_version>.json."""
import json
import os

from . import ROOT

RULES_DIR = os.path.join(ROOT, "config", "rules")


def load_rules(version: str = "v1", **overrides) -> dict:
    """Kural dosyasını okur. overrides ile uc1 alanları ezilebilir, örn. lateness_ms=1000
    (geç-veri deneyi için). Ezilen değerler experiment_runs'a ayrıca yazılmalı."""
    with open(os.path.join(RULES_DIR, f"{version}.json")) as f:
        rules = json.load(f)
    for k, v in overrides.items():
        rules["uc1"][k] = v
    return rules
