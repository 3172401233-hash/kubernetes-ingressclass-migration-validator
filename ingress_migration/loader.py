"""Load a scenario from a JSON file or string (stdlib only)."""
from __future__ import annotations

import json
from typing import Any, Dict

from .models import Scenario, scenario_from_dict


def load_scenario(path: str) -> Scenario:
    """Load and validate a scenario from a JSON file path."""
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        from .models import ScenarioError
        raise ScenarioError("scenario file must contain a JSON object")
    return scenario_from_dict(data)


def scenario_from_json(text: str) -> Scenario:
    data = json.loads(text)
    return scenario_from_dict(data)


def load_dict(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)
