"""Shared builders/fixtures for the unittest suite (not a test module)."""
from __future__ import annotations

import copy
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingress_migration.models import scenario_from_dict  # noqa: E402
from ingress_migration.loader import load_scenario  # noqa: E402


EXAMPLE_PATH = ROOT / "examples" / "scenario.json"


def base_scenario_dict():
    """A minimal healthy dual-controller migration scenario."""
    return {
        "name": "unit-scenario",
        "source_class": "old-class",
        "target_class": "new-class",
        "classes": [
            {"name": "old-class", "controller": "old-ctrl",
             "is_default": True},
            {"name": "new-class", "controller": "new-ctrl",
             "is_default": False},
        ],
        "controllers": [
            {"name": "old-ctrl", "ingress_class": "old-class",
             "ready": True, "active": True, "replicas": 2},
            {"name": "new-ctrl", "ingress_class": "new-class",
             "ready": True, "active": True, "replicas": 2},
        ],
        "ingresses": [],
        "secrets": [],
        "batches": [],
        "events": [],
    }


def ingress(ref, host, class_name=None, backend="svc:80", tls=None,
            namespace=None, name=None):
    ns, nm = ref.split("/", 1)
    return {
        "namespace": namespace or ns,
        "name": name or nm,
        "ingress_class": class_name,
        "rules": [{"host": host, "paths": [
            {"path": "/", "path_type": "Prefix", "backend": backend}]}],
        "tls": tls or [],
    }


def tls_block(host, secret):
    return {"hosts": [host], "secret_name": secret}


def secret(ref, domains, valid=True):
    ns, nm = ref.split("/", 1)
    return {"namespace": ns, "name": nm, "domains": domains, "valid": valid}


def event(time, type_, **payload):
    data = {"time": time, "type": type_}
    data.update(payload)
    return data


def build(scenario_dict):
    return scenario_from_dict(copy.deepcopy(scenario_dict))


def load_example():
    return load_scenario(str(EXAMPLE_PATH))
