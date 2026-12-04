"""Offline IngressClass migration state machine and reconciler.

Public API::

    from ingress_migration import (
        Scenario, scenario_from_dict, load_scenario,
        build_timeline, analyze, render_text, report_to_json,
    )

The package models an IngressClass -> controller migration driven by release
batches and an event stream.  It computes, for every time slice, the
effective controller and routes, cross-controller route conflicts, blocked
Ingresses (missing certificates, unresolved classes/controllers), and the
recommended rollback order.  It never connects to Kubernetes.
"""
from __future__ import annotations

from .models import (
    Scenario, ScenarioError, IngressClass, Controller, Ingress, TLSSecret,
    Batch, Event, Route, Conflict, BlockedIngress, RollbackPlan,
    MigrationReport, SliceReport,
    scenario_from_dict,
)
from .loader import load_scenario, scenario_from_json
from .state_machine import (
    MigrationStateMachine, TimelineSlice, WorldSnapshot, build_timeline,
    resolve_effective_class, infer_source_class, infer_target_class,
)
from .reconciler import (
    Reconciler, analyze, reconcile_slice, plan_rollback, build_routes,
)
from .report import render_text, report_to_json, report_to_dict

__version__ = "1.0.0"

__all__ = [
    "Scenario", "ScenarioError", "IngressClass", "Controller", "Ingress",
    "TLSSecret", "Batch", "Event", "Route", "Conflict", "BlockedIngress",
    "RollbackPlan", "MigrationReport", "SliceReport",
    "scenario_from_dict", "load_scenario", "scenario_from_json",
    "MigrationStateMachine", "TimelineSlice", "WorldSnapshot",
    "build_timeline", "resolve_effective_class", "infer_source_class",
    "infer_target_class", "Reconciler", "analyze", "reconcile_slice",
    "plan_rollback", "build_routes", "render_text", "report_to_json",
    "report_to_dict",
    "__version__",
]
