"""Command line interface for the migration validator.

Usage::

    python -m ingress_migration.cli examples/scenario.json
    python -m ingress_migration.cli examples/scenario.json --json
    python -m ingress_migration.cli examples/scenario.json --fail-on-critical

The tool is fully offline: it reads a declarative JSON scenario and never
contacts Kubernetes.
"""
from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from .loader import load_scenario
from .reconciler import analyze
from .report import render_text, report_to_json


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingress_migration.cli",
        description="Offline IngressClass migration state machine and "
                    "reconciler (no Kubernetes connection).")
    parser.add_argument("scenario", help="path to the scenario JSON file")
    parser.add_argument("--json", action="store_true",
                        help="emit the full report as JSON")
    parser.add_argument("--fail-on-critical", action="store_true",
                        help="exit with code 3 if the final slice has "
                             "critical conflicts or blocking Ingresses")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        scenario = load_scenario(args.scenario)
        report = analyze(scenario)
    except Exception as exc:  # validation / IO errors -> clear failure
        print("error: %s" % exc, file=sys.stderr)
        return 2

    if args.json:
        print(report_to_json(report))
    else:
        print(render_text(report))

    if args.fail_on_critical:
        final = report.final_slice()
        critical_conflicts = [c for c in final.conflicts
                              if c.severity == "critical"]
        blocking = [b for b in final.blocked if b.blocking]
        if critical_conflicts or blocking:
            return 3
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
