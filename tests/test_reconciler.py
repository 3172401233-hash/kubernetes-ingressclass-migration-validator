"""Reconciler tests: dual controllers, default-class switch, cert errors."""
from __future__ import annotations

import unittest

from tests.factories import (
    base_scenario_dict, ingress, tls_block, secret, event, build,
)
from ingress_migration.reconciler import analyze
from ingress_migration.state_machine import build_timeline, resolve_effective_class
from ingress_migration.models import (
    TLS_OK, TLS_SECRET_MISSING, TLS_CERT_INVALID, TLS_HOST_MISMATCH,
    R_TLS_SECRET_MISSING, R_TLS_HOST_MISMATCH, R_TLS_CERT_INVALID,
    R_CONTROLLER_NOT_READY, R_ROUTE_CONFLICT,
)


def route_for(slice_report, ingress_ref, host=None):
    for route in slice_report.routes:
        if route.ingress_ref == ingress_ref and (
                host is None or route.host == host):
            return route
    raise AssertionError("route not found for %s" % ingress_ref)


def blocked_for(slice_report, ref):
    for item in slice_report.blocked:
        if item.ref == ref:
            return item
    return None


class TestDualControllers(unittest.TestCase):
    def test_same_domain_split_across_two_controllers_is_conflict(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/migrated", "dup.example.com",
                    class_name="old-class", backend="new-svc:80"),
            ingress("app/legacy", "dup.example.com",
                    class_name="old-class", backend="old-svc:80"),
        ]
        data["batches"] = [{
            "id": "b1", "order": 1, "ingresses": ["app/migrated"],
            "target_class": "new-class", "source_class": "old-class",
        }]
        data["events"] = [
            event("t1", "ingress_updated", ingress="app/migrated",
                  ingress_class="new-class"),
        ]
        report = analyze(build(data))

        baseline = report.slices[0]
        self.assertEqual(baseline.conflicts, [])
        self.assertEqual(
            route_for(baseline, "app/migrated").controller, "old-ctrl")
        self.assertEqual(
            route_for(baseline, "app/legacy").controller, "old-ctrl")

        final = report.final_slice()
        self.assertEqual(len(final.conflicts), 1)
        conflict = final.conflicts[0]
        self.assertEqual(conflict.host, "dup.example.com")
        self.assertEqual(conflict.kind, "cross_controller")
        self.assertEqual(conflict.controllers, ["new-ctrl", "old-ctrl"])
        self.assertEqual(conflict.ingresses,
                         ["app/legacy", "app/migrated"])
        self.assertTrue(conflict.backend_divergence)
        self.assertEqual(conflict.severity, "critical")
        self.assertEqual(len(conflict.path_conflicts), 1)
        pc = conflict.path_conflicts[0]
        self.assertEqual(pc.path, "/")
        self.assertEqual(pc.controllers, ["new-ctrl", "old-ctrl"])
        self.assertEqual(set(pc.backends), {"new-svc:80", "old-svc:80"})

        moved = route_for(final, "app/migrated")
        stay = route_for(final, "app/legacy")
        self.assertEqual(moved.effective_class, "new-class")
        self.assertEqual(moved.controller, "new-ctrl")
        self.assertTrue(moved.serving)
        self.assertEqual(stay.effective_class, "old-class")
        self.assertEqual(stay.controller, "old-ctrl")
        self.assertTrue(stay.serving)

        for ref in ("app/migrated", "app/legacy"):
            blocked = blocked_for(final, ref)
            self.assertIsNotNone(blocked, "%s should be blocked" % ref)
            codes = {r.code for r in blocked.reasons}
            self.assertIn(R_ROUTE_CONFLICT, codes)

    def test_distinct_hosts_on_two_controllers_do_not_conflict(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/a", "a.example.com", class_name="new-class"),
            ingress("app/b", "b.example.com", class_name="old-class"),
        ]
        report = analyze(build(data))
        final = report.final_slice()
        self.assertEqual(final.conflicts, [])
        self.assertEqual(set(final.controller_routes.keys()),
                         {"new-ctrl", "old-ctrl"})


class TestDefaultClassSwitch(unittest.TestCase):
    def test_classless_ingress_follows_default_class_switch(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/auto", "auto.example.com", class_name=None),
            ingress("app/pinned", "pinned.example.com",
                    class_name="old-class"),
        ]
        data["events"] = [
            event("t1", "default_class_changed", **{"class": "new-class"}),
        ]
        scenario = build(data)
        timeline, _ = build_timeline(scenario)

        baseline = timeline[0].snapshot
        requested, effective = resolve_effective_class(
            scenario.ingresses[0], baseline.default_class)
        self.assertIsNone(requested)
        self.assertEqual(effective, "old-class")

        report = analyze(scenario)
        before = report.slices[0]
        after = report.slices[1]

        auto_before = route_for(before, "app/auto")
        auto_after = route_for(after, "app/auto")
        self.assertEqual(auto_before.effective_class, "old-class")
        self.assertEqual(auto_before.controller, "old-ctrl")
        self.assertEqual(auto_after.effective_class, "new-class")
        self.assertEqual(auto_after.controller, "new-ctrl")

        pinned_before = route_for(before, "app/pinned")
        pinned_after = route_for(after, "app/pinned")
        self.assertEqual(pinned_before.effective_class, "old-class")
        self.assertEqual(pinned_after.effective_class, "old-class")
        self.assertEqual(pinned_after.controller, "old-ctrl")

        snap_after = timeline[1].snapshot
        self.assertEqual(snap_after.default_class, "new-class")
        self.assertFalse(snap_after.classes["old-class"].is_default)
        self.assertTrue(snap_after.classes["new-class"].is_default)
        self.assertEqual(after.phases["app/auto"], "migrated")
        self.assertEqual(after.phases["app/pinned"], "on_old")
        self.assertEqual(after.conflicts, [])

    def test_missing_default_class_blocks_classless_ingress(self):
        data = base_scenario_dict()
        data["classes"] = []
        data["controllers"] = []
        data["source_class"] = None
        data["target_class"] = None
        data["ingresses"] = [ingress("app/auto", "auto.example.com",
                                     class_name=None)]
        report = analyze(build(data))
        final = report.final_slice()
        blocked = blocked_for(final, "app/auto")
        self.assertIsNotNone(blocked)
        self.assertTrue(any(r.code == "no_default_class"
                            for r in blocked.reasons))
        self.assertFalse(route_for(final, "app/auto").serving)


class TestCertificateErrors(unittest.TestCase):
    def _cert_scenario(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/missing", "missing.example.com",
                    class_name="new-class",
                    tls=[tls_block("missing.example.com", "missing-tls")]),
            ingress("app/mismatch", "cert.example.com",
                    class_name="new-class",
                    tls=[tls_block("cert.example.com", "wrong-tls")]),
            ingress("app/wildcard", "a.example.com",
                    class_name="new-class",
                    tls=[tls_block("a.example.com", "wild-tls")]),
            ingress("app/broken", "broken.example.com",
                    class_name="new-class",
                    tls=[tls_block("broken.example.com", "bad-tls")]),
            ingress("app/ok", "ok.example.com",
                    class_name="new-class",
                    tls=[tls_block("ok.example.com", "ok-tls")]),
        ]
        data["secrets"] = [
            secret("app/wrong-tls", ["other.example.com"]),
            secret("app/wild-tls", ["*.example.com"]),
            secret("app/bad-tls", ["broken.example.com"], valid=False),
            secret("app/ok-tls", ["ok.example.com"]),
        ]
        return data

    def test_missing_secret_is_blocker(self):
        report = analyze(build(self._cert_scenario()))
        final = report.final_slice()
        route = route_for(final, "app/missing")
        self.assertEqual(route.tls_status, TLS_SECRET_MISSING)
        self.assertEqual(route.tls_secret, "missing-tls")
        blocked = blocked_for(final, "app/missing")
        codes = {r.code for r in blocked.reasons}
        self.assertIn(R_TLS_SECRET_MISSING, codes)
        self.assertTrue(blocked.blocking)

    def test_cert_domain_mismatch_detected(self):
        report = analyze(build(self._cert_scenario()))
        final = report.final_slice()
        route = route_for(final, "app/mismatch")
        self.assertEqual(route.tls_status, TLS_HOST_MISMATCH)
        blocked = blocked_for(final, "app/mismatch")
        self.assertIn(R_TLS_HOST_MISMATCH,
                      {r.code for r in blocked.reasons})
        message = " ".join(r.message for r in blocked.reasons)
        self.assertIn("cert.example.com", message)

    def test_wildcard_cert_covers_subdomain(self):
        report = analyze(build(self._cert_scenario()))
        final = report.final_slice()
        route = route_for(final, "app/wildcard")
        self.assertEqual(route.tls_status, TLS_OK)
        self.assertIsNone(blocked_for(final, "app/wildcard"))

    def test_invalid_cert_material_detected(self):
        report = analyze(build(self._cert_scenario()))
        final = report.final_slice()
        route = route_for(final, "app/broken")
        self.assertEqual(route.tls_status, TLS_CERT_INVALID)
        blocked = blocked_for(final, "app/broken")
        self.assertIn(R_TLS_CERT_INVALID,
                      {r.code for r in blocked.reasons})

    def test_valid_cert_ingress_not_blocked(self):
        report = analyze(build(self._cert_scenario()))
        final = report.final_slice()
        self.assertEqual(route_for(final, "app/ok").tls_status, TLS_OK)
        self.assertIsNone(blocked_for(final, "app/ok"))

    def test_secret_added_event_recovers_cert_per_slice(self):
        data = self._cert_scenario()
        # app/missing references missing-tls which is created at t1.
        data["events"] = [
            event("t1", "secret_added", namespace="app", name="missing-tls",
                  domains=["missing.example.com"], valid=True),
        ]
        report = analyze(build(data))
        self.assertEqual(
            route_for(report.slices[0], "app/missing").tls_status,
            TLS_SECRET_MISSING)
        self.assertEqual(
            route_for(report.slices[1], "app/missing").tls_status, TLS_OK)


class TestControllerHealth(unittest.TestCase):
    def test_not_ready_controller_makes_route_unserved_and_blocked(self):
        data = base_scenario_dict()
        data["controllers"][1]["ready"] = False
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="new-class")]
        report = analyze(build(data))
        final = report.final_slice()
        route = route_for(final, "app/web")
        self.assertTrue(route.controller == "new-ctrl")
        self.assertFalse(route.serving)
        blocked = blocked_for(final, "app/web")
        self.assertIn(R_CONTROLLER_NOT_READY,
                      {r.code for r in blocked.reasons})
        self.assertEqual(final.controller_routes, {})


class TestRollbackPlanning(unittest.TestCase):
    def test_plan_reverses_batches_and_prioritizes_broken_ingresses(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            # b3 (newest) with a missing cert -> critical, first to roll back
            ingress("app/i3", "i3.example.com", class_name="new-class",
                    tls=[tls_block("i3.example.com", "i3-tls")]),
            # b2 with a live dual-controller conflict -> critical
            ingress("app/i2", "dup.example.com", class_name="new-class",
                    backend="new-svc:80"),
            ingress("app/legacy", "dup.example.com", class_name="old-class",
                    backend="old-svc:80"),
            # b1 healthy members; ref order inside batch must be deterministic
            ingress("app/z1", "z1.example.com", class_name="new-class"),
            ingress("app/a1", "a1.example.com", class_name="new-class"),
        ]
        data["batches"] = [
            {"id": "b1", "order": 1, "ingresses": ["app/z1", "app/a1"],
             "target_class": "new-class", "source_class": "old-class"},
            {"id": "b2", "order": 2, "ingresses": ["app/i2"],
             "target_class": "new-class", "source_class": "old-class"},
            {"id": "b3", "order": 3, "ingresses": ["app/i3"],
             "target_class": "new-class", "source_class": "old-class"},
        ]
        report = analyze(build(data))
        plan = report.rollback_plan
        self.assertEqual([step.ingress for step in plan.steps],
                         ["app/i3", "app/i2", "app/a1", "app/z1"])
        self.assertEqual(plan.batch_sequence, ["b3", "b2", "b1"])
        priorities = {step.ingress: step.priority for step in plan.steps}
        self.assertEqual(priorities["app/i3"], "critical")
        self.assertEqual(priorities["app/i2"], "critical")
        self.assertEqual(priorities["app/a1"], "normal")
        self.assertTrue(all(step.to_class == "old-class"
                           for step in plan.steps))
        self.assertEqual([step.sequence for step in plan.steps],
                         [1, 2, 3, 4])
        first_reasons = " ".join(plan.steps[0].reasons)
        self.assertIn(R_TLS_SECRET_MISSING, first_reasons)
        second_reasons = " ".join(plan.steps[1].reasons)
        self.assertIn(R_ROUTE_CONFLICT, second_reasons)

    def test_already_rolled_back_ingress_excluded_from_plan(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/done", "done.example.com",
                    class_name="new-class"),
            ingress("app/todo", "todo.example.com",
                    class_name="new-class"),
        ]
        data["batches"] = [
            {"id": "b1", "order": 1,
             "ingresses": ["app/done", "app/todo"],
             "target_class": "new-class", "source_class": "old-class"},
        ]
        data["events"] = [
            event("t1", "rollback", scope="ingress", ingress="app/done",
                  to_class="old-class"),
        ]
        report = analyze(build(data))
        plan = report.rollback_plan
        self.assertEqual([step.ingress for step in plan.steps],
                         ["app/todo"])
        self.assertEqual(len(report.rollback_events), 1)
        self.assertEqual(report.rollback_events[0].ingresses,
                         ["app/done"])

    def test_plan_empty_when_everything_on_source(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="old-class")]
        report = analyze(build(data))
        self.assertEqual(report.rollback_plan.steps, [])
        self.assertEqual(report.rollback_plan.batch_sequence, [])


if __name__ == "__main__":
    unittest.main()
