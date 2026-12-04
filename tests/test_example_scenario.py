"""End-to-end assertions against examples/scenario.json."""
from __future__ import annotations

import json
import unittest

from tests.factories import load_example, EXAMPLE_PATH
from ingress_migration.reconciler import analyze
from ingress_migration.report import render_text, report_to_json
from ingress_migration.models import TLS_OK, TLS_SECRET_MISSING, TLS_HOST_MISMATCH


class TestExampleScenario(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scenario = load_example()
        cls.report = analyze(cls.scenario)

    def test_timeline_has_baseline_and_seven_event_slices(self):
        self.assertEqual(len(self.report.slices), 8)
        self.assertEqual([s.index for s in self.report.slices],
                         list(range(8)))
        self.assertIsNone(self.report.slices[0].time)
        self.assertEqual(self.report.slices[1].time, "t1")
        self.assertEqual(self.report.slices[7].time, "t7")

    def test_baseline_is_healthy_and_all_on_old_controller(self):
        baseline = self.report.slices[0]
        self.assertEqual(baseline.conflicts, [])
        self.assertEqual(baseline.blocked, [])
        self.assertEqual(set(baseline.controller_routes),
                         {"nginx-old-controller"})
        self.assertEqual(len(baseline.routes), 7)

    def test_default_switch_moves_classless_ingress(self):
        after = self.report.slices[1]
        route = next(r for r in after.routes
                     if r.ingress_ref == "app/default-app")
        self.assertEqual(route.effective_class, "ingress-new")
        self.assertEqual(route.controller, "nginx-new-controller")
        self.assertEqual(after.default_class, "ingress-new")

    def test_dual_controller_conflict_emerges_at_t4_and_persists(self):
        for index in (0, 1, 2, 3):
            self.assertEqual(self.report.slices[index].conflicts, [],
                             "slice %d should have no conflict" % index)
        for index in (4, 5, 6, 7):
            conflicts = self.report.slices[index].conflicts
            self.assertEqual(len(conflicts), 1)
            conflict = conflicts[0]
            self.assertEqual(conflict.host, "api.example.com")
            self.assertEqual(conflict.controllers,
                             ["nginx-new-controller",
                              "nginx-old-controller"])
            self.assertEqual(conflict.ingresses,
                             ["app/api-legacy", "app/api-v2"])

    def test_certificate_gap_and_mismatch_are_reported_per_slice(self):
        def route(slice_index, ref):
            return next(r for r in self.report.slices[slice_index].routes
                        if r.ingress_ref == ref)

        # t4: api-v2 moves to new controller referencing absent api-new-tls
        self.assertEqual(route(4, "app/api-v2").tls_status,
                         TLS_SECRET_MISSING)
        # t5: shop points at a secret whose SAN is shop.example.org
        self.assertEqual(route(5, "app/shop").tls_status,
                         TLS_HOST_MISMATCH)
        # t5: billing references a secret that does not exist at all
        self.assertEqual(route(5, "app/billing").tls_status,
                         TLS_SECRET_MISSING)
        # t6: api-new-tls is added -> api-v2 cert recovers
        self.assertEqual(route(6, "app/api-v2").tls_status, TLS_OK)
        # t7: rollback restores shop/billing to their old valid secrets
        self.assertEqual(route(7, "app/shop").tls_status, TLS_OK)
        self.assertEqual(route(7, "app/billing").tls_status, TLS_OK)

        blocked_t5 = {b.ref: {r.code for r in b.reasons}
                      for b in self.report.slices[5].blocked}
        self.assertIn("tls_host_mismatch", blocked_t5["app/shop"])
        self.assertIn("tls_secret_missing", blocked_t5["app/billing"])

    def test_rollback_event_is_recorded_in_actual_order(self):
        records = self.report.rollback_events
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record.sequence, 1)
        self.assertEqual(record.slice_index, 7)
        self.assertEqual(record.scope, "batch")
        self.assertEqual(record.target, "batch:b3-shop")
        self.assertEqual(record.ingresses,
                         ["app/shop", "app/billing"])
        self.assertEqual(record.to_class, "ingress-old")
        final = self.report.final_slice()
        self.assertEqual(final.phases["app/shop"], "rolled_back")
        self.assertEqual(final.phases["app/billing"], "rolled_back")
        old_routes = final.controller_routes["nginx-old-controller"]
        self.assertIn("app/shop|shop.example.com|/", old_routes)
        self.assertIn("app/billing|billing.example.com|/", old_routes)

    def test_recommended_rollback_order_is_reverse_batches(self):
        plan = self.report.rollback_plan
        self.assertEqual(plan.batch_sequence, ["b2-api", "b1-core"])
        self.assertEqual(
            [step.ingress for step in plan.steps],
            ["app/api-v2", "app/console", "app/www", "app/default-app"])
        self.assertEqual(plan.steps[0].priority, "critical")
        self.assertEqual(plan.steps[0].batch_id, "b2-api")
        for step in plan.steps:
            self.assertEqual(step.to_class, "ingress-old")

    def test_text_report_and_json_serialization(self):
        text = render_text(self.report)
        self.assertIn("IngressClass 迁移对账报告", text)
        self.assertIn("冲突路由", text)
        self.assertIn("阻塞 Ingress", text)
        self.assertIn("回滚顺序", text)
        self.assertIn("不连接 Kubernetes", text)

        data = json.loads(report_to_json(self.report))
        self.assertEqual(data["name"], self.report.name)
        self.assertEqual(len(data["slices"]), 8)
        self.assertTrue(EXAMPLE_PATH.exists())

    def test_reconciler_facade(self):
        from ingress_migration import Reconciler
        reconciler = Reconciler(self.scenario)
        report = reconciler.reconcile()
        self.assertEqual(len(report.slices), 8)
        self.assertIs(reconciler.slice_at(4), report.slices[4])
        plan_at_t4 = reconciler.rollback_plan(index=4)
        self.assertEqual(plan_at_t4.slice_index, 4)
        self.assertEqual(
            [step.ingress for step in reconciler.rollback_plan().steps],
            [step.ingress for step in report.rollback_plan.steps])


if __name__ == "__main__":
    unittest.main()
