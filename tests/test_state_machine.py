"""Tests for the event-sourced migration state machine."""
from __future__ import annotations

import unittest

from tests.factories import base_scenario_dict, ingress, event, build
from ingress_migration.state_machine import build_timeline
from ingress_migration.models import (
    PHASE_ON_OLD, PHASE_BATCH_PENDING, PHASE_BATCH_RUNNING, PHASE_MIGRATED,
    PHASE_ROLLED_BACK,
)


class TestStateMachine(unittest.TestCase):
    def test_baseline_slice_reflects_initial_objects(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="old-class")]
        timeline, machine = build_timeline(build(data))
        self.assertEqual(len(timeline), 1)
        self.assertEqual(timeline[0].index, 0)
        snap = timeline[0].snapshot
        self.assertEqual(snap.default_class, "old-class")
        self.assertEqual(snap.phases["app/web"], PHASE_ON_OLD)
        self.assertEqual(machine.target_class, "new-class")
        self.assertEqual(machine.source_class, "old-class")

    def test_batch_lifecycle_phase_progression(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="old-class")]
        data["batches"] = [{
            "id": "b1", "order": 1, "ingresses": ["app/web"],
            "target_class": "new-class", "source_class": "old-class",
        }]
        data["events"] = [
            event("t1", "batch_started", batch="b1"),
            event("t2", "ingress_updated", ingress="app/web",
                  ingress_class="new-class"),
            event("t3", "batch_completed", batch="b1"),
        ]
        timeline, _ = build_timeline(build(data))
        self.assertEqual(len(timeline), 4)  # baseline + 3 event slices
        phases = [slc.snapshot.phases["app/web"] for slc in timeline]
        self.assertEqual(phases, [
            PHASE_BATCH_PENDING,   # scheduled in batch, still on old class
            PHASE_BATCH_RUNNING,  # batch started
            PHASE_MIGRATED,        # Ingress object updated to new class
            PHASE_MIGRATED,        # batch completed
        ])
        transition_targets = [
            t.to_phase for t in timeline[-1].snapshot.transitions
            if t.ingress == "app/web"
        ]
        self.assertIn(PHASE_BATCH_RUNNING, transition_targets)
        self.assertEqual(transition_targets[-1], PHASE_MIGRATED)

    def test_events_are_sorted_and_grouped_by_time(self):
        data = base_scenario_dict()
        data["events"] = [
            event("t3", "default_class_changed", **{"class": "new-class"}),
            event("t1", "default_class_changed", **{"class": "new-class"}),
            event("t2", "default_class_changed", **{"class": "new-class"}),
        ]
        timeline, _ = build_timeline(build(data))
        self.assertEqual([slc.time for slc in timeline[1:]],
                         ["t1", "t2", "t3"])

    def test_same_time_events_form_one_slice_in_input_order(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="old-class")]
        data["events"] = [
            event("t1", "ingress_updated", ingress="app/web",
                  ingress_class="new-class"),
            event("t1", "batch_started", batch="b1"),
        ]
        data["batches"] = [{
            "id": "b1", "order": 1, "ingresses": ["app/web"],
            "target_class": "new-class", "source_class": "old-class",
        }]
        timeline, _ = build_timeline(build(data))
        self.assertEqual(len(timeline), 2)
        self.assertEqual(
            [e.type for e in timeline[1].events],
            ["ingress_updated", "batch_started"])

    def test_explicit_rollback_reverts_class_and_records_order(self):
        data = base_scenario_dict()
        data["ingresses"] = [
            ingress("app/a", "a.example.com", class_name="new-class"),
            ingress("app/b", "b.example.com", class_name="new-class"),
        ]
        data["batches"] = [{
            "id": "b9", "order": 9, "ingresses": ["app/a", "app/b"],
            "target_class": "new-class", "source_class": "old-class",
            "status": "completed",
        }]
        data["events"] = [
            event("t1", "rollback", scope="batch", batch="b9"),
        ]
        timeline, _ = build_timeline(build(data))
        final_snap = timeline[-1].snapshot
        self.assertEqual(final_snap.ingresses["app/a"].ingress_class,
                         "old-class")
        self.assertEqual(final_snap.phases["app/a"], PHASE_ROLLED_BACK)
        self.assertEqual(final_snap.phases["app/b"], PHASE_ROLLED_BACK)
        self.assertEqual(len(final_snap.rollback_events), 1)
        record = final_snap.rollback_events[0]
        self.assertEqual(record.sequence, 1)
        self.assertEqual(record.scope, "batch")
        self.assertEqual(record.ingresses, ["app/a", "app/b"])
        self.assertEqual(record.to_class, "old-class")
        self.assertEqual(final_snap.batches["b9"].status, "rolled_back")

    def test_direct_ingress_revert_is_treated_as_rollback(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/web", "web.example.com",
                                     class_name="new-class")]
        data["events"] = [
            event("t1", "ingress_updated", ingress="app/web",
                  ingress_class="old-class"),
        ]
        timeline, _ = build_timeline(build(data))
        self.assertEqual(timeline[-1].snapshot.phases["app/web"],
                         PHASE_ROLLED_BACK)

    def test_rollback_events_keep_occurrence_order(self):
        data = base_scenario_dict()
        data["ingresses"] = [ingress("app/a", "a.example.com",
                                     class_name="new-class")]
        data["events"] = [
            event("t1", "rollback", scope="ingress", ingress="app/a",
                  to_class="old-class"),
            event("t2", "rollback", scope="ingress", ingress="app/a",
                  to_class="old-class"),
        ]
        timeline, _ = build_timeline(build(data))
        records = timeline[-1].snapshot.rollback_events
        self.assertEqual([r.sequence for r in records], [1, 2])
        self.assertEqual([r.slice_index for r in records], [1, 2])


if __name__ == "__main__":
    unittest.main()
