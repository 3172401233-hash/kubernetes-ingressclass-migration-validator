"""Input validation and small helper tests."""
from __future__ import annotations

import unittest

from tests.factories import base_scenario_dict, build
from ingress_migration.models import (
    ScenarioError, scenario_from_dict, parse_time, host_matches_pattern,
    cert_covers_host,
)


class TestValidation(unittest.TestCase):
    def test_unknown_event_type_rejected(self):
        data = base_scenario_dict()
        data["events"] = [{"time": "t1", "type": "totally_made_up"}]
        with self.assertRaises(ScenarioError):
            scenario_from_dict(data)

    def test_event_requires_time(self):
        data = base_scenario_dict()
        data["events"] = [{"type": "rollback"}]
        with self.assertRaises(ScenarioError):
            scenario_from_dict(data)

    def test_duplicate_default_classes_rejected(self):
        data = base_scenario_dict()
        data["classes"][1]["is_default"] = True
        with self.assertRaises(ScenarioError):
            build(data)

    def test_unknown_controller_reference_rejected(self):
        data = base_scenario_dict()
        data["classes"][0]["controller"] = "ghost-controller"
        with self.assertRaises(ScenarioError):
            build(data)

    def test_batch_unknown_ingress_rejected(self):
        data = base_scenario_dict()
        data["batches"] = [{
            "id": "b1", "order": 1, "ingresses": ["app/missing"],
            "target_class": "new-class",
        }]
        with self.assertRaises(ScenarioError):
            build(data)

    def test_invalid_time_string_rejected(self):
        with self.assertRaises(ScenarioError):
            parse_time("not-a-time")

    def test_iso_time_with_z_is_parsed_on_py38(self):
        kind, value = parse_time("2026-12-05T10:00:00Z")
        self.assertEqual(kind, "dt")
        self.assertEqual(value.utcoffset().total_seconds(), 0)

    def test_tick_time_forms(self):
        self.assertEqual(parse_time(3), ("tick", 3))
        self.assertEqual(parse_time("t7"), ("tick", 7))
        self.assertEqual(parse_time("12"), ("tick", 12))

    def test_wildcard_host_matching(self):
        self.assertTrue(host_matches_pattern("a.example.com",
                                             "*.example.com"))
        self.assertFalse(host_matches_pattern("x.y.example.com",
                                               "*.example.com"))
        self.assertFalse(host_matches_pattern("example.com",
                                              "*.example.com"))
        self.assertTrue(host_matches_pattern("Api.Example.COM",
                                              "api.example.com"))

    def test_cert_coverage_without_sans_assumes_ok(self):
        self.assertTrue(cert_covers_host("anything.example.com", []))
        self.assertFalse(cert_covers_host("a.example.com",
                                         ["other.example.com"]))


if __name__ == "__main__":
    unittest.main()
