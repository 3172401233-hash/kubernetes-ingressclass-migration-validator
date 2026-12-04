"""CLI tests: in-process main() and real ``python -m`` subprocess."""
from __future__ import annotations

import contextlib
import io
import json
import subprocess
import sys
import unittest

from tests.factories import EXAMPLE_PATH, ROOT
from ingress_migration.cli import main


class TestCli(unittest.TestCase):
    def test_main_text_output(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            rc = main([str(EXAMPLE_PATH)])
        self.assertEqual(rc, 0)
        output = buffer.getvalue()
        self.assertIn("IngressClass 迁移对账报告", output)
        self.assertIn("回滚顺序", output)
        self.assertIn("api.example.com", output)

    def test_main_json_output(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            rc = main(["--json", str(EXAMPLE_PATH)])
        self.assertEqual(rc, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload["slices"]), 8)

    def test_main_missing_file_returns_error_code(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            rc = main([str(ROOT / "does-not-exist.json")])
        self.assertEqual(rc, 2)
        self.assertIn("error:", stderr.getvalue())

    def test_module_invocation_subprocess(self):
        proc = subprocess.run(
            [sys.executable, "-m", "ingress_migration.cli",
             str(EXAMPLE_PATH)],
            cwd=str(ROOT), capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("IngressClass 迁移对账报告", proc.stdout)
        self.assertNotIn("RuntimeWarning", proc.stderr)

    def test_fail_on_critical_exit_code(self):
        proc = subprocess.run(
            [sys.executable, "-m", "ingress_migration.cli",
             str(EXAMPLE_PATH), "--fail-on-critical"],
            cwd=str(ROOT), capture_output=True, text=True, timeout=60)
        # The example keeps the api.example.com critical conflict at the end.
        self.assertEqual(proc.returncode, 3, proc.stderr)


if __name__ == "__main__":
    unittest.main()
