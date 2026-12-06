"""Command line and example scripts."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class CommandTests(unittest.TestCase):
    def test_help(self) -> None:
        completed = self._run("--help")
        self.assertEqual(completed.returncode, 0)
        self.assertIn("publish", completed.stdout)

    def test_publish_poll_and_stats(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            dsl = ROOT / "examples" / "queues.qpy"
            declared = self._run("--data", directory, "--dsl", str(dsl), "declare")
            self.assertEqual(declared.returncode, 0, declared.stderr)
            published = self._run(
                "--data",
                directory,
                "publish",
                "--queue",
                "jobs",
                "--json-body",
                "--body",
                '{"job":"ping","n":7}',
            )
            self.assertEqual(published.returncode, 0, published.stderr)
            record = json.loads(published.stdout)
            self.assertEqual(record["queue"], "jobs")
            polled = self._run(
                "--data",
                directory,
                "poll",
                "--queue",
                "jobs",
                "--group",
                "workers",
                "--ack",
            )
            self.assertEqual(polled.returncode, 0, polled.stderr)
            delivery = json.loads(polled.stdout)
            self.assertEqual(delivery["body_text"], '{"job":"ping","n":7}')
            stats = self._run("--data", directory, "stats", "--json")
            self.assertEqual(stats.returncode, 0, stats.stderr)
            payload = json.loads(stats.stdout)
            self.assertEqual(payload["queues"]["jobs"]["counters"]["acked"], 1)
            health = self._run("--data", directory, "health", "--json")
            self.assertEqual(health.returncode, 0, health.stderr)
            self.assertTrue(json.loads(health.stdout)["ok"])

    def test_examples(self) -> None:
        demo = subprocess.run([sys.executable, str(ROOT / "examples" / "demo.py")], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(demo.returncode, 0, demo.stderr)
        self.assertIn("acked 3 jobs", demo.stdout)
        memory = subprocess.run(
            [sys.executable, str(ROOT / "examples" / "memory_roundtrip.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        self.assertEqual(memory.returncode, 0, memory.stderr)
        self.assertIn("ok", memory.stdout)

    def _run(self, *args: str) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT)
        return subprocess.run(
            [sys.executable, "-m", "queueclient", *args],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
        )
