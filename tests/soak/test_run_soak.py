#!/usr/bin/env python3
"""Unit tests for tests/soak/run_soak.py (#769)."""

from __future__ import annotations

import datetime
import tempfile
import unittest
from pathlib import Path

from tests.soak import run_soak


class TestRunSoak(unittest.TestCase):
    def test_build_stage_plan_covers_stages_1_to_5(self) -> None:
        p1 = run_soak.build_stage_plan(1, 290)
        self.assertEqual(p1.kind, "single_node")
        self.assertFalse(p1.resume_from_previous)
        self.assertFalse(p1.run_enospc)
        self.assertFalse(p1.run_cluster_tests)

        p2 = run_soak.build_stage_plan(2, 290)
        self.assertEqual(p2.kind, "single_node")
        self.assertTrue(p2.resume_from_previous)
        self.assertTrue(p2.run_enospc)
        self.assertFalse(p2.run_cluster_tests)

        p3 = run_soak.build_stage_plan(3, 290)
        self.assertEqual(p3.kind, "multi_drive_cluster")
        self.assertFalse(p3.resume_from_previous)
        self.assertTrue(p3.run_cluster_tests)

        p4 = run_soak.build_stage_plan(4, 290)
        self.assertEqual(p4.kind, "multi_drive_cluster")
        self.assertTrue(p4.resume_from_previous)
        self.assertTrue(p4.run_cluster_tests)

        p5 = run_soak.build_stage_plan(5, 290)
        self.assertEqual(p5.kind, "multi_drive_cluster")
        self.assertTrue(p5.resume_from_previous)
        self.assertTrue(p5.run_cluster_tests)

        with self.assertRaises(ValueError):
            run_soak.build_stage_plan(0, 10)
        with self.assertRaises(ValueError):
            run_soak.build_stage_plan(6, 10)
        with self.assertRaises(ValueError):
            run_soak.build_stage_plan(1, 0)

    def test_compute_percentile_and_linear_slope(self) -> None:
        self.assertEqual(run_soak.compute_percentile([], 99.0), 0.0)
        self.assertEqual(run_soak.compute_percentile([42.0], 99.0), 42.0)
        self.assertAlmostEqual(run_soak.compute_percentile([10.0, 20.0, 30.0, 40.0], 50.0), 25.0)
        self.assertAlmostEqual(run_soak.compute_linear_slope([0.0, 1.0, 2.0, 3.0], [10.0, 15.0, 20.0, 25.0]), 5.0)
        self.assertEqual(run_soak.compute_linear_slope([1.0], [2.0]), 0.0)

    def test_evaluate_ceilings_passes_stable_plateau(self) -> None:
        cfg = run_soak.CeilingConfig(
            max_rss_mb=512.0,
            max_rss_slope_mb_per_min=5.0,
            max_rss_growth_mb=64.0,
            max_fd_count=512,
            max_fd_delta=32,
            max_p99_ms=500.0,
            max_p99_drift_ratio=3.0,
            require_reclamation=True,
        )
        samples = [
            run_soak.ResourceSample(elapsed_s=float(i * 60), rss_mb=80.0 + (i % 3), fd_count=30 + (i % 2), p99_ms=14.0)
            for i in range(12)
        ]
        res = run_soak.evaluate_ceilings(samples, integrity_failures=0, reclamation_verified=True, config=cfg)
        self.assertTrue(res.passed, f"unexpected violations: {res.violations}")
        self.assertEqual(res.violations, [])

    def test_evaluate_ceilings_catches_reclamation_failure(self) -> None:
        cfg = run_soak.CeilingConfig(require_reclamation=True)
        samples = [run_soak.ResourceSample(elapsed_s=10.0, rss_mb=50.0, fd_count=20, p99_ms=5.0)]
        res = run_soak.evaluate_ceilings(samples, integrity_failures=0, reclamation_verified=False, config=cfg)
        self.assertFalse(res.passed)
        self.assertTrue(any("reclamation" in v for v in res.violations))

    def test_negative_controls_all_caught(self) -> None:
        ok, lines = run_soak.run_negative_controls()
        self.assertTrue(ok, f"negative controls failed:\n" + "\n".join(lines))
        self.assertEqual(len(lines), 5)

    def test_parse_prometheus_metrics(self) -> None:
        body = (
            "# HELP awanfs_erasure_degraded_reads_total GET requests served via RS\n"
            "# TYPE awanfs_erasure_degraded_reads_total counter\n"
            "awanfs_erasure_degraded_reads_total 3\n"
            "awanfs_bytes_pending_reclaim 0\n"
            'awanfs_requests_total{operation="PutObject",status="2xx"} 42\n'
        )
        parsed = run_soak.parse_prometheus_metrics(body)
        self.assertEqual(parsed["awanfs_erasure_degraded_reads_total"], 3.0)
        self.assertEqual(parsed["awanfs_bytes_pending_reclaim"], 0.0)
        self.assertNotIn('awanfs_requests_total{operation="PutObject",status="2xx"}', parsed)

    def test_parse_list_objects_v2_and_extract_tag(self) -> None:
        xml = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            b"<IsTruncated>true</IsTruncated>"
            b"<NextContinuationToken>tok123</NextContinuationToken>"
            b"<Contents><Key>a.bin</Key><Size>12</Size></Contents>"
            b"<Contents><Key>b.bin</Key><Size>34</Size></Contents>"
            b"</ListBucketResult>"
        )
        items, truncated, token = run_soak.parse_list_objects_v2(xml)
        self.assertEqual(items, [("a.bin", 12), ("b.bin", 34)])
        self.assertTrue(truncated)
        self.assertEqual(token, "tok123")

        init_xml = b'<InitiateMultipartUploadResult><UploadId>up-99</UploadId></InitiateMultipartUploadResult>'
        self.assertEqual(run_soak.extract_xml_tag(init_xml, "UploadId"), "up-99")

    def test_sign_v4_headers_is_deterministic(self) -> None:
        fixed = datetime.datetime(2026, 12, 13, 12, 0, 0, tzinfo=datetime.timezone.utc)
        h1 = run_soak.sign_v4_headers(
            method="PUT",
            host="127.0.0.1:9000",
            path="/soak-bucket/hello.txt",
            query="",
            body=b"hello",
            access_key="ak",
            secret_key="sk",
            now_utc=fixed,
        )
        h2 = run_soak.sign_v4_headers(
            method="PUT",
            host="127.0.0.1:9000",
            path="/soak-bucket/hello.txt",
            query="",
            body=b"hello",
            access_key="ak",
            secret_key="sk",
            now_utc=fixed,
        )
        self.assertEqual(h1["authorization"], h2["authorization"])
        self.assertTrue(h1["authorization"].startswith("AWS4-HMAC-SHA256 Credential=ak/20261213/us-east-1/s3/aws4_request"))

    def test_oracle_save_and_load_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "oracle.json"
            data = {"k1": {"sha256": "abc", "size": 10}, "k2": {"sha256": "def", "size": 20}}
            run_soak.save_oracle(p, data)
            loaded = run_soak.load_oracle(p)
            self.assertEqual(loaded, data)

    def test_soak_workflow_uploads_hidden_staging_directory(self) -> None:
        """actions/upload-artifact v4 skips dotfiles like .staging/ unless include-hidden-files: true."""
        wf = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "soak-24h.yml"
        text = wf.read_text(encoding="utf-8")
        self.assertIn(
            "include-hidden-files: true",
            text,
            "soak-24h.yml must set include-hidden-files: true so .staging/ multipart payloads survive stage handoff",
        )


if __name__ == "__main__":
    unittest.main()
