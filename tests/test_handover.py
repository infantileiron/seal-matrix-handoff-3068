import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from app.errors import Conflict
from app.handover import (
    BUDGET_RSS_MIB,
    BUDGET_SECONDS,
    SCENARIO,
    build_scenario,
    performance_block,
    readback_report,
    render_markdown,
    run_concurrency_drill,
)
from app.access import Actor
from tests.support import PUBLISHER, CatalogCase

REPO_ROOT = Path(__file__).resolve().parents[1]


class HandoverReadbackTests(CatalogCase):
    def setUp(self):
        super().setUp()
        self.build_info = build_scenario(self.catalog)
        self.report = readback_report(self.database)
        self.report["performance"] = performance_block(self.report["recompute_seconds"])

    def version(self, key):
        return next(v for v in self.report["versions"] if v["key"] == key)

    def station(self, version_key, station):
        return next(v for v in self.version(version_key)["stations"] if v["station"] == station)

    def test_brief_anchors_are_read_back_exactly(self):
        self.assertTrue(self.report["anchors_all_match"],
                        [c for c in self.report["anchor_checks"] if not c["match"]])
        self.assertEqual(self.report["scope"]["total_exposures"], 60_000)
        self.assertEqual(self.report["mix"]["east_to_west_ratio"], 9.0)

        old_east = self.station("old", "东门")
        old_west = self.station("old", "西门")
        new_east = self.station("new", "东门")
        new_west = self.station("new", "西门")
        south = self.station("new", "南门")

        self.assertEqual((old_east["exposures"], old_east["completed"], old_east["empty_results"]),
                         (35_100, 28_080, 7_020))
        self.assertAlmostEqual(old_east["completion_rate"], 0.80, places=6)
        self.assertAlmostEqual(old_east["empty_rate"], 0.20, places=6)
        self.assertEqual((old_west["exposures"], old_west["completed"], old_west["empty_results"]),
                         (3_900, 780, 780))
        self.assertAlmostEqual(old_west["completion_rate"], 0.20, places=6)

        self.assertAlmostEqual(new_east["completion_rate"], 0.82, places=6)
        self.assertAlmostEqual(new_east["empty_rate"], 0.18, places=6)
        self.assertEqual(new_east["completion_delta_pp"], 2.0)
        self.assertEqual(new_east["empty_delta_pp"], -2.0)

        self.assertAlmostEqual(new_west["completion_rate"], 0.55, places=6)
        self.assertAlmostEqual(new_west["empty_rate"], 0.38, places=6)
        self.assertEqual(new_west["completion_delta_pp"], 35.0)
        self.assertEqual(new_west["empty_delta_pp"], 18.0)

        self.assertEqual((south["exposures"], south["completed"], south["empty_results"]),
                         (3_000, 300, 2_700))
        self.assertAlmostEqual(south["completion_rate"], 0.10, places=6)
        self.assertAlmostEqual(south["empty_rate"], 0.90, places=6)
        self.assertIsNone(south["completion_delta_pp"])  # 南门无旧版对照

        # 总量与同口径桥。
        self.assertAlmostEqual(self.version("old")["totals"]["completion_rate"], 0.74)
        self.assertAlmostEqual(self.version("old")["totals"]["empty_rate"], 0.20)
        self.assertAlmostEqual(self.version("new")["totals"]["completion_rate"], 0.694)
        self.assertAlmostEqual(self.version("new")["totals"]["empty_rate"], 0.30)
        same = self.report["same_scope_old_stations"]
        self.assertAlmostEqual(same["new"]["completion_rate"], 0.793)
        self.assertEqual(same["completion_delta_pp"], 5.3)
        self.assertEqual(same["empty_delta_pp"], 0.0)

    def test_retry_receipts_are_counted_once(self):
        audit = self.build_info["audit"]
        self.assertGreater(audit["retry_calls"], 0)
        self.assertEqual(audit["duplicate_receipts_ignored"], audit["retry_calls"])
        self.assertEqual(audit["first_completion_receipts"], 43_434)
        self.assertEqual(self.report["dedup"]["canonical_completed_impressions"], 43_434)

        # 直接再重放一条已存在的完成回执：生产去重路径返回 recorded=False，计数不变。
        generation = self.build_info["generations"]["new"]
        with self.catalog.store.transaction(write=True) as db:
            row = db.execute(
                "SELECT i.id AS id, i.ids AS ids FROM impressions i "
                "JOIN responses r ON r.impression = i.id "
                "WHERE i.generation=? AND i.actor=? AND r.event='completed' LIMIT 1",
                (generation, "gate-南门"),
            ).fetchone()
            impression_id = row["id"]
            from app.jsoncodec import load
            item_id = load(row["ids"])[0]
        payload = {"impression_id": impression_id, "item_id": item_id, "event": "completed"}
        first = self.catalog.add_feedback(Actor("gate-南门", "viewer"), payload)
        # 该回执在台账构建时已写入（南门完成曝光），所以再次提交必为重复。
        self.assertFalse(first["recorded"])
        again = self.catalog.add_feedback(Actor("gate-南门", "viewer"), payload)
        self.assertFalse(again["recorded"])

        reread = readback_report(self.database)
        south = next(v for v in reread["versions"] if v["key"] == "new")
        south_view = next(s for s in south["stations"] if s["station"] == "南门")
        self.assertEqual(south_view["completed"], 300)

    def test_pinned_versions_have_independent_valid_checksums(self):
        old_pin = self.version("old")["pin"]
        new_pin = self.version("new")["pin"]
        self.assertTrue(old_pin["checksum_ok"] and new_pin["checksum_ok"])
        self.assertNotEqual(old_pin["generation"], new_pin["generation"])
        # G2  ingest 了 SE-SOUTH-WASH，成员快照与 G1 不同。
        self.assertNotEqual(old_pin["checksum"], new_pin["checksum"])
        self.assertEqual(old_pin["snapshot_documents"], 4)
        self.assertEqual(new_pin["snapshot_documents"], 5)

    def test_production_measurements_agree_with_handover_readback(self):
        for key, expected_impressions, expected_empty in (
            ("old", 39_000, 0.20),
            ("new", 21_000, 0.30),
        ):
            generation = self.build_info["generations"][key]
            measured = self.catalog.measurements(PUBLISHER, generation)
            self.assertEqual(measured["impressions"], expected_impressions)
            self.assertAlmostEqual(measured["empty_result_rate"], expected_empty, places=6)

    def test_markdown_report_contains_every_required_handover_element(self):
        markdown = render_markdown(self.report)
        for token in (
            "新版目录观察交班", "东门", "西门", "南门",
            "80.0%", "20.0%", "82.0%", "55.0%", "10.0%",
            "69.4%", "30.0%", "9.0 倍", "3,000", "60,000",
            "回执重试", "checksum", "一次结论只使用一个完整版本",
            "256", "10 秒", "结论三：南门必须单独有说法",
            "两个老站各自不差",
        ):
            self.assertIn(token, markdown, f"missing {token!r} in report")

    def test_recompute_meets_time_and_memory_budget(self):
        started = time.perf_counter()
        report = readback_report(self.database)
        elapsed = time.perf_counter() - started
        block = performance_block(report["recompute_seconds"])
        self.assertLess(report["recompute_seconds"], BUDGET_SECONDS)
        self.assertLess(elapsed, BUDGET_SECONDS)
        self.assertLess(block["peak_rss_mib"], BUDGET_RSS_MIB)
        self.assertTrue(block["passed"])


class HandoverConcurrencyTests(CatalogCase):
    def setUp(self):
        super().setUp()
        self.build_info = build_scenario(self.catalog)

    def test_concurrent_publish_failures_and_rollbacks_never_mix_versions(self):
        drill = run_concurrency_drill(self.database, rounds=6, reader_threads=3)
        self.assertTrue(drill["invariants_held"], drill["errors"])
        self.assertGreater(drill["failed_publishes"], 0)
        self.assertGreaterEqual(drill["successful_rollbacks"], 1)
        self.assertTrue(drill["explicit_failed_publish_kept_live"])
        self.assertEqual(drill["reader_iterations"], 18)

        # 演练之后，两版锚点仍可完整、精确回读（旧版在任何失败发布后都可读）。
        report = readback_report(self.database)
        self.assertTrue(report["anchors_all_match"])
        old = next(v for v in report["versions"] if v["key"] == "old")
        self.assertEqual(old["totals"]["exposures"], 39_000)
        self.assertEqual(old["totals"]["completed"], 28_860)

    def test_failed_cas_publish_leaves_old_version_readable(self):
        old_generation = self.build_info["generations"]["old"]
        live_before = self.catalog.status()["generation"]
        with self.assertRaises(Conflict):
            self.catalog.edit(
                Actor("handover-neg-test", "publisher"), "publish",
                {"revision": 1, "expected_generation": 999_999},
                "negative-cas-publish",
            )
        self.assertEqual(self.catalog.status()["generation"], live_before)
        report = readback_report(self.database)
        old = next(v for v in report["versions"] if v["key"] == "old")
        self.assertEqual(old["generation"], old_generation)
        self.assertTrue(old["pin"]["checksum_ok"])
        self.assertEqual(old["totals"]["exposures"], 39_000)


class HandoverCliTests(CatalogCase):
    def test_cli_handover_rebuild_and_reread_writes_artifacts(self):
        work = Path(tempfile.mkdtemp(prefix="handover-cli-"))
        self.addCleanup(shutil.rmtree, work, ignore_errors=True)
        json_path = work / "readback.json"
        md_path = work / "handover.md"

        def run(*extra):
            return subprocess.run(
                [sys.executable, "-m", "app", "--db", str(self.database),
                 "handover", *extra],
                cwd=REPO_ROOT, capture_output=True, text=True, timeout=90,
            )

        first = run("--rebuild", "--json", str(json_path), "--markdown", str(md_path))
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertTrue(json_path.exists() and md_path.exists())
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        self.assertTrue(payload["anchors_all_match"])
        self.assertTrue(payload["performance"]["passed"])
        self.assertTrue(payload["concurrency"]["invariants_held"])
        markdown = md_path.read_text(encoding="utf-8")
        for token in ("新版目录观察交班", "东门", "西门", "南门", "82.0%", "55.0%",
                      "10.0%", "30.0%", "达标"):
            self.assertIn(token, markdown)

        # 不带 --rebuild 的只读复跑：同一台账再次回算，产物可覆盖生成且仍达标。
        second = run("--json", str(json_path), "--markdown", str(md_path), "--no-drill")
        self.assertEqual(second.returncode, 0, second.stderr)
        reread = json.loads(json_path.read_text(encoding="utf-8"))
        self.assertEqual(reread["scope"]["total_exposures"], SCENARIO["total_exposures"])
        self.assertTrue(reread["performance"]["passed"])

        # 全新库且不带 --rebuild：CLI 主流程已初始化空 schema，handover 应自动建账。
        fresh_db = work / "fresh-handover.sqlite3"
        fresh_json = work / "fresh.json"
        fresh_md = work / "fresh.md"
        boot = subprocess.run(
            [sys.executable, "-m", "app", "--db", str(fresh_db), "handover",
             "--no-drill", "--json", str(fresh_json), "--markdown", str(fresh_md)],
            cwd=REPO_ROOT, capture_output=True, text=True, timeout=90,
        )
        self.assertEqual(boot.returncode, 0, boot.stderr)
        boot_payload = json.loads(fresh_json.read_text(encoding="utf-8"))
        self.assertTrue(boot_payload["anchors_all_match"])
        self.assertTrue(fresh_md.exists())
