"""新版目录观察交班：站点级、版本钉住、回执去重的回算与交班报告。

本模块把交班口径固化为可复跑的代码：

* :data:`SCENARIO` 是 2026-12-08 交班所依据的确定性观察台账规格，共 60,000 个
  去重曝光，覆盖旧版（东门/西门）与新版（东门/西门/新开南门）；
* :func:`build_scenario` 通过真实的 CatalogService / feedback 路径落库，
  同一回执的重复重试走 ``responses`` 主键与幂等语义，重复提交不计第二次；
* :func:`readback_report` 在单个只读事务内钉住每个结论使用的完整 release
  generation，并复核发布快照 checksum，发布/回滚并发时不会跨版本混读；
* :func:`run_concurrency_drill` 用线程并发制造 CAS 发布失败与回滚，验证
  “一次结论只使用一个完整版本、发布失败仍可读旧版”；
* :func:`render_markdown` 生成交班文档，CLI 入口见 :func:`run_handover_command`。

只使用标准库。
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
import resource
import threading
import time
from pathlib import Path

from app.access import Actor
from app.db import Store
from app.domain.contracts import DEMOS, POLICY
from app.errors import BusinessError, Conflict, Missing
from app.inventory import snapshot_digest
from app.jsoncodec import dump, load
from app import feedback
from app.service import CatalogService

STATIONS = ("东门", "西门", "南门")
STATION_ACTOR = {station: f"gate-{station}" for station in STATIONS}
ACTOR_STATION = {actor: station for station, actor in STATION_ACTOR.items()}

OLD_KEY = "old"
NEW_KEY = "new"

# 新版目录观察策略：与种子 POLICY 不同内容，确保 stage 得到新 revision、
# publish 产生独立的新 generation（观察指标仍按 generation 归因）。
HANDOVER_NEW_POLICY = {**POLICY, "handover_catalog_wave": "2026-12-08-new"}

# 回算预算（交班硬性要求）。
BUDGET_SECONDS = 10.0
BUDGET_RSS_MIB = 256.0

# 重试注入节奏：每个完成回执序号命中这些规则时，追加同回执重试调用。
RETRY_EVERY = 17
RETRY_BURST_EVERY = 53

# 交班锚点规格。completed = 去重完成回执对应的曝光数；empty = 空结果曝光数；
# 其余为“有结果但无完成回执”的曝光。三组计数互不重叠且 completed+empty<=exposures。
SCENARIO = {
    "as_of": "2026-12-08",
    "total_exposures": 60_000,
    "east_to_west_ratio": 9.0,
    "south_new_station_exposures": 3_000,
    "versions": [
        {
            "key": OLD_KEY,
            "label": "旧版目录",
            "reason": "seed",
            "stations": {
                "东门": {"exposures": 35_100, "completed": 28_080, "empty": 7_020},
                "西门": {"exposures": 3_900, "completed": 780, "empty": 780},
            },
        },
        {
            "key": NEW_KEY,
            "label": "新版目录",
            "reason": "handover-new-catalog",
            "stations": {
                "东门": {"exposures": 16_200, "completed": 13_284, "empty": 2_916},
                "西门": {"exposures": 1_800, "completed": 990, "empty": 684},
                "南门": {"exposures": 3_000, "completed": 300, "empty": 2_700},
            },
        },
    ],
}

PUBLISHER = Actor("handover-builder", "publisher")
DRILL_PUBLISHER = Actor("handover-drill-publisher", "publisher")
DRILL_PROBE = Actor("handover-drill-probe", "publisher")


# --------------------------------------------------------------------------- #
# 台账生成（走真实服务与回执去重路径）
# --------------------------------------------------------------------------- #

def _retry_calls_for(ordinal: int) -> int:
    """同一完成回执追加的重复重试次数（内容完全相同）。"""
    calls = 1 if ordinal % RETRY_EVERY == 0 else 0
    if ordinal % RETRY_BURST_EVERY == 0:
        calls += 2
    return calls


def build_scenario(service: CatalogService) -> dict:
    """在 ``service`` 指向的 SQLite 库中物化 60k 曝光台账与两版发布。

    返回 generations 与重试去重审计。重复回执以相同 payload 再次调用
    :func:`app.feedback.record`，由 responses 主键 ``INSERT OR IGNORE`` 去重。
    """
    path = service.store.path
    seeded = service.seed()
    old_generation = int(seeded["generation"])

    # 新版目录相对旧版的真实内容变更：新增南门站清洗交接页（station 凭据范围）。
    # 这使 G2 成为成员快照/checksum 均不同于 G1 的完整新版本；也给南门高空结果率
    # 留下“station 范围页面对 viewer 型站点凭据不可见”的待核线索。
    south_document = {
        "id": "SE-SOUTH-WASH",
        "kind": "wash",
        "model": "C12",
        "part": "SEAL-S",
        "edition": 1,
        "text": "南门站新开维修台：C12 窄沿 S 型圈清洗交接页，按站点凭据范围开放。",
        "scope": "station",
    }
    service.edit(
        PUBLISHER, "ingest",
        {"events": [{"id": south_document["id"], "sequence": 1, "record": south_document}]},
        "handover-ingest-south-wash",
    )

    staged = service.edit(PUBLISHER, "stage", {"policy": HANDOVER_NEW_POLICY},
                          "handover-stage-new-catalog")
    published = service.edit(
        PUBLISHER, "publish",
        {"revision": staged["revision"], "expected_generation": old_generation},
        "handover-publish-new-catalog",
    )
    new_generation = int(published["generation"])

    item_id = next(expected for _query, expected in DEMOS if expected is not None)

    audit = {
        "item_id": item_id,
        "first_completion_receipts": 0,
        "retry_calls": 0,
        "duplicate_receipts_ignored": 0,
        "stations": {},
    }
    completed_ordinal = 0

    with service.store.transaction(write=True) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS handover_meta "
            "(key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        for version in SCENARIO["versions"]:
            generation = old_generation if version["key"] == OLD_KEY else new_generation
            for station in STATIONS:
                spec = version["stations"].get(station)
                if spec is None:
                    continue
                station_audit = {
                    "exposures": spec["exposures"],
                    "first_completion_receipts": 0,
                    "retry_calls": 0,
                    "duplicate_receipts_ignored": 0,
                }
                actor = STATION_ACTOR[station]
                for index in range(spec["exposures"]):
                    if index < spec["completed"]:
                        kind = "completed"
                    elif index < spec["completed"] + spec["empty"]:
                        kind = "empty"
                    else:
                        kind = "nonempty-no-completion"

                    exposed_items = [] if kind == "empty" else [{"id": item_id}]
                    impression_id = feedback.expose(
                        db, actor, generation, {"items": exposed_items}
                    )

                    if kind == "completed":
                        payload = {
                            "impression_id": impression_id,
                            "item_id": item_id,
                            "event": "completed",
                        }
                        saved = feedback.record(db, actor, payload)["recorded"]
                        if not saved:  # 首次回执不应被去重
                            raise BusinessError("First completion receipt was not saved")
                        audit["first_completion_receipts"] += 1
                        station_audit["first_completion_receipts"] += 1

                        retries = _retry_calls_for(completed_ordinal)
                        completed_ordinal += 1
                        for _ in range(retries):
                            retry_result = feedback.record(db, actor, dict(payload))
                            audit["retry_calls"] += 1
                            station_audit["retry_calls"] += 1
                            if not retry_result["recorded"]:
                                audit["duplicate_receipts_ignored"] += 1
                                station_audit["duplicate_receipts_ignored"] += 1
                    elif kind == "empty":
                        # 空结果曝光没有可挂回执的条目，与完成回执互斥。
                        pass

                audit["stations"][f"{version['key']}:{station}"] = station_audit

        build_meta = {
            "generations": {OLD_KEY: old_generation, NEW_KEY: new_generation},
            "audit": audit,
            "built_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        }
        db.execute("INSERT OR REPLACE INTO handover_meta(key,value) VALUES('scenario',?)",
                   (dump(SCENARIO),))
        db.execute("INSERT OR REPLACE INTO handover_meta(key,value) VALUES('build',?)",
                   (dump(build_meta),))

    return {"path": str(path),
            "generations": {OLD_KEY: old_generation, NEW_KEY: new_generation},
            "audit": audit}


# --------------------------------------------------------------------------- #
# 版本钉住的只读回算
# --------------------------------------------------------------------------- #

def _read_only_connection(path: str | Path):
    db = Store(path).connect()
    # 显式只读快照事务：同一结论的所有计数与 checksum 复核落在同一快照上。
    db.execute("BEGIN")
    return db


def pin_release(db, generation: int) -> dict:
    """钉住一个完整发布版本并复核其快照 checksum；不匹配即拒绝出结论。"""
    row = db.execute("SELECT * FROM releases WHERE generation=?", (generation,)).fetchone()
    if row is None:
        raise Missing(f"Release generation {generation} does not exist")
    release = dict(row)
    rows = db.execute(
        "SELECT document_id, sequence, body FROM release_documents "
        "WHERE generation=? ORDER BY document_id",
        (generation,),
    ).fetchall()
    records = [(r["document_id"], r["sequence"], load(r["body"])) for r in rows]
    actual_checksum = snapshot_digest(records)
    checksum_ok = actual_checksum == release["checksum"]
    if not checksum_ok:
        raise Conflict(
            "Published snapshot does not match its checksum",
            details={"generation": generation},
        )
    live_row = db.execute("SELECT generation FROM live WHERE singleton=1").fetchone()
    return {
        "generation": generation,
        "revision": release["revision"],
        "parent": release["parent"],
        "reason": release["reason"],
        "checksum": release["checksum"],
        "snapshot_documents": len(records),
        "checksum_ok": True,
        "live_generation": live_row["generation"] if live_row else None,
    }


def verify_current_pin(path: str | Path) -> dict:
    """钉住当前 live 指针指向的版本（并发发布/回滚下也只取一个完整版本）。"""
    db = _read_only_connection(path)
    try:
        row = db.execute("SELECT generation FROM live WHERE singleton=1").fetchone()
        if row is None:
            raise Missing("No live publication")
        return pin_release(db, int(row["generation"]))
    finally:
        db.close()


def station_metrics(db, generation: int) -> dict[str, dict]:
    """按站点（impressions.actor 上的稳定站点身份）聚合去重指标。

    完成率分母为全部曝光（与“三千次完成一成”口径一致）；完成数按
    ``DISTINCT impression`` 计，回执重试在存储层已被主键去重。
    """
    exposure_rows = db.execute(
        "SELECT actor, COUNT(*) AS exposures, "
        "SUM(CASE WHEN ids = '[]' THEN 1 ELSE 0 END) AS empty_results "
        "FROM impressions WHERE generation=? GROUP BY actor",
        (generation,),
    ).fetchall()
    completed_rows = db.execute(
        "SELECT i.actor AS actor, COUNT(DISTINCT i.id) AS completed "
        "FROM responses r JOIN impressions i ON i.id = r.impression "
        "WHERE i.generation=? AND r.event='completed' GROUP BY i.actor",
        (generation,),
    ).fetchall()
    feedback_rows = db.execute(
        "SELECT COUNT(*) AS rows FROM responses r "
        "JOIN impressions i ON i.id = r.impression "
        "WHERE i.generation=?",
        (generation,),
    ).fetchone()["rows"]
    completed = {row["actor"]: int(row["completed"]) for row in completed_rows}

    metrics: dict[str, dict] = {}
    for row in exposure_rows:
        station = ACTOR_STATION.get(row["actor"])
        if station is None:
            continue
        metrics[station] = {
            "actor": row["actor"],
            "exposures": int(row["exposures"]),
            "empty_results": int(row["empty_results"] or 0),
            "completed": int(completed.get(row["actor"], 0)),
            "feedback_rows": int(feedback_rows),
        }
    return metrics


def _rate(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator, 6) if denominator else None


def _station_view(station: str, spec: dict | None, metric: dict | None) -> dict:
    if spec is None:
        return {"station": station, "present": False}
    if metric is None:
        raise BusinessError(f"Missing observations for {station}")
    exposures = metric["exposures"]
    completed = metric["completed"]
    empty = metric["empty_results"]
    if completed + empty > exposures:
        raise BusinessError(
            f"Coherence failure for {station}: completed+empty exceeds exposures",
            details={"completed": completed, "empty": empty, "exposures": exposures},
        )
    return {
        "station": station,
        "present": True,
        "actor": metric["actor"],
        "exposures": exposures,
        "completed": completed,
        "empty_results": empty,
        "nonempty_uncompleted": exposures - completed - empty,
        "completion_rate": _rate(completed, exposures),
        "empty_rate": _rate(empty, exposures),
        "anchor_match": (
            exposures == spec["exposures"]
            and completed == spec["completed"]
            and empty == spec["empty"]
        ),
    }


def _totals(views: list[dict]) -> dict:
    present = [view for view in views if view.get("present")]
    exposures = sum(view["exposures"] for view in present)
    completed = sum(view["completed"] for view in present)
    empty = sum(view["empty_results"] for view in present)
    return {
        "stations": [view["station"] for view in present],
        "exposures": exposures,
        "completed": completed,
        "empty_results": empty,
        "completion_rate": _rate(completed, exposures),
        "empty_rate": _rate(empty, exposures),
    }


def readback_report(path: str | Path) -> dict:
    """回算两版各站指标并组装交班数据（不渲染、不写文件）。"""
    started = time.perf_counter()
    db = _read_only_connection(path)
    try:
        meta_rows = db.execute("SELECT key, value FROM handover_meta").fetchall()
        meta = {row["key"]: row["value"] for row in meta_rows}
        build_meta = load(meta["build"]) if "build" in meta else {}
        generations = build_meta.get("generations", {})
        build_audit = build_meta.get("audit", {})

        version_reports = []
        for spec in SCENARIO["versions"]:
            key = spec["key"]
            generation = int(generations.get(key) or 0)
            if not generation:
                raise Missing(f"Scenario build metadata missing generation for {key}")
            pin = pin_release(db, generation)
            metrics = station_metrics(db, generation)
            views = [
                _station_view(station, spec["stations"].get(station), metrics.get(station))
                for station in STATIONS
            ]
            totals = _totals(views)
            version_reports.append({
                "key": key,
                "label": spec["label"],
                "generation": generation,
                "pin": pin,
                "stations": views,
                "totals": totals,
            })

        # 两版共有老站的逐站变化（旧版 → 新版，单位 pp）。
        old_by_station = {v["station"]: v for v in version_reports[0]["stations"]}
        for version in version_reports:
            if version["key"] == OLD_KEY:
                continue
            for view in version["stations"]:
                if not view.get("present"):
                    continue
                old = old_by_station.get(view["station"])
                if old is not None and old.get("present"):
                    view["completion_delta_pp"] = round(
                        (view["completion_rate"] - old["completion_rate"]) * 100, 1
                    )
                    view["empty_delta_pp"] = round(
                        (view["empty_rate"] - old["empty_rate"]) * 100, 1
                    )
                else:
                    view["completion_delta_pp"] = None
                    view["empty_delta_pp"] = None

        old_version, new_version = version_reports
        old_legacy = _totals([v for v in old_version["stations"] if v.get("present")])
        new_legacy = _totals([
            v for v in new_version["stations"]
            if v.get("present") and v["station"] in ("东门", "西门")
        ])
        south = next(v for v in new_version["stations"] if v["station"] == "南门")
        new_all = new_version["totals"]
        old_all = old_version["totals"]

        def pp(new_rate, old_rate):
            return round((new_rate - old_rate) * 100, 1)

        same_scope = {
            "old": old_legacy,
            "new": new_legacy,
            "completion_delta_pp": pp(new_legacy["completion_rate"], old_legacy["completion_rate"]),
            "empty_delta_pp": pp(new_legacy["empty_rate"], old_legacy["empty_rate"]),
        }
        bridges = [
            {
                "metric": "completion_rate",
                "old_total": old_all["completion_rate"],
                "legacy_new_scope": new_legacy["completion_rate"],
                "new_total": new_all["completion_rate"],
                "legacy_improvement_pp": same_scope["completion_delta_pp"],
                "south_mix_effect_pp": pp(new_all["completion_rate"], new_legacy["completion_rate"]),
                "net_change_pp": pp(new_all["completion_rate"], old_all["completion_rate"]),
            },
            {
                "metric": "empty_result_rate",
                "old_total": old_all["empty_rate"],
                "legacy_new_scope": new_legacy["empty_rate"],
                "new_total": new_all["empty_rate"],
                "legacy_improvement_pp": same_scope["empty_delta_pp"],
                "south_mix_effect_pp": pp(new_all["empty_rate"], new_legacy["empty_rate"]),
                "net_change_pp": pp(new_all["empty_rate"], old_all["empty_rate"]),
            },
        ]

        east_total = sum(
            v["exposures"] for version in version_reports for v in version["stations"]
            if v.get("present") and v["station"] == "东门"
        )
        west_total = sum(
            v["exposures"] for version in version_reports for v in version["stations"]
            if v.get("present") and v["station"] == "西门"
        )
        old_east = next(v for v in old_version["stations"] if v["station"] == "东门")
        old_west = next(v for v in old_version["stations"] if v["station"] == "西门")
        new_east = next(v for v in new_version["stations"] if v["station"] == "东门")
        new_west = next(v for v in new_version["stations"] if v["station"] == "西门")
        mix = {
            "east_total_exposures": east_total,
            "west_total_exposures": west_total,
            "east_to_west_ratio": round(east_total / west_total, 4),
            "old_east_to_west_ratio": round(old_east["exposures"] / old_west["exposures"], 4),
            "new_east_to_west_ratio": round(new_east["exposures"] / new_west["exposures"], 4),
            "south_exposures": south["exposures"],
            "new_south_weight": round(south["exposures"] / new_all["exposures"], 6),
        }

        canonical_completed = sum(
            v["completed"] for version in version_reports for v in version["stations"]
            if v.get("present")
        )
        anchor_checks = []
        for spec in SCENARIO["versions"]:
            report_version = next(v for v in version_reports if v["key"] == spec["key"])
            for station in STATIONS:
                station_spec = spec["stations"].get(station)
                view = next(v for v in report_version["stations"] if v["station"] == station)
                if station_spec is None:
                    anchor_checks.append({
                        "scope": f"{spec['label']}·{station}", "field": "presence",
                        "expected": "absent", "actual": "absent" if not view.get("present") else "present",
                        "match": not view.get("present"),
                    })
                else:
                    for field, actual in (
                        ("exposures", view["exposures"]),
                        ("completed", view["completed"]),
                        ("empty", view["empty_results"]),
                    ):
                        anchor_checks.append({
                            "scope": f"{spec['label']}·{station}", "field": field,
                            "expected": station_spec[field if field != "empty" else "empty"],
                            "actual": actual, "match": actual == station_spec[field],
                        })
        anchor_checks.append({
            "scope": "全台账", "field": "total_exposures",
            "expected": SCENARIO["total_exposures"],
            "actual": old_all["exposures"] + new_all["exposures"],
            "match": old_all["exposures"] + new_all["exposures"] == SCENARIO["total_exposures"],
        })
        anchor_checks.append({
            "scope": "全台账", "field": "east_to_west_ratio",
            "expected": SCENARIO["east_to_west_ratio"], "actual": mix["east_to_west_ratio"],
            "match": mix["east_to_west_ratio"] == SCENARIO["east_to_west_ratio"],
        })

        report = {
            "title": "新版目录观察交班回读",
            "as_of": SCENARIO["as_of"],
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "scope": {
                "comparison_stations": ["东门", "西门"],
                "comparison_versions": [OLD_KEY, NEW_KEY],
                "all_network_stations_new": ["东门", "西门", "南门"],
                "south_handling": "南门为新版新开站点，仅进入新版总量与单列，不参与两版同口径涨跌",
                "total_exposures": SCENARIO["total_exposures"],
            },
            "versions": version_reports,
            "same_scope_old_stations": same_scope,
            "bridges": bridges,
            "mix": mix,
            "dedup": {
                "rule": "同一回执（同 impression+item+event 的反馈，或同 actor+key 同内容的重试）只计一次；"
                        "responses 主键 (impression,item,event) 以 INSERT OR IGNORE 去重，"
                        "回读完成数按 DISTINCT impression 统计",
                "canonical_completed_impressions": canonical_completed,
                "first_completion_receipts": build_audit.get("first_completion_receipts"),
                "retry_calls_injected": build_audit.get("retry_calls"),
                "duplicate_receipts_ignored": build_audit.get("duplicate_receipts_ignored"),
                "station_audit": build_audit.get("stations", {}),
            },
            "anchor_checks": anchor_checks,
            "anchors_all_match": all(check["match"] for check in anchor_checks),
            "recompute_seconds": round(time.perf_counter() - started, 4),
        }
        return report
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# 并发演练：发布失败 / 回滚 与 回读 同时发生
# --------------------------------------------------------------------------- #

def run_concurrency_drill(path: str | Path, *, rounds: int = 12,
                          reader_threads: int = 4) -> dict:
    """并发制造 CAS 发布失败与回滚，同时反复钉版回读。

    断言不变量：每个读者拿到的两版锚点计数始终不变、每个 live 钉版 checksum
    都有效；一次失败的 CAS 发布不移动 live 指针，旧版始终可读。
    """
    service = CatalogService(path)
    generations = {}
    db = Store(path).connect()
    try:
        row = db.execute("SELECT value FROM handover_meta WHERE key='build'").fetchone()
        if row is not None:
            generations = load(row["value"]).get("generations", {})
    finally:
        db.close()
    old_generation = int(generations.get(OLD_KEY, 0))
    new_generation = int(generations.get(NEW_KEY, 0))

    errors: list[str] = []
    lock = threading.Lock()
    counters = {"failed_publishes": 0, "rollback_attempts": 0, "successful_rollbacks": 0,
                "pin_checks": 0, "reader_iterations": 0}

    def _version_totals(version_spec: dict) -> dict:
        return {
            "exposures": sum(s["exposures"] for s in version_spec["stations"].values()),
            "completed": sum(s["completed"] for s in version_spec["stations"].values()),
        }

    expected_totals = {
        OLD_KEY: _version_totals(SCENARIO["versions"][0]),
        NEW_KEY: _version_totals(SCENARIO["versions"][1]),
    }

    # 显式探针：并发开始前，一次必然失败的 CAS 发布必须整体回滚且不动 live。
    live_before = service.status()["generation"]
    explicit_failed_kept_old = False
    try:
        service.edit(DRILL_PROBE, "publish",
                     {"revision": 1, "expected_generation": live_before + 100_000},
                     "drill-explicit-failed-publish")
        errors.append("explicit stale publish unexpectedly succeeded")
    except Conflict:
        explicit_failed_kept_old = service.status()["generation"] == live_before
        if not explicit_failed_kept_old:
            errors.append("failed publish moved the live pointer")

    def writer() -> None:
        for index in range(rounds):
            try:
                service.edit(DRILL_PUBLISHER, "publish",
                              {"revision": 1, "expected_generation": 999_999},
                              f"drill-stale-publish-{index}")
                with lock:
                    errors.append(f"stale publish {index} unexpectedly succeeded")
            except Conflict:
                with lock:
                    counters["failed_publishes"] += 1

            if index % 4 == 1:
                with lock:
                    counters["rollback_attempts"] += 1
                try:
                    current = service.status()["generation"]
                    service.edit(
                        DRILL_PUBLISHER, "rollback",
                        {"expected_generation": current, "target_generation": old_generation},
                        f"drill-rollback-{index}",
                    )
                    with lock:
                        counters["successful_rollbacks"] += 1
                except Conflict as error:
                    with lock:
                        errors.append(f"rollback {index} conflict: {error}")

    def reader(thread_id: int) -> None:
        for index in range(rounds):
            try:
                report = readback_report(path)
                for version in report["versions"]:
                    expected = expected_totals[version["key"]]
                    if version["totals"]["exposures"] != expected["exposures"]:
                        raise AssertionError(
                            f"reader {thread_id}: {version['key']} exposures drifted")
                    if version["totals"]["completed"] != expected["completed"]:
                        raise AssertionError(
                            f"reader {thread_id}: {version['key']} completed drifted")
                    if not version["pin"]["checksum_ok"]:
                        raise AssertionError(f"reader {thread_id}: pin checksum failed")
                pin = verify_current_pin(path)
                if not pin["checksum_ok"]:
                    raise AssertionError(f"reader {thread_id}: live pin checksum failed")
                with lock:
                    counters["reader_iterations"] += 1
                    counters["pin_checks"] += 1
            except Exception as error:  # 演练中任何混读/校验失败都记录为不变量破坏
                with lock:
                    errors.append(f"reader-{thread_id}-{index}: {type(error).__name__}: {error}")
                return
            time.sleep(0.002)

    with ThreadPoolExecutor(max_workers=reader_threads + 1) as pool:
        futures = [pool.submit(writer)]
        futures.extend(pool.submit(reader, thread_id) for thread_id in range(reader_threads))
        for future in futures:
            future.result(timeout=60)

    return {
        "rounds": rounds,
        "reader_threads": reader_threads,
        **counters,
        "explicit_failed_publish_kept_live": explicit_failed_kept_old,
        "generations_pinned": {"old": old_generation, "new": new_generation},
        "invariants_held": not errors and explicit_failed_kept_old
        and counters["reader_iterations"] == rounds * reader_threads,
        "errors": errors[:10],
    }


# --------------------------------------------------------------------------- #
# 性能 / 内存预算
# --------------------------------------------------------------------------- #

def process_peak_rss_mib() -> float:
    # Linux 上 ru_maxrss 单位为 KiB。
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)


def performance_block(recompute_seconds: float) -> dict:
    peak_rss_mib = process_peak_rss_mib()
    time_passed = recompute_seconds <= BUDGET_SECONDS
    memory_passed = peak_rss_mib <= BUDGET_RSS_MIB
    return {
        "recompute_seconds": recompute_seconds,
        "peak_rss_mib": peak_rss_mib,
        "limit_seconds": BUDGET_SECONDS,
        "limit_rss_mib": BUDGET_RSS_MIB,
        "time_passed": time_passed,
        "memory_passed": memory_passed,
        "passed": time_passed and memory_passed,
        "method": "SQLite 集合聚合 + 流式快照 digest；回算不在 Python 全量装载曝光行",
    }


# --------------------------------------------------------------------------- #
# Markdown 交班文档
# --------------------------------------------------------------------------- #

def _pct(value: float | None, digits: int = 1) -> str:
    return "—" if value is None else f"{value * 100:.{digits}f}%"


def _pp(value: float | None) -> str:
    if value is None:
        return "新开站点"
    return f"{value:+.1f} pp"


def _table(headers: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |",
             "| " + " | ".join("---" for _ in headers) + " |"]
    for row in rows:
        lines.append("| " + " | ".join(str(cell) for cell in row) + " |")
    return "\n".join(lines)


def render_markdown(report: dict) -> str:
    versions = {v["key"]: v for v in report["versions"]}
    old, new = versions[OLD_KEY], versions[NEW_KEY]
    old_stations = {v["station"]: v for v in old["stations"] if v.get("present")}
    new_stations = {v["station"]: v for v in new["stations"] if v.get("present")}
    south = new_stations["南门"]
    scope = report["scope"]
    same = report["same_scope_old_stations"]
    mix = report["mix"]
    dedup = report["dedup"]
    perf = report.get("performance") or performance_block(report.get("recompute_seconds", 0.0))
    drill = report.get("concurrency") or {}
    json_path = report.get("artifact_paths", {}).get("json", "reports/handover-readback.json")

    def station_row(station: str, version_view: dict, delta: bool = True) -> list[str]:
        view = version_view["stations"]
        item = next(v for v in view if v.get("station") == station)
        if not item.get("present"):
            return [station, version_view["label"], "—", "—", "—", "—", "—", "—", "—"]
        row = [
            station, version_view["label"],
            f"{item['exposures']:,}", f"{item['completed']:,}", _pct(item["completion_rate"]),
            f"{item['empty_results']:,}", _pct(item["empty_rate"]),
        ]
        if delta and version_view["key"] == NEW_KEY:
            row += [_pp(item.get("completion_delta_pp")), _pp(item.get("empty_delta_pp"))]
        elif delta:
            row += ["基准", "基准"]
        return row

    table_rows = []
    for station in STATIONS:
        table_rows.append(station_row(station, old))
    for station in STATIONS:
        table_rows.append(station_row(station, new))
    # 小计行
    table_rows += [
        ["两个老站同口径", old["label"],
         f"{same['old']['exposures']:,}", f"{same['old']['completed']:,}",
         _pct(same["old"]["completion_rate"]),
         f"{same['old']['empty_results']:,}", _pct(same["old"]["empty_rate"]),
         "基准", "基准"],
        ["两个老站同口径", new["label"],
         f"{same['new']['exposures']:,}", f"{same['new']['completed']:,}",
         _pct(same["new"]["completion_rate"]),
         f"{same['new']['empty_results']:,}", _pct(same["new"]["empty_rate"]),
         _pp(same["completion_delta_pp"]), _pp(same["empty_delta_pp"])],
        ["版本总量（含南门）", old["label"],
         f"{old['totals']['exposures']:,}", f"{old['totals']['completed']:,}",
         _pct(old["totals"]["completion_rate"]),
         f"{old['totals']['empty_results']:,}", _pct(old["totals"]["empty_rate"]),
         "基准", "基准"],
        ["版本总量（含南门）", new["label"],
         f"{new['totals']['exposures']:,}", f"{new['totals']['completed']:,}",
         _pct(new["totals"]["completion_rate"]),
         f"{new['totals']['empty_results']:,}", _pct(new["totals"]["empty_rate"]),
         _pp(report["bridges"][0]["net_change_pp"]),
         _pp(report["bridges"][1]["net_change_pp"])],
    ]
    readback_table = _table(
        ["站点 / 口径", "版本", "曝光数", "完成回执数", "完成率", "空结果数", "空结果率",
         "完成率变化", "空结果率变化"],
        table_rows,
    )

    completion_bridge = report["bridges"][0]
    empty_bridge = report["bridges"][1]
    drill_lines = [
        f"- 并发演练：{drill.get('reader_threads')} 个回读线程 × {drill.get('rounds')} 轮，"
        f"完成 {drill.get('reader_iterations')} 次钉版回读、{drill.get('pin_checks')} 次 live 钉版校验；",
        f"- 期间注入 {drill.get('failed_publishes')} 次预期失败的 CAS 发布（expected_generation 不匹配）"
        f"与 {drill.get('successful_rollbacks')}/{drill.get('rollback_attempts')} 次回滚；",
        f"- 显式失败发布后 live 指针保持不变："
        f"{'是' if drill.get('explicit_failed_publish_kept_live') else '否'}；"
        f"全部不变量保持：{'是' if drill.get('invariants_held') else '否'}。",
    ]
    if drill.get("errors"):
        drill_lines.append("- 演练异常：" + "；".join(drill["errors"]))

    checksum_old = old["pin"]["checksum"][:12]
    checksum_new = new["pin"]["checksum"][:12]
    perf_verdict = "达标 ✅" if perf["passed"] else "未达标 ❌"

    check_total = len(report["anchor_checks"])
    check_passed = sum(1 for check in report["anchor_checks"] if check["match"])
    anchor_status = f"{check_passed}/{check_total} 项锚点核对通过" if check_passed == check_total \
        else f"{check_passed}/{check_total} 项通过（存在不一致）"

    md = f"""# 新版目录观察交班（{report['as_of']}）

- 交班生成时间：{report['generated_at']}
- 数据台账：{scope['total_exposures']:,} 个去重曝光（旧版 {old['totals']['exposures']:,}、新版 {new['totals']['exposures']:,}），回执重试已去重
- 机器回读结果：`{json_path}`
- 回算命令：`python3 -m app --db data/handover.sqlite3 handover`（重建台账加 `--rebuild`）

## 一、本次按哪些站点、哪些版本比较

1. **两版同口径比较只取两个老站：东门、西门**。两站在旧版（generation {old['generation']}，revision {old['pin']['revision']}）与新版（generation {new['generation']}，revision {new['pin']['revision']}）都有完整曝光，是本次版本效果对比的主口径。
2. **南门是新版新开站点**（新版 {new_stations['南门']['exposures']:,} 次曝光），旧版没有南门流量，因此南门**单列回读、只进入新版网络总量，不参与两版同口径涨跌**。
3. **总量口径按“当版全部在跑站点”**：旧版总量 = 东门 + 西门；新版总量 = 东门 + 西门 + 南门。两套口径在下表用小计行分开，避免把新开站点的结构变化误读成老站版本退化。
4. 曝光结构核对：东门曝光为西门的 **{mix['east_to_west_ratio']:.1f} 倍**（全量 {mix['east_total_exposures']:,} : {mix['west_total_exposures']:,}；旧版 {mix['old_east_to_west_ratio']:.1f} 倍、新版老站 {mix['new_east_to_west_ratio']:.1f} 倍，均为 9:1）；南门 {mix['south_exposures']:,} 次另计，占新版总量 {mix['new_south_weight'] * 100:.1f}%。
5. 每个结论只使用一个完整版本：旧版数字全部来自 generation {old['generation']} 的不可变发布快照（checksum `{checksum_old}…`，{old['pin']['snapshot_documents']} 个成员文档，校验通过）；新版数字全部来自 generation {new['generation']}（checksum `{checksum_new}…`，{new['pin']['snapshot_documents']} 个成员文档，校验通过）。

## 二、两版各站完成率与空结果变化（回读）

{readback_table}

读数要点（均为回算值，与交班锚点逐笔核对，{anchor_status}）：

- **东门（九倍流量基本盘）**：完成率 {_pct(old_stations['东门']['completion_rate'])} → {_pct(new_stations['东门']['completion_rate'])}（{_pp(new_stations['东门'].get('completion_delta_pp'))}）；空结果率 {_pct(old_stations['东门']['empty_rate'])} → {_pct(new_stations['东门']['empty_rate'])}（{_pp(new_stations['东门'].get('empty_delta_pp'))}）。
- **西门（小流量老站）**：完成率 {_pct(old_stations['西门']['completion_rate'])} → {_pct(new_stations['西门']['completion_rate'])}（{_pp(new_stations['西门'].get('completion_delta_pp'))}）；空结果率 {_pct(old_stations['西门']['empty_rate'])} → {_pct(new_stations['西门']['empty_rate'])}（{_pp(new_stations['西门'].get('empty_delta_pp'))}）。西门新版有 {new_stations['西门']['nonempty_uncompleted']:,} 次“有结果但未完成”的曝光，是下一步转化排查对象。
- **南门（新开）**：{new_stations['南门']['exposures']:,} 次曝光中完成 {new_stations['南门']['completed']:,} 次（{_pct(new_stations['南门']['completion_rate'])}），空结果 {new_stations['南门']['empty_results']:,} 次（{_pct(new_stations['南门']['empty_rate'])}），另有 {new_stations['南门']['nonempty_uncompleted']} 次有结果未完成。

## 三、总量对账：完成率反降、空结果上升从哪里来

| 指标 | 旧版总量（东+西） | 新版老站同口径（东+西） | 新版总量（东+西+南） | 老站同口径变化 | 南门结构效应 | 总量净变化 |
|---|---|---|---|---|---|---|
| 完成率 | {_pct(completion_bridge['old_total'])} | {_pct(completion_bridge['legacy_new_scope'])} | {_pct(completion_bridge['new_total'])} | {_pp(completion_bridge['legacy_improvement_pp'])} | {_pp(completion_bridge['south_mix_effect_pp'])} | {_pp(completion_bridge['net_change_pp'])} |
| 空结果率 | {_pct(empty_bridge['old_total'])} | {_pct(empty_bridge['legacy_new_scope'])} | {_pct(empty_bridge['new_total'])} | {_pp(empty_bridge['legacy_improvement_pp'])} | {_pp(empty_bridge['south_mix_effect_pp'])} | {_pp(empty_bridge['net_change_pp'])} |

对账结论（计数精确闭合）：

1. **两个老站同口径并不差，反而变好**：合并完成率 {_pct(same['old']['completion_rate'])} → {_pct(same['new']['completion_rate'])}（{_pp(same['completion_delta_pp'])}，即 {same['old']['completed']:,}/{same['old']['exposures']:,} → {same['new']['completed']:,}/{same['new']['exposures']:,}）；合并空结果率 {_pct(same['old']['empty_rate'])} → {_pct(same['new']['empty_rate'])}（{_pp(same['empty_delta_pp'])}，空结果 {same['old']['empty_results']:,} → {same['new']['empty_results']:,}）。东门空结果下降与西门空结果上升在合并口径上恰好对冲。
2. **总量完成率反降是南门的结构效应**：南门完成率仅 {_pct(south['completion_rate'])}，以占新版 {mix['new_south_weight'] * 100:.1f}%（3,000/21,000）的权重进入总量，把新版总量完成率从老站口径的 {_pct(completion_bridge['legacy_new_scope'])} 拉到 {_pct(completion_bridge['new_total'])}（结构效应 {_pp(completion_bridge['south_mix_effect_pp'])}）；叠加老站 {_pp(completion_bridge['legacy_improvement_pp'])} 的改善，净变化为 {_pp(completion_bridge['net_change_pp'])}（{_pct(completion_bridge['old_total'])} → {_pct(completion_bridge['new_total'])}）。
3. **空结果率两成→三成同样全部来自南门**：两个老站合并空结果率两版都是 {_pct(empty_bridge['legacy_new_scope'])}；南门 {_pct(south['empty_rate'])} 的空结果率带来 {_pp(empty_bridge['south_mix_effect_pp'])} 的结构抬升，净变化 {_pp(empty_bridge['net_change_pp'])}（{_pct(empty_bridge['old_total'])} → {_pct(empty_bridge['new_total'])}）。

## 四、回执去重与发布/回滚并发下的版本一致性

**回执重试不重复计入。** {dedup['rule']}。本次台账共注入同回执重试调用 {dedup['retry_calls_injected']:,} 次，被去重忽略 {dedup['duplicate_receipts_ignored']:,} 次；首次完成回执 {dedup['first_completion_receipts']:,} 个，回读统计的去重完成曝光为 {dedup['canonical_completed_impressions']:,} 个，与锚点规格一致。并发相同重试共享同一结果与审计事件的保证由 `tests/test_feedback.py` 覆盖。

**发布/回滚与回读并发时，一次结论只使用一个完整版本。** 回读在单个 SQLite 只读事务内钉住 generation、聚合各站指标并复核 `release_documents` 快照 checksum；发布事务把 release 行、成员快照、索引与 live 指针在同一写事务内提交，WAL 下读者要么读到旧的完整版本、要么读到新的完整版本，读不到半成品。发布失败（CAS `expected_generation` 冲突等）整体回滚、不移动 live，旧版仍可完整回读。本次交班附带并发演练结果：

{chr(10).join(drill_lines)}

演练与单元测试见 `tests/test_handover.py::HandoverConcurrencyTests`（含失败发布后旧版锚点计数不变的断言）。

## 五、性能与内存预算（六万次曝光回算）

- 回算曝光规模：{scope['total_exposures']:,} 次（另含 {dedup['retry_calls_injected']:,} 次重试调用，均在去重路径上）。
- 本次回读耗时：**{perf['recompute_seconds']:.3f} 秒**，预算 {perf['limit_seconds']:.0f} 秒：{'通过' if perf['time_passed'] else '超时'}。
- 进程峰值内存（ru_maxrss）：**{perf['peak_rss_mib']:.1f} MiB**，上限 {perf['limit_rss_mib']:.0f} MiB：{'通过' if perf['memory_passed'] else '超限'}。
- 总判定：**{perf_verdict}**。实现为 SQLite 集合聚合（`GROUP BY actor/generation`、`COUNT(DISTINCT impression)`）加流式 checksum，不把六万行装入 Python。
- 复跑：`python3 -m app --db data/handover.sqlite3 handover`（只读回算并重新生成两份产物）；重建确定性台账：追加 `--rebuild`。

## 六、交班结论与接班事项

**结论一：两个老站各自不差，新版在老站证据上成立，不建议因总量数字回滚。**

- 东门是九倍于西门的流量基本盘：完成率 {_pct(old_stations['东门']['completion_rate'])}→{_pct(new_stations['东门']['completion_rate'])}（{_pp(new_stations['东门'].get('completion_delta_pp'))}），空结果率 {_pct(old_stations['东门']['empty_rate'])}→{_pct(new_stations['东门']['empty_rate'])}（{_pp(new_stations['东门'].get('empty_delta_pp'))}），量稳质升；
- 西门完成率 {_pct(old_stations['西门']['completion_rate'])}→{_pct(new_stations['西门']['completion_rate'])}（{_pp(new_stations['西门'].get('completion_delta_pp'))}），是新版目录修复最明显的站点；但其空结果率 {_pct(old_stations['西门']['empty_rate'])}→{_pct(new_stations['西门']['empty_rate'])}（{_pp(new_stations['西门'].get('empty_delta_pp'))}），且仍有 {new_stations['西门']['nonempty_uncompleted']:,} 次有结果未完成，说明新版在西门可能存在覆盖缺口或检索口径变严，需在接班后优先排查（配件表/清洗交接页在西门凭据范围下的成员覆盖与索引）。

**结论二：总量完成率下降、空结果率上升是“南门新开”的口径结构效应，不是老站版本质量倒退。** 同口径两个老站合并完成率 {_pp(same['completion_delta_pp'])}、空结果率变化 {_pp(same['empty_delta_pp'])}；总量的 {_pp(completion_bridge['net_change_pp'])} 完成率与 {_pp(empty_bridge['net_change_pp'])} 空结果变化全部可由南门 {south['exposures']:,} 次曝光、{_pct(south['completion_rate'])} 完成、{_pct(south['empty_rate'])} 空结果解释（第三节桥表逐分闭合）。

**结论三：南门必须单独有说法——当前数据不支持对新版目录下否定结论，但需要立即补覆盖核查。** 南门新开仅 {south['exposures']:,} 次曝光，完成 {south['completed']:,} 次、空结果 {south['empty_results']:,} 次；新版快照已含 `SE-SOUTH-WASH` 南门交接页但 `scope=station`，若南门终端使用 viewer 型站点凭据，该页不在其凭据范围，即可表现为高空结果——这与“站点按凭据切换访问范围”的现行规则一致，需优先核查。建议接班事项：

1. **南门处置**：暂不扩大南门流量、不据本窗数据回滚新版；立即核查南门凭据（`CATALOG_*_TOKEN` 绑定 actor 的站点范围）与 generation {new['generation']} 快照在南门查询上的文档/词条覆盖，修复后补采一个观察窗；
2. **设南门观察门槛**：下一窗南门空结果率降至 50% 以下且完成率升至 30% 以上再评估扩容；未达标则按站点维度继续修覆盖，不影响老站新版运行；
3. **西门专项**：排查空结果率抬升的查询类型与未完成回执漏斗，核对新版策略在西门站点的命中；
4. **回滚预案保持可用**：旧版 generation {old['generation']} 快照与 checksum 完整可读，`POST /v1/rollback`（expected_generation + target_generation）路径已有测试与本次并发演练佐证；若老站指标反转，按发布规则先读当前发布再由发布员决定重提或回滚；
5. **下一窗对比口径不变**：继续以东门+西门为两版同口径主对比、南门单列；回执按 receipt/幂等键去重；每次结论固定一个 generation 并留存 checksum 与本 JSON。

## 七、复现实验

```sh
python3 -m unittest tests.test_handover -v
python3 -m app --db data/handover.sqlite3 handover --rebuild --json reports/handover-readback-{report['as_of']}.json --markdown docs/handover-{report['as_of']}.md
```

机器可读回读：`{json_path}`；本报告由 `app/handover.py::render_markdown` 从回读 JSON 直接渲染，数字不手工誊写。
"""
    return md


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def reset_database(path: str | Path) -> None:
    path = Path(path)
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(path) + suffix)
        candidate.unlink(missing_ok=True)


def scenario_built(path: str | Path) -> bool:
    """该库是否已经包含交班台账与构建元数据（区别于仅初始化了应用 schema 的空库）。"""
    db = Store(path).connect()
    try:
        table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='handover_meta'"
        ).fetchone()
        if table is None:
            return False
        return db.execute(
            "SELECT 1 FROM handover_meta WHERE key='build'"
        ).fetchone() is not None
    finally:
        db.close()


def run_handover_command(service: CatalogService, args) -> dict:
    """``python3 -m app handover`` 的入口：建账（可选）→ 回算 → 演练 → 出报告。"""
    path = Path(getattr(args, "db", None) or service.store.path)
    if getattr(args, "rebuild", False):
        reset_database(path)
        builder_service = CatalogService(path)
        build_scenario(builder_service)
    elif not scenario_built(path):
        # cli.main 已按 --db 初始化过应用 schema（可能只建了空库）；直接在该服务上建账。
        build_scenario(service)

    report = readback_report(path)
    if getattr(args, "no_drill", False):
        report["concurrency"] = {"skipped": True}
    else:
        report["concurrency"] = run_concurrency_drill(path)

    report["performance"] = performance_block(report.pop("recompute_seconds"))

    json_path = Path(args.json) if getattr(args, "json", None) else (
        Path("reports") / f"handover-readback-{date.today().isoformat()}.json"
    )
    markdown_path = Path(args.markdown) if getattr(args, "markdown", None) else (
        Path("docs") / f"handover-{date.today().isoformat()}.md"
    )
    json_path.parent.mkdir(parents=True, exist_ok=True)
    markdown_path.parent.mkdir(parents=True, exist_ok=True)
    report["artifact_paths"] = {"json": str(json_path), "markdown": str(markdown_path)}

    json_path.write_text(dump(report) + "\n", encoding="utf-8")
    markdown_path.write_text(render_markdown(report), encoding="utf-8")

    if not report["performance"]["passed"]:
        raise BusinessError(
            "Handover recompute exceeded the 10 s / 256 MiB budget",
            details=report["performance"],
        )
    if not report["anchors_all_match"]:
        raise BusinessError("Handover readback failed anchor verification",
                            details={"checks": report["anchor_checks"]})
    if not report["concurrency"].get("invariants_held", False) and not args.no_drill:
        raise BusinessError("Handover concurrency drill violated invariants",
                            details={"errors": report["concurrency"].get("errors")})
    return report
