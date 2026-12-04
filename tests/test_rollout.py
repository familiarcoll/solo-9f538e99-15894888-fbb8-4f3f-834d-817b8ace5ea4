"""滚动更新演练自测：容量上限、就绪下限、两轮就绪、按镜像计数、换版完成条件。"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.drill import Drill, DrillConfig
from app.main import app
from app.rollout import PodFleet


# ---------------------------------------------------------------- 机群基础语义


def test_max_pods_must_cover_initial_replicas():
    with pytest.raises(ValueError, match="max_pods 至少覆盖初始副本数"):
        PodFleet("app:v1", initial_replicas=3, max_pods=2, min_ready=1)
    with pytest.raises(ValueError):
        Drill(DrillConfig(current_replicas=3, max_pods=2))


def test_new_pods_ready_after_two_rounds_and_occupy_capacity():
    fleet = PodFleet("app:v1", initial_replicas=2, max_pods=4, min_ready=2)
    r1 = fleet.reconcile(image="app:v2", target_replicas=2, order="surge_first", round_no=1)
    assert r1["created"] == [3, 4]
    assert r1["ready"] == 2 and r1["total"] == 4          # 新建的两个仍在启动、占容量
    assert fleet.tick(2) == []                             # 第 1 轮创建 -> 第 3 轮才就绪
    assert fleet.tick(3) == [3, 4]
    assert fleet.ready_count() == 4


def test_ready_floor_uses_target_when_target_is_lower():
    fleet = PodFleet("app:v1", initial_replicas=4, max_pods=6, min_ready=4)
    assert fleet.target_ready_floor(3) == 3                # min(4, 3)
    assert fleet.target_ready_floor(5) == 4                # min(4, 5)
    # 缩到 2：摘到 2 个就绪即止，而不是 4
    out = fleet.reconcile(image="app:v1", target_replicas=2, order="surge_first", round_no=1)
    assert out["ready"] == 2 and out["total"] == 2 and out["complete"]


def test_removing_ready_pods_never_goes_below_floor():
    fleet = PodFleet("app:v1", initial_replicas=3, max_pods=3, min_ready=2)
    out = fleet.reconcile(image="app:v2", target_replicas=3, order="surge_first", round_no=1)
    # 腾一个容量必须摘一个已就绪旧 Pod，摘后正好到下限 2
    assert out["deleted"] == [1] and out["ready"] == 2
    assert out["blocked_reason"] is not None               # 本轮新建未就绪，尚未换完


def test_by_image_counts_each_pod_by_its_own_image():
    fleet = PodFleet("app:v1", initial_replicas=2, max_pods=4, min_ready=2)
    fleet.reconcile(image="app:v2", target_replicas=2, order="surge_first", round_no=1)
    assert fleet.by_image() == {"app:v1": {"total": 2, "ready": 2},
                                "app:v2": {"total": 2, "ready": 0}}
    # 滚更途中再改到 v3：v2 的 Pod 已在场，各自按自身镜像计数
    fleet.tick(3)
    fleet.reconcile(image="app:v3", target_replicas=2, order="surge_first", round_no=4)
    assert set(fleet.by_image()) == {"app:v2", "app:v3"}
    assert fleet.by_image()["app:v2"] == {"total": 2, "ready": 2}
    assert fleet.by_image()["app:v3"] == {"total": 2, "ready": 0}


def test_complete_requires_effective_image_ready_and_exact_target():
    fleet = PodFleet("app:v1", initial_replicas=2, max_pods=3, min_ready=2)
    assert not fleet.is_complete("app:v2", 2)              # 镜像不对
    r1 = fleet.reconcile(image="app:v2", target_replicas=2, order="surge_first", round_no=1)
    assert r1["created"] == [3] and not r1["complete"]     # 总数=3 已到上限，新建未就绪
    assert not fleet.is_complete("app:v2", 2)              # 新建未就绪
    fleet.tick(3)
    r4 = fleet.reconcile(image="app:v2", target_replicas=2, order="surge_first", round_no=4)
    assert r4["deleted"] == [1]                            # 补建后摘旧版
    assert not fleet.is_complete("app:v2", 2)              # 第 4 轮补建的 Pod 未就绪
    fleet.tick(6)                                          # 第 4 轮创建 -> 第 6 轮就绪
    assert not fleet.is_complete("app:v2", 2)              # 还有 1 个旧镜像 Pod
    fleet.reconcile(image="app:v2", target_replicas=2, order="surge_first", round_no=7)
    assert fleet.is_complete("app:v2", 2)
    assert not fleet.is_complete("app:v2", 3)              # 数量不等于目标
    assert not fleet.is_complete("app:v1", 2)              # 镜像不对


def test_orders_are_distinguishable_when_both_actions_fit():
    # 目标 2、初始 3、上限 4、min_ready=1：surge 先建（峰值 4），scale-down 先摘（峰值 3）。
    surge = PodFleet("app:v1", initial_replicas=3, max_pods=4, min_ready=1)
    out_surge = surge.reconcile(image="app:v2", target_replicas=2,
                                order="surge_first", round_no=1)
    scale = PodFleet("app:v1", initial_replicas=3, max_pods=4, min_ready=1)
    out_scale = scale.reconcile(image="app:v2", target_replicas=2,
                                order="scale_down_first", round_no=1)
    assert out_surge["steps"][0]["action"] == "create"
    assert out_scale["steps"][0]["action"] == "delete"
    assert out_surge["round_peak"] == 4 and out_scale["round_peak"] == 3


# ---------------------------------------------------------------- 演练集成


def _run(d: Drill, rounds: int, releases: dict[int, dict] | None = None) -> None:
    releases = releases or {}
    for i in range(1, rounds + 1):
        d.advance(old_release=releases.get(i))


def test_drill_rollout_target_uses_effective_values_not_rejected_ones():
    """目标取 SSA 生效镜像/副本数；同轮被原子拒绝的发布不会成为滚更目标。"""
    d = Drill(DrillConfig(current_replicas=3, target_replicas=5, max_pods=6, min_ready=2,
                          old_exit_round=2, takeover_deadline_round=6, force_allowed=False))
    r1 = d.advance()                                        # 新端要 5，与旧端 3 冲突 -> 拒绝
    assert r1["rollout"]["target_replicas"] == 3            # 生效值仍是 3
    assert r1["rollout"]["target_image"] == "app:v1"
    assert r1["rollout"]["complete"]                      # 初始 3 个均已就绪且等于生效副本数
    assert r1["rollout"]["completed_round"] == 0

    r2 = d.advance(old_release={"image": "app:v2", "replicas": 5})
    assert r2["spec"]["replicas"] == 5 and r2["spec"]["image"] == "app:v2"
    assert r2["rollout"]["target_replicas"] == 5
    assert r2["rollout"]["target_image"] == "app:v2"
    assert r2["rollout"]["created"]                        # 目标变化后开始换版
    assert r2["rollout"]["completed_round"] is None


def test_drill_blocked_release_keeps_previous_target():
    """冲突被拒的一轮：目标沿用上一轮的生效值，已换完的状态不被误判为重新开始。"""
    d = Drill(DrillConfig(current_replicas=2, target_replicas=5, max_pods=5, min_ready=2,
                          old_exit_round=10, takeover_deadline_round=10, force_allowed=True))
    d.advance()                                             # force 接管 5，开始换版
    _run(d, 3)
    complete = d.history[-1]["rollout"]["complete"]
    r = d.advance(old_release={"image": "app:v3", "replicas": 2})  # 副本数冲突 -> 整次拒绝
    release = next(e for e in r["events"] if e["action"] == "release")
    assert release["result"] == "rejected"
    assert r["spec"] == d.history[-2]["spec"]               # 生效值未变
    assert r["rollout"]["target_replicas"] == 5
    assert r["rollout"]["target_image"] == d.history[-2]["spec"]["image"]
    assert r["rollout"]["complete"] is complete


def test_drill_mid_rollout_new_release_and_replica_change():
    """滚更中续发：仍在场的 Pod 按各自镜像计数；改副本数后目标随之改变。"""
    d = Drill(DrillConfig(current_replicas=3, target_replicas=3, max_pods=5, min_ready=2,
                          old_exit_round=5, takeover_deadline_round=10, force_allowed=True))
    d.advance()                                            # force 接管
    d.advance(old_release={"image": "app:v2"})
    d.advance()
    d.advance()                                             # v2 已就绪，待摘旧版
    r5 = d.advance(old_release={"image": "app:v3"})
    assert r5["spec"]["image"] == "app:v3"
    assert r5["rollout"]["target_image"] == "app:v3"
    # v2 的 Pod 仍在场并按各自镜像计数
    assert "app:v2" in r5["rollout"]["by_image"]
    assert r5["rollout"]["by_image"]["app:v2"]["total"] == r5["rollout"]["by_image"]["app:v2"]["ready"]
    assert r5["rollout"]["completed_round"] is None

    _run(d, 6)
    last = d.history[-1]["rollout"]
    assert last["complete"]
    assert last["completed_round"] == 7                      # 第 5 轮创建 -> 第 7 轮就绪并摘旧版
    assert list(last["by_image"]) == ["app:v3"]
    assert last["by_image"]["app:v3"] == {"total": 3, "ready": 3}
    assert last["total"] == 3 and last["ready"] == 3


def test_drill_reports_per_round_by_image_and_peak():
    d = Drill(DrillConfig(current_replicas=3, target_replicas=3, max_pods=4, min_ready=2,
                          old_exit_round=2, takeover_deadline_round=6))
    _run(d, 5, {1: {"image": "app:v2"}})
    for rec in d.history:
        assert "by_image" in rec["rollout"]
        assert rec["rollout"]["total_peak"] <= 4
        assert rec["pods"]["total"] == rec["rollout"]["total"]
        assert rec["pods"]["ready"] == rec["rollout"]["ready"]
    assert d.snapshot()["rollout"]["total_peak"] == 4
    assert d.snapshot()["rollout"]["completed_round"] == 5


def test_drill_rollout_order_changes_steps():
    surge = Drill(DrillConfig(current_replicas=3, target_replicas=2, max_pods=4, min_ready=1,
                              old_exit_round=2, takeover_deadline_round=6,
                              force_allowed=True, rollout_order="surge_first"))
    scale = Drill(DrillConfig(current_replicas=3, target_replicas=2, max_pods=4, min_ready=1,
                              old_exit_round=2, takeover_deadline_round=6,
                              force_allowed=True, rollout_order="scale_down_first"))
    # 新端 force 接管副本数 2，同时旧端发 v2 并声明 2（共管，发布生效）
    surge.advance(old_release={"image": "app:v2", "replicas": 2})
    scale.advance(old_release={"image": "app:v2", "replicas": 2})
    assert surge.history[0]["rollout"]["steps"][0]["action"] == "create"
    assert scale.history[0]["rollout"]["steps"][0]["action"] == "delete"
    assert surge.history[0]["rollout"]["round_peak"] == 4
    assert scale.history[0]["rollout"]["round_peak"] == 3


def test_drill_blocked_reason_reported():
    d = Drill(DrillConfig(current_replicas=3, target_replicas=3, max_pods=3, min_ready=3,
                          old_exit_round=2, takeover_deadline_round=6))
    r1 = d.advance(old_release={"image": "app:v2"})
    # 上限=目标=就绪下限=3：不能腾容量建新版，也不能摘已就绪旧版
    assert r1["rollout"]["created"] == [] and r1["rollout"]["deleted"] == []
    assert "就绪下限" not in (r1["rollout"]["blocked_reason"] or "")
    assert r1["rollout"]["blocked_reason"]
    assert d.snapshot()["rollout"]["blocked_reason"] == r1["rollout"]["blocked_reason"]


def test_drill_ready_delay_exactly_two_rounds():
    d = Drill(DrillConfig(current_replicas=2, target_replicas=2, max_pods=4, min_ready=2,
                          old_exit_round=1, takeover_deadline_round=6, force_allowed=True))
    d.advance()
    r2 = d.advance(old_release={"image": "app:v2"})         # 第 2 轮创建 v2
    assert r2["rollout"]["created"] and r2["rollout"]["ready"] == 2
    r3 = d.advance()
    assert r3["rollout"]["newly_ready"] == []               # 第 3 轮尚未就绪
    r4 = d.advance()
    assert r4["rollout"]["newly_ready"]                     # 第 4 轮（r+2）就绪
    assert r4["rollout"]["complete"] and r4["rollout"]["completed_round"] == 4


# ---------------------------------------------------------------- API


@pytest.fixture()
def client():
    return TestClient(app)


def _config(client, **kw):
    payload = {"current_replicas": 3, "target_replicas": 3, "old_exit_round": 2,
               "takeover_deadline_round": 6, "force_allowed": False,
               "initial_image": "app:v1", "max_pods": 4, "min_ready": 2,
               "rollout_order": "surge_first"}
    payload.update(kw)
    resp = client.put("/config", json=payload)
    assert resp.status_code == 200, resp.text
    return resp


def test_api_rollout_endpoint_and_docs(client):
    _config(client)
    assert client.get("/rollout").json()["complete"] is True
    paths = client.get("/openapi.json").json()["paths"]
    assert "/rollout" in paths
    schema = client.get("/openapi.json").json()["components"]["schemas"]["ConfigIn"]
    for key in ("max_pods", "min_ready", "rollout_order"):
        assert key in schema["properties"]


def test_api_rollout_rounds_and_completion(client):
    _config(client)
    client.post("/rounds/advance", json={"old_release": {"image": "app:v2"}})
    for _ in range(4):
        client.post("/rounds/advance", json={})
    stats = client.get("/rollout").json()
    assert stats["complete"] and stats["completed_round"] == 5
    assert stats["total_peak"] == 4
    assert stats["by_image"] == {"app:v2": {"total": 3, "ready": 3}}
    rounds = client.get("/rounds").json()["rounds"]
    assert rounds[0]["rollout"]["by_image"] == {
        "app:v1": {"total": 2, "ready": 2},
        "app:v2": {"total": 2, "ready": 0},
    }


def test_api_invalid_rollout_config_returns_422(client):
    resp = client.put("/config", json={"current_replicas": 3, "max_pods": 2})
    assert resp.status_code == 422
    assert "max_pods" in resp.json()["detail"]
    resp = client.put("/config", json={"rollout_order": "sideways"})
    assert resp.status_code == 422
