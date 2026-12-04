"""交接演练编排：把 Deployment 的 spec.replicas 从旧 GitOps 控制器移交给新控制器。

每轮（round）按固定顺序推进五个 SSA 阶段，再加一步滚动更新：

1. 新端 reconcile：apply 目标副本数（force 与否由配置决定）。逾期后新端退出交接。
2. 旧端发布（可选）：一次发布可同时声明镜像和副本数；改到他方管理的值时整次拒绝。
3. 旧端退出副本数管理：到达配置的最早退出轮次后，仅当新端已在管副本数才退出，
   否则顺延 —— 保证字段不会无人管理而回落到默认值 1。
4. 接管判定：新端独管 spec.replicas 且目标值生效，记接管完成轮次。
5. 逾期处理：到最晚接管轮次仍未完成，则撤掉新端在交接中取得的共有权，
   旧端恢复独管，旧端已生效的发布（镜像、副本数）保留。
6. 滚动更新：按本轮 **SSA 生效的镜像与副本数** 推进 Pod 机群（见 app/rollout.py），
   记录各镜像总数/就绪数、该轮峰值与换完轮次。
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from .rollout import ROLLOUT_ORDERS, SURGE_FIRST, PodFleet
from .ssa import DEFAULT_REPLICAS, IMAGE, REPLICAS, SSAEngine

OLD = "old-gitops"
NEW = "new-replicas-controller"
DRILL = "drill"


@dataclass
class DrillConfig:
    current_replicas: int = 2        # 当前副本数（旧端在管的起始值）
    target_replicas: int = 5         # 目标副本数（新端要接管到的值）
    old_exit_round: int = 3          # 旧端最早退出副本数管理的轮次
    takeover_deadline_round: int = 6  # 最晚接管轮次
    force_allowed: bool = False      # 是否允许新端强制接管
    initial_image: str = "app:v1"    # 初始镜像（旧端在管）
    max_pods: int = 6                # Pod 总量上限（须 >= current_replicas；启动中的 Pod 也占容量）
    min_ready: int = 2               # 摘除就绪 Pod 后的就绪下限（目标副本数更低时按目标算）
    rollout_order: str = SURGE_FIRST  # surge_first：先启动新版；scale_down_first：先缩减旧版


class Drill:
    def __init__(self, config: DrillConfig) -> None:
        if config.rollout_order not in ROLLOUT_ORDERS:
            raise ValueError(
                f"rollout_order 必须是 {list(ROLLOUT_ORDERS)} 之一，收到 {config.rollout_order!r}"
            )
        if config.min_ready < 0:
            raise ValueError("min_ready 不能为负")
        if config.max_pods < config.current_replicas:
            raise ValueError(
                f"max_pods 至少覆盖初始副本数：max_pods={config.max_pods}，"
                f"current_replicas={config.current_replicas}"
            )
        self.config = config
        self.engine = SSAEngine()
        self.round = 0
        self.takeover_round: int | None = None
        self.timed_out = False
        self.old_exit_actual_round: int | None = None
        self.history: list[dict[str, Any]] = []
        # 初始状态：旧 GitOps 控制器管理镜像和副本数；初始副本全部就绪
        self.engine.apply(OLD, {IMAGE: config.initial_image, REPLICAS: config.current_replicas})
        self.fleet = PodFleet(
            initial_image=config.initial_image,
            initial_replicas=config.current_replicas,
            max_pods=config.max_pods,
            min_ready=config.min_ready,
        )
        self.rollout_complete_round: int | None = None
        self._rollout_target: tuple[str, int] | None = None
        self.last_rollout: dict[str, Any] | None = None
        # 初始副本均已就绪：若初始生效值即已满足换版条件，完成轮次记为第 0 轮
        if self.fleet.is_complete(config.initial_image, config.current_replicas):
            self.rollout_complete_round = 0
            self._rollout_target = (config.initial_image, config.current_replicas)

    # ------------------------------------------------------------------ 属性
    @property
    def old_exited(self) -> bool:
        return self.old_exit_actual_round is not None

    # ------------------------------------------------------------------ 推进
    def advance(self, old_release: dict[str, Any] | None = None) -> dict[str, Any]:
        """推进一轮。old_release 形如 {"image": "app:v2", "replicas": 5|None}。"""
        if (
            old_release is not None
            and old_release.get("replicas") is not None
            and self.old_exited
        ):
            raise ValueError(
                f"旧端已于第 {self.old_exit_actual_round} 轮退出副本数管理，"
                f"发布中不能再声明 {REPLICAS}"
            )

        self.round += 1
        r = self.round
        cfg = self.config
        events: list[dict[str, Any]] = []
        newly_ready = self.fleet.tick(r)

        # 阶段 1：新端 reconcile（逾期后新端已退出交接，不再 apply）
        if not self.timed_out:
            res = self.engine.apply(NEW, {REPLICAS: cfg.target_replicas}, force=cfg.force_allowed)
            events.append({
                "actor": NEW,
                "action": "apply",
                "manifest": {REPLICAS: cfg.target_replicas},
                "force": cfg.force_allowed,
                "result": "applied" if res.applied else "rejected",
                "changed": res.changed,
                "conflicts": res.conflicts,
                "transferred": res.transferred,
                "co_managed": res.co_managed,
                "detail": res.detail,
            })

        # 阶段 2：旧端发布（可选）。未显式给出 replicas 时沿用旧端当前声明，
        # 即“只发镜像”不会在交接前意外摘掉副本数字段。
        if old_release is not None:
            manifest = dict(self.engine.manifests.get(OLD, {}))
            manifest[IMAGE] = old_release["image"]
            if old_release.get("replicas") is not None:
                manifest[REPLICAS] = old_release["replicas"]
            res = self.engine.apply(OLD, manifest, force=False)
            events.append({
                "actor": OLD,
                "action": "release",
                "manifest": manifest,
                "force": False,
                "result": "applied" if res.applied else "rejected",
                "changed": res.changed,
                "conflicts": res.conflicts,
                "co_managed": res.co_managed,
                "relinquished": res.relinquished,
                "detail": res.detail,
            })

        # 阶段 3：旧端退出副本数管理（新端未在管则顺延，防止回落默认值 1）
        if not self.timed_out and not self.old_exited and r >= cfg.old_exit_round:
            old_manifest = self.engine.manifests.get(OLD, {})
            if REPLICAS not in old_manifest:
                self.old_exit_actual_round = r
                events.append({
                    "actor": OLD,
                    "action": "exit-replicas-management",
                    "result": "exited",
                    "detail": "旧端声明中已不含副本数字段",
                })
            elif NEW in self.engine.owners_of(REPLICAS):
                new_manifest = {f: v for f, v in old_manifest.items() if f != REPLICAS}
                res = self.engine.apply(OLD, new_manifest)
                self.old_exit_actual_round = r
                events.append({
                    "actor": OLD,
                    "action": "exit-replicas-management",
                    "result": "exited",
                    "relinquished": res.relinquished,
                    "detail": "新端已在管副本数，旧端安全退出",
                })
            else:
                events.append({
                    "actor": OLD,
                    "action": "exit-replicas-management",
                    "result": "deferred",
                    "detail": (
                        "新端尚未在管副本数，旧端退出顺延；"
                        f"否则 {REPLICAS} 将无人管理并回落到默认值 {DEFAULT_REPLICAS}"
                    ),
                })

        # 阶段 4：接管判定 —— 新端独管且目标值生效才算接管
        if (
            self.takeover_round is None
            and self.engine.owners_of(REPLICAS) == {NEW}
            and self.engine.effective(REPLICAS) == cfg.target_replicas
        ):
            self.takeover_round = r
            events.append({
                "actor": DRILL,
                "action": "takeover-complete",
                "detail": f"新端独管 {REPLICAS}={cfg.target_replicas}（目标值已生效），接管完成",
            })

        # 阶段 5：逾期处理 —— 撤掉新端共有权，旧端恢复独管，保留旧端已生效发布
        if (
            self.takeover_round is None
            and not self.timed_out
            and r >= cfg.takeover_deadline_round
        ):
            self.timed_out = True
            had_shared = NEW in self.engine.owners_of(REPLICAS)
            self.engine.owners.get(REPLICAS, set()).discard(NEW)
            self.engine.manifests.pop(NEW, None)  # 新端退出交接
            old_manifest = self.engine.manifests.setdefault(OLD, {})
            if REPLICAS not in old_manifest:
                # 防御：旧端声明理应仍含副本数（旧端退出即意味着接管已完成）
                old_manifest[REPLICAS] = self.engine.effective(REPLICAS, cfg.current_replicas)
            self.engine.values[REPLICAS] = old_manifest[REPLICAS]
            self.engine.owners.setdefault(REPLICAS, set()).add(OLD)
            events.append({
                "actor": DRILL,
                "action": "takeover-timeout",
                "revoked_shared_ownership": had_shared,
                "detail": (
                    f"第 {r} 轮达到最晚接管轮次仍未完成接管：撤掉新端在交接中取得的共有权，"
                    "旧端恢复独管副本数，旧端已生效的发布保留"
                ),
            })

        # 阶段 6：滚动更新 —— 目标取本轮 SSA 生效的镜像与副本数。
        # 被原子拒绝的发布不会改变生效值，因此不会成为滚更目标。
        eff_image = self.engine.effective(IMAGE)
        eff_target = self.engine.effective(REPLICAS, DEFAULT_REPLICAS)
        if (eff_image, eff_target) != self._rollout_target:
            # 目标变了（滚动途中改镜像或副本数）：旧目标作废，需要重新换完
            self._rollout_target = (eff_image, eff_target)
            self.rollout_complete_round = None
        rollout = self.fleet.reconcile(
            image=eff_image,
            target_replicas=eff_target,
            order=cfg.rollout_order,
            round_no=r,
        )
        just_completed = rollout["complete"] and self.rollout_complete_round is None
        if just_completed:
            self.rollout_complete_round = r
        rollout["completed_round"] = self.rollout_complete_round
        rollout["just_completed"] = just_completed
        rollout["newly_ready"] = newly_ready
        self.last_rollout = rollout
        events.append({
            "actor": DRILL,
            "action": "rollout",
            "target_image": eff_image,
            "target_replicas": eff_target,
            "created": rollout["created"],
            "deleted": rollout["deleted"],
            "total": rollout["total"],
            "ready": rollout["ready"],
            "round_peak": rollout["round_peak"],
            "total_peak": rollout["total_peak"],
            "by_image": rollout["by_image"],
            "complete": rollout["complete"],
            "completed_round": self.rollout_complete_round,
            "blocked_reason": rollout["blocked_reason"],
        })

        # 不变量检查：副本数字段必须始终有人在管
        if not self.engine.owners_of(REPLICAS):
            events.append({
                "actor": DRILL,
                "action": "safety-violation",
                "detail": f"{REPLICAS} 无人管理，将回落默认值 {DEFAULT_REPLICAS} —— 不应发生",
            })

        record = {"round": r, "events": events, **self.snapshot()}
        # 本轮滚更明细覆盖快照中的汇总（同一 key）
        record["rollout"] = rollout
        record["pods"] = self.fleet.snapshot(eff_image, eff_target)
        self.history.append(record)
        return record

    # ------------------------------------------------------------------ 快照
    def snapshot(self) -> dict[str, Any]:
        cfg = self.config
        eff_image = self.engine.effective(IMAGE)
        eff_target = self.engine.effective(REPLICAS, DEFAULT_REPLICAS)
        fleet = self.fleet.snapshot(eff_image, eff_target)
        rollout = {
            "target_image": eff_image,
            "target_replicas": eff_target,
            "complete": self.fleet.is_complete(eff_image, eff_target),
            "completed_round": self.rollout_complete_round,
            "total_peak": self.fleet.total_peak,
            "order": cfg.rollout_order,
            "max_pods": cfg.max_pods,
            "min_ready": cfg.min_ready,
            "ready_floor": fleet["ready_floor"],
            "by_image": fleet["by_image"],
            "blocked_reason": (
                None if self.fleet.is_complete(eff_image, eff_target)
                else self._current_blocked_reason(eff_image, eff_target)
            ),
        }
        return {
            "round": self.round,
            "spec": {
                "image": eff_image,
                "replicas": eff_target,
            },
            "owners": {f: sorted(o) for f, o in sorted(self.engine.owners.items())},
            "manifests": {m: dict(mf) for m, mf in sorted(self.engine.manifests.items())},
            "takeover_complete": self.takeover_round is not None,
            "takeover_round": self.takeover_round,
            "timed_out": self.timed_out,
            "new_active": not self.timed_out,
            "old_exit": {
                "earliest_round": cfg.old_exit_round,
                "actual_round": self.old_exit_actual_round,
                "exited": self.old_exited,
            },
            "replicas_managed": bool(self.engine.owners_of(REPLICAS)),
            "rollout": rollout,
            "pods": fleet,
            "config": asdict(cfg),
        }

    def _current_blocked_reason(self, image: str, target: int) -> str:
        """未换完的原因；优先用本轮真实施加过的动作给出的原因。"""
        if self.last_rollout is not None and self.last_rollout.get("blocked_reason"):
            return self.last_rollout["blocked_reason"]
        return self.fleet.blocked_reason(
            image, target, self.fleet.target_ready_floor(target)
        )

    def takeover_summary(self) -> dict[str, Any]:
        cfg = self.config
        if self.takeover_round is not None:
            note = f"接管已于第 {self.takeover_round} 轮完成"
        elif self.timed_out:
            note = "已逾期：接管失败并回滚，旧端恢复独管副本数"
        else:
            note = "交接进行中"
        return {
            "takeover_complete": self.takeover_round is not None,
            "takeover_round": self.takeover_round,
            "deadline_round": cfg.takeover_deadline_round,
            "timed_out": self.timed_out,
            "replicas": self.engine.effective(REPLICAS, DEFAULT_REPLICAS),
            "target_replicas": cfg.target_replicas,
            "replicas_owners": sorted(self.engine.owners_of(REPLICAS)),
            "note": note,
        }
