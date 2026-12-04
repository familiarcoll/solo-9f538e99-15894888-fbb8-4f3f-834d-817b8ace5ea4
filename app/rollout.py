"""极简 Pod 滚动更新模拟（单 Deployment）。

在 SSA 字段所有权演练之上，给每一轮增加一个 Pod 机群：

- ``max_pods``：任意时刻的 Pod 总量上限；**启动中的 Pod 也占容量**。
- ``min_ready``：摘除就绪 Pod 后，就绪数必须达到的下限；目标副本数更低时按
  目标副本数算（实际下限 = ``min(min_ready, target_replicas)``）。
- 新建 Pod 两轮后才就绪（第 r 轮创建，第 r + 2 轮开始时可计入就绪）。
- 每个 Pod 记录自己的镜像；滚更途中改镜像/副本数时，仍在场的 Pod 按各自镜像计数。
- 换完的条件：所有 Pod 都是生效镜像、全部就绪，且总数恰好等于目标副本数。

每轮由 ``order`` 决定先做哪个动作：

- ``surge_first``：先尝试创建新版 Pod（可超过目标副本数，直到总量上限），再摘旧版；
- ``scale_down_first``：先尝试摘旧版（必要时先腾出容量），再创建新版。

滚更目标始终取调用方传入的 **SSA 生效镜像与生效副本数**：被原子拒绝的发布不会
改变生效值，因此也不会成为滚更目标。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SURGE_FIRST = "surge_first"
SCALE_DOWN_FIRST = "scale_down_first"
ROLLOUT_ORDERS = (SURGE_FIRST, SCALE_DOWN_FIRST)

#: 新建 Pod 需经过的轮次数（第 r 轮创建 -> 第 r + READY_DELAY_ROUNDS 轮就绪）
READY_DELAY_ROUNDS = 2


@dataclass
class Pod:
    id: int
    image: str
    ready: bool
    ready_round: int | None = None  # 未就绪时记录将在哪一轮就绪


class PodFleet:
    """单 Deployment 的 Pod 机群；初始副本全部就绪。"""

    def __init__(
        self,
        initial_image: str,
        initial_replicas: int,
        max_pods: int,
        min_ready: int,
    ) -> None:
        if initial_replicas < 0 or max_pods < 0 or min_ready < 0:
            raise ValueError("initial_replicas / max_pods / min_ready 不能为负")
        if max_pods < initial_replicas:
            raise ValueError(
                f"max_pods 至少覆盖初始副本数：max_pods={max_pods}，"
                f"initial_replicas={initial_replicas}"
            )
        self.max_pods = max_pods
        self.min_ready = min_ready
        self._next_id = 1
        self.pods: list[Pod] = []
        for _ in range(initial_replicas):
            self.pods.append(Pod(id=self._next_id, image=initial_image, ready=True))
            self._next_id += 1
        self.total_peak = len(self.pods)

    # ------------------------------------------------------------------ 查询
    def ready_count(self) -> int:
        return sum(1 for p in self.pods if p.ready)

    def new_count(self, image: str) -> int:
        return sum(1 for p in self.pods if p.image == image)

    def target_ready_floor(self, target_replicas: int) -> int:
        """摘除就绪 Pod 后的下限：目标副本数更低时按目标算。"""
        return min(self.min_ready, target_replicas)

    def by_image(self) -> dict[str, dict[str, int]]:
        """按镜像列出 Pod 总数与就绪数（在场 Pod 各按自己的镜像计数）。"""
        out: dict[str, dict[str, int]] = {}
        for p in self.pods:
            row = out.setdefault(p.image, {"total": 0, "ready": 0})
            row["total"] += 1
            if p.ready:
                row["ready"] += 1
        return dict(sorted(out.items()))

    def is_complete(self, image: str, target: int) -> bool:
        return (
            len(self.pods) == target
            and all(p.image == image and p.ready for p in self.pods)
        )

    # ------------------------------------------------------------------ 推进
    def tick(self, r: int) -> list[int]:
        """轮次开始时就绪到期的 Pod（第 r 轮创建者到第 r+2 轮才就绪）。"""
        newly_ready: list[int] = []
        for p in self.pods:
            if not p.ready and p.ready_round is not None and p.ready_round <= r:
                p.ready = True
                p.ready_round = None
                newly_ready.append(p.id)
        return newly_ready

    def reconcile(
        self,
        *,
        image: str,
        target_replicas: int,
        order: str,
        round_no: int,
    ) -> dict[str, Any]:
        """按生效镜像与副本数推进一轮，返回本轮动作、峰值与是否换完。

        完成条件只看“换完”：目标已是生效值时本轮的创建/摘除也会继续（如目标副本数
        提高，或滚更中把副本数调回原值）。已就绪初始副本不满足条件时（target=0）例外。
        """
        if order not in ROLLOUT_ORDERS:
            raise ValueError(f"未知滚更顺序 {order!r}，可选 {list(ROLLOUT_ORDERS)}")

        floor = self.target_ready_floor(target_replicas)
        created: list[int] = []
        deleted: list[int] = []
        steps: list[dict[str, Any]] = []
        round_peak = len(self.pods)

        # 每轮反复执行“创建/摘除”，直到这个控制器本轮无事可做。
        # order 只决定同一次循环里哪个动作先做：
        #   surge_first 先创建（峰值更高），scale_down_first 先摘除（先腾容量）。
        while True:
            progressed = False
            if order == SURGE_FIRST:
                pod_id = self._try_create(image, target_replicas, round_no)
                if pod_id is not None:
                    created.append(pod_id)
                    steps.append({"action": "create", "pod": pod_id, "image": image})
                    round_peak = max(round_peak, len(self.pods))
                    progressed = True
                victim = self._try_delete(image, target_replicas, floor)
                if victim is not None:
                    deleted.append(victim)
                    steps.append({"action": "delete", "pod": victim})
                    progressed = True
            else:
                victim = self._try_delete(image, target_replicas, floor)
                if victim is not None:
                    deleted.append(victim)
                    steps.append({"action": "delete", "pod": victim})
                    progressed = True
                pod_id = self._try_create(image, target_replicas, round_no)
                if pod_id is not None:
                    created.append(pod_id)
                    steps.append({"action": "create", "pod": pod_id, "image": image})
                    round_peak = max(round_peak, len(self.pods))
                    progressed = True
            if not progressed:
                break

        self.total_peak = max(self.total_peak, round_peak)
        complete = self.is_complete(image, target_replicas)
        return {
            "order": order,
            "target_image": image,
            "target_replicas": target_replicas,
            "ready_floor": floor,
            "created": created,
            "deleted": deleted,
            "steps": steps,
            "total": len(self.pods),
            "ready": self.ready_count(),
            "capacity": self.max_pods - len(self.pods),
            "round_peak": round_peak,
            "total_peak": self.total_peak,
            "by_image": self.by_image(),
            "complete": complete,
            "blocked_reason": None if complete else self.blocked_reason(image, target_replicas, floor),
            "pods": [
                {"id": p.id, "image": p.image, "ready": p.ready,
                 "ready_round": p.ready_round if not p.ready else None}
                for p in sorted(self.pods, key=lambda q: q.id)
            ],
        }

    # ------------------------------------------------------------------ 动作
    def _try_create(self, image: str, target: int, round_no: int) -> int | None:
        """容量允许且目标镜像 Pod 还不足时，创建一个新版 Pod（尚未就绪）。"""
        if len(self.pods) >= self.max_pods:
            return None
        if self.new_count(image) >= target:
            return None
        pod = Pod(
            id=self._next_id,
            image=image,
            ready=False,
            ready_round=round_no + READY_DELAY_ROUNDS,
        )
        self.pods.append(pod)
        self._next_id += 1
        return pod.id

    def _try_delete(self, image: str, target: int, floor: int) -> int | None:
        """摘除一个该摘的 Pod：先旧镜像、先未就绪；就绪 Pod 不得让就绪数跌破下限。"""
        pod = self._find_deletable(image, target, floor)
        if pod is None:
            return None
        self.pods.remove(pod)
        return pod.id

    def _find_deletable(self, image: str, target: int, floor: int) -> Pod | None:
        """本轮可摘除的 Pod；无则 None（不修改机群）。"""
        excess = len(self.pods) > target
        need_new = self.new_count(image) < target
        capacity_full = len(self.pods) >= self.max_pods

        # 1) 未就绪的旧镜像 Pod：腾容量且不影响就绪数，随时可摘
        not_ready_stale = [p for p in self.pods if p.image != image and not p.ready]
        if not_ready_stale and (excess or (need_new and capacity_full)):
            return min(not_ready_stale, key=lambda p: p.id)

        # 2) 已就绪的旧镜像 Pod：只有摘除后仍 >= 就绪下限时才可摘
        ready_stale = [p for p in self.pods if p.image != image and p.ready]
        if ready_stale and self.ready_count() > floor:
            replace_needed = need_new and capacity_full
            if excess or replace_needed:
                return min(ready_stale, key=lambda p: p.id)

        # 3) 旧镜像已全部摘完、纯粹缩容时，可摘未就绪的目标镜像 Pod
        if excess and not any(p.image != image for p in self.pods):
            not_ready_extra = [p for p in self.pods if not p.ready]
            if not_ready_extra:
                return max(not_ready_extra, key=lambda p: p.id)
            if self.ready_count() > floor:
                ready_any = [p for p in self.pods if p.ready]
                return max(ready_any, key=lambda p: p.id)
        return None

    def _can_act(self, image: str, target: int, floor: int) -> bool:
        """本轮是否还有可执行的创建/摘除动作。"""
        if len(self.pods) < self.max_pods and self.new_count(image) < target:
            return True
        return self._find_deletable(image, target, floor) is not None

    # ------------------------------------------------------------------ 受阻原因
    def blocked_reason(self, image: str, target: int, floor: int) -> str:
        """解释为何本轮还存在目标差异；区分“等就绪/等下一轮”与“配置上无法推进”。"""
        total = len(self.pods)
        ready = self.ready_count()
        stale = [p for p in self.pods if p.image != image]
        starting = [p for p in self.pods if not p.ready]
        can_act = self._can_act(image, target, floor)
        parts: list[str] = []

        if stale:
            images = "、".join(sorted({p.image for p in stale}))
            parts.append(f"{len(stale)} 个旧镜像 Pod 仍在场（{images}，按各自镜像计数）")
        if starting:
            parts.append(
                f"{len(starting)} 个 Pod 仍在启动（新建 Pod 需 {READY_DELAY_ROUNDS} 轮才就绪）"
            )

        if total < target:
            if total >= self.max_pods:
                parts.append(
                    f"总量 {total} 已达上限 {self.max_pods}，小于目标副本数 {target}："
                    "容量不足，需提高 max_pods 才能换完"
                )
            else:
                parts.append(f"总量 {total} 小于目标 {target}，等待创建")

        # 明明有差异却无事可做：区分是“等就绪/下一轮”（暂时）还是“配置死锁”（受阻）
        if not can_act and not (total < target and total >= self.max_pods):
            if total == target and stale and total >= self.max_pods and ready <= floor:
                parts.append(
                    f"总量已等于目标 {target} 且已达上限 {self.max_pods}，旧版 Pod 全就绪但就绪数 "
                    f"{ready} 已到下限 {floor}：本轮无法腾容量建新版、也不能再摘旧版，需等新建 Pod 就绪"
                )
            elif total > target and ready <= floor and all(p.ready for p in stale):
                parts.append(
                    f"总量 {total} 高于目标 {target}，但就绪数 {ready} 已到下限 {floor}，"
                    "不能再摘除已就绪的旧版 Pod"
                )
            elif total > target:
                parts.append(f"总量 {total} 高于目标 {target}，仍有可摘除的 Pod")
            else:
                parts.append("本轮无可执行动作，等待 Pod 就绪或目标变化")

        if total == target and stale and can_act:
            parts.append(f"总量已等于目标 {target}，旧镜像 Pod 待替换")

        return "；".join(parts) if parts else "未达成换版条件"

    # ------------------------------------------------------------------ 快照
    def snapshot(self, image: str, target: int) -> dict[str, Any]:
        return {
            "image": image,
            "target_replicas": target,
            "total": len(self.pods),
            "ready": self.ready_count(),
            "max_pods": self.max_pods,
            "min_ready": self.min_ready,
            "ready_floor": self.target_ready_floor(target),
            "capacity": self.max_pods - len(self.pods),
            "total_peak": self.total_peak,
            "by_image": self.by_image(),
            "pods": [
                {"id": p.id, "image": p.image, "ready": p.ready,
                 "ready_round": p.ready_round if not p.ready else None}
                for p in sorted(self.pods, key=lambda q: q.id)
            ],
        }
