"""FastAPI 入口：单 Deployment 的 Server-Side Apply 接管演练 + 滚动更新。

场景：旧 GitOps 控制器继续负责发镜像，Deployment 的副本数要移交给新控制器。
全部操作均可通过 Swagger UI（/docs）完成：

1. PUT /config 设置副本数、交接轮次、是否强制接管，以及滚更的 Pod 上限/就绪下限；
2. POST /rounds/advance 逐轮推进，可附带旧端发布（同时声明镜像和副本数）；
3. GET /rounds、GET /state、GET /takeover、GET /rollout 查看各轮字段值、管理方、
   发版结果、接管轮次与 Pod 换版进度。
"""
from __future__ import annotations

from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .drill import Drill, DrillConfig
from .rollout import SCALE_DOWN_FIRST, SURGE_FIRST

app = FastAPI(
    title="Deployment SSA 接管演练",
    description=(
        "旧 GitOps 控制器继续发镜像，新控制器接管副本数。"
        "模拟 Kubernetes Server-Side Apply 的字段所有权、共管、冲突原子拒绝、"
        "强制接管与逾期回滚。"
    ),
    version="1.0.0",
)


# --------------------------------------------------------------------- 模型
class ConfigIn(BaseModel):
    current_replicas: int = Field(default=2, ge=0, description="当前副本数（旧端在管的起始值）")
    target_replicas: int = Field(default=5, ge=0, description="目标副本数（新端接管后要生效的值）")
    old_exit_round: int = Field(default=3, ge=1, description="旧端最早退出副本数管理的轮次（新端未在管时实际退出会顺延）")
    takeover_deadline_round: int = Field(default=6, ge=1, description="最晚接管轮次：该轮结束仍未完成接管则判逾期并回滚")
    force_allowed: bool = Field(default=False, description="是否允许新端强制接管（force apply，转移冲突字段所有权）")
    initial_image: str = Field(default="app:v1", description="初始镜像（旧端在管）")
    max_pods: int = Field(default=6, ge=0, description="Pod 总量上限（须 >= 当前副本数；启动中的 Pod 也占容量）")
    min_ready: int = Field(default=2, ge=0, description="摘除就绪 Pod 后的就绪下限（目标副本数更低时按目标算）")
    rollout_order: str = Field(
        default=SURGE_FIRST,
        description="滚更顺序：surge_first 先启动新版，scale_down_first 先缩减旧版",
        examples=[SURGE_FIRST, SCALE_DOWN_FIRST],
    )


class OldReleaseIn(BaseModel):
    image: str = Field(..., description="本次发布的镜像", examples=["app:v2"])
    replicas: int | None = Field(
        default=None, ge=0,
        description="本次发布同时声明的副本数；省略表示沿用旧端当前声明（只发镜像）",
        examples=[5],
    )


class AdvanceIn(BaseModel):
    old_release: OldReleaseIn | None = Field(
        default=None, description="本轮旧端发布；省略表示旧端本轮无发布"
    )


# --------------------------------------------------------------------- 状态
drill = Drill(DrillConfig())


# --------------------------------------------------------------------- 路由
@app.get("/", summary="服务信息与入口")
def root() -> dict[str, Any]:
    return {
        "service": "deployment-ssa-handover-drill",
        "docs": "/docs",
        "flow": [
            "PUT /config 设置演练参数（重置状态）",
            "POST /rounds/advance 逐轮推进（可附带旧端发布）",
            "GET /rounds 查看各轮字段值/管理方/发版结果",
            "GET /takeover 查看接管轮次与逾期状态",
            "GET /rollout 查看 Pod 换版进度、峰值、完成轮次或受阻原因",
        ],
    }


@app.get("/healthz", summary="健康检查")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/config", summary="查看当前演练配置")
def get_config() -> dict[str, Any]:
    return drill.snapshot()["config"]


@app.put("/config", summary="设置演练参数并重置演练")
def put_config(cfg: ConfigIn) -> dict[str, Any]:
    global drill
    try:
        new_drill = Drill(DrillConfig(**cfg.model_dump()))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    drill = new_drill
    return {"config": drill.snapshot()["config"], "state": drill.snapshot()}


@app.post("/reset", summary="按当前配置重置演练")
def reset() -> dict[str, Any]:
    global drill
    try:
        new_drill = Drill(drill.config)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    drill = new_drill
    return drill.snapshot()


@app.get("/state", summary="当前 Deployment 字段值与各字段管理方")
def state() -> dict[str, Any]:
    return drill.snapshot()


@app.post("/rounds/advance", summary="推进一轮", response_model=None)
def advance(body: AdvanceIn | None = None) -> dict[str, Any]:
    old_release = None
    if body and body.old_release:
        old_release = body.old_release.model_dump()
    try:
        return drill.advance(old_release=old_release)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/rounds", summary="全部轮次记录（字段值、管理方、发版结果、接管轮次）")
def rounds() -> dict[str, Any]:
    return {"total": len(drill.history), "rounds": drill.history}


@app.get("/rounds/{n}", summary="查看第 n 轮记录")
def round_n(n: int) -> dict[str, Any]:
    if n < 1 or n > len(drill.history):
        raise HTTPException(status_code=404, detail=f"第 {n} 轮不存在（当前共 {len(drill.history)} 轮）")
    return drill.history[n - 1]


@app.get("/takeover", summary="接管状态：是否完成、接管轮次、是否逾期")
def takeover() -> dict[str, Any]:
    return drill.takeover_summary()


@app.get("/rollout", summary="滚动更新状态：各镜像 Pod 总数/就绪数、峰值、完成轮次或受阻原因")
def rollout() -> dict[str, Any]:
    summary = drill.snapshot()
    out = {"round": drill.round, **summary["rollout"], "pods": summary["pods"]}
    if drill.history:
        last = drill.history[-1]["rollout"]
        out["last_round"] = {
            "round": drill.round,
            "steps": last["steps"],
            "created": last["created"],
            "deleted": last["deleted"],
            "round_peak": last["round_peak"],
        }
        out["rounds_by_image"] = [
            {"round": rec["round"], "by_image": rec["rollout"]["by_image"],
             "total_peak": rec["rollout"]["round_peak"]}
            for rec in drill.history
        ]
    return out
