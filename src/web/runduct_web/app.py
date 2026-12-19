# pyright: standard
"""Ludic ASGI application and CLI entrypoint for runduct-web."""

import argparse
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qs

from ludic.catalog.messages import MessageDanger, Title
from ludic.web import LudicApp, LudicResponse, Request
from ludic.web.responses import Response

from runduct_web.components import (
    EmptyMain,
    JournalPanel,
    JournalPollResult,
    Page,
    PipelineDetail,
    StatusUpdate,
    StepConfContent,
    StepLogsPanel,
    StepScriptContent,
    UnitList,
)
from runduct_web.models import (
    PipelineKind,
    PipelineView,
    RunView,
    StepView,
    UnitSnapshot,
    WebConfig,
)
from runduct_web.sources import (
    EnvDrafts,
    Systemd,
    fetch_pipelines,
    fetch_runs,
    load_step_statuses,
    parse_env_json,
    read_step_logs,
    read_step_script,
)


def _is_fragment_request(request: Request) -> bool:
    return (
        request.headers.get("HX-Request") == "true"
        and request.headers.get("HX-Boosted") != "true"
    )


def _get_query_param(request: Request, name: str) -> str | None:
    if (raw := request.query_params.get(name)) is None:
        return None
    return v if (v := raw.strip()) else None


async def _read_env_json(request: Request) -> str | None:
    body = (await request.body()).decode("utf-8", errors="replace")
    form = parse_qs(body, keep_blank_values=True)
    return vals[0] if (vals := form.get("env_json")) else None


def _not_found(detail: str) -> LudicResponse:
    return LudicResponse(
        MessageDanger(Title("Not found"), detail),
        status_code=404,
    )


@dataclass(frozen=True, slots=True)
class _WebViews:
    cfg: WebConfig
    drafts: EnvDrafts

    def fetch_run_snapshot(
        self,
        pipeline: PipelineView,
        *,
        cur_run_id: str | None = None,
    ) -> tuple[tuple[RunView, ...], RunView | None, Mapping[str, str]]:
        runs = fetch_runs(self.cfg, pipeline.id)
        selected_run = (
            next((r for r in runs if r.run_id == cur_run_id), None)
            if cur_run_id is not None
            else (runs[0] if runs else None)
        )
        step_to_status = (
            load_step_statuses(
                selected_run.run_dir,
                is_running=(selected_run.status == "running"),
            )
            if selected_run is not None
            else {}
        )
        return runs, selected_run, step_to_status

    def fetch_pipeline(
        self,
        pipeline_id: str,
    ) -> tuple[tuple[PipelineView, ...], PipelineView | None]:
        pipelines = fetch_pipelines(self.cfg)
        id_to_pipeline = {p.id: p for p in pipelines}
        return pipelines, id_to_pipeline.get(pipeline_id)

    def resolve_step(
        self,
        pipeline_id: str,
        step: str,
    ) -> tuple[tuple[PipelineView, ...], PipelineView, StepView] | LudicResponse:
        pipelines, pipeline = self.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if (step_view := pipeline.step_map.get(step)) is None:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")
        return pipelines, pipeline, step_view

    def build_status_update(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        *,
        cur_run_id: str | None = None,
        action_error: str | None = None,
        wake_journal: bool = False,
        reset_step_logs: bool = False,
    ) -> StatusUpdate:
        runs, selected_run, step_to_status = self.fetch_run_snapshot(
            pipeline, cur_run_id=cur_run_id
        )
        units = Systemd.fetch_units(pipelines)
        return StatusUpdate(
            pipeline=pipeline,
            units=units,
            runs=runs,
            selected_run_id=selected_run.run_id if selected_run is not None else None,
            cur_run_id=cur_run_id,
            step_to_status=step_to_status,
            pipelines=pipelines,
            action_error=action_error,
            wake_journal=wake_journal,
            reset_step_logs=reset_step_logs,
        )

    def dispatch_start(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        raw_env: str | None,
        *,
        step: str | None = None,
        resume: str | None = None,
    ) -> StatusUpdate:
        try:
            if raw_env is not None:
                self.drafts.write(pipeline.id, raw_env)
            override_env = parse_env_json(raw_env)
        except (OSError, ValueError, TypeError) as exc:
            return self.build_status_update(pipelines, pipeline, action_error=str(exc))

        try:
            Systemd.start_run(
                self.cfg,
                pipeline,
                step=step,
                resume=resume,
                override_env=override_env or None,
            )
        except RuntimeError as exc:
            return self.build_status_update(pipelines, pipeline, action_error=str(exc))

        return self.build_status_update(
            pipelines,
            pipeline,
            wake_journal=True,
            reset_step_logs=True,
        )

    def build_pipeline_detail(
        self,
        pipeline: PipelineView,
        units: UnitSnapshot,
        *,
        cur_run_id: str | None = None,
        step_name: str | None = None,
    ) -> PipelineDetail:
        runs, selected_run, step_to_status = self.fetch_run_snapshot(
            pipeline, cur_run_id=cur_run_id
        )

        step_logs = (
            read_step_logs(
                selected_run.run_dir,
                step_name,
                step_to_status.get(step_name),
            )
            if (
                step_name is not None
                and step_name in pipeline.step_map
                and selected_run is not None
            )
            else None
        )

        return PipelineDetail(
            pipeline=pipeline,
            units=units,
            runs=runs,
            selected_run_id=selected_run.run_id if selected_run is not None else None,
            cur_run_id=cur_run_id,
            step_to_status=step_to_status,
            step_logs=step_logs,
            env_json=(
                draft
                if (draft := self.drafts.read(pipeline.id)) is not None
                else pipeline.default_env_json
            ),
        )

    def build_pipeline_page(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        *,
        cur_run_id: str | None = None,
        step_name: str | None = None,
        units: UnitSnapshot | None = None,
    ) -> Page:
        snapshot = units if units is not None else Systemd.fetch_units(pipelines)
        detail = self.build_pipeline_detail(
            pipeline, snapshot, cur_run_id=cur_run_id, step_name=step_name
        )
        return Page(
            UnitList(
                pipelines=pipelines,
                units=snapshot,
                active_id=pipeline.id,
            ),
            detail,
            title=f"{pipeline.id} — runduct",
        )


def create_app(cfg: WebConfig) -> LudicApp:
    """Build a stateless LudicApp bound to a fixed pipelines directory."""
    app = LudicApp()
    views = _WebViews(cfg, EnvDrafts(cfg.draft_dir))

    @app.get("/")
    def index() -> Page:
        try:
            pipelines = fetch_pipelines(cfg)
        except (OSError, RuntimeError, ValueError, TypeError) as exc:
            return Page(
                UnitList(pipelines=(), units=UnitSnapshot()),
                EmptyMain(pipelines_dir=str(cfg.pipelines_dir), error=str(exc)),
                title="runduct",
            )

        units = Systemd.fetch_units(pipelines)
        if not pipelines:
            return Page(
                UnitList(pipelines=pipelines, units=units),
                EmptyMain(pipelines_dir=str(cfg.pipelines_dir)),
                title="runduct",
            )

        return views.build_pipeline_page(pipelines, pipelines[0], units=units)

    @app.get("/partials/units")
    def partial_units(request: Request) -> UnitList:
        active_id = _get_query_param(request, "active")
        pipelines = fetch_pipelines(cfg)
        units = Systemd.fetch_units(pipelines)
        return UnitList(
            pipelines=pipelines,
            units=units,
            active_id=active_id,
        )

    @app.get("/pipelines/{pipeline_id}")
    def pipeline_detail(
        request: Request,
        pipeline_id: str,
    ) -> Page | PipelineDetail | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        cur_run_id, step_name = (
            _get_query_param(request, "run_id"),
            _get_query_param(request, "step"),
        )
        if _is_fragment_request(request):
            return views.build_pipeline_detail(
                pipeline,
                Systemd.fetch_units((pipeline,)),
                cur_run_id=cur_run_id,
                step_name=step_name,
            )
        return views.build_pipeline_page(
            pipelines, pipeline, cur_run_id=cur_run_id, step_name=step_name
        )

    @app.get("/pipelines/{pipeline_id}/status")
    def pipeline_status(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        return views.build_status_update(
            pipelines,
            pipeline,
            cur_run_id=_get_query_param(request, "run_id"),
        )

    @app.post("/pipelines/{pipeline_id}/env")
    async def pipeline_env(
        request: Request,
        pipeline_id: str,
    ) -> Response | LudicResponse:
        _, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if (raw_env := await _read_env_json(request)) is not None:
            views.drafts.write(pipeline.id, raw_env)
        return Response(status_code=204)

    @app.post("/pipelines/{pipeline_id}/start")
    async def pipeline_start(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        return views.dispatch_start(pipelines, pipeline, await _read_env_json(request))

    @app.post("/pipelines/{pipeline_id}/stop")
    def pipeline_stop(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        if (unit := _get_query_param(request, "unit")) is not None:
            if not pipeline.matches_unit(unit):
                return LudicResponse(
                    MessageDanger(
                        Title("Invalid unit"),
                        f"Unit {unit!r} does not belong to {pipeline.id}",
                    ),
                    status_code=400,
                )
            targets: tuple[str, ...] = (unit,)
        else:
            targets = tuple(
                u.unit for u in Systemd.fetch_units((pipeline,)).for_pipeline(pipeline.id)
            )

        try:
            Systemd.stop_units(targets)
        except RuntimeError as exc:
            return views.build_status_update(pipelines, pipeline, action_error=str(exc))

        return views.build_status_update(
            pipelines,
            pipeline,
            wake_journal=bool(targets),
        )

    @app.post("/pipelines/{pipeline_id}/steps/{step}/run")
    async def step_run(
        request: Request,
        pipeline_id: str,
        step: str,
    ) -> StatusUpdate | LudicResponse:
        resolved = views.resolve_step(pipeline_id, step)
        if isinstance(resolved, LudicResponse):
            return resolved
        pipelines, pipeline, step_view = resolved

        if pipeline.kind is PipelineKind.STREAM:
            return LudicResponse(
                MessageDanger(
                    Title("Invalid action"),
                    "stream pipelines do not support single-step execution",
                ),
                status_code=400,
            )

        resume = (
            _get_query_param(request, "run_id")
            if pipeline.kind is PipelineKind.ARTIFACT
            else None
        )
        if (
            pipeline.kind is PipelineKind.ARTIFACT
            and step_view.inputs
            and resume is None
        ):
            return views.build_status_update(
                pipelines,
                pipeline,
                action_error=f"Step {step!r} requires upstream inputs; select a previous run first",
            )

        return views.dispatch_start(
            pipelines,
            pipeline,
            await _read_env_json(request),
            step=step,
            resume=resume,
        )

    @app.get("/pipelines/{pipeline_id}/steps/{step}/logs")
    def step_logs(
        request: Request,
        pipeline_id: str,
        step: str,
    ) -> StepLogsPanel | LudicResponse:
        if _get_query_param(request, "closed") == "1":
            return StepLogsPanel(pipeline_id=pipeline_id)

        resolved = views.resolve_step(pipeline_id, step)
        if isinstance(resolved, LudicResponse):
            return resolved
        _, pipeline, _ = resolved

        cur_run_id = _get_query_param(request, "run_id")
        _, selected_run, step_to_status = views.fetch_run_snapshot(
            pipeline, cur_run_id=cur_run_id
        )
        if selected_run is None:
            msg = (
                f"Run {cur_run_id!r} not found for {pipeline.id}."
                if cur_run_id is not None
                else f"No recorded runs yet for {pipeline.id}."
            )
            return StepLogsPanel(pipeline_id=pipeline.id, message=msg)

        logs = read_step_logs(selected_run.run_dir, step, step_to_status.get(step))
        return StepLogsPanel(pipeline_id=pipeline.id, step_logs=logs)

    @app.get("/pipelines/{pipeline_id}/steps/{step}/script")
    def step_script(
        pipeline_id: str,
        step: str,
    ) -> StepScriptContent | LudicResponse:
        resolved = views.resolve_step(pipeline_id, step)
        if isinstance(resolved, LudicResponse):
            return resolved
        _, _, step_view = resolved

        return StepScriptContent(script=read_step_script(step_view.entry, step))

    @app.get("/pipelines/{pipeline_id}/steps/{step}/conf")
    def step_conf(
        pipeline_id: str,
        step: str,
    ) -> StepConfContent | LudicResponse:
        resolved = views.resolve_step(pipeline_id, step)
        if isinstance(resolved, LudicResponse):
            return resolved
        _, pipeline, step_view = resolved
        return StepConfContent(pipeline_kind=pipeline.kind, step=step_view)

    @app.get("/pipelines/{pipeline_id}/logs")
    def pipeline_logs(
        request: Request,
        pipeline_id: str,
    ) -> JournalPanel | JournalPollResult | LudicResponse:
        if _get_query_param(request, "closed") == "1":
            return JournalPanel(pipeline_id=pipeline_id)

        _, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        is_busy = bool(Systemd.fetch_units((pipeline,)).for_pipeline(pipeline.id))
        if _get_query_param(request, "poll") == "1":
            cursor = _get_query_param(request, "cursor")
            batch = Systemd.fetch_journal(pipeline.journal_units, cursor=cursor)
            return JournalPollResult(
                pipeline_id=pipeline.id,
                batch=batch,
                is_busy=is_busy,
                had_cursor=cursor is not None,
            )

        batch = Systemd.fetch_journal(pipeline.journal_units)
        return JournalPanel(
            pipeline_id=pipeline.id,
            batch=batch,
            is_busy=is_busy,
        )

    return app


def main() -> None:
    import uvicorn

    parser = argparse.ArgumentParser(
        prog="runduct-web",
        description="Minimal Ludic + HTMX WebUI for systemd-managed runduct pipelines",
    )
    parser.add_argument(
        "pipelines_dir",
        nargs="?",
        default=os.getenv("RUNDUCT_PIPELINES_DIR"),
        help="Directory containing <type>@<name> pipelines (or set RUNDUCT_PIPELINES_DIR)",
    )
    parser.add_argument(
        "--runduct-bin",
        default=os.getenv("RUNDUCT_BIN") or "runduct",
        help="Path to the runduct executable (or set RUNDUCT_BIN)",
    )
    parser.add_argument(
        "--state-base",
        default=os.getenv("RUNDUCT_STATE_BASE") or "/var/lib/runduct",
        help="Base directory of per-pipeline state dirs (default: /var/lib/runduct)",
    )
    parser.add_argument(
        "--draft-dir",
        default=os.getenv("RUNDUCT_DRAFT_DIR") or "/run/runduct-web",
        help="Directory for persisted runtime env drafts in tmpfs (default: /run/runduct-web)",
    )
    parser.add_argument(
        "--host",
        default=os.getenv("RUNDUCT_WEB_HOST") or "127.0.0.1",
        help="Bind host (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("RUNDUCT_WEB_PORT") or "8000"),
        help="Bind port (default: 8000)",
    )
    args = parser.parse_args()

    if not args.pipelines_dir or not str(args.pipelines_dir).strip():
        raise ValueError(
            "pipelines_dir is required (pass as argument or set RUNDUCT_PIPELINES_DIR)"
        )
    pipelines_dir = Path(args.pipelines_dir).expanduser().resolve()
    if not pipelines_dir.is_dir():
        raise FileNotFoundError(f"Pipelines directory not found: {pipelines_dir}")

    cfg = WebConfig(
        pipelines_dir=pipelines_dir,
        runduct_bin=args.runduct_bin,
        state_base=Path(args.state_base).expanduser().resolve(),
        draft_dir=Path(args.draft_dir).expanduser().resolve(),
    )
    uvicorn.run(create_app(cfg), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
