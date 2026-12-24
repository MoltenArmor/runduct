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
    EnvRow,
    JournalPanel,
    JournalPollResult,
    Page,
    PipelineDetail,
    PipelineTopoContent,
    StatusUpdate,
    StepConfContent,
    StepLogsPanel,
    StepLogsUpdate,
    StepScriptContent,
    UnitList,
)
from runduct_web.models import (
    PipelineKind,
    PipelineView,
    RunView,
    StepEvents,
    StepView,
    UnitSnapshot,
    WebConfig,
)
from runduct_web.sources import (
    Systemd,
    fetch_pipelines,
    fetch_runs,
    load_run_env,
    load_step_events,
    parse_env_pairs,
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


async def _read_form(request: Request) -> Mapping[str, list[str]]:
    return parse_qs(
        (await request.body()).decode("utf-8", errors="replace"),
        keep_blank_values=True,
    )


def _get_request_param(
    request: Request,
    form: Mapping[str, list[str]],
    name: str,
) -> str | None:
    if (vals := form.get(name)) and (v := vals[0].strip()):
        return v
    return _get_query_param(request, name)


def _get_env_pairs(
    form: Mapping[str, list[str]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    return (
        tuple(keys) if (keys := form.get("env_key")) is not None else (),
        tuple(vals) if (vals := form.get("env_val")) is not None else (),
    )


def _not_found(detail: str) -> LudicResponse:
    return LudicResponse(
        MessageDanger(Title("Not found"), detail),
        status_code=404,
    )


@dataclass(frozen=True, slots=True)
class _WebViews:
    cfg: WebConfig

    def fetch_run_snapshot(
        self,
        pipeline: PipelineView,
        *,
        run_id: str | None = None,
        select_latest: bool = False,
    ) -> tuple[tuple[RunView, ...], RunView | None, StepEvents]:
        runs = fetch_runs(self.cfg, pipeline.id)
        selected_run = (
            runs[0]
            if select_latest and runs
            else (
                next((r for r in runs if r.run_id == run_id), None)
                if run_id is not None
                else None
            )
        )
        return (
            runs,
            selected_run,
            (
                load_step_events(
                    selected_run.run_dir,
                    is_running=(selected_run.status == "running"),
                )
                if selected_run is not None
                else StepEvents()
            ),
        )

    def fetch_pipeline(
        self,
        pipeline_id: str,
    ) -> tuple[tuple[PipelineView, ...], PipelineView | None]:
        pipelines = fetch_pipelines(self.cfg)
        return pipelines, next((p for p in pipelines if p.id == pipeline_id), None)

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
        run_id: str | None = None,
        selected_step: str | None = None,
        select_latest: bool = False,
        action_error: str | None = None,
        wake_journal: bool = False,
        reset_step_logs: bool = False,
    ) -> StatusUpdate:
        runs, selected_run, events = self.fetch_run_snapshot(
            pipeline, run_id=run_id, select_latest=select_latest
        )
        resolved_run_id = selected_run.run_id if selected_run is not None else None
        return StatusUpdate(
            pipeline=pipeline,
            units=Systemd.fetch_units(pipelines),
            runs=runs,
            run_id=resolved_run_id,
            step_to_status=events.statuses,
            step_to_notification=events.notifications,
            selected_step=(
                selected_step
                if (
                    not reset_step_logs
                    and selected_run is not None
                    and selected_step is not None
                    and selected_step in pipeline.step_map
                )
                else None
            ),
            pipelines=pipelines,
            action_error=action_error,
            wake_journal=wake_journal,
            reset_step_logs=reset_step_logs,
            update_header=(select_latest or resolved_run_id != run_id),
        )

    def dispatch_start(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        raw_env: tuple[tuple[str, ...], tuple[str, ...]],
        *,
        step: str | None = None,
        resume: str | None = None,
        run_id: str | None = None,
        selected_step: str | None = None,
    ) -> StatusUpdate:
        try:
            override_env = parse_env_pairs(*raw_env)
        except ValueError as exc:
            return self.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
                action_error=str(exc),
            )

        try:
            Systemd.start_run(
                self.cfg,
                pipeline,
                step=step,
                resume=resume,
                override_env=override_env or None,
            )
        except RuntimeError as exc:
            return self.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
                action_error=str(exc),
            )

        return self.build_status_update(
            pipelines,
            pipeline,
            select_latest=True,
            wake_journal=True,
            reset_step_logs=True,
        )

    def build_pipeline_detail(
        self,
        pipeline: PipelineView,
        units: UnitSnapshot,
        *,
        run_id: str | None = None,
        step_name: str | None = None,
    ) -> PipelineDetail:
        runs, selected_run, events = self.fetch_run_snapshot(pipeline, run_id=run_id)
        return PipelineDetail(
            pipeline=pipeline,
            units=units,
            runs=runs,
            run_id=selected_run.run_id if selected_run is not None else None,
            step_to_status=events.statuses,
            step_to_notification=events.notifications,
            step_logs=(
                read_step_logs(
                    selected_run.run_dir,
                    step_name,
                    events.statuses.get(step_name),
                    cached_from=events.cached_from.get(step_name),
                    notification=events.notifications.get(step_name),
                )
                if (
                    step_name is not None
                    and step_name in pipeline.step_map
                    and selected_run is not None
                )
                else None
            ),
            env_pairs=pipeline.default_env_pairs,
            run_env=(
                load_run_env(selected_run.run_dir) if selected_run is not None else {}
            ),
        )

    def build_pipeline_page(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        *,
        run_id: str | None = None,
        step_name: str | None = None,
        units: UnitSnapshot | None = None,
    ) -> Page:
        snapshot = units if units is not None else Systemd.fetch_units(pipelines)
        return Page(
            UnitList(
                pipelines=pipelines,
                units=snapshot,
                active_id=pipeline.id,
            ),
            self.build_pipeline_detail(
                pipeline, snapshot, run_id=run_id, step_name=step_name
            ),
            title=f"{pipeline.id} — runduct",
        )


def create_app(cfg: WebConfig) -> LudicApp:
    """Build a stateless LudicApp bound to a fixed pipelines directory."""
    app, views = LudicApp(), _WebViews(cfg)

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
        pipelines = fetch_pipelines(cfg)
        return UnitList(
            pipelines=pipelines,
            units=Systemd.fetch_units(pipelines),
            active_id=_get_query_param(request, "active"),
        )

    @app.get("/partials/env-row")
    def partial_env_row() -> EnvRow:
        return EnvRow()

    @app.delete("/partials/env-row")
    def delete_env_row() -> Response:
        return Response(status_code=200, content="")

    @app.get("/pipelines/{pipeline_id}")
    def pipeline_detail(
        request: Request,
        pipeline_id: str,
    ) -> Page | PipelineDetail | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        run_id, step_name = (
            _get_query_param(request, "run_id"),
            _get_query_param(request, "step"),
        )
        if _is_fragment_request(request):
            return views.build_pipeline_detail(
                pipeline,
                Systemd.fetch_units((pipeline,)),
                run_id=run_id,
                step_name=step_name,
            )
        return views.build_pipeline_page(
            pipelines, pipeline, run_id=run_id, step_name=step_name
        )

    @app.get("/pipelines/{pipeline_id}/topology")
    def pipeline_topology(
        pipeline_id: str,
    ) -> PipelineTopoContent | LudicResponse:
        _, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        return PipelineTopoContent(pipeline=pipeline)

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
            run_id=_get_query_param(request, "run_id"),
            selected_step=_get_query_param(request, "step"),
        )

    @app.post("/pipelines/{pipeline_id}/start")
    async def pipeline_start(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        form = await _read_form(request)
        return views.dispatch_start(
            pipelines,
            pipeline,
            _get_env_pairs(form),
            run_id=_get_query_param(request, "run_id"),
            selected_step=_get_request_param(request, form, "step"),
        )

    @app.post("/pipelines/{pipeline_id}/stop")
    async def pipeline_stop(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        run_id, selected_step = (
            _get_query_param(request, "run_id"),
            _get_request_param(request, await _read_form(request), "step"),
        )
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
                u.unit
                for u in Systemd.fetch_units((pipeline,)).for_pipeline(pipeline.id)
            )

        try:
            Systemd.stop_units(targets)
        except RuntimeError as exc:
            return views.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
                action_error=str(exc),
            )

        return views.build_status_update(
            pipelines,
            pipeline,
            run_id=run_id,
            selected_step=selected_step,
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

        form = await _read_form(request)
        run_id, selected_step = (
            _get_query_param(request, "run_id"),
            _get_request_param(request, form, "step"),
        )
        resume = run_id if pipeline.kind is PipelineKind.ARTIFACT else None
        if (
            pipeline.kind is PipelineKind.ARTIFACT
            and step_view.inputs
            and resume is None
        ):
            return views.build_status_update(
                pipelines,
                pipeline,
                selected_step=selected_step,
                action_error=f"Step {step!r} requires upstream inputs; select a previous run first",
            )

        return views.dispatch_start(
            pipelines,
            pipeline,
            _get_env_pairs(form),
            step=step,
            resume=resume,
            run_id=run_id,
            selected_step=selected_step,
        )

    @app.get("/pipelines/{pipeline_id}/step-logs")
    def step_logs(
        request: Request,
        pipeline_id: str,
    ) -> StepLogsUpdate | StepLogsPanel | LudicResponse:
        _, pipeline = views.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        run_id, step, is_poll = (
            _get_query_param(request, "run_id"),
            _get_query_param(request, "step"),
            _get_query_param(request, "poll") == "1",
        )
        if step is not None and step not in pipeline.step_map:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")

        runs, selected_run, events = views.fetch_run_snapshot(pipeline, run_id=run_id)
        if step is None:
            return StepLogsUpdate(
                pipeline=pipeline,
                runs=runs,
                run_id=selected_run.run_id if selected_run is not None else None,
                step_to_status=events.statuses,
                step_to_notification=events.notifications,
            )

        if selected_run is None:
            return StepLogsUpdate(
                pipeline=pipeline,
                runs=runs,
                run_id=None,
                step_to_status=events.statuses,
                step_to_notification=events.notifications,
                message=(
                    f"Run {run_id!r} not found for {pipeline.id}."
                    if run_id is not None
                    else (
                        f"No recorded runs yet for {pipeline.id}." if not runs else None
                    )
                ),
            )

        logs = read_step_logs(
            selected_run.run_dir,
            step,
            events.statuses.get(step),
            cached_from=events.cached_from.get(step),
            notification=events.notifications.get(step),
        )
        if is_poll:
            return StepLogsPanel(
                pipeline_id=pipeline.id,
                run_id=selected_run.run_id,
                step_logs=logs,
            )

        return StepLogsUpdate(
            pipeline=pipeline,
            runs=runs,
            run_id=selected_run.run_id,
            step_to_status=events.statuses,
            step_to_notification=events.notifications,
            step_logs=logs,
        )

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
            return JournalPollResult(
                pipeline_id=pipeline.id,
                batch=Systemd.fetch_journal(pipeline.journal_units, cursor=cursor),
                is_busy=is_busy,
                had_cursor=cursor is not None,
            )

        return JournalPanel(
            pipeline_id=pipeline.id,
            batch=Systemd.fetch_journal(pipeline.journal_units),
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

    uvicorn.run(
        create_app(
            WebConfig(
                pipelines_dir=pipelines_dir,
                runduct_bin=args.runduct_bin,
                state_base=Path(args.state_base).expanduser().resolve(),
            )
        ),
        host=args.host,
        port=args.port,
    )


if __name__ == "__main__":
    main()
