# pyright: standard
"""Ludic ASGI application and CLI entrypoint for runduct-web."""

import argparse
import os
from pathlib import Path
from urllib.parse import parse_qs

from ludic.catalog.messages import MessageDanger, Title
from ludic.web import LudicApp, LudicResponse, Request

from runduct_web.components import (
    EmptyMain,
    JournalPanel,
    JournalPollResult,
    Page,
    PipelineDetail,
    StatusUpdate,
    StepLogsPanel,
    StepScriptContent,
    UnitList,
)
from runduct_web.models import PipelineView, RunView, UnitAction, WebConfig
from runduct_web.sources import (
    clear_override_env,
    fetch_journal,
    fetch_pipelines,
    fetch_runs,
    fetch_unit_state,
    fetch_unit_states,
    load_step_statuses,
    parse_env_json,
    read_step_logs,
    read_step_script,
    run_unit_action,
    write_override_env,
)


def _is_fragment_request(request: Request) -> bool:
    return (
        request.headers.get("HX-Request") == "true"
        and request.headers.get("HX-Boosted") != "true"
    )


def _query_param(request: Request, name: str) -> str | None:
    if (raw := request.query_params.get(name)) is None:
        return None
    return v if (v := raw.strip()) else None


async def _read_env_json(request: Request) -> str | None:
    body = (await request.body()).decode("utf-8", errors="replace")
    form = parse_qs(body, keep_blank_values=True)
    return vals[0] if (vals := form.get("env_json")) else None


def _select_run(
    runs: tuple[RunView, ...],
    requested_id: str | None,
) -> RunView | None:
    if not runs:
        return None
    if requested_id is not None:
        for run in runs:
            if run.run_id == requested_id:
                return run
        return None
    return runs[0]


def _lookup_pipeline(
    cfg: WebConfig,
    pipeline_id: str,
) -> tuple[tuple[PipelineView, ...], PipelineView | None]:
    pipelines = fetch_pipelines(cfg)
    id_to_pipeline = {p.id: p for p in pipelines}
    return pipelines, id_to_pipeline.get(pipeline_id)


def _not_found(detail: str) -> LudicResponse:
    return LudicResponse(
        MessageDanger(Title("Not found"), detail),
        status_code=404,
    )


def _build_status_update(
    cfg: WebConfig,
    pipelines: tuple[PipelineView, ...],
    pipeline: PipelineView,
    *,
    action_error: str | None = None,
    force_poll: bool = False,
    wake_journal: bool = False,
    reset_step_logs: bool = False,
    from_poll: bool = False,
) -> StatusUpdate:
    state = fetch_unit_state(pipeline.unit)
    runs = fetch_runs(cfg, pipeline.id)
    selected_run = runs[0] if runs else None
    statuses = load_step_statuses(selected_run.run_dir) if selected_run else {}
    unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
    return StatusUpdate(
        pipeline=pipeline,
        state=state,
        runs=runs,
        selected_run=selected_run,
        step_statuses=statuses,
        pipelines=pipelines,
        unit_to_state=unit_to_state,
        action_error=action_error,
        force_poll=force_poll,
        wake_journal=wake_journal,
        reset_step_logs=(reset_step_logs or (from_poll and not state.is_busy)),
    )


def create_app(cfg: WebConfig) -> LudicApp:
    """Build a stateless LudicApp bound to a fixed pipelines directory."""
    app = LudicApp()

    @app.get("/")
    def index() -> Page:
        try:
            pipelines = fetch_pipelines(cfg)
        except (OSError, RuntimeError, ValueError, TypeError) as exc:
            return Page(
                UnitList(pipelines=(), unit_to_state={}),
                EmptyMain(pipelines_dir=str(cfg.pipelines_dir), error=str(exc)),
                title="runduct",
            )

        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        if not pipelines:
            return Page(
                UnitList(pipelines=pipelines, unit_to_state=unit_to_state),
                EmptyMain(pipelines_dir=str(cfg.pipelines_dir)),
                title="runduct",
            )

        first = pipelines[0]
        state = fetch_unit_state(first.unit)
        runs = fetch_runs(cfg, first.id)
        selected_run = runs[0] if runs else None
        statuses = load_step_statuses(selected_run.run_dir) if selected_run else {}
        journal = fetch_journal(first.unit)
        return Page(
            UnitList(
                pipelines=pipelines,
                unit_to_state=unit_to_state,
                active_id=first.id,
            ),
            PipelineDetail(
                pipeline=first,
                state=state,
                runs=runs,
                selected_run=selected_run,
                step_statuses=statuses,
                journal=journal,
            ),
            title=f"{first.id} — runduct",
        )

    @app.get("/partials/units")
    def partial_units(request: Request) -> UnitList:
        active_id = _query_param(request, "active")
        pipelines = fetch_pipelines(cfg)
        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        return UnitList(
            pipelines=pipelines,
            unit_to_state=unit_to_state,
            active_id=active_id,
        )

    @app.get("/pipelines/{pipeline_id}")
    def pipeline_detail(
        request: Request,
        pipeline_id: str,
    ) -> Page | PipelineDetail | LudicResponse:
        pipelines, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        state = fetch_unit_state(pipeline.unit)
        runs = fetch_runs(cfg, pipeline.id)
        selected_run = _select_run(runs, _query_param(request, "run_id"))
        statuses = load_step_statuses(selected_run.run_dir) if selected_run else {}

        step_logs = None
        if (
            (step_name := _query_param(request, "step")) is not None
            and step_name in pipeline.step_map
            and selected_run is not None
        ):
            step_logs = read_step_logs(
                selected_run.run_dir,
                step_name,
                statuses.get(step_name),
            )

        journal = fetch_journal(pipeline.unit)
        detail = PipelineDetail(
            pipeline=pipeline,
            state=state,
            runs=runs,
            selected_run=selected_run,
            step_statuses=statuses,
            step_logs=step_logs,
            step_logs_live=(
                state.is_busy
                and step_logs is not None
                and step_logs.status == "running"
            ),
            journal=journal,
        )
        if _is_fragment_request(request):
            return detail

        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        return Page(
            UnitList(
                pipelines=pipelines,
                unit_to_state=unit_to_state,
                active_id=pipeline.id,
            ),
            detail,
            title=f"{pipeline.id} — runduct",
        )

    @app.get("/pipelines/{pipeline_id}/status")
    def pipeline_status(
        request: Request,
        pipeline_id: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        return _build_status_update(
            cfg,
            pipelines,
            pipeline,
            from_poll=(_query_param(request, "polling") == "1"),
        )

    @app.post("/pipelines/{pipeline_id}/{action}")
    async def pipeline_action(
        request: Request,
        pipeline_id: str,
        action: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        try:
            unit_action = UnitAction(action)
        except ValueError:
            return LudicResponse(
                MessageDanger(Title("Invalid action"), f"Unsupported action: {action}"),
                status_code=400,
            )

        wrote_override = False
        if unit_action in (UnitAction.START, UnitAction.RESTART):
            try:
                env = parse_env_json(await _read_env_json(request))
            except (ValueError, TypeError) as exc:
                return _build_status_update(
                    cfg, pipelines, pipeline, action_error=str(exc)
                )
            if unit_action is UnitAction.START and fetch_unit_state(pipeline.unit).is_busy:
                return _build_status_update(
                    cfg,
                    pipelines,
                    pipeline,
                    action_error=f"Unit {pipeline.unit} is already running",
                )
            try:
                wrote_override = (
                    write_override_env(cfg.env_dir, pipeline.id, env=env) is not None
                )
            except OSError as exc:
                return _build_status_update(
                    cfg, pipelines, pipeline, action_error=str(exc)
                )

        error: str | None = None
        try:
            run_unit_action(pipeline.unit, unit_action)
        except RuntimeError as exc:
            error = str(exc)
            if wrote_override:
                clear_override_env(cfg.env_dir, pipeline.id)
        return _build_status_update(
            cfg,
            pipelines,
            pipeline,
            action_error=error,
            force_poll=(error is None),
            wake_journal=(error is None),
            reset_step_logs=(
                error is None and unit_action in (UnitAction.START, UnitAction.RESTART)
            ),
        )

    @app.post("/pipelines/{pipeline_id}/steps/{step}/run")
    async def step_run(
        request: Request,
        pipeline_id: str,
        step: str,
    ) -> StatusUpdate | LudicResponse:
        pipelines, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if (step_view := pipeline.step_map.get(step)) is None:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")
        if pipeline.kind == "stream":
            return LudicResponse(
                MessageDanger(
                    Title("Invalid action"),
                    "stream pipelines do not support single-step execution",
                ),
                status_code=400,
            )

        state = fetch_unit_state(pipeline.unit)
        if state.is_busy:
            return _build_status_update(
                cfg,
                pipelines,
                pipeline,
                action_error=f"Cannot run step {step!r} while {pipeline.unit} is {state.active}",
            )

        try:
            env = parse_env_json(await _read_env_json(request))
        except (ValueError, TypeError) as exc:
            return _build_status_update(
                cfg, pipelines, pipeline, action_error=str(exc)
            )

        resume = _query_param(request, "run_id") if pipeline.kind == "dag" else None
        if pipeline.kind == "dag" and step_view.inputs and resume is None:
            return _build_status_update(
                cfg,
                pipelines,
                pipeline,
                action_error=f"Step {step!r} requires upstream inputs; select a previous run first",
            )

        try:
            write_override_env(
                cfg.env_dir,
                pipeline.id,
                step=step,
                resume=resume,
                env=env,
            )
        except OSError as exc:
            return _build_status_update(
                cfg, pipelines, pipeline, action_error=str(exc)
            )

        error: str | None = None
        try:
            run_unit_action(pipeline.unit, UnitAction.START)
        except RuntimeError as exc:
            error = str(exc)
            clear_override_env(cfg.env_dir, pipeline.id)
        return _build_status_update(
            cfg,
            pipelines,
            pipeline,
            action_error=error,
            force_poll=(error is None),
            wake_journal=(error is None),
            reset_step_logs=(error is None),
        )

    @app.get("/pipelines/{pipeline_id}/steps/{step}/logs")
    def step_logs_view(
        request: Request,
        pipeline_id: str,
        step: str,
    ) -> StepLogsPanel | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if step not in pipeline.step_map:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")

        runs = fetch_runs(cfg, pipeline.id)
        requested_run = _query_param(request, "run_id")
        selected_run = _select_run(runs, requested_run)
        if selected_run is None:
            msg = (
                f"Run {requested_run!r} not found for {pipeline.id}."
                if requested_run is not None
                else f"No recorded runs yet for {pipeline.id}."
            )
            return StepLogsPanel(pipeline_id=pipeline.id, message=msg)

        state = fetch_unit_state(pipeline.unit)
        statuses = load_step_statuses(selected_run.run_dir)
        logs = read_step_logs(selected_run.run_dir, step, statuses.get(step))
        return StepLogsPanel(
            pipeline_id=pipeline.id,
            step_logs=logs,
            is_live=(state.is_busy and logs.status == "running"),
        )

    @app.get("/pipelines/{pipeline_id}/steps/{step}/script")
    def step_script_view(
        pipeline_id: str,
        step: str,
    ) -> StepScriptContent | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if (step_view := pipeline.step_map.get(step)) is None:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")

        entry = step_view.entry or (pipeline.root / step / "run")
        return StepScriptContent(script=read_step_script(entry, step))

    @app.get("/pipelines/{pipeline_id}/logs")
    def pipeline_logs(
        request: Request,
        pipeline_id: str,
    ) -> JournalPanel | JournalPollResult | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        state = fetch_unit_state(pipeline.unit)
        if _query_param(request, "poll") == "1":
            cursor = _query_param(request, "cursor")
            batch = fetch_journal(pipeline.unit, cursor=cursor)
            return JournalPollResult(
                pipeline_id=pipeline.id,
                batch=batch,
                is_busy=state.is_busy,
                had_cursor=cursor is not None,
            )

        batch = fetch_journal(pipeline.unit)
        return JournalPanel(
            pipeline_id=pipeline.id,
            batch=batch,
            is_busy=state.is_busy,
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
        "--env-dir",
        default=os.getenv("RUNDUCT_ENV_DIR") or "/run/runduct/envs",
        help="Directory for one-shot systemd override env files (default: /run/runduct/envs)",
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
        env_dir=Path(args.env_dir).expanduser().resolve(),
    )
    uvicorn.run(create_app(cfg), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
