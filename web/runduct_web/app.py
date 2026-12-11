# pyright: standard
"""Ludic ASGI application and CLI entrypoint for runduct-web."""

import argparse
import os
from pathlib import Path

from ludic.base import BaseElement
from ludic.catalog.messages import MessageDanger, Title
from ludic.catalog.pages import HtmlPage
from ludic.html import div
from ludic.web import LudicApp, LudicResponse, Request

from runduct_web.components import (
    render_empty_main,
    render_journal_panel,
    render_journal_poll,
    render_page,
    render_pipeline_detail,
    render_status_panel,
    render_step_logs,
    render_unit_list,
)
from runduct_web.models import PipelineView, RunView, UnitAction, WebConfig
from runduct_web.sources import (
    fetch_journal,
    fetch_pipelines,
    fetch_runs,
    fetch_unit_state,
    fetch_unit_states,
    load_step_statuses,
    read_step_logs,
    run_unit_action,
)


def _is_fragment_request(request: Request) -> bool:
    return (
        request.headers.get("HX-Request") == "true"
        and request.headers.get("HX-Boosted") != "true"
    )


def _select_run(
    runs: tuple[RunView, ...],
    requested_id: str | None,
) -> RunView | None:
    if not runs:
        return None
    if requested_id:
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


def create_app(cfg: WebConfig) -> LudicApp:
    """Build a stateless LudicApp bound to a fixed pipelines directory."""
    app = LudicApp()

    @app.get("/")
    def index() -> HtmlPage:
        try:
            pipelines = fetch_pipelines(cfg)
        except (OSError, RuntimeError, ValueError, TypeError) as exc:
            return render_page(
                "runduct",
                render_unit_list((), {}),
                render_empty_main(str(cfg.pipelines_dir), error=str(exc)),
            )

        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        if not pipelines:
            return render_page(
                "runduct",
                render_unit_list(pipelines, unit_to_state),
                render_empty_main(str(cfg.pipelines_dir)),
            )

        first = pipelines[0]
        state = fetch_unit_state(first.unit)
        runs = fetch_runs(cfg, first.id)
        selected_run = runs[0] if runs else None
        statuses = load_step_statuses(selected_run.run_dir) if selected_run else {}
        journal = fetch_journal(first.unit)
        return render_page(
            f"{first.id} — runduct",
            render_unit_list(pipelines, unit_to_state, active_id=first.id),
            render_pipeline_detail(
                first, state, runs, selected_run, statuses, None, journal
            ),
        )

    @app.get("/partials/units")
    def partial_units(request: Request) -> BaseElement:
        active_id = request.query_params.get("active")
        pipelines = fetch_pipelines(cfg)
        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        return render_unit_list(pipelines, unit_to_state, active_id=active_id)

    @app.get("/pipelines/{pipeline_id}")
    def pipeline_detail(
        request: Request,
        pipeline_id: str,
    ) -> HtmlPage | BaseElement | LudicResponse:
        pipelines, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        state = fetch_unit_state(pipeline.unit)
        runs = fetch_runs(cfg, pipeline.id)
        selected_run = _select_run(runs, request.query_params.get("run_id"))
        statuses = load_step_statuses(selected_run.run_dir) if selected_run else {}

        step_logs = None
        if (
            (step_name := request.query_params.get("step"))
            and step_name in pipeline.step_map
            and selected_run is not None
        ):
            step_logs = read_step_logs(
                selected_run.run_dir,
                step_name,
                statuses.get(step_name),
            )

        journal = fetch_journal(pipeline.unit)
        detail = render_pipeline_detail(
            pipeline, state, runs, selected_run, statuses, step_logs, journal
        )
        if _is_fragment_request(request):
            return detail

        unit_to_state = fetch_unit_states(tuple(p.unit for p in pipelines))
        return render_page(
            f"{pipeline.id} — runduct",
            render_unit_list(pipelines, unit_to_state, active_id=pipeline.id),
            detail,
        )

    @app.get("/pipelines/{pipeline_id}/status")
    def pipeline_status(pipeline_id: str) -> BaseElement | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        return render_status_panel(pipeline, fetch_unit_state(pipeline.unit))

    @app.post("/pipelines/{pipeline_id}/{action}")
    def pipeline_action(
        pipeline_id: str,
        action: str,
    ) -> BaseElement | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        try:
            unit_action = UnitAction(action)
        except ValueError:
            return LudicResponse(
                MessageDanger(Title("Invalid action"), f"Unsupported action: {action}"),
                status_code=400,
            )

        error: str | None = None
        try:
            run_unit_action(pipeline.unit, unit_action)
        except RuntimeError as exc:
            error = str(exc)
        return render_status_panel(
            pipeline,
            fetch_unit_state(pipeline.unit),
            action_error=error,
        )

    @app.get("/pipelines/{pipeline_id}/steps/{step}/logs")
    def step_logs_view(
        request: Request,
        pipeline_id: str,
        step: str,
    ) -> BaseElement | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if step not in pipeline.step_map:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")

        runs = fetch_runs(cfg, pipeline.id)
        requested_run = request.query_params.get("run_id")
        selected_run = _select_run(runs, requested_run)
        if selected_run is None:
            msg = (
                f"Run {requested_run!r} not found for {pipeline.id}."
                if requested_run
                else f"No recorded runs yet for {pipeline.id}."
            )
            return render_step_logs(pipeline.id, None, message=msg)

        statuses = load_step_statuses(selected_run.run_dir)
        logs = read_step_logs(selected_run.run_dir, step, statuses.get(step))
        return render_step_logs(pipeline.id, logs)

    @app.get("/pipelines/{pipeline_id}/logs")
    def pipeline_logs(
        request: Request,
        pipeline_id: str,
    ) -> BaseElement | div | LudicResponse:
        _, pipeline = _lookup_pipeline(cfg, pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")

        state = fetch_unit_state(pipeline.unit)
        if request.query_params.get("poll") == "1":
            cursor = request.query_params.get("cursor")
            batch = fetch_journal(pipeline.unit, cursor=cursor)
            return render_journal_poll(
                pipeline.id,
                batch,
                state.is_busy,
                had_cursor=bool(cursor),
            )

        batch = fetch_journal(pipeline.unit)
        return render_journal_panel(pipeline.id, batch, state.is_busy)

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

    cfg = WebConfig(
        pipelines_dir=pipelines_dir,
        runduct_bin=args.runduct_bin,
        state_base=Path(args.state_base).expanduser().resolve(),
    )
    uvicorn.run(create_app(cfg), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
