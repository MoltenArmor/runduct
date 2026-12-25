# pyright: standard
"""Ludic ASGI application and CLI entrypoint for runduct-web."""

import argparse
import base64
import hmac
import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs

from ludic.catalog.messages import MessageDanger, Title
from ludic.web import LudicApp, LudicResponse, Request
from ludic.web.responses import Response
from starlette.datastructures import Headers
from starlette.middleware import Middleware
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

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


def _getenv_safe(name: str) -> str | None:
    if (raw := os.getenv(name)) is None:
        return None
    return v if (v := raw.strip()) else None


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


def _api_error(detail: str, *, status_code: int) -> JSONResponse:
    return JSONResponse({"error": detail}, status_code=status_code)


def _parse_basic_auth(raw: str) -> tuple[str, str]:
    user, sep, password = raw.rstrip("\r\n").partition(":")
    if not sep or not user or not password:
        raise ValueError("Basic auth credentials must be 'user:password'")
    return user, password


def _is_authorized(header: str | None, expected: tuple[str, str]) -> bool:
    if header is None:
        return False
    scheme, sep, token = header.partition(" ")
    if not sep or scheme.lower() != "basic":
        return False
    try:
        user, sep, password = (
            base64.b64decode(token.strip(), validate=True)
            .decode("utf-8")
            .partition(":")
        )
    except ValueError, UnicodeDecodeError:
        return False
    return (
        bool(sep)
        and hmac.compare_digest(user, expected[0])
        and hmac.compare_digest(password, expected[1])
    )


class _BasicAuthMiddleware:
    def __init__(self, app: ASGIApp, *, auth: tuple[str, str]) -> None:
        self.app, self.auth = app, auth

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and not _is_authorized(
            Headers(scope=scope).get("authorization"), self.auth
        ):
            headers = {"WWW-Authenticate": 'Basic realm="runduct"'}
            await (
                JSONResponse(
                    {"error": "Authentication required"},
                    status_code=401,
                    headers=headers,
                )
                if scope["path"].startswith("/api/")
                else Response(
                    "Authentication required",
                    status_code=401,
                    headers=headers,
                )
            )(scope, receive, send)
            return
        await self.app(scope, receive, send)


async def _read_json_object(request: Request) -> Mapping[str, object]:
    if not (raw := await request.body()).strip():
        return {}
    try:
        data = cast(object, json.loads(raw))
    except ValueError as exc:
        raise ValueError(f"Invalid JSON body: {exc}") from exc
    if not isinstance(data, dict):
        raise TypeError("Request body must be a JSON object")
    return cast(dict[str, object], data)


def _parse_api_env(raw: object) -> Mapping[str, str]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise TypeError("'env' must be a JSON object")
    env: dict[str, str] = {}
    seen: set[str] = set()
    for raw_key, val in cast(dict[object, object], raw).items():
        if not isinstance(raw_key, str):
            raise TypeError("Environment variable names must be strings")
        if not isinstance(val, str):
            raise TypeError(
                f"Environment variable value for {raw_key!r} must be a string"
            )
        if not (key := raw_key.strip()):
            raise ValueError("Environment variable name cannot be empty")
        if "=" in key or "\0" in key:
            raise ValueError(f"Invalid environment variable name: {key!r}")
        if key in seen:
            raise ValueError(f"Duplicate environment variable name: {key!r}")
        seen.add(key)
        if not val:
            continue
        env[key] = val
    return env


def _parse_optional_str(body: Mapping[str, object], key: str) -> str | None:
    if (val := body.get(key)) is None:
        return None
    if not isinstance(val, str):
        raise TypeError(f"'{key}' must be a string")
    return v if (v := val.strip()) else None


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
                override_env=override_env if override_env else None,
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
    app, views = (
        LudicApp(
            middleware=(
                [Middleware(_BasicAuthMiddleware, auth=cfg.auth)]
                if cfg.auth is not None
                else None
            )
        ),
        _WebViews(cfg),
    )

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

    if cfg.enable_api:

        @app.get("/api/pipelines")
        def api_list_pipelines() -> JSONResponse:
            try:
                pipelines = fetch_pipelines(cfg)
            except (OSError, RuntimeError, ValueError, TypeError) as exc:
                return _api_error(str(exc), status_code=500)
            units = Systemd.fetch_units(pipelines)
            return JSONResponse(
                {
                    "pipelines": [
                        {
                            **p.to_json(),
                            "active_units": [
                                u.to_json() for u in units.for_pipeline(p.id)
                            ],
                        }
                        for p in pipelines
                    ],
                    "systemd_error": units.error,
                }
            )

        @app.get("/api/pipelines/{pipeline_id}")
        def api_get_pipeline(pipeline_id: str) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            units = Systemd.fetch_units((pipeline,))
            return JSONResponse(
                {
                    **pipeline.to_json(),
                    "active_units": [
                        u.to_json() for u in units.for_pipeline(pipeline.id)
                    ],
                    "systemd_error": units.error,
                }
            )

        @app.post("/api/pipelines/{pipeline_id}/run")
        async def api_run_pipeline(request: Request, pipeline_id: str) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            try:
                body = await _read_json_object(request)
                if unknown := sorted(set(body) - {"env", "step", "resume"}):
                    raise ValueError(f"Unknown fields: {', '.join(unknown)}")
                override_env, step, resume = (
                    _parse_api_env(body.get("env")),
                    _parse_optional_str(body, "step"),
                    _parse_optional_str(body, "resume"),
                )
            except (ValueError, TypeError) as exc:
                return _api_error(str(exc), status_code=400)

            if resume is not None and pipeline.kind is not PipelineKind.ARTIFACT:
                return _api_error(
                    f"{pipeline.kind} pipelines do not support 'resume'",
                    status_code=400,
                )
            if step is not None:
                if pipeline.kind is PipelineKind.STREAM:
                    return _api_error(
                        "stream pipelines do not support single-step execution",
                        status_code=400,
                    )
                if (step_view := pipeline.step_map.get(step)) is None:
                    return _api_error(
                        f"Unknown step {step!r} on pipeline {pipeline.id!r}",
                        status_code=404,
                    )
                if (
                    pipeline.kind is PipelineKind.ARTIFACT
                    and step_view.inputs
                    and resume is None
                ):
                    return _api_error(
                        f"Step {step!r} requires upstream inputs; provide 'resume'",
                        status_code=400,
                    )

            try:
                unit = Systemd.start_run(
                    cfg,
                    pipeline,
                    step=step,
                    resume=resume,
                    override_env=override_env if override_env else None,
                )
            except RuntimeError as exc:
                msg = str(exc)
                return _api_error(
                    msg,
                    status_code=409 if "reached concurrency limit" in msg else 500,
                )

            return JSONResponse(
                {"pipeline_id": pipeline.id, "unit": unit},
                status_code=202,
            )

        @app.post("/api/pipelines/{pipeline_id}/stop")
        async def api_stop_pipeline(request: Request, pipeline_id: str) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            try:
                body = await _read_json_object(request)
                if unknown := sorted(set(body) - {"unit"}):
                    raise ValueError(f"Unknown fields: {', '.join(unknown)}")
                unit = _parse_optional_str(body, "unit")
            except (ValueError, TypeError) as exc:
                return _api_error(str(exc), status_code=400)

            if unit is not None:
                if not pipeline.matches_unit(unit):
                    return _api_error(
                        f"Unit {unit!r} does not belong to {pipeline.id}",
                        status_code=400,
                    )
                targets: tuple[str, ...] = (unit,)
            else:
                snapshot = Systemd.fetch_units((pipeline,))
                if snapshot.error is not None:
                    return _api_error(snapshot.error, status_code=500)
                targets = tuple(u.unit for u in snapshot.for_pipeline(pipeline.id))

            try:
                Systemd.stop_units(targets)
            except RuntimeError as exc:
                return _api_error(str(exc), status_code=500)

            return JSONResponse(
                {"pipeline_id": pipeline.id, "stopped_units": list(targets)},
                status_code=202,
            )

        @app.get("/api/pipelines/{pipeline_id}/runs")
        def api_list_runs(pipeline_id: str) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            return JSONResponse(
                {
                    "pipeline_id": pipeline.id,
                    "runs": [r.to_json() for r in fetch_runs(cfg, pipeline.id)],
                }
            )

        @app.get("/api/pipelines/{pipeline_id}/runs/{run_id}")
        def api_get_run(pipeline_id: str, run_id: str) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            _, selected_run, events = views.fetch_run_snapshot(pipeline, run_id=run_id)
            if selected_run is None:
                return _api_error(
                    f"Run {run_id!r} not found for {pipeline.id}",
                    status_code=404,
                )
            return JSONResponse(
                {
                    **selected_run.to_json(),
                    "env": dict(load_run_env(selected_run.run_dir)),
                    "steps": {
                        name: {
                            "status": events.statuses.get(name),
                            "cached_from": events.cached_from.get(name),
                            "notification": events.notifications.get(name),
                        }
                        for name in dict.fromkeys(
                            (
                                *(s.name for s in pipeline.steps),
                                *events.statuses,
                                *events.cached_from,
                                *events.notifications,
                            )
                        )
                    },
                }
            )

        @app.get("/api/pipelines/{pipeline_id}/runs/{run_id}/steps/{step}/logs")
        def api_get_step_logs(
            pipeline_id: str,
            run_id: str,
            step: str,
        ) -> JSONResponse:
            _, pipeline = views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            if step not in pipeline.step_map:
                return _api_error(
                    f"Unknown step {step!r} on pipeline {pipeline.id!r}",
                    status_code=404,
                )
            _, selected_run, events = views.fetch_run_snapshot(pipeline, run_id=run_id)
            if selected_run is None:
                return _api_error(
                    f"Run {run_id!r} not found for {pipeline.id}",
                    status_code=404,
                )
            return JSONResponse(
                read_step_logs(
                    selected_run.run_dir,
                    step,
                    events.statuses.get(step),
                    cached_from=events.cached_from.get(step),
                    notification=events.notifications.get(step),
                ).to_json()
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
        default=_getenv_safe("RUNDUCT_PIPELINES_DIR"),
        help="Directory containing <type>@<name> pipelines (or set RUNDUCT_PIPELINES_DIR)",
    )
    parser.add_argument(
        "--runduct-bin",
        default=None,
        help="Path to the runduct executable (or set RUNDUCT_BIN)",
    )
    parser.add_argument(
        "--state-base",
        default=None,
        help="Base directory of per-pipeline state dirs (default: /var/lib/runduct)",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="Bind TCP host (default: $RUNDUCT_WEB_HOST or 127.0.0.1)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Bind TCP port (default: $RUNDUCT_WEB_PORT or 8000)",
    )
    parser.add_argument(
        "--uds",
        default=_getenv_safe("RUNDUCT_WEB_UDS"),
        help="Bind Unix domain socket path instead of TCP (or set RUNDUCT_WEB_UDS)",
    )
    parser.add_argument(
        "--auth-file",
        default=_getenv_safe("RUNDUCT_WEB_AUTH_FILE"),
        help=(
            "Path to file containing HTTP Basic Auth 'user:password' "
            "(or set RUNDUCT_WEB_AUTH_FILE / RUNDUCT_WEB_AUTH, or provide systemd credential 'runduct-web-auth')"
        ),
    )
    parser.add_argument(
        "--enable-api",
        action="store_true",
        default=(
            (v := _getenv_safe("RUNDUCT_WEB_ENABLE_API")) is not None
            and v.lower() in ("1", "true", "yes")
        ),
        help="Enable JSON REST API under /api/* (or set RUNDUCT_WEB_ENABLE_API=1)",
    )
    args = parser.parse_args()

    uds = v if args.uds is not None and (v := str(args.uds).strip()) else None
    if uds is not None and (args.host is not None or args.port is not None):
        parser.error("--uds cannot be combined with --host or --port")

    auth_file, auth_env = (
        v
        if args.auth_file is not None and (v := str(args.auth_file).strip())
        else None,
        os.getenv("RUNDUCT_WEB_AUTH"),
    )
    if auth_file is not None and auth_env is not None:
        parser.error("--auth-file cannot be combined with RUNDUCT_WEB_AUTH")
    del parser

    auth: tuple[str, str] | None = None
    if auth_file is not None:
        auth = _parse_basic_auth(
            Path(auth_file).expanduser().read_text(encoding="utf-8")
        )
    elif auth_env is not None:
        auth = _parse_basic_auth(auth_env)
    elif (creds_dir := _getenv_safe("CREDENTIALS_DIRECTORY")) is not None and (
        cred_file := Path(creds_dir) / "runduct-web-auth"
    ).is_file():
        auth = _parse_basic_auth(cred_file.read_text(encoding="utf-8"))
    del auth_file, auth_env

    if args.pipelines_dir is None or not (tmp := str(args.pipelines_dir).strip()):
        raise ValueError(
            "pipelines_dir is required (pass as argument or set RUNDUCT_PIPELINES_DIR)"
        )
    pipelines_dir = Path(tmp).expanduser().resolve()
    del tmp
    if not pipelines_dir.is_dir():
        raise FileNotFoundError(f"Pipelines directory not found: {pipelines_dir}")

    app = create_app(
        WebConfig(
            pipelines_dir=pipelines_dir,
            runduct_bin=(
                args.runduct_bin
                if args.runduct_bin is not None
                else (
                    v if (v := _getenv_safe("RUNDUCT_BIN")) is not None else "runduct"
                )
            ),
            state_base=Path(
                args.state_base
                if args.state_base is not None
                else (
                    v
                    if (v := _getenv_safe("RUNDUCT_STATE_BASE")) is not None
                    else "/var/lib/runduct"
                )
            )
            .expanduser()
            .resolve(),
            auth=auth,
            enable_api=args.enable_api,
        )
    )
    del pipelines_dir, auth

    if uds is not None:
        uvicorn.run(app, uds=str(Path(uds).expanduser()))
    else:
        uvicorn.run(
            app,
            host=(
                args.host
                if args.host is not None
                else (
                    v
                    if (v := _getenv_safe("RUNDUCT_WEB_HOST")) is not None
                    else "127.0.0.1"
                )
            ),
            port=(
                args.port
                if args.port is not None
                else (
                    int(v)
                    if (v := _getenv_safe("RUNDUCT_WEB_PORT")) is not None
                    else 8000
                )
            ),
        )


if __name__ == "__main__":
    main()
