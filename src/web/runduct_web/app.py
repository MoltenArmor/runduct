# pyright: standard
"""Stateless Ludic ASGI application factories for runduct-web and runduct-api."""

import asyncio
import base64
import contextlib
import hmac
import json
import os
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import cast, final
from urllib.parse import parse_qs

from ludic.catalog.messages import MessageDanger, Title
from ludic.web import LudicApp, Request
from ludic.web.responses import Response
from sse_starlette import EventSourceResponse, ServerSentEvent
from starlette.datastructures import Headers
from starlette.middleware import Middleware
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from runduct_web.components import (
    EmptyMain,
    EnvRow,
    JournalLine,
    JournalPanel,
    Page,
    PipelineDetail,
    PipelineTopoContent,
    StatusUpdate,
    StepConfContent,
    StepLogsPanel,
    TopologyPanel,
    UnitList,
)
from runduct_web.models import (
    PipelineKind,
    PipelineView,
    RunDetailView,
    RunStatus,
    RunView,
    StepLogs,
    StepStateView,
    StepStatus,
    StepView,
    UnitSnapshot,
    WebConfig,
    strip_or_none,
)
from runduct_web.sources import (
    PathWatcher,
    Runduct,
    Systemd,
    parse_env_mapping,
    parse_env_pairs,
    read_step_logs,
)

type _ErrorResponse = tuple[MessageDanger, int]


def _getenv_safe(name: str) -> str | None:
    return strip_or_none(os.getenv(name))


def _is_fragment_request(request: Request) -> bool:
    return (
        request.headers.get("HX-Request") == "true"
        and request.headers.get("HX-Boosted") != "true"
    )


def _get_query_param(request: Request, name: str) -> str | None:
    return strip_or_none(request.query_params.get(name))


async def _read_form(request: Request) -> Mapping[str, tuple[str, ...]]:
    return {
        k: tuple(v)
        for k, v in parse_qs(
            (await request.body()).decode("utf-8", errors="replace"),
            keep_blank_values=True,
        ).items()
    }


def _get_request_param(
    request: Request,
    form: Mapping[str, tuple[str, ...]],
    name: str,
) -> str | None:
    if (vals := form.get(name)) and (v := vals[0].strip()):
        return v
    return _get_query_param(request, name)


def _get_env_pairs(
    form: Mapping[str, tuple[str, ...]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    return (
        keys if (keys := form.get("env_key")) is not None else (),
        vals if (vals := form.get("env_val")) is not None else (),
    )


def _not_found(detail: str) -> _ErrorResponse:
    return MessageDanger(Title("Not found"), detail), 404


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
    except (ValueError, UnicodeDecodeError):
        return False
    return (
        bool(sep)
        and hmac.compare_digest(user, expected[0])
        and hmac.compare_digest(password, expected[1])
    )


class _BasicAuthMiddleware:
    def __init__(self, app: ASGIApp, *, auth: tuple[str, str]) -> None:
        self.app = app
        self.auth = auth

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and not _is_authorized(
            Headers(scope=scope).get("authorization"), self.auth
        ):
            await Response(
                "Authentication required",
                status_code=401,
                headers={"WWW-Authenticate": 'Basic realm="runduct"'},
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


def _parse_optional_str(body: Mapping[str, object], key: str) -> str | None:
    if (val := body.get(key)) is None:
        return None
    if not isinstance(val, str):
        raise TypeError(f"'{key}' must be a string")
    return strip_or_none(val)


@final
class _SseQuota:
    """Per-process server-side concurrency cap shared across all SSE streams."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._active = 0

    def try_acquire(self) -> bool:
        if self._active >= self._limit:
            return False
        self._active += 1
        return True

    def release(self) -> None:
        if self._active > 0:
            self._active -= 1

    def warning_message(self) -> str:
        return (
            f"Live stream limit reached ({self._limit} active connections). "
            "Close another tab or panel and click Refresh to resume."
        )


@dataclass(frozen=True, slots=True)
class _WebViews:
    cfg: WebConfig
    runduct: Runduct

    @staticmethod
    def read_detail_logs(detail: RunDetailView, step: str) -> StepLogs:
        state = detail.steps.get(step)
        return read_step_logs(
            detail.run.run_dir,
            step,
            state.status if state is not None else None,
            cached_from=state.cached_from if state is not None else None,
            notification=state.notification if state is not None else None,
        )

    @classmethod
    def render_pipeline_detail(
        cls,
        pipeline: PipelineView,
        units: UnitSnapshot,
        runs: tuple[RunView, ...],
        detail: RunDetailView | None,
        *,
        step_name: str | None = None,
    ) -> PipelineDetail:
        return PipelineDetail(
            pipeline=pipeline,
            units=units,
            runs=runs,
            detail=detail,
            step_logs=(
                cls.read_detail_logs(detail, step_name)
                if (
                    step_name is not None
                    and step_name in pipeline.step_map
                    and detail is not None
                )
                else None
            ),
        )

    async def fetch_run_snapshot(
        self,
        pipeline: PipelineView,
        *,
        run_id: str | None = None,
        select_latest: bool = False,
    ) -> tuple[tuple[RunView, ...], RunDetailView | None]:
        runs = await self.runduct.fetch_runs(pipeline.id)
        selected_id = (
            runs[0].run_id
            if select_latest and runs
            else (
                run_id
                if run_id is not None and any(r.run_id == run_id for r in runs)
                else None
            )
        )
        return (
            runs,
            (
                await self.runduct.fetch_run(pipeline.id, selected_id)
                if selected_id is not None
                else None
            ),
        )

    async def fetch_pipeline(
        self,
        pipeline_id: str,
    ) -> tuple[tuple[PipelineView, ...], PipelineView | None]:
        pipelines = await self.runduct.fetch_pipelines()
        return pipelines, next((p for p in pipelines if p.id == pipeline_id), None)

    async def resolve_step(
        self,
        pipeline_id: str,
        step: str,
    ) -> tuple[tuple[PipelineView, ...], PipelineView, StepView] | _ErrorResponse:
        pipelines, pipeline = await self.fetch_pipeline(pipeline_id)
        if pipeline is None:
            return _not_found(f"Unknown pipeline: {pipeline_id}")
        if (step_view := pipeline.step_map.get(step)) is None:
            return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")
        return pipelines, pipeline, step_view

    @staticmethod
    def render_status_update(
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        units: UnitSnapshot,
        runs: tuple[RunView, ...],
        detail: RunDetailView | None,
        *,
        run_id: str | None = None,
        selected_step: str | None = None,
        select_latest: bool = False,
        action_error: str | None = None,
        sse_warning: str | None = None,
        reset_step_logs: bool = False,
        inner: bool = False,
    ) -> StatusUpdate:
        return StatusUpdate(
            pipeline=pipeline,
            units=units,
            runs=runs,
            detail=detail,
            selected_step=(
                selected_step
                if (
                    not reset_step_logs
                    and detail is not None
                    and selected_step is not None
                    and selected_step in pipeline.step_map
                )
                else None
            ),
            pipelines=pipelines,
            action_error=action_error,
            sse_warning=sse_warning,
            reset_step_logs=reset_step_logs,
            update_header=(
                select_latest
                or (detail.run.run_id if detail is not None else None) != run_id
            ),
            inner=inner,
        )

    async def build_status_update(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        *,
        run_id: str | None = None,
        selected_step: str | None = None,
        select_latest: bool = False,
        action_error: str | None = None,
        sse_warning: str | None = None,
        reset_step_logs: bool = False,
        inner: bool = False,
    ) -> StatusUpdate:
        (runs, detail), units = await asyncio.gather(
            self.fetch_run_snapshot(
                pipeline, run_id=run_id, select_latest=select_latest
            ),
            Systemd.fetch_units(pipelines),
        )
        return self.render_status_update(
            pipelines,
            pipeline,
            units,
            runs,
            detail,
            run_id=run_id,
            selected_step=selected_step,
            select_latest=select_latest,
            action_error=action_error,
            sse_warning=sse_warning,
            reset_step_logs=reset_step_logs,
            inner=inner,
        )

    async def dispatch_start(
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
            return await self.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
                action_error=str(exc),
            )

        try:
            _ = await Systemd.start_run(
                self.cfg,
                pipeline,
                step=step,
                resume=resume,
                override_env=override_env if override_env else None,
            )
        except RuntimeError as exc:
            return await self.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
                action_error=str(exc),
            )

        return await self.build_status_update(
            pipelines,
            pipeline,
            select_latest=True,
            reset_step_logs=True,
        )

    async def build_pipeline_page(
        self,
        pipelines: tuple[PipelineView, ...],
        pipeline: PipelineView,
        *,
        run_id: str | None = None,
        step_name: str | None = None,
        units: UnitSnapshot | None = None,
    ) -> Page:
        if units is not None:
            snapshot, (runs, detail) = (
                units,
                await self.fetch_run_snapshot(pipeline, run_id=run_id),
            )
        else:
            snapshot, (runs, detail) = await asyncio.gather(
                Systemd.fetch_units(pipelines),
                self.fetch_run_snapshot(pipeline, run_id=run_id),
            )
        return Page(
            UnitList(
                pipelines=pipelines,
                units=snapshot,
                active_id=pipeline.id,
            ),
            self.render_pipeline_detail(
                pipeline, snapshot, runs, detail, step_name=step_name
            ),
            title=f"{pipeline.id} — runduct",
        )


async def poll_status(
    views: _WebViews,
    pipeline_id: str,
    *,
    run_id: str | None = None,
    debounce: float = 0.15,
    transition_interval: float = 0.5,
    heartbeat_interval: float = 2.0,
) -> AsyncGenerator[
    tuple[
        tuple[PipelineView, ...],
        PipelineView,
        UnitSnapshot,
        tuple[RunView, ...],
        RunDetailView | None,
    ],
    None,
]:
    """Yield live pipeline status snapshots driven by PathWatcher + heartbeat until idle."""
    with PathWatcher() as watcher:
        while True:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                break
            (runs, detail), units = await asyncio.gather(
                views.fetch_run_snapshot(pipeline, run_id=run_id),
                Systemd.fetch_units(pipelines),
            )
            yield pipelines, pipeline, units, runs, detail

            active_units, has_running_run = (
                units.for_pipeline(pipeline.id),
                any(r.status == RunStatus.RUN for r in runs),
            )
            if not active_units and not has_running_run:
                break

            pipeline_state = views.cfg.state_base / pipeline.id
            watcher.sync(
                (
                    pipeline_state,
                    pipeline_state / "runs",
                    pipeline_state / "runs" / pipeline.id,
                    *(r.run_dir for r in runs if r.status == RunStatus.RUN),
                    *((detail.run.run_dir,) if detail is not None else ()),
                )
            )
            del pipeline_state

            _ = await watcher.wait(
                debounce=debounce,
                timeout=(
                    transition_interval
                    if active_units and not has_running_run
                    else heartbeat_interval
                ),
            )


class AppFactory:
    """Stateless ASGI application factories for runduct-web and runduct-api."""

    @staticmethod
    def _make_lifespan(
        runduct: Runduct,
    ) -> Callable[[LudicApp], AbstractAsyncContextManager[None]]:
        @contextlib.asynccontextmanager
        async def lifespan(_app: LudicApp) -> AsyncGenerator[None, None]:
            try:
                yield
            finally:
                await runduct.close()

        return lifespan

    @staticmethod
    def _load_config(*, with_auth: bool) -> WebConfig:
        if (raw_dir := _getenv_safe("RUNDUCT_PIPELINES_DIR")) is None:
            raise ValueError("RUNDUCT_PIPELINES_DIR is required")
        pipelines_dir = Path(raw_dir).expanduser().resolve()
        del raw_dir
        if not pipelines_dir.is_dir():
            raise FileNotFoundError(f"Pipelines directory not found: {pipelines_dir}")

        auth: tuple[str, str] | None = None
        if with_auth:
            auth_file, auth_env = (
                _getenv_safe("RUNDUCT_WEB_AUTH_FILE"),
                os.getenv("RUNDUCT_WEB_AUTH"),
            )
            if auth_file is not None and auth_env is not None:
                raise ValueError(
                    "RUNDUCT_WEB_AUTH_FILE cannot be combined with RUNDUCT_WEB_AUTH"
                )
            if auth_file is not None:
                auth = _parse_basic_auth(
                    Path(auth_file).expanduser().read_text(encoding="utf-8")
                )
            elif auth_env is not None:
                auth = _parse_basic_auth(auth_env)
            elif (creds_dir := _getenv_safe("CREDENTIALS_DIRECTORY")) is not None and (
                cred := Path(creds_dir) / "runduct-web-auth"
            ).is_file():
                auth = _parse_basic_auth(cred.read_text(encoding="utf-8"))
            del auth_file, auth_env

        max_sse = 5
        if (raw_max_sse := _getenv_safe("RUNDUCT_WEB_MAX_SSE")) is not None:
            try:
                max_sse = int(raw_max_sse)
            except ValueError as exc:
                raise ValueError(
                    f"RUNDUCT_WEB_MAX_SSE must be a positive integer: {raw_max_sse!r}"
                ) from exc
            if max_sse < 1:
                raise ValueError(f"RUNDUCT_WEB_MAX_SSE must be >= 1, got {max_sse}")
        del raw_max_sse

        return WebConfig(
            pipelines_dir=pipelines_dir,
            runduct_bin=(
                v if (v := _getenv_safe("RUNDUCT_BIN")) is not None else "runduct"
            ),
            state_base=Path(
                v
                if (v := _getenv_safe("RUNDUCT_STATE_BASE")) is not None
                else "/var/lib/runduct"
            )
            .expanduser()
            .resolve(),
            auth=auth,
            max_sse_connections=max_sse,
        )

    @staticmethod
    def create_web(cfg: WebConfig | None = None) -> LudicApp:
        """ASGI factory for the stateless HTMX WebUI (optional Basic Auth)."""
        cfg = AppFactory._load_config(with_auth=True) if cfg is None else cfg
        runduct = Runduct(cfg)
        app, views, sse_quota = (
            LudicApp(
                lifespan=AppFactory._make_lifespan(runduct),
                middleware=(
                    (Middleware(_BasicAuthMiddleware, auth=cfg.auth),)
                    if cfg.auth is not None
                    else None
                ),
            ),
            _WebViews(cfg, runduct),
            _SseQuota(cfg.max_sse_connections),
        )

        @app.get("/")
        async def index() -> Page:
            try:
                pipelines = await runduct.fetch_pipelines()
            except (OSError, RuntimeError, ValueError, TypeError) as exc:
                return Page(
                    UnitList(pipelines=(), units=UnitSnapshot()),
                    EmptyMain(pipelines_dir=str(cfg.pipelines_dir), error=str(exc)),
                    title="runduct",
                )

            if not pipelines:
                return Page(
                    UnitList(
                        pipelines=pipelines,
                        units=await Systemd.fetch_units(pipelines),
                    ),
                    EmptyMain(pipelines_dir=str(cfg.pipelines_dir)),
                    title="runduct",
                )

            return await views.build_pipeline_page(pipelines, pipelines[0])

        @app.get("/partials/units")
        async def partial_units(request: Request) -> UnitList:
            pipelines = await runduct.fetch_pipelines()
            return UnitList(
                pipelines=pipelines,
                units=await Systemd.fetch_units(pipelines),
                active_id=_get_query_param(request, "active"),
            )

        @app.get("/partials/env-row")
        async def partial_env_row() -> EnvRow:
            return EnvRow()

        @app.delete("/partials/env-row")
        async def delete_env_row() -> None:
            return None

        @app.get("/pipelines/{pipeline_id}")
        async def pipeline_detail(
            request: Request,
            pipeline_id: str,
        ) -> Page | PipelineDetail | _ErrorResponse:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            run_id, step_name = (
                _get_query_param(request, "run_id"),
                _get_query_param(request, "step"),
            )
            if _is_fragment_request(request):
                units, (runs, detail) = await asyncio.gather(
                    Systemd.fetch_units((pipeline,)),
                    views.fetch_run_snapshot(pipeline, run_id=run_id),
                )
                return views.render_pipeline_detail(
                    pipeline,
                    units,
                    runs,
                    detail,
                    step_name=step_name,
                )
            return await views.build_pipeline_page(
                pipelines, pipeline, run_id=run_id, step_name=step_name
            )

        @app.get("/pipelines/{pipeline_id}/topology")
        async def pipeline_topology(
            pipeline_id: str,
        ) -> PipelineTopoContent | _ErrorResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")
            return PipelineTopoContent(pipeline=pipeline)

        @app.get("/pipelines/{pipeline_id}/status")
        async def pipeline_status(
            request: Request,
            pipeline_id: str,
        ) -> StatusUpdate | _ErrorResponse:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")
            return await views.build_status_update(
                pipelines,
                pipeline,
                run_id=_get_query_param(request, "run_id"),
                selected_step=_get_query_param(request, "step"),
            )

        @app.get("/pipelines/{pipeline_id}/status/events")
        async def pipeline_status_events(
            request: Request,
            pipeline_id: str,
        ) -> EventSourceResponse | _ErrorResponse:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            run_id, selected_step = (
                _get_query_param(request, "run_id"),
                _get_query_param(request, "step"),
            )

            async def stream() -> AsyncGenerator[ServerSentEvent, None]:
                if not sse_quota.try_acquire():
                    yield ServerSentEvent(
                        data=(
                            await views.build_status_update(
                                pipelines,
                                pipeline,
                                run_id=run_id,
                                selected_step=selected_step,
                                sse_warning=sse_quota.warning_message(),
                                inner=True,
                            )
                        ).to_html(),
                        event="status",
                    )
                    yield ServerSentEvent(data="", event="done")
                    return
                try:
                    async for (
                        cur_pipelines,
                        cur_pipeline,
                        units,
                        runs,
                        detail,
                    ) in poll_status(views, pipeline_id, run_id=run_id):
                        yield ServerSentEvent(
                            data=views.render_status_update(
                                cur_pipelines,
                                cur_pipeline,
                                units,
                                runs,
                                detail,
                                run_id=run_id,
                                selected_step=selected_step,
                                inner=True,
                            ).to_html(),
                            event="status",
                        )
                    yield ServerSentEvent(data="", event="done")
                finally:
                    sse_quota.release()

            return EventSourceResponse(stream(), cleanup_timeout=2.0)

        @app.post("/pipelines/{pipeline_id}/start")
        async def pipeline_start(
            request: Request,
            pipeline_id: str,
        ) -> StatusUpdate | _ErrorResponse:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")
            form = await _read_form(request)
            return await views.dispatch_start(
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
        ) -> StatusUpdate | _ErrorResponse:
            pipelines, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            run_id, selected_step = (
                _get_query_param(request, "run_id"),
                _get_request_param(request, await _read_form(request), "step"),
            )
            if (unit := _get_query_param(request, "unit")) is not None:
                if not pipeline.matches_unit(unit):
                    return (
                        MessageDanger(
                            Title("Invalid unit"),
                            f"Unit {unit!r} does not belong to {pipeline.id}",
                        ),
                        400,
                    )
                targets: tuple[str, ...] = (unit,)
            else:
                targets = tuple(
                    u.unit
                    for u in (await Systemd.fetch_units((pipeline,))).for_pipeline(
                        pipeline.id
                    )
                )

            try:
                await Systemd.stop_units(targets)
            except RuntimeError as exc:
                return await views.build_status_update(
                    pipelines,
                    pipeline,
                    run_id=run_id,
                    selected_step=selected_step,
                    action_error=str(exc),
                )

            return await views.build_status_update(
                pipelines,
                pipeline,
                run_id=run_id,
                selected_step=selected_step,
            )

        @app.post("/pipelines/{pipeline_id}/steps/{step}/run")
        async def step_run(
            request: Request,
            pipeline_id: str,
            step: str,
        ) -> StatusUpdate | _ErrorResponse:
            match await views.resolve_step(pipeline_id, step):
                case (MessageDanger(), int()) as err:
                    return err
                case (pipelines, pipeline, step_view):
                    pass

            if pipeline.kind is PipelineKind.STREAM:
                return (
                    MessageDanger(
                        Title("Invalid action"),
                        "stream pipelines do not support single-step execution",
                    ),
                    400,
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
                return await views.build_status_update(
                    pipelines,
                    pipeline,
                    selected_step=selected_step,
                    action_error=f"Step {step!r} requires upstream inputs; select a previous run first",
                )

            return await views.dispatch_start(
                pipelines,
                pipeline,
                _get_env_pairs(form),
                step=step,
                resume=resume,
                run_id=run_id,
                selected_step=selected_step,
            )

        @app.get("/pipelines/{pipeline_id}/step-logs")
        async def step_logs(
            request: Request,
            pipeline_id: str,
        ) -> list[StepLogsPanel | TopologyPanel] | _ErrorResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            run_id, step = (
                _get_query_param(request, "run_id"),
                _get_query_param(request, "step"),
            )
            if step is not None and step not in pipeline.step_map:
                return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")

            runs, detail = await views.fetch_run_snapshot(pipeline, run_id=run_id)
            if step is None:
                step_logs_view, message = None, None
            elif detail is None:
                step_logs_view, message = (
                    None,
                    (
                        f"Run {run_id!r} not found for {pipeline.id}."
                        if run_id is not None
                        else (
                            f"No recorded runs yet for {pipeline.id}."
                            if not runs
                            else None
                        )
                    ),
                )
            else:
                step_logs_view, message = views.read_detail_logs(detail, step), None

            return [
                StepLogsPanel(
                    pipeline_id=pipeline.id,
                    run_id=detail.run.run_id if detail is not None else None,
                    step_logs=step_logs_view,
                    message=message,
                ),
                TopologyPanel(
                    pipeline=pipeline,
                    runs=runs,
                    detail=detail,
                    selected_step=step_logs_view.step
                    if step_logs_view is not None
                    else None,
                    oob=True,
                ),
            ]

        @app.get("/pipelines/{pipeline_id}/step-logs/events")
        async def step_logs_events(
            request: Request,
            pipeline_id: str,
        ) -> EventSourceResponse | _ErrorResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            run_id, step = (
                _get_query_param(request, "run_id"),
                _get_query_param(request, "step"),
            )
            if step is None or step not in pipeline.step_map:
                return _not_found(f"Unknown step {step!r} on pipeline {pipeline_id!r}")
            if (
                run_id is None
                or (detail := await runduct.fetch_run(pipeline.id, run_id)) is None
            ):
                return _not_found(f"Run {run_id!r} not found for {pipeline.id}")

            async def stream() -> AsyncGenerator[ServerSentEvent, None]:
                if not sse_quota.try_acquire():
                    yield ServerSentEvent(
                        data=StepLogsPanel(
                            pipeline_id=pipeline.id,
                            run_id=detail.run.run_id,
                            step_logs=views.read_detail_logs(detail, step),
                            sse_warning=sse_quota.warning_message(),
                            inner=True,
                        ).to_html(),
                        event="logs",
                    )
                    yield ServerSentEvent(data="", event="done")
                    return
                try:
                    with PathWatcher() as watcher:
                        cur_detail: RunDetailView | None = detail
                        while cur_detail is not None:
                            logs = views.read_detail_logs(cur_detail, step)
                            yield ServerSentEvent(
                                data=StepLogsPanel(
                                    pipeline_id=pipeline.id,
                                    run_id=cur_detail.run.run_id,
                                    step_logs=logs,
                                    inner=True,
                                ).to_html(),
                                event="logs",
                            )
                            if logs.status != StepStatus.RUNNING:
                                break
                            watcher.sync(
                                (
                                    cur_detail.run.run_dir,
                                    cur_detail.run.run_dir / "logs",
                                )
                            )
                            _ = await watcher.wait(debounce=0.15, timeout=2.0)
                            cur_detail = await runduct.fetch_run(pipeline.id, run_id)
                    yield ServerSentEvent(data="", event="done")
                finally:
                    sse_quota.release()

            return EventSourceResponse(stream(), cleanup_timeout=2.0)

        @app.get("/pipelines/{pipeline_id}/steps/{step}/conf")
        async def step_conf(
            pipeline_id: str,
            step: str,
        ) -> StepConfContent | _ErrorResponse:
            match await views.resolve_step(pipeline_id, step):
                case (MessageDanger(), int()) as err:
                    return err
                case (_, pipeline, step_view):
                    return StepConfContent(pipeline_kind=pipeline.kind, step=step_view)

        @app.get("/pipelines/{pipeline_id}/logs")
        async def pipeline_logs(
            request: Request,
            pipeline_id: str,
        ) -> JournalPanel | _ErrorResponse:
            if _get_query_param(request, "closed") == "1":
                return JournalPanel(pipeline_id=pipeline_id)

            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            return JournalPanel(
                pipeline_id=pipeline.id,
                batch=await Systemd.fetch_journal(pipeline.journal_units),
            )

        @app.get("/pipelines/{pipeline_id}/logs/events")
        async def pipeline_logs_events(
            request: Request,
            pipeline_id: str,
        ) -> EventSourceResponse | _ErrorResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _not_found(f"Unknown pipeline: {pipeline_id}")

            cursor = strip_or_none(
                request.headers.get("last-event-id")
            ) or _get_query_param(request, "cursor")

            async def stream() -> AsyncGenerator[ServerSentEvent, None]:
                if not sse_quota.try_acquire():
                    yield ServerSentEvent(
                        data=JournalPanel(
                            pipeline_id=pipeline.id,
                            batch=await Systemd.fetch_journal(pipeline.journal_units),
                            sse_warning=sse_quota.warning_message(),
                            oob=True,
                        ).to_html(),
                        event="line",
                    )
                    yield ServerSentEvent(data="", event="done")
                    return
                try:
                    clear_empty = cursor is None
                    async for entry in Systemd.stream_journal(
                        pipeline.journal_units, cursor=cursor
                    ):
                        yield ServerSentEvent(
                            data=JournalLine(
                                entry=entry, clear_empty=clear_empty
                            ).to_html(),
                            event="line",
                            id=entry.cursor,
                        )
                        clear_empty = False
                finally:
                    sse_quota.release()

            return EventSourceResponse(stream(), cleanup_timeout=2.0)

        return app

    @staticmethod
    def create_api(cfg: WebConfig | None = None) -> LudicApp:
        """ASGI factory for the unauthenticated internal JSON REST API (/api/*)."""
        cfg = AppFactory._load_config(with_auth=False) if cfg is None else cfg
        runduct = Runduct(cfg)
        app, views = (
            LudicApp(lifespan=AppFactory._make_lifespan(runduct)),
            _WebViews(cfg, runduct),
        )

        @app.get("/api/pipelines")
        async def api_list_pipelines() -> JSONResponse:
            try:
                pipelines = await runduct.fetch_pipelines()
            except (OSError, RuntimeError, ValueError, TypeError) as exc:
                return _api_error(str(exc), status_code=500)
            units = await Systemd.fetch_units(pipelines)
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
        async def api_get_pipeline(pipeline_id: str) -> JSONResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            units = await Systemd.fetch_units((pipeline,))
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
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            try:
                body = await _read_json_object(request)
                if unknown := body.keys() - {"env", "step", "resume"}:
                    raise ValueError(f"Unknown fields: {', '.join(unknown)}")
                override_env, step, resume = (
                    parse_env_mapping(body.get("env")),
                    _parse_optional_str(body, "step"),
                    _parse_optional_str(body, "resume"),
                )
                del body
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
                unit = await Systemd.start_run(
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
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            try:
                body = await _read_json_object(request)
                if unknown := body.keys() - {"unit"}:
                    raise ValueError(f"Unknown fields: {', '.join(unknown)}")
                unit = _parse_optional_str(body, "unit")
                del body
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
                snapshot = await Systemd.fetch_units((pipeline,))
                if snapshot.error is not None:
                    return _api_error(snapshot.error, status_code=500)
                targets = tuple(u.unit for u in snapshot.for_pipeline(pipeline.id))
                del snapshot

            try:
                await Systemd.stop_units(targets)
            except RuntimeError as exc:
                return _api_error(str(exc), status_code=500)

            return JSONResponse(
                {"pipeline_id": pipeline.id, "stopped_units": [*targets]},
                status_code=202,
            )

        @app.get("/api/pipelines/{pipeline_id}/runs")
        async def api_list_runs(pipeline_id: str) -> JSONResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            return JSONResponse(
                {
                    "pipeline_id": pipeline.id,
                    "runs": [
                        r.to_json() for r in await runduct.fetch_runs(pipeline.id)
                    ],
                }
            )

        @app.get("/api/pipelines/{pipeline_id}/runs/{run_id}")
        async def api_get_run(pipeline_id: str, run_id: str) -> JSONResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            if (detail := await runduct.fetch_run(pipeline.id, run_id)) is None:
                return _api_error(
                    f"Run {run_id!r} not found for {pipeline.id}",
                    status_code=404,
                )
            return JSONResponse(
                {
                    **detail.run.to_json(),
                    "env": dict(detail.env),
                    "steps": {
                        name: (
                            step.to_json()
                            if (step := detail.steps.get(name)) is not None
                            else StepStateView().to_json()
                        )
                        for name in dict.fromkeys(
                            (*(s.name for s in pipeline.steps), *detail.steps)
                        )
                    },
                }
            )

        @app.get("/api/pipelines/{pipeline_id}/runs/{run_id}/steps/{step}/logs")
        async def api_get_step_logs(
            pipeline_id: str,
            run_id: str,
            step: str,
        ) -> JSONResponse:
            _, pipeline = await views.fetch_pipeline(pipeline_id)
            if pipeline is None:
                return _api_error(f"Unknown pipeline: {pipeline_id}", status_code=404)
            if step not in pipeline.step_map:
                return _api_error(
                    f"Unknown step {step!r} on pipeline {pipeline.id!r}",
                    status_code=404,
                )
            if (detail := await runduct.fetch_run(pipeline.id, run_id)) is None:
                return _api_error(
                    f"Run {run_id!r} not found for {pipeline.id}",
                    status_code=404,
                )
            return JSONResponse(views.read_detail_logs(detail, step).to_json())

        return app
