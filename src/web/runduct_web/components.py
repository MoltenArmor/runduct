# pyright: standard
"""Ludic catalog components for runduct-web (zero custom CSS, zero custom JS)."""

from collections.abc import Mapping
from typing import NotRequired, override
from urllib.parse import quote, urlencode

from ludic.attrs import Attrs
from ludic.catalog.buttons import (
    Button,
    ButtonDanger,
    ButtonInfo,
    ButtonPrimary,
    ButtonSecondary,
    ButtonSuccess,
    ButtonWarning,
)
from ludic.catalog.forms import Form, FormField
from ludic.catalog.headers import H1, H2, H3, H4
from ludic.catalog.items import Key, Pairs, Value
from ludic.catalog.layouts import Box, Cluster, Grid, Sidebar, Stack, WithSidebar
from ludic.catalog.loaders import Loading
from ludic.catalog.messages import (
    Message,
    MessageDanger,
    MessageInfo,
    MessageSuccess,
    MessageWarning,
    Title,
)
from ludic.catalog.navigation import Navigation, NavItem
from ludic.catalog.pages import Body, Head, HtmlPage
from ludic.catalog.typography import Code, CodeBlock, Paragraph
from ludic.components import Blank, Component, ComponentStrict
from ludic.html import (
    dialog,
    div,
    header,
    main,
    pre,
    script,
)
from ludic.html import (
    input as html_input,
)
from ludic.styles.types import CSSProperties
from ludic.types import AnyChildren, NoChildren

from runduct_web.layout import TopologyLayout
from runduct_web.models import (
    ActiveState,
    JournalBatch,
    PipelineKind,
    PipelineView,
    RunStatus,
    RunView,
    StepLogs,
    StepStatus,
    StepView,
    UnitSnapshot,
    UnitState,
)


def _url_id(pipeline_id: str) -> str:
    return quote(pipeline_id, safe="@-._~")


def _qs(**params: str | None) -> str:
    return (
        f"?{urlencode(q)}"
        if (q := {k: v for k, v in params.items() if v is not None})
        else ""
    )


def _format_conf_key(key: str) -> str:
    return key.replace("_", " ").capitalize()


def _format_timeout(timeout: float) -> str:
    return f"{int(timeout)}s" if timeout.is_integer() else f"{timeout}s"


def _format_duration(duration: float, *, coarse: bool = False) -> str:
    hours, rem = divmod(max(round(duration), 0), 3600)
    mins, secs = divmod(rem, 60)
    if coarse:
        if hours:
            return f"{hours} hr {mins} min" if mins else f"{hours} hr"
        return f"{mins} min" if mins else f"{secs} sec"
    if hours:
        return (
            f"{hours}h{mins}m{secs}s"
            if secs
            else (f"{hours}h{mins}m" if mins else f"{hours}h")
        )
    if mins:
        return f"{mins}m{secs}s" if secs else f"{mins}m"
    return f"{secs}s"


def _status_button_cls(status: str | None, *, selected: bool = False) -> type[Button]:
    if selected:
        return ButtonSecondary
    match status:
        case StepStatus.SUCCEEDED:
            return ButtonSuccess
        case StepStatus.FAILED | StepStatus.TIMED_OUT:
            return ButtonDanger
        case StepStatus.RUNNING:
            return ButtonInfo
        case StepStatus.CACHED:
            return ButtonPrimary
        case StepStatus.SKIPPED:
            return ButtonWarning
        case _:
            return Button


class StatusBannerAttrs(Attrs):
    pipeline_id: str
    active_units: tuple[UnitState, ...]
    concurrency: NotRequired[int | None]
    description: NotRequired[str | None]
    systemd_error: NotRequired[str | None]


class StatusBanner(Component[NoChildren, StatusBannerAttrs]):
    @override
    def render(self) -> Message:
        if (err := self.attrs.get("systemd_error")) is not None:
            return MessageWarning(Title("systemd unavailable"), err)

        active_units, body = (
            self.attrs["active_units"],
            self.attrs.get("description") or self.attrs["pipeline_id"],
        )
        if not active_units:
            return Message(Title("idle"), body)

        summary = (
            f"running ({len(active_units)}/{concurrency})"
            if (concurrency := self.attrs.get("concurrency")) is not None
            else f"running ({len(active_units)})"
        )
        if all(u.active == ActiveState.DEACTIVATING for u in active_units):
            return MessageWarning(Title(summary), body)
        if any(
            u.active in (ActiveState.ACTIVATING, ActiveState.RELOADING)
            for u in active_units
        ):
            return MessageInfo(Title(summary), body)
        return MessageSuccess(Title(summary), body)


class UnitListAttrs(Attrs):
    pipelines: tuple[PipelineView, ...]
    units: UnitSnapshot
    active_id: NotRequired[str | None]
    oob: NotRequired[bool]


def _format_unit_badge(pipeline: PipelineView, units: UnitSnapshot) -> str:
    if units.error is not None:
        return "unknown"
    if not (n := len(units.for_pipeline(pipeline.id))):
        return "idle"
    if pipeline.concurrency is not None:
        return f"{n}/{pipeline.concurrency} running"
    return f"{n} running"


class UnitList(Component[NoChildren, UnitListAttrs]):
    @override
    def render(self) -> Box:
        pipelines, units, active_id = (
            self.attrs["pipelines"],
            self.attrs["units"],
            self.attrs.get("active_id"),
        )
        box = Box(
            Stack(
                H3("Pipelines"),
                (
                    Navigation(
                        *(
                            NavItem(
                                f"{p.id} [{_format_unit_badge(p, units)}]",
                                to=f"/pipelines/{_url_id(p.id)}",
                                active=(p.id == active_id),
                            )
                            for p in pipelines
                        )
                    )
                    if pipelines
                    else Paragraph("No pipelines found.")
                ),
                classes=["small"],
            ),
            id="unit-list",
            hx_get=f"/partials/units{_qs(active=active_id)}",
            hx_trigger="every 5s",
            hx_swap="morph:outerHTML",
            hx_sync="body:drop",
        )
        if self.attrs.get("oob"):
            box.attrs["hx_swap_oob"] = "morph"
        return box


class PipelineHeaderAttrs(Attrs):
    pipeline_id: str
    run_id: NotRequired[str | None]
    oob: NotRequired[bool]


class PipelineHeader(Component[NoChildren, PipelineHeaderAttrs]):
    @override
    def render(self) -> header:
        pipeline_id = self.attrs["pipeline_id"]
        pid, qs = _url_id(pipeline_id), _qs(run_id=self.attrs.get("run_id"))
        bar = header(
            H2(pipeline_id, classes=["no-block-margin"]),
            Cluster(
                ButtonPrimary(
                    "Start",
                    hx_post=f"/pipelines/{pid}/start{qs}",
                    hx_include="#env-form, #step-logs [name=step]",
                    hx_target="#pipeline-status",
                    hx_swap="morph:outerHTML",
                    hx_sync="body:replace",
                ),
                ButtonDanger(
                    "Stop All",
                    hx_post=f"/pipelines/{pid}/stop{qs}",
                    hx_include="#step-logs [name=step]",
                    hx_target="#pipeline-status",
                    hx_swap="morph:outerHTML",
                    hx_sync="body:replace",
                ),
                Button(
                    "Refresh",
                    hx_get=f"/pipelines/{pid}/status{qs}",
                    hx_include="#step-logs [name=step]",
                    hx_target="#pipeline-status",
                    hx_swap="morph:outerHTML",
                    hx_sync="body:replace",
                ),
                classes=["small"],
                attrs={"focusgroup": "toolbar inline wrap"},
            ),
            id="pipeline-header",
            classes=["cluster", "justify-space-between", "align-center"],
        )
        if self.attrs.get("oob"):
            bar.attrs["hx_swap_oob"] = "morph"
        return bar


class StatusPanelAttrs(Attrs):
    pipeline: PipelineView
    active_units: tuple[UnitState, ...]
    has_running_run: bool
    systemd_error: NotRequired[str | None]
    run_id: NotRequired[str | None]
    action_error: NotRequired[str | None]


class StatusPanel(Component[NoChildren, StatusPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline, active_units, run_id = (
            self.attrs["pipeline"],
            self.attrs["active_units"],
            self.attrs.get("run_id"),
        )
        pid = _url_id(pipeline.id)

        children: list[AnyChildren] = [
            StatusBanner(
                pipeline_id=pipeline.id,
                active_units=active_units,
                concurrency=pipeline.concurrency,
                description=pipeline.description,
                systemd_error=self.attrs.get("systemd_error"),
            ),
        ]
        if (action_error := self.attrs.get("action_error")) is not None:
            children.append(MessageDanger(Title("Action failed"), action_error))
        if active_units:
            children.append(
                Box(
                    Stack(
                        *(
                            div(
                                Paragraph(Code(u.unit), f" {u.active} ({u.sub})"),
                                ButtonDanger(
                                    "Stop",
                                    classes=["small"],
                                    hx_post=f"/pipelines/{pid}/stop{_qs(unit=u.unit, run_id=run_id)}",
                                    hx_include="#step-logs [name=step]",
                                    hx_target="#pipeline-status",
                                    hx_swap="morph:outerHTML",
                                    hx_sync="body:replace",
                                ),
                                classes=[
                                    "cluster",
                                    "justify-space-between",
                                    "align-center",
                                    "small",
                                ],
                            )
                            for u in active_units
                        ),
                        classes=["tiny"],
                    ),
                    classes=["small"],
                )
            )
        meta_items: list[tuple[str, str]] = [
            ("Kind", str(pipeline.kind)),
            ("Root", str(pipeline.root)),
            (
                _format_conf_key("concurrency"),
                str(pipeline.concurrency)
                if pipeline.concurrency is not None
                else "unlimited",
            ),
            (
                _format_conf_key("history"),
                str(pipeline.history) if pipeline.history is not None else "unlimited",
            ),
        ]
        if pipeline.kind is not PipelineKind.STREAM:
            meta_items.append(
                (_format_conf_key("max_workers"), str(pipeline.max_workers))
            )
        meta_items.append(
            (_format_conf_key("fail_fast"), "true" if pipeline.fail_fast else "false")
        )
        if pipeline.timeout is not None:
            meta_items.append(
                (_format_conf_key("timeout"), _format_timeout(pipeline.timeout))
            )
        if pipeline.retries:
            meta_items.append((_format_conf_key("retries"), str(pipeline.retries)))
        children.append(
            Box(
                Pairs(*(x for k, v in meta_items for x in (Key(k), Value(v)))),
                classes=["small"],
            )
        )
        del meta_items

        panel = Stack(*children, id="pipeline-status", classes=["small"])
        if active_units or self.attrs["has_running_run"]:
            panel.attrs["hx_get"] = f"/pipelines/{pid}/status{_qs(run_id=run_id)}"
            panel.attrs["hx_include"] = "#step-logs [name=step]"
            panel.attrs["hx_trigger"] = "every 2s"
            panel.attrs["hx_swap"] = "morph:outerHTML"
            panel.attrs["hx_sync"] = "body:drop"
        return panel


class EnvRowAttrs(Attrs):
    key: NotRequired[str]
    value: NotRequired[str | None]
    readonly: NotRequired[bool]


class EnvRow(FormField[NoChildren, EnvRowAttrs]):
    """Single key/value row using standard Ludic FormField inputs."""

    @override
    def render(self) -> div:
        key, val, readonly = (
            k if (k := self.attrs.get("key")) is not None else "",
            v.replace("\\", "\\\\").replace("\n", "\\n")
            if (v := self.attrs.get("value")) is not None
            else "",
            bool(self.attrs.get("readonly")),
        )
        return div(
            html_input(
                type="text",
                name="env_key",
                value=key,
                placeholder="KEY",
                readonly=readonly,
                style=(
                    {
                        "flex": "1",
                        "min-inline-size": "0",
                        "max-inline-size": "none",
                        "opacity": "0.75",
                    }
                    if readonly
                    else {
                        "flex": "1",
                        "min-inline-size": "0",
                        "max-inline-size": "none",
                    }
                ),
            ),
            html_input(
                type="text",
                name="env_val",
                value=val,
                placeholder="(unset)",
                classes=["no-block-margin"],
                style={
                    "flex": "1.3",
                    "min-inline-size": "0",
                    "max-inline-size": "none",
                },
            ),
            (
                ButtonDanger(
                    "Delete",
                    type="button",
                    classes=["small", "no-block-margin"],
                    disabled=True,
                )
                if readonly
                else ButtonDanger(
                    "Delete",
                    type="button",
                    classes=["small", "no-block-margin"],
                    hx_delete="/partials/env-row",
                    hx_target="closest .env-row",
                    hx_swap="outerHTML",
                )
            ),
            classes=["cluster", "small", "env-row"],
            style={"flex-wrap": "nowrap"},
        )


class EnvPanelAttrs(Attrs):
    env_pairs: NotRequired[tuple[tuple[str, str | None], ...]]
    run_env: NotRequired[Mapping[str, str]]


class EnvPanel(Component[NoChildren, EnvPanelAttrs]):
    """Interactive runtime env key/value editor, kept outside polled fragments."""

    @override
    def render(self) -> Box:
        defaults, run_env = (
            dict(p) if (p := self.attrs.get("env_pairs")) is not None else {},
            r if (r := self.attrs.get("run_env")) is not None else {},
        )
        rows = (
            *(
                EnvRow(
                    key=k,
                    value=ov if (ov := run_env.get(k)) is not None else v,
                    readonly=True,
                )
                for k, v in defaults.items()
            ),
            *(EnvRow(key=k, value=v) for k, v in run_env.items() if k not in defaults),
        ) or (EnvRow(),)
        return Box(
            Form(
                header(
                    H4("Runtime Env", classes=["no-block-margin"]),
                    Button(
                        "Add",
                        type="button",
                        classes=["small"],
                        hx_get="/partials/env-row",
                        hx_target="#env-rows",
                        hx_swap="beforeend",
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                Stack(*rows, id="env-rows", classes=["tiny"]),
                id="env-form",
                classes=["small"],
                style={"max-inline-size": "none"},
            ),
            classes=["small"],
        )


class ModalDialogAttrs(Attrs):
    dialog_id: str
    title: str
    style: NotRequired[CSSProperties]


class ModalDialog(Component[AnyChildren, ModalDialogAttrs]):
    """Shared native HTML modal dialog chrome (header + close button + body)."""

    @override
    def render(self) -> dialog:
        return dialog(
            Stack(
                header(
                    H3(self.attrs["title"], classes=["no-block-margin"]),
                    Button(
                        "Close",
                        type="button",
                        classes=["small"],
                        attrs={
                            "commandfor": self.attrs["dialog_id"],
                            "command": "close",
                        },
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                *self.children,
                classes=["small"],
            ),
            id=self.attrs["dialog_id"],
            attrs={"closedby": "any"},
            classes=["box"],
            style=(
                {"margin": "auto", **extra}
                if (extra := self.attrs.get("style")) is not None
                else {"margin": "auto"}
            ),
        )


class StepConfContentAttrs(Attrs):
    pipeline_kind: PipelineKind
    step: StepView


class StepConfContent(Component[NoChildren, StepConfContentAttrs]):
    @override
    def render(self) -> Stack:
        pipeline_kind, step = self.attrs["pipeline_kind"], self.attrs["step"]

        items: list[tuple[str, str]] = []
        if pipeline_kind is not PipelineKind.STREAM:
            items.append(
                (
                    _format_conf_key("needs"),
                    ", ".join(step.needs) if step.needs else "(none)",
                )
            )
        if pipeline_kind is not PipelineKind.SIMPLE:
            items.append(
                (
                    _format_conf_key("inputs"),
                    ", ".join(f"{k}<-{v}" for k, v in step.inputs.items())
                    if step.inputs
                    else "(none)",
                )
            )
            items.append(
                (
                    _format_conf_key("outputs"),
                    ", ".join(step.outputs) if step.outputs else "(none)",
                )
            )
        items.append(
            (
                _format_conf_key("timeout"),
                _format_timeout(step.timeout) if step.timeout is not None else "(none)",
            )
        )
        if pipeline_kind is not PipelineKind.STREAM:
            items.append((_format_conf_key("retries"), str(step.retries)))

        return Stack(
            Paragraph(Code(step.name)),
            Pairs(*(x for k, v in items for x in (Key(k), Value(v)))),
            classes=["small"],
        )


class StepConfDialog(Component[NoChildren, Attrs]):
    """Native HTML modal dialog displaying a step's resolved configuration."""

    @override
    def render(self) -> ModalDialog:
        return ModalDialog(
            div(Loading(), id="step-conf-body"),
            dialog_id="step-conf-dialog",
            title="Step Config",
            style={
                "min-inline-size": "min(85vw, 48ch)",
                "max-inline-size": "min(90vw, 80ch)",
                "max-block-size": "85vh",
                "overflow": "auto",
            },
        )


class PipelineTopoContentAttrs(Attrs):
    pipeline: PipelineView


class PipelineTopoContent(Component[NoChildren, PipelineTopoContentAttrs]):
    @override
    def render(self) -> Stack:
        pipeline = self.attrs["pipeline"]
        return Stack(
            Paragraph(Code(pipeline.id)),
            CodeBlock(
                TopologyLayout.from_steps(pipeline.steps).to_ascii() or "(empty)",
                label="topology",
                copy_button=True,
                remove_whitespaces=False,
            ),
            classes=["small"],
        )


class PipelineTopoDialog(Component[NoChildren, Attrs]):
    """Native HTML modal dialog displaying a pipeline's static ASCII topology."""

    @override
    def render(self) -> ModalDialog:
        return ModalDialog(
            div(Loading(), id="pipeline-topo-body"),
            dialog_id="pipeline-topo-dialog",
            title="Pipeline Topology",
            style={
                "min-inline-size": "min(85vw, 48ch)",
                "max-inline-size": "min(90vw, 100ch)",
                "max-block-size": "85vh",
                "overflow": "auto",
            },
        )


class StepCardAttrs(Attrs):
    pipeline_id: str
    pipeline_kind: PipelineKind
    step: StepView
    status: NotRequired[str | None]
    notification: NotRequired[str | None]
    run_id: NotRequired[str | None]
    selected: NotRequired[bool]


class StepCard(Component[NoChildren, StepCardAttrs]):
    @override
    def render(self) -> Box:
        step, status, notification, run_id, selected = (
            self.attrs["step"],
            self.attrs.get("status"),
            self.attrs.get("notification"),
            self.attrs.get("run_id"),
            bool(self.attrs.get("selected")),
        )
        pid, sname = _url_id(self.attrs["pipeline_id"]), _url_id(step.name)

        if status is not None and notification:
            label = f"{step.name} ({status.upper()}: {notification})"
        elif status is not None:
            label = f"{step.name} ({status.upper()})"
        elif notification:
            label = f"{step.name} ({notification})"
        else:
            label = step.name

        buttons: list[AnyChildren] = [
            _status_button_cls(status, selected=selected)(
                label,
                classes=["small"],
                hx_get=f"/pipelines/{pid}/step-logs{_qs(run_id=run_id, step=None if selected else step.name)}",
                hx_target="#step-logs",
                hx_swap="outerHTML",
                hx_sync="body:replace",
            ),
            Button(
                "Conf",
                type="button",
                classes=["small"],
                attrs={
                    "commandfor": "step-conf-dialog",
                    "command": "show-modal",
                },
                hx_get=f"/pipelines/{pid}/steps/{sname}/conf",
                hx_target="#step-conf-body",
                hx_swap="innerHTML",
            ),
        ]
        del label
        if self.attrs["pipeline_kind"] is not PipelineKind.STREAM:
            buttons.append(
                Button(
                    "Run",
                    classes=["small"],
                    hx_post=f"/pipelines/{pid}/steps/{sname}/run{_qs(run_id=run_id)}",
                    hx_include="#env-form, #step-logs [name=step]",
                    hx_target="#pipeline-status",
                    hx_swap="morph:outerHTML",
                    hx_sync="body:replace",
                )
            )

        card_items: list[AnyChildren] = [
            div(*buttons, classes=["cluster", "flex-end", "small"])
        ]
        del buttons
        if step.needs:
            card_items.append(
                Paragraph(f"{_format_conf_key('needs')}: ", Code(", ".join(step.needs)))
            )
        if step.inputs:
            card_items.append(
                Paragraph(
                    f"{_format_conf_key('inputs')}: ",
                    Code(", ".join(f"{k}<-{v}" for k, v in step.inputs.items())),
                )
            )
        if step.outputs:
            card_items.append(
                Paragraph(
                    f"{_format_conf_key('outputs')}: ", Code(", ".join(step.outputs))
                )
            )

        return Box(Stack(*card_items, classes=["tiny"]), classes=["small"])


class TopologyPanelAttrs(Attrs):
    pipeline: PipelineView
    runs: tuple[RunView, ...]
    run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    step_to_notification: Mapping[str, str]
    selected_step: NotRequired[str | None]
    oob: NotRequired[bool]


class TopologyPanel(Component[NoChildren, TopologyPanelAttrs]):
    @override
    def render(self) -> Stack:
        (
            pipeline,
            runs,
            run_id,
            step_to_status,
            step_to_notification,
            selected_step,
        ) = (
            self.attrs["pipeline"],
            self.attrs["runs"],
            self.attrs.get("run_id"),
            self.attrs["step_to_status"],
            self.attrs["step_to_notification"],
            self.attrs.get("selected_step"),
        )
        pid = _url_id(pipeline.id)

        children: list[AnyChildren] = [
            header(
                H3("Steps", classes=["no-block-margin"]),
                Button(
                    "Topology",
                    type="button",
                    classes=["small"],
                    attrs={
                        "commandfor": "pipeline-topo-dialog",
                        "command": "show-modal",
                    },
                    hx_get=f"/pipelines/{pid}/topology",
                    hx_target="#pipeline-topo-body",
                    hx_swap="innerHTML",
                ),
                classes=["cluster", "justify-space-between", "align-center"],
            )
        ]
        if runs:
            run_id_to_duration = {
                r.run_id: d for r in runs[:9] if (d := r.resolve_duration()) is not None
            }
            children.append(
                Grid(
                    *(
                        _status_button_cls(r.status, selected=(r.run_id == run_id))(
                            (
                                f"{r.run_id} [{r.status.upper()} · {_format_duration(d, coarse=True)}]"
                                if (d := run_id_to_duration.get(r.run_id)) is not None
                                else f"{r.run_id} [{r.status.upper()}]"
                            ),
                            classes=["small"],
                            hx_get=f"/pipelines/{pid}{_qs(run_id=None if r.run_id == run_id else r.run_id)}",
                            hx_target="#main",
                            hx_swap="outerHTML",
                            hx_sync="body:replace",
                        )
                        for r in runs[:9]
                    ),
                    style={
                        "grid-template-columns": "repeat(auto-fill, minmax(min(24rem, 100%), 1fr))",
                        "gap": "0.6rem",
                    },
                    attrs={"focusgroup": "toolbar inline wrap"},
                )
            )
            if (
                run_id is not None
                and (
                    selected_run := next((r for r in runs if r.run_id == run_id), None)
                )
                is not None
            ):
                selected_duration = (
                    d
                    if (d := run_id_to_duration.get(selected_run.run_id)) is not None
                    else selected_run.resolve_duration()
                )
                meta_parts = tuple(
                    part
                    for part in (
                        f"started={selected_run.started_at}"
                        if selected_run.started_at is not None
                        else None,
                        f"finished={selected_run.finished_at}"
                        if selected_run.finished_at is not None
                        else None,
                        f"duration={_format_duration(selected_duration)}"
                        if selected_duration is not None
                        else None,
                    )
                    if part is not None
                )
                del selected_duration
                if meta_parts:
                    children.append(
                        Paragraph(
                            Code("  ".join(meta_parts)),
                            style={"max-inline-size": "none"},
                        )
                    )
                del meta_parts
                if (resume_from := selected_run.resume_from) is not None:
                    children.append(
                        div(
                            Paragraph("Resumed from:"),
                            (
                                Button(
                                    resume_from,
                                    classes=["small"],
                                    hx_get=f"/pipelines/{pid}{_qs(run_id=resume_from)}",
                                    hx_target="#main",
                                    hx_swap="outerHTML",
                                    hx_sync="body:replace",
                                )
                                if any(r.run_id == resume_from for r in runs)
                                else Code(resume_from)
                            ),
                            classes=["cluster", "align-center", "small"],
                        )
                    )
            del run_id_to_duration
        else:
            children.append(Paragraph("No recorded runs yet."))

        for idx, layer in enumerate(
            TopologyLayout.from_steps(pipeline.steps).layers, start=1
        ):
            children.append(H4(f"Stage {idx}"))
            children.append(
                Grid(
                    *(
                        StepCard(
                            pipeline_id=pipeline.id,
                            pipeline_kind=pipeline.kind,
                            step=step,
                            status=step_to_status.get(step.name),
                            notification=step_to_notification.get(step.name),
                            run_id=run_id,
                            selected=(step.name == selected_step),
                        )
                        for step in layer
                    )
                )
            )

        panel = Stack(*children, id="topology-panel", classes=["small"])
        if self.attrs.get("oob"):
            panel.attrs["hx_swap_oob"] = "morph"
        return panel


class StreamLogBoxAttrs(Attrs):
    text: str | None


class StreamLogBox(Component[NoChildren, StreamLogBoxAttrs]):
    @override
    def render(self) -> CodeBlock:
        match self.attrs["text"]:
            case None:
                return CodeBlock("(not recorded)", remove_whitespaces=False)
            case "":
                return CodeBlock("(empty)", remove_whitespaces=False)
            case text:
                return CodeBlock(text, remove_whitespaces=False)


class StepLogsPanelAttrs(Attrs):
    pipeline_id: str
    run_id: NotRequired[str | None]
    step_logs: NotRequired[StepLogs | None]
    message: NotRequired[str | None]
    oob: NotRequired[bool]


class StepLogsPanel(Component[NoChildren, StepLogsPanelAttrs]):
    @override
    def render(self) -> Box:
        if (step_logs := self.attrs.get("step_logs")) is None:
            if (msg := self.attrs.get("message")) is None:
                msg = (
                    "Click any step above to inspect its stdout and stderr."
                    if self.attrs.get("run_id") is not None
                    else "Select a run above to inspect step logs."
                )
            box = Box(MessageInfo(msg), id="step-logs")
            if self.attrs.get("oob"):
                box.attrs["hx_swap_oob"] = "morph"
            return box

        pid = _url_id(self.attrs["pipeline_id"])
        tmp = Paragraph(
            Code(
                "  ".join(
                    part
                    for part in (
                        f"run={step_logs.run_id}",
                        f"status={step_logs.status}"
                        if step_logs.status is not None
                        else None,
                        f"from={step_logs.cached_from}"
                        if step_logs.cached_from is not None
                        else None,
                        f"notification={step_logs.notification}"
                        if step_logs.notification is not None
                        else None,
                    )
                    if part is not None
                )
            )
        )
        children: list[AnyChildren] = [
            html_input(type="hidden", name="step", value=step_logs.step),
            H3(f"Step: {step_logs.step}"),
            (
                div(
                    tmp,
                    Button(
                        "View source logs",
                        classes=["small"],
                        hx_get=f"/pipelines/{pid}{_qs(run_id=step_logs.cached_from, step=step_logs.step)}",
                        hx_target="#main",
                        hx_swap="outerHTML",
                        hx_sync="body:replace",
                    ),
                    classes=["cluster", "align-center", "small"],
                )
                if step_logs.cached_from is not None
                else tmp
            ),
        ]
        del tmp
        if step_logs.error is not None:
            children.append(MessageWarning(Title("Read error"), step_logs.error))
        if step_logs.stdout_truncated or step_logs.stderr_truncated:
            children.append(
                MessageInfo(
                    "Showing trailing output only (log exceeded preview limit)."
                )
            )
        children.extend(
            (
                H4("stdout"),
                StreamLogBox(text=step_logs.stdout),
                H4("stderr"),
                StreamLogBox(text=step_logs.stderr),
            )
        )
        box = Box(Stack(*children, classes=["small"]), id="step-logs")
        if step_logs.status == StepStatus.RUNNING:
            box.attrs["hx_get"] = (
                f"/pipelines/{pid}/step-logs{_qs(run_id=step_logs.run_id, step=step_logs.step, poll='1')}"
            )
            box.attrs["hx_trigger"] = "every 2s"
            box.attrs["hx_swap"] = "morph:outerHTML"
            box.attrs["hx_sync"] = "body:drop"
        return box


class StepLogsUpdateAttrs(Attrs):
    pipeline: PipelineView
    runs: tuple[RunView, ...]
    run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    step_to_notification: Mapping[str, str]
    step_logs: NotRequired[StepLogs | None]
    message: NotRequired[str | None]


class StepLogsUpdate(Component[NoChildren, StepLogsUpdateAttrs]):
    @override
    def render(self) -> Blank[AnyChildren]:
        pipeline, run_id, step_logs = (
            self.attrs["pipeline"],
            self.attrs.get("run_id"),
            self.attrs.get("step_logs"),
        )
        return Blank(
            StepLogsPanel(
                pipeline_id=pipeline.id,
                run_id=run_id,
                step_logs=step_logs,
                message=self.attrs.get("message"),
            ),
            TopologyPanel(
                pipeline=pipeline,
                runs=self.attrs["runs"],
                run_id=run_id,
                step_to_status=self.attrs["step_to_status"],
                step_to_notification=self.attrs["step_to_notification"],
                selected_step=step_logs.step if step_logs is not None else None,
                oob=True,
            ),
        )


class JournalPollerAttrs(Attrs):
    pipeline_id: str
    cursor: NotRequired[str | None]
    is_busy: bool
    oob: NotRequired[bool]


class JournalPoller(Component[NoChildren, JournalPollerAttrs]):
    @override
    def render(self) -> div:
        el = div(id="journal-poller")
        if self.attrs["is_busy"]:
            el.attrs["hx_get"] = (
                f"/pipelines/{_url_id(self.attrs['pipeline_id'])}/logs{_qs(poll='1', cursor=self.attrs.get('cursor'))}"
            )
            el.attrs["hx_trigger"] = "every 2s"
            el.attrs["hx_swap"] = "outerHTML"
            el.attrs["hx_sync"] = "body:drop"
        if self.attrs.get("oob"):
            el.attrs["hx_swap_oob"] = "outerHTML"
        return el


class JournalPanelAttrs(Attrs):
    pipeline_id: str
    batch: NotRequired[JournalBatch | None]
    is_busy: NotRequired[bool]


class JournalPanel(Component[NoChildren, JournalPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline_id, batch = self.attrs["pipeline_id"], self.attrs.get("batch")
        pid = _url_id(pipeline_id)
        if batch is None:
            return Stack(
                header(
                    H3("Systemd Journal", classes=["no-block-margin"]),
                    Button(
                        "Open",
                        classes=["small"],
                        hx_get=f"/pipelines/{pid}/logs",
                        hx_target="#journal-panel",
                        hx_swap="outerHTML",
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                id="journal-panel",
                classes=["small"],
            )

        children: list[AnyChildren] = [
            header(
                H3("Systemd Journal", classes=["no-block-margin"]),
                Button(
                    "Close",
                    classes=["small"],
                    hx_get=f"/pipelines/{pid}/logs?closed=1",
                    hx_target="#journal-panel",
                    hx_swap="outerHTML",
                ),
                classes=["cluster", "justify-space-between", "align-center"],
            )
        ]
        if batch.error is not None:
            children.append(
                MessageWarning(Title("journalctl unavailable"), batch.error)
            )
        children.append(
            CodeBlock(
                batch.format() if batch.entries else "(no journal entries)",
                id="journal-lines",
                remove_whitespaces=False,
            )
        )
        children.append(
            JournalPoller(
                pipeline_id=pipeline_id,
                cursor=batch.cursor,
                is_busy=bool(self.attrs.get("is_busy")),
            )
        )
        return Stack(*children, id="journal-panel", classes=["small"])


class JournalPollResultAttrs(Attrs):
    pipeline_id: str
    batch: JournalBatch
    is_busy: bool
    had_cursor: bool


class JournalPollResult(Component[NoChildren, JournalPollResultAttrs]):
    @override
    def render(self) -> JournalPoller | Blank[AnyChildren]:
        batch = self.attrs["batch"]
        poller = JournalPoller(
            pipeline_id=self.attrs["pipeline_id"],
            cursor=batch.cursor,
            is_busy=self.attrs["is_busy"],
        )
        if not batch.entries:
            return poller
        had_cursor = self.attrs["had_cursor"]
        return Blank(
            poller,
            pre(
                ("\n" if had_cursor else "") + batch.format(),
                id="journal-lines",
                hx_swap_oob="beforeend" if had_cursor else "innerHTML",
            ),
        )


class StatusUpdateAttrs(Attrs):
    pipeline: PipelineView
    units: UnitSnapshot
    runs: tuple[RunView, ...]
    run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    step_to_notification: Mapping[str, str]
    selected_step: NotRequired[str | None]
    pipelines: tuple[PipelineView, ...]
    action_error: NotRequired[str | None]
    wake_journal: NotRequired[bool]
    reset_step_logs: NotRequired[bool]
    update_header: NotRequired[bool]


class StatusUpdate(Component[NoChildren, StatusUpdateAttrs]):
    @override
    def render(self) -> Blank[AnyChildren]:
        pipeline, units, runs, run_id = (
            self.attrs["pipeline"],
            self.attrs["units"],
            self.attrs["runs"],
            self.attrs.get("run_id"),
        )
        items: list[AnyChildren] = [
            StatusPanel(
                pipeline=pipeline,
                active_units=units.for_pipeline(pipeline.id),
                has_running_run=any(r.status == RunStatus.RUNNING for r in runs),
                systemd_error=units.error,
                run_id=run_id,
                action_error=self.attrs.get("action_error"),
            ),
            TopologyPanel(
                pipeline=pipeline,
                runs=runs,
                run_id=run_id,
                step_to_status=self.attrs["step_to_status"],
                step_to_notification=self.attrs["step_to_notification"],
                selected_step=self.attrs.get("selected_step"),
                oob=True,
            ),
            UnitList(
                pipelines=self.attrs["pipelines"],
                units=units,
                active_id=pipeline.id,
                oob=True,
            ),
        ]
        if self.attrs.get("update_header") is not False:
            items.append(
                PipelineHeader(
                    pipeline_id=pipeline.id,
                    run_id=run_id,
                    oob=True,
                )
            )
        if self.attrs.get("reset_step_logs"):
            items.append(
                StepLogsPanel(pipeline_id=pipeline.id, run_id=run_id, oob=True)
            )
        if self.attrs.get("wake_journal"):
            items.append(
                JournalPoller(
                    pipeline_id=pipeline.id,
                    is_busy=True,
                    oob=True,
                )
            )
        return Blank(*items)


class PipelineDetailAttrs(Attrs):
    pipeline: PipelineView
    units: UnitSnapshot
    runs: tuple[RunView, ...]
    run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    step_to_notification: Mapping[str, str]
    step_logs: NotRequired[StepLogs | None]
    env_pairs: tuple[tuple[str, str | None], ...]
    run_env: NotRequired[Mapping[str, str]]


class PipelineDetail(Component[NoChildren, PipelineDetailAttrs]):
    @override
    def render(self) -> main:
        pipeline, units, runs, run_id, step_logs = (
            self.attrs["pipeline"],
            self.attrs["units"],
            self.attrs["runs"],
            self.attrs.get("run_id"),
            self.attrs.get("step_logs"),
        )
        return main(
            Stack(
                PipelineHeader(pipeline_id=pipeline.id, run_id=run_id),
                Grid(
                    StatusPanel(
                        pipeline=pipeline,
                        active_units=units.for_pipeline(pipeline.id),
                        has_running_run=any(
                            r.status == RunStatus.RUNNING for r in runs
                        ),
                        systemd_error=units.error,
                        run_id=run_id,
                    ),
                    EnvPanel(
                        env_pairs=self.attrs["env_pairs"],
                        run_env=r
                        if (r := self.attrs.get("run_env")) is not None
                        else {},
                    ),
                ),
                TopologyPanel(
                    pipeline=pipeline,
                    runs=runs,
                    run_id=run_id,
                    step_to_status=self.attrs["step_to_status"],
                    step_to_notification=self.attrs["step_to_notification"],
                    selected_step=step_logs.step if step_logs is not None else None,
                ),
                StepLogsPanel(
                    pipeline_id=pipeline.id,
                    run_id=run_id,
                    step_logs=step_logs,
                ),
                JournalPanel(pipeline_id=pipeline.id),
            ),
            StepConfDialog(),
            PipelineTopoDialog(),
            id="main",
        )


class EmptyMainAttrs(Attrs):
    pipelines_dir: str
    error: NotRequired[str | None]


class EmptyMain(Component[NoChildren, EmptyMainAttrs]):
    @override
    def render(self) -> main:
        return main(
            Stack(
                MessageDanger(Title("Failed to scan pipelines"), error)
                if (error := self.attrs.get("error")) is not None
                else MessageInfo(
                    Title("Select a pipeline"),
                    f"Serving pipelines from {self.attrs['pipelines_dir']}.",
                )
            ),
            id="main",
        )


class PageAttrs(Attrs):
    title: str


class Page(ComponentStrict[AnyChildren, AnyChildren, PageAttrs]):
    @override
    def render(self) -> HtmlPage:
        return HtmlPage(
            Head(title=self.attrs["title"]),
            Body(
                Box(
                    Stack(
                        H1("runduct"),
                        WithSidebar(
                            Sidebar(self.children[0]),
                            self.children[1],
                        ),
                    ),
                    classes=["transparent"],
                    hx_ext="morph",
                ),
                script(src="https://unpkg.com/htmx.org@latest"),
                script(
                    src="https://unpkg.com/idiomorph@latest/dist/idiomorph-ext.min.js"
                ),
                htmx_enabled=False,
            ),
        )
