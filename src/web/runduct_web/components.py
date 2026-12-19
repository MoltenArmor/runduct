# pyright: standard
"""Ludic catalog components for runduct-web (zero custom JS)."""

from collections.abc import Mapping
from typing import NotRequired, override
from urllib.parse import quote, urlencode

from ludic.attrs import Attrs
from ludic.catalog.buttons import (
    Button,
    ButtonDanger,
    ButtonInfo,
    ButtonPrimary,
    ButtonSuccess,
    ButtonWarning,
)
from ludic.catalog.headers import H1, H2, H3, H4
from ludic.catalog.items import Key, Pairs, Value
from ludic.catalog.layouts import Box, Cluster, Grid, Sidebar, Stack, WithSidebar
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
    form,
    header,
    main,
    pre,
    style,
    textarea,
)
from ludic.html import (
    input as html_input,
)
from ludic.styles.types import CSSProperties
from ludic.types import AnyChildren, NoChildren

from runduct_web.layout import layer_steps
from runduct_web.models import (
    JournalBatch,
    PipelineKind,
    PipelineView,
    RunView,
    StepLogs,
    StepScript,
    StepView,
    UnitSnapshot,
    UnitState,
)


def _url_id(pipeline_id: str) -> str:
    return quote(pipeline_id, safe="@-._~")


def _format_conf_key(key: str) -> str:
    return key.replace("_", " ").capitalize()


def _format_timeout(timeout: float) -> str:
    return f"{int(timeout)}s" if timeout.is_integer() else f"{timeout}s"


def _status_button_cls(status: str | None) -> type[Button]:
    match status:
        case "succeeded":
            return ButtonSuccess
        case "failed" | "timed_out":
            return ButtonDanger
        case "running":
            return ButtonInfo
        case "cached":
            return ButtonPrimary
        case "skipped":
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

        active_units = self.attrs["active_units"]
        body = self.attrs.get("description") or self.attrs["pipeline_id"]
        if not active_units:
            return Message(Title("idle"), body)

        count = (
            f"{len(active_units)}/{concurrency}"
            if (concurrency := self.attrs.get("concurrency")) is not None
            else str(len(active_units))
        )
        summary = f"running ({count})"
        if all(u.active == "deactivating" for u in active_units):
            return MessageWarning(Title(summary), body)
        if any(u.active in ("activating", "reloading") for u in active_units):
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
        units_url = (
            f"/partials/units?{urlencode({'active': active_id})}"
            if active_id is not None
            else "/partials/units"
        )
        items = tuple(
            NavItem(
                f"{p.id} [{_format_unit_badge(p, units)}]",
                to=f"/pipelines/{_url_id(p.id)}",
                active=(p.id == active_id),
            )
            for p in pipelines
        )
        content: AnyChildren = (
            Navigation(*items) if items else Paragraph("No pipelines found.")
        )
        box = Box(
            Stack(H3("Pipelines"), content, classes=["small"]),
            id="unit-list",
            hx_get=units_url,
            hx_trigger="every 5s",
            hx_swap="outerHTML",
        )
        if self.attrs.get("oob"):
            box.attrs["hx_swap_oob"] = "outerHTML"
        return box


class StatusPanelAttrs(Attrs):
    pipeline: PipelineView
    active_units: tuple[UnitState, ...]
    has_running_run: bool
    systemd_error: NotRequired[str | None]
    cur_run_id: NotRequired[str | None]
    action_error: NotRequired[str | None]


class StatusPanel(Component[NoChildren, StatusPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline, active_units, cur_run_id, action_error = (
            self.attrs["pipeline"],
            self.attrs["active_units"],
            self.attrs.get("cur_run_id"),
            self.attrs.get("action_error"),
        )
        pid = _url_id(pipeline.id)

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
        if pipeline.formatted_env:
            meta_items.append(
                (_format_conf_key("env"), ", ".join(pipeline.formatted_env))
            )

        children: list[AnyChildren] = [
            StatusBanner(
                pipeline_id=pipeline.id,
                active_units=active_units,
                concurrency=pipeline.concurrency,
                description=pipeline.description,
                systemd_error=self.attrs.get("systemd_error"),
            ),
        ]
        if action_error is not None:
            children.append(MessageDanger(Title("Action failed"), action_error))
        if active_units:
            unit_rows = tuple(
                div(
                    Paragraph(Code(u.unit), f" {u.active} ({u.sub})"),
                    ButtonDanger(
                        "Stop",
                        classes=["small"],
                        hx_post=f"/pipelines/{pid}/stop?{urlencode({'unit': u.unit})}",
                        hx_target="#pipeline-status",
                        hx_swap="outerHTML",
                    ),
                    classes=["cluster", "justify-space-between", "align-center", "small"],
                )
                for u in active_units
            )
            children.append(Box(Stack(*unit_rows, classes=["tiny"]), classes=["small"]))
        children.append(
            Box(
                Pairs(*(x for k, v in meta_items for x in (Key(k), Value(v)))),
                classes=["small"],
            )
        )

        panel = Stack(*children, id="pipeline-status", classes=["small"])
        if active_units or self.attrs["has_running_run"]:
            panel.attrs["hx_get"] = (
                f"/pipelines/{pid}/status?{urlencode({'run_id': cur_run_id})}"
                if cur_run_id is not None
                else f"/pipelines/{pid}/status"
            )
            panel.attrs["hx_trigger"] = "every 2s"
            panel.attrs["hx_swap"] = "outerHTML"
        return panel


class EnvRowAttrs(Attrs):
    key: NotRequired[str]
    value: NotRequired[str | None]
    readonly: NotRequired[bool]


class EnvRow(Component[NoChildren, EnvRowAttrs]):
    """Single key/value row with fixed-height multiline value textarea."""

    @override
    def render(self) -> div:
        key, value, readonly = (
            k if (k := self.attrs.get("key")) is not None else "",
            self.attrs.get("value"),
            bool(self.attrs.get("readonly")),
        )
        action: AnyChildren = (
            div()
            if readonly
            else ButtonDanger(
                "×",
                type="button",
                classes=["small"],
                hx_delete="/partials/env-row",
                hx_target="closest .env-row",
                hx_swap="outerHTML",
            )
        )
        return div(
            html_input(
                type="text",
                name="env_key",
                value=key,
                placeholder="KEY",
                readonly=readonly,
            ),
            textarea(
                *((value,) if value else ()),
                name="env_val",
                rows=1,
                placeholder="(unset)",
            ),
            action,
            classes=["env-row"],
        )


class EnvPanelAttrs(Attrs):
    env_pairs: NotRequired[tuple[tuple[str, str | None], ...]]


class EnvPanel(Component[NoChildren, EnvPanelAttrs]):
    """Interactive runtime env key/value editor, kept outside polled fragments."""

    styles = style.use(
        lambda theme: {
            ".env-panel": {
                "min-inline-size": "min(100%, 38ch)",
            },
            ".env-row": {
                "display": "grid",
                "grid-template-columns": "minmax(0, 1fr) minmax(0, 1.3fr) 2rem",
                "gap": theme.sizes.xxs,
                "align-items": "center",
            },
            (".env-row input", ".env-row textarea"): {
                "inline-size": "100%",
                "height": theme.sizes.xxxxl,
                "padding": f"{theme.sizes.xxxxs} {theme.sizes.xs}",
                "border": (
                    f"{theme.borders.thin} solid {theme.colors.light.darken(2)}"
                ),
                "border-radius": theme.rounding.normal,
                "box-sizing": "border-box",
                "font-family": "inherit",
                "font-size": theme.fonts.size * 0.9,
                "line-height": 1.4,
                "background-color": theme.colors.white,
            },
            ".env-row textarea": {
                "resize": "none",
                "overflow-y": "auto",
            },
            ".env-row input[readonly]": {
                "background-color": theme.colors.light,
            },
            (".env-row input:focus", ".env-row textarea:focus"): {
                "outline": "none",
                "border-color": theme.colors.light.darken(7),
                "border-width": theme.borders.thin,
            },
        }
    )

    @override
    def render(self) -> Box:
        rows = (
            tuple(EnvRow(key=k, value=v, readonly=True) for k, v in pairs)
            if (pairs := self.attrs.get("env_pairs"))
            else (EnvRow(),)
        )
        return Box(
            form(
                Stack(
                    header(
                        H4("Runtime Env", classes=["no-block-margin"]),
                        Button(
                            "+",
                            type="button",
                            classes=["small"],
                            hx_get="/partials/env-row",
                            hx_target="#env-rows",
                            hx_swap="beforeend",
                        ),
                        classes=["cluster", "justify-space-between", "align-center"],
                    ),
                    Stack(*rows, id="env-rows", classes=["tiny"]),
                    classes=["small"],
                ),
                id="env-form",
            ),
            classes=["small", "env-panel"],
        )


class PopoverDialogAttrs(Attrs):
    dialog_id: str
    title: str
    style: NotRequired[CSSProperties]


class PopoverDialog(Component[AnyChildren, PopoverDialogAttrs]):
    """Shared native HTML popover dialog chrome (header + close button + body)."""

    @override
    def render(self) -> dialog:
        style: CSSProperties = (
            {"margin": "auto", **extra}
            if (extra := self.attrs.get("style")) is not None
            else {"margin": "auto"}
        )
        return dialog(
            Stack(
                header(
                    H3(self.attrs["title"], classes=["no-block-margin"]),
                    Button(
                        "Close",
                        type="button",
                        classes=["small"],
                        popovertarget=self.attrs["dialog_id"],
                        popovertargetaction="hide",
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                *self.children,
                classes=["small"],
            ),
            id=self.attrs["dialog_id"],
            attrs={"popover": "auto"},
            classes=["box"],
            style=style,
        )


class StepScriptContentAttrs(Attrs):
    script: StepScript


class StepScriptContent(Component[NoChildren, StepScriptContentAttrs]):
    @override
    def render(self) -> Stack:
        script = self.attrs["script"]
        children: list[AnyChildren] = [Paragraph(Code(str(script.path)))]
        if script.error is not None:
            children.append(MessageWarning(Title("Read error"), script.error))
        if script.truncated:
            children.append(
                MessageInfo("Showing leading preview only (script exceeded limit).")
            )
        if script.content is None:
            display = "(not found)"
        elif not script.content:
            display = "(empty)"
        else:
            display = script.content
        children.append(
            CodeBlock(
                display,
                label=f"{script.step}/run",
                copy_button=True,
                remove_whitespaces=False,
            )
        )
        return Stack(*children, classes=["small"])


class StepScriptDialog(Component[NoChildren, Attrs]):
    """Native HTML popover dialog displaying a step's `run` entrypoint script."""

    @override
    def render(self) -> PopoverDialog:
        return PopoverDialog(
            div(Paragraph("Loading..."), id="step-script-body"),
            dialog_id="step-script-dialog",
            title="Step Script",
            style={
                "max-inline-size": "min(90vw, 100ch)",
                "max-block-size": "85vh",
                "overflow": "auto",
            },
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
    """Native HTML popover dialog displaying a step's resolved configuration."""

    @override
    def render(self) -> PopoverDialog:
        return PopoverDialog(
            div(Paragraph("Loading..."), id="step-conf-body"),
            dialog_id="step-conf-dialog",
            title="Step Config",
            style={
                "min-inline-size": "min(85vw, 48ch)",
                "max-inline-size": "min(90vw, 80ch)",
                "max-block-size": "85vh",
                "overflow": "auto",
            },
        )


class StepCardAttrs(Attrs):
    pipeline_id: str
    pipeline_kind: PipelineKind
    step: StepView
    status: NotRequired[str | None]
    run_id: NotRequired[str | None]


class StepCard(Component[NoChildren, StepCardAttrs]):
    @override
    def render(self) -> Box:
        pipeline_kind, step, status, run_id = (
            self.attrs["pipeline_kind"],
            self.attrs["step"],
            self.attrs.get("status"),
            self.attrs.get("run_id"),
        )
        pid, sname = _url_id(self.attrs["pipeline_id"]), _url_id(step.name)
        logs_url = (
            f"/pipelines/{pid}/steps/{sname}/logs?{urlencode({'run_id': run_id})}"
            if run_id is not None
            else f"/pipelines/{pid}/steps/{sname}/logs"
        )
        label = f"{step.name} ({status})" if status is not None else step.name
        btn_cls = _status_button_cls(status)

        buttons: list[AnyChildren] = [
            btn_cls(
                label,
                classes=["small"],
                hx_get=logs_url,
                hx_target="#step-logs",
                hx_swap="outerHTML",
            ),
            Button(
                "Code",
                type="button",
                classes=["small"],
                popovertarget="step-script-dialog",
                popovertargetaction="show",
                hx_get=f"/pipelines/{pid}/steps/{sname}/script",
                hx_target="#step-script-body",
                hx_swap="innerHTML",
            ),
            Button(
                "Conf",
                type="button",
                classes=["small"],
                popovertarget="step-conf-dialog",
                popovertargetaction="show",
                hx_get=f"/pipelines/{pid}/steps/{sname}/conf",
                hx_target="#step-conf-body",
                hx_swap="innerHTML",
            ),
        ]
        if pipeline_kind is not PipelineKind.STREAM:
            run_url = (
                f"/pipelines/{pid}/steps/{sname}/run?{urlencode({'run_id': run_id})}"
                if run_id is not None and pipeline_kind is PipelineKind.ARTIFACT
                else f"/pipelines/{pid}/steps/{sname}/run"
            )
            buttons.append(
                Button(
                    "Run",
                    classes=["small"],
                    hx_post=run_url,
                    hx_include="#env-form",
                    hx_target="#pipeline-status",
                    hx_swap="outerHTML",
                )
            )

        card_items: list[AnyChildren] = [
            div(*buttons, classes=["cluster", "flex-end", "small"])
        ]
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
    selected_run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    oob: NotRequired[bool]


class TopologyPanel(Component[NoChildren, TopologyPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline, runs, selected_run_id, step_to_status = (
            self.attrs["pipeline"],
            self.attrs["runs"],
            self.attrs.get("selected_run_id"),
            self.attrs["step_to_status"],
        )
        pid = _url_id(pipeline.id)

        children: list[AnyChildren] = [H3("Steps")]
        if runs:
            latest_run_id = runs[0].run_id
            run_buttons = tuple(
                (
                    ButtonPrimary
                    if r.run_id == selected_run_id
                    else _status_button_cls(r.status)
                )(
                    f"{r.run_id} [{r.status}]",
                    classes=["small"],
                    hx_get=(
                        f"/pipelines/{pid}"
                        if r.run_id == latest_run_id
                        else f"/pipelines/{pid}?{urlencode({'run_id': r.run_id})}"
                    ),
                    hx_target="#main",
                    hx_swap="outerHTML",
                )
                for r in runs[:8]
            )
            children.append(div(*run_buttons, classes=["cluster", "small"]))
        else:
            children.append(Paragraph("No recorded runs yet."))

        for idx, layer in enumerate(layer_steps(pipeline.steps), start=1):
            children.append(H4(f"Stage {idx}"))
            children.append(
                Grid(
                    *(
                        StepCard(
                            pipeline_id=pipeline.id,
                            pipeline_kind=pipeline.kind,
                            step=step,
                            status=step_to_status.get(step.name),
                            run_id=selected_run_id,
                        )
                        for step in layer
                    )
                )
            )

        panel = Stack(*children, id="topology-panel", classes=["small"])
        if self.attrs.get("oob"):
            panel.attrs["hx_swap_oob"] = "outerHTML"
        return panel


class StreamLogBoxAttrs(Attrs):
    text: str | None


class StreamLogBox(Component[NoChildren, StreamLogBoxAttrs]):
    @override
    def render(self) -> CodeBlock:
        text = self.attrs["text"]
        if text is None:
            display = "(not recorded)"
        elif not text:
            display = "(empty)"
        else:
            display = text
        return CodeBlock(display, remove_whitespaces=False)


class StepLogsPanelAttrs(Attrs):
    pipeline_id: str
    step_logs: NotRequired[StepLogs | None]
    message: NotRequired[str | None]
    oob: NotRequired[bool]


class StepLogsPanel(Component[NoChildren, StepLogsPanelAttrs]):
    @override
    def render(self) -> Box:
        if (step_logs := self.attrs.get("step_logs")) is None:
            content = MessageInfo(
                msg
                if (msg := self.attrs.get("message")) is not None
                else "Click any step above to inspect its stdout and stderr."
            )
            box = Box(content, id="step-logs")
            if self.attrs.get("oob"):
                box.attrs["hx_swap_oob"] = "outerHTML"
            return box

        pid, sname = _url_id(self.attrs["pipeline_id"]), _url_id(step_logs.step)
        logs_url = f"/pipelines/{pid}/steps/{sname}/logs?{urlencode({'run_id': step_logs.run_id})}"
        meta = (
            f"run={step_logs.run_id}  status={step_logs.status}"
            if step_logs.status is not None
            else f"run={step_logs.run_id}"
        )

        children: list[AnyChildren] = [
            header(
                H3(f"Step: {step_logs.step}", classes=["no-block-margin"]),
                Button(
                    "Close",
                    classes=["small"],
                    hx_get=f"/pipelines/{pid}/steps/{sname}/logs?closed=1",
                    hx_target="#step-logs",
                    hx_swap="outerHTML",
                ),
                classes=["cluster", "justify-space-between", "align-center"],
            ),
            Paragraph(Code(meta)),
        ]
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
        if step_logs.status == "running":
            box.attrs["hx_get"] = logs_url
            box.attrs["hx_trigger"] = "every 2s"
            box.attrs["hx_swap"] = "outerHTML"
        return box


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
            pid = _url_id(self.attrs["pipeline_id"])
            params = (
                {"poll": "1", "cursor": cursor}
                if (cursor := self.attrs.get("cursor")) is not None
                else {"poll": "1"}
            )
            el.attrs["hx_get"] = f"/pipelines/{pid}/logs?{urlencode(params)}"
            el.attrs["hx_trigger"] = "every 2s"
            el.attrs["hx_swap"] = "outerHTML"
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
        content = batch.format() if batch.entries else "(no journal entries)"
        children.append(
            CodeBlock(content, id="journal-lines", remove_whitespaces=False)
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
    selected_run_id: NotRequired[str | None]
    cur_run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    pipelines: tuple[PipelineView, ...]
    action_error: NotRequired[str | None]
    wake_journal: NotRequired[bool]
    reset_step_logs: NotRequired[bool]


class StatusUpdate(Component[NoChildren, StatusUpdateAttrs]):
    @override
    def render(self) -> Blank[AnyChildren]:
        pipeline, units, runs = (
            self.attrs["pipeline"],
            self.attrs["units"],
            self.attrs["runs"],
        )
        items: list[AnyChildren] = [
            StatusPanel(
                pipeline=pipeline,
                active_units=units.for_pipeline(pipeline.id),
                has_running_run=any(r.status == "running" for r in runs),
                systemd_error=units.error,
                cur_run_id=self.attrs.get("cur_run_id"),
                action_error=self.attrs.get("action_error"),
            ),
            TopologyPanel(
                pipeline=pipeline,
                runs=runs,
                selected_run_id=self.attrs.get("selected_run_id"),
                step_to_status=self.attrs["step_to_status"],
                oob=True,
            ),
            UnitList(
                pipelines=self.attrs["pipelines"],
                units=units,
                active_id=pipeline.id,
                oob=True,
            ),
        ]
        if self.attrs.get("reset_step_logs"):
            items.append(StepLogsPanel(pipeline_id=pipeline.id, oob=True))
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
    selected_run_id: NotRequired[str | None]
    cur_run_id: NotRequired[str | None]
    step_to_status: Mapping[str, str]
    step_logs: NotRequired[StepLogs | None]
    env_pairs: tuple[tuple[str, str | None], ...]


class PipelineDetail(Component[NoChildren, PipelineDetailAttrs]):
    @override
    def render(self) -> main:
        pipeline, units, runs, cur_run_id = (
            self.attrs["pipeline"],
            self.attrs["units"],
            self.attrs["runs"],
            self.attrs.get("cur_run_id"),
        )
        pid = _url_id(pipeline.id)
        controls = Cluster(
            ButtonPrimary(
                "Start",
                hx_post=f"/pipelines/{pid}/start",
                hx_include="#env-form",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            ButtonDanger(
                "Stop All",
                hx_post=f"/pipelines/{pid}/stop",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            Button(
                "Refresh",
                hx_get=f"/pipelines/{pid}/status",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            classes=["small"],
        )
        title_bar = header(
            H2(pipeline.id, classes=["no-block-margin"]),
            controls,
            classes=["cluster", "justify-space-between", "align-center"],
        )
        return main(
            Stack(
                title_bar,
                WithSidebar(
                    StatusPanel(
                        pipeline=pipeline,
                        active_units=units.for_pipeline(pipeline.id),
                        has_running_run=any(r.status == "running" for r in runs),
                        systemd_error=units.error,
                        cur_run_id=cur_run_id,
                    ),
                    Sidebar(EnvPanel(env_pairs=self.attrs["env_pairs"])),
                ),
                TopologyPanel(
                    pipeline=pipeline,
                    runs=runs,
                    selected_run_id=self.attrs.get("selected_run_id"),
                    step_to_status=self.attrs["step_to_status"],
                ),
                StepLogsPanel(
                    pipeline_id=pipeline.id,
                    step_logs=self.attrs.get("step_logs"),
                ),
                JournalPanel(pipeline_id=pipeline.id),
            ),
            StepScriptDialog(),
            StepConfDialog(),
            id="main",
        )


class EmptyMainAttrs(Attrs):
    pipelines_dir: str
    error: NotRequired[str | None]


class EmptyMain(Component[NoChildren, EmptyMainAttrs]):
    @override
    def render(self) -> main:
        error = self.attrs.get("error")
        content: AnyChildren = (
            MessageDanger(Title("Failed to scan pipelines"), error)
            if error is not None
            else MessageInfo(
                Title("Select a pipeline"),
                f"Serving pipelines from {self.attrs['pipelines_dir']}.",
            )
        )
        return main(Stack(content), id="main")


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
                ),
                htmx_enabled=True,
            ),
        )
