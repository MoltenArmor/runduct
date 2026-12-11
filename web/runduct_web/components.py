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
from ludic.catalog.forms import TextAreaField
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
from ludic.html import dialog, div, header, main, pre
from ludic.types import AnyChildren, NoChildren

from runduct_web.layout import layer_steps
from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    PipelineView,
    RunView,
    StepLogs,
    StepScript,
    StepView,
    UnitState,
)


def _url_id(pipeline_id: str) -> str:
    return quote(pipeline_id, safe="@-._~")


def _step_button_cls(status: str | None) -> type[Button]:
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


def _format_journal_entry(entry: JournalEntry) -> str:
    if entry.ts is not None and entry.message is not None:
        return f"{entry.ts}  {entry.message}"
    if entry.message is not None:
        return entry.message
    if entry.ts is not None:
        return entry.ts
    return ""


def _format_journal_lines(batch: JournalBatch) -> str:
    return "\n".join(_format_journal_entry(entry) for entry in batch.entries)


class StatusBannerAttrs(Attrs):
    state: UnitState
    description: NotRequired[str | None]


class StatusBanner(Component[NoChildren, StatusBannerAttrs]):
    @override
    def render(self) -> Message:
        state = self.attrs["state"]
        body = self.attrs.get("description") or state.unit
        summary = f"{state.active} ({state.sub})"
        if state.result is not None and state.result != "success":
            summary = f"{summary} — result={state.result}"
        match state.active:
            case "active":
                return MessageSuccess(Title(summary), body)
            case "activating" | "reloading":
                return MessageInfo(Title(summary), body)
            case "deactivating":
                return MessageWarning(Title(summary), body)
            case "failed":
                return MessageDanger(Title(summary), body)
            case _:
                return Message(Title(summary), body)


class UnitListAttrs(Attrs):
    pipelines: tuple[PipelineView, ...]
    unit_to_state: Mapping[str, UnitState]
    active_id: NotRequired[str | None]
    oob: NotRequired[bool]


class UnitList(Component[NoChildren, UnitListAttrs]):
    @override
    def render(self) -> Box:
        pipelines = self.attrs["pipelines"]
        unit_to_state = self.attrs["unit_to_state"]
        active_id = self.attrs.get("active_id")
        units_url = (
            f"/partials/units?{urlencode({'active': active_id})}"
            if active_id is not None
            else "/partials/units"
        )
        items = tuple(
            NavItem(
                f"{p.id} [{unit_to_state.get(p.unit, UnitState(p.unit)).active}]",
                to=f"/pipelines/{_url_id(p.id)}",
                active=(p.id == active_id),
            )
            for p in pipelines
        )
        content: AnyChildren = (
            Navigation(*items) if items else Paragraph("No pipelines found.")
        )
        inner = Stack(
            H3("Pipelines"),
            content,
            classes=["small"],
        )
        if self.attrs.get("oob", False):
            return Box(
                inner,
                id="unit-list",
                hx_get=units_url,
                hx_trigger="every 5s",
                hx_swap="outerHTML",
                hx_swap_oob="outerHTML",
            )
        return Box(
            inner,
            id="unit-list",
            hx_get=units_url,
            hx_trigger="every 5s",
            hx_swap="outerHTML",
        )


class StatusPanelAttrs(Attrs):
    pipeline: PipelineView
    state: UnitState
    action_error: NotRequired[str | None]
    force_poll: NotRequired[bool]


class StatusPanel(Component[NoChildren, StatusPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline = self.attrs["pipeline"]
        state = self.attrs["state"]
        action_error = self.attrs.get("action_error")
        pid = _url_id(pipeline.id)

        meta_items: list[tuple[str, str]] = [
            ("Kind", pipeline.kind),
            ("Unit", pipeline.unit),
            ("Load", state.load),
            ("Root", str(pipeline.root)),
        ]
        if state.active_enter is not None:
            meta_items.append(("Started", state.active_enter))
        if state.exit_ts is not None:
            meta_items.append(("Exited", state.exit_ts))

        controls = Cluster(
            ButtonPrimary(
                "Start",
                hx_post=f"/pipelines/{pid}/start",
                hx_include="#env_json",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            ButtonDanger(
                "Stop",
                hx_post=f"/pipelines/{pid}/stop",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            ButtonSecondary(
                "Restart",
                hx_post=f"/pipelines/{pid}/restart",
                hx_include="#env_json",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            Button(
                "Refresh",
                hx_get=f"/pipelines/{pid}/status",
                hx_target="#pipeline-status",
                hx_swap="outerHTML",
            ),
            Button(
                "Env",
                type="button",
                popovertarget="env-dialog",
            ),
            classes=["small"],
        )

        title_bar = header(
            H2(pipeline.id, classes=["no-block-margin"]),
            controls,
            classes=["cluster", "justify-space-between", "align-center"],
        )

        children: list[AnyChildren] = [
            title_bar,
            StatusBanner(state=state, description=pipeline.description),
        ]
        if action_error is not None:
            children.append(MessageDanger(Title("Action failed"), action_error))
        children.append(
            Box(
                Pairs(*(x for k, v in meta_items for x in (Key(k), Value(v)))),
                classes=["small"],
            )
        )

        if state.is_busy or self.attrs.get("force_poll", False):
            return Stack(
                *children,
                id="pipeline-status",
                classes=["small"],
                hx_get=f"/pipelines/{pid}/status?polling=1",
                hx_trigger="every 2s",
                hx_swap="outerHTML",
            )
        return Stack(*children, id="pipeline-status", classes=["small"])


class EnvDialog(Component[NoChildren, Attrs]):
    """Native HTML popover dialog for runtime env JSON, kept outside polled fragments."""

    @override
    def render(self) -> dialog:
        return dialog(
            Stack(
                header(
                    H3("Runtime Env", classes=["no-block-margin"]),
                    Button(
                        "Close",
                        type="button",
                        classes=["small"],
                        popovertarget="env-dialog",
                        popovertargetaction="hide",
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                Paragraph(
                    "JSON object passed to Start, Restart, and single-step Run."
                ),
                TextAreaField(
                    name="env_json",
                    rows=6,
                    cols=48,
                    placeholder='{"KEY": "VALUE"}',
                ),
                classes=["small"],
            ),
            id="env-dialog",
            attrs={"popover": "auto"},
            classes=["box"],
            style={"margin": "auto"},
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
    def render(self) -> dialog:
        return dialog(
            Stack(
                header(
                    H3("Step Script", classes=["no-block-margin"]),
                    Button(
                        "Close",
                        type="button",
                        classes=["small"],
                        popovertarget="step-script-dialog",
                        popovertargetaction="hide",
                    ),
                    classes=["cluster", "justify-space-between", "align-center"],
                ),
                div(Paragraph("Loading..."), id="step-script-body"),
                classes=["small"],
            ),
            id="step-script-dialog",
            attrs={"popover": "auto"},
            classes=["box"],
            style={
                "margin": "auto",
                "max-inline-size": "min(90vw, 100ch)",
                "max-block-size": "85vh",
                "overflow": "auto",
            },
        )


class StepCardAttrs(Attrs):
    pipeline_id: str
    pipeline_kind: str
    step: StepView
    status: NotRequired[str | None]
    run_id: NotRequired[str | None]


class StepCard(Component[NoChildren, StepCardAttrs]):
    @override
    def render(self) -> Box:
        pid = _url_id(self.attrs["pipeline_id"])
        pipeline_kind = self.attrs["pipeline_kind"]
        step = self.attrs["step"]
        status = self.attrs.get("status")
        run_id = self.attrs.get("run_id")

        sname = _url_id(step.name)
        logs_url = (
            f"/pipelines/{pid}/steps/{sname}/logs?{urlencode({'run_id': run_id})}"
            if run_id is not None
            else f"/pipelines/{pid}/steps/{sname}/logs"
        )
        label = f"{step.name} ({status})" if status is not None else step.name
        btn_cls = _step_button_cls(status)

        buttons: list[AnyChildren] = [
            btn_cls(
                label,
                classes=["small"],
                hx_get=logs_url,
                hx_target="#step-logs",
                hx_swap="outerHTML",
            ),
            Button(
                "Show",
                type="button",
                classes=["small"],
                popovertarget="step-script-dialog",
                popovertargetaction="show",
                hx_get=f"/pipelines/{pid}/steps/{sname}/script",
                hx_target="#step-script-body",
                hx_swap="innerHTML",
            ),
        ]
        if pipeline_kind != "stream":
            run_url = (
                f"/pipelines/{pid}/steps/{sname}/run?{urlencode({'run_id': run_id})}"
                if run_id is not None and pipeline_kind == "dag"
                else f"/pipelines/{pid}/steps/{sname}/run"
            )
            buttons.append(
                Button(
                    "Run",
                    classes=["small"],
                    hx_post=run_url,
                    hx_include="#env_json",
                    hx_target="#pipeline-status",
                    hx_swap="outerHTML",
                )
            )

        card_items: list[AnyChildren] = [
            div(*buttons, classes=["cluster", "flex-end", "small"])
        ]
        if step.needs:
            card_items.append(Paragraph("needs: ", Code(", ".join(step.needs))))
        if step.inputs:
            card_items.append(
                Paragraph(
                    "in: ",
                    Code(", ".join(f"{k}<-{v}" for k, v in step.inputs.items())),
                )
            )
        if step.outputs:
            card_items.append(Paragraph("out: ", Code(", ".join(step.outputs))))
        if step.timeout is not None:
            card_items.append(Paragraph(f"timeout: {step.timeout}s"))
        if step.retries:
            card_items.append(Paragraph(f"retries: {step.retries}"))

        return Box(Stack(*card_items, classes=["tiny"]), classes=["small"])


class TopologyPanelAttrs(Attrs):
    pipeline: PipelineView
    runs: tuple[RunView, ...]
    selected_run: NotRequired[RunView | None]
    step_statuses: Mapping[str, str]
    oob: NotRequired[bool]


class TopologyPanel(Component[NoChildren, TopologyPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline = self.attrs["pipeline"]
        runs = self.attrs["runs"]
        selected_run = self.attrs.get("selected_run")
        step_statuses = self.attrs["step_statuses"]

        pid = _url_id(pipeline.id)
        selected_run_id = selected_run.run_id if selected_run is not None else None

        children: list[AnyChildren] = [H3("Steps")]
        if runs:
            run_buttons = tuple(
                (ButtonPrimary if r.run_id == selected_run_id else Button)(
                    f"{r.run_id} [{r.status}]",
                    classes=["small"],
                    hx_get=f"/pipelines/{pid}?{urlencode({'run_id': r.run_id})}",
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
                            status=step_statuses.get(step.name),
                            run_id=selected_run_id,
                        )
                        for step in layer
                    )
                )
            )

        if self.attrs.get("oob", False):
            return Stack(
                *children,
                id="topology-panel",
                classes=["small"],
                hx_swap_oob="outerHTML",
            )
        return Stack(*children, id="topology-panel", classes=["small"])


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
    is_live: NotRequired[bool]
    oob: NotRequired[bool]


class StepLogsPanel(Component[NoChildren, StepLogsPanelAttrs]):
    @override
    def render(self) -> Box:
        step_logs = self.attrs.get("step_logs")
        if step_logs is None:
            message = self.attrs.get("message")
            content = MessageInfo(
                message
                if message is not None
                else "Click any step above to inspect its stdout and stderr."
            )
            if self.attrs.get("oob", False):
                return Box(content, id="step-logs", hx_swap_oob="outerHTML")
            return Box(content, id="step-logs")

        pid = _url_id(self.attrs["pipeline_id"])
        sname = _url_id(step_logs.step)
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
                    "Refresh",
                    classes=["small"],
                    hx_get=logs_url,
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
                MessageInfo("Showing trailing output only (log exceeded preview limit).")
            )
        children.extend(
            (
                H4("stdout"),
                StreamLogBox(text=step_logs.stdout),
                H4("stderr"),
                StreamLogBox(text=step_logs.stderr),
            )
        )
        if self.attrs.get("is_live", False):
            return Box(
                Stack(*children, classes=["small"]),
                id="step-logs",
                hx_get=logs_url,
                hx_trigger="every 2s",
                hx_swap="outerHTML",
            )
        return Box(Stack(*children, classes=["small"]), id="step-logs")


class JournalPollerAttrs(Attrs):
    pipeline_id: str
    cursor: NotRequired[str | None]
    is_busy: bool
    oob: NotRequired[bool]


class JournalPoller(Component[NoChildren, JournalPollerAttrs]):
    @override
    def render(self) -> div:
        oob = self.attrs.get("oob", False)
        if not self.attrs["is_busy"]:
            return (
                div(id="journal-poller", hx_swap_oob="outerHTML")
                if oob
                else div(id="journal-poller")
            )
        pid = _url_id(self.attrs["pipeline_id"])
        cursor = self.attrs.get("cursor")
        params = {"poll": "1", "cursor": cursor} if cursor is not None else {"poll": "1"}
        url = f"/pipelines/{pid}/logs?{urlencode(params)}"
        if oob:
            return div(
                id="journal-poller",
                hx_get=url,
                hx_trigger="every 2s",
                hx_swap="outerHTML",
                hx_swap_oob="outerHTML",
            )
        return div(
            id="journal-poller",
            hx_get=url,
            hx_trigger="every 2s",
            hx_swap="outerHTML",
        )


class JournalPanelAttrs(Attrs):
    pipeline_id: str
    batch: JournalBatch
    is_busy: bool


class JournalPanel(Component[NoChildren, JournalPanelAttrs]):
    @override
    def render(self) -> Stack:
        pipeline_id = self.attrs["pipeline_id"]
        batch = self.attrs["batch"]
        pid = _url_id(pipeline_id)

        children: list[AnyChildren] = [
            header(
                H3("Systemd Journal", classes=["no-block-margin"]),
                Button(
                    "Refresh",
                    classes=["small"],
                    hx_get=f"/pipelines/{pid}/logs",
                    hx_target="#journal-panel",
                    hx_swap="outerHTML",
                ),
                classes=["cluster", "justify-space-between", "align-center"],
            )
        ]
        if batch.error is not None:
            children.append(MessageWarning(Title("journalctl unavailable"), batch.error))
        content = (
            _format_journal_lines(batch) if batch.entries else "(no journal entries)"
        )
        children.append(
            CodeBlock(content, id="journal-lines", remove_whitespaces=False)
        )
        children.append(
            JournalPoller(
                pipeline_id=pipeline_id,
                cursor=batch.cursor,
                is_busy=self.attrs["is_busy"],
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
        if self.attrs["had_cursor"]:
            return Blank(
                poller,
                pre(
                    "\n" + _format_journal_lines(batch),
                    id="journal-lines",
                    hx_swap_oob="beforeend",
                ),
            )
        return Blank(
            poller,
            pre(
                _format_journal_lines(batch),
                id="journal-lines",
                hx_swap_oob="innerHTML",
            ),
        )


class StatusUpdateAttrs(Attrs):
    pipeline: PipelineView
    state: UnitState
    runs: tuple[RunView, ...]
    selected_run: NotRequired[RunView | None]
    step_statuses: Mapping[str, str]
    pipelines: tuple[PipelineView, ...]
    unit_to_state: Mapping[str, UnitState]
    action_error: NotRequired[str | None]
    force_poll: NotRequired[bool]
    wake_journal: NotRequired[bool]
    reset_step_logs: NotRequired[bool]


class StatusUpdate(Component[NoChildren, StatusUpdateAttrs]):
    @override
    def render(self) -> Blank[AnyChildren]:
        pipeline = self.attrs["pipeline"]
        items: list[AnyChildren] = [
            StatusPanel(
                pipeline=pipeline,
                state=self.attrs["state"],
                action_error=self.attrs.get("action_error"),
                force_poll=self.attrs.get("force_poll", False),
            ),
            TopologyPanel(
                pipeline=pipeline,
                runs=self.attrs["runs"],
                selected_run=self.attrs.get("selected_run"),
                step_statuses=self.attrs["step_statuses"],
                oob=True,
            ),
            UnitList(
                pipelines=self.attrs["pipelines"],
                unit_to_state=self.attrs["unit_to_state"],
                active_id=pipeline.id,
                oob=True,
            ),
        ]
        if self.attrs.get("reset_step_logs", False):
            items.append(StepLogsPanel(pipeline_id=pipeline.id, oob=True))
        if self.attrs.get("wake_journal", False):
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
    state: UnitState
    runs: tuple[RunView, ...]
    selected_run: NotRequired[RunView | None]
    step_statuses: Mapping[str, str]
    step_logs: NotRequired[StepLogs | None]
    step_logs_live: NotRequired[bool]
    journal: JournalBatch


class PipelineDetail(Component[NoChildren, PipelineDetailAttrs]):
    @override
    def render(self) -> main:
        pipeline = self.attrs["pipeline"]
        state = self.attrs["state"]
        return main(
            Stack(
                StatusPanel(pipeline=pipeline, state=state),
                TopologyPanel(
                    pipeline=pipeline,
                    runs=self.attrs["runs"],
                    selected_run=self.attrs.get("selected_run"),
                    step_statuses=self.attrs["step_statuses"],
                ),
                StepLogsPanel(
                    pipeline_id=pipeline.id,
                    step_logs=self.attrs.get("step_logs"),
                    is_live=self.attrs.get("step_logs_live", False),
                ),
                JournalPanel(
                    pipeline_id=pipeline.id,
                    batch=self.attrs["journal"],
                    is_busy=state.is_busy,
                ),
            ),
            EnvDialog(),
            StepScriptDialog(),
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
