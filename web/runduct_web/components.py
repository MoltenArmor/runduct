# pyright: standard
"""Pure Ludic catalog components (zero custom CSS, zero custom JS)."""

from collections.abc import Mapping
from urllib.parse import quote, urlencode

from ludic.catalog.buttons import (
    Button,
    ButtonDanger,
    ButtonInfo,
    ButtonPrimary,
    ButtonSecondary,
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
from ludic.catalog.typography import Code, Paragraph
from ludic.html import div, main, pre
from ludic.types import AnyChildren

from runduct_web.layout import layer_steps
from runduct_web.models import (
    JournalBatch,
    PipelineView,
    RunView,
    StepLogs,
    StepView,
    UnitState,
)


def _url_id(pipeline_id: str) -> str:
    return quote(pipeline_id, safe="@-._~")


def _status_banner(state: UnitState) -> Message:
    summary = f"{state.active} ({state.sub})"
    if state.result and state.result != "success":
        summary = f"{summary} — result={state.result}"
    if state.active == "active":
        return MessageSuccess(Title(summary), state.unit)
    if state.active in ("activating", "reloading"):
        return MessageInfo(Title(summary), state.unit)
    if state.active == "deactivating":
        return MessageWarning(Title(summary), state.unit)
    if state.active == "failed":
        return MessageDanger(Title(summary), state.unit)
    return Message(Title(summary), state.unit)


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


def _format_journal_lines(batch: JournalBatch) -> str:
    return "\n".join(
        f"{e.ts}  {e.message}" if e.ts else e.message for e in batch.entries
    )


def render_unit_list(
    pipelines: tuple[PipelineView, ...],
    unit_to_state: Mapping[str, UnitState],
    active_id: str | None = None,
) -> Box:
    qs = f"?{urlencode({'active': active_id})}" if active_id else ""
    items = tuple(
        NavItem(
            f"{p.id} [{unit_to_state.get(p.unit, UnitState(p.unit)).active}]",
            to=f"/pipelines/{_url_id(p.id)}",
            active=(p.id == active_id),
        )
        for p in pipelines
    )
    body: AnyChildren = (
        Navigation(*items)
        if items
        else Paragraph("No pipelines found.")
    )
    return Box(
        Stack(
            H3("Pipelines"),
            body,
            classes=["small"],
        ),
        id="unit-list",
        hx_get=f"/partials/units{qs}",
        hx_trigger="every 5s",
        hx_swap="outerHTML",
    )


def render_status_panel(
    pipeline: PipelineView,
    state: UnitState,
    *,
    action_error: str | None = None,
) -> Stack:
    pid = _url_id(pipeline.id)
    meta_items: list[tuple[str, str]] = [
        ("Kind", pipeline.kind),
        ("Unit", pipeline.unit),
        ("Load", state.load),
        ("Root", str(pipeline.root)),
    ]
    if state.active_enter:
        meta_items.append(("Started", state.active_enter))
    if state.exit_ts:
        meta_items.append(("Exited", state.exit_ts))

    controls = Cluster(
        ButtonPrimary(
            "Start",
            hx_post=f"/pipelines/{pid}/start",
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

    children: list[AnyChildren] = [
        H2(pipeline.id),
        _status_banner(state),
        controls,
    ]
    if action_error:
        children.append(MessageDanger(Title("Action failed"), action_error))
    children.append(
        Box(
            Pairs(*(x for k, v in meta_items for x in (Key(k), Value(v)))),
            classes=["small"],
        )
    )

    if state.is_busy:
        return Stack(
            *children,
            id="pipeline-status",
            classes=["small"],
            hx_get=f"/pipelines/{pid}/status",
            hx_trigger="every 2s",
            hx_swap="outerHTML",
        )
    return Stack(*children, id="pipeline-status", classes=["small"])


def _render_step_card(
    pipeline_id: str,
    step: StepView,
    status: str | None,
    run_id: str | None,
) -> Box:
    pid = _url_id(pipeline_id)
    sname = _url_id(step.name)
    qs = f"?{urlencode({'run_id': run_id})}" if run_id else ""
    label = f"{step.name} ({status})" if status else step.name
    btn_cls = _step_button_cls(status)

    details: list[AnyChildren] = [
        btn_cls(
            label,
            classes=["small"],
            hx_get=f"/pipelines/{pid}/steps/{sname}/logs{qs}",
            hx_target="#step-logs",
            hx_swap="outerHTML",
        )
    ]
    if step.needs:
        details.append(Paragraph("needs: ", Code(", ".join(step.needs))))
    if step.inputs:
        details.append(
            Paragraph(
                "in: ",
                Code(", ".join(f"{k}<-{v}" for k, v in step.inputs.items())),
            )
        )
    if step.outputs:
        details.append(Paragraph("out: ", Code(", ".join(step.outputs))))
    if step.timeout is not None:
        details.append(Paragraph(f"timeout: {step.timeout}s"))
    if step.retries:
        details.append(Paragraph(f"retries: {step.retries}"))

    return Box(Stack(*details, classes=["tiny"]), classes=["small"])


def render_topology(
    pipeline: PipelineView,
    runs: tuple[RunView, ...],
    selected_run: RunView | None,
    step_statuses: Mapping[str, str],
) -> Stack:
    pid = _url_id(pipeline.id)
    selected_run_id = selected_run.run_id if selected_run else None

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
        children.append(Cluster(*run_buttons, classes=["small"]))
    else:
        children.append(Paragraph("No recorded runs yet."))

    layers = layer_steps(pipeline.steps)
    for idx, layer in enumerate(layers, start=1):
        children.append(H4(f"Stage {idx}"))
        children.append(
            Grid(
                *(
                    _render_step_card(
                        pipeline.id,
                        step,
                        step_statuses.get(step.name),
                        selected_run_id,
                    )
                    for step in layer
                )
            )
        )

    return Stack(*children, classes=["small"])


def render_step_logs(
    pipeline_id: str,
    step_logs: StepLogs | None,
    *,
    message: str | None = None,
) -> Box:
    if step_logs is None:
        return Box(
            MessageInfo(
                message or "Click any step above to inspect its stdout and stderr."
            ),
            id="step-logs",
        )

    pid = _url_id(pipeline_id)
    sname = _url_id(step_logs.step)
    qs = urlencode({"run_id": step_logs.run_id})
    meta = f"run={step_logs.run_id}" + (
        f"  status={step_logs.status}" if step_logs.status else ""
    )

    children: list[AnyChildren] = [
        H3(f"Step: {step_logs.step}"),
        Cluster(
            Code(meta),
            Button(
                "Refresh",
                classes=["small"],
                hx_get=f"/pipelines/{pid}/steps/{sname}/logs?{qs}",
                hx_target="#step-logs",
                hx_swap="outerHTML",
            ),
            classes=["small", "align-center"],
        ),
    ]
    if step_logs.error:
        children.append(MessageWarning(Title("Read error"), step_logs.error))
    if step_logs.stdout_truncated or step_logs.stderr_truncated:
        children.append(
            MessageInfo("Showing trailing output only (log exceeded preview limit).")
        )
    children.extend(
        (
            H4("stdout"),
            Box(pre(step_logs.stdout or "(empty)"), classes=["small"]),
            H4("stderr"),
            Box(pre(step_logs.stderr or "(empty)"), classes=["small"]),
        )
    )
    return Box(Stack(*children, classes=["small"]), id="step-logs")


def _render_journal_poller(
    pipeline_id: str,
    cursor: str | None,
    is_busy: bool,
) -> div:
    if not is_busy:
        return div(id="journal-poller")
    pid = _url_id(pipeline_id)
    params = {"poll": "1", "cursor": cursor} if cursor else {"poll": "1"}
    return div(
        id="journal-poller",
        hx_get=f"/pipelines/{pid}/logs?{urlencode(params)}",
        hx_trigger="every 3s",
        hx_swap="outerHTML",
    )


def render_journal_panel(
    pipeline_id: str,
    batch: JournalBatch,
    is_busy: bool,
) -> Stack:
    pid = _url_id(pipeline_id)
    children: list[AnyChildren] = [
        H3("Systemd Journal"),
        Cluster(
            Button(
                "Refresh",
                classes=["small"],
                hx_get=f"/pipelines/{pid}/logs",
                hx_target="#journal-panel",
                hx_swap="outerHTML",
            ),
            classes=["small"],
        ),
    ]
    if batch.error:
        children.append(MessageWarning(Title("journalctl unavailable"), batch.error))
    text = _format_journal_lines(batch)
    children.append(
        Box(
            pre(text or "(no journal entries)", id="journal-lines"),
            classes=["small"],
        )
    )
    children.append(_render_journal_poller(pipeline_id, batch.cursor, is_busy))
    return Stack(*children, id="journal-panel", classes=["small"])


def render_journal_poll(
    pipeline_id: str,
    batch: JournalBatch,
    is_busy: bool,
    *,
    had_cursor: bool,
) -> div:
    poller = _render_journal_poller(pipeline_id, batch.cursor, is_busy)
    if not batch.entries:
        return poller
    if had_cursor:
        return div(
            poller,
            pre("\n" + _format_journal_lines(batch), id="journal-lines", hx_swap_oob="beforeend"),
        )
    return div(
        poller,
        pre(_format_journal_lines(batch), id="journal-lines", hx_swap_oob="innerHTML"),
    )


def render_pipeline_detail(
    pipeline: PipelineView,
    state: UnitState,
    runs: tuple[RunView, ...],
    selected_run: RunView | None,
    step_statuses: Mapping[str, str],
    step_logs: StepLogs | None,
    journal: JournalBatch,
) -> main:
    return main(
        Stack(
            render_status_panel(pipeline, state),
            render_topology(pipeline, runs, selected_run, step_statuses),
            render_step_logs(pipeline.id, step_logs),
            render_journal_panel(pipeline.id, journal, state.is_busy),
        ),
        id="main",
    )


def render_empty_main(pipelines_dir: str, error: str | None = None) -> main:
    content: AnyChildren = (
        MessageDanger(Title("Failed to scan pipelines"), error)
        if error
        else MessageInfo(
            Title("Select a pipeline"),
            f"Serving pipelines from {pipelines_dir}.",
        )
    )
    return main(Stack(content), id="main")


def render_page(
    title_text: str,
    sidebar_content: AnyChildren,
    main_content: AnyChildren,
) -> HtmlPage:
    return HtmlPage(
        Head(title=title_text),
        Body(
            Box(
                Stack(
                    H1("runduct"),
                    WithSidebar(
                        Sidebar(sidebar_content),
                        main_content,
                    ),
                ),
                classes=["transparent"],
            ),
            htmx_enabled=True,
        ),
    )
