# pyright: standard
"""State directory resolution and run layout persistence.

State root precedence:
1. RUNDUCT_STATE environment variable (explicit override)
2. root user (euid == 0): /var/lib/runduct
3. non-root user: $XDG_STATE_HOME/runduct, defaulting to ~/.local/state/runduct
"""

import json
import os
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from runduct.models import JSON, Event, PipelineSpec, RunStatus, RunSummary, StepStatus


@dataclass(frozen=True, slots=True)
class RunLayout:
    run_id: str
    run_dir: Path
    spec_path: Path
    events_path: Path
    logs_dir: Path

    @property
    def artifacts_dir(self) -> Path:
        return self.run_dir / "artifacts"

    @property
    def pipes_dir(self) -> Path:
        return self.run_dir / "pipes"

    def stdout_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stdout"

    def stderr_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stderr"

    def artifact_dir(self, step: str, output: str) -> Path:
        return self.artifacts_dir / step / output

    def pipe_file(self, step: str, output: str) -> Path:
        return self.pipes_dir / f"{step}.{output}"


def resolve_state_root() -> Path:
    if (raw := os.getenv("RUNDUCT_STATE")) is not None:
        if not (v := raw.strip()):
            raise ValueError("Environment variable RUNDUCT_STATE is set but empty")
        return Path(v).expanduser().resolve()

    if os.geteuid() == 0:
        return Path("/var/lib/runduct")

    if (xdg := os.getenv("XDG_STATE_HOME")) is not None and (v := xdg.strip()):
        return Path(v).expanduser().resolve() / "runduct"

    return Path.home() / ".local" / "state" / "runduct"


def setup_run(spec: PipelineSpec, state_root: Path | None = None) -> RunLayout:
    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(3)}"
    run_dir = (state_root or resolve_state_root()) / "runs" / spec.id / run_id
    (logs_dir := run_dir / "logs").mkdir(parents=True, exist_ok=False)

    layout = RunLayout(
        run_id=run_id,
        run_dir=run_dir,
        spec_path=run_dir / "spec.json",
        events_path=run_dir / "events.jsonl",
        logs_dir=logs_dir,
    )
    layout.spec_path.write_text(
        json.dumps(spec.to_json(), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return layout


def resolve_run(
    pipeline_id: str,
    run_id: str,
    state_root: Path | None = None,
) -> Path:
    runs_dir = (state_root or resolve_state_root()) / "runs" / pipeline_id
    if run_id == "latest":
        candidates = (
            sorted((p for p in runs_dir.iterdir() if p.is_dir()), key=lambda p: p.name)
            if runs_dir.is_dir()
            else []
        )
        if not candidates:
            raise FileNotFoundError(f"No previous runs found to resume for {pipeline_id}")
        return candidates[-1]

    if not (target := runs_dir / run_id).is_dir():
        raise FileNotFoundError(f"Previous run directory not found: {target}")
    return target


def load_statuses(run_dir: Path) -> frozendict[str, StepStatus]:
    if not (events_path := run_dir / "events.jsonl").is_file():
        return frozendict()

    step_to_status: dict[str, StepStatus] = {}
    for line in events_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        ev = cast(dict[str, JSON], cast(object, json.loads(line)))
        if not isinstance(step := ev.get("step"), str):
            continue
        match ev.get("event"):
            case Event.STEP_FINISHED:
                if isinstance(st := ev.get("status"), str):
                    step_to_status[step] = StepStatus(st)
            case Event.STEP_CACHED:
                step_to_status[step] = StepStatus.CACHED
            case Event.STEP_SKIPPED:
                step_to_status[step] = StepStatus.SKIPPED
            case _:
                pass
    return frozendict(step_to_status)  # pyright: ignore[reportCallIssue]


def _load_summary(pipeline_id: str, run_dir: Path) -> RunSummary:
    status = RunStatus.RUNNING
    started_at: str | None = None
    finished_at: str | None = None
    duration: float | None = None

    if (events_path := run_dir / "events.jsonl").is_file():
        for line in events_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ev = cast(dict[str, JSON], cast(object, json.loads(line)))
            match ev.get("event"):
                case Event.RUN_STARTED:
                    if isinstance(ts := ev.get("ts"), str):
                        started_at = ts
                case Event.RUN_FINISHED:
                    if isinstance(ts := ev.get("ts"), str):
                        finished_at = ts
                    if isinstance(st := ev.get("status"), str):
                        status = RunStatus(st)
                    if isinstance(dur := ev.get("duration"), (int, float)):
                        duration = float(dur)
                case _:
                    pass

    return RunSummary(
        run_id=run_dir.name,
        pipeline_id=pipeline_id,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
        duration=duration,
        run_dir=run_dir,
    )


def load_runs(
    pipeline_id: str,
    state_root: Path | None = None,
) -> tuple[RunSummary, ...]:
    if not (runs_dir := (state_root or resolve_state_root()) / "runs" / pipeline_id).is_dir():
        return ()

    return tuple(
        _load_summary(pipeline_id, d)
        for d in sorted(
            (p for p in runs_dir.iterdir() if p.is_dir()),
            key=lambda p: p.name,
            reverse=True,
        )
    )
