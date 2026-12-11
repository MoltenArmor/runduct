# pyright: standard
"""Immutable data models for runduct-web."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path


class UnitAction(StrEnum):
    START = "start"
    STOP = "stop"
    RESTART = "restart"


@dataclass(frozen=True, slots=True)
class WebConfig:
    pipelines_dir: Path
    runduct_bin: str = "runduct"
    state_base: Path = Path("/var/lib/runduct")
    env_dir: Path = Path("/run/runduct/envs")


@dataclass(frozen=True, slots=True)
class StepView:
    name: str
    entry: Path | None = None
    needs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    inputs: Mapping[str, str] = field(default_factory=dict)
    timeout: float | None = None
    retries: int = 0


@dataclass(frozen=True, slots=True)
class PipelineView:
    id: str
    kind: str
    name: str
    root: Path
    config_path: Path | None
    max_workers: int
    fail_fast: bool
    steps: tuple[StepView, ...]
    description: str | None = None

    @property
    def unit(self) -> str:
        prefix = "runduct-stream" if self.kind == "stream" else "runduct"
        return f"{prefix}@{self.id}.service"

    @property
    def step_map(self) -> Mapping[str, StepView]:
        return {s.name: s for s in self.steps}


@dataclass(frozen=True, slots=True)
class UnitState:
    unit: str
    load: str = "not-loaded"
    active: str = "inactive"
    sub: str = "dead"
    result: str | None = None
    active_enter: str | None = None
    exit_ts: str | None = None
    exit_status: str | None = None
    description: str | None = None

    @property
    def is_busy(self) -> bool:
        return self.active in ("activating", "active", "deactivating", "reloading")


@dataclass(frozen=True, slots=True)
class RunView:
    run_id: str
    pipeline_id: str
    status: str
    started_at: str | None
    finished_at: str | None
    duration: float | None
    run_dir: Path


@dataclass(frozen=True, slots=True)
class StepLogs:
    step: str
    run_id: str
    status: str | None
    stdout: str | None
    stderr: str | None
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    error: str | None = None


@dataclass(frozen=True, slots=True)
class StepScript:
    step: str
    path: Path
    content: str | None
    truncated: bool = False
    error: str | None = None


@dataclass(frozen=True, slots=True)
class JournalEntry:
    ts: str | None
    priority: str | None
    message: str | None
    cursor: str | None


@dataclass(frozen=True, slots=True)
class JournalBatch:
    entries: tuple[JournalEntry, ...]
    cursor: str | None
    error: str | None = None
