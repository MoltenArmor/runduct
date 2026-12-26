# pyright: standard
"""Core immutable data models.

Every data structure crossing module boundaries is frozen to enforce clear
contracts and prevent implicit mutation.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Self

type JSON = dict[str, JSON] | list[JSON] | str | int | float | bool | None
type EnvItem = str | tuple[str, str]


class PipelineKind(StrEnum):
    SIMPLE = "simple"
    ARTIFACT = "artifact"
    STREAM = "stream"


class StepStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    CACHED = "cached"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    SKIPPED = "skipped"


class RunStatus(StrEnum):
    RUN = "run"
    OK = "ok"
    FAIL = "fail"


class Event(StrEnum):
    RUN_STARTED = "run_started"
    STEP_STARTED = "step_started"
    STEP_NOTIFY = "step_notify"
    STEP_RETRY = "step_retry"
    STEP_CACHED = "step_cached"
    STEP_FINISHED = "step_finished"
    STEP_SKIPPED = "step_skipped"
    RUN_FINISHED = "run_finished"


@dataclass(frozen=True, slots=True)
class PortRef:
    step: str
    output: str

    @classmethod
    def from_str(cls, raw: str) -> Self:
        """Parse a port reference in `<step>.<output>` format.

        >>> PortRef.from_str("01_prepare.dataset")
        PortRef(step='01_prepare', output='dataset')
        """
        step, sep, output = raw.partition(".")
        if not sep or not step or not output:
            raise ValueError(
                f"Port reference must use '<step>.<output>' format, got: {raw!r}"
            )
        return cls(step=step, output=output)

    def __str__(self) -> str:
        return f"{self.step}.{self.output}"


@dataclass(frozen=True, slots=True)
class StepSpec:
    name: str
    root: Path
    entry: Path
    needs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    inputs: Mapping[str, PortRef] = field(default_factory=dict)
    timeout: float | None = None
    retries: int = 0

    def to_json(self) -> dict[str, JSON]:
        return {
            "name": self.name,
            "root": str(self.root),
            "entry": str(self.entry),
            "needs": [*self.needs],
            "outputs": [*self.outputs],
            "inputs": {k: str(v) for k, v in self.inputs.items()},
            "timeout": self.timeout,
            "retries": self.retries,
        }


@dataclass(frozen=True, slots=True)
class PipelineSpec:
    kind: PipelineKind
    name: str
    root: Path
    steps: tuple[StepSpec, ...]
    description: str | None = None
    env: tuple[EnvItem, ...] = ()
    max_workers: int = 4
    concurrency: int | None = None
    history: int | None = None
    fail_fast: bool = True
    timeout: float | None = None
    retries: int = 0
    config_path: Path | None = None

    @property
    def id(self) -> str:
        return f"{self.kind}@{self.name}"

    @property
    def step_map(self) -> Mapping[str, StepSpec]:
        return {s.name: s for s in self.steps}

    def to_json(self) -> dict[str, JSON]:
        return {
            "id": self.id,
            "kind": str(self.kind),
            "name": self.name,
            "description": self.description,
            "root": str(self.root),
            "config_path": (
                str(self.config_path) if self.config_path is not None else None
            ),
            "max_workers": self.max_workers,
            "concurrency": self.concurrency,
            "history": self.history,
            "fail_fast": self.fail_fast,
            "timeout": self.timeout,
            "retries": self.retries,
            "env": [
                item if isinstance(item, str) else {item[0]: item[1]}
                for item in self.env
            ],
            "steps": [s.to_json() for s in self.steps],
        }


@dataclass(frozen=True, slots=True)
class StepResult:
    name: str
    status: StepStatus
    exit_code: int | None
    attempts: int
    duration: float
    stdout_file: Path
    stderr_file: Path

    def to_json(self) -> dict[str, JSON]:
        return {
            "name": self.name,
            "status": str(self.status),
            "exit_code": self.exit_code,
            "attempts": self.attempts,
            "duration": round(self.duration, 4),
            "stdout_file": str(self.stdout_file),
            "stderr_file": str(self.stderr_file),
        }


@dataclass(frozen=True, slots=True)
class RunResult:
    run_id: str
    pipeline_id: str
    status: RunStatus
    run_dir: Path
    duration: float
    steps: tuple[StepResult, ...]

    def to_json(self) -> dict[str, JSON]:
        return {
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "status": str(self.status),
            "run_dir": str(self.run_dir),
            "duration": round(self.duration, 4),
            "steps": [s.to_json() for s in self.steps],
        }


@dataclass(frozen=True, slots=True)
class RunSummary:
    run_id: str
    pipeline_id: str
    status: RunStatus
    started_at: str | None
    finished_at: str | None
    duration: float | None
    run_dir: Path
    resume_from: str | None = None

    def to_json(self) -> dict[str, JSON]:
        return {
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "status": str(self.status),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": self.duration,
            "run_dir": str(self.run_dir),
            "resume_from": self.resume_from,
        }


@dataclass(frozen=True, slots=True)
class StepState:
    status: StepStatus
    duration: float | None = None
    exit_code: int | None = None
    cached_from: str | None = None
    notification: str | None = None

    def to_json(self) -> dict[str, JSON]:
        return {
            "status": str(self.status),
            "duration": self.duration,
            "exit_code": self.exit_code,
            "cached_from": self.cached_from,
            "notification": self.notification,
        }


@dataclass(frozen=True, slots=True)
class RunDetail:
    summary: RunSummary
    steps: Mapping[str, StepState] = field(default_factory=dict)
    env: Mapping[str, str] = field(default_factory=dict)

    def to_json(self) -> dict[str, JSON]:
        return {
            **self.summary.to_json(),
            "env": dict(self.env),
            "steps": {name: s.to_json() for name, s in self.steps.items()},
        }
