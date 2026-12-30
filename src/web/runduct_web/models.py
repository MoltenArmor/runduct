# pyright: standard
"""Immutable data models for runduct-web."""

import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import ClassVar, NotRequired, Self, TypedDict

type EnvItem = str | tuple[str, str]


class StepPayload(TypedDict):
    name: str
    entry: str
    needs: list[str]
    outputs: list[str]
    inputs: dict[str, str]
    timeout: float | None
    retries: int


class PipelinePayload(TypedDict):
    id: str
    kind: str
    name: str
    description: str | None
    root: str
    config_path: str | None
    max_workers: int
    concurrency: NotRequired[int | None]
    history: NotRequired[int | None]
    fail_fast: bool
    timeout: float | None
    retries: int
    env: list[str | dict[str, str]]
    steps: list[StepPayload]


class RunPayload(TypedDict):
    run_id: str
    pipeline_id: str
    status: str
    started_at: str | None
    finished_at: str | None
    duration: float | None
    run_dir: str
    resume_from: NotRequired[str | None]


class StepStatePayload(TypedDict):
    status: str
    duration: NotRequired[float | None]
    exit_code: NotRequired[int | None]
    cached_from: NotRequired[str | None]
    notification: NotRequired[str | None]


class RunDetailPayload(RunPayload):
    env: dict[str, str]
    steps: dict[str, StepStatePayload]


class UnitListEntry(TypedDict):
    unit: str
    active: str
    sub: str


class JournalRecord(TypedDict):
    __CURSOR: str
    __REALTIME_TIMESTAMP: str
    MESSAGE: NotRequired[str | list[int] | None]


def strip_or_none(value: str | None) -> str | None:
    return (value.strip() or None) if value is not None else None


def _parse_env_items(raw: Sequence[str | Mapping[str, str]]) -> tuple[EnvItem, ...]:
    items: list[EnvItem] = []
    for entry in raw:
        if isinstance(entry, str):
            items.append(entry)
        else:
            items.extend(entry.items())
    return tuple(items)


def _escape_unit_name(name: str) -> str:
    """Keep systemd-safe ASCII (including '-' for prefix drop-ins) and hex-escape the rest."""
    return "".join(
        ch
        if ch.isascii() and (ch.isalnum() or ch in ":_.-")
        else "".join(f"\\x{b:02x}" for b in ch.encode("utf-8"))
        for ch in name
    )


class PipelineKind(StrEnum):
    SIMPLE = "simple"
    ARTIFACT = "artifact"
    STREAM = "stream"


class RunStatus(StrEnum):
    RUN = "run"
    OK = "ok"
    FAIL = "fail"


class StepStatus(StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    CACHED = "cached"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    SKIPPED = "skipped"


class ActiveState(StrEnum):
    ACTIVE = "active"
    ACTIVATING = "activating"
    DEACTIVATING = "deactivating"
    RELOADING = "reloading"
    INACTIVE = "inactive"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class WebConfig:
    pipelines_dir: Path
    runduct_bin: str = "runduct"
    state_base: Path = Path("/var/lib/runduct")
    auth: tuple[str, str] | None = field(default=None, repr=False)
    max_sse_connections: int = 5


@dataclass(frozen=True, slots=True)
class StepView:
    name: str
    entry: Path
    needs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    inputs: Mapping[str, str] = field(default_factory=dict)
    timeout: float | None = None
    retries: int = 0

    @classmethod
    def from_json(cls, raw: StepPayload) -> Self:
        return cls(
            name=raw["name"],
            entry=Path(raw["entry"]),
            needs=tuple(raw["needs"]),
            outputs=tuple(raw["outputs"]),
            inputs=dict(raw["inputs"]),
            timeout=float(t) if (t := raw["timeout"]) is not None else None,
            retries=raw["retries"],
        )

    def to_json(self) -> dict[str, object]:
        return {
            "name": self.name,
            "needs": [*self.needs],
            "outputs": [*self.outputs],
            "inputs": dict(self.inputs),
            "timeout": self.timeout,
            "retries": self.retries,
        }


@dataclass(frozen=True, slots=True)
class PipelineView:
    id: str
    kind: PipelineKind
    name: str
    root: Path
    config_path: Path | None
    max_workers: int
    fail_fast: bool
    steps: tuple[StepView, ...]
    concurrency: int | None = None
    history: int | None = None
    description: str | None = None
    env: tuple[EnvItem, ...] = ()
    timeout: float | None = None
    retries: int = 0

    @classmethod
    def from_json(cls, raw: PipelinePayload) -> Self:
        return cls(
            id=raw["id"],
            kind=PipelineKind(raw["kind"]),
            name=raw["name"],
            description=strip_or_none(raw["description"]),
            root=Path(raw["root"]),
            config_path=Path(p) if (p := raw["config_path"]) is not None else None,
            max_workers=raw["max_workers"],
            concurrency=raw.get("concurrency"),
            history=raw.get("history"),
            fail_fast=raw["fail_fast"],
            env=_parse_env_items(raw["env"]),
            timeout=float(t) if (t := raw["timeout"]) is not None else None,
            retries=raw["retries"],
            steps=tuple(StepView.from_json(s) for s in raw["steps"]),
        )

    @property
    def default_env_pairs(self) -> tuple[tuple[str, str | None], ...]:
        defaults: dict[str, str | None] = {}
        for item in self.env:
            match item:
                case str(key):
                    defaults.setdefault(key, None)
                case (key, val):
                    defaults[key] = val
        return tuple(defaults.items())

    @property
    def static_unit(self) -> str:
        return f"{'runduct-stream' if self.kind is PipelineKind.STREAM else 'runduct'}@{self.id}.service"

    @property
    def transient_prefix(self) -> str:
        return f"runduct-run-{self.kind}-{_escape_unit_name(self.name)}-"

    @property
    def transient_glob(self) -> str:
        return f"{self.transient_prefix}????????.service"

    @property
    def journal_units(self) -> tuple[str, ...]:
        return (self.static_unit, self.transient_glob)

    def generate_transient_unit(self) -> str:
        return f"{self.transient_prefix}{secrets.token_hex(4)}.service"

    def matches_unit(self, unit: str) -> bool:
        if unit == self.static_unit:
            return True
        if not (unit.startswith(self.transient_prefix) and unit.endswith(".service")):
            return False
        nonce = unit.removeprefix(self.transient_prefix).removesuffix(".service")
        return len(nonce) == 8 and all(c in "0123456789abcdef" for c in nonce)

    @property
    def step_map(self) -> Mapping[str, StepView]:
        return {s.name: s for s in self.steps}

    def to_json(self) -> dict[str, object]:
        return {
            "id": self.id,
            "kind": str(self.kind),
            "name": self.name,
            "description": self.description,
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
class UnitState:
    BUSY_STATES: ClassVar[tuple[ActiveState, ...]] = (
        ActiveState.ACTIVATING,
        ActiveState.ACTIVE,
        ActiveState.DEACTIVATING,
        ActiveState.RELOADING,
    )

    unit: str
    active: str = ActiveState.INACTIVE
    sub: str = "dead"

    @classmethod
    def from_list_entry(cls, raw: UnitListEntry) -> Self:
        return cls(
            unit=raw["unit"],
            active=strip_or_none(raw["active"]) or ActiveState.INACTIVE,
            sub=strip_or_none(raw["sub"]) or "dead",
        )

    @property
    def is_busy(self) -> bool:
        return self.active in self.BUSY_STATES

    def to_json(self) -> dict[str, object]:
        return {
            "unit": self.unit,
            "active": self.active,
            "sub": self.sub,
            "is_busy": self.is_busy,
        }


@dataclass(frozen=True, slots=True)
class UnitSnapshot:
    pipeline_to_units: Mapping[str, tuple[UnitState, ...]] = field(default_factory=dict)
    error: str | None = None

    def for_pipeline(self, pipeline_id: str) -> tuple[UnitState, ...]:
        return (
            units
            if (units := self.pipeline_to_units.get(pipeline_id)) is not None
            else ()
        )


@dataclass(frozen=True, slots=True)
class RunView:
    run_id: str
    pipeline_id: str
    status: str
    started_at: str | None
    finished_at: str | None
    duration: float | None
    run_dir: Path
    resume_from: str | None = None

    @classmethod
    def from_json(cls, raw: RunPayload) -> Self:
        return cls(
            run_id=raw["run_id"],
            pipeline_id=raw["pipeline_id"],
            status=raw["status"],
            started_at=strip_or_none(raw["started_at"]),
            finished_at=strip_or_none(raw["finished_at"]),
            duration=float(d) if (d := raw["duration"]) is not None else None,
            run_dir=Path(raw["run_dir"]),
            resume_from=strip_or_none(raw.get("resume_from")),
        )

    def resolve_duration(self, *, now: datetime | None = None) -> float | None:
        if self.duration is not None:
            return self.duration
        if self.status != RunStatus.RUN or self.started_at is None:
            return None
        try:
            started = datetime.fromisoformat(self.started_at)
        except ValueError:
            return None
        if started.tzinfo is None:
            started = started.replace(tzinfo=UTC)
        return max(
            ((now if now is not None else datetime.now(UTC)) - started).total_seconds(),
            0.0,
        )

    def to_json(self) -> dict[str, object]:
        return {
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": self.duration,
            "resume_from": self.resume_from,
        }


@dataclass(frozen=True, slots=True)
class StepStateView:
    status: str | None = None
    duration: float | None = None
    exit_code: int | None = None
    cached_from: str | None = None
    notification: str | None = None

    @classmethod
    def from_json(cls, raw: StepStatePayload) -> Self:
        return cls(
            status=raw["status"],
            duration=float(d) if (d := raw.get("duration")) is not None else None,
            exit_code=raw.get("exit_code"),
            cached_from=strip_or_none(raw.get("cached_from")),
            notification=strip_or_none(raw.get("notification")),
        )

    def to_json(self) -> dict[str, object]:
        return {
            "status": self.status,
            "duration": self.duration,
            "exit_code": self.exit_code,
            "cached_from": self.cached_from,
            "notification": self.notification,
        }


@dataclass(frozen=True, slots=True)
class RunDetailView:
    run: RunView
    steps: Mapping[str, StepStateView] = field(default_factory=dict)
    env: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_json(cls, raw: RunDetailPayload) -> Self:
        return cls(
            run=RunView.from_json(raw),
            steps={
                name: StepStateView.from_json(step)
                for name, step in raw["steps"].items()
            },
            env={
                k: v
                for k, v in raw["env"].items()
                if isinstance(k, str) and isinstance(v, str)
            },
        )

    @property
    def step_to_status(self) -> Mapping[str, str]:
        return {k: s.status for k, s in self.steps.items() if s.status is not None}

    @property
    def step_to_notification(self) -> Mapping[str, str]:
        return {
            k: s.notification
            for k, s in self.steps.items()
            if s.notification is not None
        }


@dataclass(frozen=True, slots=True)
class StepLogs:
    step: str
    run_id: str
    status: str | None
    stdout: str | None
    stderr: str | None
    cached_from: str | None = None
    notification: str | None = None
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    error: str | None = None

    def to_json(self) -> dict[str, object]:
        return {
            "step": self.step,
            "run_id": self.run_id,
            "status": self.status,
            "cached_from": self.cached_from,
            "notification": self.notification,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "stdout_truncated": self.stdout_truncated,
            "stderr_truncated": self.stderr_truncated,
            "error": self.error,
        }


@dataclass(frozen=True, slots=True)
class JournalEntry:
    ts: str
    message: str | None
    cursor: str | None = None

    @staticmethod
    def _format_ts(raw_us: str) -> str:
        return datetime.fromtimestamp(int(raw_us) / 1_000_000, tz=UTC).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

    @staticmethod
    def _decode_message(raw_msg: str | list[int] | None) -> str | None:
        if raw_msg is None or isinstance(raw_msg, str):
            return raw_msg
        return bytes(raw_msg).decode("utf-8", errors="replace")

    @classmethod
    def from_record(cls, raw: JournalRecord) -> Self:
        return cls(
            ts=cls._format_ts(raw["__REALTIME_TIMESTAMP"]),
            message=cls._decode_message(raw.get("MESSAGE")),
            cursor=raw["__CURSOR"],
        )

    def format(self) -> str:
        return f"{self.ts}  {self.message}" if self.message is not None else self.ts


@dataclass(frozen=True, slots=True)
class JournalBatch:
    entries: tuple[JournalEntry, ...]
    cursor: str | None
    error: str | None = None

    def format(self) -> str:
        return "\n".join(entry.format() for entry in self.entries)
