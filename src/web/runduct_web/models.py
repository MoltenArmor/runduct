# pyright: standard
"""Immutable data models for runduct-web."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import NotRequired, Self, TypedDict


class StepPayload(TypedDict):
    name: str
    entry: str
    needs: list[str]
    outputs: list[str]
    inputs: dict[str, str]
    env: list[str | dict[str, str]]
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


class UnitListEntry(TypedDict):
    unit: str
    load: str
    active: str
    sub: str
    description: NotRequired[str | None]


class JournalRecord(TypedDict):
    __CURSOR: str
    __REALTIME_TIMESTAMP: str
    MESSAGE: NotRequired[str | list[int] | None]


def _strip_or_none(value: str | None) -> str | None:
    if value is None:
        return None
    text = value.strip()
    return text if text else None


def _format_env_items(raw: list[str | dict[str, str]]) -> tuple[str, ...]:
    items: list[str] = []
    for entry in raw:
        if isinstance(entry, str):
            items.append(entry)
        else:
            items.extend(f"{k}={v}" for k, v in entry.items())
    return tuple(items)


class PipelineKind(StrEnum):
    SIMPLE = "simple"
    ARTIFACT = "artifact"
    STREAM = "stream"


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
    draft_dir: Path = Path("/run/runduct-web")


@dataclass(frozen=True, slots=True)
class StepView:
    name: str
    entry: Path
    needs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    inputs: Mapping[str, str] = field(default_factory=dict)
    env: tuple[str, ...] = ()
    timeout: float | None = None
    retries: int = 0

    @classmethod
    def from_json(cls, raw: StepPayload) -> Self:
        timeout = raw["timeout"]
        return cls(
            name=raw["name"],
            entry=Path(raw["entry"]),
            needs=tuple(raw["needs"]),
            outputs=tuple(raw["outputs"]),
            inputs=dict(raw["inputs"]),
            env=_format_env_items(raw["env"]),
            timeout=float(timeout) if timeout is not None else None,
            retries=raw["retries"],
        )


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
    description: str | None = None
    env: tuple[str, ...] = ()
    timeout: float | None = None
    retries: int = 0

    @classmethod
    def from_json(cls, raw: PipelinePayload) -> Self:
        timeout = raw["timeout"]
        cfg_path = raw["config_path"]
        return cls(
            id=raw["id"],
            kind=PipelineKind(raw["kind"]),
            name=raw["name"],
            description=_strip_or_none(raw["description"]),
            root=Path(raw["root"]),
            config_path=Path(cfg_path) if cfg_path is not None else None,
            max_workers=raw["max_workers"],
            fail_fast=raw["fail_fast"],
            env=_format_env_items(raw["env"]),
            timeout=float(timeout) if timeout is not None else None,
            retries=raw["retries"],
            steps=tuple(StepView.from_json(s) for s in raw["steps"]),
        )

    @property
    def unit(self) -> str:
        prefix = "runduct-stream" if self.kind is PipelineKind.STREAM else "runduct"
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

    @classmethod
    def unknown(cls, unit: str, reason: str) -> Self:
        return cls(unit=unit, active="unknown", sub=reason)

    @classmethod
    def from_list_entry(cls, raw: UnitListEntry) -> Self:
        return cls(
            unit=raw["unit"],
            load=_strip_or_none(raw["load"]) or "not-loaded",
            active=_strip_or_none(raw["active"]) or "inactive",
            sub=_strip_or_none(raw["sub"]) or "dead",
            description=_strip_or_none(raw.get("description")),
        )

    @classmethod
    def from_show_output(cls, unit: str, stdout: str) -> Self:
        props = {
            k: v
            for line in stdout.splitlines()
            if "=" in line
            for k, _, v in (line.partition("="),)
        }
        return cls(
            unit=unit,
            load=_strip_or_none(props.get("LoadState")) or "not-loaded",
            active=_strip_or_none(props.get("ActiveState")) or "inactive",
            sub=_strip_or_none(props.get("SubState")) or "dead",
            result=_strip_or_none(props.get("Result")),
            active_enter=_strip_or_none(props.get("ActiveEnterTimestamp")),
            exit_ts=_strip_or_none(props.get("ExecMainExitTimestamp")),
            exit_status=_strip_or_none(props.get("ExecMainStatus")),
            description=_strip_or_none(props.get("Description")),
        )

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

    @classmethod
    def from_json(cls, raw: RunPayload) -> Self:
        duration = raw["duration"]
        return cls(
            run_id=raw["run_id"],
            pipeline_id=raw["pipeline_id"],
            status=raw["status"],
            started_at=_strip_or_none(raw["started_at"]),
            finished_at=_strip_or_none(raw["finished_at"]),
            duration=float(duration) if duration is not None else None,
            run_dir=Path(raw["run_dir"]),
        )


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
    ts: str
    message: str | None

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
