# pyright: standard
"""Subprocess and read-only file adapters (system-level systemd & runduct CLI)."""

import json
import os
import secrets
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self, TypedDict, cast

from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    JournalRecord,
    PipelinePayload,
    PipelineView,
    RunPayload,
    RunView,
    StepLogs,
    StepScript,
    UnitAction,
    UnitListEntry,
    UnitState,
    WebConfig,
)


class _EventRecord(TypedDict):
    event: str
    step: str
    status: str


def _run_cmd(
    cmd: tuple[str, ...],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 10.0,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        env=dict(env) if env is not None else None,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def fetch_pipelines(cfg: WebConfig) -> tuple[PipelineView, ...]:
    """Scan pipelines_dir via `runduct list --json`."""
    proc = _run_cmd((cfg.runduct_bin, "list", str(cfg.pipelines_dir), "--json"))
    if proc.returncode != 0:
        msg = proc.stderr.strip() or f"runduct list exited with {proc.returncode}"
        raise RuntimeError(msg)
    raw = cast(list[PipelinePayload], cast(object, json.loads(proc.stdout)))
    return tuple(PipelineView.from_json(item) for item in raw)


class Systemd:
    """System-level systemd & journald CLI adapter."""

    _SHOW_PROPS = (
        "LoadState,ActiveState,SubState,Result,"
        "ActiveEnterTimestamp,ExecMainExitTimestamp,ExecMainStatus,Description"
    )
    _UNIT_PATTERNS = ("runduct@*.service", "runduct-stream@*.service")

    @classmethod
    def fetch_states(cls, units: tuple[str, ...]) -> Mapping[str, UnitState]:
        """Batch-query system-level systemd unit states and left-join against known units."""
        if not units:
            return {}
        try:
            proc = _run_cmd(
                (
                    "systemctl",
                    "--system",
                    "list-units",
                    "--all",
                    "--no-pager",
                    "--output=json",
                    "--",
                    *cls._UNIT_PATTERNS,
                )
            )
        except OSError as exc:
            return {u: UnitState.unknown(u, str(exc)) for u in units}

        if proc.returncode != 0:
            err = proc.stderr.strip() or f"exit {proc.returncode}"
            return {u: UnitState.unknown(u, err) for u in units}

        unit_to_state: dict[str, UnitState] = {}
        if proc.stdout.strip():
            raw = cast(list[UnitListEntry], cast(object, json.loads(proc.stdout)))
            unit_to_state = {
                entry["unit"]: UnitState.from_list_entry(entry) for entry in raw
            }

        return {u: unit_to_state.get(u, UnitState(unit=u)) for u in units}

    @classmethod
    def fetch_state(cls, unit: str) -> UnitState:
        """Query detailed properties for a single system-level systemd unit."""
        try:
            proc = _run_cmd(
                (
                    "systemctl",
                    "--system",
                    "show",
                    "--no-pager",
                    "-p",
                    cls._SHOW_PROPS,
                    "--",
                    unit,
                )
            )
        except OSError as exc:
            return UnitState.unknown(unit, str(exc))

        if proc.returncode != 0:
            err = proc.stderr.strip() or f"exit {proc.returncode}"
            return UnitState.unknown(unit, err)

        return UnitState.from_show_output(unit, proc.stdout)

    @staticmethod
    def run_action(unit: str, action: UnitAction) -> None:
        """Trigger start/stop/restart on a system-level systemd unit without blocking."""
        try:
            proc = _run_cmd(
                ("systemctl", "--system", str(action), "--no-block", "--", unit)
            )
        except OSError as exc:
            raise RuntimeError(str(exc)) from exc
        if proc.returncode != 0:
            msg = (
                proc.stderr.strip()
                or f"systemctl {action} exited with {proc.returncode}"
            )
            raise RuntimeError(msg)

    @staticmethod
    def fetch_journal(
        unit: str,
        *,
        cursor: str | None = None,
        lines: int = 80,
    ) -> JournalBatch:
        """Read pipeline logs from system journald via `journalctl --output=json`."""
        cmd: tuple[str, ...] = (
            "journalctl",
            "--system",
            "--no-pager",
            "--output=json",
            "-u",
            unit,
            *(
                (f"--after-cursor={cursor}",)
                if cursor is not None
                else ("-n", str(lines))
            ),
        )
        try:
            proc = _run_cmd(cmd)
        except OSError as exc:
            return JournalBatch(entries=(), cursor=cursor, error=str(exc))

        if proc.returncode != 0:
            err = proc.stderr.strip() or f"journalctl exited with {proc.returncode}"
            return JournalBatch(entries=(), cursor=cursor, error=err)

        entries: list[JournalEntry] = []
        last_cursor = cursor
        for line in proc.stdout.splitlines():
            if not line.strip():
                continue
            obj = cast(JournalRecord, cast(object, json.loads(line)))
            last_cursor = obj["__CURSOR"]
            entries.append(JournalEntry.from_record(obj))
        return JournalBatch(entries=tuple(entries), cursor=last_cursor)


def _write_text_atomic(target: Path, text: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.{secrets.token_hex(4)}.tmp"
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


@dataclass(frozen=True, slots=True)
class EnvDrafts:
    """Tmpfs-backed per-pipeline runtime env JSON drafts."""

    root: Path

    def path_for(self, pipeline_id: str) -> Path:
        return self.root / f"{pipeline_id}.json"

    def read(self, pipeline_id: str) -> str | None:
        """Read a pipeline's saved runtime env JSON draft from tmpfs, if present."""
        try:
            return self.path_for(pipeline_id).read_text(encoding="utf-8")
        except OSError:
            return None

    def write(self, pipeline_id: str, raw: str) -> None:
        """Atomically save a pipeline's runtime env JSON draft, or remove it if blank."""
        target = self.path_for(pipeline_id)
        if not raw.strip():
            target.unlink(missing_ok=True)
            return
        _write_text_atomic(target, raw)


@dataclass(frozen=True, slots=True)
class OverrideEnv:
    """One-shot systemd EnvironmentFile override (`override-<id>.env`)."""

    step: str | None = None
    resume: str | None = None
    env: Mapping[str, str] = field(default_factory=dict)

    @staticmethod
    def _quote(value: str) -> str:
        escaped = (
            value.replace("\\", "\\\\")
            .replace('"', '\\"')
            .replace("\n", "\\n")
            .replace("\r", "\\r")
        )
        return f'"{escaped}"'

    @staticmethod
    def path_for(env_dir: Path, pipeline_id: str) -> Path:
        return env_dir / f"override-{pipeline_id}.env"

    @classmethod
    def from_env_json(
        cls,
        raw: str | None,
        *,
        step: str | None = None,
        resume: str | None = None,
    ) -> Self:
        """Parse optional JSON object `{KEY: VALUE}` from the WebUI Env textarea."""
        if raw is None or not raw.strip():
            return cls(step=step, resume=resume)
        try:
            obj = cast(object, json.loads(raw))
        except ValueError as exc:
            raise ValueError(f"Invalid Env JSON: {exc}") from exc
        if not isinstance(obj, dict):
            raise TypeError('Env must be a JSON object, e.g. {"KEY": "VALUE"}')
        env: dict[str, str] = {}
        for k, v in obj.items():
            if not isinstance(k, str) or not k or "=" in k or "\0" in k:
                raise ValueError(f"Invalid environment variable name: {k!r}")
            if not isinstance(v, str):
                raise TypeError(
                    f"Env value for {k!r} must be a string, got {type(v).__name__}"
                )
            env[k] = v
        return cls(step=step, resume=resume, env=env)

    def to_systemd_env(self) -> str:
        lines: list[str] = []
        if self.step is not None:
            lines.append(f"RUNDUCT_OVERRIDE_STEP={self._quote(self.step)}")
        if self.resume is not None:
            lines.append(f"RUNDUCT_OVERRIDE_RESUME={self._quote(self.resume)}")
        if self.env:
            encoded = json.dumps(dict(self.env), ensure_ascii=True)
            lines.append(f"RUNDUCT_OVERRIDE_ENV={self._quote(encoded)}")
        return ("\n".join(lines) + "\n") if lines else ""

    @classmethod
    def clear(cls, env_dir: Path, pipeline_id: str) -> None:
        """Remove any pending one-shot override env file for a pipeline."""
        cls.path_for(env_dir, pipeline_id).unlink(missing_ok=True)

    def write_to(self, env_dir: Path, pipeline_id: str) -> Path | None:
        """Atomically write `override-<id>.env`, or clear if empty."""
        text = self.to_systemd_env()
        if not text:
            self.clear(env_dir, pipeline_id)
            return None

        target = self.path_for(env_dir, pipeline_id)
        _write_text_atomic(target, text)
        return target


def fetch_runs(cfg: WebConfig, pipeline_id: str) -> tuple[RunView, ...]:
    """List historical runs via `runduct runs <id> --json`."""
    env = {**os.environ, "RUNDUCT_STATE": str(cfg.state_base / pipeline_id)}
    try:
        proc = _run_cmd((cfg.runduct_bin, "runs", pipeline_id, "--json"), env=env)
    except OSError:
        return ()
    if proc.returncode != 0 or not proc.stdout.strip():
        return ()

    raw = cast(list[RunPayload], cast(object, json.loads(proc.stdout)))
    return tuple(RunView.from_json(item) for item in raw)


def load_step_statuses(run_dir: Path) -> Mapping[str, str]:
    """Read step statuses from a run's `events.jsonl` (best-effort)."""
    events_path = run_dir / "events.jsonl"
    try:
        lines = events_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return {}

    step_to_status: dict[str, str] = {}
    for line in lines:
        if not line.strip():
            continue
        try:
            ev = cast(_EventRecord, cast(object, json.loads(line)))
        except ValueError:
            continue
        match ev["event"]:
            case "step_started":
                step_to_status[ev["step"]] = "running"
            case "step_finished":
                step_to_status[ev["step"]] = ev["status"]
            case "step_cached":
                step_to_status[ev["step"]] = "cached"
            case "step_skipped":
                step_to_status[ev["step"]] = "skipped"
            case _:
                pass
    return step_to_status


def _read_tail(path: Path, max_bytes: int) -> tuple[str, bool]:
    with open(path, "rb") as fp:
        fp.seek(0, os.SEEK_END)
        size = fp.tell()
        truncated = size > max_bytes
        fp.seek(size - max_bytes if truncated else 0)
        data = fp.read()
    return data.decode("utf-8", errors="replace"), truncated


def read_step_logs(
    run_dir: Path,
    step: str,
    status: str | None = None,
    *,
    max_bytes: int = 128 * 1024,
) -> StepLogs:
    """Read tail of `<run_dir>/logs/<step>.{stdout,stderr}` without mutating disk."""
    logs_dir = run_dir / "logs"
    errors: list[str] = []

    def read_stream(stream_name: str) -> tuple[str | None, bool]:
        try:
            return _read_tail(logs_dir / f"{step}.{stream_name}", max_bytes)
        except FileNotFoundError:
            return None, False
        except OSError as exc:
            errors.append(f"{stream_name}: {exc}")
            return None, False

    stdout, stdout_trunc = read_stream("stdout")
    stderr, stderr_trunc = read_stream("stderr")
    return StepLogs(
        step=step,
        run_id=run_dir.name,
        status=status,
        stdout=stdout,
        stderr=stderr,
        stdout_truncated=stdout_trunc,
        stderr_truncated=stderr_trunc,
        error="; ".join(errors) if errors else None,
    )


def read_step_script(
    entry: Path,
    step: str,
    *,
    max_bytes: int = 128 * 1024,
) -> StepScript:
    """Read a step's `run` entrypoint script (read-only, leading preview)."""
    try:
        with open(entry, "rb") as fp:
            data = fp.read(max_bytes + 1)
    except FileNotFoundError:
        return StepScript(step=step, path=entry, content=None)
    except OSError as exc:
        return StepScript(step=step, path=entry, content=None, error=str(exc))

    truncated = len(data) > max_bytes
    if truncated:
        data = data[:max_bytes]
    return StepScript(
        step=step,
        path=entry,
        content=data.decode("utf-8", errors="replace"),
        truncated=truncated,
    )
