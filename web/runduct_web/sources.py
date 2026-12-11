# pyright: standard
"""Subprocess and read-only file adapters (system-level systemd & runduct CLI)."""

import json
import os
import secrets
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    PipelineView,
    RunView,
    StepLogs,
    StepScript,
    StepView,
    UnitAction,
    UnitState,
    WebConfig,
)

_SHOW_PROPS = (
    "LoadState,ActiveState,SubState,Result,"
    "ActiveEnterTimestamp,ExecMainExitTimestamp,ExecMainStatus,Description"
)
_UNIT_PATTERNS = ("runduct@*.service", "runduct-stream@*.service")


def _non_empty(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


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


def _parse_step(raw: Mapping[str, object]) -> StepView:
    raw_inputs = raw.get("inputs")
    inputs: dict[str, str] = (
        {str(k): str(v) for k, v in raw_inputs.items()}
        if isinstance(raw_inputs, Mapping)
        else {}
    )
    raw_entry = raw.get("entry")
    raw_needs = raw.get("needs")
    raw_outputs = raw.get("outputs")
    raw_timeout = raw.get("timeout")
    raw_retries = raw.get("retries")
    return StepView(
        name=str(raw["name"]),
        entry=Path(str(raw_entry)) if isinstance(raw_entry, str) else None,
        needs=tuple(str(x) for x in raw_needs) if isinstance(raw_needs, list) else (),
        outputs=(
            tuple(str(x) for x in raw_outputs) if isinstance(raw_outputs, list) else ()
        ),
        inputs=inputs,
        timeout=float(raw_timeout) if isinstance(raw_timeout, (int, float)) else None,
        retries=int(raw_retries) if isinstance(raw_retries, int) else 0,
    )


def _parse_pipeline(raw: Mapping[str, object]) -> PipelineView:
    raw_steps = raw.get("steps")
    raw_cfg = raw.get("config_path")
    raw_workers = raw.get("max_workers")
    return PipelineView(
        id=str(raw["id"]),
        kind=str(raw["kind"]),
        name=str(raw["name"]),
        description=_non_empty(raw.get("description")),
        root=Path(str(raw["root"])),
        config_path=Path(str(raw_cfg)) if isinstance(raw_cfg, str) else None,
        max_workers=int(raw_workers) if isinstance(raw_workers, int) else 4,
        fail_fast=bool(raw.get("fail_fast", True)),
        steps=(
            tuple(_parse_step(s) for s in raw_steps if isinstance(s, Mapping))
            if isinstance(raw_steps, list)
            else ()
        ),
    )


def fetch_pipelines(cfg: WebConfig) -> tuple[PipelineView, ...]:
    """Scan pipelines_dir via `runduct list --json`."""
    proc = _run_cmd((cfg.runduct_bin, "list", str(cfg.pipelines_dir), "--json"))
    if proc.returncode != 0:
        msg = _non_empty(proc.stderr) or f"runduct list exited with {proc.returncode}"
        raise RuntimeError(msg)
    raw = cast(object, json.loads(proc.stdout))
    if not isinstance(raw, list):
        raise TypeError("Expected JSON list from runduct list --json")
    return tuple(_parse_pipeline(item) for item in raw if isinstance(item, Mapping))


def fetch_unit_states(units: tuple[str, ...]) -> Mapping[str, UnitState]:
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
                *_UNIT_PATTERNS,
            )
        )
    except OSError as exc:
        return {u: UnitState(unit=u, active="unknown", sub=str(exc)) for u in units}

    if proc.returncode != 0:
        err = _non_empty(proc.stderr) or f"exit {proc.returncode}"
        return {u: UnitState(unit=u, active="unknown", sub=err) for u in units}

    unit_to_state: dict[str, UnitState] = {}
    if proc.stdout.strip():
        raw = cast(object, json.loads(proc.stdout))
        if isinstance(raw, list):
            for entry in raw:
                if not isinstance(entry, Mapping):
                    continue
                if not isinstance(name := entry.get("unit"), str):
                    continue
                unit_to_state[name] = UnitState(
                    unit=name,
                    load=_non_empty(entry.get("load")) or "not-loaded",
                    active=_non_empty(entry.get("active")) or "inactive",
                    sub=_non_empty(entry.get("sub")) or "dead",
                    description=_non_empty(entry.get("description")),
                )

    return {u: unit_to_state.get(u, UnitState(unit=u)) for u in units}


def fetch_unit_state(unit: str) -> UnitState:
    """Query detailed properties for a single system-level systemd unit."""
    try:
        proc = _run_cmd(
            (
                "systemctl",
                "--system",
                "show",
                "--no-pager",
                "-p",
                _SHOW_PROPS,
                "--",
                unit,
            )
        )
    except OSError as exc:
        return UnitState(unit=unit, active="unknown", sub=str(exc))

    if proc.returncode != 0:
        err = _non_empty(proc.stderr) or f"exit {proc.returncode}"
        return UnitState(unit=unit, active="unknown", sub=err)

    props = {
        k: v
        for line in proc.stdout.splitlines()
        if "=" in line
        for k, _, v in (line.partition("="),)
    }
    return UnitState(
        unit=unit,
        load=_non_empty(props.get("LoadState")) or "not-loaded",
        active=_non_empty(props.get("ActiveState")) or "inactive",
        sub=_non_empty(props.get("SubState")) or "dead",
        result=_non_empty(props.get("Result")),
        active_enter=_non_empty(props.get("ActiveEnterTimestamp")),
        exit_ts=_non_empty(props.get("ExecMainExitTimestamp")),
        exit_status=_non_empty(props.get("ExecMainStatus")),
        description=_non_empty(props.get("Description")),
    )


def parse_env_json(raw: str | None) -> dict[str, str]:
    """Parse optional JSON object `{KEY: VALUE}` from the WebUI Env textarea."""
    if raw is None or not raw.strip():
        return {}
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
    return env


def _quote_env_value(value: str) -> str:
    escaped = (
        value.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )
    return f'"{escaped}"'


def clear_override_env(env_dir: Path, pipeline_id: str) -> None:
    """Remove any pending one-shot override env file for a pipeline."""
    try:
        (env_dir / f"override-{pipeline_id}.env").unlink()
    except FileNotFoundError:
        pass


def write_override_env(
    env_dir: Path,
    pipeline_id: str,
    *,
    step: str | None = None,
    resume: str | None = None,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """Atomically write 0600 `/run/runduct/envs/override-<id>.env` for systemd EnvironmentFile."""
    lines: list[str] = []
    if step is not None:
        lines.append(f"RUNDUCT_OVERRIDE_STEP={_quote_env_value(step)}")
    if resume is not None:
        lines.append(f"RUNDUCT_OVERRIDE_RESUME={_quote_env_value(resume)}")
    if env:
        encoded = json.dumps(dict(env), ensure_ascii=True)
        lines.append(f"RUNDUCT_OVERRIDE_ENV={_quote_env_value(encoded)}")

    if not lines:
        clear_override_env(env_dir, pipeline_id)
        return None

    env_dir.mkdir(parents=True, exist_ok=True)
    target = env_dir / f"override-{pipeline_id}.env"
    tmp = env_dir / f".override-{pipeline_id}.{secrets.token_hex(4)}.tmp"
    content = ("\n".join(lines) + "\n").encode("utf-8")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as fp:
            fp.write(content)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    os.replace(tmp, target)
    return target


def run_unit_action(unit: str, action: UnitAction) -> None:
    """Trigger start/stop/restart on a system-level systemd unit without blocking."""
    try:
        proc = _run_cmd(
            ("systemctl", "--system", str(action), "--no-block", "--", unit)
        )
    except OSError as exc:
        raise RuntimeError(str(exc)) from exc
    if proc.returncode != 0:
        msg = _non_empty(proc.stderr) or f"systemctl {action} exited with {proc.returncode}"
        raise RuntimeError(msg)


def fetch_runs(cfg: WebConfig, pipeline_id: str) -> tuple[RunView, ...]:
    """List historical runs via `runduct runs <id> --json`."""
    env = {**os.environ, "RUNDUCT_STATE": str(cfg.state_base / pipeline_id)}
    try:
        proc = _run_cmd((cfg.runduct_bin, "runs", pipeline_id, "--json"), env=env)
    except OSError:
        return ()
    if proc.returncode != 0 or not proc.stdout.strip():
        return ()

    raw = cast(object, json.loads(proc.stdout))
    if not isinstance(raw, list):
        return ()

    runs: list[RunView] = []
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        dur = item.get("duration")
        runs.append(
            RunView(
                run_id=str(item["run_id"]),
                pipeline_id=str(item["pipeline_id"]),
                status=str(item["status"]),
                started_at=_non_empty(item.get("started_at")),
                finished_at=_non_empty(item.get("finished_at")),
                duration=float(dur) if isinstance(dur, (int, float)) else None,
                run_dir=Path(str(item["run_dir"])),
            )
        )
    return tuple(runs)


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
            ev = cast(object, json.loads(line))
        except ValueError:
            continue
        if not isinstance(ev, Mapping) or not isinstance(step := ev.get("step"), str):
            continue
        match ev.get("event"):
            case "step_started":
                step_to_status[step] = "running"
            case "step_finished":
                if isinstance(st := ev.get("status"), str):
                    step_to_status[step] = st
            case "step_cached":
                step_to_status[step] = "cached"
            case "step_skipped":
                step_to_status[step] = "skipped"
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


def _format_journal_ts(raw_us: object) -> str | None:
    if not isinstance(raw_us, (str, int)):
        return None
    try:
        dt = datetime.fromtimestamp(int(raw_us) / 1_000_000, tz=UTC)
    except (ValueError, OSError):
        return None
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _decode_journal_message(raw_msg: object) -> str | None:
    if raw_msg is None:
        return None
    if isinstance(raw_msg, str):
        return raw_msg
    if isinstance(raw_msg, list):
        try:
            return bytes(int(b) for b in raw_msg).decode("utf-8", errors="replace")
        except (ValueError, TypeError):
            return str(raw_msg)
    return str(raw_msg)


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
        err = _non_empty(proc.stderr) or f"journalctl exited with {proc.returncode}"
        return JournalBatch(entries=(), cursor=cursor, error=err)

    entries: list[JournalEntry] = []
    last_cursor = cursor
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        try:
            obj = cast(object, json.loads(line))
        except ValueError:
            continue
        if not isinstance(obj, Mapping):
            continue
        cur = _non_empty(obj.get("__CURSOR"))
        if cur is not None:
            last_cursor = cur
        entries.append(
            JournalEntry(
                ts=_format_journal_ts(obj.get("__REALTIME_TIMESTAMP")),
                priority=_non_empty(obj.get("PRIORITY")),
                message=_decode_journal_message(obj.get("MESSAGE")),
                cursor=cur,
            )
        )
    return JournalBatch(entries=tuple(entries), cursor=last_cursor)
