# pyright: standard
"""State and cache directory resolution and run layout persistence.

State root precedence:
1. RUNDUCT_STATE environment variable (explicit override)
2. root user (euid == 0): /var/lib/runduct
3. non-root user: $XDG_STATE_HOME/runduct, defaulting to ~/.local/state/runduct

Cache root precedence:
1. RUNDUCT_CACHE environment variable (explicit override)
2. CACHE_DIRECTORY environment variable (systemd CacheDirectory=; first ':'-separated path)
3. root user (euid == 0): /var/cache/runduct
4. non-root user: $XDG_CACHE_HOME/runduct, defaulting to ~/.cache/runduct
"""

import json
import os
import secrets
import shutil
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict, cast

from runduct.models import Event, PipelineSpec, RunStatus, RunSummary, StepStatus


class _EventRecord(TypedDict):
    event: str
    ts: str
    step: str
    status: str
    duration: float


@dataclass(frozen=True, slots=True)
class RunLayout:
    run_id: str
    run_dir: Path
    spec_path: Path
    events_path: Path
    logs_dir: Path
    cache_dir: Path

    @property
    def artifacts_dir(self) -> Path:
        return self.run_dir / "artifacts"

    @property
    def pipes_dir(self) -> Path:
        return self.run_dir / "pipes"

    @property
    def work_dir(self) -> Path:
        return self.run_dir / "work"

    def stdout_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stdout"

    def stderr_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stderr"

    def artifact_dir(self, step: str, output: str) -> Path:
        return self.artifacts_dir / step / output

    def pipe_file(self, step: str, output: str) -> Path:
        return self.pipes_dir / f"{step}.{output}"

    def step_work_dir(self, step: str) -> Path:
        return self.work_dir / step

    def step_cache_dir(self, step: str) -> Path:
        return self.cache_dir / step

    def clean_prior_work(self) -> None:
        """Remove `work/` from older runs of the same pipeline, keeping only the current run."""
        for d in _iter_run_dirs(self.run_dir.parent):
            if d != self.run_dir:
                remove_dir(d / "work")


def _iter_run_dirs(runs_dir: Path) -> Iterator[Path]:
    return (p for p in runs_dir.iterdir() if not p.is_symlink() and p.is_dir())


def _update_latest(runs_dir: Path, run_id: str) -> None:
    tmp = runs_dir / f".latest.{secrets.token_hex(4)}.tmp"
    try:
        tmp.symlink_to(run_id, target_is_directory=True)
        tmp.replace(runs_dir / "latest")
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def remove_dir(path: Path) -> None:
    """Remove any existing directory or symlink at `path` (idempotent)."""
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)


def reset_dir(path: Path) -> None:
    """Remove any existing entry at `path` and recreate an empty directory."""
    remove_dir(path)
    path.mkdir(parents=True, exist_ok=True)


def resolve_state_root(state_root: Path | None = None) -> Path:
    if state_root is not None:
        return state_root.expanduser().resolve()

    if (raw := os.getenv("RUNDUCT_STATE")) is not None:
        if not (v := raw.strip()):
            raise ValueError("Environment variable RUNDUCT_STATE is set but empty")
        return Path(v).expanduser().resolve()

    if os.geteuid() == 0:
        return Path("/var/lib/runduct")

    if (xdg := os.getenv("XDG_STATE_HOME")) is not None and (v := xdg.strip()):
        return Path(v).expanduser().resolve() / "runduct"

    return Path.home() / ".local" / "state" / "runduct"


def resolve_cache_root(cache_root: Path | None = None) -> Path:
    if cache_root is not None:
        return cache_root.expanduser().resolve()

    if (raw := os.getenv("RUNDUCT_CACHE")) is not None:
        if not (v := raw.strip()):
            raise ValueError("Environment variable RUNDUCT_CACHE is set but empty")
        return Path(v).expanduser().resolve()

    if (raw := os.getenv("CACHE_DIRECTORY")) is not None and (
        v := raw.split(":", 1)[0].strip()
    ):
        return Path(v).expanduser().resolve()

    if os.geteuid() == 0:
        return Path("/var/cache/runduct")

    if (xdg := os.getenv("XDG_CACHE_HOME")) is not None and (v := xdg.strip()):
        return Path(v).expanduser().resolve() / "runduct"

    return Path.home() / ".cache" / "runduct"


def setup_run(
    spec: PipelineSpec,
    state_root: Path | None = None,
    cache_root: Path | None = None,
) -> RunLayout:
    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(3)}"
    resolved_state = resolve_state_root(state_root)
    run_dir = resolved_state / "runs" / spec.id / run_id
    (logs_dir := run_dir / "logs").mkdir(parents=True, exist_ok=False)

    cache = (
        resolved_state / "cache"
        if cache_root is None
        and state_root is not None
        and os.getenv("RUNDUCT_CACHE") is None
        else resolve_cache_root(cache_root)
    )

    layout = RunLayout(
        run_id=run_id,
        run_dir=run_dir,
        spec_path=run_dir / "spec.json",
        events_path=run_dir / "events.jsonl",
        logs_dir=logs_dir,
        cache_dir=cache / spec.id,
    )
    layout.spec_path.write_text(
        json.dumps(spec.to_json(), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    _update_latest(run_dir.parent, run_id)

    return layout


def resolve_run(
    pipeline_id: str,
    run_id: str,
    state_root: Path | None = None,
) -> Path:
    runs_dir = resolve_state_root(state_root) / "runs" / pipeline_id
    if (target := runs_dir / run_id).is_dir():
        if (resolved := target.resolve()).parent == runs_dir.resolve():
            return resolved
        raise ValueError(f"Invalid run_id {run_id!r} for pipeline {pipeline_id!r}")

    if run_id == "latest":
        if runs_dir.is_dir() and (
            latest := max(_iter_run_dirs(runs_dir), key=lambda p: p.name, default=None)
        ):
            return latest
        raise FileNotFoundError(f"No previous runs found to resume for {pipeline_id}")

    raise FileNotFoundError(f"Previous run directory not found: {target}")


def load_step_statuses(run_dir: Path) -> Mapping[str, StepStatus]:
    if not (events_path := run_dir / "events.jsonl").is_file():
        return {}

    step_to_status: dict[str, StepStatus] = {}
    for line in events_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        ev = cast(_EventRecord, cast(object, json.loads(line)))
        match ev["event"]:
            case Event.STEP_FINISHED:
                step_to_status[ev["step"]] = StepStatus(ev["status"])
            case Event.STEP_CACHED:
                step_to_status[ev["step"]] = StepStatus.CACHED
            case Event.STEP_SKIPPED:
                step_to_status[ev["step"]] = StepStatus.SKIPPED
            case _:
                pass
    return step_to_status


def _load_summary(pipeline_id: str, run_dir: Path) -> RunSummary:
    status = RunStatus.RUNNING
    started_at: str | None = None
    finished_at: str | None = None
    duration: float | None = None

    if (events_path := run_dir / "events.jsonl").is_file():
        for line in events_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ev = cast(_EventRecord, cast(object, json.loads(line)))
            match ev["event"]:
                case Event.RUN_STARTED:
                    started_at = ev["ts"]
                case Event.RUN_FINISHED:
                    finished_at = ev["ts"]
                    status = RunStatus(ev["status"])
                    duration = float(ev["duration"])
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
    if not (runs_dir := resolve_state_root(state_root) / "runs" / pipeline_id).is_dir():
        return ()

    return tuple(
        _load_summary(pipeline_id, d)
        for d in sorted(
            _iter_run_dirs(runs_dir),
            key=lambda p: p.name,
            reverse=True,
        )
    )
