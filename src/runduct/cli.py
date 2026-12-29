# pyright: standard
"""runduct command-line interface.

Subcommands:
- runduct --sidecar
- runduct list [root] [--json]
- runduct inspect <pipeline_dir> [--json]
- runduct run <pipeline_dir> [--json] [--resume <run_id|latest>] [--step STEP] [--env KEY=VALUE]
- runduct runs <pipeline_dir | type@name> [--json]
- runduct show <pipeline_dir | type@name> [run_id] [--json]
- runduct prune <pipeline_dir | type@name> [--keep N] [--json]
"""

import argparse
import json
import os
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import cast

from runduct.executors.artifact import run_artifact
from runduct.executors.simple import run_simple
from runduct.executors.stream import run_stream
from runduct.models import (
    JSON,
    PipelineKind,
    PipelineSpec,
    RunDetail,
    RunResult,
    RunStatus,
    RunSummary,
)
from runduct.scan import (
    parse_pipeline,
    scan_pipeline,
    scan_pipelines,
)
from runduct.state import (
    ConcurrencyLimitError,
    load_run,
    load_runs,
    prune_runs,
    resolve_state_root,
)


def _assert_env_key(key: str) -> str:
    if not key or "=" in key or "\0" in key:
        raise ValueError(f"Invalid environment variable name: {key!r}")
    return key


def _parse_override_env_json(raw: str | None) -> Mapping[str, str]:
    if raw is None or not raw.strip():
        return {}
    obj = cast(object, json.loads(raw))
    if not isinstance(obj, dict):
        raise TypeError("RUNDUCT_OVERRIDE_ENV must be a JSON object")
    env: dict[str, str] = {}
    for k, v in obj.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise TypeError(
                "RUNDUCT_OVERRIDE_ENV must map string keys to string values"
            )
        env[_assert_env_key(k)] = v
    return env


def _parse_cli_env(items: Sequence[str] | None) -> Mapping[str, str]:
    if not items:
        return {}
    env: dict[str, str] = {}
    for item in items:
        key, sep, val = item.partition("=")
        if not sep:
            raise ValueError(f"Invalid --env entry (expected KEY=VALUE): {item!r}")
        env[_assert_env_key(key)] = val
    return env


def _as_optional_path(raw: object, name: str) -> Path | None:
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise TypeError(f"{name!r} must be a string")
    return Path(raw)


def _parse_env_arg(raw: object) -> Mapping[str, str]:
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        env: dict[str, str] = {}
        for k, v in raw.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise TypeError("'env' mapping must use string keys and string values")
            env[_assert_env_key(k)] = v
        return env
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        items: list[str] = []
        for item in raw:
            if not isinstance(item, str):
                raise TypeError("'env' entries must be KEY=VALUE strings")
            items.append(item)
        return _parse_cli_env(items)
    raise TypeError("'env' must be a JSON object or list of KEY=VALUE strings")


def _write_json(data: JSON) -> None:
    sys.stdout.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def _format_pipelines(specs: tuple[PipelineSpec, ...]) -> str:
    if not specs:
        return "(no pipelines found)"
    return "\n".join(
        f"{s.id:<28} steps={len(s.steps):<3} mode={'yaml' if s.config_path is not None else 'dir'}  {s.root}"
        for s in specs
    )


def _format_pipeline(spec: PipelineSpec) -> str:
    return "\n".join(
        (
            f"pipeline : {spec.id}",
            *(
                (f"desc     : {spec.description}",)
                if spec.description is not None
                else ()
            ),
            f"root     : {spec.root}",
            f"config   : {spec.config_path if spec.config_path is not None else '(none, lexicographical default)'}",
            (
                f"workers  : {spec.max_workers}  fail_fast={spec.fail_fast}"
                f"{f'  concurrency={spec.concurrency}' if spec.concurrency is not None else ''}"
                f"{f'  history={spec.history}' if spec.history is not None else ''}"
                f"{f'  timeout={spec.timeout}s' if spec.timeout is not None else ''}"
                f"{f'  retries={spec.retries}' if spec.retries else ''}"
            ),
            "steps    :",
            *(
                f"  - {s.name:<22} needs=[{', '.join(s.needs)}]"
                f"{f' in={{{", ".join(f"{k}<-{v}" for k, v in s.inputs.items())}}}' if s.inputs else ''}"
                f"{f' out=[{", ".join(s.outputs)}]' if s.outputs else ''}"
                f"{f' timeout={s.timeout}s' if s.timeout is not None else ''}"
                f"{f' retries={s.retries}' if s.retries else ''}"
                for s in spec.steps
            ),
        )
    )


def _resolve_pipeline_id(raw: str) -> str:
    kind, name = parse_pipeline(
        p.resolve().name if (p := Path(raw).expanduser()).is_dir() else raw
    )
    return f"{kind}@{name}"


def _format_runs(pipeline_id: str, summaries: tuple[RunSummary, ...]) -> str:
    if not summaries:
        return f"(no runs found for {pipeline_id}, state_root={resolve_state_root()})"
    return "\n".join(
        (
            f"{r.run_id}  {r.status!s:<5} "
            f"{f'{r.duration:.2f}s' if r.duration is not None else '-':<8} "
            f"{r.run_dir}"
            f"{f'  resume={r.resume_from}' if r.resume_from is not None else ''}"
        )
        for r in summaries
    )


def _format_run(detail: RunDetail) -> str:
    r = detail.summary
    return "\n".join(
        (
            f"run      : {r.run_id}",
            f"pipeline : {r.pipeline_id}",
            f"status   : {r.status}",
            *((f"started  : {r.started_at}",) if r.started_at is not None else ()),
            *((f"finished : {r.finished_at}",) if r.finished_at is not None else ()),
            *((f"duration : {r.duration:.2f}s",) if r.duration is not None else ()),
            f"dir      : {r.run_dir}",
            *((f"resume   : {r.resume_from}",) if r.resume_from is not None else ()),
            *(
                (
                    "env      :",
                    *(
                        f"  - {k}={v.replace('\n', r'\n')}"
                        for k, v in detail.env.items()
                    ),
                )
                if detail.env
                else ()
            ),
            "steps    :",
            *(
                (
                    f"  - {name:<22} {s.status!s:<10}"
                    f"{f' {s.duration:.2f}s' if s.duration is not None else ''}"
                    f"{f' rc={s.exit_code}' if s.exit_code is not None else ''}"
                    f"{f' from={s.cached_from}' if s.cached_from is not None else ''}"
                    f"{f' notify={s.notification!r}' if s.notification is not None else ''}"
                    for name, s in detail.steps.items()
                )
                if detail.steps
                else ("  (no steps recorded)",)
            ),
        )
    )


def _format_prune(result: Mapping[str, JSON]) -> str:
    pipeline_id, removed, remaining = (
        result["pipeline_id"],
        cast(list[str], result["removed"]),
        result["remaining"],
    )
    if not removed:
        return f"Nothing to prune for {pipeline_id} ({remaining} remaining)"
    return "\n".join(
        (
            *removed,
            f"Pruned {len(removed)} run(s) for {pipeline_id} ({remaining} remaining)",
        )
    )


type CommandResult = (
    tuple[PipelineSpec, ...]
    | PipelineSpec
    | RunResult
    | tuple[RunSummary, ...]
    | RunDetail
    | dict[str, JSON]
)


def list_pipelines(*, root: object = ".") -> tuple[PipelineSpec, ...]:
    if not isinstance(root, str):
        raise TypeError("'root' must be a string")
    return scan_pipelines(Path(root))


def inspect_pipeline(*, pipeline_dir: object) -> PipelineSpec:
    if not isinstance(pipeline_dir, str):
        raise TypeError("'pipeline_dir' must be a string")
    return scan_pipeline(Path(pipeline_dir))


def run_pipeline(
    *,
    pipeline_dir: object,
    resume: object = None,
    step: object = None,
    env: object = None,
    state_root: object = None,
    cache_root: object = None,
    json_stream: object = False,
    no_capture: object = False,
) -> RunResult:
    if not isinstance(pipeline_dir, str):
        raise TypeError("'pipeline_dir' must be a string")
    if resume is not None and not isinstance(resume, str):
        raise TypeError("'resume' must be a string")
    if step is not None and not isinstance(step, str):
        raise TypeError("'step' must be a string")
    if not isinstance(json_stream, bool):
        raise TypeError("'json_stream' must be a boolean")
    if not isinstance(no_capture, bool):
        raise TypeError("'no_capture' must be a boolean")

    state, cache, spec = (
        _as_optional_path(state_root, "state_root"),
        _as_optional_path(cache_root, "cache_root"),
        scan_pipeline(Path(pipeline_dir)),
    )
    override_env = {
        **_parse_override_env_json(os.getenv("RUNDUCT_OVERRIDE_ENV")),
        **_parse_env_arg(env),
    } or None

    match spec.kind:
        case PipelineKind.SIMPLE:
            if resume is not None:
                raise ValueError("simple pipelines do not support --resume")
            return run_simple(
                spec,
                state_root=state,
                cache_root=cache,
                json_stream=json_stream,
                capture=not no_capture,
                step=step,
                override_env=override_env,
            )
        case PipelineKind.ARTIFACT:
            return run_artifact(
                spec,
                state_root=state,
                cache_root=cache,
                json_stream=json_stream,
                capture=not no_capture,
                resume_from=resume,
                step=step,
                override_env=override_env,
            )
        case PipelineKind.STREAM:
            if resume is not None:
                raise ValueError("stream pipelines do not support --resume")
            if step is not None:
                raise ValueError("stream pipelines do not support --step")
            return run_stream(
                spec,
                state_root=state,
                cache_root=cache,
                json_stream=json_stream,
                capture=not no_capture,
                override_env=override_env,
            )


def list_runs(
    *,
    pipeline_dir: object,
    state_root: object = None,
) -> tuple[RunSummary, ...]:
    if not isinstance(pipeline_dir, str):
        raise TypeError("'pipeline_dir' must be a string")
    return load_runs(
        _resolve_pipeline_id(pipeline_dir),
        state_root=_as_optional_path(state_root, "state_root"),
    )


def show_run(
    *,
    pipeline_dir: object,
    run_id: object = "latest",
    state_root: object = None,
) -> RunDetail:
    if not isinstance(pipeline_dir, str):
        raise TypeError("'pipeline_dir' must be a string")
    if not isinstance(run_id, str):
        raise TypeError("'run_id' must be a string")
    return load_run(
        _resolve_pipeline_id(pipeline_dir),
        run_id,
        state_root=_as_optional_path(state_root, "state_root"),
    )


def prune_pipeline(
    *,
    pipeline_dir: object,
    keep: object = None,
    state_root: object = None,
) -> dict[str, JSON]:
    if not isinstance(pipeline_dir, str):
        raise TypeError("'pipeline_dir' must be a string")
    if keep is not None and (isinstance(keep, bool) or not isinstance(keep, int)):
        raise TypeError("'keep' must be an integer")

    state = _as_optional_path(state_root, "state_root")
    if keep is not None:
        pipeline_id, keep_n = _resolve_pipeline_id(pipeline_dir), keep
    elif (p := Path(pipeline_dir).expanduser()).is_dir():
        spec = scan_pipeline(p)
        if spec.history is None:
            raise ValueError(
                f"Specify --keep N (or set 'history' in pipeline.yaml) for {spec.id}"
            )
        pipeline_id, keep_n = spec.id, spec.history
        del p, spec
    else:
        del p
        parse_pipeline(pipeline_dir)
        raise ValueError("--keep N is required when pruning by pipeline ID")

    removed = prune_runs(pipeline_id, keep_n, state_root=state)
    remaining = len(load_runs(pipeline_id, state_root=state))
    return {
        "pipeline_id": pipeline_id,
        "keep": keep_n,
        "removed": [*removed],
        "remaining": remaining,
    }


DISPATCH: Mapping[str, Callable[..., CommandResult]] = {
    "list": list_pipelines,
    "inspect": inspect_pipeline,
    "run": run_pipeline,
    "runs": list_runs,
    "show": show_run,
    "prune": prune_pipeline,
}


def _sidecar_payload(method: str, result: CommandResult) -> dict[str, JSON]:
    match method, result:
        case _, PipelineSpec() | RunResult() | RunDetail():
            return result.to_json()
        case _, dict():
            return result
        case "list", tuple():
            return {
                "pipelines": [
                    s.to_json() for s in cast(tuple[PipelineSpec, ...], result)
                ]
            }
        case "runs", tuple():
            return {"runs": [r.to_json() for r in cast(tuple[RunSummary, ...], result)]}
        case _:
            raise TypeError(f"Unsupported result for method {method!r}")


def _run_sidecar() -> None:
    lock = threading.Lock()

    def emit(resp: Mapping[str, JSON]) -> None:
        with lock:
            try:
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
            except BrokenPipeError:
                pass

    def handle(req: Mapping[str, JSON]) -> None:
        try:
            match req.get("method"), req.get("parameters"):
                case str(method), dict() | None as raw if method:
                    if (fn := DISPATCH.get(method)) is None:
                        resp: dict[str, JSON] = {
                            "error": "MethodNotFound",
                            "parameters": {"method": method},
                        }
                    else:
                        params = raw if raw is not None else {}
                        if method == "run" and (
                            params.get("json_stream") or params.get("no_capture")
                        ):
                            raise ValueError(
                                "Sidecar 'run' does not support 'json_stream' or 'no_capture'"
                            )
                        resp = {"parameters": _sidecar_payload(method, fn(**params))}
                case str(method), _ if method:
                    resp = {
                        "error": "InvalidParameter",
                        "parameters": {"detail": "parameters must be a JSON object"},
                    }
                case _:
                    resp = {
                        "error": "InvalidParameter",
                        "parameters": {"detail": "Missing method"},
                    }
        except ConcurrencyLimitError as exc:
            resp = {"error": "ConcurrencyLimit", "parameters": {"detail": str(exc)}}
        except FileNotFoundError as exc:
            resp = {"error": "NotFound", "parameters": {"detail": str(exc)}}
        except (ValueError, TypeError) as exc:
            resp = {"error": "InvalidParameter", "parameters": {"detail": str(exc)}}
        except PermissionError as exc:
            resp = {"error": "PermissionDenied", "parameters": {"detail": str(exc)}}
        except Exception as exc:  # noqa: BLE001
            resp = {"error": "InternalError", "parameters": {"detail": repr(exc)}}

        emit(resp | {"id": id_} if (id_ := req.get("id")) is not None else resp)

    with ThreadPoolExecutor(max_workers=8) as pool:
        for line in sys.stdin:
            try:
                loaded = cast(object, json.loads(line))
            except json.JSONDecodeError as exc:
                emit({"error": "InvalidJSON", "parameters": {"detail": repr(exc)}})
                continue
            if not isinstance(loaded, dict):
                emit(
                    {
                        "error": "InvalidParameter",
                        "parameters": {"detail": "Request must be a JSON object"},
                    }
                )
                continue

            req = cast(dict[str, JSON], loaded)
            if req.get("id") is not None:
                _ = pool.submit(handle, req)
            else:
                handle(req)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="runduct",
        description="Dumb-executor pipeline runner built on OS primitives",
    )
    parser.add_argument(
        "--sidecar",
        action="store_true",
        help="Run as a persistent stdin/stdout JSON Lines sidecar server",
    )
    sub = parser.add_subparsers(dest="command")

    s = sub.add_parser("list", help="Scan and list pipelines under a directory")
    s.add_argument(
        "root", nargs="?", default=".", help="Directory to scan (default: .)"
    )
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser("inspect", help="Parse and display pipeline topology")
    s.add_argument("pipeline_dir", help="Path to pipeline directory")
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser("run", help="Run a pipeline")
    s.add_argument("pipeline_dir", help="Path to pipeline directory")
    out = s.add_mutually_exclusive_group()
    out.add_argument(
        "--json",
        dest="json_stream",
        action="store_true",
        help="Stream JSONL events to stdout in real time",
    )
    out.add_argument(
        "--no-capture",
        action="store_true",
        help="Let step stdout/stderr inherit parent stdio instead of writing log files",
    )
    del out
    s.add_argument(
        "--resume",
        metavar="RUN_ID",
        help="artifact only: resume from a previous run_id (or 'latest')",
    )
    s.add_argument(
        "--step",
        metavar="STEP",
        help="simple/artifact only: execute a single step in isolation",
    )
    s.add_argument(
        "--env",
        action="append",
        metavar="KEY=VALUE",
        help="Inject runtime environment variable (repeatable)",
    )

    s = sub.add_parser("runs", help="List historical runs of a pipeline")
    s.add_argument("pipeline_dir", help="Pipeline directory path or <type>@<name> ID")
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser("show", help="Show details of a pipeline run")
    s.add_argument("pipeline_dir", help="Pipeline directory path or <type>@<name> ID")
    s.add_argument(
        "run_id",
        nargs="?",
        default="latest",
        help="Run ID to show (default: latest)",
    )
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser(
        "prune",
        help="Remove old finished runs (skipping live runs and --resume targets)",
    )
    s.add_argument("pipeline_dir", help="Pipeline directory path or <type>@<name> ID")
    s.add_argument(
        "--keep",
        type=int,
        default=None,
        metavar="N",
        help="Number of recent runs to keep (0 removes all finished runs; defaults to pipeline.yaml history)",
    )
    s.add_argument("--json", action="store_true", help="Output JSON")

    args = parser.parse_args()
    if args.sidecar:
        if args.command is not None:
            parser.error("--sidecar cannot be combined with a subcommand")
        del parser, sub, s
        _run_sidecar()
        return
    if args.command is None:
        parser.print_help()
        sys.exit(2)
    del parser, sub, s

    try:
        result = DISPATCH[args.command](
            **{
                k: v
                for k, v in vars(args).items()
                if k not in ("command", "sidecar", "json") and v is not None
            }
        )
        match args.command, result:
            case "list", tuple():
                specs = cast(tuple[PipelineSpec, ...], result)
                if args.json:
                    _write_json([s.to_json() for s in specs])
                else:
                    print(_format_pipelines(specs))

            case "inspect", PipelineSpec():
                if args.json:
                    _write_json(result.to_json())
                else:
                    print(_format_pipeline(result))

            case "run", RunResult():
                if result.status is not RunStatus.OK:
                    sys.exit(1)

            case "runs", tuple():
                summaries = cast(tuple[RunSummary, ...], result)
                if args.json:
                    _write_json([r.to_json() for r in summaries])
                else:
                    print(
                        _format_runs(_resolve_pipeline_id(args.pipeline_dir), summaries)
                    )

            case "show", RunDetail():
                if args.json:
                    _write_json(result.to_json())
                else:
                    print(_format_run(result))

            case "prune", dict():
                if args.json:
                    _write_json(result)
                else:
                    print(_format_prune(result))

    except ConcurrencyLimitError as exc:
        sys.stderr.write(f"runduct: error: {exc}\n")
        sys.exit(os.EX_TEMPFAIL)

    except (ValueError, TypeError, FileNotFoundError, PermissionError) as exc:
        sys.stderr.write(f"runduct: error: {exc}\n")
        sys.exit(2)


if __name__ == "__main__":
    main()
