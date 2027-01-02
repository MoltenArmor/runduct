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


def _run_sidecar() -> None:
    handlers: dict[str, Callable[..., dict[str, JSON]]] = {
        "list": lambda *, root=".": {
            "pipelines": [s.to_json() for s in scan_pipelines(Path(root))]
        },
        "inspect": lambda *, pipeline_dir: scan_pipeline(Path(pipeline_dir)).to_json(),
        "runs": lambda *, pipeline_dir, state_root=None: {
            "runs": [
                r.to_json()
                for r in load_runs(
                    _resolve_pipeline_id(pipeline_dir),
                    state_root=Path(state_root) if state_root is not None else None,
                )
            ]
        },
        "show": lambda *, pipeline_dir, run_id="latest", state_root=None: load_run(
            _resolve_pipeline_id(pipeline_dir),
            run_id,
            state_root=Path(state_root) if state_root is not None else None,
        ).to_json(),
    }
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
                    if (fn := handlers.get(method)) is None:
                        resp: dict[str, JSON] = {
                            "error": "MethodNotFound",
                            "parameters": {"method": method},
                        }
                    else:
                        params = (
                            {k: v for k, v in raw.items() if v is not None}
                            if raw is not None
                            else {}
                        )
                        resp = {"parameters": fn(**params)}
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
        help="Run as a read-only stdin/stdout JSON Lines query sidecar",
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
        match args.command:
            case "list":
                specs = scan_pipelines(Path(args.root))
                if args.json:
                    _write_json([s.to_json() for s in specs])
                else:
                    print(_format_pipelines(specs))

            case "inspect":
                spec = scan_pipeline(Path(args.pipeline_dir))
                if args.json:
                    _write_json(spec.to_json())
                else:
                    print(_format_pipeline(spec))

            case "run":
                spec = scan_pipeline(Path(args.pipeline_dir))
                override_env = {
                    **_parse_override_env_json(os.getenv("RUNDUCT_OVERRIDE_ENV")),
                    **_parse_cli_env(args.env),
                } or None

                match spec.kind:
                    case PipelineKind.SIMPLE:
                        if args.resume is not None:
                            raise ValueError("simple pipelines do not support --resume")
                        status = run_simple(
                            spec,
                            json_stream=args.json,
                            capture=not args.no_capture,
                            step=args.step,
                            override_env=override_env,
                        ).status
                    case PipelineKind.ARTIFACT:
                        status = run_artifact(
                            spec,
                            json_stream=args.json,
                            capture=not args.no_capture,
                            resume_from=args.resume,
                            step=args.step,
                            override_env=override_env,
                        ).status
                    case PipelineKind.STREAM:
                        if args.resume is not None:
                            raise ValueError("stream pipelines do not support --resume")
                        if args.step is not None:
                            raise ValueError("stream pipelines do not support --step")
                        status = run_stream(
                            spec,
                            json_stream=args.json,
                            capture=not args.no_capture,
                            override_env=override_env,
                        ).status
                if status is not RunStatus.OK:
                    sys.exit(1)

            case "runs":
                pipeline_id = _resolve_pipeline_id(args.pipeline_dir)
                summaries = load_runs(pipeline_id)
                if args.json:
                    _write_json([r.to_json() for r in summaries])
                else:
                    print(_format_runs(pipeline_id, summaries))

            case "show":
                detail = load_run(_resolve_pipeline_id(args.pipeline_dir), args.run_id)
                if args.json:
                    _write_json(detail.to_json())
                else:
                    print(_format_run(detail))

            case "prune":
                if args.keep is not None:
                    pipeline_id, keep = (
                        _resolve_pipeline_id(args.pipeline_dir),
                        args.keep,
                    )
                elif (p := Path(args.pipeline_dir).expanduser()).is_dir():
                    spec = scan_pipeline(p)
                    if spec.history is None:
                        raise ValueError(
                            f"Specify --keep N (or set 'history' in pipeline.yaml) for {spec.id}"
                        )
                    pipeline_id, keep = spec.id, spec.history
                    del p, spec
                else:
                    del p
                    parse_pipeline(args.pipeline_dir)
                    raise ValueError("--keep N is required when pruning by pipeline ID")

                removed = prune_runs(pipeline_id, keep)
                remaining = len(load_runs(pipeline_id))
                if args.json:
                    _write_json(
                        {
                            "pipeline_id": pipeline_id,
                            "keep": keep,
                            "removed": [*removed],
                            "remaining": remaining,
                        }
                    )
                elif removed:
                    print(
                        "\n".join(
                            (
                                *removed,
                                f"Pruned {len(removed)} run(s) for {pipeline_id} ({remaining} remaining)",
                            )
                        )
                    )
                else:
                    print(f"Nothing to prune for {pipeline_id} ({remaining} remaining)")

    except ConcurrencyLimitError as exc:
        sys.stderr.write(f"runduct: error: {exc}\n")
        sys.exit(os.EX_TEMPFAIL)

    except (ValueError, TypeError, FileNotFoundError, PermissionError) as exc:
        sys.stderr.write(f"runduct: error: {exc}\n")
        sys.exit(2)


if __name__ == "__main__":
    main()
