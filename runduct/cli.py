# pyright: standard
"""runduct command-line interface.

Subcommands:
- runduct list [root] [--json]
- runduct inspect <pipeline_dir> [--json]
- runduct run <pipeline_dir> [--json] [--resume <run_id|latest>]
- runduct runs <pipeline_dir> [--json]
"""

import argparse
import json
import sys
from pathlib import Path

from runduct.discover import (
    discover_pipeline,
    discover_pipelines,
    parse_pipeline,
)
from runduct.executors.dag import run_dag
from runduct.executors.simple import run_simple
from runduct.executors.stream import run_stream
from runduct.models import JSON, PipelineKind, PipelineSpec, RunStatus, RunSummary
from runduct.state import load_runs, resolve_state_root


def _emit(data: JSON) -> None:
    sys.stdout.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def _format_pipelines(specs: tuple[PipelineSpec, ...]) -> str:
    if not specs:
        return "(no pipelines found)"
    return "\n".join(
        f"{s.id:<28} steps={len(s.steps):<3} mode={'yaml' if s.config_path else 'dir'}  {s.root}"
        for s in specs
    )


def _format_pipeline(spec: PipelineSpec) -> str:
    return "\n".join(
        (
            f"pipeline : {spec.id}",
            f"root     : {spec.root}",
            f"config   : {spec.config_path or '(none, lexicographical default)'}",
            f"workers  : {spec.max_workers}  fail_fast={spec.fail_fast}",
            "steps    :",
            *(
                f"  - {s.name:<22} needs=[{', '.join(s.needs)}]"
                f"{f' in={{{', '.join(f'{k}<-{v}' for k, v in s.inputs.items())}}}' if s.inputs else ''}"
                f"{f' out=[{', '.join(s.outputs)}]' if s.outputs else ''}"
                f"{f' timeout={s.timeout}s' if s.timeout else ''}"
                f"{f' retries={s.retries}' if s.retries else ''}"
                for s in spec.steps
            ),
        )
    )


def _format_runs(pipeline_id: str, summaries: tuple[RunSummary, ...]) -> str:
    if not summaries:
        return f"(no runs found for {pipeline_id}, state_root={resolve_state_root()})"
    return "\n".join(
        (
            f"{r.run_id}  {r.status!s:<10} "
            f"{f'{r.duration:.2f}s' if r.duration is not None else '-':<8} "
            f"{r.run_dir}"
        )
        for r in summaries
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="runduct",
        description="Dumb-executor pipeline runner built on OS primitives",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    s = sub.add_parser("list", help="Discover and list pipelines under a directory")
    s.add_argument("root", nargs="?", default=".", help="Directory to scan (default: .)")
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser("inspect", help="Parse and display pipeline topology")
    s.add_argument("pipeline_dir", help="Path to pipeline directory")
    s.add_argument("--json", action="store_true", help="Output JSON")

    s = sub.add_parser("run", help="Run a pipeline")
    s.add_argument("pipeline_dir", help="Path to pipeline directory")
    s.add_argument(
        "--json",
        action="store_true",
        help="Stream JSONL events to stdout in real time",
    )
    s.add_argument(
        "--resume",
        metavar="RUN_ID",
        help="dag only: resume from a previous run_id (or 'latest')",
    )

    s = sub.add_parser("runs", help="List historical runs of a pipeline")
    s.add_argument("pipeline_dir", help="Pipeline directory path or <type>@<name> ID")
    s.add_argument("--json", action="store_true", help="Output JSON")
    del s

    args = parser.parse_args()

    match args.command:
        case "list":
            specs = discover_pipelines(Path(args.root))
            if args.json:
                _emit([s.to_json() for s in specs])
            else:
                print(_format_pipelines(specs))

        case "inspect":
            spec = discover_pipeline(Path(args.pipeline_dir))
            if args.json:
                _emit(spec.to_json())
            else:
                print(_format_pipeline(spec))

        case "run":
            spec = discover_pipeline(Path(args.pipeline_dir))
            match spec.kind:
                case PipelineKind.SIMPLE:
                    if args.resume is not None:
                        raise ValueError("simple pipelines do not support --resume")
                    status = run_simple(spec, json_stream=args.json).status
                case PipelineKind.DAG:
                    status = run_dag(
                        spec, json_stream=args.json, resume_from=args.resume
                    ).status
                case PipelineKind.STREAM:
                    if args.resume is not None:
                        raise ValueError("stream pipelines do not support --resume")
                    status = run_stream(spec, json_stream=args.json).status
            if status is not RunStatus.SUCCEEDED:
                sys.exit(1)

        case "runs":
            kind, name = parse_pipeline(
                p.name if (p := Path(args.pipeline_dir)).is_dir() else args.pipeline_dir
            )
            summaries = load_runs(pipeline_id := f"{kind}@{name}")
            if args.json:
                _emit([r.to_json() for r in summaries])
            else:
                print(_format_runs(pipeline_id, summaries))


if __name__ == "__main__":
    main()
