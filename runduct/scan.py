# pyright: standard
"""Pipeline directory scanning, configuration loading, and topology validation.

Conventions:
- Pipeline directories follow `<type>@<name>` (parsed via `.partition("@")`).
- Every subdirectory not starting with `.` or `_` is a step containing an
  executable `run` entrypoint.
- `pipeline.yaml` is optional:
  - `simple`: defaults to lexicographical sequential control flow
  - `dag`: defaults to lexicographical `default` artifact chaining (`RUNDUCT_OUT` -> `RUNDUCT_IN`)
  - `stream`: defaults to lexicographical anonymous pipes (`stdout` -> `stdin`)
"""

import graphlib
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import TypedDict, cast

from runduct.models import ArtifactRef, EnvItem, PipelineKind, PipelineSpec, StepSpec


class StepYamlConf(TypedDict, total=False):
    needs: list[str]
    outputs: list[str]
    inputs: dict[str, str]
    env: list[str | dict[str, object]]
    timeout: int | float
    retries: int


class PipelineYamlConf(TypedDict, total=False):
    description: str
    max_workers: int
    fail_fast: bool
    env: list[str | dict[str, object]]
    steps: dict[str, StepYamlConf | None]


def parse_pipeline(dir_name: str) -> tuple[PipelineKind, str]:
    """Parse a pipeline directory name in `<type>@<name>` format.

    >>> parse_pipeline("simple@gpu-check")
    (<PipelineKind.SIMPLE: 'simple'>, 'gpu-check')
    """
    raw_kind, sep, name = dir_name.partition("@")
    if not sep or not raw_kind or not name:
        raise ValueError(
            f"Pipeline directory name must use '<type>@<name>' format, got: {dir_name!r}"
        )
    return PipelineKind(raw_kind), name


def is_pipeline(dir_name: str) -> bool:
    raw_kind, sep, name = dir_name.partition("@")
    return bool(sep and name and raw_kind in PipelineKind)


def _freeze_env(raw: object) -> tuple[EnvItem, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise TypeError(
            f"env must be a list of variable names or mappings, got: {type(raw).__name__}"
        )
    items: list[EnvItem] = []
    for entry in raw:
        match entry:
            case str(key) if key:
                items.append(key)
            case Mapping() as mapping:
                items.extend((str(k), str(v)) for k, v in mapping.items())
            case _:
                raise TypeError(
                    f"Invalid env entry (expected non-empty str or mapping): {entry!r}"
                )
    return tuple(items)


def _assert_port(step: str, role: str, name: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", name):
        raise ValueError(f"Invalid {role} port name on step {step!r}: {name!r}")
    return name


def load_yaml(path: Path) -> PipelineYamlConf:
    import yaml

    with open(path, encoding="utf-8") as fp:
        if (raw := yaml.safe_load(fp)) is None:
            return {}
    if not isinstance(raw, dict):
        raise TypeError(f"Top-level config must be a mapping: {path}")
    return cast(PipelineYamlConf, cast(object, raw))


def scan_steps(root: Path) -> tuple[tuple[str, Path, Path], ...]:
    dirs = sorted(
        (p for p in root.iterdir() if p.is_dir() and not p.name.startswith((".", "_"))),
        key=lambda p: p.name,
    )
    if not dirs:
        raise ValueError(f"No step subdirectories found in pipeline directory: {root}")

    for d in dirs:
        if not (entry := d / "run").is_file():
            raise FileNotFoundError(f"Step {d.name!r} is missing entrypoint: {entry}")
        if not os.access(entry, os.X_OK):
            raise PermissionError(
                f"Entrypoint for step {d.name!r} is not executable (run chmod +x): {entry}"
            )
    return tuple((d.name, d, d / "run") for d in dirs)


def _build_steps(
    kind: PipelineKind,
    scanned: tuple[tuple[str, Path, Path], ...],
    conf: PipelineYamlConf,
) -> tuple[StepSpec, ...]:
    if (raw_steps := conf.get("steps")) is None:
        last = len(scanned) - 1
        return tuple(
            StepSpec(
                name=name,
                root=step_dir,
                entry=entry,
                needs=(scanned[idx - 1][0],) if idx > 0 else (),
                outputs=(
                    ("default",)
                    if kind is PipelineKind.DAG
                    or (kind is PipelineKind.STREAM and idx < last)
                    else ()
                ),
                inputs=(
                    {"default": ArtifactRef(scanned[idx - 1][0], "default")}
                    if kind in (PipelineKind.DAG, PipelineKind.STREAM) and idx > 0
                    else {}
                ),
            )
            for idx, (name, step_dir, entry) in enumerate(scanned)
        )

    known = frozenset(name for name, _, _ in scanned)
    if unknown := set(raw_steps) - known:
        raise ValueError(f"pipeline.yaml references unknown steps: {sorted(unknown)}")

    # Pre-collect declared output ports to validate downstream input references.
    step_to_outputs = {
        name: tuple(
            _assert_port(name, "output", str(out))
            for out in ((raw_steps.get(name) or {}).get("outputs") or ())
        )
        for name, _, _ in scanned
    }
    consumed_streams: set[ArtifactRef] = set()

    def build_step(name: str, step_dir: Path, entry: Path) -> StepSpec:
        sc = raw_steps.get(name) or {}
        outputs = step_to_outputs[name]
        raw_inputs = sc.get("inputs") or {}

        if kind is PipelineKind.SIMPLE and (outputs or raw_inputs):
            raise ValueError(
                f"simple pipeline step {name!r} does not support inputs/outputs; use dag@<name>"
            )

        inputs: dict[str, ArtifactRef] = {
            _assert_port(name, "input", str(port)): ArtifactRef.from_str(str(ref))
            for port, ref in raw_inputs.items()
        }
        for port, ref in inputs.items():
            if ref.step not in known:
                raise ValueError(
                    f"Input {port!r} of step {name!r} references unknown step: {ref.step!r}"
                )
            if ref.output not in step_to_outputs[ref.step]:
                raise ValueError(
                    f"Input {port!r} of step {name!r} references undeclared output: {ref}"
                )
            if kind is PipelineKind.STREAM:
                if ref in consumed_streams:
                    raise ValueError(
                        f"stream output {ref} can only have one consumer; declare separate output ports to fan out"
                    )
                consumed_streams.add(ref)

        explicit_needs = tuple(sc.get("needs") or ())
        if kind is PipelineKind.STREAM and explicit_needs:
            raise ValueError(
                f"stream pipeline step {name!r} does not support explicit needs; declare channels via inputs/outputs"
            )
        if missing := set(explicit_needs) - known:
            raise ValueError(
                f"needs of step {name!r} references unknown steps: {sorted(missing)}"
            )
        # Consuming an artifact/stream implicitly adds a dependency (preserving order).
        needs = tuple(
            dict.fromkeys((*explicit_needs, *(ref.step for ref in inputs.values())))
        )

        if (
            timeout := float(v) if (v := sc.get("timeout")) is not None else None
        ) is not None and timeout <= 0:
            raise ValueError(f"timeout of step {name!r} must be > 0: {timeout}")
        if (retries := int(sc.get("retries", 0))) < 0:
            raise ValueError(f"retries of step {name!r} must be >= 0: {retries}")
        if kind is PipelineKind.STREAM and retries > 0:
            raise ValueError(f"stream pipeline step {name!r} does not support retries")

        return StepSpec(
            name=name,
            root=step_dir,
            entry=entry,
            needs=needs,
            outputs=outputs,
            inputs=inputs,
            env=_freeze_env(sc.get("env")),
            timeout=timeout,
            retries=retries,
        )

    steps = tuple(build_step(*item) for item in scanned)
    if kind is PipelineKind.STREAM:
        declared = {
            ArtifactRef(name, out)
            for name, outs in step_to_outputs.items()
            for out in outs
        }
        if unconsumed := declared - consumed_streams:
            raise ValueError(
                f"stream pipeline has unconsumed output ports: {sorted(str(r) for r in unconsumed)}"
            )
    return steps


def scan_pipeline(root: Path) -> PipelineSpec:
    if not (resolved := root.expanduser().resolve()).is_dir():
        raise FileNotFoundError(f"Pipeline directory not found: {resolved}")

    kind, name = parse_pipeline(resolved.name)
    match [
        p for n in ("pipeline.yaml", "pipeline.yml") if (p := resolved / n).is_file()
    ]:
        case []:
            cfg = None
        case [cfg]:
            pass
        case err:
            raise ValueError(
                f"Multiple pipeline configs found: {', '.join(map(str, err))}"
            )
    conf = load_yaml(cfg) if cfg else PipelineYamlConf()

    raw_desc: object = conf.get("description")
    if raw_desc is None:
        description = None
    elif not isinstance(raw_desc, str):
        raise TypeError(
            f"description must be a string, got: {type(raw_desc).__name__}"
        )
    else:
        description = raw_desc.strip() or None

    if (max_workers := int(conf.get("max_workers", 4))) < 1:
        raise ValueError(f"max_workers must be >= 1, got: {max_workers}")

    steps = _build_steps(kind, scan_steps(resolved), conf)
    graphlib.TopologicalSorter({s.name: s.needs for s in steps}).prepare()

    return PipelineSpec(
        kind=kind,
        name=name,
        root=resolved,
        steps=steps,
        description=description,
        env=_freeze_env(conf.get("env")),
        max_workers=max_workers,
        fail_fast=bool(conf.get("fail_fast", True)),
        config_path=cfg,
    )


def scan_pipelines(root: Path) -> tuple[PipelineSpec, ...]:
    if not (resolved := root.expanduser().resolve()).is_dir():
        raise FileNotFoundError(f"Search directory not found: {resolved}")

    return tuple(
        scan_pipeline(p)
        for p in sorted(
            (p for p in resolved.iterdir() if p.is_dir() and is_pipeline(p.name)),
            key=lambda p: p.name,
        )
    )
