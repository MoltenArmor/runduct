# pyright: standard
"""Pipeline directory scanning, configuration loading, and topology validation.

Conventions:
- Pipeline directories follow `<type>@<name>` (parsed via `.partition("@")`).
- Every subdirectory not starting with `.` or `_` is a step containing an
  executable `run` entrypoint.
- `pipeline.yaml` is optional:
  - `simple`: defaults to lexicographical sequential control flow
  - `artifact`: defaults to lexicographical `default` artifact chaining (`RUNDUCT_OUT` -> `RUNDUCT_IN`)
  - `stream`: defaults to lexicographical anonymous pipes (`stdout` -> `stdin`)
"""

import graphlib
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import TypedDict, cast

from runduct.models import (
    EnvItem,
    PipelineKind,
    PipelineSpec,
    PortRef,
    StepSpec,
)


class StepYamlConf(TypedDict, total=False):
    needs: list[str]
    outputs: list[str]
    inputs: dict[str, str]
    timeout: int | float | None
    retries: int


class PipelineYamlConf(TypedDict, total=False):
    description: str
    max_workers: int
    concurrency: int | None
    history: int | None
    fail_fast: bool
    timeout: int | float | None
    retries: int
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


def _parse_env(raw: object) -> tuple[EnvItem, ...]:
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

    try:
        with open(path, encoding="utf-8") as fp:
            if (raw := yaml.safe_load(fp)) is None:
                return {}
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise TypeError(f"Top-level config must be a mapping: {path}")
    return cast(PipelineYamlConf, cast(object, raw))


def scan_steps(root: Path) -> tuple[tuple[str, Path, Path], ...]:
    if not (
        dirs := sorted(
            (
                p
                for p in root.iterdir()
                if p.is_dir() and not p.name.startswith((".", "_"))
            ),
            key=lambda p: p.name,
        )
    ):
        raise ValueError(f"No step subdirectories found in pipeline directory: {root}")

    for d in dirs:
        if not (entry := d / "run").is_file():
            raise FileNotFoundError(f"Step {d.name!r} is missing entrypoint: {entry}")
        if not os.access(entry, os.X_OK):
            raise PermissionError(
                f"Entrypoint for step {d.name!r} is not executable (run chmod +x): {entry}"
            )
    return tuple((d.name, d, d / "run") for d in dirs)


def _parse_positive_int(raw: object, field: str) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise TypeError(f"{field} must be an integer, got: {type(raw).__name__}")
    if raw < 1:
        raise ValueError(f"{field} must be >= 1, got: {raw}")
    return raw


def _parse_fail_fast(raw: object) -> bool:
    if raw is None:
        return True
    if not isinstance(raw, bool):
        raise TypeError(f"fail_fast must be a boolean, got: {type(raw).__name__}")
    return raw


def _parse_timeout(raw: object, label: str) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise TypeError(
            f"timeout of {label} must be a number, got: {type(raw).__name__}"
        )
    if (timeout := float(raw)) <= 0:
        raise ValueError(f"timeout of {label} must be > 0: {timeout}")
    return timeout


def _parse_retries(raw: object, kind: PipelineKind, label: str) -> int:
    if raw is None:
        return 0
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise TypeError(
            f"retries of {label} must be an integer, got: {type(raw).__name__}"
        )
    if raw < 0:
        raise ValueError(f"retries of {label} must be >= 0: {raw}")
    if kind is PipelineKind.STREAM and raw > 0:
        raise ValueError(f"stream pipeline {label} does not support retries")
    return raw


def _build_steps(
    kind: PipelineKind,
    scanned: tuple[tuple[str, Path, Path], ...],
    conf: PipelineYamlConf,
    *,
    default_timeout: float | None = None,
    default_retries: int = 0,
) -> tuple[StepSpec, ...]:
    if (raw_steps := conf.get("steps")) is None:
        return tuple(
            StepSpec(
                name=name,
                root=step_dir,
                entry=entry,
                needs=(scanned[idx - 1][0],) if idx > 0 else (),
                outputs=(
                    ("default",)
                    if kind is PipelineKind.ARTIFACT
                    or (kind is PipelineKind.STREAM and idx < len(scanned) - 1)
                    else ()
                ),
                inputs=(
                    {"default": PortRef(scanned[idx - 1][0], "default")}
                    if kind in (PipelineKind.ARTIFACT, PipelineKind.STREAM) and idx > 0
                    else {}
                ),
                timeout=default_timeout,
                retries=default_retries,
            )
            for idx, (name, step_dir, entry) in enumerate(scanned)
        )

    known = {name for name, _, _ in scanned}
    if unknown := raw_steps.keys() - known:
        raise ValueError(f"pipeline.yaml references unknown steps: {sorted(unknown)}")

    # Pre-collect declared output ports to validate downstream input references.
    step_to_outputs = {
        name: (
            tuple(_assert_port(name, "output", str(out)) for out in raw_outputs)
            if (sc := raw_steps.get(name)) is not None
            and (raw_outputs := sc.get("outputs")) is not None
            else ()
        )
        for name, _, _ in scanned
    }
    consumed_streams: set[PortRef] = set()

    def build_step(name: str, step_dir: Path, entry: Path) -> StepSpec:
        if (sc := raw_steps.get(name)) is None:
            return StepSpec(
                name=name,
                root=step_dir,
                entry=entry,
                timeout=default_timeout,
                retries=default_retries,
            )

        if "env" in sc:
            raise ValueError(
                f"Step {name!r} does not support 'env'; declare 'env' at pipeline level"
            )

        outputs, raw_inputs = step_to_outputs[name], sc.get("inputs")

        if kind is PipelineKind.SIMPLE and (outputs or raw_inputs):
            raise ValueError(
                f"simple pipeline step {name!r} does not support inputs/outputs; use artifact@<name>"
            )

        inputs: dict[str, PortRef] = (
            {
                _assert_port(name, "input", str(port)): PortRef.from_str(str(ref))
                for port, ref in raw_inputs.items()
            }
            if raw_inputs is not None
            else {}
        )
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

        explicit_needs = raw_needs if (raw_needs := sc.get("needs")) is not None else ()
        if kind is PipelineKind.STREAM and explicit_needs:
            raise ValueError(
                f"stream pipeline step {name!r} does not support explicit needs; declare channels via inputs/outputs"
            )
        if missing := set(explicit_needs) - known:
            raise ValueError(
                f"needs of step {name!r} references unknown steps: {sorted(missing)}"
            )
        # Consuming an artifact/stream implicitly adds a dependency (preserving order).
        return StepSpec(
            name=name,
            root=step_dir,
            entry=entry,
            needs=tuple(
                dict.fromkeys((*explicit_needs, *(ref.step for ref in inputs.values())))
            ),
            outputs=outputs,
            inputs=inputs,
            timeout=(
                _parse_timeout(sc["timeout"], f"step {name!r}")
                if "timeout" in sc
                else default_timeout
            ),
            retries=(
                _parse_retries(sc["retries"], kind, f"step {name!r}")
                if "retries" in sc
                else default_retries
            ),
        )

    steps = tuple(build_step(*item) for item in scanned)
    if kind is PipelineKind.STREAM and (
        unconsumed := {
            PortRef(name, out) for name, outs in step_to_outputs.items() for out in outs
        }
        - consumed_streams
    ):
        raise ValueError(
            f"stream pipeline has unconsumed output ports: {sorted(str(r) for r in unconsumed)}"
        )
    return steps


def scan_pipeline(root: Path) -> PipelineSpec:
    if not (resolved := root.expanduser().resolve()).is_dir():
        raise FileNotFoundError(f"Pipeline directory not found: {resolved}")

    kind, name = parse_pipeline(resolved.name)
    match sorted(
        (
            p
            for p in resolved.iterdir()
            if p.name.lower() in ("pipeline.yaml", "pipeline.yml") and p.is_file()
        ),
        key=lambda p: p.name,
    ):
        case []:
            config_path = None
        case [config_path]:
            pass
        case err:
            raise ValueError(
                f"Multiple pipeline configs found: {', '.join(map(str, err))}"
            )
    conf = load_yaml(config_path) if config_path is not None else PipelineYamlConf()

    tmp: object = conf.get("description")
    if tmp is None:
        description = None
    elif not isinstance(tmp, str):
        raise TypeError(f"description must be a string, got: {type(tmp).__name__}")
    else:
        description = tmp.strip() or None
    del tmp

    max_workers, concurrency, history, fail_fast = (
        mw
        if (mw := _parse_positive_int(conf.get("max_workers"), "max_workers"))
        is not None
        else 4,
        _parse_positive_int(conf.get("concurrency"), "concurrency"),
        _parse_positive_int(conf.get("history"), "history"),
        _parse_fail_fast(conf.get("fail_fast")),
    )
    default_timeout, default_retries = (
        _parse_timeout(conf.get("timeout"), f"pipeline {name!r}"),
        _parse_retries(conf.get("retries"), kind, f"pipeline {name!r}"),
    )

    steps = _build_steps(
        kind,
        scan_steps(resolved),
        conf,
        default_timeout=default_timeout,
        default_retries=default_retries,
    )
    graphlib.TopologicalSorter({s.name: s.needs for s in steps}).prepare()

    return PipelineSpec(
        kind=kind,
        name=name,
        root=resolved,
        steps=steps,
        description=description,
        env=_parse_env(conf.get("env")),
        max_workers=max_workers,
        concurrency=concurrency,
        history=history,
        fail_fast=fail_fast,
        timeout=default_timeout,
        retries=default_retries,
        config_path=config_path,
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
