# pyright: standard
"""Pure topological layering and git-graph-style ASCII rendering for step DAGs."""

import graphlib
from collections import defaultdict
from dataclasses import dataclass
from typing import ClassVar, Self

from runduct_web.models import StepView


@dataclass(frozen=True, slots=True)
class TopologyLayout:
    """Topological stages of a pipeline DAG with left-aligned git-graph ASCII rendering."""

    LABEL_GAP: ClassVar[int] = 2

    layers: tuple[tuple[StepView, ...], ...]

    @classmethod
    def from_steps(cls, steps: tuple[StepView, ...]) -> Self:
        """Group pipeline steps into deterministic topological execution stages."""
        name_to_step, sorter = (
            {s.name: s for s in steps},
            graphlib.TopologicalSorter({s.name: s.needs for s in steps}),
        )
        sorter.prepare()

        layers: list[tuple[StepView, ...]] = []
        while sorter.is_active():
            ready = sorted(sorter.get_ready())
            layers.append(tuple(name_to_step[n] for n in ready))
            sorter.done(*ready)
        return cls(layers=tuple(layers))

    @staticmethod
    def _render_merge_row(
        n_lanes: int,
        src: int,
        targets: list[int],
        *,
        keep_src: bool,
        shift_right_left: bool,
    ) -> str:
        """Render a single merge row connecting `src` to one or more existing `targets`."""
        buf = [" "] * (n_lanes * 2)
        for i in range(n_lanes):
            if i == src:
                if keep_src:
                    buf[2 * i] = "|"
            elif shift_right_left and i > src:
                buf[2 * i - 1] = "/"
            else:
                buf[2 * i] = "|"

        for dst in targets:
            if dst < src:
                lo, hi = 2 * dst + 1, 2 * src - 1
                for x in range(lo, hi):
                    if buf[x] == " ":
                        buf[x] = "_"
                buf[hi] = "/"
            else:
                lo, hi = 2 * src + 1, 2 * dst - 1
                buf[lo] = "\\"
                for x in range(lo + 1, hi + 1):
                    if buf[x] == " ":
                        buf[x] = "_"
        return "".join(buf).rstrip()

    @staticmethod
    def _render_fork_row(n_lanes: int, col: int) -> str:
        """Render a single expansion row forking a new lane immediately right of `col`."""
        buf = [" "] * (n_lanes * 2 + 1)
        for i in range(n_lanes):
            if i <= col:
                buf[2 * i] = "|"
            else:
                buf[2 * i + 1] = "\\"
        buf[2 * col + 1] = "\\"
        return "".join(buf).rstrip()

    @staticmethod
    def _render_collapse_row(n_lanes: int, col: int) -> str:
        """Shift lanes to the right of a closed `col` one slot to the left."""
        buf = [" "] * (n_lanes * 2)
        for i in range(n_lanes):
            if i < col:
                buf[2 * i] = "|"
            elif i > col:
                buf[2 * i - 1] = "/"
        return "".join(buf).rstrip()

    def to_ascii(self) -> str:
        """Render the DAG as a left-aligned git-log-style vertical ASCII graph."""
        ordered = [step for layer in self.layers for step in layer]
        if not ordered:
            return ""

        order_idx = {step.name: i for i, step in enumerate(ordered)}
        children_map: defaultdict[str, list[str]] = defaultdict(list)
        for step in ordered:
            for dep in step.needs:
                children_map[dep].append(step.name)
        for kids in children_map.values():
            kids.sort(key=order_idx.__getitem__)

        lanes: list[str] = []
        lines: list[str] = []
        gap = " " * self.LABEL_GAP

        for step_idx, step in enumerate(ordered):
            if step.name in lanes:
                col = lanes.index(step.name)
            else:
                lanes.append(step.name)
                col = len(lanes) - 1

            prefix = " ".join("o" if i == col else "|" for i in range(len(lanes)))
            lines.append(f"{prefix}{gap}{step.name}")

            children = children_map.get(step.name, [])
            existing = [lanes.index(c) for c in children if c in lanes]
            fresh = [c for c in children if c not in lanes]
            n_lanes = len(lanes)

            if fresh:
                if existing:
                    lines.append(
                        self._render_merge_row(
                            n_lanes,
                            col,
                            existing,
                            keep_src=True,
                            shift_right_left=False,
                        )
                    )
                for step_num in range(len(fresh) - 1):
                    lines.append(self._render_fork_row(n_lanes + step_num, col))
                lanes[col : col + 1] = fresh
                if (
                    not existing
                    and len(fresh) == 1
                    and len(lanes) == 1
                    and step_idx + 1 < len(ordered)
                    and ordered[step_idx + 1].name == lanes[0]
                ):
                    lines.append("|")
            elif existing:
                shift_inline = all(t < col for t in existing)
                lines.append(
                    self._render_merge_row(
                        n_lanes,
                        col,
                        existing,
                        keep_src=False,
                        shift_right_left=shift_inline,
                    )
                )
                if not shift_inline and col < n_lanes - 1:
                    lines.append(self._render_collapse_row(n_lanes, col))
                lanes.pop(col)
            else:
                if col < n_lanes - 1:
                    lines.append(self._render_collapse_row(n_lanes, col))
                lanes.pop(col)

        return "\n".join(lines)
