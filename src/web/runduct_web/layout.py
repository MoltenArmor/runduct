# pyright: standard
"""Pure topological layering and ASCII rendering for step DAGs."""

import graphlib
from collections import defaultdict
from dataclasses import dataclass
from enum import IntFlag, StrEnum, auto
from typing import ClassVar, Self

from runduct_web.models import StepView


class _Glyph(StrEnum):
    EMPTY = " "
    NODE = "o"
    VERT = "|"
    BYPASS = ":"
    HORIZ = "-"
    JOINT = "+"


class _Axis(IntFlag):
    NONE = 0
    VERT = auto()
    HORIZ = auto()

    def to_glyph(self) -> _Glyph:
        match self:
            case _Axis.NONE:
                return _Glyph.EMPTY
            case _Axis.VERT:
                return _Glyph.VERT
            case _Axis.HORIZ:
                return _Glyph.HORIZ
            case _:
                return _Glyph.JOINT


@dataclass(frozen=True, slots=True)
class _Slot:
    name: str
    is_virtual: bool = False


@dataclass(frozen=True, slots=True)
class TopologyLayout:
    """Topological stages of a pipeline DAG with symmetric pure-ASCII rendering."""

    SLOT_STEP: ClassVar[int] = 8
    LABEL_GAP: ClassVar[int] = 2
    ROW_GAP: ClassVar[int] = 1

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

    def _build_slot_graph(
        self,
    ) -> tuple[list[set[_Slot]], list[set[tuple[_Slot, _Slot]]]]:
        name_to_layer, slot_layers, transitions = (
            {s.name: idx for idx, layer in enumerate(self.layers) for s in layer},
            [{_Slot(s.name) for s in layer} for layer in self.layers],
            [set[tuple[_Slot, _Slot]]() for _ in range(max(len(self.layers) - 1, 0))],
        )
        ancestors: dict[str, frozenset[str]] = {}
        for layer in self.layers:
            for step in layer:
                ancestors[step.name] = frozenset().union(
                    step.needs, *(ancestors[dep] for dep in step.needs)
                )

        for dst_idx, layer in enumerate(self.layers):
            for step in layer:
                dst = _Slot(step.name)
                for dep in step.needs:
                    if any(
                        dep in ancestors[other] for other in step.needs if other != dep
                    ):
                        continue
                    cur = _Slot(dep)
                    for mid in range(name_to_layer[dep] + 1, dst_idx):
                        nxt = _Slot(dep, is_virtual=True)
                        slot_layers[mid].add(nxt)
                        transitions[mid - 1].add((cur, nxt))
                        cur = nxt
                    transitions[dst_idx - 1].add((cur, dst))
        return slot_layers, transitions

    def _assign_columns(
        self,
        slot_layers: list[set[_Slot]],
        transitions: list[set[tuple[_Slot, _Slot]]],
    ) -> tuple[int, list[dict[_Slot, int]]]:
        tmp = max(len(slots) for slots in slot_layers) - 1
        center, graph_width = (
            tmp * (self.SLOT_STEP // 2),
            tmp * self.SLOT_STEP + 1,
        )
        del tmp

        col_maps: list[dict[_Slot, int]] = []
        for idx, slots in enumerate(slot_layers):
            dst_to_src_cols: defaultdict[_Slot, list[int]] = defaultdict(list)
            if idx > 0:
                for src, dst in transitions[idx - 1]:
                    dst_to_src_cols[dst].append(col_maps[idx - 1][src])
            tmp = sorted(
                slots,
                key=lambda s: (
                    sum(cols) / len(cols)
                    if (cols := dst_to_src_cols.get(s))
                    else float(center),
                    s.is_virtual,
                    s.name,
                ),
            )
            col_maps.append(
                {
                    slot: center + (2 * i - (len(tmp) - 1)) * (self.SLOT_STEP // 2)
                    for i, slot in enumerate(tmp)
                }
            )
            del tmp
        return graph_width, col_maps

    @staticmethod
    def _format_transition(
        edges: set[tuple[_Slot, _Slot]],
        src_cols: dict[_Slot, int],
        dst_cols: dict[_Slot, int],
        graph_width: int,
    ) -> str:
        axes, bypass_cols = [_Axis.NONE] * graph_width, set[int]()
        for src, dst in edges:
            sx, dx = src_cols[src], dst_cols[dst]
            axes[sx] |= _Axis.VERT
            axes[dx] |= _Axis.VERT
            if sx != dx:
                for c in range(min(sx, dx), max(sx, dx) + 1):
                    axes[c] |= _Axis.HORIZ
            elif dst.is_virtual:
                bypass_cols.add(sx)
        return "".join(
            _Glyph.BYPASS if a == _Axis.VERT and c in bypass_cols else a.to_glyph()
            for c, a in enumerate(axes)
        )

    @staticmethod
    def _format_rails(
        active_cols: set[int], bypass_cols: set[int], graph_width: int
    ) -> str:
        return "".join(
            _Glyph.BYPASS
            if c in bypass_cols
            else (_Glyph.VERT if c in active_cols else _Glyph.EMPTY)
            for c in range(graph_width)
        ).rstrip()

    def to_ascii(self) -> str:
        """Render the DAG as a pure-ASCII symmetric-fork vertical graph."""
        if not self.layers:
            return ""

        tmp, transitions = self._build_slot_graph()
        graph_width, col_maps = self._assign_columns(tmp, transitions)
        del tmp

        gap = _Glyph.EMPTY * self.LABEL_GAP
        lines: list[str] = [f"{_Glyph.EMPTY * graph_width}{gap}[Stage 1]"]

        for idx, col_map in enumerate(col_maps):
            has_next = idx < len(transitions)
            src_to_dsts: defaultdict[_Slot, list[_Slot]] = defaultdict(list)
            if has_next:
                for src, dst in transitions[idx]:
                    src_to_dsts[src].append(dst)
            active_cols, bypass_cols = (
                {col_map[dst] for _, dst in transitions[idx - 1]} if idx > 0 else set(),
                {col_map[dst] for _, dst in transitions[idx - 1] if dst.is_virtual}
                if idx > 0
                else set(),
            )
            real_slots = [
                (slot, col) for slot, col in col_map.items() if not slot.is_virtual
            ]
            for pos, (slot, col) in enumerate(real_slots):
                lines.append(
                    "".join(
                        _Glyph.NODE
                        if c == col
                        else (
                            _Glyph.BYPASS
                            if c in bypass_cols
                            else (_Glyph.VERT if c in active_cols else _Glyph.EMPTY)
                        )
                        for c in range(graph_width)
                    )
                    + f"{gap}{slot.name}"
                )
                if dsts := src_to_dsts.get(slot):
                    active_cols.add(col)
                    if all(d.is_virtual for d in dsts):
                        bypass_cols.add(col)
                    else:
                        bypass_cols.discard(col)
                else:
                    active_cols.discard(col)
                    bypass_cols.discard(col)
                if self.ROW_GAP and pos < len(real_slots) - 1:
                    lines.extend(
                        [self._format_rails(active_cols, bypass_cols, graph_width)]
                        * self.ROW_GAP
                    )

            if has_next:
                stage_tag, trans = (
                    f"[Stage {idx + 2}]",
                    self._format_transition(
                        transitions[idx],
                        col_map,
                        col_maps[idx + 1],
                        graph_width,
                    ),
                )
                if _Glyph.HORIZ in trans or _Glyph.JOINT in trans:
                    if self.ROW_GAP:
                        lines.extend(
                            [self._format_rails(active_cols, bypass_cols, graph_width)]
                            * self.ROW_GAP
                        )
                    lines.append(f"{trans}{gap}{stage_tag}")
                    if self.ROW_GAP:
                        lines.extend(
                            [
                                self._format_rails(
                                    {
                                        col_maps[idx + 1][dst]
                                        for _, dst in transitions[idx]
                                    },
                                    {
                                        col_maps[idx + 1][dst]
                                        for _, dst in transitions[idx]
                                        if dst.is_virtual
                                    },
                                    graph_width,
                                )
                            ]
                            * self.ROW_GAP
                        )
                else:
                    if self.ROW_GAP:
                        lines.extend([trans.rstrip()] * self.ROW_GAP)
                    lines.append(f"{trans}{gap}{stage_tag}")

        return "\n".join(lines)
