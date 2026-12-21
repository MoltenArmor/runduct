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
    HORIZ = "-"
    JOINT = "+"


class _EdgeDir(IntFlag):
    NONE = 0
    UP = auto()
    DOWN = auto()
    LEFT = auto()
    RIGHT = auto()

    def to_glyph(self) -> _Glyph:
        if not self:
            return _Glyph.EMPTY
        has_v, has_h = (
            bool(self & (_EdgeDir.UP | _EdgeDir.DOWN)),
            bool(self & (_EdgeDir.LEFT | _EdgeDir.RIGHT)),
        )
        match has_v, has_h:
            case True, False:
                return _Glyph.VERT
            case False, True:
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

    SLOT_STEP: ClassVar[int] = 4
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

    def _build_slot_graph(
        self,
    ) -> tuple[list[set[_Slot]], list[set[tuple[_Slot, _Slot]]]]:
        name_to_layer = {
            s.name: idx for idx, layer in enumerate(self.layers) for s in layer
        }
        slot_layers = [{_Slot(s.name) for s in layer} for layer in self.layers]
        transitions: list[set[tuple[_Slot, _Slot]]] = [
            set() for _ in range(max(len(self.layers) - 1, 0))
        ]

        for dst_idx, layer in enumerate(self.layers):
            for step in layer:
                dst = _Slot(step.name)
                for dep in step.needs:
                    src_idx, cur = name_to_layer[dep], _Slot(dep)
                    for mid in range(src_idx + 1, dst_idx):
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
    ) -> tuple[int, list[list[_Slot]], list[dict[_Slot, int]]]:
        half_step, max_slots = (
            self.SLOT_STEP // 2,
            max(len(slots) for slots in slot_layers),
        )
        center, graph_width = (
            (max_slots - 1) * half_step,
            (max_slots - 1) * self.SLOT_STEP + 1,
        )

        ordered_layers: list[list[_Slot]] = []
        col_maps: list[dict[_Slot, int]] = []
        for idx, slots in enumerate(slot_layers):
            if idx == 0:
                ordered = sorted(slots, key=lambda s: (s.is_virtual, s.name))
            else:
                prev_cols = col_maps[idx - 1]
                dst_to_src_cols: defaultdict[_Slot, list[int]] = defaultdict(list)
                for src, dst in transitions[idx - 1]:
                    dst_to_src_cols[dst].append(prev_cols[src])
                ordered = sorted(
                    slots,
                    key=lambda s: (
                        sum(cols) / len(cols)
                        if (cols := dst_to_src_cols.get(s))
                        else float(center),
                        s.is_virtual,
                        s.name,
                    ),
                )
            k = len(ordered)
            col_maps.append(
                {
                    slot: center + (2 * i - (k - 1)) * half_step
                    for i, slot in enumerate(ordered)
                }
            )
            ordered_layers.append(ordered)
        return graph_width, ordered_layers, col_maps

    @staticmethod
    def _format_transition(
        edges: set[tuple[_Slot, _Slot]],
        src_cols: dict[_Slot, int],
        dst_cols: dict[_Slot, int],
        graph_width: int,
    ) -> str:
        dirs = [_EdgeDir.NONE] * graph_width
        for src, dst in edges:
            sx, dx = src_cols[src], dst_cols[dst]
            dirs[sx] |= _EdgeDir.UP
            dirs[dx] |= _EdgeDir.DOWN
            if sx != dx:
                lo, hi = (sx, dx) if sx < dx else (dx, sx)
                dirs[lo] |= _EdgeDir.RIGHT
                dirs[hi] |= _EdgeDir.LEFT
                for c in range(lo + 1, hi):
                    dirs[c] |= _EdgeDir.LEFT | _EdgeDir.RIGHT
        return "".join(d.to_glyph() for d in dirs).rstrip()

    def to_ascii(self) -> str:
        """Render the DAG as a pure-ASCII symmetric-fork vertical graph."""
        if not self.layers:
            return ""

        slot_layers, transitions = self._build_slot_graph()
        graph_width, ordered_layers, col_maps = self._assign_columns(
            slot_layers, transitions
        )
        gap = _Glyph.EMPTY * self.LABEL_GAP
        lines: list[str] = []

        for idx, (ordered, col_map) in enumerate(
            zip(ordered_layers, col_maps, strict=True)
        ):
            has_next = idx < len(transitions)
            outgoing, active_cols = (
                {src for src, _ in transitions[idx]} if has_next else set(),
                {col_map[dst] for _, dst in transitions[idx - 1]} if idx > 0 else set(),
            )
            for slot in ordered:
                if slot.is_virtual:
                    continue
                col, row = col_map[slot], [_Glyph.EMPTY] * graph_width
                for c in active_cols:
                    row[c] = _Glyph.VERT
                row[col] = _Glyph.NODE
                lines.append(f"{''.join(row)}{gap}{slot.name}")
                if slot in outgoing:
                    active_cols.add(col)
                else:
                    active_cols.discard(col)

            if has_next:
                lines.append(
                    self._format_transition(
                        transitions[idx],
                        col_map,
                        col_maps[idx + 1],
                        graph_width,
                    )
                )

        return "\n".join(lines)
