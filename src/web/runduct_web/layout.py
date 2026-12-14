# pyright: standard
"""Pure topological layering for rendering step DAGs."""

import graphlib

from runduct_web.models import StepView


def layer_steps(steps: tuple[StepView, ...]) -> tuple[tuple[StepView, ...], ...]:
    """Group pipeline steps into deterministic topological execution stages."""
    name_to_step = {s.name: s for s in steps}
    sorter = graphlib.TopologicalSorter({s.name: s.needs for s in steps})
    sorter.prepare()

    layers: list[tuple[StepView, ...]] = []
    while sorter.is_active():
        ready = tuple(sorted(sorter.get_ready()))
        layers.append(tuple(name_to_step[n] for n in ready))
        sorter.done(*ready)
    return tuple(layers)
