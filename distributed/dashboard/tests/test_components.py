from __future__ import annotations

import pytest

pytest.importorskip("bokeh")

import sys
from typing import Literal

from bokeh.models import Axis, ColumnDataSource, Model, Plot
from bokeh.plotting import figure

from distributed.dashboard.components.scheduler import _set_axis_properties
from distributed.dashboard.components.shared import (
    Processing,
    ProfilePlot,
    ProfileTimePlot,
)
from distributed.dashboard.utils import BOKEH_GE_400
from distributed.utils_test import gen_cluster, slowinc


@pytest.mark.parametrize("Component", [Processing])
def test_basic(Component):
    c = Component()
    assert isinstance(c.source, ColumnDataSource)
    assert isinstance(c.root, Model)


def _axes(plot: Plot, dimension: Literal["x", "y"]) -> list[Axis]:
    if BOKEH_GE_400:
        return list(getattr(plot, f"{dimension}axes"))
    return list(getattr(plot, f"{dimension}axis"))


@pytest.mark.parametrize("dimension", ["x", "y"])
def test_set_axis_properties(dimension: Literal["x", "y"]) -> None:
    plot = figure()
    _set_axis_properties(plot, dimension, major_label_text_alpha=0.5)

    axes = _axes(plot, dimension)
    assert axes
    assert all(axis.major_label_text_alpha == 0.5 for axis in axes)

    other: Literal["x", "y"] = "y" if dimension == "x" else "x"
    assert all(axis.major_label_text_alpha != 0.5 for axis in _axes(plot, other))


def test_set_axis_properties_missing_axis() -> None:
    # Bokeh 4 raises LookupError on ``plot.yaxis`` when the plot has no y axis.
    # The helper must silently do nothing, like Bokeh 3 does for an empty
    # splattable list.
    plot = figure(y_axis_location=None)
    _set_axis_properties(plot, "y", major_label_text_alpha=0.5)


@pytest.mark.skipif(sys.version_info.minor == 11, reason="Profiler disabled")
@gen_cluster(
    client=True,
    clean_kwargs={"threads": False},
    config={"distributed.worker.profile.enabled": True},
)
async def test_profile_plot(c, s, a, b):
    p = ProfilePlot()
    assert not p.source.data["left"]
    while not len(p.source.data["left"]):
        await c.submit(slowinc, 1, pure=False, delay=0.1)
        p.update(a.profile_recent)


@pytest.mark.skipif(sys.version_info.minor == 11, reason="Profiler disabled")
@gen_cluster(
    client=True,
    clean_kwargs={"threads": False},
    config={
        "distributed.worker.profile.enabled": True,
        "distributed.worker.profile.interval": "10ms",
        "distributed.worker.profile.cycle": "50ms",
    },
)
async def test_profile_time_plot(c, s, a, b):
    from bokeh.io import curdoc

    sp = ProfileTimePlot(s, doc=curdoc())
    assert "disabled" not in sp.subtitle.text
    sp.trigger_update()

    ap = ProfileTimePlot(a, doc=curdoc())
    assert "disabled" not in sp.subtitle.text
    ap.trigger_update()

    assert len(sp.source.data["left"]) == 0
    assert len(ap.source.data["left"]) == 0

    await c.gather(c.map(slowinc, range(10), delay=0.05))

    ap.trigger_update()
    sp.trigger_update()


@gen_cluster(
    client=True,
    clean_kwargs={"threads": False},
    config={
        "distributed.worker.profile.enabled": False,
        "distributed.worker.profile.interval": "10ms",
        "distributed.worker.profile.cycle": "50ms",
    },
)
async def test_profile_time_plot_disabled(c, s, a, b):
    from bokeh.io import curdoc

    sp = ProfileTimePlot(s, doc=curdoc())
    assert "disabled" in sp.subtitle.text
    sp.trigger_update()

    ap = ProfileTimePlot(a, doc=curdoc())
    assert "disabled" in sp.subtitle.text
    ap.trigger_update()

    assert len(sp.source.data["left"]) == 0
    assert len(ap.source.data["left"]) == 0
