from __future__ import annotations

import contextlib
import gc
import itertools
import random
import re

import pytest

import distributed.gc
from distributed.gc import (
    FractionalTimer,
    GCDiagnosis,
    ThrottledGC,
    disable_gc_diagnosis,
)
from distributed.metrics import thread_time
from distributed.utils_test import captured_logger, run_for


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class FakeGC:
    def __init__(self, clock: FakeClock, duration: float = 0.0):
        self.clock = clock
        self.duration = duration
        self.calls = 0

    def collect(self):
        self.calls += 1
        self.clock.now += self.duration


class FakeLogger:
    def __init__(self):
        self.records = []

    def _log(self, level, msg, *args):
        self.records.append((level, msg % args if args else msg))

    def debug(self, msg, *args):
        self._log("DEBUG", msg, *args)

    def warning(self, msg, *args):
        self._log("WARNING", msg, *args)


def make_throttled_gc(
    monkeypatch, *, max_in_gc_frac=0.1, warn_if_longer=1.0, gc_duration=0.0
):
    clock = FakeClock()
    fake_gc = FakeGC(clock, gc_duration)
    monkeypatch.setattr(distributed.gc, "monotonic", clock)
    monkeypatch.setattr(distributed.gc, "gc", fake_gc)
    tgc = ThrottledGC(max_in_gc_frac=max_in_gc_frac, warn_if_longer=warn_if_longer)
    return tgc, clock, fake_gc


@pytest.mark.parametrize("max_in_gc_frac", [0, -0.1, 1.1])
def test_throttled_gc_invalid_max_in_gc_frac(monkeypatch, max_in_gc_frac):
    with pytest.raises(AssertionError):
        make_throttled_gc(monkeypatch, max_in_gc_frac=max_in_gc_frac)


@pytest.mark.parametrize("max_in_gc_frac", [0.1, 0.5, 1.0])
def test_throttled_gc_collect_and_throttle(monkeypatch, max_in_gc_frac):
    gc_duration = 0.5
    tgc, clock, fake_gc = make_throttled_gc(
        monkeypatch, max_in_gc_frac=max_in_gc_frac, gc_duration=gc_duration
    )

    clock.now = 1.0
    tgc.collect()
    assert fake_gc.calls == 1
    assert tgc._last_collect == 1.0
    assert tgc._last_gc_duration == gc_duration

    # After collecting, the current time includes the duration of gc.collect()
    next_collect = gc_duration / max_in_gc_frac
    assert clock.now == 1.0 + gc_duration

    # Not enough time elapsed: gc is throttled and state is unchanged
    clock.now = 1.0 + next_collect - 0.01
    tgc.collect()
    assert fake_gc.calls == 1
    assert tgc._last_collect == 1.0
    assert tgc._last_gc_duration == gc_duration

    # Exactly at the threshold, collection is still throttled (strict inequality)
    clock.now = 1.0 + next_collect
    tgc.collect()
    assert fake_gc.calls == 1

    # Once past the threshold, gc.collect() is invoked again
    clock.now = 1.0 + next_collect + 0.01
    tgc.collect()
    assert fake_gc.calls == 2
    assert tgc._last_collect == pytest.approx(1.0 + next_collect + 0.01)
    assert tgc._last_gc_duration == pytest.approx(gc_duration)


def test_throttled_gc_threshold_updates_after_each_collection(monkeypatch):
    tgc, clock, fake_gc = make_throttled_gc(
        monkeypatch, max_in_gc_frac=0.25, gc_duration=0.5
    )
    clock.now = 1.0
    tgc.collect()
    assert fake_gc.calls == 1
    # Next collection requires elapsed > 0.5 / 0.25 = 2.0s
    clock.now = 3.01
    fake_gc.duration = 1.0
    tgc.collect()
    assert fake_gc.calls == 2
    assert tgc._last_collect == 3.01
    assert tgc._last_gc_duration == 1.0

    # The longer GC raised the threshold to 1.0 / 0.25 = 4.0s
    clock.now = 7.0
    tgc.collect()
    assert fake_gc.calls == 2
    clock.now = 7.02
    tgc.collect()
    assert fake_gc.calls == 3


def test_throttled_gc_warn_if_longer(monkeypatch):
    tgc, clock, fake_gc = make_throttled_gc(
        monkeypatch, gc_duration=1.0, warn_if_longer=1.0
    )
    fake_logger = FakeLogger()
    monkeypatch.setattr(distributed.gc, "logger", fake_logger)

    clock.now = 10.0
    tgc.collect()
    records = [
        rec for rec in fake_logger.records if rec[1].startswith("gc.collect() took")
    ]
    assert records == [("DEBUG", "gc.collect() took 1.000s")]

    fake_logger.records.clear()
    clock.now = 30.0
    fake_gc.duration = 1.5
    tgc.collect()
    records = [
        rec for rec in fake_logger.records if rec[1].startswith("gc.collect() took")
    ]
    assert records == [("WARNING", "gc.collect() took 1.500s")]


def test_throttled_gc_non_monotonic_clock(monkeypatch):
    tgc, clock, fake_gc = make_throttled_gc(monkeypatch)
    clock.now = -1.0
    with pytest.raises(AssertionError, match="monotonic clock is non-monotonic"):
        tgc.collect()
    assert fake_gc.calls == 0

    tgc, clock, fake_gc = make_throttled_gc(monkeypatch, gc_duration=-0.1)
    clock.now = 1.0
    with pytest.raises(AssertionError, match="monotonic clock is non-monotonic"):
        tgc.collect()
    assert fake_gc.calls == 1


class RandomTimer:
    """
    A mock timer producing random (but monotonic) values.
    """

    def __init__(self):
        self.last = 0.0
        self.timings = []
        self.durations = ([], [])
        self.i_durations = itertools.cycle((0, 1))
        self.random = random.Random(42)

    def __call__(self):
        dt = self.random.expovariate(1.0)
        self.last += dt
        self.timings.append(self.last)
        self.durations[next(self.i_durations)].append(dt)
        return self.last


def test_fractional_timer():
    N = 10

    def check_fraction(timer, ft):
        # The running fraction should be approximately equal to the
        # sum of last N "measurement" intervals over the sum of last
        # 2N intervals (not 2N - 1 or 2N + 1)
        actual = ft.running_fraction
        expected = sum(timer.durations[1][-N:]) / (
            sum(timer.durations[0][-N:] + timer.durations[1][-N:])
        )
        assert actual == pytest.approx(expected)

    timer = RandomTimer()
    ft = FractionalTimer(n_samples=N, timer=timer)
    assert ft.duration_total == 0
    for _ in range(N):
        ft.start_timing()
        ft.stop_timing()
    expected_total = sum(ft._durations)
    assert ft.duration_total == pytest.approx(expected_total / ft.MULT)
    assert len(timer.timings) == N * 2
    assert ft.running_fraction is None
    assert ft.duration_total > 0

    ft.start_timing()
    ft.stop_timing()
    expected_total += ft._durations[-1]
    assert ft.duration_total == pytest.approx(expected_total / ft.MULT)
    assert len(timer.timings) == (N + 1) * 2
    assert ft.running_fraction is not None
    check_fraction(timer, ft)

    for _ in range(N * 10):
        ft.start_timing()
        ft.stop_timing()
        check_fraction(timer, ft)


@contextlib.contextmanager
def enable_gc_diagnosis_and_log(diag, level="INFO"):
    disable_gc_diagnosis(force=True)  # just in case
    if gc.callbacks:
        print("Unexpected gc.callbacks", gc.callbacks)

    with captured_logger("distributed.gc", level=level, propagate=False) as sio:
        gc.disable()
        gc.collect()  # drain any leftover from previous tests
        diag.enable()
        try:
            yield sio
        finally:
            diag.disable()
            gc.enable()


def test_gc_diagnosis_cpu_time():
    diag = GCDiagnosis(info_over_frac=0.75)
    diag.N_SAMPLES = 3  # shorten tests

    with enable_gc_diagnosis_and_log(diag, level="INFO") as sio:
        # Spend some CPU time doing only full GCs
        for _ in range(diag.N_SAMPLES):
            gc.collect()
        assert not sio.getvalue()
        gc.collect()
        gc.collect()

    lines = sio.getvalue().splitlines()
    assert len(lines) == 1
    # Between 80% and 100%
    assert re.match(
        r"full garbage collections took (100|[89][0-9])% " r"CPU time recently",
        lines[0],
    )

    with enable_gc_diagnosis_and_log(diag, level="INFO") as sio:
        # Spend half the CPU time doing full GCs
        for _ in range(diag.N_SAMPLES + 1):
            t1 = thread_time()
            gc.collect()
            dt = thread_time() - t1
            run_for(dt, timer=thread_time)

    # Less than 75% so nothing printed
    assert not sio.getvalue()


@pytest.mark.xfail(reason="flaky and re-fails on rerun")
def test_gc_diagnosis_rss_win():
    diag = GCDiagnosis(info_over_rss_win=10e6)

    def make_refcycle(nbytes):
        l = [b"x" * nbytes]
        l.append(l)

    with enable_gc_diagnosis_and_log(diag) as sio:
        make_refcycle(100 * 1024)
        gc.collect()
        # Too small, nothing printed
        assert not sio.getvalue()

        # NOTE: need to allocate a very large value to make sure RSS
        # really shrinks (depending on the system memory allocator,
        # "small" memory deallocations may keep the memory in the pool)
        make_refcycle(200 * 1024 * 1024)
        gc.collect()
        lines = sio.getvalue().splitlines()
        assert len(lines) == 1
        # Several MB released, and at least 1 reference cycle
        assert re.match(
            r"full garbage collection released [\d\.]+ MB "
            r"from [1-9]\d* reference cycles",
            lines[0],
        )
