Diagnosing Performance
======================

Understanding the performance of a distributed computation can be difficult.
This is due in part to the many components of a distributed computer that may
impact performance:

1.  Compute time
2.  Memory bandwidth
3.  Network bandwidth
4.  Disk bandwidth
5.  Scheduler overhead
6.  Serialization costs

This difficulty is compounded because the information about these costs is
spread among many machines and so there is no central place to collect data to
identify performance issues.

Fortunately, Dask collects a variety of diagnostic information during
execution.  It does this both to provide performance feedback to users, but
also for its own internal scheduling decisions.  The primary place to observe
this feedback is the diagnostic dashboard.  This document describes the various
pieces of performance information available and how to access them.


Task start and stop times
-------------------------

Workers capture durations associated with tasks.  For each task that passes
through a worker we record start and stop times for each of the following:

1.  Serialization (gray)
2.  Dependency gathering from peers (red)
3.  Disk I/O to collect local data (orange)
4.  Execution times (colored by task)

The main way to observe these times is with the task stream plot on the
scheduler's ``/status`` page where the colors of the bars correspond to the
colors listed above.

.. image:: https://raw.githubusercontent.com/dask/dask-org/main/images/bokeh-task-stream.gif
   :alt: Dask task stream
   :width: 50%


Alternatively if you want to do your own diagnostics on every task event you
might want to create a :doc:`Scheduler plugin <plugins>`.  All of this
information will be available when a task transitions from processing to
memory or erred.


Listen to compute and transfer overlap
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Do transfers mainly happen between bursts of computation, or do they
overlap? You can replay the task stream as a ten-second stereo WAV. The
low tone on the left represents computation and the high tone on the
right represents transfers. The two pitches also work in mono.

Install the optional audio package on the client with
``python -m pip install 'music>=2.5,<3'``. To replace the sample records,
import :class:`distributed.get_task_stream` from ``distributed``, wrap the
computation in ``with get_task_stream() as ts:`` and call
``replay(ts.data)`` after leaving the block.

.. code-block:: python

    import music
    import numpy as np


    def replay(records):
        spans = [s for task in records for s in task["startstops"] if s["stop"] > s["start"]]
        if not spans:
            raise ValueError("No timed actions in the task stream")

        # Count time spent in each bin, including actions shorter than a bin.
        edges = np.linspace(min(s["start"] for s in spans), max(s["stop"] for s in spans), 101)
        levels = np.zeros((2, 100))
        channels = {"compute": 0, "transfer": 1}
        for s in spans:
            if s["action"] in channels:
                overlap = np.minimum(edges[1:], s["stop"]) - np.maximum(edges[:-1], s["start"])
                levels[channels[s["action"]]] += np.maximum(overlap, 0)

        # Share the scale between channels and interpolate to avoid abrupt steps.
        peak = levels.max()
        if peak:
            levels *= 0.25 / peak
        stereo = []
        for hz, level in zip((220, 660), levels, strict=True):
            tone = music.bandlimited_note(hz, duration=10)
            t = np.arange(tone.size) * 100 / tone.size
            stereo.append(tone * np.interp(t, np.arange(100) + 0.5, level))
        music.write_wav_stereo(stereo, "tasks.wav", fades_ms=10, normalize=False)


    records = [
        {"startstops": [{"action": "compute", "start": 0, "stop": 3}]},
        {"startstops": [{"action": "transfer", "start": 2, "stop": 4}]},
    ]
    replay(records)

In ``tasks.wav`` the low tone starts alone, the two overlap from about
5 to 7.5 seconds, then the high tone continues alone. Amplitude tracks
the sum of action durations in each bin, so concurrent actions add up.
Each recording has its own scale. Silence means neither action was
recorded in that interval. Disk I/O and deserialization are silent.


Statistical Profiling
---------------------

For single-threaded profiling Python users typically depend on the CProfile
module in the standard library (Dask developers recommend the `snakeviz
<https://jiffyclub.github.io/snakeviz/>`_ tool for single-threaded profiling).
Unfortunately the standard CProfile module does not work with multi-threaded or
distributed computations.

To address this Dask implements its own distributed `statistical profiler
<https://en.wikipedia.org/wiki/Profiling_(computer_programming)#Statistical_profilers>`_.
Every 10ms each worker process checks what each of its worker threads are
doing.  It captures the call stack and adds this stack to a counting data
structure.  This counting data structure is recorded and cleared every second
in order to establish a record of performance over time.

Users typically observe this data through the ``/profile`` plot on either the
worker or scheduler diagnostic dashboards.  On the scheduler page they observe
the total profile aggregated over all workers over all threads.  Clicking on
any of the bars in the profile will zoom the user into just that section, as is
typical with most profiling tools.  There is a timeline at the bottom of the
page to allow users to select different periods in time.

.. image:: https://raw.githubusercontent.com/dask/dask-org/main/images/daskboard-profile.gif
   :alt: Dask profiler
   :width: 70%

Profiles are also grouped by the task that was being run at that time.  You can
select a task name from the selection menu at the top of the page.  You can
also click on the rectangle corresponding to the task in the main task stream
plot on the ``/status`` page.

Users can also query this data directly using the :doc:`Client.profile <api>`
function.  This will deliver the raw data structure used to produce these
plots.  They can also pass a filename to save the plot as an HTML file
directly.  Note that this file will have to be served from a webserver like
``python -m http.server`` to be visible.

The 10ms and 1s parameters can be controlled by the ``profile-interval`` and
``profile-cycle-interval`` entries in the config.yaml file.


Bandwidth
---------

Dask workers track every incoming and outgoing transfer in the
``Worker.transfer_outgoing_log`` and ``Worker.transfer_incoming_log``
attributes including

1.  Total bytes transferred
2.  Compressed bytes transferred
3.  Start/stop times
4.  Keys moved
5.  Peer

These are made available to users through the ``/status`` page of the Worker's
diagnostic dashboard.  You can capture their state explicitly by running a
command on the workers:

.. code-block:: python

   client.run(lambda dask_worker: dask_worker.transfer_outgoing_log)
   client.run(lambda dask_worker: dask_worker.transfer_incoming_log)


Performance Reports
-------------------

Often when benchmarking and/or profiling, users may want to record a
particular computation or even a full workflow.  Dask can save the bokeh
dashboards as static HTML plots including the task stream, worker profiles,
bandwidth, etc. This is done wrapping a computation with the
:class:`distributed.performance_report` context manager:

.. code-block:: python

    from dask.distributed import performance_report

    with performance_report(filename="dask-report.html"):
        ## some dask computation

The following video demonstrates the ``performance_report`` context manager in greater
detail:

.. raw:: html

    <iframe width="560"
            height="315"
            src="https://www.youtube.com/embed/nTMGbkS761Q"
            frameborder="0"
            allow="autoplay; encrypted-media"
            allowfullscreen>
    </iframe>


A note about times
------------------

Different computers maintain different clocks which may not match perfectly.
To address this the Dask scheduler sends its current time in response to every
worker heartbeat.  Workers compare their local time against this time to obtain
an estimate of differences.  All times recorded in workers take this estimated
delay into account.  This helps, but still, imprecise measurements may exist.

All times are intended to be from the scheduler's perspective.


Analysing memory usage over time
--------------------------------
You may want to know how the cluster-wide memory usage evolves over time as a
computation progresses, or how two different implementations of the same algorithm
compare memory-wise.

This is done wrapping a computation with the
:class:`distributed.diagnostics.MemorySampler` context manager:

.. code-block:: python

    from distributed import Client
    from distributed.diagnostics import MemorySampler

    client = Client(...)
    ms = MemorySampler()
    with ms.sample("collection 1"):
        collection1.compute()
    with ms.sample("collection 2"):
        collection2.compute()
    ...
    ms.plot(align=True)

Sample output:

.. image:: images/memory-sampler.svg
    :alt: Sample output of the MemorySampler

.. autoclass:: distributed.diagnostics.MemorySampler
   :members:
