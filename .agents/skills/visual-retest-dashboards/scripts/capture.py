"""Generate a deterministic task load and capture the Bokeh status dashboard.

This script is executed *inside* each pixi environment by ``retest.py``::

    pixi run -e <env> python scripts/capture.py --label <label> --out <png> \
        --browser-json '<json>'

Everything is stdlib-only apart from distributed/bokeh themselves. Running with
``PYTHONPATH`` pointing at a detached release-tag worktree makes ``distributed``
resolve to the tagged sources while still using a modern pixi environment.
"""

from __future__ import annotations

import argparse
import atexit
import json
import logging
import os
import shutil
import sys
import tempfile
import time
import urllib.request
from typing import Any

import browser_capture

WARMUP_COUNT = 6
BURN_COUNT = 6
STOP_ENV = "DASHBOARD_RETEST_STOP_FILE"


def burn(seconds: float, marker: str, stop_path: str) -> str:
    """Long, quiet CPU-free task. The stop file avoids blocking cluster shutdown."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not os.path.exists(stop_path):
        time.sleep(0.2)
    return marker


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--label", required=True)
    p.add_argument("--out", required=True, help="PNG output path")
    p.add_argument("--browser-json", required=True)
    p.add_argument("--width", type=int, default=1800)
    p.add_argument("--height", type=int, default=1200)
    p.add_argument("--settle", type=float, default=8.0)
    p.add_argument("--ready-timeout", type=float, default=35.0)
    p.add_argument("--task-seconds", type=float, default=90.0)
    p.add_argument(
        "--release-tag", default="", help="Release tag used as the source checkout"
    )
    return p.parse_args()


def versions() -> dict[str, Any]:
    import bokeh

    import dask

    import distributed

    return {
        "python": sys.version.split()[0],
        "python_executable": sys.executable,
        "distributed": distributed.__version__,
        "distributed_file": distributed.__file__,
        "bokeh": bokeh.__version__,
        "dask": dask.__version__,
        "PYTHONPATH": os.environ.get("PYTHONPATH"),
    }


def check_dashboard(url: str, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                body = resp.read(4096).decode("utf-8", "replace")
            if "bokeh" in body.lower() or resp.status == 200:
                return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError(f"Dashboard did not become available at {url}")


def main() -> int:
    args = parse_args()
    browser = browser_capture.Browser.from_json(args.browser_json)
    meta: dict[str, Any] = {
        "label": args.label,
        "screenshot": os.path.abspath(args.out),
        "release_tag": args.release_tag or None,
        "versions": versions(),
        "expected_task_data": {
            "completed_group": "retest-warmup",
            "running_group": "retest-burn",
            "warmup_keys": [f"retest-warmup-{i}" for i in range(WARMUP_COUNT)],
            "burn_keys": [f"retest-burn-{i}" for i in range(BURN_COUNT)],
            "long_task_seconds": args.task_seconds,
            "workers": 2,
            "threads_per_worker": 1,
            "note": (
                "At capture time all 6 retest-warmup tasks are finished and the 6 "
                "retest-burn tasks are still in flight (some processing/acquired on the two "
                "workers, the rest queued). Both task-group names and the 2-worker table "
                "must be visible on the dashboards."
            ),
        },
    }
    print(f"[capture:{args.label}] {meta['versions']}", flush=True)

    # The stop file must NOT exist before the tasks start; the tasks poll for it.
    stop_dir = tempfile.mkdtemp(prefix="dashboard-retest-stop-")
    stop_path = os.path.join(stop_dir, "stop.txt")
    os.environ[STOP_ENV] = stop_path
    atexit.register(lambda: shutil.rmtree(stop_dir, ignore_errors=True))

    from distributed import Client, LocalCluster

    client: Client | None = None
    cluster: LocalCluster | None = None
    long_futures: list[Any] = []
    try:
        cluster = LocalCluster(
            n_workers=2,
            threads_per_worker=1,
            processes=True,
            dashboard_address=":0",
            silence_logs=logging.ERROR,
        )
        client = Client(cluster)
        client.wait_for_workers(2, timeout=90)
        status_url = client.dashboard_link
        print(f"[capture:{args.label}] dashboard {status_url}", flush=True)
        base_url = (
            status_url[: -len("/status")]
            if status_url.endswith("/status")
            else status_url.rstrip("/")
        )
        workers_url = base_url + "/workers"
        check_dashboard(status_url)
        check_dashboard(workers_url)

        basename = os.path.splitext(os.path.abspath(args.out))[0]
        status_png = basename + "-status.png"
        workers_png = basename + "-workers.png"

        # 1. Several short, staggered tasks leave recognizable rectangles in
        #    the task stream and a complete bar in task progress.
        warm = [
            client.submit(
                burn,
                0.2 + 0.2 * i,
                f"warmup-{i}",
                stop_path,
                key=f"retest-warmup-{i}",
                pure=False,
            )
            for i in range(WARMUP_COUNT)
        ]
        client.gather(warm)

        # 2. Long-running tasks stay on the scheduler throughout the capture:
        #    two processing (one per worker) and four queued.
        long_futures = [
            client.submit(
                burn,
                args.task_seconds,
                f"burn-{i}",
                stop_path,
                key=f"retest-burn-{i}",
                pure=False,
            )
            for i in range(BURN_COUNT)
        ]
        time.sleep(2.0)  # let the scheduler move the first two tasks to processing

        meta["expected_task_data"]["task_states"] = {
            str(f.key): getattr(f, "status", "unknown") for f in warm + long_futures
        }
        try:
            meta["expected_task_data"]["processing_by_worker"] = {
                str(worker): [str(k) for k in keys]
                for worker, keys in client.processing().items()
            }
        except Exception as e:
            meta["expected_task_data"]["processing_error"] = f"{type(e).__name__}: {e}"
        meta["dashboard_url"] = status_url
        meta["dashboards"] = {"status": status_url, "workers": workers_url}
        print(
            f"[capture:{args.label}] task states {meta['expected_task_data']['task_states']}",
            flush=True,
        )

        common = {
            "width": args.width,
            "height": args.height,
            "settle": args.settle,
            "ready_timeout": args.ready_timeout,
        }
        meta["browser_diagnostics"] = {
            "status": browser_capture.capture(
                browser, status_url, status_png, **common
            ),
            "workers": browser_capture.capture(
                browser, workers_url, workers_png, **common
            ),
        }
        version = meta["versions"]
        source_note = (
            f" | sources: release tag {args.release_tag}"
            if args.release_tag
            else " | sources: current branch"
        )
        title = (
            f"Dashboard visual retest - {args.label} | Python {version['python']} | "
            f"Bokeh {version['bokeh']} | distributed {version['distributed']}"
            f"{source_note} | AI-generated"
        )
        sheet_diag = browser_capture.capture_contact_sheet(
            browser,
            title,
            [
                ("Status dashboard - task stream and task progress", status_png),
                ("Workers dashboard - per-worker plots", workers_png),
            ],
            args.out,
            page_width=args.width,
            page_height=args.height,
        )
        meta["browser_diagnostics"]["contact_sheet"] = sheet_diag
        meta["dashboard_screenshots"] = [status_png, workers_png]
        meta["ok"] = True
        print(
            f"[capture:{args.label}] wrote {args.out} ({sheet_diag['screenshot_bytes']} bytes)",
            flush=True,
        )
        return 0
    except Exception as e:
        meta["ok"] = False
        meta["error"] = f"{type(e).__name__}: {e}"
        print(f"[capture:{args.label}] FAILED: {meta['error']}", flush=True)
        return 1
    finally:
        # Tell the worker tasks to stop, then cancel before shutting down the cluster.
        try:
            with open(stop_path, "w") as f:
                f.write("stop")
            time.sleep(0.5)
        except OSError:
            pass

        def warn_teardown(step: str, e: Exception) -> None:
            print(
                f"[capture:{args.label}] teardown warning ({step}): {type(e).__name__}: {e}",
                file=sys.stderr,
                flush=True,
            )

        if client is not None:
            try:
                client.cancel(long_futures)
            except Exception as e:
                warn_teardown("cancel", e)
            try:
                client.close(timeout=5)
            except Exception as e:
                warn_teardown("client close", e)
        if cluster is not None:
            try:
                cluster.close(timeout=10)
            except TypeError:
                try:
                    cluster.close()
                except Exception as e:
                    warn_teardown("cluster close fallback", e)
            except Exception as e:
                warn_teardown("cluster close", e)
        json_path = os.path.abspath(args.out) + ".json"
        with open(json_path, "w") as f:
            json.dump(meta, f, indent=2, sort_keys=True)
        print(f"[capture:{args.label}] diagnostics {json_path}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
