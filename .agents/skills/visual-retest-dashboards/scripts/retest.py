"""Run the Bokeh dashboard visual retest across four environments.

From the repository root::

    python .agents/skills/visual-retest-dashboards/scripts/retest.py

1. Find the first usable headless browser (Chrome-like via CDP, or Firefox via BiDi).
2. For mindeps-optional, py314 and nightly, run capture.py with ``pixi run -e ...``.
3. Check out the latest release tag in a temporary detached worktree, then repeat the
   py314 run with PYTHONPATH pointing at that checkout.
4. One contact sheet per environment is written to ``distributed/``:
   ``dashboard-retest-<label>.png``. Raw status/workers PNGs, JSON diagnostics, logs,
   and this report are written alongside them. Nothing is committed or pushed.

This file and its helpers are stdlib-only. Visual inspection by the agent is still
required; the automated checks here only cover crashes, Bokeh readiness and task data.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
import browser_capture

PNG_MAGIC = browser_capture.PNG_MAGIC
ENVIRONMENTS = (
    # label, pixi environment, source override (release-tag worktree)
    ("mindeps-optional", "mindeps-optional", None),
    ("py314", "py314", None),
    ("nightly", "nightly", None),
    ("py314-release", "py314", "release"),
)


def _no_window() -> int:
    return getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0


def git(repo: Path, *args: str, check: bool = True, timeout: float = 120) -> str:
    proc = subprocess.run(
        ["git", *args],
        check=False,
        cwd=repo,
        text=True,
        capture_output=True,
        timeout=timeout,
        creationflags=_no_window(),
    )
    if check and proc.returncode:
        raise RuntimeError(
            f"git {' '.join(args)} failed ({proc.returncode}): {proc.stderr.strip()}"
        )
    return proc.stdout.strip()


def version_key(tag: str) -> tuple[int, int, int] | None:
    match = re.fullmatch(r"(\d+)\.(\d+)(?:\.(\d+))?", tag)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3) or 0)


def release_tags(repo: Path) -> list[str]:
    """Collect numeric release tags from a configured remote plus local refs."""
    tags: set[str] = set()
    remotes = git(repo, "remote", check=False).splitlines()
    remote = next((r for r in remotes if r == "upstream"), None) or (
        remotes[0] if remotes else None
    )
    if remote:
        try:
            out = git(
                repo, "ls-remote", "--tags", "--refs", remote, check=False, timeout=60
            )
            for line in out.splitlines():
                if "\trefs/tags/" not in line:
                    continue
                tag = line.split("\trefs/tags/", 1)[1]
                if version_key(tag):
                    tags.add(tag)
        except (OSError, subprocess.TimeoutExpired, RuntimeError):
            pass
    local = git(repo, "tag", "--sort=-version:refname", check=False)
    for tag in local.splitlines():
        if version_key(tag):
            tags.add(tag)
    return sorted(tags, key=lambda t: version_key(t) or (0, 0, 0), reverse=True)


def ensure_tag_local(repo: Path, tag: str) -> None:
    try:
        git(repo, "rev-parse", "--verify", f"refs/tags/{tag}")
        return
    except RuntimeError:
        pass
    remotes = git(repo, "remote", check=False).splitlines()
    remote = next((r for r in remotes if r == "upstream"), None) or remotes[0]
    git(
        repo,
        "fetch",
        "--quiet",
        remote,
        f"refs/tags/{tag}:refs/tags/{tag}",
        timeout=180,
    )


def make_release_worktree(repo: Path, tag: str) -> tuple[Path, Path]:
    tmp = Path(tempfile.mkdtemp(prefix="dashboard-retest-release-"))
    checkout = tmp / "checkout"
    try:
        git(repo, "worktree", "add", "--detach", str(checkout), tag, timeout=300)
    except Exception:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return tmp, checkout


def remove_release_worktree(repo: Path, tmp: Path) -> str | None:
    checkout = tmp / "checkout"
    try:
        git(
            repo,
            "worktree",
            "remove",
            "--force",
            str(checkout),
            check=False,
            timeout=120,
        )
    except Exception as e:
        shutil.rmtree(tmp, ignore_errors=True)
        return f"could not remove temporary worktree: {e}"
    shutil.rmtree(tmp, ignore_errors=True)
    return None


def png_ok(path: Path) -> bool:
    try:
        with path.open("rb") as f:
            return f.read(8) == PNG_MAGIC and path.stat().st_size > 1000
    except OSError:
        return False


def detect_pr(repo: Path) -> dict[str, Any] | None:
    gh = shutil.which("gh")
    if not gh:
        return None
    try:
        out = subprocess.run(
            [gh, "pr", "view", "--json", "number,url,headRefName,state"],
            check=False,
            cwd=repo,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=30,
            creationflags=_no_window(),
        )
        if out.returncode == 0:
            return json.loads(out.stdout)
    except (OSError, subprocess.TimeoutExpired, ValueError):
        pass
    return None


def run_environment(
    *,
    repo: Path,
    out_dir: Path,
    script: Path,
    browser: browser_capture.Browser,
    label: str,
    env: str,
    source: Path | None,
    release_tag: str,
    pixi: str,
    args: argparse.Namespace,
) -> dict[str, Any]:
    out = out_dir / f"dashboard-retest-{label}.png"
    log = out_dir / f"dashboard-retest-{label}.log"
    cmd = [
        pixi,
        "run",
        "-e",
        env,
        "python",
        str(script),
        "--label",
        label,
        "--out",
        str(out),
        "--browser-json",
        browser.to_json(),
        "--width",
        str(args.width),
        "--height",
        str(args.height),
        "--settle",
        str(args.settle),
        "--task-seconds",
        str(args.task_seconds),
        "--release-tag",
        release_tag,
    ]
    child_env = os.environ.copy()
    child_env.pop("PYTHONPATH", None)
    if source is not None:
        child_env["PYTHONPATH"] = str(source.resolve())

    print(f"[retest] {label}: starting (pixi env {env})", flush=True)
    stdout = ""
    returncode: int | None = None
    error: str | None = None
    try:
        proc = subprocess.run(
            cmd,
            check=False,
            cwd=repo,
            env=child_env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=args.timeout,
            creationflags=_no_window(),
        )
        stdout, returncode = proc.stdout, proc.returncode
    except subprocess.TimeoutExpired as e:
        error = f"Timed out after {args.timeout}s"
        stdout = (
            (e.stdout or b"").decode(errors="replace")
            if isinstance(e.stdout, bytes)
            else (e.stdout or "")
        )
    except OSError as e:
        error = f"{type(e).__name__}: {e}"
    with log.open("w", encoding="utf-8") as f:
        f.write("COMMAND: " + " ".join(cmd) + "\n")
        f.write(f"PYTHONPATH: {child_env.get('PYTHONPATH')}\n\n")
        f.write(stdout)

    meta_path = Path(str(out) + ".json")
    meta: dict[str, Any] | None = None
    if meta_path.is_file():
        try:
            meta = json.loads(meta_path.read_text())
        except ValueError as e:
            error = error or f"invalid diagnostics JSON: {e}"
    result = {
        "label": label,
        "pixi_environment": env,
        "command": cmd,
        "source_override": str(source) if source else None,
        "release_tag": release_tag or None,
        "screenshot": str(out),
        "log": str(log),
        "diagnostics": str(meta_path),
        "returncode": returncode,
        "error": error,
        "metadata": meta,
        "log_tail": stdout.splitlines()[-25:],
    }
    print(
        f"[retest] {label}: {'OK' if returncode == 0 and not error else 'FAILED'} -> {out}",
        flush=True,
    )
    return result


def _source_mismatch(meta: dict[str, Any], expected_source: Path) -> str | None:
    try:
        actual = Path(meta["versions"]["distributed_file"]).resolve()
    except (KeyError, TypeError, OSError):
        return "metadata is missing distributed.__file__"
    expected = expected_source.resolve()
    try:
        if expected not in actual.parents and actual != expected:
            return (
                f"distributed imported from {actual}, expected sources under {expected}"
            )
    except OSError:
        return f"cannot verify import source {actual} against {expected}"
    return None


def automated_anomalies(result: dict[str, Any], expected_source: Path) -> list[str]:
    label, anomalies = result["label"], []
    if result["returncode"] != 0 or result["error"]:
        anomalies.append(
            f"{label}: capture process failed: {result['error']} (rc={result['returncode']})"
        )
    meta = result["metadata"]
    if not isinstance(meta, dict):
        anomalies.append(f"{label}: no diagnostics JSON was produced")
        return anomalies
    if not meta.get("ok"):
        anomalies.append(f"{label}: reported failure: {meta.get('error', 'unknown')}")

    for key, path in [
        ("contact sheet", Path(result["screenshot"])),
        (
            "status",
            Path(result["screenshot"]).with_name(
                Path(result["screenshot"]).stem + "-status.png"
            ),
        ),
        (
            "workers",
            Path(result["screenshot"]).with_name(
                Path(result["screenshot"]).stem + "-workers.png"
            ),
        ),
    ]:
        if not png_ok(path):
            anomalies.append(f"{label}: missing or invalid {key} screenshot: {path}")

    diag = meta.get("browser_diagnostics", {}) or {}
    for page in ("status", "workers"):
        page_diag = diag.get(page, {}) or {}
        if page_diag.get("bokeh_ready") is not True:
            anomalies.append(
                f"{label}: {page} page Bokeh plots were not ready ({page_diag})"
            )
        errors = page_diag.get("browser_errors") or []
        if errors:
            anomalies.append(f"{label}: {page} page JavaScript errors: {errors}")

    expected = meta.get("expected_task_data", {}) or {}
    states = expected.get("task_states", {}) or {}
    finished = [
        k for k in expected.get("warmup_keys", []) if states.get(k) == "finished"
    ]
    if len(finished) != len(expected.get("warmup_keys", [])):
        anomalies.append(f"{label}: retest-warmup tasks did not all finish: {states}")
    done_states = (None, "finished", "cancelled", "error")
    in_flight = [
        k for k in expected.get("burn_keys", []) if states.get(k) not in done_states
    ]
    if not in_flight:
        anomalies.append(
            f"{label}: no retest-burn tasks were still in flight: {states}"
        )
    processing = expected.get("processing_by_worker", {}) or {}
    if not any(
        str(k).startswith("retest-burn") for keys in processing.values() for k in keys
    ):
        anomalies.append(
            f"{label}: no long-running task was processing on a worker: {processing}"
        )
    mismatch = _source_mismatch(meta, expected_source)
    if mismatch:
        anomalies.append(f"{label}: {mismatch}")
    return anomalies


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--repo",
        default=None,
        help="Repository root (default: git rev-parse --show-toplevel)",
    )
    p.add_argument(
        "--out-dir",
        default=None,
        help="Screenshot directory (default: <repo>/distributed)",
    )
    p.add_argument(
        "--tag", default=None, help="Override the latest release tag to check out"
    )
    p.add_argument(
        "--browser",
        default=None,
        help="Override browser discovery with a path or command name",
    )
    p.add_argument("--width", type=int, default=1800)
    p.add_argument("--height", type=int, default=1200)
    p.add_argument("--settle", type=float, default=8.0)
    p.add_argument("--task-seconds", type=float, default=180.0)
    p.add_argument(
        "--timeout",
        type=float,
        default=1200.0,
        help="Timeout in seconds for each pixi run",
    )
    return p.parse_args()


def main() -> int:
    args = parse_args()
    repo = Path(args.repo or ".").resolve()
    if args.repo is None:
        repo = Path(git(repo, "rev-parse", "--show-toplevel")).resolve()
    out_dir = Path(args.out_dir).resolve() if args.out_dir else repo / "distributed"
    out_dir.mkdir(parents=True, exist_ok=True)
    pixi = shutil.which("pixi")
    report: dict[str, Any] = {
        "started": dt.datetime.now().astimezone().isoformat(),
        "repo": str(repo),
        "platform": sys.platform,
        "out_dir": str(out_dir),
        "environments": [e[0] for e in ENVIRONMENTS],
        "runs": {},
        "automated_anomalies": [],
    }
    worktree_tmp: Path | None = None
    rc = 1
    try:
        if not pixi:
            raise RuntimeError("pixi is not on PATH")
        tags = release_tags(repo)
        tag = args.tag or (tags[0] if tags else None)
        if not tag:
            raise RuntimeError("No numeric release tag found; pass --tag explicitly")
        ensure_tag_local(repo, tag)
        report["release_tag"] = tag
        report["release_tag_commit"] = git(repo, "rev-parse", tag)
        report["pr"] = detect_pr(repo)

        browser = browser_capture.find_browser(args.browser)
        report["browser"] = json.loads(browser.to_json())
        print(
            f"[retest] Release baseline: {tag} ({report['release_tag_commit'][:10]})",
            flush=True,
        )
        print(f"[retest] Browser: {browser.name} ({browser.kind})", flush=True)

        worktree_tmp, release_checkout = make_release_worktree(repo, tag)
        report["release_worktree"] = str(release_checkout)
        report["release_git_describe"] = git(
            release_checkout, "describe", "--tags", "--always", check=False
        )

        capture_script = SCRIPT_DIR / "capture.py"
        results: list[dict[str, Any]] = []
        for label, env, source_kind in ENVIRONMENTS:
            source = release_checkout if source_kind == "release" else None
            result = run_environment(
                repo=repo,
                out_dir=out_dir,
                script=capture_script,
                browser=browser,
                label=label,
                env=env,
                source=source,
                release_tag=tag if source_kind == "release" else "",
                pixi=pixi,
                args=args,
            )
            expected_source = source or repo
            result["automated_anomalies"] = automated_anomalies(result, expected_source)
            results.append(result)
            report["runs"][label] = result
            report["automated_anomalies"].extend(result["automated_anomalies"])

        report["visual_inspection"] = {
            "required": True,
            "instructions": (
                "Open all four contact sheets with an image-capable read tool. Visually "
                "compare them and verify that both dashboards contain the expected task "
                "data in every environment. Automated checks are not a substitute."
            ),
            "screenshots": [r["screenshot"] for r in results],
            "expected_task_data": (
                "Status dashboard: retest-warmup 6/6 finished, retest-burn in flight "
                "(striped/queued + processing bars), non-empty task stream, Tasks "
                "Processing bars, 12 total tasks. Workers dashboard: table with 2 "
                "workers. Navbar, tabs, axes, legends and labels must render without "
                "collapsed/blank plots or JS error overlays."
            ),
        }
        rc = 1 if report["automated_anomalies"] else 0
    except Exception as e:
        report["fatal_error"] = f"{type(e).__name__}: {e}"
        report["automated_anomalies"].append(f"retest aborted: {type(e).__name__}: {e}")
    finally:
        if worktree_tmp is not None:
            cleanup_error = remove_release_worktree(repo, worktree_tmp)
            if cleanup_error:
                report["cleanup_warning"] = cleanup_error
        report["finished"] = dt.datetime.now().astimezone().isoformat()
        report_path = out_dir / "dashboard-retest-report.json"
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        print("\n" + "=" * 100, flush=True)
        if report["automated_anomalies"]:
            print("!!!  DASHBOARD VISUAL RETEST: ANOMALIES DETECTED  !!!", flush=True)
            print(
                "!!!  REVIEW EVERY SCREENSHOT BEFORE REPORTING SUCCESS !!!", flush=True
            )
            for anomaly in report["automated_anomalies"]:
                print(f"    - {anomaly}", flush=True)
        else:
            print(
                "[retest] No automated anomalies. VISUAL INSPECTION IS STILL REQUIRED.",
                flush=True,
            )
        print("[retest] Screenshots (one contact sheet per environment):", flush=True)
        for result in report["runs"].values():
            print(f"    {result['label']}: {result['screenshot']}", flush=True)
        print(f"[retest] Report: {report_path}", flush=True)
        print("=" * 100 + "\n", flush=True)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
