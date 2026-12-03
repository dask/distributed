from __future__ import annotations

import asyncio
import logging
import sys
import sysconfig
import warnings
from collections.abc import Callable, Coroutine
from typing import Any, TypeVar

__all__ = ["logging_names"]

logging_names: dict[str | int, int | str] = {}
logging_names.update(logging._levelToName)  # type: ignore
logging_names.update(logging._nameToLevel)

LINUX = sys.platform == "linux"
MACOS = sys.platform == "darwin"
WINDOWS = sys.platform == "win32"

#: True when running on a free-threaded (PEP 703) build of CPython, i.e. one built
#: with ``--disable-gil``. Such a build can still run with the GIL enabled at runtime
#: (``PYTHON_GIL=1``); this flag describes the build rather than the runtime state,
#: as the build decides the memory allocator (mimalloc instead of pymalloc) and the
#: size of Python objects. This is the check recommended by
#: https://docs.python.org/3/howto/free-threading-python.html#identifying-free-threaded-python
FREE_THREADED = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))

_T = TypeVar("_T")

if sys.version_info >= (3, 12):
    asyncio_run = asyncio.run
elif sys.version_info >= (3, 11):

    def asyncio_run(
        main: Coroutine[Any, Any, _T],
        *,
        debug: bool = False,
        loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
    ) -> _T:
        # asyncio.run from Python 3.12
        # https://docs.python.org/3/license.html#psf-license
        with asyncio.Runner(debug=debug, loop_factory=loop_factory) as runner:
            return runner.run(main)

else:
    # modified version of asyncio.run from Python 3.10 to add loop_factory kwarg
    # https://docs.python.org/3/license.html#psf-license
    def asyncio_run(
        main: Coroutine[Any, Any, _T],
        *,
        debug: bool = False,
        loop_factory: Callable[[], asyncio.AbstractEventLoop] | None = None,
    ) -> _T:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError(
                "asyncio.run() cannot be called from a running event loop"
            )

        if not asyncio.iscoroutine(main):
            raise ValueError(f"a coroutine was expected, got {main!r}")

        if loop_factory is None:
            loop = asyncio.new_event_loop()
        else:
            loop = loop_factory()
        try:
            if loop_factory is None:
                asyncio.set_event_loop(loop)
            if debug is not None:
                loop.set_debug(debug)
            return loop.run_until_complete(main)
        finally:
            try:
                _cancel_all_tasks(loop)
                loop.run_until_complete(loop.shutdown_asyncgens())
                loop.run_until_complete(loop.shutdown_default_executor())
            finally:
                if loop_factory is None:
                    asyncio.set_event_loop(None)
                loop.close()

    def _cancel_all_tasks(loop: asyncio.AbstractEventLoop) -> None:
        to_cancel = asyncio.all_tasks(loop)
        if not to_cancel:
            return

        for task in to_cancel:
            task.cancel()

        loop.run_until_complete(asyncio.gather(*to_cancel, return_exceptions=True))

        for task in to_cancel:
            if task.cancelled():
                continue
            if task.exception() is not None:
                loop.call_exception_handler(
                    {
                        "message": "unhandled exception during asyncio.run() shutdown",
                        "exception": task.exception(),
                        "task": task,
                    }
                )


def __getattr__(name: str) -> Any:
    if name == "PeriodicCallback":
        warnings.warn(
            "distributed.compatibility.PeriodicCallback is deprecated and will be removed "
            "in a future release; use tornado.ioloop.PeriodicCallback instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        from tornado.ioloop import PeriodicCallback

        return PeriodicCallback
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
