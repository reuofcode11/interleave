"""Run workers one step at a time, so a chosen interleaving happens on every run.

A worker is a function that receives ``pause``. Each ``pause("label")`` call stops the
worker until the test lets it continue.
"""

from __future__ import annotations

import queue
import threading
import time
from collections.abc import Callable
from typing import Any

Pause = Callable[[str], None]


class Blocked(Exception):
    """The worker did not reach its next step in time, usually because it waits on a lock."""


class Worker:
    def __init__(self, name: str, target: Callable[[Pause], Any], timeout: float) -> None:
        self.name = name
        self._target = target
        self._timeout = timeout
        self._events: queue.Queue = queue.Queue()
        self._resume = threading.Semaphore(0)
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._started = False
        self._paused = False
        self._outcome: tuple[str, Any] | None = None

    def _run(self) -> None:
        try:
            self._events.put(("done", self._target(self._pause)))
        except BaseException as error:  # handed back to the test thread
            self._events.put(("error", error))

    def _pause(self, label: str) -> None:
        self._events.put(("paused", label))
        self._resume.acquire()

    def _step(self) -> tuple[str, Any]:
        """Let the worker run until it pauses or ends."""
        if self._outcome is not None:
            return self._outcome
        if not self._started:
            self._started = True
            self._thread.start()
        elif self._paused:
            self._paused = False
            self._resume.release()
        try:
            kind, value = self._events.get(timeout=self._timeout)
        except queue.Empty:
            raise Blocked(f"worker {self.name} is still running after {self._timeout}s") from None
        if kind == "paused":
            self._paused = True
        else:
            self._outcome = (kind, value)
        return kind, value

    def advance(self, is_blocked: Callable[[], bool]) -> tuple[str, Any]:
        """Like one step, but return ``("blocked", None)`` as soon as the database says it waits."""
        if self._outcome is not None:
            return self._outcome
        if not self._started:
            self._started = True
            self._thread.start()
        elif self._paused:
            self._paused = False
            self._resume.release()
        deadline = time.monotonic() + self._timeout
        while time.monotonic() < deadline:
            try:
                kind, value = self._events.get(timeout=0.002)
            except queue.Empty:
                if is_blocked():
                    return "blocked", None
                continue
            if kind == "paused":
                self._paused = True
            else:
                self._outcome = (kind, value)
            return kind, value
        raise Blocked(f"worker {self.name} neither progressed nor waits on a lock")

    def run_to(self, label: str) -> None:
        """Run until the worker pauses at ``label``."""
        while True:
            kind, value = self._step()
            if kind == "paused" and value == label:
                return
            if kind == "error":
                raise value
            if kind == "done":
                raise AssertionError(f"worker {self.name} finished without reaching {label!r}")

    def finish(self) -> Any:
        """Run to the end and return what the worker returned."""
        while True:
            kind, value = self._step()
            if kind == "done":
                return value
            if kind == "error":
                raise value


class Harness:
    """Creates workers and, on exit, lets any paused worker finish so no transaction stays open."""

    def __init__(self, timeout: float = 2.0) -> None:
        self._timeout = timeout
        self._workers: list[Worker] = []

    def worker(self, name: str, target: Callable[[Pause], Any]) -> Worker:
        worker = Worker(name, target, self._timeout)
        self._workers.append(worker)
        return worker

    def __enter__(self) -> Harness:
        return self

    def __exit__(self, *exc_info: object) -> None:
        # Two passes: a worker that waits on another's lock can only end after that one has.
        for _ in range(2):
            for worker in self._workers:
                if worker._started and worker._outcome is None:
                    try:
                        worker.finish()
                    except Exception:  # the test already has its own failure to report
                        pass
