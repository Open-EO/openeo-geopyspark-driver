import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, List, Optional, Sequence, TypeVar, Union

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException

_log = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")


class _Skipped(Exception):
    """A call that was not started because another call failed."""


def run_bounded(
    items: Sequence[T],
    function: Callable[[T], R],
    *,
    parallelism: int,
    cancel: Optional[Callable[[T], None]] = None,
) -> List[R]:
    """
    Call ``function`` for each item, with at most ``parallelism`` calls at the same time. An item is only submitted once
    there is room for it, so the number of pending calls is bounded as well (back pressure).

    The first failure is raised, after the calls that were already running have ended: it prevents new calls from
    starting and ``cancel`` is called with every item that is still running.

    :return: the results, in the order of the items
    """
    permits = threading.BoundedSemaphore(parallelism)
    lock = threading.Lock()
    running: Dict[int, T] = {}
    failures: List[BaseException] = []
    results: List[Optional[R]] = [None] * len(items)

    def call(position: int, item: T) -> None:
        try:
            if failures:
                raise _Skipped()
            results[position] = function(item)
        except _Skipped:
            pass
        except BaseException as e:
            with lock:
                first_failure = not failures
                failures.append(e)
                others = [other for p, other in running.items() if p != position]
            if first_failure and cancel:
                for other in others:
                    try:
                        cancel(other)
                    except Exception:
                        _log.warning(f"Failed to cancel {other!r}", exc_info=True)
        finally:
            with lock:
                running.pop(position, None)
            permits.release()

    with ThreadPoolExecutor(max_workers=parallelism, thread_name_prefix="shard") as pool:
        for position, item in enumerate(items):
            permits.acquire()
            if failures:
                permits.release()
                break
            with lock:
                running[position] = item
            pool.submit(call, position, item)
        # leaving the with-block waits for the calls that are running

    if failures:
        raise failures[0]
    return results  # type: ignore[return-value]


def java_error_message(error: Union[Py4JJavaError, PySparkException]) -> str:
    # Once a SparkSession exists in this process, pyspark converts a Py4JJavaError to a PySparkException
    if isinstance(error, Py4JJavaError):
        return error.java_exception.getMessage()
    return (error.getMessage() or str(error)).split("\n\nJVM stacktrace:", 1)[0]
