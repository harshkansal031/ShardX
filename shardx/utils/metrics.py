import math
import time
from collections import deque
from contextlib import contextmanager


def percentile(values, percent):
    """Return the value that this percent of the values is at or below."""
    if not values:
        return 0
    ordered = sorted(values)
    return ordered[max(math.ceil(len(ordered) * percent / 100) - 1, 0)]


class Metrics:
    """Counts operations and remembers how long the last ones took."""

    def __init__(self, keep=1000):
        self.keep = keep
        self.counts = {}
        self.errors = {}
        self.times = {}

    @contextmanager
    def measure(self, name):
        self.counts[name] = self.counts.get(name, 0) + 1
        self.errors.setdefault(name, 0)
        start = time.perf_counter()
        try:
            yield
        except Exception:
            self.errors[name] += 1
            raise
        finally:
            times = self.times.setdefault(name, deque(maxlen=self.keep))
            times.append(time.perf_counter() - start)

    def summary(self):
        result = {}
        for name, times in self.times.items():
            result[name] = {
                "count": self.counts[name],
                "errors": self.errors[name],
                "p50_ms": percentile(times, 50) * 1000,
                "p95_ms": percentile(times, 95) * 1000,
                "p99_ms": percentile(times, 99) * 1000,
            }
        return result
