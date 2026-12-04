import time
from collections import OrderedDict


class QueryCache:
    """Keeps the most recently used results for a limited time."""

    def __init__(self, max_size=1000, max_age=30.0):
        self.max_size = max_size
        self.max_age = max_age  # in seconds
        self.items = OrderedDict()  # key -> (time added, value)
        self.hits = 0
        self.misses = 0

    def get(self, key):
        if key in self.items:
            added, value = self.items[key]
            if time.monotonic() - added < self.max_age:
                self.items.move_to_end(key)
                self.hits += 1
                return value
            del self.items[key]
        self.misses += 1
        return None

    def put(self, key, value):
        self.items[key] = (time.monotonic(), value)
        self.items.move_to_end(key)
        if len(self.items) > self.max_size:
            self.items.popitem(last=False)  # the one not used for longest

    def stats(self):
        total = self.hits + self.misses
        return {
            "size": len(self.items),
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": self.hits / total if total else 0,
        }
