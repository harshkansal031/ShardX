from dataclasses import dataclass, field


@dataclass
class ShardInfo:
    shard_id: int
    url: str = ""
    status: str = "unknown"  # unknown, up or down
    metadata: dict = field(default_factory=dict)


class ShardRegistry:
    """Keeps track of where each shard is and if it is working."""

    def __init__(self):
        self.shards = {}

    def register(self, shard_id, url="", metadata=None):
        if shard_id in self.shards:
            raise ValueError(f"shard {shard_id} is already registered")
        self.shards[shard_id] = ShardInfo(shard_id, url, metadata=metadata or {})

    def get(self, shard_id):
        return self.shards[shard_id]

    def all(self):
        return [self.shards[shard_id] for shard_id in sorted(self.shards)]

    def set_status(self, shard_id, status):
        if status not in ("unknown", "up", "down"):
            raise ValueError(f"invalid status: {status}")
        self.shards[shard_id].status = status
