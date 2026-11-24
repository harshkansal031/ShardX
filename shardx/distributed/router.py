from shardx.utils.hashing import stable_hash


class ShardRouter:
    def __init__(self, shard_count):
        if shard_count < 1:
            raise ValueError("there must be at least 1 shard")
        self.shard_count = shard_count

    def route(self, doc_id):
        """Return the id of the shard that owns this document."""
        return stable_hash(doc_id) % self.shard_count
