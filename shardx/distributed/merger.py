from itertools import chain

from shardx.core.scorer import top_k


def merge_results(shard_results, k):
    """Combine the best results of each shard into one list."""
    return top_k(chain.from_iterable(shard_results), k)
