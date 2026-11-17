import random

import pytest

from shardx.core.analyzer import Analyzer
from shardx.core.document import Document
from shardx.core.inverted_index import InvertedIndex
from shardx.core.query_executor import execute
from shardx.core.query_parser import parse_query


def search(index, query):
    return execute(parse_query(query, index.analyzer), index)


@pytest.fixture
def index():
    index = InvertedIndex()
    index.add(Document("1", "distributed search engine"))
    index.add(Document("2", "search the engine room"))
    index.add(Document("3", "storage engineering"))
    index.add(Document("4", ""))
    return index


@pytest.mark.parametrize("query, expected", [
    ("search", {"1", "2"}),
    ("banana", set()),
    ("distributed storage", {"1", "3"}),
    ("search AND distributed", {"1"}),
    ("search AND banana", set()),
    ("search NOT distributed", {"2"}),
    ("NOT search", {"3", "4"}),
    ("NOT search AND NOT storage", {"4"}),
    ("eng*", {"1", "2", "3"}),
    ("xyz*", set()),
    ('"search engine"', {"1"}),
    ('"engine search"', set()),
    ('"search banana"', set()),
    ("(distributed OR storage) AND eng*", {"1", "3"}),
])
def test_queries(index, query, expected):
    assert search(index, query) == expected


def test_phrase_with_repeated_words():
    index = InvertedIndex()
    index.add(Document("1", "to be or not to be"))
    index.add(Document("2", "to to be"))
    assert search(index, '"to be or not to be"') == {"1"}
    assert search(index, '"to to"') == {"2"}


def test_phrase_with_stop_words():
    index = InvertedIndex(Analyzer(stop_words=["of", "the"]))
    index.add(Document("1", "the art of search"))
    index.add(Document("2", "art search"))
    assert search(index, '"art of search"') == {"1"}
    assert search(index, '"the art of search"') == {"1"}
    assert search(index, '"art search"') == {"2"}


def test_query_does_not_change_index(index):
    before = {term: dict(docs) for term, docs in index.postings.items()}
    search(index, 'search engine NOT (eng* AND "the engine")')
    assert index.postings == before


def random_query(rng, depth=0):
    """Return a random query and a function that checks one document."""
    kind = rng.choice(["term", "phrase", "prefix", "and", "or", "not"])
    if depth == 3 or kind == "term":
        word = rng.choice(["aa", "ab", "ba", "bb"])
        return word, lambda words: word in words
    if kind == "prefix":
        letter = rng.choice("ab")
        return letter + "*", lambda words: any(w[0] == letter for w in words)
    if kind == "phrase":
        x, y = rng.choices(["aa", "ab", "ba", "bb"], k=2)
        return f'"{x} {y}"', lambda words: (x, y) in zip(words, words[1:])

    left, check_left = random_query(rng, depth + 1)
    if kind == "not":
        return f"NOT ({left})", lambda words: not check_left(words)
    right, check_right = random_query(rng, depth + 1)
    if kind == "and":
        return (f"({left}) AND ({right})",
                lambda words: check_left(words) and check_right(words))
    return (f"({left}) OR ({right})",
            lambda words: check_left(words) or check_right(words))


def test_random_queries_match_simple_scan():
    rng = random.Random(7)
    index = InvertedIndex()
    docs = {}
    for i in range(60):
        docs[str(i)] = rng.choices(["aa", "ab", "ba", "bb"], k=rng.randrange(6))
        index.add(Document(str(i), " ".join(docs[str(i)])))

    for _ in range(1000):
        query, check = random_query(rng)
        expected = {doc_id for doc_id, words in docs.items() if check(words)}
        assert search(index, query) == expected, query
