import random

import pytest

from shardx.core.analyzer import Analyzer
from shardx.core.query_parser import parse_query
from shardx.core.result import SearchResult
from shardx.core.scorer import BM25, scoring_parts, top_k


def test_bm25_by_hand():
    bm25 = BM25(k1=1.2, b=0.75)
    # 3 documents, 1 has the term: ln(1 + 2.5 / 1.5) = ln(2.66667)
    idf = bm25.idf(3, 1)
    assert idf == pytest.approx(0.980829)
    # tf = 2, length = 3, average = 2
    # norm = 1.2 * (0.25 + 0.75 * 1.5) = 1.65
    # score = 0.980829 * 2 * 2.2 / (2 + 1.65)
    assert bm25.score(2, 3, idf, 2) == pytest.approx(1.182369)


def test_idf():
    bm25 = BM25()
    assert bm25.idf(100, 1) > bm25.idf(100, 50) > bm25.idf(100, 100) > 0


def test_term_frequency_has_a_limit():
    bm25 = BM25()
    scores = [bm25.score(tf, 10, 1, 10) for tf in (1, 2, 3, 1000)]
    assert scores == sorted(scores)
    assert scores[1] - scores[0] > scores[2] - scores[1]
    assert scores[-1] < 2.2  # can't go over idf * (k1 + 1)


def test_length_is_ignored_when_b_is_zero():
    bm25 = BM25(b=0)
    assert bm25.score(1, 5, 1, 10) == bm25.score(1, 500, 1, 10)


@pytest.mark.parametrize("k1, b", [(-1, 0.5), (1, -0.1), (1, 1.1)])
def test_invalid_parameters(k1, b):
    with pytest.raises(ValueError):
        BM25(k1, b)


def test_scoring_parts():
    node = parse_query('b a "b c" x* NOT (d OR y*)', Analyzer())
    assert scoring_parts(node) == (["b", "a", "c"], ["x"])


def test_top_k_matches_sorting():
    rng = random.Random(3)
    # only 5 different scores so there are many ties
    results = [SearchResult(str(i), rng.randrange(5)) for i in range(200)]
    rng.shuffle(results)
    expected = sorted(results, key=lambda r: (-r.score, r.doc_id))
    for k in (1, 10, 200, 500):
        assert top_k(results, k) == expected[:k]
