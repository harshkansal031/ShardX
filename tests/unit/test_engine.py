import pytest

from shardx.core.document import Document
from shardx.core.engine import SearchEngine


def make_engine(*texts, **settings):
    engine = SearchEngine(**settings)
    for i, text in enumerate(texts, start=1):
        engine.add(Document(str(i), text))
    return engine


def ids(results):
    return [result.doc_id for result in results]


def test_more_matches_rank_higher():
    engine = make_engine("cat dog dog", "cat cat dog", "bird bird bird")
    assert ids(engine.search("cat")) == ["2", "1"]


def test_shorter_document_ranks_higher():
    engine = make_engine("cat and many other words here", "cat")
    assert ids(engine.search("cat")) == ["2", "1"]


def test_rare_term_ranks_higher():
    engine = make_engine("common", "common", "rare", "common")
    assert ids(engine.search("common rare"))[0] == "3"


def test_document_with_both_terms_ranks_higher():
    engine = make_engine("cat x", "cat dog", "dog x")
    assert ids(engine.search("cat dog"))[0] == "2"


def test_ties_use_document_id():
    engine = make_engine("cat", "cat", "cat")
    assert ids(engine.search("cat")) == ["1", "2", "3"]
    assert ids(engine.search("cat", k=2)) == ["1", "2"]


def test_score_by_hand():
    engine = make_engine("cat cat dog", "bird", "fish bird")
    result = engine.search("cat")[0]
    assert result.score == pytest.approx(1.182369)


def test_negative_terms_do_not_score():
    engine = make_engine("cat", "dog")
    assert engine.search("NOT dog")[0].score == 0
    assert (engine.search("cat NOT dog")[0].score
            == engine.search("cat")[0].score)


def test_repeating_a_query_term_changes_nothing():
    engine = make_engine("cat dog", "dog")
    assert engine.search("cat cat cat") == engine.search("cat")


def test_prefix_score():
    engine = make_engine("category catalog", "dog")
    results = engine.search("cat*")
    assert ids(results) == ["1"]
    assert results[0].score == 1.0


def test_no_results():
    engine = make_engine("cat")
    assert engine.search("dog") == []
    assert engine.search("") == []
    assert SearchEngine().search("cat") == []


def test_invalid_k():
    with pytest.raises(ValueError):
        make_engine("cat").search("cat", k=0)


def test_result_has_document():
    engine = SearchEngine()
    engine.add(Document("1", "Hello World", {"lang": "en"}))
    result = engine.search("hello")[0]
    assert result.text == "Hello World"
    assert result.metadata == {"lang": "en"}


def test_update_and_delete():
    engine = make_engine("cat", "dog")
    engine.update(Document("1", "bird"))
    assert engine.search("cat") == []
    assert engine.get("1").text == "bird"
    assert engine.delete("1") is True
    assert engine.delete("1") is False
    assert engine.get("1") is None
    assert engine.search("bird") == []


def test_duplicate_add_keeps_old_document():
    engine = make_engine("cat")
    with pytest.raises(ValueError):
        engine.add(Document("1", "dog"))
    assert engine.get("1").text == "cat"


def test_stats_can_be_passed_in():
    engine = make_engine("cat", "dog")
    stats = {"doc_count": 1000, "total_tokens": 1000, "doc_freqs": {"cat": 1}}
    assert (engine.search("cat", stats=stats)[0].score
            > engine.search("cat")[0].score)
