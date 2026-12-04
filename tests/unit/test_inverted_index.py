import random

import pytest

from shardx.core.analyzer import Analyzer
from shardx.core.document import Document
from shardx.core.inverted_index import InvertedIndex


@pytest.fixture
def index():
    index = InvertedIndex()
    index.add(Document("1", "search engine search"))
    index.add(Document("2", "storage engine"))
    return index


def test_postings(index):
    assert index.get_postings("search") == {"1": [0, 2]}
    assert index.get_postings("engine") == {"1": [1], "2": [1]}


def test_frequencies(index):
    assert index.term_frequency("search", "1") == 2
    assert index.term_frequency("search", "2") == 0
    assert index.document_frequency("engine") == 2


def test_missing_term(index):
    assert not index.has_term("banana")
    assert index.get_postings("banana") == {}
    assert index.document_frequency("banana") == 0
    # looking up a term should not add it
    assert index.stats()["term_count"] == 3


def test_stats(index):
    assert index.stats() == {
        "doc_count": 2,
        "term_count": 3,
        "total_tokens": 5,
        "average_doc_length": 2.5,
    }


def test_empty_index():
    assert InvertedIndex().stats() == {
        "doc_count": 0,
        "term_count": 0,
        "total_tokens": 0,
        "average_doc_length": 0,
    }


def test_duplicate_id(index):
    with pytest.raises(ValueError):
        index.add(Document("1", "something else"))
    # the old document should not change
    assert index.get_postings("search") == {"1": [0, 2]}
    assert not index.has_term("something")


def test_delete(index):
    assert index.delete("1") is True
    assert not index.has_term("search")
    assert index.get_postings("engine") == {"2": [1]}
    assert index.stats()["total_tokens"] == 2


def test_delete_unknown_document(index):
    assert index.delete("99") is False
    assert index.stats()["doc_count"] == 2


def test_update(index):
    index.update(Document("1", "fast engine"))
    assert not index.has_term("search")
    assert index.get_postings("fast") == {"1": [0]}
    assert index.get_postings("engine") == {"1": [1], "2": [1]}
    assert index.stats()["total_tokens"] == 4


def test_update_adds_missing_document(index):
    index.update(Document("3", "new"))
    assert index.get_postings("new") == {"3": [0]}
    assert index.stats()["doc_count"] == 3


def test_failed_update_keeps_old_document(index):
    doc = Document("1", "ok")
    doc.text = None
    with pytest.raises(TypeError):
        index.update(doc)
    assert index.get_postings("search") == {"1": [0, 2]}


def test_empty_document_is_counted(index):
    index.add(Document("3", ""))
    assert index.stats()["doc_count"] == 3
    assert index.doc_lengths["3"] == 0
    assert index.delete("3") is True


def test_stop_words_are_not_in_length():
    index = InvertedIndex(Analyzer(stop_words=["the"]))
    index.add(Document("1", "the art of the search"))
    assert index.doc_lengths["1"] == 3
    assert index.get_postings("search") == {"1": [4]}


def test_random_changes_match_fresh_index():
    rng = random.Random(42)
    words = ["a", "b", "c", "d", "e", "f", "g", "h"]
    index = InvertedIndex()
    docs = {}

    for step in range(2000):
        doc_id = str(rng.randrange(30))
        text = " ".join(rng.choices(words, k=rng.randrange(10)))
        if rng.random() < 0.4:
            assert index.delete(doc_id) == (doc_id in docs)
            docs.pop(doc_id, None)
        else:
            index.update(Document(doc_id, text))
            docs[doc_id] = text

        if step % 100 == 0 or step == 1999:
            fresh = InvertedIndex()
            for key in docs:
                fresh.add(Document(key, docs[key]))
            assert index.postings == fresh.postings
            assert index.doc_lengths == fresh.doc_lengths
            assert index.stats() == fresh.stats()

        # the sorted terms must be updated when terms come and go
        found = {key for key in docs if "a" in docs[key].split()}
        assert index.docs_with_prefix("a") == found


def test_prefix():
    index = InvertedIndex()
    for i, word in enumerate(["car", "card", "care", "cat", "dog", "ca"]):
        index.add(Document(str(i), word))
    assert index.docs_with_prefix("car") == {"0", "1", "2"}
    assert index.docs_with_prefix("ca") == {"0", "1", "2", "3", "5"}
    assert index.docs_with_prefix("z") == set()
    assert index.docs_with_prefix("a") == set()
