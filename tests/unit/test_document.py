import pytest

from shardx.core.document import Document


def test_create_document():
    doc = Document("1", "hello world", {"author": "Sam"})
    assert doc.doc_id == "1"
    assert doc.text == "hello world"
    assert doc.metadata == {"author": "Sam"}


def test_empty_text_is_allowed():
    assert Document("1", "").text == ""


def test_metadata_is_not_shared():
    a = Document("1", "x")
    b = Document("2", "y")
    a.metadata["lang"] = "en"
    assert b.metadata == {}


@pytest.mark.parametrize("doc_id", ["", "   "])
def test_empty_id(doc_id):
    with pytest.raises(ValueError):
        Document(doc_id, "text")


def test_wrong_types():
    with pytest.raises(TypeError):
        Document(1, "text")
    with pytest.raises(TypeError):
        Document("1", None)
    with pytest.raises(TypeError):
        Document("1", "text", ["not", "a", "dict"])
