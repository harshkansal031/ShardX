import pytest

from shardx.core.analyzer import Analyzer


def terms(text):
    return [term for term, position in Analyzer().analyze(text)]


def test_terms_and_positions():
    tokens = Analyzer().analyze("Distributed Search Engine")
    assert tokens == [("distributed", 0), ("search", 1), ("engine", 2)]


def test_repeated_terms():
    tokens = Analyzer().analyze("to be or to")
    assert tokens == [("to", 0), ("be", 1), ("or", 2), ("to", 3)]


@pytest.mark.parametrize("text, expected", [
    ("SEARCH Search search", ["search", "search", "search"]),
    ("hello, world! (test)", ["hello", "world", "test"]),
    ("don't", ["don", "t"]),
    ("snake_case well-known", ["snake", "case", "well", "known"]),
    ("Python 3.10", ["python", "3", "10"]),
    ("mp3 2024", ["mp3", "2024"]),
])
def test_splitting(text, expected):
    assert terms(text) == expected


@pytest.mark.parametrize("text", ["", "   ", "\n\t ", "!!! ... ---"])
def test_no_tokens(text):
    assert terms(text) == []


def test_same_character_in_different_forms():
    # é as one character, and as e + accent
    assert terms("caf\u00e9") == terms("cafe\u0301") == ["caf\u00e9"]


def test_accents_are_kept():
    assert terms("café") != terms("cafe")


def test_other_languages():
    assert terms("STRASSE straße") == ["strasse", "strasse"]
    assert terms("हिन्दी भाषा") == ["हिन्दी", "भाषा"]


def test_emoji_is_ignored():
    # this emoji has an invisible mark after it
    assert terms("I \u2764\ufe0f search") == ["i", "search"]


def test_stop_words_leave_gaps():
    analyzer = Analyzer(stop_words=["The", "of"])
    tokens = analyzer.analyze("the art of search")
    assert tokens == [("art", 1), ("search", 3)]


def test_same_input_gives_same_output():
    analyzer = Analyzer()
    text = "Some text, with 2 numbers and Ünïcode"
    assert analyzer.analyze(text) == analyzer.analyze(text)
