import pytest

from shardx.core.analyzer import Analyzer
from shardx.core.query_parser import (
    And, Not, Or, Phrase, Prefix, QueryError, Term, parse_query)

A, B, C, D = Term("a"), Term("b"), Term("c"), Term("d")


def parse(query):
    return parse_query(query, Analyzer())


@pytest.mark.parametrize("query, expected", [
    ("Search", Term("search")),
    ("a b", Or([A, B])),
    ("a OR b", Or([A, B])),
    ("a AND b", And([A, B])),
    ("NOT a", Not(A)),
    ("a NOT b", And([A, Not(B)])),
    ("a AND NOT b", And([A, Not(B)])),
    ("NOT NOT a", A),
    ("eng*", Prefix("eng")),
    ("ENG*", Prefix("eng")),
    ('"a b"', Phrase([("a", 0), ("b", 1)])),
    ('"a"', A),
    ("well-known", Phrase([("well", 0), ("known", 1)])),
])
def test_basic_queries(query, expected):
    assert parse(query) == expected


@pytest.mark.parametrize("query, expected", [
    ("a OR b AND c", Or([A, And([B, C])])),
    ("(a OR b) AND c", And([Or([A, B]), C])),
    ("NOT a AND b", And([Not(A), B])),
    ("a b NOT c", And([Or([A, B]), Not(C)])),
    ("a b AND c", And([Or([A, B]), C])),
    ("a OR b NOT c", Or([A, And([B, Not(C)])])),
    ("NOT (a OR b)", Not(Or([A, B]))),
    ("((a))", A),
    ("(a)(b)", Or([A, B])),
])
def test_precedence(query, expected):
    assert parse(query) == expected


def test_lowercase_operators_are_words():
    assert parse("a and b") == Or([A, Term("and"), B])
    assert parse('"AND"') == Term("and")


@pytest.mark.parametrize("query", ["", "   ", "!!!", '""', "NOT !!!"])
def test_nothing_to_search(query):
    assert parse(query) is None


def test_stop_words_are_dropped():
    analyzer = Analyzer(stop_words=["the", "of"])
    assert parse_query("the AND a", analyzer) == A
    assert parse_query("the", analyzer) is None
    assert parse_query('"a of b"', analyzer) == Phrase([("a", 0), ("b", 2)])


@pytest.mark.parametrize("query", [
    '"a b', "(a", "a)", "()", ")", "a AND", "AND a", "a OR", "OR", "NOT",
    "a AND OR b", "a OR OR b", "*", "a-b*", "(" * 5000 + "a" + ")" * 5000,
])
def test_malformed_queries(query):
    with pytest.raises(QueryError):
        parse(query)


def test_long_query():
    assert len(parse(" AND ".join(["a"] * 5000)).parts) == 5000
    assert parse("NOT " * 5000 + "a") == A
