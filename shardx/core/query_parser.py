from dataclasses import dataclass

from shardx.core.analyzer import normalize, split_words

MAX_DEPTH = 50


class QueryError(ValueError):
    pass


# A parsed query is a tree made of these nodes

@dataclass
class Term:
    term: str


@dataclass
class Phrase:
    terms: list  # (term, position) pairs


@dataclass
class Prefix:
    prefix: str


@dataclass
class And:
    parts: list


@dataclass
class Or:
    parts: list


@dataclass
class Not:
    part: object


def split_query(query):
    """Split a query into (kind, value) pairs."""
    tokens = []
    i = 0
    while i < len(query):
        ch = query[i]
        if ch.isspace():
            i += 1
        elif ch in "()":
            tokens.append((ch, ch))
            i += 1
        elif ch == '"':
            end = query.find('"', i + 1)
            if end == -1:
                raise QueryError("missing closing quote")
            tokens.append(("phrase", query[i + 1:end]))
            i = end + 1
        else:
            start = i
            while i < len(query) and not query[i].isspace() and query[i] not in '()"':
                i += 1
            word = query[start:i]
            if word in ("AND", "OR", "NOT"):
                tokens.append((word, word))
            else:
                tokens.append(("word", word))
    return tokens


def combine(node_type, parts):
    # parts can be None if they had only stop words or punctuation
    parts = [part for part in parts if part is not None]
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    return node_type(parts)


class QueryParser:
    """Each parse method handles one level of precedence.

    or_query  = and_query (OR and_query)*
    and_query = item ([AND] item)*
    item      = NOT primary | primary+      (primaries in a row mean OR)
    primary   = word | "phrase" | ( or_query )
    """

    def __init__(self, query, analyzer):
        self.tokens = split_query(query)
        self.analyzer = analyzer
        self.pos = 0
        self.depth = 0

    def peek(self):
        if self.pos < len(self.tokens):
            return self.tokens[self.pos][0]
        return None

    def parse(self):
        if not self.tokens:
            return None
        node = self.parse_or()
        if self.peek() is not None:
            raise QueryError("unexpected closing bracket")
        return node

    def parse_or(self):
        parts = [self.parse_and()]
        while self.peek() == "OR":
            self.pos += 1
            parts.append(self.parse_and())
        return combine(Or, parts)

    def parse_and(self):
        parts = [self.parse_item()]
        while self.peek() not in ("OR", ")", None):
            if self.peek() == "AND":
                self.pos += 1
            parts.append(self.parse_item())
        return combine(And, parts)

    def parse_item(self):
        if self.peek() == "NOT":
            negative = False
            while self.peek() == "NOT":
                negative = not negative
                self.pos += 1
            node = self.parse_primary()
            if negative and node is not None:
                return Not(node)
            return node

        parts = [self.parse_primary()]
        while self.peek() in ("word", "phrase", "("):
            parts.append(self.parse_primary())
        return combine(Or, parts)

    def parse_primary(self):
        if self.peek() is None:
            raise QueryError("query is incomplete")
        kind, value = self.tokens[self.pos]
        self.pos += 1

        if kind == "word" and value.endswith("*"):
            return self.make_prefix(value)
        if kind in ("word", "phrase"):
            return self.make_term(value)
        if kind == "(":
            self.depth += 1
            if self.depth > MAX_DEPTH:
                raise QueryError("too many nested brackets")
            node = self.parse_or()
            if self.peek() != ")":
                raise QueryError("missing closing bracket")
            self.pos += 1
            self.depth -= 1
            return node
        raise QueryError(f"unexpected {value}")

    def make_term(self, text):
        # use the same analyzer as the documents so the terms match
        tokens = self.analyzer.analyze(text)
        if not tokens:
            return None
        if len(tokens) == 1:
            return Term(tokens[0][0])
        # a word like well-known is also two terms, so it becomes a phrase
        return Phrase(tokens)

    def make_prefix(self, text):
        words = split_words(normalize(text))
        if len(words) != 1:
            raise QueryError(f"{text} is not a valid prefix")
        return Prefix(words[0])


def parse_query(query, analyzer):
    """Return the query tree, or None if there is nothing to search for."""
    return QueryParser(query, analyzer).parse()
