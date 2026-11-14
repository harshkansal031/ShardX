import unicodedata


def normalize(text):
    # the same character can be stored in different ways in unicode,
    # NFKC converts them all to one form
    text = unicodedata.normalize("NFKC", text)
    # casefold is like lower() but also handles cases like ß -> ss
    text = text.casefold()
    # casefold can undo some of the normalization, so do it again
    return unicodedata.normalize("NFKC", text)


def split_words(text):
    words = []
    current = ""
    for ch in text:
        # marks are things like Hindi vowel signs, they belong to the
        # letter before them so they can't start a word
        is_mark = unicodedata.category(ch).startswith("M")
        if ch.isalnum() or (is_mark and current):
            current += ch
        elif current:
            words.append(current)
            current = ""
    if current:
        words.append(current)
    return words


class Analyzer:
    def __init__(self, stop_words=None):
        self.stop_words = {normalize(word) for word in stop_words or []}

    def analyze(self, text):
        """Return a list of (term, position) pairs."""
        tokens = []
        for position, word in enumerate(split_words(normalize(text))):
            # removed stop words still use up a position, otherwise phrase
            # search would think the words around them are adjacent
            if word not in self.stop_words:
                tokens.append((word, position))
        return tokens
