import re

MAX_DEPTH = 200

_TOKEN = re.compile(r"""
    \s*(?:
      (?P<str>[bB]?(?:'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"))
    | (?P<num>[-+]?(?:nan|inf|(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?))
    | (?P<word>None|True|False|set\(\))
    | (?P<punct>[\[\](){}:,])
    )""", re.X | re.S)

_SIMPLE = {"\\": "\\", "'": "'", '"': '"', "n": "\n", "r": "\r", "t": "\t", "a": "\a", "b": "\b",
           "f": "\f", "v": "\v", "0": "\0", "\n": ""}
_ESC = re.compile(r"\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}|[0-7]{1,3}|.)", re.S)


def _unescape(body):
    def one(m):
        e = m.group(1)
        if e[0] in "xuU" and len(e) > 1:
            return chr(int(e[1:], 16))
        if e[0] in "01234567":
            return chr(int(e, 8))
        if e in _SIMPLE:
            return _SIMPLE[e]
        raise ValueError(f"escape inválido: \\{e}")
    return _ESC.sub(one, body)


def _string(tok):
    is_bytes = tok[0] in "bB"
    body = tok[2:-1] if is_bytes else tok[1:-1]
    text = _unescape(body)
    if is_bytes:
        if any(ord(c) > 255 for c in text):
            raise ValueError("byte fuera de rango")
        return text.encode("latin-1")
    return text


class _Parser:
    def __init__(self, text):
        self.text, self.pos = text, 0

    def next(self):
        m = _TOKEN.match(self.text, self.pos)
        if not m:
            raise ValueError(f"literal inválido en la posición {self.pos}")
        self.pos = m.end()
        kind = m.lastgroup
        return kind, m.group(kind)

    def peek_punct(self, ch):
        m = _TOKEN.match(self.text, self.pos)
        return bool(m and m.group("punct") == ch)

    def value(self, depth=0):
        if depth > MAX_DEPTH:
            raise ValueError("estructura demasiado anidada")
        kind, tok = self.next()
        if kind == "str":
            return _string(tok)
        if kind == "num":
            if tok.lstrip("+-") in ("nan", "inf"):
                return float(tok)
            return float(tok) if re.search(r"[.eE]", tok) else int(tok)
        if kind == "word":
            return {"None": None, "True": True, "False": False, "set()": set()}[tok]
        if tok in "([{":
            return self.collection(tok, depth)
        raise ValueError(f"token inesperado {tok!r}")

    def items(self, close, depth, pairs=False):
        out = []
        while not self.peek_punct(close):
            k = self.value(depth + 1)
            if pairs:
                if self.next() != ("punct", ":"):
                    raise ValueError("se esperaba ':'")
                out.append((k, self.value(depth + 1)))
            else:
                out.append(k)
            if self.peek_punct(","):
                self.next()
            elif not self.peek_punct(close):
                raise ValueError("se esperaba ',' o el cierre")
        self.next()
        return out

    def collection(self, opener, depth):
        if opener == "[":
            return self.items("]", depth)
        if opener == "(":
            items = self.items(")", depth)
            return tuple(items)
        # llave: dict o set
        if self.peek_punct("}"):
            self.next()
            return {}
        save = self.pos
        self.value(depth + 1)
        is_dict = self.peek_punct(":")
        self.pos = save
        if is_dict:
            return dict(self.items("}", depth, pairs=True))
        return set(self.items("}", depth))


def loads(data):
    text = data if isinstance(data, str) else bytes(data).decode("utf-8")
    p = _Parser(text)
    result = p.value()
    if p.text[p.pos:].strip():
        raise ValueError("sobran datos después del literal")
    return result
