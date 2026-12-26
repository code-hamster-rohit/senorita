"""Conditions and changes written as Python, in a t-string (M7 design, step 7b).

::

    products.find(t"price < {limit} and 'office' in tags")
    products.update_many(t"stock == 0", t"price *= 0.5; reduced = True")

Python's own parser reads the text, and nothing in it is ever run: only what
this module knows may stand there. The result is the condition that ``F`` would
build, or updates as dicts. The rest of the library sees no difference.

What stands in braces arrives apart from the text, and becomes a ``Literal``: a
value from outside cannot turn into a part of the condition. That is why a plain
string is refused. It may be an f-string, whose values are in its text already.

The text of a t-string is a constant of the program, so it is read once and kept
(``_CONDITIONS``, ``_CHANGES``). What depends on the values in braces is a
``_Later``, which every use works out for its own values.

Errors show the text as it is in the program, and never a value.
"""

from __future__ import annotations

import ast
import datetime as _dt
import keyword
import re
from collections.abc import Callable
from decimal import Decimal
from functools import partial
from string.templatelib import Interpolation, Template
from typing import Any

from ..errors import ValidationError, shown, types_of
from .builder import Condition, _operand, _values
from .operators import Trusted, marked
from .paths import split_path

__all__ = ["Template", "changes", "condition", "refuse_text"]

_Given = tuple[Interpolation[Any], ...]

#: What stands for the n-th braces while Python's parser reads the text.
_PLACE = "__given_{}__"
_A_PLACE = re.compile(r"__given_([0-9]+)__")
_PLACES = "__given_"
#: What stands for a backslash meanwhile. Python has read the escapes of the
#: t-string already, and must not read what is left as escapes once more: so a
#: backslash in the text is a backslash. Outside of quotes, this character is an
#: error, as a backslash is.
_BACKSLASH = "\ufdd0"
#: Texts that are kept. They are constants of the program, so a program that
#: has more makes them up as it goes, and does not profit from keeping them.
_KEEP = 2_000
_SHOWN = 200  # characters of a text in an error


class _Later:
    """Something that depends on the values in braces: ``make`` works it out.
    ``place``: it is the value in the braces with this number, and nothing else."""

    __slots__ = ("make", "place")

    def __init__(self, make: Callable[[_Given], Any], place: int | None = None) -> None:
        self.make = make
        self.place = place


def _with(function: Callable[..., Any], *parts: Any) -> Any:
    """``function(*parts)``: at once if all of ``parts`` are known, or else a
    :class:`_Later`."""
    late = [part.make if type(part) is _Later else None for part in parts]
    if not any(late):
        return function(*parts)
    if len(parts) == 1:
        [make] = late
        assert make is not None
        return _Later(lambda given: function(make(given)))
    pairs = list(zip(late, parts, strict=True))
    return _Later(
        lambda given: function(*[part if make is None else make(given) for make, part in pairs])
    )


# --- the functions of this module -------------------------------------------------------------

_CONDITIONS: dict[tuple[str, ...], Any] = {}
_CHANGES: dict[tuple[str, ...], Any] = {}


def condition(template: Template) -> Condition:
    """The condition that a t-string such as ``t"price < {limit}"`` stands for."""
    found: Condition = _use(template, _CONDITIONS, _read_condition)
    return found


def changes(template: Template) -> list[dict[str, Any]]:
    """The changes of a t-string such as ``t"stock -= {n}; sold = True"``: updates
    as dicts of operators, to be applied one after another. Change nothing in
    them: the next use of the text may get the same ones."""
    found: list[dict[str, Any]] = _use(template, _CHANGES, _read_changes)
    return found


def refuse_text(what: str, example: str) -> ValidationError:
    """The error for a plain string where ``what`` belongs. The string is not
    shown: if it is an f-string, it holds values."""
    return ValidationError(
        f"{what} is a t-string: put a t before the quotes, and values in braces, as in {example}"
    )


def _use(template: Template, kept: dict[tuple[str, ...], Any], read: Callable[..., Any]) -> Any:
    found = kept.get(template.strings)
    try:
        if found is None:
            found = read(template)
            if len(kept) >= _KEEP:
                kept.clear()
            kept[template.strings] = found
        return found.make(template.interpolations) if type(found) is _Later else found
    except ValidationError as error:
        raise ValidationError(f"in {_shown(template)}: {error}") from None
    except RecursionError:
        raise ValidationError(f"in {_shown(template)}: it is nested too deeply") from None


def _shown(template: Template) -> str:
    """The text as in the program: with what stands in braces, not its values."""
    text = template.strings[0] + "".join(
        "{" + given.expression + "}" + part
        for given, part in zip(template.interpolations, template.strings[1:], strict=True)
    )
    return f't"{_short(text)}"'


def _short(text: str) -> str:
    text = " ".join(text.split())
    if len(text) > _SHOWN:
        text = f"{text[:_SHOWN]}..."
    # A message must be printable, also with half of a surrogate pair in the text.
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


# --- from the text to Python's syntax tree ----------------------------------------------------


def _source(template: Template) -> str:
    for part in template.strings:
        for reserved in (_PLACES, _BACKSLASH):
            if reserved in part:
                raise ValidationError(f"{shown(reserved)} cannot stand in a condition or a change")
    text = template.strings[0] + "".join(
        _PLACE.format(n) + part for n, part in enumerate(template.strings[1:])
    )
    return text.replace("\\", _BACKSLASH)


def _as_written(text: str, template: Template) -> str:
    """``text``, made from what the parser read, as the program has it."""

    def braces(place: re.Match[str]) -> str:
        given = template.interpolations[int(place[1])]
        return "{" + given.expression + "}"

    text = _A_PLACE.sub(braces, text)
    return text.replace(_BACKSLASH, "\\").replace("\\ufdd0", "\\")  # as it is, and in quotes


def _parse(template: Template, source: str, mode: str) -> Any:
    try:
        return ast.parse(source, "<t-string>", mode)  # Python names it in a warning
    except SyntaxError as error:
        hint = _hint(source, mode) or f"Python cannot read it ({error.msg})"
        raise ValidationError(_as_written(hint, template)) from None
    except ValueError, MemoryError:  # a NUL character, or nested too deeply
        raise ValidationError("Python cannot read it") from None


#: Python's words that belong into a condition, so they are no names of fields.
_WORDS = {"and", "or", "not", "in", "is", "None", "True", "False", "for", "if"}
_INSTEAD = {"&&": "and", "||": "or", "!": "not", "<>": "!=", "=>": ">=", "=<": "<="}


def _hint(source: str, mode: str) -> str | None:
    """What was probably meant by a text that Python cannot read."""
    bare = re.sub(r"'[^'\n]*'|\"[^\"\n]*\"", " ", source)  # a word in quotes is no mistake
    if found := re.search(r"\b(AND|OR|NOT|IN|IS)\b", bare):
        return f"write {found[0].lower()} in small letters"
    if found := re.search(r"&&|\|\||<>|=>|=<|!(?!=)", bare):
        return f"write {_INSTEAD[found[0]]} instead of {found[0]}"
    if mode == "eval" and re.search(r"(?<![=!<>:])=(?!=)", bare):
        return "to compare, write == (one = changes a field, in an update)"
    if any(mark in bare for mark in ("'", '"', _BACKSLASH)):
        return (
            "a text that has quotes, backslashes or several lines cannot stand between quotes "
            "here. Put it in braces, as in {text}"
        )
    for word in re.findall(r"\w+", bare):
        if (
            keyword.iskeyword(word)
            and word not in _WORDS
            and not (mode == "exec" and word == "del")
        ):
            return f"{word} is a word of Python itself. {_otherwise(word, mode)}"
    return None


def _otherwise(name: str, mode: str) -> str:
    """How to reach a field whose name cannot stand in a text."""
    if mode == "eval":
        return f"For a field with this name, build the condition with F: F[{shown(name)}]"
    return (
        "To change a field with this name, use a function with @db.<collection>.update above it: "
        f"record[{shown(name)}] = ..."
    )


def _read_condition(template: Template) -> Any:
    source = _source(template).strip()
    if not source:
        raise ValidationError("there is no condition in it. An example of one: price < 100")
    if "\n" in source:  # in parentheses, a condition may take several lines
        source = f"({source}\n)"
    return _Reader(template, source, "eval").condition(_parse(template, source, "eval").body)


def _read_changes(template: Template) -> Any:
    first, *lines = _source(template).split("\n")
    margins = [line[: len(line) - len(line.lstrip())] for line in lines if line.strip()]
    margin = min(margins, key=len, default="")
    source = "\n".join([first.lstrip(), *lines])
    if margin:
        # The lines share a margin. To take it away could change a text that
        # goes over several lines, so Python gets a block with this margin. The
        # first line follows the quotes, and has none yet.
        source = f"if 1:\n{margin if first.strip() else ''}{source}"
    body = _parse(template, source, "exec").body
    if margin:
        body = body[0].body
    if not body:
        raise ValidationError("there is no change in it. An example of one: stock += 5")
    reader = _Reader(template, source, "exec")
    steps = [step for line in body for step in reader.changes(line)]
    return _with(lambda *made: list(made), *steps)


# --- values -----------------------------------------------------------------------------------

_NUMBERS = (int, float, Decimal)


def _value_of(place: int, given: _Given) -> Any:
    found = given[place]
    if found.conversion or found.format_spec:
        raise ValidationError(
            f"the value of {{{found.expression}}} is taken as it is: leave out what follows it in "
            "the braces"
        )
    return found.value


def _now(given: _Given) -> _dt.datetime:
    return _dt.datetime.now(_dt.UTC)


def _negative(value: Any) -> Any:
    if isinstance(value, bool) or not isinstance(value, _NUMBERS):
        raise ValidationError(f"a minus needs a number after it, got {types_of(value)}")
    if isinstance(value, Decimal):  # -value would round it to 28 digits, and refuse sNaN
        return value.copy_negate() if value else value.copy_abs()
    return -value


def _dict(names: list[str], *values: Any) -> dict[str, Any]:
    return dict(zip(names, values, strict=True))


# --- conditions from fields and values: what F builds, for a path as text ---------------------


def _is(path: str, op: str, value: Any) -> Condition:
    operand = _operand(value)
    return Condition({path: operand if op == "$eq" else marked({op: operand})})


def _given_is(path: str, op: str, place: int) -> Callable[[_Given], Condition]:
    """``_is`` for the value in the braces with the number ``place``: most
    conditions are that, so it takes no detours."""

    def make(given: _Given) -> Condition:
        found = given[place]
        if found.conversion or found.format_spec:
            _value_of(place, given)  # says why not
        operand = _operand(found.value)
        return Condition({path: operand if op == "$eq" else marked({op: operand})})

    return make


def _one_of(path: str, op: str, values: Any) -> Condition:
    return Condition({path: marked({op: _several(values)})})


def _several(values: Any) -> list[Any]:
    if isinstance(values, (str, bytes)):
        raise ValidationError(
            f"after in stands a field or a list of values, got {types_of(values)}"
        )
    return list(_values("in", values))


def _has(path: str, value: Any) -> Condition:
    return Condition({path: marked({"$contains": _operand(value)})})


def _length(path: str, op: str, value: Any) -> Condition:
    operand = _several(value) if op in ("$in", "$nin") else _operand(value)
    return Condition({path: marked({"$length": marked({op: operand})})})


def _truthy(path: str, want: bool) -> Condition:
    return Condition({path: marked({"$truthy": want})})


def _text(what: str, value: Any) -> str:
    if not isinstance(value, str):
        raise ValidationError(f"{what} takes text, got {types_of(value)}")
    return value


def _around(path: str, options: str, before: str, after: str, texts: list[str]) -> Condition:
    """Text with one of ``texts`` in it, as a regular expression around it."""
    if not texts:
        return Condition({path: marked({"$in": []})})  # nothing matches
    inner = "|".join(map(re.escape, texts))
    if len(texts) > 1:
        inner = f"(?:{inner})"
    return _matches(path, f"{before}{inner}{after}", options)


def _starts(path: str, options: str, value: Any) -> Condition:
    texts = value if isinstance(value, tuple) else (value,)  # as Python takes them
    return _around(path, options, "^", "", [_text("startswith()", text) for text in texts])


def _ends(path: str, options: str, value: Any) -> Condition:
    texts = value if isinstance(value, tuple) else (value,)
    return _around(path, options, "", r"\z", [_text("endswith()", text) for text in texts])


def _alike(path: str, value: Any) -> Condition:
    """Equal, whether in capital letters or not."""
    return _around(path, "i", "^", r"\z", [_text("lower()", value)])


def _alike_one_of(path: str, values: Any) -> Condition:
    texts = [_text("lower()", literal.value) for literal in _several(values)]
    return _around(path, "i", "^", r"\z", texts)


def _has_alike(path: str, value: Any) -> Condition:
    return _around(path, "i", "", "", [_text("in", value)])


def _matches(path: str, pattern: Any, options: Any = "") -> Condition:
    if isinstance(pattern, str) and "\b" in pattern:
        raise ValidationError(
            r"the pattern has a backspace in it, which is what \b means in ordinary quotes. Put "
            'an r before them, as in rt"..."'
        )
    if isinstance(pattern, re.Pattern) and options == "":
        return Condition({path: marked({"$regex": pattern})})
    return Condition({path: marked({"$regex": pattern, "$options": options})})


def _joined(op: str, *conditions: Condition) -> Condition:
    return Condition({op: [part for one in conditions for part in one._parts(op)]})


def _given_condition(value: Any) -> Condition:
    if type(value) is Template:
        return condition(value)
    if isinstance(value, Condition):
        return value
    raise ValidationError(
        f"a value alone ({types_of(value)}) is no condition: compare it with a field. What may "
        "stand alone in braces is another condition, a t-string or one built with F"
    )


#: The path of an element itself, inside ``any(... for element in field)``.
_ITSELF = ""


def _elements(path: str, inner: Condition) -> Condition:
    """An element of the list at ``path`` that meets the whole ``inner``."""
    own = _own_operators(inner.spec)
    return Condition({path: marked({"$elemMatch": inner if own is None else Trusted(own)})})


def _own_operators(spec: Any) -> dict[str, Any] | None:
    """The operators that ``spec`` puts on an element itself, or ``None`` if
    it is about the fields of the element."""
    if len(spec) != 1:
        return None  # not made here, but given in braces
    [(name, found)] = spec.items()
    if name == _ITSELF:
        return dict(found.operators) if isinstance(found, Trusted) else {"$eq": found}
    if name not in ("$and", "$or", "$nor"):
        return None
    parts = [_own_operators(part) for part in found]
    own = [part for part in parts if part is not None]
    if not own:
        return None
    if len(own) == len(parts):
        merged: dict[str, Any] = {}
        for part in own:
            merged |= part
        if name == "$nor" and len(own) == 1:
            return {"$not": Trusted(merged)}
        if name == "$and" and len(merged) == sum(map(len, own)):
            return merged
    raise ValidationError(
        "this is too much for one any() or all(). Compare either the fields of an element or the "
        "element itself, and join what you ask of the element itself with and"
    )


# --- updates from fields and values -----------------------------------------------------------


def _operator(op: str, path: str, value: Any) -> dict[str, Any]:
    return {op: {path: _operand(value)}}


def _add(path: str, value: Any) -> dict[str, Any]:
    """``field += value``: a number to a number, or elements to a list."""
    if isinstance(value, (list, tuple)):
        return _extend(path, value)
    return _operator("$inc", path, value)


def _extend(path: str, values: Any) -> dict[str, Any]:
    return {"$push": {path: marked({"$each": _values("extend", values)})}}


def _insert(path: str, place: Any, value: Any) -> dict[str, Any]:
    if isinstance(place, bool) or not isinstance(place, int):
        raise ValidationError(f"insert() takes a position first, got {types_of(place)}")
    return {"$push": {path: marked({"$each": [_operand(value)], "$position": place})}}


# --- reading ----------------------------------------------------------------------------------

_COMPARISONS: dict[type[ast.cmpop], str] = {
    ast.Eq: "$eq",
    ast.NotEq: "$ne",
    ast.Lt: "$lt",
    ast.LtE: "$lte",
    ast.Gt: "$gt",
    ast.GtE: "$gte",
}
#: ``5 < price`` is ``price > 5``.
_MIRRORED = {"$eq": "$eq", "$ne": "$ne", "$lt": "$gt", "$lte": "$gte", "$gt": "$lt", "$gte": "$lte"}
_SIGNS: dict[type[ast.operator], str] = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*"}
#: What other languages call them.
_CONSTANTS = {"true": "True", "false": "False", "null": "None", "none": "None", "nil": "None"}
_BY_FUNCTION = "use a function with @db.<collection>.update above it"

#: One side of a comparison. ``field``, ``length`` (``len(field)``) and
#: ``caseless`` (``field.lower()``) come with the field's path, ``value`` with
#: the value or a ``_Later``.
_Side = tuple[str, Any]


class _Reader:
    """Reads Python's syntax tree of a text. ``mode`` is ``eval`` for a condition
    and ``exec`` for changes. ``element`` is the name of the loop's variable
    inside ``any(... for element in field)``."""

    def __init__(
        self, template: Template, source: str, mode: str, element: str | None = None
    ) -> None:
        self.template = template
        self.source = source
        self.mode = mode
        self.element = element

    def code(self, node: ast.AST) -> str:
        """``node`` as in the program, for an error."""
        return _short(_as_written(ast.unparse(node), self.template))

    # --- fields and values ----------------------------------------------------------------

    def side(self, node: ast.expr) -> _Side:
        match node:
            case ast.Name(id=name):
                place = _A_PLACE.fullmatch(name)
                if place is not None:
                    number = int(place[1])
                    return "value", _Later(partial(_value_of, number), number)
                return "field", self.name(node, name)
            case ast.Attribute(value=inner, attr=part):
                return "field", self.inside(inner, self.plain(node, part))
            case ast.Subscript(value=inner, slice=ast.Constant(value=str() as key)):
                return "field", self.inside(inner, self.text(key))
            case ast.Subscript(value=inner, slice=ast.Constant(value=key)) if type(key) is int:
                return "field", self.inside(inner, str(key))
            case ast.Constant(value=str() as text):
                return "value", self.text(text)
            case ast.Constant(value=value) if value is not ... and type(value) is not complex:
                return "value", value
            case ast.UnaryOp(op=ast.USub(), operand=inner):
                return "value", _with(_negative, self.value(inner))
            case ast.List(elts=items) | ast.Set(elts=items):
                return "value", _with(lambda *made: list(made), *map(self.value, items))
            case ast.Tuple(elts=items):
                return "value", _with(lambda *made: made, *map(self.value, items))
            case ast.Dict(keys=keys, values=items):
                names = [self.key(key) for key in keys]
                return "value", _with(partial(_dict, names), *map(self.value, items))
            case ast.Call(func=ast.Name(id="now"), args=[], keywords=[]):
                return "value", _Later(_now)
            case ast.Call(func=ast.Name(id="len"), args=[inner], keywords=[]):
                return "length", self.field(inner)
            case ast.Call(
                func=ast.Attribute(value=inner, attr="lower" | "upper" | "casefold"),
                args=[],
                keywords=[],
            ):
                return "caseless", self.field(inner)
        raise self.unknown(node)

    def text(self, text: str) -> str:
        """A text between quotes."""
        if _A_PLACE.fullmatch(text):
            raise ValidationError(f"leave out the quotes around {_as_written(text, self.template)}")
        if _PLACES in text:
            whole = _as_written(text, self.template)
            raise ValidationError(
                "a value cannot stand inside a text. Put the whole text in braces: "
                f"{{f{shown(whole)}}}"
            )
        return text.replace(_BACKSLASH, "\\")

    def key(self, node: ast.expr | None) -> str:
        """A name in a dict."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return self.text(node.value)
        raise ValidationError("the names in a dict are texts in quotes")

    def plain(self, node: ast.expr, name: str) -> str:
        """The name of a field, which stands at the end of ``node``."""
        if _PLACES in name:
            raise ValidationError(
                "what stands in braces is a value, never the name of a field. For a name that "
                "is only known later, build the condition with F: F[name] == value"
            )
        if not self.source.isascii():
            # Python takes some characters in a name for others, such as µ (the
            # sign) for μ (the letter). The record has no such field.
            written = ast.get_source_segment(self.source, node) or ""
            if not written.endswith(name):
                written = re.split(r"[.\s]", written)[-1]
                raise ValidationError(
                    f"Python reads the name {shown(written)} as {shown(name)}, with another "
                    "character. " + _otherwise(written, self.mode)
                )
        return name

    def name(self, node: ast.expr, name: str) -> str:
        """The path of a field of the record, or of the element."""
        self.plain(node, name)
        if self.element is None:
            return name
        if name != self.element:
            raise ValidationError(
                f"inside any() and all(), only {self.element} and its fields can be compared, "
                f"and {name} is neither. For the value of a variable write braces: {{{name}}}"
            )
        return _ITSELF

    def inside(self, node: ast.expr, part: str) -> str:
        """The path of the field ``part`` of the field ``node``."""
        path = self.field(node)
        path = part if path == _ITSELF else f"{path}.{part}"
        split_path(path)
        return path

    def field(self, node: ast.expr) -> str:
        kind, path = self.side(node)
        if kind == "field":
            return str(path)
        if kind == "value" and any(
            isinstance(inner, ast.Name) and _A_PLACE.fullmatch(inner.id) for inner in ast.walk(node)
        ):
            raise ValidationError(
                f"{self.code(node)} is a value, not a field. What you do with a value goes into "
                "the braces, too"
            )
        raise ValidationError(f"{self.code(node)} is no field")

    def value(self, node: ast.expr) -> Any:
        kind, value = self.side(node)
        if kind == "value":
            return value
        code = self.code(node)
        if kind != "field":
            raise ValidationError(f"{code} can only be compared with a value")
        if code in _CONSTANTS:
            raise ValidationError(f"write {_CONSTANTS[code]} instead of {code}")
        braces = (
            f"{code} is a field here, too. For the value of a variable write braces: {{{code}}}"
        )
        if self.mode == "exec":
            raise ValidationError(f"{braces}. To compute with several fields, {_BY_FUNCTION}")
        raise ValidationError(
            f"{braces}. For a text write quotes: '{code}'. (Two fields cannot be compared.)"
        )

    def unknown(self, node: ast.expr) -> ValidationError:
        code = self.code(node)
        match node:
            case ast.BinOp(op=ast.BitAnd()):
                return ValidationError("write and instead of &")
            case ast.BinOp(op=ast.BitOr()):
                return ValidationError("write or instead of |")
            case ast.BinOp():
                return ValidationError(
                    f"{code} is a calculation. One without fields can stand in braces: "
                    "{limit * 2}"
                )
            case ast.Call(func=ast.Attribute(attr=method)):
                return ValidationError(
                    f"{method}() is not known here. A field has startswith(), endswith(), "
                    "matches(), exists() and lower(). The result of any other function can stand "
                    "in braces"
                )
            case ast.Call(func=ast.Name(id="matches" | "exists" as method), args=[field, *_]):
                return ValidationError(f"write {self.code(field)}.{method}(...)")
            case ast.Call(func=ast.Name(id="any" | "all" as which)):
                return ValidationError(f"{which}() takes one loop: {which}(x > 5 for x in field)")
            case ast.Call(func=function):
                return ValidationError(
                    f"{self.code(function)}() is not known here. There are len(), any(), all() and "
                    "now(), and the result of any other function can stand in braces"
                )
            case ast.Subscript():
                return ValidationError(
                    f"{code}: in brackets stands a position, counted from 0, or a name in quotes"
                )
        return ValidationError(f"{code} cannot stand here")

    # --- conditions -----------------------------------------------------------------------

    def condition(self, node: ast.expr) -> Any:
        match node:
            case ast.BoolOp(op=op, values=parts):
                joined = partial(_joined, "$and" if isinstance(op, ast.And) else "$or")
                return _with(joined, *map(self.condition, parts))
            case ast.UnaryOp(op=ast.Not(), operand=inner):
                if isinstance(inner, (ast.Name, ast.Attribute, ast.Subscript)):
                    kind, path = self.side(inner)
                    if kind == "field":
                        return _truthy(path, False)
                return _with(Condition.__invert__, self.condition(inner))
            case ast.Compare(left=first, ops=ops, comparators=others):
                sides = zip([first, *others], ops, others, strict=False)
                found = [self.compare(left, op, right) for left, op, right in sides]
                return found[0] if len(found) == 1 else _with(partial(_joined, "$and"), *found)
            case ast.Call(
                func=ast.Name(id="any" | "all" as which),
                args=[ast.GeneratorExp() | ast.ListComp() as loop],
                keywords=[],
            ):
                return self.elements(node, which, loop)
            case ast.Call(func=ast.Attribute(value=target, attr=method), args=args, keywords=named):
                return self.method(node, target, method, args, named)
            case ast.Tuple():
                raise ValidationError("join conditions with and or or, not with a comma")
        kind, found_one = self.side(node)
        if kind == "field":
            return _truthy(found_one, True)
        if kind == "value":
            return _with(_given_condition, found_one)
        raise ValidationError(f"compare {self.code(node)} with a value")

    def compare(self, left: ast.expr, op: ast.cmpop, right: ast.expr) -> Any:
        if isinstance(op, (ast.In, ast.NotIn)):
            return self.contained(left, right, isinstance(op, ast.NotIn))
        if isinstance(op, (ast.Is, ast.IsNot)):
            if not (isinstance(right, ast.Constant) and type(right.value) in (bool, type(None))):
                raise ValidationError("write == instead of is, and != instead of is not")
            name = "$eq" if isinstance(op, ast.Is) else "$ne"
        else:
            name = _COMPARISONS[type(op)]
        (kind, path), other = self.side(left), right
        if kind == "value":  # the value comes first
            (kind, path), other, name = self.side(right), left, _MIRRORED[name]
            if kind == "value":
                raise ValidationError(
                    f"{self.code(left)} and {self.code(right)} are both values: one side must be "
                    "a field"
                )
        value = self.value(other)
        if kind == "length":
            return _with(partial(_length, path, name), value)
        if kind == "caseless":
            if name not in ("$eq", "$ne"):
                raise ValidationError(f"{self.code(left)} can only be compared with == and !=")
            same = _with(partial(_alike, path), value)
            return same if name == "$eq" else _with(Condition.__invert__, same)
        if type(value) is _Later and value.place is not None:
            return _Later(_given_is(path, name, value.place))
        return _with(partial(_is, path, name), value)

    def contained(self, left: ast.expr, right: ast.expr, negated: bool) -> Any:
        """``value in field`` and ``field in values``."""
        (on_left, one), (on_right, many) = self.side(left), self.side(right)
        op = "$nin" if negated else "$in"
        match on_left, on_right:
            case "field", "value":
                return _with(partial(_one_of, one, op), many)
            case "length", "value":
                return _with(partial(_length, one, op), many)
            case "caseless", "value":
                found = _with(partial(_alike_one_of, one), many)
            case "value", "field":
                found = _with(partial(_has, many), one)
            case "value", "caseless":
                found = _with(partial(_has_alike, many), one)
            case "field", "field":
                raise ValidationError(
                    f"{self.code(left)} and {self.code(right)} are both fields here. For the value "
                    f"of a variable write braces: {{{self.code(right)}}}"
                )
            case _:
                raise ValidationError(
                    f"{self.code(left)} in {self.code(right)}: one side of in must be a field"
                )
        return _with(Condition.__invert__, found) if negated else found

    def method(
        self,
        node: ast.expr,
        target: ast.expr,
        method: str,
        args: list[ast.expr],
        named: list[ast.keyword],
    ) -> Any:
        if method == "matches" and [one.arg for one in named] == ["flags"]:
            args, named = [*args, named[0].value], []
        if named or method not in ("startswith", "endswith", "matches", "exists"):
            raise self.unknown(node)
        kind, path = self.side(target)
        if kind not in ("field", "caseless"):
            path = self.field(target)  # says what is wrong with it
        if kind == "caseless" and method in ("matches", "exists"):
            raise ValidationError(f"{method}() goes with the field itself, without lower()")
        options = "i" if kind == "caseless" else ""
        match method, args:
            case "startswith", [text]:
                return _with(partial(_starts, path, options), self.value(text))
            case "endswith", [text]:
                return _with(partial(_ends, path, options), self.value(text))
            case "matches", [_] | [_, _]:
                return _with(partial(_matches, path), *map(self.value, args))
            case "exists", []:
                return Condition({path: marked({"$exists": True})})
        takes = {"matches": "a pattern, and flags such as 'i'", "exists": "nothing"}
        raise ValidationError(f"{method}() takes {takes.get(method, 'one text')}")

    def elements(self, node: ast.expr, which: str, loop: ast.GeneratorExp | ast.ListComp) -> Any:
        """``any(condition for element in field)``, and the same with ``all``."""
        match loop.generators:
            case [ast.comprehension(target=ast.Name(id=element), iter=many, ifs=ifs, is_async=0)]:
                path = self.field(many)
            case _:
                raise self.unknown(node)
        inside = _Reader(self.template, self.source, self.mode, element)
        wanted = inside.condition(loop.elt)
        if which == "all":  # there is no element that does not meet it
            wanted = _with(Condition.__invert__, wanted)
        if ifs:
            wanted = _with(partial(_joined, "$and"), *map(inside.condition, ifs), wanted)
        found = _with(partial(_elements, path), wanted)
        return _with(Condition.__invert__, found) if which == "all" else found

    # --- changes --------------------------------------------------------------------------

    def changes(self, line: ast.stmt) -> list[Any]:
        """One statement as updates: dicts of operators, or ``_Later``."""
        match line:
            case ast.Assign(targets=targets, value=value):
                return [self.assign(self.field(target), value) for target in targets]
            case ast.AugAssign(target=target, op=ast.Add(), value=value):
                return [_with(partial(_add, self.field(target)), self.value(value))]
            case ast.AugAssign(target=target, op=ast.Sub(), value=value):
                amount = _with(_negative, self.value(value))
                return [_with(partial(_operator, "$inc", self.field(target)), amount)]
            case ast.AugAssign(target=target, op=ast.Mult(), value=value):
                return [_with(partial(_operator, "$mul", self.field(target)), self.value(value))]
            case ast.AugAssign(target=target, op=ast.Div()):
                raise ValidationError(f"multiply instead of /=, as in {self.code(target)} *= 0.5")
            case ast.Delete(targets=targets):
                return [{"$unset": {self.field(target): ""}} for target in targets]
            case ast.Expr(
                value=ast.Call(
                    func=ast.Attribute(value=target, attr=method), args=args, keywords=[]
                )
            ):
                return [self.on_list(self.field(target), method, args)]
            case ast.Expr(value=ast.Compare(ops=[ast.Eq()])):
                raise ValidationError("to change a field, write = (two of them compare)")
        raise ValidationError(
            f"{self.code(line)} is no change. There are =, +=, -=, *= and del, and for lists "
            "append(), extend(), insert(), add(), remove() and pop(). For a change with a logic "
            f"of its own, {_BY_FUNCTION}"
        )

    def assign(self, path: str, value: ast.expr) -> Any:
        match value:
            case ast.Call(func=ast.Name(id="now"), args=[], keywords=[]):
                return {"$currentDate": {path: True}}
            case ast.Call(func=ast.Name(id="min" | "max" as which), args=args, keywords=[]):
                # field = min(field, value), with the two in any order
                others = [arg for arg in args if not self.is_field(arg, path)]
                if len(args) != 2 or len(others) != 1:
                    raise ValidationError(
                        f"{which}() takes the field itself and a value: "
                        f"{path} = {which}({path}, 10)"
                    )
                return _with(partial(_operator, f"${which}", path), self.value(others[0]))
            case ast.BinOp(left=left, op=op, right=right) if type(op) in _SIGNS:
                sign = _SIGNS[type(op)]
                if self.is_field(left, path):
                    raise ValidationError(f"write {path} {sign}= {self.code(right)}")
                if sign != "-" and self.is_field(right, path):
                    raise ValidationError(f"write {path} {sign}= {self.code(left)}")
        return _with(partial(_operator, "$set", path), self.value(value))

    def is_field(self, node: ast.expr, path: str) -> bool:
        a_field = isinstance(node, (ast.Name, ast.Attribute, ast.Subscript))
        return a_field and self.side(node) == ("field", path)

    def on_list(self, path: str, method: str, args: list[ast.expr]) -> Any:
        values = [self.value(arg) for arg in args]
        match method, values:
            case "append", [value]:
                return _with(partial(_operator, "$push", path), value)
            case "extend", [many]:
                return _with(partial(_extend, path), many)
            case "insert", [place, value]:
                return _with(partial(_insert, path), place, value)
            case "add", [value]:
                return _with(partial(_operator, "$addToSet", path), value)
            case "remove", [value]:
                return _with(partial(_operator, "$pull", path), value)
            case "pop", [] | [-1]:
                return {"$pop": {path: 1}}
            case "pop", [0]:
                return {"$pop": {path: -1}}
        raise ValidationError(
            f"{method}() is not known here, or takes other values. A list has append(x), "
            "extend(list), insert(position, x), add(x) (only if it is not in it yet), remove(x), "
            "pop() and pop(0)"
        )
