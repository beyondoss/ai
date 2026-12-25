"""Schemas as annotations and classes.

A schema is read in a direction. What is sent is as closed as the spec: an enum is a ``Literal``. What is received
is as open as a newer server needs: an enum is ``str`` (with a ``Known...`` alias), unknown members are ignored, and
a union told apart by a field is read by a generated function that keeps a variant it does not know.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field, replace

from names import BUILTINS, camel, safe, snake
from spec import Schema, Spec, ref_name

#: Names the generated module uses itself.
RESERVED = frozenset(
    {
        "Callable",
        "Final",
        "Generic",
        "Literal",
        "Never",
        "Operation",
        "Raw",
        "Request",
        "Sequence",
        "Struct",
    }
    | {
        "TypeAlias",
        "TypeVar",
        "UNSET",
        "UnknownVariant",
        "UnsetType",
        "dataclass",
        "msgspec",
        "quote",
        "urlencode",
    }
)


@dataclass(frozen=True)
class Type:
    """An annotation, and the JSON forms it covers (msgspec reads a union of at most one of some forms)."""

    expr: str
    forms: frozenset[str]
    #: A received tagged union: the function that reads it. ``expr`` is then the union.
    reader: str | None = None
    #: What a field's docstring says about reading it.
    note: str = ""

    def stored(self) -> Type:
        """As a member of a class or container: a union with a reader is left ``Raw`` for it."""
        if self.reader is None:
            return self
        return Type("Raw", frozenset({"raw"}), note=f"Read with ``{self.reader}``.")


def of(expr: str, *forms: str) -> Type:
    return Type(expr, frozenset(forms))


ANY_JSON = of("object", "object", "any")


def or_none(t: Type) -> Type:
    if "null" in t.forms or "any" in t.forms:
        return t
    return replace(t, expr=f"{t.expr} | None", forms=t.forms | {"null"})


@dataclass
class Field:
    key: str
    type: Type
    required: bool
    nullable: bool
    doc: str


@dataclass
class Class:
    name: str
    sent: bool
    doc: str
    fields: list[Field] = field(default_factory=list[Field])
    #: The required one-value strings: what can tell it apart in a union.
    constants: dict[str, str] = field(default_factory=dict[str, str])
    tag: tuple[str, str] | None = None


@dataclass
class Union:
    """A received tagged union."""

    reader: str
    alias: str
    tag_field: str
    tags: list[str]


class Schemas:
    def __init__(self, spec: Spec) -> None:
        self.schemas = spec.components.schemas
        self.classes: dict[str, Class] = {}
        #: The names the spec's own schemas take: no other class may.
        self.own = {camel(n) for n in self.schemas}
        #: Alias name to the expression it stands for, in any order.
        self.aliases: dict[str, str] = {}
        self.known: dict[str, str] = {}
        self.unions: dict[str, Union] = {}
        self.untagged: list[str] = []
        #: ``(schema name, sent)`` pairs that the operations reach.
        self.reached: set[tuple[str, bool]] = set()
        self._done: dict[tuple[str, bool], Type] = {}
        self._building: dict[tuple[str, bool], str] = {}

    # ---- which way -----------------------------------------------------------------------------

    def reach(self, node: Schema, sent: bool) -> None:
        if node.ref is not None:
            name = ref_name(node.ref)
            if (name, sent) in self.reached:
                return
            self.reached.add((name, sent))
            node = self.schemas[name]
        for part in node.parts():
            self.reach(part, sent)

    def _differs(self, node: Schema, seen: set[str]) -> bool:
        """Whether the sent and the received reading of ``node`` are not the same classes."""
        if node.ref is not None:
            name = ref_name(node.ref)
            if name in seen:
                return False
            seen.add(name)
            node = self.schemas[name]
        optional_nullable = any(
            p.nullable and key not in node.required for key, p in (node.properties or {}).items()
        )
        open_enum = any(isinstance(v, str) for v in node.enum)
        if optional_nullable or open_enum or node.one_of or node.any_of:
            return True
        return any(self._differs(part, seen) for part in node.parts())

    # ---- reading -------------------------------------------------------------------------------

    def named(self, name: str, sent: bool) -> Type:
        node = self.schemas[name]
        both = (name, True) in self.reached and (name, False) in self.reached
        differs = self._differs(node, {name})
        if both and not differs:
            sent = True  # one class serves both ways; a sent one leaves defaults out
        key = (name, sent)
        if key in self._done:
            return self._done[key]
        suffix = "Input" if both and differs and sent else ""
        if suffix and camel(name) + suffix in self.own:
            suffix = "Sent"
        cls = safe(camel(name) + suffix, RESERVED | BUILTINS)
        if key in self._building:
            return of(cls, "object") if node.properties is not None or node.all_of else ANY_JSON
        self._building[key] = cls
        result = self.type_of(node, cls, sent)
        # A class (perhaps a nullable one) is its own name; anything else needs an alias.
        members = [m for m in split_union(result.expr) if m != "None"]
        if members != [cls] and cls not in self.aliases:
            self.aliases[cls] = result.expr
            result = replace(result, expr=cls)
        del self._building[key]
        self._done[key] = result
        return result

    def type_of(self, node: Schema, hint: str, sent: bool) -> Type:
        t = self._bare(node, hint, sent)
        return or_none(t) if node.nullable or None in node.enum else t

    def _bare(self, node: Schema, hint: str, sent: bool) -> Type:
        if node.ref is not None:
            return self.named(ref_name(node.ref), sent)
        if node.one_of or node.any_of:
            return self._union(node, hint, sent)
        if node.all_of:
            if len(node.all_of) == 1 and node.properties is None:
                return self.type_of(node.all_of[0], hint, sent)
            return self._record(hint, self._merged(node), sent)
        values = [v for v in node.enum if v is not None]
        if node.type == "string":
            if values:
                return self._enum(values, hint, sent)
            return of("bytes" if node.format in ("byte", "binary") else "str", "str")
        if node.type == "boolean":
            return of("bool", "bool")
        if node.type == "integer":
            return of(_literal(values) if values and sent else "int", "int")
        if node.type == "number":
            # ``float`` alone would turn a received 5 into 5.0.
            return of("float", "float") if sent else of("int | float", "int", "float")
        if node.type == "array":
            item = ANY_JSON if node.items is None else self.type_of(node.items, f"{hint}Item", sent)
            item = item.stored()
            return Type(f"list[{item.expr}]", frozenset({"array"}), note=item.note)
        if node.properties is not None:
            return self._record(hint, node, sent)
        if node.type == "object" or node.additional is not None:
            value = ANY_JSON
            if isinstance(node.additional, Schema):
                value = self.type_of(node.additional, f"{hint}Value", sent).stored()
            return Type(f"dict[str, {value.expr}]", frozenset({"object"}), note=value.note)
        return ANY_JSON

    def _merged(self, node: Schema) -> Schema:
        properties: dict[str, Schema] = {}
        required: list[str] = []
        for part in (*node.all_of, node):
            if part.ref is not None:
                part = self.schemas[ref_name(part.ref)]
            if part.all_of and part is not node:
                part = self._merged(part)
            properties |= part.properties or {}
            required += part.required
        return Schema(
            type="object", properties=properties, required=required, description=node.description
        )

    def _enum(self, values: Sequence[str | int | bool], hint: str, sent: bool) -> Type:
        if sent:
            return of(_literal(values), "str")
        self.known[safe(f"Known{hint}", set(self.known))] = _literal(values)
        return of("str", "str")

    def _record(self, hint: str, node: Schema, sent: bool) -> Type:
        named = hint in self._building.values()
        cls = hint
        number = 2
        # ``named`` passes a schema's own name; an inline hint must not take one.
        while cls in self.classes or cls in self.aliases or (cls in self.own and not named):
            cls = f"{hint}{number}"
            number += 1
        found = self.classes[cls] = Class(cls, sent, node.description)
        for key, prop in (node.properties or {}).items():
            required = key in node.required
            constant = prop.enum[0] if len(prop.enum) == 1 and prop.type == "string" else None
            if required and isinstance(constant, str):
                found.constants[key] = constant
            t = self.type_of(prop, cls + camel(key), sent).stored()
            doc = "\n\n".join(x for x in (prop.description, t.note) if x)
            found.fields.append(Field(key, t, required, "null" in t.forms, doc))
        return of(cls, "object")

    # ---- unions --------------------------------------------------------------------------------

    def _union(self, node: Schema, hint: str, sent: bool) -> Type:
        parts = node.one_of or node.any_of
        members = [self.type_of(p, f"{hint}{i}", sent) for i, p in enumerate(parts)]
        exprs = list(dict.fromkeys(x for m in members for x in split_union(m.expr)))
        forms = frozenset[str]().union(*(m.forms for m in members))
        if len(exprs) == 1:
            return members[0]
        if "any" in forms:
            return ANY_JSON
        strings = [x for x in exprs if x in ("str", "bytes") or x.startswith("Literal[")]
        if len(strings) > 1:  # msgspec reads one kind of string: the widest
            exprs = [x for x in exprs if x not in strings] + ["str"]
        union = Type(" | ".join(exprs), forms)
        records = [self._class_of(x) for x in exprs if x != "None"]
        classes = [c for c in records if c is not None]
        tag = self._tag(node, classes) if len(classes) == len(records) else None
        if tag is not None:
            for c, value in zip(classes, tag[1], strict=True):
                if c.tag not in (None, (tag[0], value)):
                    raise ValueError(f"{c.name} would need two tags")
                c.tag = (tag[0], value)
        # Encoding needs nothing to tell members apart. Reading needs it of objects and of arrays.
        clash = any(sum(f in m.forms for m in members) > 1 for f in ("object", "array"))
        if sent or (tag is None and not clash):
            return union
        alias = hint if node.ref is None else ref_name(node.ref)
        if tag is None:
            self.untagged.append(alias)
            self.aliases[alias] = union.expr
            return Type("Raw", frozenset({"raw"}), note=f"A ``{alias}``, read by hand.")
        reader = safe(f"read_{snake(alias)}", set(self.unions))
        self.unions[reader] = Union(reader, alias, tag[0], tag[1])
        return replace(union, reader=reader)

    def _class_of(self, expr: str) -> Class | None:
        while expr in self.aliases:
            expr = self.aliases[expr]
        return self.classes.get(expr)

    def _tag(self, node: Schema, classes: list[Class]) -> tuple[str, list[str]] | None:
        """The field whose value names each member, and those values."""
        if len(classes) < 2:
            return None
        if node.discriminator is not None:
            key = node.discriminator.property_name
            names = {ref_name(ref): value for value, ref in node.discriminator.mapping.items()}
            values = [c.constants.get(key) or names.get(c.name) for c in classes]
            found = [v for v in values if v is not None]
            return (key, found) if len(found) == len(classes) else None
        for key in classes[0].constants:
            tags = [c.constants[key] for c in classes if key in c.constants]
            if len(tags) == len(classes) and len(set(tags)) == len(tags):
                return key, tags
        return None


def _literal(values: Sequence[str | int | bool]) -> str:
    return (
        "Literal["
        + ", ".join(json.dumps(v) if isinstance(v, str) else repr(v) for v in values)
        + "]"
    )


def split_union(expr: str) -> list[str]:
    """The members of a union annotation: a ``|`` inside brackets or quotes separates nothing."""
    members: list[str] = []
    depth, quoted, start = 0, False, 0
    for at, c in enumerate(expr):
        if c == '"' and expr[at - 1 : at] != "\\":
            quoted = not quoted
        elif not quoted and c in "[]":
            depth += 1 if c == "[" else -1
        elif not quoted and depth == 0 and c == "|":
            members.append(expr[start:at].strip())
            start = at + 1
    members.append(expr[start:].strip())
    return members
