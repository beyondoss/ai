"""The module: classes, aliases, readers of tagged unions, and one function per operation."""

from __future__ import annotations

import re
from dataclasses import dataclass

from names import BUILTINS, camel, safe, snake
from schemas import RESERVED, Class, Schemas, Type, Union, of, split_union
from spec import Body, Operation, Parameter, PathItem, Schema, Spec, ref_name

_IMPORTS = {
    "collections.abc": ("Callable", "Sequence"),
    "dataclasses": ("dataclass", "field"),
    "typing": ("Final", "Generic", "Literal", "Never", "TypeAlias", "TypeVar"),
    "urllib.parse": ("quote", "urlencode"),
}
_MSGSPEC = ("UNSET", "Raw", "Struct", "UnsetType")

_REQUEST = '''
A = TypeVar("A")
F = TypeVar("F")


@dataclass(frozen=True, slots=True, kw_only=True)
class Request:
    """One HTTP request of an operation."""

    method: str
    #: Filled in and percent-encoded.
    path: str
    query: tuple[tuple[str, str], ...] = ()
    #: Kept out of ``repr``, as ``body`` is: either may hold a caller's secret.
    headers: tuple[tuple[str, str], ...] = field(default=(), repr=False)
    #: The JSON body.
    body: bytes | None = field(default=None, repr=False)
    #: The media type of a body that is not JSON: the caller sends the content itself.
    upload: str | None = None

    @property
    def target(self) -> str:
        """``path`` with its query. A space is ``%20``, never ``+``."""
        if not self.query:
            return self.path
        return f"{self.path}?{urlencode(self.query, quote_via=quote)}"


@dataclass(frozen=True, slots=True, kw_only=True)
class Operation(Request, Generic[A, F]):
    """A request and how its answer is read."""

    #: Reads a whole answer.
    answer: Callable[[bytes], A]
    #: Reads one line of an answer that is streamed as NDJSON.
    frame: Callable[[bytes], F]
'''

#: Fields a ``repr`` hides, whatever their type; and those hidden when they are text (``stdin`` is
#: also a flag, which is no secret). A URL can carry a secret in its query.
_SECRET = frozenset({"env", "token"})
_SECRET_TEXT = frozenset({"stdin", "url"})

_HIDDEN = """
def _shown(value: Struct, secret: tuple[str, ...]) -> str:
    '''``repr(value)``, with what ``secret`` names as ``'***'``.'''
    parts: list[str] = []
    for name in value.__struct_fields__:
        field_value: object = getattr(value, name)
        hidden = name in secret and field_value is not None and field_value is not UNSET
        parts.append(f"{name}={'***' if hidden else field_value!r}")
    return f"{type(value).__name__}({', '.join(parts)})"
"""

_PAIRS = """
_Value: TypeAlias = "str | int | float | bool | Sequence[str] | Sequence[int] | None"


def _pairs(*items: tuple[str, _Value]) -> tuple[tuple[str, str], ...]:
    out: list[tuple[str, str]] = []
    for name, value in items:
        if value is None:
            continue
        if isinstance(value, bool):
            out.append((name, "true" if value else "false"))
        elif isinstance(value, (str, int, float)):
            out.append((name, str(value)))
        else:
            out.extend((name, str(v)) for v in value)
    return tuple(out)
"""

_HELPERS = {
    "_segment": """
def _segment(value: str | int) -> str:
    return quote(str(value), safe="")
""",
    "_raw": """
def _raw(data: bytes) -> bytes:
    return data
""",
    "_nothing": """
def _nothing(data: bytes) -> None:
    return None
""",
    "_no_frames": """
def _no_frames(data: bytes) -> Never:
    raise TypeError("this operation does not stream")
""",
    "_or_empty": """
def _or_empty(read: Callable[[bytes], A]) -> Callable[[bytes], A | None]:
    return lambda data: read(data) if data else None
""",
}


def docstring(text: str, indent: str) -> str:
    text = text.strip().replace("\\", "\\\\").replace('"""', "'''")
    if not text:
        return ""
    if text.endswith('"'):
        text += " "
    lines = f'"""{text}"""'.split("\n")
    return "".join(f"{indent}{line}".rstrip() + "\n" for line in lines)


@dataclass
class _Answer:
    annotation: str
    decode: str


class Renderer:
    def __init__(self, spec: Spec) -> None:
        self.spec = spec
        self.schemas = Schemas(spec)
        self.decoders: dict[str, str] = {}
        self.functions: list[str] = []
        self.unused: list[str] = []

    # ---- references ----------------------------------------------------------------------------

    def parameter(self, p: Parameter) -> Parameter:
        return p if p.ref is None else self.spec.components.parameters[ref_name(p.ref)]

    def request_body(self, b: Body) -> Body:
        return b if b.ref is None else self.spec.components.request_bodies[ref_name(b.ref)]

    def response(self, b: Body) -> Body:
        return b if b.ref is None else self.spec.components.responses[ref_name(b.ref)]

    def parameters(self, item: PathItem, op: Operation) -> list[Parameter]:
        found = {
            (p.place, p.name): p for p in map(self.parameter, (*item.parameters, *op.parameters))
        }
        return list(found.values())

    def operations(self) -> list[tuple[str, str, PathItem, Operation]]:
        return [
            (m, path, item, op)
            for path, item in self.spec.paths.items()
            for m, op in item.operations()
        ]

    def reach(self) -> None:
        for _, _, item, op in self.operations():
            for p in self.parameters(item, op):
                self.schemas.reach(p.schema or Schema(type="string"), sent=True)
            if op.request_body is not None:
                for media in self.request_body(op.request_body).content.values():
                    if media.schema is not None:
                        self.schemas.reach(media.schema, sent=True)
            for status, answer in op.responses.items():
                for media in self.response(answer).content.values():
                    if media.schema is not None and status.startswith("2"):
                        self.schemas.reach(media.schema, sent=False)
        # Schemas no operation uses (an error's, say) are generated too, as received.
        for name in self.schemas.schemas:
            if not {(name, True), (name, False)} & self.schemas.reached:
                self.unused.append(name)
        for name in self.unused:
            self.schemas.reach(Schema(ref=f"#/components/schemas/{name}"), sent=False)

    # ---- decoders ------------------------------------------------------------------------------

    def decode(self, t: Type) -> _Answer:
        """How a received ``t`` is read from its own bytes."""
        if t.reader is not None:
            return _Answer(f"{t.expr} | UnknownVariant", t.reader)
        if t.expr == "Raw":
            return _Answer("bytes", "_raw")
        name = "_" + snake(t.expr).upper()
        number = 2
        while self.decoders.get(name, t.expr) != t.expr:
            name = f"_{snake(t.expr).upper()}_{number}"
            number += 1
        self.decoders[name] = t.expr
        return _Answer(t.expr, f"{name}.decode")

    def answers(self, op: Operation, hint: str) -> tuple[_Answer, _Answer]:
        """The whole answer and one line of a streamed one, from every success the spec lists."""
        whole: dict[str, Type] = {}
        line: dict[str, Type] = {}
        other = empty = False
        for status, raw in op.responses.items():
            if not status.startswith("2"):
                continue
            content = self.response(raw).content
            empty = empty or not content
            for media_type, media in content.items():
                if "ndjson" in media_type:
                    t = self.schemas.type_of(media.schema or Schema(), f"{hint}Frame", False)
                    line[t.expr] = t
                elif media_type.endswith("json"):
                    t = self.schemas.type_of(media.schema or Schema(), f"{hint}Response", False)
                    whole[t.expr] = t
                else:
                    other = True
        frame = self.one(line, hint) if line else _Answer("Never", "_no_frames")
        if whole:
            answer = self.one(whole, hint)
            if empty:
                answer = _Answer(f"{answer.annotation} | None", f"_or_empty({answer.decode})")
        elif other:
            answer = _Answer("bytes", "_raw")
        else:
            answer = _Answer("None", "_nothing")
        return answer, frame

    def one(self, types: dict[str, Type], hint: str) -> _Answer:
        if len(types) == 1:
            return self.decode(next(iter(types.values())))
        forms = [f for t in types.values() for f in t.forms]
        if forms.count("object") > 1:
            self.schemas.untagged.append(f"{hint} ({' | '.join(types)})")
            return _Answer("bytes", "_raw")
        return self.decode(of(" | ".join(types), *forms))

    # ---- operations ----------------------------------------------------------------------------

    def operation(self, method: str, path: str, item: PathItem, op: Operation) -> None:
        wanted = op.operation_id or f"{method} {path}"
        name = safe(
            snake(wanted), BUILTINS | RESERVED | {f.split("(")[0][4:] for f in self.functions}
        )
        hint = camel(wanted)
        parameters = self.parameters(item, op)
        in_path = sorted(
            (p for p in parameters if p.place == "path"), key=lambda p: path.find(f"{{{p.name}}}")
        )
        rest = [p for p in parameters if p.place != "path"]
        taken = BUILTINS | {"body"}
        arguments: list[str] = []
        keywords: list[str] = []
        docs: list[str] = [op.summary, op.description]
        pairs: dict[str, list[str]] = {"query": [], "header": []}
        url = path
        sends: list[str] = []
        for p in (*in_path, *rest):
            attr = safe(snake(p.name), taken)
            taken = taken | {attr}
            t = self.schemas.type_of(
                p.schema or Schema(type="string"), f"{hint}{camel(p.name)}", True
            )
            if p.description:
                docs.append(f"``{attr}``: {p.description}")
            if p.place == "path":
                arguments.append(f"{attr}: {t.expr}")
                url = url.replace(f"{{{p.name}}}", f"{{_segment({attr})}}")
                continue
            if p.place not in pairs:
                raise ValueError(f"{name}: a parameter in {p.place} is not supported")
            expr, default = t.expr, ""
            if "array" in t.forms:
                expr = f"Sequence[{expr.removeprefix('list[').removesuffix(']')}]"
                default = "" if p.required else " = ()"
            elif not p.required:
                expr, default = expr if "null" in t.forms else f"{expr} | None", " = None"
            keywords.append(f"{attr}: {expr}{default}")
            pairs[p.place].append(f'("{p.name}", {attr})')
        if op.request_body is not None:
            body = self.request_body(op.request_body)
            media_type, media = next(iter(body.content.items()))
            if body.description:
                docs.append(body.description)
            if media_type.endswith("json"):
                t = self.schemas.type_of(media.schema or Schema(), f"{hint}Body", True)
                if body.required:
                    arguments.append(f"body: {t.expr}")
                    sends.append("body=msgspec.json.encode(body)")
                else:
                    arguments.append(f"body: {t.expr} | None = None")
                    sends.append("body=None if body is None else msgspec.json.encode(body)")
            else:
                sends.append(f'upload="{media_type}"')
        answer, frame = self.answers(op, hint)
        named = (("query", pairs["query"]), ("headers", pairs["header"]))
        sends[:0] = [f"{key}=_pairs({', '.join(values)})" for key, values in named if values]
        where = f'f"{url}"' if "{" in url else f'"{url}"'
        fields = [f'method="{method.upper()}"', f"path={where}", *sends]
        fields += [f"answer={answer.decode}", f"frame={frame.decode}"]
        signature = ", ".join(arguments + (["*", *keywords] if keywords else []))
        doc = docstring("\n\n".join(d for d in docs if d), "    ")
        self.functions.append(
            f"def {name}({signature}) -> Operation[{answer.annotation}, {frame.annotation}]:\n"
            f"{doc}    return Operation({', '.join(fields)},)\n"
        )

    # ---- classes -------------------------------------------------------------------------------

    def record(self, c: Class) -> str:
        options = "frozen=True, kw_only=True"
        if c.sent:
            options += ", omit_defaults=True"
        if c.tag is not None:
            options += f', tag_field="{c.tag[0]}", tag="{c.tag[1]}"'
        fields = [f for f in c.fields if c.tag is None or f.key != c.tag[0]]
        used = {word for f in fields for word in re.findall(r"\w+", f.type.expr)}
        secret: list[str] = []
        taken: set[str] = set(used)
        lines: list[str] = []
        for f in fields:
            attr = safe(snake(f.key), taken)
            taken.add(attr)
            expr, default = f.type.expr, ""
            if f.key in _SECRET or (f.key in _SECRET_TEXT and "str" in split_union(expr)):
                secret.append(attr)
            if not f.required:
                if c.sent and f.nullable:
                    members = [m for m in split_union(expr) if m != "None"]
                    expr, default = " | ".join([*members, "UnsetType", "None"]), "UNSET"
                else:
                    expr = expr if f.nullable or "any" in f.type.forms else f"{expr} | None"
                    default = "None"
            if attr != f.key:
                given = f"default={default}, " if default else ""
                default = f'_field({given}name="{f.key}")'
            lines.append(
                f"    {attr}: {expr}"
                + (f" = {default}" if default else "")
                + "\n"
                + docstring(f.doc, "    ")
            )
        body = docstring(c.doc, "    ") + "".join(lines)
        if secret:
            names = "".join(f'"{name}", ' for name in secret)
            body += f"\n    def __repr__(self) -> str:\n        return _shown(self, ({names}))\n"
        return f"class {c.name}(Struct, {options}):\n{body or '    pass' + chr(10)}"

    def aliases(self) -> list[str]:
        """Aliases are values: each comes after the aliases it names."""
        out: dict[str, str] = {}
        visiting: set[str] = set()

        def put(name: str) -> None:
            if name in out:
                return
            visiting.add(name)
            expr = self.schemas.aliases[name]
            for word in re.findall(r"\w+", expr):
                if word in visiting:
                    expr = "object"  # a type that contains itself
                elif word in self.schemas.aliases:
                    put(word)
            visiting.discard(name)
            out[name] = f"{name}: TypeAlias = {expr}\n"

        for name in self.schemas.aliases:
            put(name)
        return list(out.values())

    def readers(self) -> list[str]:
        unions: list[Union] = list(self.schemas.unions.values())
        if not unions:
            return []
        out = [
            "class UnknownVariant(Struct, frozen=True):\n"
            '    """A member of a tagged union that this version does not know."""\n\n'
            "    tag: str\n"
            "    raw: bytes\n"
        ]
        for key in dict.fromkeys(u.tag_field for u in unions):
            out.append(f'class _TagIn{camel(key)}(Struct):\n    tag: str = _field(name="{key}")\n')
        for u in unions:
            decoder = self.decode(of(u.alias, "object")).decode
            tags = ", ".join(f'"{t}"' for t in u.tags)
            out.append(
                f"def {u.reader}(data: bytes | Raw) -> {u.alias} | UnknownVariant:\n"
                f'    """Reads a ``{u.alias}``. One whose ``{u.tag_field}`` is not known is an ``UnknownVariant``."""\n'
                "    try:\n"
                f"        return {decoder}(data)\n"
                "    except msgspec.ValidationError:\n"
                f"        tag = msgspec.json.decode(data, type=_TagIn{camel(u.tag_field)}).tag\n"
                f"        if tag in ({tags},):\n"
                "            raise\n"
                "        return UnknownVariant(tag, bytes(data))\n"
            )
        return out

    def render(self, source: str) -> str:
        self.reach()
        for method, path, item, op in self.operations():
            self.operation(method, path, item, op)
        for name in self.unused:
            self.schemas.named(name, False)
        readers = self.readers()
        for c in self.schemas.classes.values():
            if c.tag is not None:  # a tag is not a member: no alias for its one value
                self.schemas.known.pop(f"Known{c.name}{camel(c.tag[0])}", None)
        classes = [self.record(c) for c in self.schemas.classes.values()]
        known = [f"{name}: TypeAlias = {expr}\n" for name, expr in self.schemas.known.items()]
        decoders = [
            f"{name}: Final = msgspec.json.Decoder({expr})\n"
            for name, expr in self.decoders.items()
        ]
        body = [_REQUEST, *classes, "".join(known), "".join(self.aliases()), "".join(decoders)]
        functions = "\n\n".join(self.functions)
        helpers = [text for name, text in _HELPERS.items() if re.search(rf"\b{name}\b", functions)]
        if any("_shown(self" in c for c in classes):
            helpers.append(_HIDDEN)
        if "_pairs(" in functions:
            helpers.append(_PAIRS)
        text = "\n\n".join(x for x in (*body, *helpers, *readers, functions) if x)
        code = re.sub(r'""".*?"""|#[^\n]*', "", text, flags=re.S)
        used = set(re.findall(r"\w+", code))
        head = [
            f'"""Generated by wiregen from {source}. Do not edit."""\n',
            "from __future__ import annotations\n",
        ]
        for module, names in _IMPORTS.items():
            if wanted := [n for n in names if n in used]:
                head.append(f"from {module} import {', '.join(wanted)}")
        head.append("\nimport msgspec")
        if wanted := [n for n in _MSGSPEC if n in used]:
            head.append(f"from msgspec import {', '.join(wanted)}")
        if "_field" in used:
            head.append("from msgspec import field as _field")
        return "\n".join(head) + "\n\n" + text.lstrip("\n")


def generate(spec: Spec, source: str) -> tuple[str, list[str]]:
    renderer = Renderer(spec)
    return renderer.render(source), renderer.schemas.untagged
