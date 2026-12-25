"""The parts of an OpenAPI 3.0 file that decide the output.

Everything else is ignored, except the schema keywords that change a shape and are not supported:
those stop the generator.
"""

from __future__ import annotations

from collections.abc import Iterator

import msgspec
from msgspec import Struct, field

METHODS = ("get", "put", "post", "patch", "delete")


class Discriminator(Struct, frozen=True, rename="camel"):
    property_name: str
    mapping: dict[str, str] = {}


class Schema(Struct, frozen=True):
    ref: str | None = field(default=None, name="$ref")
    type: str | None = None
    format: str | None = None
    description: str = ""
    enum: list[str | int | bool | None] = []
    nullable: bool = False
    properties: dict[str, Schema] | None = None
    required: list[str] = []
    items: Schema | None = None
    additional: Schema | bool | None = field(default=None, name="additionalProperties")
    one_of: list[Schema] = field(default_factory=list["Schema"], name="oneOf")
    any_of: list[Schema] = field(default_factory=list["Schema"], name="anyOf")
    all_of: list[Schema] = field(default_factory=list["Schema"], name="allOf")
    discriminator: Discriminator | None = None
    const: object = None
    prefix_items: object = field(default=None, name="prefixItems")
    pattern_properties: object = field(default=None, name="patternProperties")

    def __post_init__(self) -> None:
        if (self.const, self.prefix_items, self.pattern_properties) != (None, None, None):
            raise ValueError("`const`, `prefixItems` and `patternProperties` are not supported")

    def parts(self) -> Iterator[Schema]:
        """The schemas directly inside this one."""
        yield from (self.properties or {}).values()
        yield from (*self.one_of, *self.any_of, *self.all_of)
        if self.items is not None:
            yield self.items
        if isinstance(self.additional, Schema):
            yield self.additional


class Media(Struct, frozen=True):
    schema: Schema | None = None


class Parameter(Struct, frozen=True):
    ref: str | None = field(default=None, name="$ref")
    name: str = ""
    place: str = field(default="", name="in")
    required: bool = False
    description: str = ""
    schema: Schema | None = None


class Body(Struct, frozen=True):
    """A request body or a response."""

    ref: str | None = field(default=None, name="$ref")
    description: str = ""
    required: bool = False
    content: dict[str, Media] = {}


class Operation(Struct, frozen=True, rename="camel"):
    operation_id: str = ""
    summary: str = ""
    description: str = ""
    parameters: list[Parameter] = []
    request_body: Body | None = None
    responses: dict[str, Body] = {}


class PathItem(Struct, frozen=True):
    parameters: list[Parameter] = []
    get: Operation | None = None
    put: Operation | None = None
    post: Operation | None = None
    patch: Operation | None = None
    delete: Operation | None = None

    def operations(self) -> Iterator[tuple[str, Operation]]:
        found = (self.get, self.put, self.post, self.patch, self.delete)
        yield from ((m, op) for m, op in zip(METHODS, found, strict=True) if op is not None)


class Components(Struct, frozen=True, rename="camel"):
    schemas: dict[str, Schema] = {}
    parameters: dict[str, Parameter] = {}
    request_bodies: dict[str, Body] = {}
    responses: dict[str, Body] = {}


class Spec(Struct, frozen=True):
    paths: dict[str, PathItem]
    components: Components = field(default_factory=Components)


def load(text: bytes) -> Spec:
    return msgspec.json.decode(text, type=Spec)


def ref_name(ref: str) -> str:
    return ref.rsplit("/", 1)[1]
