"""Check that each public name has a docstring and that ``Args:`` names each parameter.

``python docstrings.py PACKAGE [--around FILE] [--gaps FILE] [--generated MODULE]``

Public is what a module's ``__all__`` names, for the package and each submodule without a leading
underscore, with the members of those classes. A method, class or property is documented by its
docstring, an overridden one by its parent's. A field or a TypedDict key is documented under
``Attributes:`` or by a string right after it, and so is a type alias. A constructor's parameters
may stand under ``Args:`` or ``Attributes:``, of the class or of a parent.

A sync copy, which is what a module under ``_sync`` holds, never speaks of ``await``, tasks or
cancelling.

``--gaps`` names a file of what the API's document has no words for, a name to a line. They are
listed apart and are not failures. ``--generated`` names a module whose prose is the document's.
``--around`` names a module that declares what the examples take from the code around them: each
fenced ``python`` block of a docstring is then type-checked with ``pyright``. A file beside it
named ``..._sync.py`` declares the same for the examples of calls that are not ``async``.

The package is imported, so run it where the package is installed.
"""

from __future__ import annotations

import argparse
import ast
import importlib
import inspect
import itertools
import pkgutil
import re
import subprocess
import sys
import textwrap
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import get_overloads

#: What a sync copy must not say.
_ASYNC_WORDS = re.compile(r"\b(await\w*|async\w*|tasks?|cancel\w*)\b", re.IGNORECASE)
_ENTRY = re.compile(r"\*{0,2}(\w+)(?: \([^)]*\))?:")
_FENCE = re.compile(r"^([ \t]*)```python\n(.*?)^\1```", re.MULTILINE | re.DOTALL)


@dataclass
class Found:
    #: Public names looked at, and public parameters.
    names: int = 0
    parameters: int = 0
    undocumented: list[str] = field(default_factory=list[str])
    unsaid: list[str] = field(default_factory=list[str])
    gone: list[str] = field(default_factory=list[str])
    async_words: list[str] = field(default_factory=list[str])
    #: Each example, by where it is, and whether it is of async code.
    examples: dict[tuple[str, str], bool] = field(default_factory=dict[tuple[str, str], bool])


def section(doc: str, title: str) -> set[str]:
    """The names a section such as ``Args:`` describes."""
    names: set[str] = set()
    lines = iter(inspect.cleandoc(doc).splitlines())
    for line in lines:
        if line != f"{title}:":
            continue
        indent = 0
        for entry in lines:
            if not entry.strip():
                continue
            depth = len(entry) - len(entry.lstrip())
            if depth == 0:
                break
            indent = indent or depth
            if depth == indent and (found := _ENTRY.match(entry.strip())):
                names.add(found[1])
    return names


@cache
def _tree(module: str) -> ast.Module:
    return ast.parse(inspect.getsource(sys.modules[module]))


def _followed(body: list[ast.stmt]) -> Iterator[str]:
    """The names assigned in ``body`` that a string follows."""
    for statement, after in itertools.pairwise(body):
        if not (
            isinstance(after, ast.Expr)
            and isinstance(after.value, ast.Constant)
            and isinstance(after.value.value, str)
        ):
            continue
        if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
            yield statement.target.id
        elif isinstance(statement, ast.Assign):
            yield from (t.id for t in statement.targets if isinstance(t, ast.Name))


def _class_node(kind: type) -> ast.ClassDef | None:
    for node in ast.walk(_tree(kind.__module__)):
        if isinstance(node, ast.ClassDef) and node.name == kind.__name__:
            return node
    return None


class Check:
    def __init__(self, package: str, generated: str | None) -> None:
        self.package = package
        self.generated = generated
        self.found = Found()
        self.seen: set[int] = set()

    def mine(self, module: str) -> bool:
        return module == self.package or module.startswith(f"{self.package}.")

    def text(self, where: str, module: str, doc: str) -> None:
        """What every docstring is checked for."""
        sync = "._sync." in module
        if sync and module != self.generated and (word := _ASYNC_WORDS.search(doc)):
            self.found.async_words.append(f"{where}: {word[0]!r}")
        for block in _FENCE.findall(inspect.cleandoc(doc)):
            code = textwrap.dedent(textwrap.indent(block[1], "", lambda _: True))
            self.found.examples[(where, code)] = "._async." in module

    def function(self, where: str, function: Callable[..., object], doc: str | None) -> None:
        plain = inspect.unwrap(function)
        forms = [*get_overloads(plain), plain]
        takes: dict[str, bool] = {}
        refused: set[str] = set()
        for form in forms:
            each: Callable[..., object] = inspect.unwrap(getattr(form, "__func__", form))
            for parameter in inspect.signature(each).parameters.values():
                annotation = str(parameter.annotation)
                if annotation == "Never":
                    refused.add(parameter.name)
                elif parameter.name not in ("self", "cls"):
                    takes[parameter.name] = True
        for name in refused:
            takes.pop(name, None)
        self.found.parameters += len(takes)
        described = set[str]() if doc is None else section(doc, "Args")
        self.found.unsaid += [f"{where}({name})" for name in takes if name not in described]
        self.found.gone += [f"{where}({name})" for name in described - set(takes) - refused]

    def members(self, path: str, kind: type) -> None:
        parents = [k for k in kind.__mro__ if self.mine(k.__module__)]
        docs: list[str] = []
        followed: set[str] = set()
        for parent in parents:
            node = _class_node(parent)
            if node is None:
                continue
            followed.update(_followed(node.body))
            if doc := ast.get_docstring(node, clean=False):
                docs.append(doc)
        attributes = set[str]().union(*(section(doc, "Attributes") for doc in docs))
        arguments = set[str]().union(*(section(doc, "Args") for doc in docs))
        described = attributes | followed
        done: set[str] = set()
        for parent in parents:
            for name, member in vars(parent).items():
                if name in done or (name.startswith("_") and name != "__init__"):
                    continue
                done.add(name)
                self.member(
                    f"{path}.{name}",
                    kind,
                    name,
                    member=member,
                    parents=parents,
                    attributes=attributes,
                    arguments=arguments,
                )
        for parent in parents:
            for name in inspect.get_annotations(parent):
                if name.startswith("_") or name in done:
                    continue
                done.add(name)
                self.found.names += 1
                if name not in described:
                    self.found.undocumented.append(f"{path}.{name}")

    def member(
        self,
        where: str,
        kind: type,
        name: str,
        *,
        member: object,
        parents: list[type],
        attributes: set[str],
        arguments: set[str],
    ) -> None:
        is_property = isinstance(member, property)
        function: object = getattr(member, "fget", getattr(member, "__func__", member))
        if not inspect.isfunction(function):
            return
        module = function.__module__
        if name == "__init__":
            # A generated one (a dataclass's) takes the fields, which are checked as such.
            if not self.mine(module) or function.__code__.co_filename.startswith("<"):
                return
            takes = [
                p.name
                for p in inspect.signature(function).parameters.values()
                if p.name != "self" and str(p.annotation) != "Never"
            ]
            self.found.parameters += len(takes)
            said = attributes | arguments | section(function.__doc__ or "", "Args")
            self.found.unsaid += [f"{where}({n})" for n in takes if n not in said]
            return
        if not self.mine(module):
            return
        self.found.names += 1
        doc = None
        for parent in parents:
            other = vars(parent).get(name)
            inner = getattr(other, "fget", getattr(other, "__func__", other))
            if inspect.isfunction(inner):
                doc = inspect.unwrap(inner).__doc__ or inner.__doc__
                for form in get_overloads(inspect.unwrap(inner)):
                    doc = doc or getattr(form, "__func__", form).__doc__
                if doc:
                    break
        if doc is None and name not in attributes:
            self.found.undocumented.append(where)
        elif doc is not None:
            self.text(where, inspect.unwrap(function).__module__, doc)
        if not is_property:
            self.function(where, getattr(kind, name), doc)

    def module(self, module: ModuleType) -> None:
        exported: list[str] = getattr(module, "__all__", None) or [
            name
            for name, value in vars(module).items()
            if not name.startswith("_") and getattr(value, "__module__", None) == module.__name__
        ]
        if not module.__doc__:
            self.found.undocumented.append(module.__name__)
        for name in exported:
            value: object = getattr(module, name)
            if inspect.ismodule(value):
                continue
            path = f"{module.__name__}.{name}"
            if isinstance(value, type) and self.mine(value.__module__):
                if id(value) in self.seen:
                    continue
                self.seen.add(id(value))
                node = _class_node(value)
                if node is None:  # ``TypedDict("Name", ...)``
                    self.alias(path, name)
                    continue
                self.found.names += 1
                doc = ast.get_docstring(node, clean=False)
                if doc is None:
                    self.found.undocumented.append(path)
                else:
                    self.text(path, value.__module__, doc)
                self.members(path, value)
            elif inspect.isfunction(value) and self.mine(value.__module__):
                self.found.names += 1
                if value.__doc__ is None:
                    self.found.undocumented.append(path)
                else:
                    self.text(path, value.__module__, value.__doc__)
                self.function(path, value, value.__doc__)
            else:
                self.alias(path, name)

    def alias(self, path: str, name: str) -> None:
        """A name that is not a class or a function: a string follows its assignment."""
        if name in self.seen_aliases:
            return
        for module in list(sys.modules):
            if not self.mine(module) or module == self.generated:
                continue
            body = _tree(module).body
            assigned = any(
                isinstance(s, ast.Assign | ast.AnnAssign)
                and any(
                    isinstance(t, ast.Name) and t.id == name
                    for t in (s.targets if isinstance(s, ast.Assign) else [s.target])
                )
                for s in body
            )
            if assigned:
                self.seen_aliases.add(name)
                self.found.names += 1
                if name not in set(_followed(body)):
                    self.found.undocumented.append(path)
                return

    def run(self) -> Found:
        self.seen_aliases: set[str] = set()
        root = importlib.import_module(self.package)
        modules = [root]
        modules += [
            importlib.import_module(info.name)
            for info in pkgutil.iter_modules(root.__path__, f"{self.package}.")
            if not info.name.rpartition(".")[2].startswith("_")
        ]
        for module in modules:
            self.module(module)
        return self.found


def check_examples(found: Found, around: Path) -> str:
    """What ``pyright`` says of the examples, each a function of its own."""
    with TemporaryDirectory() as folder:
        places: list[str] = []
        blocking = around.with_stem(f"{around.stem}_sync")
        for index, ((where, code), is_async) in enumerate(sorted(found.examples.items())):
            start = "async def" if is_async else "def"
            file = Path(folder) / f"example_{index}.py"
            source = around.stem if is_async or not blocking.exists() else blocking.stem
            file.write_text(
                f"from {source} import *\n\n\n{start} example() -> None:\n"
                + textwrap.indent(code, "    ")
            )
            places.append(f"{file.name}: {where}")
        for names in (around, blocking):
            if names.exists():
                Path(folder, names.name).write_text(names.read_text())
        # An example may show a value and stop there.
        Path(folder, "pyrightconfig.json").write_text(
            '{"typeCheckingMode": "strict", "reportUnusedVariable": false,'
            ' "reportUnusedExpression": false, "reportWildcardImportFromLibrary": false}'
        )
        run = subprocess.run(
            ["pyright", "--pythonpath", sys.executable, "--project", folder],
            capture_output=True,
            text=True,
            check=False,
        )
        if run.returncode == 0:
            return ""
        return run.stdout + run.stderr + "\n".join(places) + "\n"


@dataclass
class Arguments:
    package: str
    around: Path | None
    gaps: Path | None
    generated: str | None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("package")
    parser.add_argument("--around", type=Path)
    parser.add_argument("--gaps", type=Path)
    parser.add_argument("--generated")
    given = parser.parse_args(namespace=Arguments("", None, None, None))
    found = Check(given.package, given.generated).run()
    gaps: set[str] = set() if given.gaps is None else set(given.gaps.read_text().split())
    found.undocumented = [n for n in found.undocumented if n not in gaps]
    wrong = {
        "without a docstring": found.undocumented,
        "parameters Args: lacks": found.unsaid,
        "parameters Args: names that are not there": found.gone,
        "sync text that speaks of async code": found.async_words,
    }
    for what, names in wrong.items():
        if names:
            print(f"{what} ({len(names)}):", *sorted(set(names)), sep="\n  ")
    problems = check_examples(found, given.around) if given.around else ""
    print(problems, end="")
    counted = {what: len(names) for what, names in wrong.items()}
    print(
        f"{found.names} public names, {found.parameters} public parameters, "
        f"{len(found.examples)} examples; "
        + ", ".join(f"{count} {what}" for what, count in counted.items())
        + (f"; {len(gaps)} the API's document has no words for" if given.gaps else "")
    )
    if problems or any(wrong.values()):
        raise SystemExit(1)


main()
