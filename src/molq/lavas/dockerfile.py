"""The images a Dockerfile names, found the way BuildKit reads the file.

willmat ``prepare`` checks and ``render_backend_dockerfile`` rewrites the same
images. Both work here on one reading of the file, so that nothing is built that
was not checked: continued lines, comments, heredocs and ``ONBUILD`` included.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass

from molq.lavas.failures import refused

_PIN = re.compile(r".+@sha256:[0-9a-f]{64}")
# BuildKit also takes "//" for "syntax"; molq does for each directive.
_DIRECTIVE = re.compile(r"\s*(?:#|//)\s*(\w+)\s*=\s*(\S*).*")
_CONTINUED = re.compile(r"(?<!\\)\\[ \t]*$")
_SHELL_WORD = re.compile(
    r"""(?:\\.|'[^']*'|"(?:\\.|[^"\\])*"|\$\{[^}]*\}|[^\s'"\\])+""", re.S
)
_HEREDOC = re.compile(r"\d*<<(-?)([^<]+)")
_REMOTE = re.compile(r"(https?://|git@)")


@dataclass(frozen=True)
class Base:
    """A pinned image and its place, ``text[start:end]``, in the Dockerfile."""

    reference: str
    start: int
    end: int


@dataclass(frozen=True)
class _Word:
    text: str
    places: tuple[int, ...]  # of every character, in the Dockerfile

    def base(self, start: int, end: int) -> Base:
        places = self.places[start:end]
        return Base(self.text[start:end], places[0], places[-1] + 1)


@dataclass(frozen=True)
class _Instruction:
    verb: str
    flags: tuple[_Word, ...]
    words: tuple[_Word, ...]
    array: tuple[str, ...] | None  # the words of the JSON form of COPY and ADD
    onbuild: bool


def pinned_bases(text: str) -> list[Base]:
    """Every external image of the Dockerfile, in order, its frontend included.

    Raises:
        MolqError: an image is not pinned by digest, or an instruction reads the
            local build context, which Lavas does not get.
    """
    bases = _directives(text)
    stages: list[str] = []  # the name of each stage so far, "" without one
    for instruction in _instructions(text):
        verb, words = instruction.verb, instruction.words
        earlier = [] if instruction.onbuild else stages[:-1]
        if verb == "FROM":
            named = [words[0].base(0, len(words[0].text))] if words else []
            earlier = stages
        else:
            named = _flag_images(instruction)
        for base in named:
            if _PIN.fullmatch(base.reference):
                bases.append(base)
            elif not _is_stage(base.reference, earlier, by_index=verb == "COPY"):
                raise refused(
                    "all external FROM images must be digest pinned, also in --from",
                    image=base.reference,
                )
        if verb == "FROM":
            alias = len(words) > 2 and words[1].text.upper() == "AS"
            stages = [*stages, words[2].text.lower() if alias else ""]
        elif verb in {"COPY", "ADD"} and not named and not instruction.onbuild:
            _check_sources(instruction)
    if not stages:
        raise refused("all external FROM images must be digest pinned: there is none")
    return bases


def _is_stage(name: str, earlier: list[str], *, by_index: bool) -> bool:
    if by_index and name.isascii() and name.isdigit():
        return int(name) < len(earlier)
    return name.lower() in earlier


def _flag_images(instruction: _Instruction) -> list[Base]:
    """Images of ``COPY --from=`` and ``RUN --mount=...,from=``."""
    found = []
    for flag in instruction.flags:
        if instruction.verb == "RUN":
            _check_mount(flag.text)
        if instruction.verb == "COPY":
            pattern = r"^--from=(.*)"
        elif instruction.verb == "RUN":
            pattern = r"(?:--mount=|,)\s*from\s*=([^,]*)"
        else:
            continue
        for match in re.finditer(pattern, flag.text, re.I):
            if not match.group(1):
                raise refused("--from names no image", flag=flag.text)
            found.append(flag.base(*match.span(1)))
    return found


def _check_mount(flag: str) -> None:
    """Refuse a bind mount without ``from``: it reads the local build context."""
    name, _, value = flag.partition("=")
    if name.lower() != "--mount":
        return
    pairs = [field.partition("=") for field in value.split(",")]
    fields = {key.strip().lower(): text for key, _, text in pairs}
    # A bind mount is the default, and whatever else is unknown may be one.
    kind = fields.get("type", "bind").lower()
    if "from" not in fields and kind not in {"cache", "tmpfs", "secret", "ssh"}:
        raise refused(
            "Lavas ImageBuild receives only the Dockerfile text, so a bind mount "
            "needs from=",
            flag=flag,
        )


def _check_sources(instruction: _Instruction) -> None:
    verb, array = instruction.verb, instruction.array
    texts = [word.text for word in instruction.words] if array is None else array
    sources = list(texts[:-1])
    if not sources:
        raise refused(f"{verb} needs a source and a destination")
    remote = verb == "ADD" and all(map(_REMOTE.match, sources))
    # The JSON form has no heredocs.
    inline = array is None and all(
        source.startswith("<<") and _HEREDOC.fullmatch(source) for source in sources
    )
    if not remote and not inline:
        raise refused(
            "Lavas ImageBuild receives only the Dockerfile text, so "
            f"{verb} cannot read the local build context",
            instruction=" ".join([verb, *sources])[:200],
        )


# -- reading -----------------------------------------------------------------------


def _instructions(text: str) -> Iterator[_Instruction]:
    lines = _lines(text)
    line, places = "", []
    for start, physical in lines:
        content = physical.lstrip()
        if not content or content.startswith("#"):
            continue  # Also between continued lines.
        more = _CONTINUED.search(physical)
        end = more.start() if more else len(physical)
        line += physical[:end]
        places = [*places, *range(start, start + end)]
        if more:
            continue
        yield from _instruction(line, places)
        _skip_heredocs(line, lines)
        line, places = "", []
    yield from _instruction(line, places)


def _lines(text: str) -> Iterator[tuple[int, str]]:
    """Physical lines with their offset; only a newline ends one."""
    start = 1 if text.startswith("\ufeff") else 0
    for line in text[start:].split("\n"):
        yield start, line.rstrip("\r")
        start += len(line) + 1


def _directives(text: str) -> list[Base]:
    """The frontend that the first lines name: BuildKit runs this image."""
    frontends = []
    for number, (start, line) in enumerate(_lines(text)):
        if number == 0 and line.startswith("#!"):
            continue
        directive = _DIRECTIVE.fullmatch(line)
        if directive is None:
            break
        name, value = directive.group(1).lower(), directive.group(2)
        if name == "escape" and value != "\\":
            raise refused("the escape directive of a Dockerfile is not supported")
        if name == "syntax":
            if not _PIN.fullmatch(value):
                raise refused(
                    "the syntax directive names an image that BuildKit runs; it "
                    "must be digest pinned",
                    image=value,
                )
            first, last = directive.span(2)
            frontends.append(Base(value, start + first, start + last))
    return frontends


def _instruction(line: str, places: list[int]) -> Iterator[_Instruction]:
    words = [
        _Word(match.group(), tuple(places[slice(*match.span())]))
        for match in re.finditer(r"\S+", line)
    ]
    onbuild = bool(words) and words[0].text.upper() == "ONBUILD"
    if onbuild:
        words = words[1:]
    if not words:
        return
    verb, rest = words[0].text.upper(), words[1:]
    count = 0
    while count < len(rest) and rest[count].text.startswith("--"):
        count += 1
    flags = tuple(rest[:count])
    if verb in {"FROM", "COPY", "ADD", "RUN"}:
        for flag in flags:
            if re.search(r"""['"\\]""", flag.text):
                raise refused(
                    "write the flags of a Dockerfile without quotes and backslashes",
                    flag=flag.text,
                )
    words = rest[count:]
    array = _array(line, words, places) if verb in {"COPY", "ADD"} else None
    yield _Instruction(verb, flags, tuple(words), array, onbuild)


def _array(line: str, words: list[_Word], places: list[int]) -> tuple[str, ...] | None:
    """The JSON form of ``COPY`` and ``ADD``, else ``None``, as BuildKit decides."""
    if not words or not words[0].text.startswith("["):
        return None
    try:
        array = json.loads(line[places.index(words[0].places[0]) :])
    except ValueError:
        return None
    if not all(isinstance(item, str) for item in array):
        raise refused("the JSON form takes only strings", instruction=line[:200])
    return tuple(array)


def _skip_heredocs(line: str, lines: Iterator[tuple[int, str]]) -> None:
    """Pass over the texts that ``RUN``, ``COPY`` or ``ADD`` takes from below."""
    if "<<" not in line or not re.match(
        r"\s*(ONBUILD\s+)?(RUN|COPY|ADD)\s", line, re.I
    ):
        return
    if _SHELL_WORD.sub("", line).strip():
        raise refused("unbalanced quotes beside <<", instruction=line[:200])
    for word in _SHELL_WORD.findall(line):
        heredoc = _HEREDOC.fullmatch(word)
        if heredoc is None:
            continue
        name = re.sub(r"""['"\\]""", "", heredoc.group(2))
        for _, body in lines:
            if (body.lstrip("\t") if heredoc.group(1) else body) == name:
                break
        else:
            raise refused("a heredoc does not end", name=name)
