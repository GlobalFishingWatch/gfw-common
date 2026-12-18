"""Module with the description of a difference between a table and its configuration."""

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Difference:
    """A value that an existing table has and its configuration does not expect."""

    actual: Any
    """The value of the existing table."""

    expected: Any
    """The value in the configuration."""

    def __str__(self) -> str:
        """Returns a description of the difference."""
        return f"is {self.actual!r}, expected {self.expected!r}"


def compare(differences: dict[str, Difference], key: str, actual: Any, expected: Any) -> None:
    """Adds a :class:`Difference` under ``key`` if the values differ."""
    if actual != expected:
        differences[key] = Difference(actual=actual, expected=expected)
