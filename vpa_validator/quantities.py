"""Resource quantities represented as integer CPU millicores and MiB."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Mapping


@dataclass(frozen=True, order=True)
class Resources:
    cpu_milli: int = 0
    memory_mib: int = 0

    def __post_init__(self) -> None:
        if isinstance(self.cpu_milli, bool) or not isinstance(self.cpu_milli, int):
            raise TypeError("cpu_milli must be an integer")
        if isinstance(self.memory_mib, bool) or not isinstance(self.memory_mib, int):
            raise TypeError("memory_mib must be an integer")
        if self.cpu_milli < 0 or self.memory_mib < 0:
            raise ValueError("resource quantities must be non-negative")

    def __add__(self, other: "Resources") -> "Resources":
        return Resources(self.cpu_milli + other.cpu_milli, self.memory_mib + other.memory_mib)

    def __sub__(self, other: "Resources") -> "Resources":
        return Resources(self.cpu_milli - other.cpu_milli, self.memory_mib - other.memory_mib)

    def __mul__(self, factor: int) -> "Resources":
        return Resources(self.cpu_milli * factor, self.memory_mib * factor)

    def scaled(self, numerator: int, denominator: int = 100) -> "Resources":
        if denominator <= 0:
            raise ValueError("scale denominator must be positive")
        return Resources(
            (self.cpu_milli * numerator + denominator - 1) // denominator,
            (self.memory_mib * numerator + denominator - 1) // denominator,
        )

    def fits(self, capacity: "Resources") -> bool:
        return self.cpu_milli <= capacity.cpu_milli and self.memory_mib <= capacity.memory_mib

    def clamp(self, minimum: "Resources", maximum: "Resources") -> "Resources":
        return Resources(
            max(minimum.cpu_milli, min(self.cpu_milli, maximum.cpu_milli)),
            max(minimum.memory_mib, min(self.memory_mib, maximum.memory_mib)),
        )

    def replace(self, *, cpu_milli: int | None = None, memory_mib: int | None = None) -> "Resources":
        return Resources(
            self.cpu_milli if cpu_milli is None else cpu_milli,
            self.memory_mib if memory_mib is None else memory_mib,
        )

    def to_dict(self) -> dict[str, int]:
        return {"cpu_milli": self.cpu_milli, "memory_mib": self.memory_mib}

    @classmethod
    def from_dict(cls, data: Mapping[str, int]) -> "Resources":
        return cls(int(data["cpu_milli"]), int(data["memory_mib"]))

    @classmethod
    def sum(cls, values: Iterable["Resources"]) -> "Resources":
        total = cls()
        for value in values:
            total += value
        return total


def resources_by_name(values: Mapping[str, Resources]) -> dict[str, dict[str, int]]:
    return {name: value.to_dict() for name, value in values.items()}
