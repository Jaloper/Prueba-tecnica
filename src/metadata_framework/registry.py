"""Generic registry that maps the names used in the YAML to Python callables.

Every extensible component (transformations, validation rules, readers, writers...) has its own
`Registry`. Adding a component means decorating a function; the engine never changes.
"""

from collections.abc import Callable, Iterator
from typing import Generic, TypeVar

T = TypeVar("T", bound=Callable[..., object])


class RegistryError(LookupError):
    """Raised when a name is unknown or registered twice."""


class Registry(Generic[T]):
    """A named dict of components, filled with the `register` decorator."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self._items: dict[str, T] = {}

    def register(self, name: str) -> Callable[[T], T]:
        """Decorator that registers a component under `name` (the value used in the YAML)."""

        def decorator(component: T) -> T:
            if name in self._items:
                raise RegistryError(f"{self.kind} '{name}' is already registered")
            self._items[name] = component
            return component

        return decorator

    def get(self, name: str) -> T:
        """Return the component registered under `name`, or fail listing the available ones."""
        try:
            return self._items[name]
        except KeyError:
            available = ", ".join(sorted(self._items)) or "none"
            raise RegistryError(f"unknown {self.kind} '{name}'. Available: {available}") from None

    def names(self) -> list[str]:
        """Registered names, sorted."""
        return sorted(self._items)

    def __contains__(self, name: object) -> bool:
        return name in self._items

    def __iter__(self) -> Iterator[str]:
        return iter(self.names())

    def __len__(self) -> int:
        return len(self._items)
