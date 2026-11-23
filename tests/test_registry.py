"""Tests for the generic component registry."""

import pytest

from metadata_framework.registry import Registry, RegistryError
from metadata_framework.transformations import TRANSFORMATIONS


def test_register_and_get_return_the_same_function() -> None:
    registry: Registry = Registry("thing")

    @registry.register("double")
    def double(value: int) -> int:
        return value * 2

    assert registry.get("double") is double
    assert double(2) == 4  # the decorator returns the original function


def test_unknown_name_lists_available_components() -> None:
    registry: Registry = Registry("thing")
    registry.register("b")(lambda: None)
    registry.register("a")(lambda: None)

    with pytest.raises(RegistryError, match=r"unknown thing 'c'\. Available: a, b"):
        registry.get("c")


def test_unknown_name_in_empty_registry() -> None:
    with pytest.raises(RegistryError, match="Available: none"):
        Registry("thing").get("anything")


def test_duplicate_registration_is_rejected() -> None:
    registry: Registry = Registry("thing")
    registry.register("same")(lambda: None)

    with pytest.raises(RegistryError, match="already registered"):
        registry.register("same")(lambda: None)


def test_names_membership_and_length() -> None:
    registry: Registry = Registry("thing")
    for name in ("zeta", "alpha"):
        registry.register(name)(lambda: None)

    assert registry.names() == ["alpha", "zeta"]
    assert list(registry) == ["alpha", "zeta"]
    assert "alpha" in registry
    assert "missing" not in registry
    assert len(registry) == 2


def test_transformations_registry_exists() -> None:
    assert isinstance(TRANSFORMATIONS, Registry)
    assert TRANSFORMATIONS.kind == "transformation"
