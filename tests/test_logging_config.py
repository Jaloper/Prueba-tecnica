"""Tests for the logging setup."""

import logging
from collections.abc import Iterator

import pytest

from metadata_framework.logging_config import configure_logging


@pytest.fixture(autouse=True)
def restore_root_logger() -> Iterator[None]:
    """`configure_logging` changes global state; put it back after each test."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


def test_explicit_level_wins_over_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_LEVEL", "ERROR")
    configure_logging("debug")
    assert logging.getLogger().level == logging.DEBUG


def test_level_comes_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_LEVEL", "warning")
    configure_logging()
    assert logging.getLogger().level == logging.WARNING


def test_unknown_level_falls_back_to_info(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LOG_LEVEL", raising=False)
    configure_logging("not-a-level")
    assert logging.getLogger().level == logging.INFO


def test_py4j_noise_is_silenced() -> None:
    configure_logging("debug")
    assert logging.getLogger("py4j").level == logging.WARNING


def test_run_id_is_added_to_every_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("info", run_id="abc123")
    logging.getLogger("metadata_framework.engine").info("hello")

    assert "[abc123] metadata_framework.engine - hello" in capsys.readouterr().err
