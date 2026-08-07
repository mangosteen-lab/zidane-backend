"""`.env` loading.

The precedence rules are the whole point of the file, and getting one backwards is silent:
the server starts, reads a different database, and nothing says so. These pin all three.
"""
from __future__ import annotations

import os

import pytest

from app.env_file import load_env_file


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for key in ("ZIDANE_ENV_FILE", "ZIDANE_MONGO_URI", "ZIDANE_TEST_KEY"):
        monkeypatch.delenv(key, raising=False)


def write(tmp_path, text: str):
    path = tmp_path / ".env"
    path.write_text(text, encoding="utf-8")
    return path


def test_values_are_read_into_the_environment(tmp_path, monkeypatch):
    path = write(tmp_path, "ZIDANE_MONGO_URI=mongodb://from-file:27017\n")
    assert load_env_file(path, force=True) == {
        "ZIDANE_MONGO_URI": "mongodb://from-file:27017"}
    assert os.environ["ZIDANE_MONGO_URI"] == "mongodb://from-file:27017"


def test_the_real_environment_wins(tmp_path, monkeypatch):
    """`ZIDANE_MONGO_URI=... make run` has to beat the file, or a one-off override is a
    silent no-op."""
    monkeypatch.setenv("ZIDANE_MONGO_URI", "mongodb://from-shell:27017")
    path = write(tmp_path, "ZIDANE_MONGO_URI=mongodb://from-file:27017\n")
    assert load_env_file(path, force=True) == {}
    assert os.environ["ZIDANE_MONGO_URI"] == "mongodb://from-shell:27017"


def test_an_empty_env_file_setting_disables_loading(tmp_path, monkeypatch):
    """What keeps `make test` and the E2E harness hermetic — including against an
    explicit path, so the flag means "no dotenv", not "no default"."""
    monkeypatch.setenv("ZIDANE_ENV_FILE", "")
    path = write(tmp_path, "ZIDANE_MONGO_URI=mongodb://from-file:27017\n")
    assert load_env_file(path, force=True) == {}
    assert "ZIDANE_MONGO_URI" not in os.environ


def test_comments_blank_lines_export_and_quotes(tmp_path):
    path = write(tmp_path, """
# a comment
   # an indented comment

export ZIDANE_TEST_KEY="quoted value"
ZIDANE_MONGO_URI='mongodb://quoted:27017'
not_a_pair
""")
    applied = load_env_file(path, force=True)
    assert applied["ZIDANE_TEST_KEY"] == "quoted value"
    assert applied["ZIDANE_MONGO_URI"] == "mongodb://quoted:27017"


def test_a_missing_file_is_not_an_error(tmp_path):
    assert load_env_file(tmp_path / "nope.env", force=True) == {}


def test_settings_read_the_file(tmp_path, monkeypatch):
    """The wiring that matters: get_settings() must load the file *before* the dataclass
    fields read os.environ, since a default_factory runs at construction."""
    import app.settings as settings_module

    path = write(tmp_path, "ZIDANE_MONGO_URI=mongodb://wired:27017\n")
    monkeypatch.setenv("ZIDANE_ENV_FILE", str(path))
    monkeypatch.setattr(settings_module, "_settings", None)
    monkeypatch.setattr("app.env_file._LOADED", False)

    assert settings_module.get_settings().mongo_uri == "mongodb://wired:27017"
