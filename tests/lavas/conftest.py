"""Fixtures for the Lavas external Scheduler tests."""

import pytest
from fake_lavas import certificate, lavas

__all__ = ["certificate", "lavas"]


@pytest.fixture(autouse=True)
def isolated_home(tmp_path_factory, monkeypatch):
    """A client in the real home would reach the molq service of this machine."""
    monkeypatch.setenv("HOME", str(tmp_path_factory.mktemp("home")))
