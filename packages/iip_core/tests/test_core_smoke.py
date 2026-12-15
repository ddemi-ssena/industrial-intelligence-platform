"""Smoke test: the package is installed in the workspace and importable."""

import iip_core


def test_package_is_importable() -> None:
    assert iip_core.__version__ == "0.1.0"
