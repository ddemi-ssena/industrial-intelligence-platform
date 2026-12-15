"""Smoke test: the package is installed in the workspace and importable."""

import iip_processor


def test_package_is_importable() -> None:
    assert iip_processor.__version__ == "0.1.0"
