from importlib.metadata import version

import shardx


def test_version():
    # fails if the package is not installed properly
    assert version("shardx") == shardx.__version__
