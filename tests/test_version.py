import importlib.metadata

import use_sqs


def test_version_matches_installed_metadata():
    assert use_sqs.__version__ == importlib.metadata.version("use-sqs")
