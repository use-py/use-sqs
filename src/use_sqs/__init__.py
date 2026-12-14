"""
use-sqs - A framework-agnostic template library.
"""

from importlib.metadata import PackageNotFoundError, version as _version

try:
    __version__ = _version("use-sqs")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

from .use_sqs import SQSStore, SQSListener, useSQS, useSQSListener
from .use_sns import SNSPublisher, useSNS

__all__ = (
    "SQSStore",
    "SQSListener",
    "SNSPublisher",
    "useSQS",
    "useSQSListener",
    "useSNS",
    "__version__",
)
