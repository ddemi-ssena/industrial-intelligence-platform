class DatasetError(Exception):
    """Base error for dataset download, verification, and loading."""


class DownloadError(DatasetError):
    pass


class ChecksumMismatchError(DatasetError):
    def __init__(self, expected: str, actual: str) -> None:
        super().__init__(f"checksum mismatch: expected {expected}, got {actual}")
        self.expected = expected
        self.actual = actual


class SchemaError(DatasetError):
    pass
