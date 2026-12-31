from datetime import date
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "download_fileobj")


def test_run_transform_skips_missing_bronze_file():
    """Missing S3 file increments skipped count instead of raising."""
    from transform.clean import run_transform

    with patch("transform.clean.transform_window", side_effect=_client_error("NoSuchKey")):
        result = run_transform(start_date=date(2024, 1, 1), end_date=date(2024, 1, 3))

    assert result["skipped"] == 3
    assert result["total"] == 0
    assert result["rejected"] == 0


def test_run_transform_reraises_unexpected_s3_error():
    """Non-NoSuchKey S3 errors propagate — not silently swallowed."""
    from transform.clean import run_transform

    with patch("transform.clean.transform_window", side_effect=_client_error("AccessDenied")), pytest.raises(ClientError):
        run_transform(start_date=date(2024, 1, 1), end_date=date(2024, 1, 1))


def test_run_transform_mixed_windows():
    """Successful windows accumulate stats; missing windows increment skipped."""
    from transform.clean import run_transform

    good_stats = {"bronze": 100, "rejected": 2, "valid": 98, "drugs": 300, "reactions": 250, "date": date(2024, 1, 1)}

    def side_effect(d):
        if d == date(2024, 1, 2):
            raise _client_error("NoSuchKey")
        return good_stats

    with patch("transform.clean.transform_window", side_effect=side_effect):
        result = run_transform(start_date=date(2024, 1, 1), end_date=date(2024, 1, 3))

    assert result["total"] == 200   # 2 good windows × 100
    assert result["rejected"] == 4  # 2 good windows × 2
    assert result["skipped"] == 1
