import pytest

from quality.checks import check_rejection_rate, check_volume


def test_volume_passes():
    check_volume(500)


def test_volume_skips_on_first_run():
    check_volume(None)  # must not raise


def test_volume_fails_below_threshold():
    with pytest.raises(ValueError, match="Volume check failed"):
        check_volume(50)


def test_volume_custom_threshold():
    with pytest.raises(ValueError):
        check_volume(500, min_records=1000)


def test_rejection_rate_passes():
    check_rejection_rate(total=1000, rejected=10)


def test_rejection_rate_fails_above_threshold():
    with pytest.raises(ValueError, match="Rejection rate check failed"):
        check_rejection_rate(total=1000, rejected=100)


def test_rejection_rate_zero_total():
    with pytest.raises(ValueError, match="no records processed"):
        check_rejection_rate(total=0, rejected=0)


def test_rejection_rate_custom_threshold():
    with pytest.raises(ValueError):
        check_rejection_rate(total=1000, rejected=10, max_rate=0.005)
