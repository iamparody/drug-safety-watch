from __future__ import annotations

# Thresholds based on observed data: weekday ~3,500 records/day, weekend ~500
MIN_RECORDS_PER_RUN = 100
MAX_REJECTION_RATE = 0.05


def check_volume(records_fetched: int | None, min_records: int = MIN_RECORDS_PER_RUN) -> None:
    """Raise if ingestion returned suspiciously few records. Skip on first run."""
    if records_fetched is None:
        print("Volume check skipped: no prior watermark (first run).")
        return
    if records_fetched < min_records:
        raise ValueError(
            f"Volume check failed: {records_fetched:,} records fetched, "
            f"expected >= {min_records:,}. API may be down or window is empty."
        )
    print(f"Volume check passed: {records_fetched:,} records.")


def check_rejection_rate(
    total: int,
    rejected: int,
    max_rate: float = MAX_REJECTION_RATE,
) -> None:
    """Raise if the transform rejection rate exceeds threshold."""
    if total == 0:
        raise ValueError("Rejection rate check failed: no records processed.")
    rate = rejected / total
    if rate > max_rate:
        raise ValueError(
            f"Rejection rate check failed: {rejected:,}/{total:,} = {rate:.1%} rejected, "
            f"threshold is {max_rate:.0%}. Source schema may have changed."
        )
    print(f"Rejection rate check passed: {rejected:,}/{total:,} = {rate:.1%} rejected.")
