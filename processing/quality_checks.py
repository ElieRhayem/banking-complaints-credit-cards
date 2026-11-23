from pyspark.sql import functions as F


def add_rejection_reason(df, max_future_days=1):
    valid_id = F.coalesce(
        F.col("complaint_id_clean").rlike(r"^[0-9]+$"),
        F.lit(False),
    )

    max_date = F.date_add(
        F.current_date(),
        max_future_days,
    )

    valid_received = F.coalesce(
        F.col("received_date").isNotNull()
        & (F.col("received_date") <= max_date)
        & (
            F.col("received_date")
            >= F.lit("2011-01-01").cast("date")
        ),
        F.lit(False),
    )

    return df.withColumn(
        "rejection_reason",
        F.when(
            ~valid_id,
            F.lit("invalid_complaint_id"),
        ).when(
            ~valid_received,
            F.lit("invalid_received_date"),
        ),
    )


VALID_STATE_CODES = frozenset({
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE",
    "FL", "GA", "HI", "ID", "IL", "IN", "IA", "KS",
    "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS",
    "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY",
    "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV",
    "WI", "WY", "DC", "PR", "GU", "VI", "AS", "MP",
})


def add_state_quality_flag(df, state_column="state"):
    """
    Add a non-destructive quality classification for state codes.

    valid: recognized US state, DC, or territory
    missing: null, empty, or whitespace-only value
    invalid: non-empty unrecognized value
    """
    state = F.upper(F.trim(F.col(state_column)))

    return df.withColumn(
        "state_quality_status",
        F.when(
            F.col(state_column).isNull() | (state == ""),
            F.lit("missing"),
        ).when(
            state.isin(*sorted(VALID_STATE_CODES)),
            F.lit("valid"),
        ).otherwise(
            F.lit("invalid"),
        ),
    )
