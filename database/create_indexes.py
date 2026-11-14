
from pymongo import ASCENDING, DESCENDING

from mongo_connection import get_database


def create_indexes(db):
    complaints = db["complaints"]

    # MongoDB automatically indexes _id uniquely.
    complaints.create_index(
        [("received_date", DESCENDING)],
        name="idx_received_date",
    )

    complaints.create_index(
        [("year_month", ASCENDING)],
        name="idx_year_month",
    )

    complaints.create_index(
        [("company", ASCENDING)],
        name="idx_company",
    )

    complaints.create_index(
        [("state", ASCENDING)],
        name="idx_state",
    )

    complaints.create_index(
        [("issue", ASCENDING)],
        name="idx_issue",
    )

    complaints.create_index(
        [
            ("company", ASCENDING),
            ("received_date", DESCENDING),
        ],
        name="idx_company_received_date",
    )

    db["monthly_trends"].create_index(
        [("year_month", ASCENDING)],
        unique=True,
        name="uq_year_month",
    )

    db["issue_statistics"].create_index(
        [
            ("issue", ASCENDING),
            ("sub_issue", ASCENDING),
        ],
        unique=True,
        name="uq_issue_subissue",
    )

    db["company_statistics"].create_index(
        [("company", ASCENDING)],
        unique=True,
        name="uq_company",
    )

    db["state_statistics"].create_index(
        [("state", ASCENDING)],
        unique=True,
        name="uq_state",
    )

    db["channel_statistics"].create_index(
        [("submitted_via", ASCENDING)],
        unique=True,
        name="uq_channel",
    )

    db["response_statistics"].create_index(
        [
            ("company_response_to_consumer", ASCENDING),
            ("timely_response_normalized", ASCENDING),
        ],
        unique=True,
        name="uq_response_timeliness",
    )

    print("MONGODB_INDEXES_SUCCESS")


if __name__ == "__main__":
    client, db = get_database()
    try:
        create_indexes(db)
    finally:
        client.close()
