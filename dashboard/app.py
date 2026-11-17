import sys
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import ASCENDING, DESCENDING

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "database"))

from mongo_connection import get_database

st.set_page_config(
    page_title="Banking Complaints Analytics",
    page_icon="💳",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
.block-container {
    padding-top: 1.5rem;
    padding-bottom: 2rem;
}
[data-testid="stMetric"] {
    padding: 12px;
    border: 1px solid rgba(128,128,128,0.2);
    border-radius: 10px;
}
</style>
""", unsafe_allow_html=True)

PAGE_SIZE = 25
MAX_EXPORT = 10000

STATE_NAMES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona",
    "AR": "Arkansas", "CA": "California", "CO": "Colorado",
    "CT": "Connecticut", "DE": "Delaware", "FL": "Florida",
    "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho",
    "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana",
    "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts",
    "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi",
    "MO": "Missouri", "MT": "Montana", "NE": "Nebraska",
    "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey",
    "NM": "New Mexico", "NY": "New York", "NC": "North Carolina",
    "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma",
    "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island",
    "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee",
    "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
    "WI": "Wisconsin", "WY": "Wyoming", "DC": "District of Columbia",
}

@st.cache_resource
def database_connection():
    return get_database()


def complaints_collection():
    return database_connection()[1]["complaints"]


@st.cache_data(ttl=300, show_spinner=False)
def overall_metadata():
    col = complaints_collection()

    result = list(col.aggregate([
        {
            "$group": {
                "_id": None,
                "total": {"$sum": 1},
                "earliest": {"$min": "$received_date"},
                "latest": {"$max": "$received_date"},
            }
        }
    ], allowDiskUse=True))

    return result[0] if result else {
        "total": 0,
        "earliest": None,
        "latest": None,
    }


@st.cache_data(ttl=300, show_spinner=False)
def distinct_values(field):
    values = complaints_collection().distinct(field)
    return sorted(
        str(value) for value in values
        if value is not None and str(value).strip()
    )


def build_query(start_date, end_date, company, state, issue, channel):
    query = {
        "received_date": {
            "$gte": datetime.combine(
                start_date, time.min, tzinfo=timezone.utc
            ),
            "$lt": datetime.combine(
                end_date + timedelta(days=1),
                time.min,
                tzinfo=timezone.utc,
            ),
        }
    }

    if company != "All":
        query["company"] = company

    if state != "All":
        query["state"] = state

    if issue != "All":
        query["issue"] = issue

    if channel != "All":
        query["submitted_via"] = channel

    return query


@st.cache_data(ttl=300, show_spinner=False)
def count_filtered(query):
    return complaints_collection().count_documents(query)


@st.cache_data(ttl=300, show_spinner=False)
def grouped_counts(query, field, limit=None):
    pipeline = [
        {"$match": query},
        {
            "$group": {
                "_id": f"${field}",
                "complaint_count": {"$sum": 1},
            }
        },
        {"$sort": {"complaint_count": -1, "_id": 1}},
    ]

    if limit is not None:
        pipeline.append({"$limit": limit})

    return list(
        complaints_collection().aggregate(
            pipeline, allowDiskUse=True
        )
    )


@st.cache_data(ttl=300, show_spinner=False)
def monthly_counts(query):
    return list(
        complaints_collection().aggregate([
            {"$match": query},
            {
                "$group": {
                    "_id": "$year_month",
                    "complaint_count": {"$sum": 1},
                }
            },
            {"$sort": {"_id": 1}},
        ], allowDiskUse=True)
    )


@st.cache_data(ttl=300, show_spinner=False)
def response_timeliness(query):
    return list(
        complaints_collection().aggregate([
            {"$match": query},
            {
                "$group": {
                    "_id": "$timely_response_normalized",
                    "complaint_count": {"$sum": 1},
                }
            },
            {"$sort": {"complaint_count": -1}},
        ], allowDiskUse=True)
    )


@st.cache_data(ttl=300, show_spinner=False)
def fetch_complaints(query, page):
    projection = {
        "_id": 0,
        "received_date": 1,
        "company": 1,
        "product": 1,
        "issue": 1,
        "sub_issue": 1,
        "state": 1,
        "submitted_via": 1,
        "company_response_to_consumer": 1,
        "timely_response_normalized": 1,
    }

    return list(
        complaints_collection()
        .find(query, projection)
        .sort([
            ("received_date", DESCENDING),
            ("_id", ASCENDING),
        ])
        .skip((page - 1) * PAGE_SIZE)
        .limit(PAGE_SIZE)
    )


@st.cache_data(ttl=300, show_spinner=False)
def export_complaints(query):
    projection = {
        "_id": 0,
        "received_date": 1,
        "company": 1,
        "product": 1,
        "issue": 1,
        "sub_issue": 1,
        "state": 1,
        "submitted_via": 1,
        "company_response_to_consumer": 1,
        "timely_response_normalized": 1,
    }

    rows = list(
        complaints_collection()
        .find(query, projection)
        .sort([
            ("received_date", DESCENDING),
            ("_id", ASCENDING),
        ])
        .limit(MAX_EXPORT)
    )

    return pd.DataFrame(rows).to_csv(index=False).encode("utf-8")


def to_frame(rows, label):
    return pd.DataFrame([
        {
            label: str(row["_id"]) if row["_id"] is not None else "Unknown",
            "Complaints": row["complaint_count"],
        }
        for row in rows
    ])


def plot_bar(rows, field, title, top=15):
    df = to_frame(rows[:top], field)

    if df.empty:
        st.info("No data available for these filters.")
        return

    df = df.sort_values("Complaints")

    fig = px.bar(
        df,
        x="Complaints",
        y=field,
        orientation="h",
        title=title,
        text="Complaints",
    )

    fig.update_layout(
        height=max(350, len(df) * 30),
        yaxis_title="",
        xaxis_title="Number of complaints",
    )

    fig.update_traces(
    textposition="auto",
    texttemplate="%{x:,}",
    cliponaxis=False,
    )
    
    fig.update_layout(
        margin=dict(l=20, r=65, t=60, b=40)
    )
    st.plotly_chart(fig, width="stretch")


def plot_pie(rows, field, title):
    df = to_frame(rows, field)

    if df.empty:
        st.info("No data available for these filters.")
        return

    fig = px.pie(
        df,
        names=field,
        values="Complaints",
        title=title,
        hole=0.45,
    )

    fig.update_layout(height=430)
    st.plotly_chart(fig, width="stretch")


def main():
    st.title("💳 Banking Complaints Analytics")
    st.caption(
        "Credit-card complaints | CFPB data | "
        "Apache Spark + MinIO + MongoDB + Streamlit"
    )

    try:
        metadata = overall_metadata()
    except Exception as exc:
        st.error(f"Cannot connect to MongoDB: {exc}")
        st.stop()

    if metadata["total"] == 0:
        st.warning("No complaints are available in MongoDB.")
        st.stop()

    earliest = metadata["earliest"].date()
    latest = metadata["latest"].date()

    st.subheader("Data Freshness & Quality")

    freshness_a, freshness_b, freshness_c = st.columns(3)

    freshness_a.metric(
        "Latest complaint received",
        latest.strftime("%Y-%m-%d"),
    )

    freshness_b.metric(
        "Database complaints",
        f"{metadata['total']:,}",
    )

    freshness_c.metric(
        "Data availability",
        "Available",
    )

    st.caption(
        "The latest complaint date is not necessarily the latest "
        "ingestion date. Data availability does not certify that "
        "the latest incremental quality gate passed."
    )

    st.sidebar.header("Filters")

    selected_dates = st.sidebar.date_input(
        "Date received",
        value=(earliest, latest),
        min_value=earliest,
        max_value=latest,
    )

    if not isinstance(selected_dates, (tuple, list)) or len(selected_dates) != 2:
        st.info("Select both a start date and an end date.")
        st.stop()

    start_date, end_date = selected_dates

    company = st.sidebar.selectbox(
        "Company",
        ["All"] + distinct_values("company"),
    )

    state = st.sidebar.selectbox(
        "State",
        ["All"] + distinct_values("state"),
    )

    issue = st.sidebar.selectbox(
        "Issue",
        ["All"] + distinct_values("issue"),
    )

    channel = st.sidebar.selectbox(
        "Submission channel",
        ["All"] + distinct_values("submitted_via"),
    )

    query = build_query(
        start_date, end_date, company, state, issue, channel
    )

    with st.spinner("Loading filtered analytics..."):
        filtered_total = count_filtered(query)

    st.sidebar.divider()
    st.sidebar.caption("Analytics cache: 5 minutes")

    if st.sidebar.button("Refresh dashboard data"):
        st.cache_data.clear()
        st.rerun()

    tab_overview, tab_trends, tab_entities, tab_geography, tab_responses, tab_explorer = st.tabs([
        "Overview",
        "Monthly Trends",
        "Issues & Companies",
        "Geography",
        "Responses & Channels",
        "Complaint Explorer",
    ])

    with tab_overview:
        st.subheader("Overview")

        a, b, c, d = st.columns(4)

        a.metric("Filtered complaints", f"{filtered_total:,}")
        b.metric("Total database complaints", f"{metadata['total']:,}")
        c.metric(
            "Share of database",
            f"{filtered_total / metadata['total'] * 100:.2f}%",
        )
        d.metric("Latest received date", str(latest))

        if filtered_total == 0:
            st.info("No complaints match the selected filters.")
        else:
            monthly = monthly_counts(query)
            df = to_frame(monthly, "Month")

            fig = px.line(
                df,
                x="Month",
                y="Complaints",
                markers=True,
                title="Complaint Volume Over Time",
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, width="stretch")

            left, right = st.columns(2)

            with left:
                plot_bar(
                    grouped_counts(query, "issue", 10),
                    "Issue",
                    "Top 10 Issues",
                    10,
                )

            with right:
                plot_bar(
                    grouped_counts(query, "company", 10),
                    "Company",
                    "Top 10 Companies",
                    10,
                )

    with tab_trends:
        st.subheader("Monthly Complaint Trends")

        monthly = monthly_counts(query)
        df = to_frame(monthly, "Month")

        if not df.empty:
            fig = px.bar(
                df,
                x="Month",
                y="Complaints",
                title="Monthly Complaints",
            )
            fig.update_layout(height=450)
            st.plotly_chart(fig, width="stretch")

            st.dataframe(
                df.sort_values("Month", ascending=False),
                width="stretch",
                hide_index=True,
            )
        else:
            st.info("No monthly data for the selected filters.")

    with tab_entities:
        st.subheader("Issues and Companies")

        left, right = st.columns(2)

        with left:
            plot_bar(
                grouped_counts(query, "issue", 15),
                "Issue",
                "Most Frequent Issues",
            )

        with right:
            plot_bar(
                grouped_counts(query, "company", 15),
                "Company",
                "Companies With Most Complaints",
            )

        st.caption(
            "These rankings show complaint volume, not company risk "
            "or complaint rates adjusted for customer base."
        )

    with tab_geography:
        st.subheader("Geographic Distribution")

        state_rows = grouped_counts(query, "state")
        df = to_frame(state_rows, "State")

        if not df.empty:
            map_df = df[df["State"].isin(STATE_NAMES)].copy()

            if not map_df.empty:
                fig = px.choropleth(
                    map_df,
                    locations="State",
                    locationmode="USA-states",
                    color="Complaints",
                    scope="usa",
                    color_continuous_scale="Blues",
                    title="Credit-Card Complaints by State",
                )
                fig.update_layout(height=520)
                st.plotly_chart(fig, width="stretch")

            plot_bar(
                state_rows,
                "State",
                "Top States by Complaint Volume",
                15,
            )

            st.dataframe(df, width="stretch", hide_index=True)
        else:
            st.info("No geographic data for these filters.")

        st.caption(
            "Counts are not normalized by population or number "
            "of credit-card customers."
        )

    with tab_responses:
        st.subheader("Company Responses and Submission Channels")

        left, right = st.columns(2)

        with left:
            plot_pie(
                grouped_counts(query, "submitted_via"),
                "Channel",
                "Submission Channels",
            )

        with right:
            plot_pie(
                grouped_counts(query, "timely_response_normalized"),
                "Timeliness",
                "Timely Response Classification",
            )

        plot_bar(
            grouped_counts(query, "company_response_to_consumer"),
            "Response",
            "Company Responses to Consumers",
            15,
        )

    with tab_explorer:
        st.subheader("Complaint Explorer")
        st.caption(
            "Browse filtered records. Results are ordered by "
            "received date, newest first."
        )

        if filtered_total == 0:
            st.info("No complaints match the filters.")
        else:
            pages = (filtered_total + PAGE_SIZE - 1) // PAGE_SIZE

            page = st.number_input(
                "Page",
                min_value=1,
                max_value=pages,
                value=1,
                step=1,
            )

            rows = fetch_complaints(query, page)

            st.dataframe(
                pd.DataFrame(rows),
                width="stretch",
                hide_index=True,
            )

            st.caption(
                f"Page {page:,} of {pages:,} | "
                f"{PAGE_SIZE} records per page"
            )

            if filtered_total > MAX_EXPORT:
                st.warning(
                    f"CSV export is limited to the first "
                    f"{MAX_EXPORT:,} matching complaints."
                )

            st.download_button(
                "Download filtered complaints (CSV)",
                data=export_complaints(query),
                file_name="credit_card_complaints_filtered.csv",
                mime="text/csv",
            )

    st.divider()
    st.caption(
        "Data source: Consumer Financial Protection Bureau (CFPB). "
        "This dashboard displays complaints submitted to the CFPB; "
        "complaint counts do not establish whether allegations are true."
    )


if __name__ == "__main__":
    main()
