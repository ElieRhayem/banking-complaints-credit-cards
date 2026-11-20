import json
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
def pipeline_status_metadata():
    log_dir = ROOT / "logs" / "incremental_pipeline"

    successful_runs = []

    if log_dir.is_dir():
        for path in log_dir.glob("pipeline_*.json"):
            try:
                report = json.loads(
                    path.read_text(encoding="utf-8")
                )

                if (
                    report.get("status") == "success"
                    and report.get("mode") == "apply"
                    and report.get("finished_at_utc")
                    and report.get("database_after", {}).get(
                        "aggregates_synchronized"
                    ) is True
                ):
                    successful_runs.append(report)
            except (OSError, ValueError, TypeError):
                continue

    latest_run = max(
        successful_runs,
        key=lambda item: item["finished_at_utc"],
        default=None,
    )

    watermark_path = log_dir / "watermark.json"
    watermark = None

    if watermark_path.is_file():
        try:
            watermark = json.loads(
                watermark_path.read_text(encoding="utf-8")
            )
        except (OSError, ValueError, TypeError):
            pass

    refresh_path = ROOT / "logs" / "aggregate_refresh_report.json"
    refresh = None

    if refresh_path.is_file():
        try:
            candidate = json.loads(
                refresh_path.read_text(encoding="utf-8")
            )

            if candidate.get("validation_passed") is True:
                refresh = candidate
        except (OSError, ValueError, TypeError):
            pass

    return {
        "latest_run": latest_run,
        "watermark": watermark,
        "refresh": refresh,
    }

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
def yearly_counts(query):
    return list(
        complaints_collection().aggregate([
            {"$match": query},
            {
                "$group": {
                    "_id": "$year",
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
def referral_interval_statistics(query):
    pipeline = [
        {"$match": query},
        {
            "$group": {
                "_id": None,
                "total": {"$sum": 1},
                "valid": {
                    "$sum": {
                        "$cond": [
                            {
                                "$and": [
                                    {
                                        "$isNumber":
                                            "$receipt_to_company_days"
                                    },
                                    {
                                        "$gte": [
                                            "$receipt_to_company_days", 0
                                        ]
                                    }
                                ]
                            },
                            1,
                            0
                        ]
                    }
                },
                "average_days": {
                    "$avg": {
                        "$cond": [
                            {
                                "$and": [
                                    {
                                        "$isNumber":
                                            "$receipt_to_company_days"
                                    },
                                    {
                                        "$gte": [
                                            "$receipt_to_company_days", 0
                                        ]
                                    }
                                ]
                            },
                            "$receipt_to_company_days",
                            None
                        ]
                    }
                }
            }
        }
    ]

    results = list(
        complaints_collection().aggregate(
            pipeline, allowDiskUse=True
        )
    )

    if not results:
        return {
            "total": 0,
            "valid": 0,
            "average_days": None,
            "missing_invalid": 0,
        }

    result = results[0]

    return {
        "total": result["total"],
        "valid": result["valid"],
        "average_days": result["average_days"],
        "missing_invalid": result["total"] - result["valid"],
    }


@st.cache_data(ttl=300, show_spinner=False)
def field_completeness_statistics(query):
    fields = {
        "Company": "company",
        "Issue": "issue",
        "Sub-Issue": "sub_issue",
        "State": "state",
        "Submission Channel": "submitted_via",
        "Company Response": "company_response_to_consumer",
        "Timely Response": "timely_response_normalized",
    }

    group_stage = {
        "_id": None,
        "total": {"$sum": 1},
    }

    for label, field in fields.items():
        if field == "timely_response_normalized":
            valid_condition = {
                "$in": [
                    {"$toLower": {
                        "$trim": {
                            "input": {
                                "$ifNull": [f"${field}", ""]
                            }
                        }
                    }},
                    ["yes", "no"]
                ]
            }
        else:
            valid_condition = {
                "$gt": [
                    {"$strLenCP": {
                        "$trim": {
                            "input": {
                                "$ifNull": [f"${field}", ""]
                            }
                        }
                    }},
                    0
                ]
            }

        group_stage[label] = {
            "$sum": {
                "$cond": [valid_condition, 1, 0]
            }
        }

    results = list(
        complaints_collection().aggregate(
            [
                {"$match": query},
                {"$group": group_stage},
            ],
            allowDiskUse=True,
        )
    )

    if not results:
        return []

    result = results[0]
    total = result["total"]

    rows = []

    for label in fields:
        populated = result[label]
        missing = total - populated

        rows.append({
            "Field": label,
            "Populated": populated,
            "Missing / Invalid": missing,
            "Completeness (%)": round(
                populated / total * 100, 2
            ) if total else 0.0,
        })

    return rows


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
        "complaint_id": 1,
        "received_date": 1,
        "company": 1,
        "product": 1,
        "sub_product": 1,
        "issue": 1,
        "sub_issue": 1,
        "state": 1,
        "submitted_via": 1,
        "company_response_to_consumer": 1,
        "timely_response_normalized": 1,
        "receipt_to_company_days": 1,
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

    columns = list(projection.keys())

    if not rows:
        return pd.DataFrame(columns=columns).to_csv(
            index=False
        ).encode("utf-8-sig")

    df = pd.DataFrame(rows)
    df = df.reindex(columns=columns)

    if "received_date" in df.columns:
        df["received_date"] = pd.to_datetime(
            df["received_date"],
            errors="coerce",
            utc=True,
        ).dt.strftime("%Y-%m-%d")

    return df.to_csv(index=False).encode("utf-8-sig")

def calculate_timely_percentage(rows):
    counts = {
        str(row["_id"]).strip().lower(): row["complaint_count"]
        for row in rows
        if row["_id"] is not None
    }

    yes = counts.get("yes", 0)
    no = counts.get("no", 0)

    valid = yes + no
    unknown = sum(row["complaint_count"] for row in rows) - valid

    percentage = (yes / valid * 100) if valid > 0 else None

    return {
        "yes": yes,
        "no": no,
        "valid": valid,
        "unknown": unknown,
        "percentage": percentage,
    }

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

    pipeline_metadata = pipeline_status_metadata()

    latest_run = pipeline_metadata["latest_run"]
    watermark = pipeline_metadata["watermark"]
    refresh = pipeline_metadata["refresh"]

    st.subheader("Pipeline Execution Status")

    p1, p2, p3 = st.columns(3)

    if latest_run:
        p1.metric(
            "Last successful pipeline",
            latest_run["finished_at_utc"][:19].replace("T", " "),
        )
    else:
        p1.metric("Last successful pipeline", "Not recorded")

    if watermark:
        p2.metric(
            "Last processed date",
            watermark.get("last_successful_date", "Unknown"),
        )
    else:
        p2.metric("Last processed date", "Not recorded")

    if refresh:
        p3.metric(
            "Last aggregate refresh",
            refresh.get(
                "completed_at_utc", "Unknown"
            )[:19].replace("T", " "),
        )
    else:
        p3.metric("Last aggregate refresh", "Not recorded")

    if latest_run:
        quality = latest_run.get("spark_quality", {})
        after = latest_run.get("database_after", {})

        q1, q2, q3 = st.columns(3)

        
        curated_count = quality.get("curated_count")
        rejected_count = quality.get("rejected_count")

        q1.metric(
            "Latest batch curated",
            f"{curated_count:,}"
            if isinstance(curated_count, int)
            else "N/A",
        )

        q2.metric(
            "Latest batch rejected",
            f"{rejected_count:,}"
            if isinstance(rejected_count, int)
            else "N/A",
        )

        q3.metric(
            "Aggregates synchronized",
            "Yes" if after.get("aggregates_synchronized")
            else "No",
        )

        st.caption(
            "Pipeline timestamps are recorded in UTC. "
            "These metrics describe the latest successful "
            "pipeline execution, not necessarily the most "
            "recent attempted execution."
        )
    else:
        st.info(
            "No successful incremental pipeline execution "
            "report was found in the local logs."
        )

    st.sidebar.header("Filters")

    selected_dates = st.sidebar.date_input(
        "Date received",
        value=(earliest, latest),
        min_value=earliest,
        max_value=latest,
    )

    
    if (
        not isinstance(selected_dates, (tuple, list))
        or len(selected_dates) != 2
    ):
        st.info("Select both a start date and an end date.")
        st.stop()

    start_date, end_date = selected_dates

    if start_date > end_date:
        st.error(
            "Invalid date range: the start date must "
            "be earlier than or equal to the end date."
        )
        st.stop()

    if start_date < earliest or end_date > latest:
        st.error(
            "The selected date range is outside "
            "the available complaint dates."
        )
        st.stop()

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


        st.divider()
        st.subheader("Data Field Completeness")

        completeness_rows = field_completeness_statistics(query)

        if completeness_rows:
            completeness_df = pd.DataFrame(completeness_rows)

            avg_completeness = completeness_df[
                "Completeness (%)"
            ].mean()

            total_missing = completeness_df[
                "Missing / Invalid"
            ].sum()

            a, b, c = st.columns(3)

            a.metric(
                "Average field completeness",
                f"{avg_completeness:.2f}%"
            )

            b.metric(
                "Fields evaluated",
                f"{len(completeness_df)}"
            )

            c.metric(
                "Total missing / invalid field values",
                f"{total_missing:,}"
            )

            st.dataframe(
                completeness_df,
                width="stretch",
                hide_index=True,
                column_config={
                    "Completeness (%)": st.column_config.ProgressColumn(
                        "Completeness (%)",
                        min_value=0,
                        max_value=100,
                        format="%.2f%%",
                    )
                },
            )

            fig = px.bar(
                completeness_df,
                x="Completeness (%)",
                y="Field",
                orientation="h",
                title="Field Completeness by Category",
                text="Completeness (%)",
            )

            fig.update_layout(
                height=420,
                xaxis_range=[0, 105],
                xaxis_title="Completeness (%)",
                yaxis_title="",
            )

            fig.update_traces(
                texttemplate="%{x:.2f}%",
                textposition="outside",
                cliponaxis=False,
            )

            st.plotly_chart(fig, width="stretch")

            st.caption(
                "Completeness is calculated from the currently "
                "filtered complaints. Blank and null values are "
                "treated as missing. Timely response is considered "
                "valid only when classified as Yes or No. "
                "Sub-issues and states may legitimately be "
                "unavailable for some complaints. "
                "The average is an unweighted mean across the "
                "seven evaluated fields. The total missing count "
                "represents field values, not distinct complaints."
            )
        else:
            st.info(
                "No records available for completeness analysis."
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

        st.divider()
        st.subheader("Yearly Complaint Trends")

        yearly = yearly_counts(query)
        yearly_df = to_frame(yearly, "Year")

        if not yearly_df.empty:
            yearly_df["Year"] = yearly_df["Year"].astype(str)

            fig = px.bar(
                yearly_df,
                x="Year",
                y="Complaints",
                title="Annual Credit-Card Complaint Volume",
                text="Complaints",
            )

            fig.update_layout(
                height=450,
                xaxis_title="Year",
                yaxis_title="Number of complaints",
                xaxis_type="category",
            )

            fig.update_traces(
                texttemplate="%{y:,}",
                textposition="outside",
                cliponaxis=False,
            )

            st.plotly_chart(fig, width="stretch")

            st.dataframe(
                yearly_df.sort_values(
                    "Year", ascending=False
                ),
                width="stretch",
                hide_index=True,
            )
        else:
            st.info(
                "No yearly data for the selected filters."
            )

        st.divider()
        st.subheader("Reporting Period Coverage")

        first_day_of_start_month = start_date.replace(day=1)

        last_day_of_end_month = (
            (end_date.replace(day=28) + timedelta(days=4))
            .replace(day=1) - timedelta(days=1)
        )

        partial_start_month = (
            start_date != first_day_of_start_month
        )

        partial_end_month = (
            end_date != last_day_of_end_month
        )

        partial_start_year = (
            start_date.month != 1 or start_date.day != 1
        )

        partial_end_year = (
            end_date.month != 12 or end_date.day != 31
        )

        st.write(
            f"Selected reporting period: "
            f"**{start_date} to {end_date}**"
        )

        if partial_start_month or partial_end_month:
            st.warning(
                "The selected date range contains partial months. "
                "Monthly complaint counts for these periods "
                "should not be directly compared with complete months."
            )

        if partial_start_year or partial_end_year:
            st.warning(
                "The selected date range contains partial years. "
                "Annual complaint counts for these periods "
                "should not be directly compared with complete years."
            )

        if not (
            partial_start_month
            or partial_end_month
            or partial_start_year
            or partial_end_year
        ):
            st.success(
                "The selected date range covers complete "
                "calendar months and years."
            )

        st.caption(
            "Reporting-period coverage describes the selected "
            "date range, not whether CFPB publication is complete. "
            "Recent complaints may be published after a delay."
        )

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

        st.divider()
        st.subheader("Sub-Issue Breakdown")

        subissue_rows = grouped_counts(query, "sub_issue")

        subissue_df = to_frame(subissue_rows, "Sub-Issue")

        if not subissue_df.empty:
            total_subissues = subissue_df["Complaints"].sum()

            subissue_df["Share (%)"] = (
                subissue_df["Complaints"]
                / filtered_total * 100
            ).round(2)
            
            missing_mask = (
                subissue_df["Sub-Issue"].str.strip().eq("")
                |
                subissue_df["Sub-Issue"].str.strip().str.lower()
                .eq("unknown")
            )

            missing_count = subissue_df.loc[
                missing_mask,
                "Complaints"
            ].sum()

            a, b = st.columns(2)

            a.metric(
                "Complaints with sub-issue",
                f"{total_subissues - missing_count:,}"
            )

            b.metric(
                "Missing / unavailable sub-issue",
                f"{missing_count:,}"
            )

            valid_subissues = subissue_df[
                subissue_df["Sub-Issue"].str.strip().str.lower()
                .ne("unknown")
                &
                subissue_df["Sub-Issue"].str.strip().ne("")
            ].copy()

            if not valid_subissues.empty:
                valid_rows = [
                    row for row in subissue_rows
                    if row["_id"] is not None
                    and str(row["_id"]).strip()
                    and str(row["_id"]).strip().lower() != "unknown"
                ]

                plot_bar(
                    valid_rows,
                    "Sub-Issue",
                    "Most Frequent Sub-Issues",
                    15,
                )

                st.dataframe(
                    valid_subissues,
                    width="stretch",
                    hide_index=True,
                )
            else:
                st.info(
                    "No sub-issue values are available "
                    "for the selected filters."
                )

            st.caption(
                "Shares are calculated relative to all filtered "
                "complaints, including records without a sub-issue. "
                "Some CFPB issue categories do not define sub-issues, "
                "so missing values are not necessarily data errors."
            )
        else:
            st.info("No sub-issue data for these filters.")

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
        st.divider()
        st.subheader("Timely Response Rate")

        timely_rows = response_timeliness(query)
        timely_stats = calculate_timely_percentage(timely_rows)

        a, b, c, d = st.columns(4)

        a.metric(
            "Timely response rate",
            f"{timely_stats['percentage']:.2f}%"
            if timely_stats["percentage"] is not None
            else "N/A",
        )

        b.metric("Timely (Yes)", f"{timely_stats['yes']:,}")
        c.metric("Not timely (No)", f"{timely_stats['no']:,}")
        d.metric("Missing / invalid", f"{timely_stats['unknown']:,}")

        st.caption(
            "Timely response rate = Yes / (Yes + No). "
            "Missing or invalid classifications are excluded "
            "from the denominator. This CFPB flag does not "
            "measure customer satisfaction."
        )

        st.divider()
        st.subheader("Receipt-to-Referral Interval")

        interval_stats = referral_interval_statistics(query)

        a, b, c = st.columns(3)

        a.metric(
            "Average referral interval",
            f"{interval_stats['average_days']:.2f} days"
            if interval_stats["average_days"] is not None
            else "N/A",
        )

        b.metric(
            "Valid intervals",
            f"{interval_stats['valid']:,}",
        )

        c.metric(
            "Missing / invalid intervals",
            f"{interval_stats['missing_invalid']:,}",
        )

        st.caption(
            "The interval measures the number of days between "
            "CFPB receipt and referral to the company. "
            "Missing, negative, or otherwise invalid intervals "
            "are excluded from the average. "
            "This is not the company's resolution time."
        )


    # Reset explorer pagination whenever the active filters change.
    filter_signature = (
        start_date.isoformat(),
        end_date.isoformat(),
        company,
        state,
        issue,
        channel,
    )

    if st.session_state.get("explorer_filter_signature") != filter_signature:
        st.session_state["explorer_filter_signature"] = filter_signature
        st.session_state["explorer_page"] = 1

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

            # Ensure the selected page is within the current range.
            if st.session_state.get("explorer_page", 1) > pages:
                st.session_state["explorer_page"] = 1

            page = st.number_input(
                "Page",
                min_value=1,
                max_value=pages,
                step=1,
                key="explorer_page",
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

            
            st.divider()
            st.subheader("CSV Export")

            export_count = min(filtered_total, MAX_EXPORT)

            st.caption(
                f"Export up to {export_count:,} complaints "
                f"matching the currently selected filters."
            )

            if filtered_total > MAX_EXPORT:
                st.warning(
                    f"The current selection contains "
                    f"{filtered_total:,} complaints. "
                    f"Only the first {MAX_EXPORT:,} records "
                    f"will be exported, ordered by received "
                    f"date (newest first)."
                )

            prepare_export = st.checkbox(
                "Prepare CSV export",
                value=False,
                key="prepare_csv_export",
            )

            if prepare_export:
                with st.spinner("Preparing CSV file..."):
                    csv_data = export_complaints(query)

                st.download_button(
                    "Download filtered complaints (CSV)",
                    data=csv_data,
                    file_name="credit_card_complaints_filtered.csv",
                    mime="text/csv",
                    on_click="ignore",
                )

    st.divider()
    st.caption(
        "Data source: Consumer Financial Protection Bureau (CFPB). "
        "This dashboard displays complaints submitted to the CFPB; "
        "complaint counts do not establish whether allegations are true."
    )


if __name__ == "__main__":
    main()
