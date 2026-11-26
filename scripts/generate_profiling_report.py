
import json
from pathlib import Path
from datetime import datetime

from pyspark.sql import SparkSession
from profile_ecommerce import profile_ecommerce
from profile_web_events import profile_web_events


def generate_report(spark):

    output = Path("documentation/profiling")
    output.mkdir(parents=True, exist_ok=True)

    spark.conf.set("spark.sql.shuffle.partitions", "16")

    print("Running e-commerce profiling...")

    ecommerce = profile_ecommerce(spark)

    (output / "ecommerce_profile.json").write_text(
        json.dumps(ecommerce, indent=4, default=str),
        encoding="utf-8"
    )

    print("E-commerce profiling saved.")

    print("Running web events profiling...")

    web = profile_web_events(spark)

    (output / "web_events_profile.json").write_text(
        json.dumps(web, indent=4, default=str),
        encoding="utf-8"
    )

    print("Web events profiling saved.")

    # Create Markdown report

    lines = [
        "# CommercePulse",
        "## Phase 1 - Dataset Profiling Report",
        "",
        "Generated: " + str(datetime.now()),
        "",
        "## Project Objective",
        "",
        "Cloud-based big data platform for festive e-commerce",
        "intelligence and customer behaviour analytics.",
        "",
        "## Technology",
        "",
        "- Apache Spark",
        "- PySpark",
        "- Python",
        "- Parquet",
        "- WSL Ubuntu",
        "",
        "## Dataset Inventory",
        "",
        "| Dataset | Records |",
        "|---|---:|"
    ]

    for name, count in ecommerce["record_counts"].items():
        lines.append(
            f"| {name} | {count:,} |"
        )

    lines.extend([
        f"| Web Events | {web['total_events']:,} |",
        "",
        "## Analysis Scope",
        "",
        "- Selected order years: 2024-2026",
        "- Orders data ends on 18 August 2026.",
        "- Web events and relational data are separate sources.",
        "",
        "## Key Performance Indicators",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| Filtered orders | {ecommerce['filtered_orders']:,} |",
        f"| Delivered orders | {ecommerce['delivered_orders']:,} |",
        f"| Web events | {web['total_events']:,} |",
        f"| Unique web users | {web['unique_entities']['unique_users']:,} |",
        f"| Unique web sessions | {web['unique_entities']['unique_sessions']:,} |"
    ])

    for name, value in ecommerce["sales_kpis"].items():
        lines.append(
            f"| {name.replace('_', ' ').title()} | {value:,.2f} |"
        )

    lines.extend([
        "",
        "## Data Quality Assessment",
        "",
        "| Validation | Violations |",
        "|---|---:|"
    ])

    quality_checks = [
        "duplicate_order_ids",
        "invalid_order_values",
        "amount_mismatches",
        "item_count_mismatches",
        "orders_without_items",
        "return_date_violations",
        "signup_date_violations",
        "session_date_violations",
        "ticket_date_violations"
    ]

    for key in quality_checks:
        lines.append(
            f"| {key.replace('_', ' ').title()} | {ecommerce[key]:,} |"
        )

    for name, value in ecommerce["foreign_key_checks"].items():
        lines.append(
            f"| {name} | {value:,} |"
        )

    lines.extend([
        f"| Duplicate event IDs | {web['duplicate_event_ids']:,} |",
        f"| Invalid timestamps | {web['invalid_timestamps']:,} |",
        f"| Sessions with multiple users | {web['multi_user_sessions']:,} |",
        "",
        "## Duration Anomalies",
        ""
    ])

    for name, value in web["duration_anomalies"].items():
        lines.append(f"- {name}: {value}")

    lines.extend([
        "",
        "## Festive Season Analysis",
        "",
        "Festival windows cover seven days before and after",
        "each selected festival.",
        "",
        "Festive sales contribution: " +
        str(ecommerce["festive_sales_contribution_pct"]) + "%",
        "",
        "## Detailed E-commerce Profiling",
        ""
    ])

    # Include every collected e-commerce result

    for name, value in ecommerce.items():

        lines.extend([
            "### " + name.replace("_", " ").title(),
            "",
            "```json",
            json.dumps(value, indent=2, default=str),
            "```",
            ""
        ])

    # Include every collected web events result

    lines.extend([
        "## Detailed Web Events Profiling",
        ""
    ])

    for name, value in web.items():

        lines.extend([
            "### " + name.replace("_", " ").title(),
            "",
            "```json",
            json.dumps(value, indent=2, default=str),
            "```",
            ""
        ])

    # Document project limitations

    lines.extend([
        "## Limitations and Decisions",
        "",
        "- Both datasets contain synthetic data.",
        "- User IDs and session IDs cannot be joined across sources.",
        "- Dataset currency has not been confirmed.",
        "- Delivered sales are not complete accounting revenue.",
        "- 2026 is an incomplete analysis year.",
        "- Festival tagging indicates calendar proximity.",
        "- Festival sales do not prove causal festival impact.",
        "- Session duration outliers require Silver-layer treatment.",
        "- Duration thresholds are investigative, not final rules.",
        "- Data quality checks do not establish complete data validity.",
        "- Raw datasets remain unchanged.",
        "",
        "## Next Phase",
        "",
        "Phase 2 - Apache Kafka setup and event ingestion."
    ])

    report_file = output / "Phase_1_Dataset_Profiling_Report.md"

    report_file.write_text(
        "\n".join(lines),
        encoding="utf-8"
    )

    print("Report generated:", report_file)


if __name__ == "__main__":

    spark = SparkSession.builder.appName(
        "CommercePulse Phase 1 Report"
    ).master("local[2]").config(
        "spark.sql.shuffle.partitions", "16"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try:
        generate_report(spark)
    finally:
        spark.stop()
