
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def profile_ecommerce(spark):

    base = "datasets/raw/FreeEcommerceTwin14M/"

    customers = spark.read.parquet(base + "customers.parquet")
    orders = spark.read.parquet(base + "orders.parquet")
    products = spark.read.parquet(base + "products.parquet")
    order_items = spark.read.parquet(base + "order_items.parquet")
    sessions = spark.read.parquet(base + "sessions.parquet")
    returns = spark.read.parquet(base + "returns.parquet")
    support_tickets = spark.read.parquet(base + "support_tickets.parquet")

    tables = {
        "customers": customers,
        "orders": orders,
        "products": products,
        "order_items": order_items,
        "sessions": sessions,
        "returns": returns,
        "support_tickets": support_tickets
    }

    report = {}

    # Dataset inventory

    report["record_counts"] = {
        name: df.count()
        for name, df in tables.items()
    }

    report["schemas"] = {
        name: df.dtypes
        for name, df in tables.items()
    }

    # Filter selected years

    orders = orders.withColumn(
        "order_date", F.to_date("order_date")
    )

    filtered = orders.filter(
        F.year("order_date").isin(2024, 2025, 2026)
    )

    delivered = filtered.filter(
        F.col("status") == "delivered"
    )

    report["filtered_orders"] = filtered.count()
    report["delivered_orders"] = delivered.count()

    # Missing values

    report["missing_values"] = filtered.select([
        F.count(
            F.when(F.col(c).isNull(), c)
        ).alias(c)
        for c in filtered.columns
    ]).first().asDict()

    # Duplicate IDs

    report["duplicate_order_ids"] = filtered.groupBy(
        "order_id"
    ).count().filter(
        F.col("count") > 1
    ).count()

    # Foreign key validation

    relationships = [
        ("orders_customers", filtered, customers, "customer_id"),
        ("orders_sessions", filtered, sessions, "session_id"),
        ("items_orders", order_items, orders, "order_id"),
        ("items_products", order_items, products, "product_id"),
        ("returns_items", returns, order_items, "order_item_id"),
        ("tickets_orders", support_tickets, orders, "order_id")
    ]

    report["foreign_key_checks"] = {
        name: left.join(right, key, "left_anti").count()
        for name, left, right, key in relationships
    }

    # Numerical validation

    report["invalid_order_values"] = filtered.filter(
        (F.col("order_total") <= 0) |
        (F.col("item_count") <= 0)
    ).count()

    # Order item consistency

    totals = order_items.groupBy("order_id").agg(
        F.sum("line_total").alias("calculated_total"),
        F.count("*").alias("calculated_count")
    )

    matched = filtered.join(totals, "order_id")

    report["amount_mismatches"] = matched.filter(
        F.abs(
            F.col("order_total") -
            F.col("calculated_total")
        ) > 0.01
    ).count()

    report["item_count_mismatches"] = matched.filter(
        F.col("item_count") != F.col("calculated_count")
    ).count()

    report["orders_without_items"] = filtered.join(
        order_items, "order_id", "left_anti"
    ).count()

    # Chronological consistency

    report["return_date_violations"] = returns.join(
        orders.select("order_id", "order_date"),
        "order_id"
    ).filter(
        F.to_date("return_date") < F.col("order_date")
    ).count()

    report["signup_date_violations"] = filtered.join(
        customers.select("customer_id", "signup_date"),
        "customer_id"
    ).filter(
        F.col("order_date") < F.to_date("signup_date")
    ).count()

    report["session_date_violations"] = filtered.join(
        sessions.select("session_id", "session_start"),
        "session_id"
    ).filter(
        F.to_date("session_start") > F.col("order_date")
    ).count()

    report["ticket_date_violations"] = support_tickets.join(
        orders.select("order_id", "order_date"),
        "order_id"
    ).filter(
        F.to_date("created_date") < F.col("order_date")
    ).count()

    # Order status distribution

    report["order_status"] = [
        r.asDict()
        for r in filtered.groupBy("status").count().collect()
    ]

    # Payment methods

    report["payment_methods"] = [
        r.asDict()
        for r in filtered.groupBy(
            "payment_method"
        ).count().collect()
    ]

    # Monthly sales

    report["monthly_sales"] = [
        r.asDict()
        for r in delivered.groupBy(
            F.year("order_date").alias("year"),
            F.month("order_date").alias("month")
        ).agg(
            F.count("*").alias("orders"),
            F.round(F.sum("order_total"), 2).alias("sales"),
            F.round(F.avg("order_total"), 2).alias("aov")
        ).orderBy("year", "month").collect()
    ]

    # Sales KPIs

    gross = delivered.agg(
        F.sum("order_total")
    ).first()[0] or 0

    refund = returns.join(
        delivered.select("order_id"),
        "order_id"
    ).agg(
        F.sum("refund_amount")
    ).first()[0] or 0

    report["sales_kpis"] = {
        "gross_delivered_sales": round(gross, 2),
        "delivered_order_refunds": round(refund, 2),
        "net_delivered_sales": round(gross - refund, 2)
    }

    # Category performance

    categories = delivered.select("order_id").join(
        order_items, "order_id"
    ).join(
        products.select("product_id", "category"),
        "product_id"
    )

    report["category_sales"] = [
        r.asDict()
        for r in categories.groupBy("category").agg(
            F.sum("quantity").alias("quantity"),
            F.round(F.sum("line_total"), 2).alias("sales")
        ).collect()
    ]

    # Customer segment analysis

    segments = filtered.join(
        customers.select("customer_id", "segment"),
        "customer_id"
    )

    report["customer_segments"] = [
        r.asDict()
        for r in segments.groupBy("segment").agg(
            F.count("*").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.round(F.avg("order_total"), 2).alias("aov"),
            F.round(
                F.count("*") /
                F.countDistinct("customer_id"), 2
            ).alias("purchase_frequency")
        ).collect()
    ]

    # Regional orders

    report["regional_orders"] = [
        r.asDict()
        for r in filtered.join(
            customers.select("customer_id", "region"),
            "customer_id"
        ).groupBy("region").count().collect()
    ]

    # Conversion analysis

    selected_sessions = sessions.filter(
        F.year(F.to_date("session_start")).isin(
            2024, 2025, 2026
        )
    )

    for column in ["device", "channel"]:

        report["conversion_by_" + column] = [
            r.asDict()
            for r in selected_sessions.groupBy(column).agg(
                F.count("*").alias("sessions"),
                F.sum(
                    F.col("converted").cast("int")
                ).alias("converted_sessions"),
                F.round(
                    F.avg(F.col("converted").cast("int")) * 100,
                    2
                ).alias("conversion_rate")
            ).collect()
        ]

    # Returns analysis

    selected_returns = returns.join(
        filtered.select("order_id"), "order_id"
    )

    report["return_reasons"] = [
        r.asDict()
        for r in selected_returns.groupBy(
            "reason"
        ).count().collect()
    ]

    report["category_refunds"] = [
        r.asDict()
        for r in selected_returns.join(
            products.select("product_id", "category"),
            "product_id"
        ).groupBy("category").agg(
            F.count("*").alias("returns"),
            F.round(F.sum("refund_amount"), 2).alias("refund")
        ).collect()
    ]

    # Customer support

    tickets = support_tickets.join(
        filtered.select("order_id"), "order_id"
    )

    completed = tickets.filter(
        F.col("status").isin("resolved", "closed") &
        (F.col("resolution_days") >= 0)
    )

    report["support_categories"] = [
        r.asDict()
        for r in tickets.groupBy("category").count().collect()
    ]

    report["support_status"] = [
        r.asDict()
        for r in tickets.groupBy("status").count().collect()
    ]

    report["support_resolution"] = [
        r.asDict()
        for r in completed.groupBy("category").agg(
            F.count("*").alias("completed"),
            F.round(
                F.avg("resolution_days"), 2
            ).alias("avg_days")
        ).collect()
    ]

    # Festival calendar

    festival_data = [
        ("Holi", "2024-03-25"),
        ("Diwali", "2024-10-31"),
        ("Christmas", "2024-12-25"),
        ("Holi", "2025-03-14"),
        ("Diwali", "2025-10-20"),
        ("Christmas", "2025-12-25"),
        ("Holi", "2026-03-04")
    ]

    calendar = spark.createDataFrame(
        festival_data, ["festival", "festival_date"]
    ).withColumn(
        "festival_date", F.to_date("festival_date")
    ).withColumn(
        "festival_year", F.year("festival_date")
    ).withColumn(
        "start_date", F.date_sub("festival_date", 7)
    ).withColumn(
        "end_date", F.date_add("festival_date", 7)
    )

    tagged = delivered.alias("o").join(
        F.broadcast(calendar).alias("f"),
        F.col("o.order_date").between(
            F.col("f.start_date"), F.col("f.end_date")
        ),
        "left"
    )

    festive = tagged.filter(
        F.col("festival").isNotNull()
    )

    report["festival_sales"] = [
        r.asDict()
        for r in festive.groupBy(
            "festival", "festival_year"
        ).agg(
            F.count("*").alias("orders"),
            F.round(F.sum("order_total"), 2).alias("sales"),
            F.round(F.avg("order_total"), 2).alias("aov")
        ).collect()
    ]

    festive_sales = festive.agg(
        F.sum("order_total")
    ).first()[0] or 0

    report["festive_sales_contribution_pct"] = (
        round(festive_sales / gross * 100, 2)
        if gross else None
    )

    return report


if __name__ == "__main__":

    import json

    spark = SparkSession.builder.appName(
        "CommercePulse E-commerce Profiling"
    ).master("local[2]").config(
        "spark.sql.shuffle.partitions", "8"
    ).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print(json.dumps(
            profile_ecommerce(spark),
            indent=4,
            default=str
        ))
    finally:
        spark.stop()
