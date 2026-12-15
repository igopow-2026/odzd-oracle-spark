from time import perf_counter

from dane import SALES_STATUS


SQL_REPORTS = {
    "miesieczna": """
        SELECT TO_CHAR(o.order_date, 'YYYY-MM') AS sale_month,
               SUM(i.quantity * i.unit_price_grosze) AS sales_grosze
        FROM odzd_orders o
        JOIN odzd_order_items i ON i.order_id = o.order_id
        WHERE o.status = :status
        GROUP BY TO_CHAR(o.order_date, 'YYYY-MM')
        ORDER BY sale_month
    """,
    "top_produkty": """
        SELECT p.product_id, p.product_name,
               SUM(i.quantity * i.unit_price_grosze) AS sales_grosze
        FROM odzd_orders o
        JOIN odzd_order_items i ON i.order_id = o.order_id
        JOIN odzd_products p ON p.product_id = i.product_id
        WHERE o.status = :status
        GROUP BY p.product_id, p.product_name
        ORDER BY sales_grosze DESC, p.product_id
        FETCH FIRST 10 ROWS ONLY
    """,
    "top_klienci": """
        SELECT c.customer_id, c.customer_name,
               SUM(i.quantity * i.unit_price_grosze) AS sales_grosze
        FROM odzd_orders o
        JOIN odzd_order_items i ON i.order_id = o.order_id
        JOIN odzd_customers c ON c.customer_id = o.customer_id
        WHERE o.status = :status
        GROUP BY c.customer_id, c.customer_name
        ORDER BY sales_grosze DESC, c.customer_id
        FETCH FIRST 10 ROWS ONLY
    """,
}

REPORT_COLUMNS = {
    "miesieczna": ("miesiac", "sprzedaz_grosze"),
    "top_produkty": ("produkt_id", "produkt", "sprzedaz_grosze"),
    "top_klienci": ("klient_id", "klient", "sprzedaz_grosze"),
}


def oracle_report(connection, report):
    with connection.cursor() as cursor:
        cursor.execute(SQL_REPORTS[report], status=SALES_STATUS)
        return normalize_rows(cursor.fetchall(), report)


def spark_report(spark, dsn, user, password, report):
    from pyspark.sql import functions as F

    if report not in SQL_REPORTS:
        raise KeyError(report)

    def read_table(table):
        data = (spark.read.format("jdbc")
                .option("url", f"jdbc:oracle:thin:@//{dsn}")
                .option("driver", "oracle.jdbc.OracleDriver")
                .option("dbtable", f"ODZD_{table}")
                .option("user", user)
                .option("password", password)
                .option("fetchsize", "5000")
                .option("pushDownPredicate", "false")
                .option("pushDownAggregate", "false")
                .load())
        return data.toDF(*(name.lower() for name in data.columns))

    orders = read_table("ORDERS").where(F.col("status") == SALES_STATUS)
    items = read_table("ORDER_ITEMS")
    sales = orders.join(items, "order_id").withColumn(
        "line_value", F.col("quantity").cast("long") * F.col("unit_price_grosze").cast("long")
    )
    total = F.sum("line_value").alias("sales_grosze")

    if report == "miesieczna":
        result = (sales.withColumn("sale_month", F.date_format("order_date", "yyyy-MM"))
                  .groupBy("sale_month").agg(total).orderBy("sale_month"))
    else:
        if report == "top_produkty":
            dimension, key, name = "PRODUCTS", "product_id", "product_name"
        else:
            dimension, key, name = "CUSTOMERS", "customer_id", "customer_name"
        result = (sales.join(read_table(dimension), key).groupBy(key, name).agg(total)
                  .orderBy(F.desc("sales_grosze"), F.asc(key)).limit(10))

    return normalize_rows(result.collect(), report)


def normalize_rows(rows, report):
    if report == "miesieczna":
        return [(str(month), int(total)) for month, total in rows]
    return [(int(key), name, int(total)) for key, name, total in rows]


def check_result(actual, expected, description):
    if actual != expected:
        raise ValueError(f"Niezgodny wynik ({description}):\n{actual}\nOczekiwano:\n{expected}")


def benchmark(run_oracle, run_spark, item_count, repeats=5):
    observations = []
    variants = [("Oracle SQL", run_oracle), ("PySpark JDBC", run_spark)]

    for report in SQL_REPORTS:
        reference = None
        for attempt in range(repeats + 1):
            # Naprzemienna kolejność ogranicza wpływ systematycznego pierwszeństwa wariantu.
            order = variants if attempt % 2 == 0 else list(reversed(variants))
            for name, run in order:
                start = perf_counter()
                rows = run(report)
                elapsed = perf_counter() - start
                if reference is None:
                    reference = rows
                check_result(rows, reference, f"{item_count}, {report}, {name}, próba {attempt}")
                observations.append({
                    "pozycje": item_count,
                    "raport": report,
                    "wariant": name,
                    "proba": attempt,
                    "rozgrzewka": attempt == 0,
                    "czas_s": elapsed,
                })

    return observations
