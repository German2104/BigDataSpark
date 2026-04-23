import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/pet_shop")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "jdbc:clickhouse://clickhouse:8123/reports")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")


def postgres_options():
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
    }


def clickhouse_options():
    return {
        "user": CLICKHOUSE_USER,
        "password": CLICKHOUSE_PASSWORD,
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
    }


def normalize_nulls(df):
    fill_values = {}

    for field in df.schema.fields:
        data_type = field.dataType
        if isinstance(data_type, T.StringType):
            fill_values[field.name] = ""
        elif isinstance(data_type, T.BooleanType):
            fill_values[field.name] = False
        elif isinstance(
            data_type,
            (
                T.ByteType,
                T.ShortType,
                T.IntegerType,
                T.LongType,
                T.FloatType,
                T.DoubleType,
                T.DecimalType,
            ),
        ):
            fill_values[field.name] = 0

    return df.fillna(fill_values)


def write_clickhouse(df, table):
    (
        normalize_nulls(df)
        .write.format("jdbc")
        .option("url", CLICKHOUSE_URL)
        .option("dbtable", table)
        .option("user", CLICKHOUSE_USER)
        .option("password", CLICKHOUSE_PASSWORD)
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
        .option("createTableOptions", "ENGINE = MergeTree() ORDER BY tuple()")
        .mode("overwrite")
        .save()
    )


def main():
    spark = (
        SparkSession.builder.appName("pet-shop-star-to-clickhouse")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    fact = spark.read.jdbc(POSTGRES_URL, "dwh.fact_sales", properties=postgres_options())
    customers = spark.read.jdbc(POSTGRES_URL, "dwh.dim_customers", properties=postgres_options())
    products = spark.read.jdbc(POSTGRES_URL, "dwh.dim_products", properties=postgres_options())
    stores = spark.read.jdbc(POSTGRES_URL, "dwh.dim_stores", properties=postgres_options())
    suppliers = spark.read.jdbc(POSTGRES_URL, "dwh.dim_suppliers", properties=postgres_options())
    dates = spark.read.jdbc(POSTGRES_URL, "dwh.dim_dates", properties=postgres_options())

    fact_alias = fact.alias("f")
    customers_alias = customers.alias("c")
    products_alias = products.alias("p")
    stores_alias = stores.alias("s")
    suppliers_alias = suppliers.alias("sup")
    dates_alias = dates.alias("d")

    sales = (
        fact_alias.join(customers_alias, "customer_key", "left")
        .join(products_alias, "product_key", "left")
        .join(stores_alias, "store_key", "left")
        .join(suppliers_alias, "supplier_key", "left")
        .join(dates_alias, "date_key", "left")
        .select(
            F.col("f.customer_key"),
            F.col("f.store_key"),
            F.col("f.product_key"),
            F.col("f.supplier_key"),
            F.col("f.date_key"),
            F.col("f.sale_quantity"),
            F.col("f.sale_total_price"),
            F.col("f.listed_product_price"),
            F.col("c.customer_email"),
            F.col("c.customer_first_name"),
            F.col("c.customer_last_name"),
            F.col("c.customer_country"),
            F.col("p.product_name"),
            F.col("p.product_category"),
            F.col("p.pet_category"),
            F.col("p.product_brand"),
            F.col("p.product_rating"),
            F.col("p.product_reviews"),
            F.col("s.store_name"),
            F.col("s.store_city"),
            F.col("s.store_country"),
            F.col("sup.supplier_name"),
            F.col("sup.supplier_email"),
            F.col("sup.supplier_country"),
            F.col("d.year"),
            F.col("d.month"),
            F.col("d.month_name"),
        )
    )

    product_window = Window.orderBy(F.desc("total_revenue"), F.desc("total_quantity"))
    category_window = Window.partitionBy("product_category")

    product_report = (
        sales.groupBy(
            "product_key",
            "product_name",
            "product_category",
            "pet_category",
            "product_brand",
        )
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.sum("sale_quantity").alias("total_quantity"),
            F.avg("product_rating").alias("avg_rating"),
            F.max("product_reviews").alias("review_count"),
        )
        .withColumn("sales_rank", F.row_number().over(product_window))
        .withColumn("category_revenue", F.sum("total_revenue").over(category_window))
        .withColumn("is_top_10", F.col("sales_rank") <= 10)
    )

    customer_country = sales.select("customer_country", "customer_email").dropDuplicates()
    country_distribution = customer_country.groupBy("customer_country").agg(
        F.count("*").alias("customers_in_country")
    )
    customer_window = Window.orderBy(F.desc("total_spent"))

    customer_report = (
        sales.groupBy(
            "customer_key",
            "customer_email",
            "customer_first_name",
            "customer_last_name",
            "customer_country",
        )
        .agg(
            F.sum("sale_total_price").alias("total_spent"),
            F.avg("sale_total_price").alias("avg_check"),
            F.count("*").alias("orders_count"),
        )
        .join(country_distribution, "customer_country", "left")
        .withColumn("customer_rank", F.row_number().over(customer_window))
        .withColumn("is_top_10", F.col("customer_rank") <= 10)
    )

    time_report = (
        sales.groupBy("year", "month", "month_name")
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.count("*").alias("orders_count"),
            F.avg("sale_total_price").alias("avg_order_size"),
        )
        .withColumn(
            "previous_month_revenue",
            F.lag("total_revenue").over(Window.orderBy("year", "month")),
        )
        .withColumn(
            "revenue_delta",
            F.col("total_revenue") - F.coalesce(F.col("previous_month_revenue"), F.lit(0.0)),
        )
        .withColumn("previous_month_revenue", F.coalesce(F.col("previous_month_revenue"), F.lit(0.0)))
    )

    store_window = Window.orderBy(F.desc("total_revenue"))
    store_report = (
        sales.groupBy(
            "store_key",
            "store_name",
            "store_city",
            "store_country",
        )
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.avg("sale_total_price").alias("avg_check"),
            F.count("*").alias("orders_count"),
        )
        .withColumn("store_rank", F.row_number().over(store_window))
        .withColumn("is_top_5", F.col("store_rank") <= 5)
    )

    supplier_window = Window.orderBy(F.desc("total_revenue"))
    supplier_country_window = Window.partitionBy("supplier_country")
    supplier_report = (
        sales.groupBy(
            "supplier_key",
            "supplier_name",
            "supplier_email",
            "supplier_country",
        )
        .agg(
            F.sum("sale_total_price").alias("total_revenue"),
            F.avg("listed_product_price").alias("avg_product_price"),
            F.count("*").alias("orders_count"),
        )
        .withColumn("supplier_rank", F.row_number().over(supplier_window))
        .withColumn("sales_in_country", F.sum("orders_count").over(supplier_country_window))
        .withColumn("is_top_5", F.col("supplier_rank") <= 5)
    )

    rating_sales_correlation = sales.stat.corr("product_rating", "sale_quantity") or 0.0
    quality_window_best = Window.orderBy(F.desc("avg_rating"))
    quality_window_worst = Window.orderBy(F.asc("avg_rating"))
    quality_window_reviews = Window.orderBy(F.desc("review_count"))

    quality_report = (
        sales.groupBy("product_key", "product_name", "product_category")
        .agg(
            F.avg("product_rating").alias("avg_rating"),
            F.max("product_reviews").alias("review_count"),
            F.sum("sale_quantity").alias("total_quantity_sold"),
            F.sum("sale_total_price").alias("total_revenue"),
        )
        .withColumn("best_rating_rank", F.row_number().over(quality_window_best))
        .withColumn("worst_rating_rank", F.row_number().over(quality_window_worst))
        .withColumn("review_rank", F.row_number().over(quality_window_reviews))
        .withColumn("rating_sales_correlation", F.lit(rating_sales_correlation))
    )

    write_clickhouse(product_report, "reports.product_sales_report")
    write_clickhouse(customer_report, "reports.customer_sales_report")
    write_clickhouse(time_report, "reports.time_sales_report")
    write_clickhouse(store_report, "reports.store_sales_report")
    write_clickhouse(supplier_report, "reports.supplier_sales_report")
    write_clickhouse(quality_report, "reports.product_quality_report")

    spark.stop()


if __name__ == "__main__":
    main()
