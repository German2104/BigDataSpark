import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/pet_shop")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_DRIVER = "org.postgresql.Driver"


def jdbc_properties():
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": POSTGRES_DRIVER,
    }


def with_surrogate_key(df, key_name, order_columns):
    window = Window.orderBy(*[F.col(col) for col in order_columns])
    return df.withColumn(key_name, F.row_number().over(window))


def main():
    spark = (
        SparkSession.builder.appName("pet-shop-staging-to-star")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    source = spark.read.jdbc(
        url=POSTGRES_URL,
        table="staging.mock_data",
        properties=jdbc_properties(),
    )

    base = (
        source.withColumn("sale_date_parsed", F.to_date("sale_date", "M/d/yyyy"))
        .withColumn("product_release_date_parsed", F.to_date("product_release_date", "M/d/yyyy"))
        .withColumn("product_expiry_date_parsed", F.to_date("product_expiry_date", "M/d/yyyy"))
        .withColumn("sale_line_id", F.monotonically_increasing_id())
    )

    dim_customers = (
        base.select(
            "customer_email",
            "customer_first_name",
            "customer_last_name",
            "customer_age",
            "customer_country",
            "customer_postal_code",
            "customer_pet_type",
            "customer_pet_name",
            "customer_pet_breed",
        )
        .dropDuplicates(["customer_email"])
        .transform(lambda df: with_surrogate_key(df, "customer_key", ["customer_email"]))
        .select(
            "customer_key",
            "customer_email",
            "customer_first_name",
            "customer_last_name",
            "customer_age",
            "customer_country",
            "customer_postal_code",
            "customer_pet_type",
            "customer_pet_name",
            "customer_pet_breed",
        )
    )

    dim_sellers = (
        base.select(
            "seller_email",
            "seller_first_name",
            "seller_last_name",
            "seller_country",
            "seller_postal_code",
        )
        .dropDuplicates(["seller_email"])
        .transform(lambda df: with_surrogate_key(df, "seller_key", ["seller_email"]))
        .select(
            "seller_key",
            "seller_email",
            "seller_first_name",
            "seller_last_name",
            "seller_country",
            "seller_postal_code",
        )
    )

    dim_suppliers = (
        base.select(
            "supplier_email",
            "supplier_name",
            "supplier_contact",
            "supplier_phone",
            "supplier_address",
            "supplier_city",
            "supplier_country",
        )
        .dropDuplicates(["supplier_email"])
        .transform(lambda df: with_surrogate_key(df, "supplier_key", ["supplier_email"]))
        .select(
            "supplier_key",
            "supplier_email",
            "supplier_name",
            "supplier_contact",
            "supplier_phone",
            "supplier_address",
            "supplier_city",
            "supplier_country",
        )
    )

    product_business_key = [
        "product_name",
        "product_category",
        "product_brand",
        "product_material",
        "product_size",
        "product_color",
        "product_weight",
        "supplier_email",
    ]

    dim_products = (
        base.select(
            *product_business_key,
            "pet_category",
            "product_description",
            "product_price",
            "product_quantity",
            "product_rating",
            "product_reviews",
            "product_release_date_parsed",
            "product_expiry_date_parsed",
        )
        .dropDuplicates(product_business_key)
        .transform(lambda df: with_surrogate_key(df, "product_key", product_business_key))
        .select(
            "product_key",
            "product_name",
            "product_category",
            "pet_category",
            "product_brand",
            "product_material",
            "product_size",
            "product_color",
            "product_weight",
            "product_description",
            "product_price",
            "product_quantity",
            "product_rating",
            "product_reviews",
            "product_release_date_parsed",
            "product_expiry_date_parsed",
            "supplier_email",
        )
    )

    store_business_key = [
        "store_name",
        "store_location",
        "store_city",
        "store_state",
        "store_country",
        "store_phone",
        "store_email",
    ]

    dim_stores = (
        base.select(*store_business_key)
        .dropDuplicates(store_business_key)
        .transform(lambda df: with_surrogate_key(df, "store_key", ["store_email"]))
        .select(
            "store_key",
            "store_name",
            "store_location",
            "store_city",
            "store_state",
            "store_country",
            "store_phone",
            "store_email",
        )
    )

    dim_dates = (
        base.select(F.col("sale_date_parsed").alias("full_date"))
        .where(F.col("full_date").isNotNull())
        .dropDuplicates(["full_date"])
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("year", F.year("full_date"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("day_of_week", F.date_format("full_date", "E"))
        .select(
            "date_key",
            "full_date",
            "day_of_month",
            "month",
            "month_name",
            "quarter",
            "year",
            "week_of_year",
            "day_of_week",
        )
    )

    fact_sales = (
        base.join(
            dim_customers.select("customer_key", "customer_email"),
            on="customer_email",
            how="left",
        )
        .join(
            dim_sellers.select("seller_key", "seller_email"),
            on="seller_email",
            how="left",
        )
        .join(
            dim_suppliers.select("supplier_key", "supplier_email"),
            on="supplier_email",
            how="left",
        )
        .join(
            dim_products.select("product_key", *product_business_key),
            on=product_business_key,
            how="left",
        )
        .join(
            dim_stores.select("store_key", *store_business_key),
            on=store_business_key,
            how="left",
        )
        .withColumn("date_key", F.date_format("sale_date_parsed", "yyyyMMdd").cast("int"))
        .select(
            F.col("sale_line_id").alias("sale_key"),
            F.col("id").alias("source_row_id"),
            "date_key",
            "customer_key",
            "seller_key",
            "product_key",
            "store_key",
            "supplier_key",
            F.col("sale_customer_id").alias("source_customer_id"),
            F.col("sale_seller_id").alias("source_seller_id"),
            F.col("sale_product_id").alias("source_product_id"),
            F.col("sale_quantity").cast("int").alias("sale_quantity"),
            F.col("sale_total_price").cast("double").alias("sale_total_price"),
            F.col("product_price").cast("double").alias("listed_product_price"),
            F.col("sale_date_parsed").alias("sale_date"),
        )
    )

    write_options = jdbc_properties()

    dim_customers.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_customers",
        mode="overwrite",
        properties=write_options,
    )
    dim_sellers.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_sellers",
        mode="overwrite",
        properties=write_options,
    )
    dim_suppliers.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_suppliers",
        mode="overwrite",
        properties=write_options,
    )
    dim_products.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_products",
        mode="overwrite",
        properties=write_options,
    )
    dim_stores.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_stores",
        mode="overwrite",
        properties=write_options,
    )
    dim_dates.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.dim_dates",
        mode="overwrite",
        properties=write_options,
    )
    fact_sales.write.jdbc(
        url=POSTGRES_URL,
        table="dwh.fact_sales",
        mode="overwrite",
        properties=write_options,
    )

    spark.stop()


if __name__ == "__main__":
    main()
