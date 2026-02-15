import snowflake.snowpark as snowpark
from snowflake.snowpark.functions import col, sum, count, year, quarter, to_date, concat, lit, when,length,substring


def main(session: snowpark.Session):

    session.sql("USE SCHEMA SNOWPARK_DB.TRANSFORMED").collect()

    source_df = session.table("SNOWPARK_DB.TRANSFORMED.GLOBAL_SALES_ORDER")


    # ---------------- Delivered Orders ----------------
    df_global_sales_order_delivered = source_df \
        .filter(col("SHIPPING_STATUS") == lit("Delivered"))

    df_global_sales_order_delivered.write.mode("overwrite") \
        .save_as_table("SNOWPARK_DB.CURATED.GLOBAL_SALES_ORDER_DELIVERED")


    # ---------------- Brand Aggregation ----------------
    df_global_sales_order_brand = source_df \
        .groupBy(col("MOBILE_BRAND"), col("MOBILE_MODEL")) \
        .agg(sum(col("TOTAL_PRICE")).alias("TOTAL_SALES_AMOUNT"))

    df_global_sales_order_brand.write.mode("overwrite") \
        .save_as_table("SNOWPARK_DB.CURATED.GLOBAL_SALES_ORDER_BRAND")


    # ---------------- Country Aggregation ----------------
    # derive COUNTRY (since missing upstream)
    

    df_with_country = source_df.withColumn( "COUNTRY", when(col("CONTACT_NUMBER").startswith("+91"), lit("INDIA")) .when(col("CONTACT_NUMBER").startswith("+1"), lit("USA")) .otherwise(lit("FRANCE")) )






    df_global_sales_order_country = df_with_country \
        .groupBy(
            col("COUNTRY"),
            year(to_date(col("ORDER_DATE"))).alias("YEAR"),
            concat(lit("Q"), quarter(to_date(col("ORDER_DATE")))).alias("QUARTER")
        ) \
        .agg(
            count(col("ORDER_ID")).alias("TOTAL_SALES_VOLUME"),
            sum(col("TOTAL_PRICE")).alias("TOTAL_SALES_AMOUNT")
        )

    df_global_sales_order_country.write.mode("overwrite").save_as_table("SNOWPARK_DB.CURATED.GLOBAL_SALES_ORDER_COUNTRY")


    return "Code to load the curated schema tables ran successfully"
