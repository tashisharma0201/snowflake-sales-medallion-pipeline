# Step 1 - Import Snowpark
import snowflake.snowpark as snowpark
from snowflake.snowpark.functions import col, lit, split, current_timestamp, regexp_replace, when, length, substring, concat


def main(session: snowpark.Session):

    # Step 2 - Setup RAW schema
    session.sql('USE SCHEMA SNOWPARK_DB.RAW').collect()


    # ---------------- INDIA ----------------
    df_india_sales_order = session.sql("""
        SELECT
            ORDER_ID,
            CUSTOMER_NAME,
            MOBILE_MODEL,
            QUANTITY,
            PRICE_PER_UNIT,
            TOTAL_PRICE,
            PROMOTION_CODE,
            ORDER_AMOUNT,
            GST,
            ORDER_DATE,
            PAYMENT_STATUS,
            SHIPPING_STATUS,
            PAYMENT_METHOD,
            PAYMENT_PROVIDER,
            MOBILE,
            DELIVERY_ADDRESS
        FROM SNOWPARK_DB.RAW.INDIA_SALES_ORDER
    """)

    df_india_sales_order_renamed = df_india_sales_order.rename("GST", "TAX").rename("MOBILE", "CONTACT_NUMBER")

    df_india_sales_order_country = df_india_sales_order_renamed.withColumn("COUNTRY", lit("INDIA"))


    # ---------------- USA ----------------
    df_usa_sales_order = session.sql("""
        SELECT
            ORDER_ID,
            CUSTOMER_NAME,
            MOBILE_MODEL,
            QUANTITY,
            PRICE_PER_UNIT,
            TOTAL_PRICE,
            PROMOTION_CODE,
            ORDER_AMOUNT,
            TAX,
            ORDER_DATE,
            PAYMENT_STATUS,
            SHIPPING_STATUS,
            PAYMENT_METHOD,
            PAYMENT_PROVIDER,
            PHONE,
            DELIVERY_ADDRESS
        FROM SNOWPARK_DB.RAW.USA_SALES_ORDER
    """)

    df_usa_sales_order_renamed = df_usa_sales_order.with_column_renamed("PHONE", "CONTACT_NUMBER")
    df_usa_sales_order_country = df_usa_sales_order_renamed.withColumn("COUNTRY", lit("USA"))


    # ---------------- FRANCE ----------------
    df_france_sales_order = session.sql("""
        SELECT
            ORDER_ID,
            CUSTOMER_NAME,
            MOBILE_MODEL,
            QUANTITY,
            PRICE_PER_UNIT,
            TOTAL_PRICE,
            PROMOTION_CODE,
            ORDER_AMOUNT,
            TAX,
            ORDER_DATE,
            PAYMENT_STATUS,
            SHIPPING_STATUS,
            PAYMENT_METHOD,
            PAYMENT_PROVIDER,
            PHONE,
            DELIVERY_ADDRESS
        FROM SNOWPARK_DB.RAW.FRANCE_SALES_ORDER
    """)

    df_france_sales_order_renamed = df_france_sales_order.with_column_renamed("PHONE", "CONTACT_NUMBER")
    df_france_sales_order_country = df_france_sales_order_renamed.withColumn("COUNTRY", lit("FRANCE"))


    # ---------------- UNION ----------------
    df_india_usa_sales_order = df_india_sales_order_country.union(df_usa_sales_order_country)
    df_union_sales_order = df_india_usa_sales_order.union(df_france_sales_order_country)


    # ---------------- HANDLE NULLS ----------------
    df_union_sales_order_fill = df_union_sales_order.fillna("NA", subset="PROMOTION_CODE")


    # ---------------- SPLIT MOBILE MODEL ----------------
    df_union_sales_order_split = df_union_sales_order_fill \
        .withColumn("MOBILE_BRAND", split(col("MOBILE_MODEL"), lit("/")).getItem(0)) \
        .withColumn("MOBILE_VERSION", split(col("MOBILE_MODEL"), lit("/")).getItem(1)) \
        .withColumn("MOBILE_COLOR", split(col("MOBILE_MODEL"), lit("/")).getItem(2)) \
        .withColumn("MOBILE_RAM", split(col("MOBILE_MODEL"), lit("/")).getItem(3)) \
        .withColumn("MOBILE_MEMORY", split(col("MOBILE_MODEL"), lit("/")).getItem(4))



    # ---------------- CLEAN PHONE NUMBER ----------------
# remove symbols: +, -, (), spaces, dots, extensions
    df_union_sales_order_split = df_union_sales_order_split.withColumn(
    "PHONE_CLEAN",
    regexp_replace(col("CONTACT_NUMBER"), "[^0-9]", "")
)

# convert to international format
    df_union_sales_order_split = df_union_sales_order_split.withColumn(
    "CONTACT_NUMBER_STD",
    when((length(col("PHONE_CLEAN")) == 10) &
         (substring(col("PHONE_CLEAN"),1,1).isin(["6","7","8","9"])),
         concat(lit("+91"), col("PHONE_CLEAN")))

    .when(substring(col("PHONE_CLEAN"),1,1) == lit("1"),
         concat(lit("+"), col("PHONE_CLEAN")))

    .when(substring(col("PHONE_CLEAN"),1,2) == lit("33"),
         concat(lit("+"), col("PHONE_CLEAN")))

    .otherwise(col("CONTACT_NUMBER"))
)

    # ---------------- FINAL SELECT ----------------
    df_union_sales_order_final = df_union_sales_order_split.select(
        col("ORDER_ID"),
        col("CUSTOMER_NAME"),
        col("MOBILE_BRAND"),
        col("MOBILE_VERSION").alias("MOBILE_MODEL"),
        col("MOBILE_COLOR"),
        col("MOBILE_RAM"),
        col("MOBILE_MEMORY"),
        col("PROMOTION_CODE"),
        col("PRICE_PER_UNIT"),
        col("TOTAL_PRICE"),
        col("ORDER_AMOUNT"),
        col("TAX"),
        col("ORDER_DATE"),
        col("PAYMENT_STATUS"),
        col("SHIPPING_STATUS"),
        col("PAYMENT_METHOD"),
        col("PAYMENT_PROVIDER"),
        col("CONTACT_NUMBER_STD").alias("CONTACT_NUMBER"),
        col("DELIVERY_ADDRESS")
    ).withColumn("INSERT_DTS", current_timestamp())


    # ---------------- SAVE TABLE ----------------
    df_union_sales_order_final.write.mode("overwrite") \
        .save_as_table("SNOWPARK_DB.TRANSFORMED.GLOBAL_SALES_ORDER")


    return "Code to load the transformed table ran successfully"
