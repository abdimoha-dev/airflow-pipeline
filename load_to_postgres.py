import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, monotonically_increasing_id
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.utils import AnalysisException

import json

# Configure logging
logger = logging.getLogger(__name__)

def load_to_pg():
    spark = None
    try:
        # Initialize Spark session
        spark = SparkSession.builder \
            .appName("Iceberg to PostgreSQL") \
            .master("local[*]") \
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
            .config("spark.sql.catalog.local.type", "hadoop") \
            .config("spark.sql.catalog.local.warehouse", "s3a://dhis2-raw/iceberg") \
            .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://localhost:9000")) \
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")) \
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
            .config("spark.sql.defaultCatalog", "local") \
            .config("spark.driver.memory", "12g") \
            .config("spark.executor.memory", "12g") \
            .config("spark.driver.maxResultSize", "4g") \
            .config("spark.executor.memoryOverhead", "4g") \
            .config("spark.sql.debug.maxToStringFields", "100") \
            .config("spark.hadoop.fs.s3a.connection.timeout", "60000") \
            .config("spark.hadoop.fs.s3a.attempts.maximum", "10") \
            .config("spark.jars", "/home/moha/spark/jars/postgresql-42.7.3.jar") \
            .getOrCreate()
        logger.info("Spark session initialized for PostgreSQL load")
        spark.sparkContext.setLogLevel("DEBUG")

        postgres_url = os.getenv("POSTGRES_URL", "jdbc:postgresql://localhost:5432/kenya_health_warehouse")
        logger.info(f"Using PostgreSQL URL: {postgres_url}")

        # Set catalog and clear cache
        spark.catalog.setCurrentCatalog("local")
        spark.sql("CLEAR CACHE")
        spark.sql("USE local")

        # Check available tables
        logger.info("Tables in catalog local:")
        tables = spark.sql("SHOW TABLES IN default")
        tables.show()

        # Verify table existence
        if tables.filter("tableName = 'dhis2_analytics'").count() == 0:
            logger.error("Table local.default.dhis2_analytics does not exist")
            raise ValueError("Table local.default.dhis2_analytics does not exist")

        # Describe table and log schema
        logger.info("Describing local.default.dhis2_analytics:")
        schema_df = spark.sql("DESCRIBE local.default.dhis2_analytics")
        schema_df.show(truncate=False)
        actual_columns = [row.col_name for row in schema_df.collect()]
        logger.info(f"Actual columns in Iceberg table: {actual_columns}")

        # Define expected columns (adjust based on actual schema)
        expected_columns = ["dx", "ou", "pe", "value", "numerator", "denominator", "factor", "multiplier", "divisor"]
        # Alternative: If table is already flattened, use:
        # expected_columns = ["data_uid", "org_unit_uid", "period_uid", "value", "numerator", "denominator", "factor", "multiplier", "divisor", "data_name", "data_code", "data_value_type", "data_aggregation_type", "org_unit_name", "period_name", "period_start_date", "period_end_date"]

        # Validate schema
        if not all(col in actual_columns for col in expected_columns):
            missing_cols = [col for col in expected_columns if col not in actual_columns]
            logger.error(f"Missing expected columns in Iceberg table: {missing_cols}")
            raise ValueError(f"Iceberg table schema mismatch. Missing columns: {missing_cols}")

        # Load data from Iceberg table
        try:
            df = spark.sql("SELECT * FROM local.default.dhis2_analytics").limit(30000)
            row_count = df.count()
            logger.info(f"Read {row_count} rows from local.default.dhis2_analytics")
            logger.info("DataFrame schema:")
            df.printSchema()
            logger.info("Sample data:")
            df.show(5, truncate=False)
        except AnalysisException as e:
            logger.error(f"Failed to read from Iceberg table: {e}")
            raise

        if row_count == 0:
            logger.warning("No data in Iceberg table, skipping PostgreSQL load")
            return

        # Define schema for the flattened DataFrame
        schema = StructType([
            StructField("data_uid", StringType(), True),
            StructField("org_unit_uid", StringType(), True),
            StructField("period_uid", StringType(), True),
            StructField("value", StringType(), True),
            StructField("numerator", StringType(), True),
            StructField("denominator", StringType(), True),
            StructField("factor", StringType(), True),
            StructField("multiplier", StringType(), True),
            StructField("divisor", StringType(), True),
            StructField("data_name", StringType(), True),
            StructField("data_code", StringType(), True),
            StructField("data_value_type", StringType(), True),
            StructField("data_aggregation_type", StringType(), True),
            StructField("org_unit_name", StringType(), True),
            StructField("period_name", StringType(), True),
            StructField("period_start_date", StringType(), True),
            StructField("period_end_date", StringType(), True)
        ])

        # Check if the table is already flattened
        is_flattened = all(col in actual_columns for col in ["data_uid", "org_unit_uid", "period_uid"])

        if is_flattened:
            logger.info("Iceberg table appears to be already flattened, skipping metadata transformation")
            transformed_df = df.select(
                col("data_uid"),
                col("org_unit_uid"),
                col("period_uid"),
                col("value").cast("string"),
                col("numerator").cast("string"),
                col("denominator").cast("string"),
                col("factor").cast("string"),
                col("multiplier").cast("string"),
                col("divisor").cast("string"),
                col("data_name"),
                col("data_code"),
                col("data_value_type"),
                col("data_aggregation_type"),
                col("org_unit_name"),
                col("period_name"),
                col("period_start_date"),
                col("period_end_date")
            )
        else:
            # Transform raw DHIS2 data
            transformed_df = df.select(
                col("dx").alias("data_name"),
                col("ou").alias("org_unit_name"),
                col("pe").alias("period_name"),
                col("value").cast("string"),
                col("numerator").cast("string"),
                col("denominator").cast("string"),
                col("factor").cast("string"),
                col("multiplier").cast("string"),
                col("divisor").cast("string")
            )

            # Load metadata (replace with actual metadata retrieval logic)
            metadata = spark.createDataFrame([
                (item["uid"], item.get("name", ""), item.get("code", ""), item.get("valueType", ""),
                 item.get("aggregationType", item.get("totalAggregationType", "")),
                 item.get("startDate", ""), item.get("endDate", ""))
                for item in json.loads("""
                {
                    "items": {
                        "202501": {"uid": "202501", "code": "202501", "name": "January 2025", "dimensionItemType": "PERIOD", "valueType": "TEXT", "totalAggregationType": "SUM", "startDate": "2025-01-01T00:00:00.000", "endDate": "2025-01-31T00:00:00.000"},
                        "wsBsC6gjHvn": {"uid": "wsBsC6gjHvn", "code": "KE_County_1", "name": "Mombasa County", "dimensionItemType": "ORGANISATION_UNIT", "valueType": "TEXT", "totalAggregationType": "SUM"},
                        "uTQOSp7rx5h": {"uid": "uTQOSp7rx5h", "name": "ANC Attendance", "dimensionItemType": "DATA_ELEMENT", "valueType": "NUMBER", "aggregationType": "SUM", "totalAggregationType": "SUM"},
                        "twcLHU9joUY": {"uid": "twcLHU9joUY", "name": "ANC Attendance New Clients", "dimensionItemType": "INDICATOR", "valueType": "NUMBER", "totalAggregationType": "SUM"}
                    }
                }
                """)["items"].values()
            ], ["uid", "name", "code", "valueType", "aggregationType", "startDate", "endDate"])

            # Create metadata DataFrames
            data_meta = metadata.select(
                col("uid").alias("data_uid"),
                col("name").alias("data_name_meta"),
                col("code").alias("data_code"),
                col("valueType").alias("data_value_type"),
                col("aggregationType").alias("data_aggregation_type")
            )
            org_unit_meta = metadata.select(
                col("uid").alias("org_unit_uid"),
                col("name").alias("org_unit_name_meta")
            )
            period_meta = metadata.select(
                col("uid").alias("period_uid"),
                col("name").alias("period_name_meta"),
                col("startDate").alias("period_start_date"),
                col("endDate").alias("period_end_date")
            )

            # Map names to UIDs
            name_to_uid = metadata.select("name", "uid").rdd.map(lambda x: (x.name, x.uid)).collectAsMap()
            transformed_df = transformed_df.withColumn(
                "data_uid",
                when(col("data_name").isin(list(name_to_uid.keys())), lit(name_to_uid.get(col("data_name").cast("string")))).otherwise(col("data_name"))
            ).withColumn(
                "org_unit_uid",
                when(col("org_unit_name").isin(list(name_to_uid.keys())), lit(name_to_uid.get(col("org_unit_name").cast("string")))).otherwise(col("org_unit_name"))
            ).withColumn(
                "period_uid",
                when(col("period_name").isin(list(name_to_uid.keys())), lit(name_to_uid.get(col("period_name").cast("string")))).otherwise(col("period_name"))
            )

            # Join with metadata
            final_df = transformed_df.join(data_meta, transformed_df.data_uid == data_meta.data_uid, "left_outer") \
                                    .join(org_unit_meta, transformed_df.org_unit_uid == org_unit_meta.org_unit_uid, "left_outer") \
                                    .join(period_meta, transformed_df.period_uid == period_meta.period_uid, "left_outer")

            # Select final columns
            final_df = final_df.select(
                col("data_uid"),
                col("org_unit_uid"),
                col("period_uid"),
                col("value"),
                col("numerator"),
                col("denominator"),
                col("factor"),
                col("multiplier"),
                col("divisor"),
                when(col("data_name_meta").isNotNull(), col("data_name_meta")).otherwise(col("data_name")).alias("data_name"),
                col("data_code"),
                col("data_value_type"),
                col("data_aggregation_type"),
                when(col("org_unit_name_meta").isNotNull(), col("org_unit_name_meta")).otherwise(col("org_unit_name")).alias("org_unit_name"),
                when(col("period_name_meta").isNotNull(), col("period_name_meta")).otherwise(col("period_name")).alias("period_name"),
                col("period_start_date"),
                col("period_end_date")
            )
        # Ensure all columns are present and handle nulls
        final_df = final_df.fillna({
            "numerator": "",
            "denominator": "",
            "factor": "",
            "multiplier": "",
            "divisor": "",
            "data_name": "",
            "data_code": "",
            "data_value_type": "",
            "data_aggregation_type": "",
            "org_unit_name": "",
            "period_name": "",
            "period_start_date": "",
            "period_end_date": ""
        })

        # Verify final schema
        final_columns = final_df.columns
        expected_final_columns = [field.name for field in schema.fields]
        if final_columns != expected_final_columns:
            logger.error(f"Final DataFrame schema mismatch. Expected: {expected_final_columns}, Actual: {final_columns}")
            raise ValueError(f"Final DataFrame schema mismatch. Expected: {expected_final_columns}, Actual: {final_columns}")

        # Cache the transformed DataFrame
        final_df.cache()
        logger.info("Transformed DataFrame cached")
        logger.info("Transformed DataFrame schema:")
        final_df.printSchema()
        logger.info("Sample transformed data:")
        final_df.show(5, truncate=False)

        # Write to PostgreSQL in batches
        batch_size = 1000
        total_batches = (row_count + batch_size - 1) // batch_size
        logger.info(f"Processing {row_count} rows in {total_batches} batches of {batch_size} rows")

        final_df = final_df.withColumn("row_index", monotonically_increasing_id())
        for batch_num in range(total_batches):
            start_idx = batch_num * batch_size
            end_idx = start_idx + batch_size
            batch_df = final_df.filter((final_df.row_index >= start_idx) & (final_df.row_index < end_idx)).drop("row_index")
            batch_row_count = batch_df.count()
            if batch_row_count == 0:
                logger.info(f"Batch {batch_num + 1} is empty, skipping")
                continue
            logger.info(f"Writing batch {batch_num + 1}/{total_batches} with {batch_row_count} rows to PostgreSQL")
            try:
                batch_df.write \
                    .format("jdbc") \
                    .option("url", postgres_url) \
                    .option("dbtable", "dhis2_analytics") \
                    .option("user", os.getenv("POSTGRES_USER", "postgres")) \
                    .option("password", os.getenv("POSTGRES_PASSWORD", "postgres")) \
                    .option("driver", "org.postgresql.Driver") \
                    .option("numPartitions", 4) \
                    .option("batchsize", 1000) \
                    .option("truncate", "false") \
                    .option("isolationLevel", "NONE") \
                    .mode("append") \
                    .save()
                logger.info(f"Batch {batch_num + 1}/{total_batches} loaded to PostgreSQL successfully")
            except Exception as batch_error:
                logger.error(f"Failed to write batch {batch_num + 1}/{total_batches} to PostgreSQL: {batch_error}")
                raise

        logger.info("All batches loaded to PostgreSQL successfully")
    except Exception as e:
        logger.error(f"Failed to load data to PostgreSQL: {e}")
        raise
    finally:
        if spark is not None:
            try:
                final_df.unpersist()
                spark.stop()
                logger.info("Spark session stopped")
            except Exception as stop_error:
                logger.error(f"Failed to stop Spark session: {stop_error}")


load_to_pg()