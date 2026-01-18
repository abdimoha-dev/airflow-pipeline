from airflow.decorators import dag, task
import os
from datetime import datetime
import json
import csv
import boto3
from botocore.exceptions import NoCredentialsError, ClientError
from pyspark.sql import SparkSession
import logging
import psycopg2
from psycopg2 import OperationalError
from pyspark.sql.functions import col, lit, when, monotonically_increasing_id
from pyspark.sql.types import StructType, StructField, StringType, FloatType
from pyspark.sql.utils import AnalysisException

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

@dag(
    description="Moving DHIS2 data",
    schedule='@monthly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['dhis2', 'health', 'spark'],
)
def kenya_health_etl():
    @task
    def print_start():
        print("Hello, Airflow! Starting DHIS2 Data pipeline.")
        return "Hello Everybody"

    def validate_env_vars():
        """Validate required environment variables for MinIO."""
        required_vars = {
            "MINIO_ENDPOINT": os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
        }
        missing_vars = [var for var, value in required_vars.items() if not value]
        if missing_vars:
            logger.error(f"Missing environment variables: {', '.join(missing_vars)}")
            raise ValueError(f"Missing environment variables: {', '.join(missing_vars)}")
        return required_vars
    @task
    def testing_function():
        print("Testing Airflow DAG setup...")
        return "Testing Complete"

    def validate_postgres_connection():
        """Validate PostgreSQL connection."""
        try:
            postgres_url = os.getenv("POSTGRES_URL", "jdbc:postgresql://localhost:5432/kenya_health_warehouse")
            jdbc_parts = postgres_url.replace("jdbc:postgresql://", "").split("/")
            host_port = jdbc_parts[0].split(":")
            host = host_port[0]
            port = host_port[1] if len(host_port) > 1 else "5432"
            dbname = jdbc_parts[1] if len(jdbc_parts) > 1 else "kenya_health_warehouse"
            user = os.getenv("POSTGRES_USER", "postgres")
            password = os.getenv("POSTGRES_PASSWORD", "postgres")
            
            logger.info(f"Validating PostgreSQL connection: host={host}, port={port}, dbname={dbname}, user={user}")
            
            conn = psycopg2.connect(
                dbname=dbname,
                user=user,
                password=password,
                host=host,
                port=port
            )
            conn.close()
            logger.info(f"Successfully connected to PostgreSQL database: {dbname}")
        except OperationalError as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            raise

    def flatten_dhis2_response(data, csv_output_path):
        """Transforms the nested DHIS2 analytics JSON into a flat CSV table."""
        try:
            headers = data.get('headers', [])
            rows = data.get('rows', [])
            meta_data = data.get('metaData', {}).get('items', {})

            if not headers or not rows:
                logger.warning("No headers or rows found in JSON data, skipping CSV creation")
                return None

            header_names = [h['name'] for h in headers]
            logger.info(f"Headers: {header_names}")

            name_to_uid = {}
            for uid, item in meta_data.items():
                name = item.get('name')
                if name:
                    name_to_uid[name] = uid

            valid_rows = 0
            with open(csv_output_path, 'w', newline='', encoding='utf-8-sig') as csvfile:
                writer = csv.writer(csvfile)
                csv_header_row = [
                    'data_uid', 'org_unit_uid', 'period_uid',
                    'value', 'numerator', 'denominator', 'factor', 'multiplier', 'divisor',
                    'data_name', 'data_code', 'data_value_type', 'data_aggregation_type',
                    'org_unit_name', 'period_name', 'period_start_date', 'period_end_date'
                ]
                writer.writerow(csv_header_row)

                for row in rows:
                    if len(row) < 3:
                        logger.warning(f"Skipping malformed row: {row}")
                        continue

                    data_name = row[0]
                    org_unit_name = row[1]
                    period_name = row[2]

                    data_uid = name_to_uid.get(data_name, data_name)
                    org_unit_uid = name_to_uid.get(org_unit_name, org_unit_name)
                    period_uid = name_to_uid.get(period_name, period_name)

                    if len(row) >= 9:
                        measure_values = row[3:9]
                    else:
                        measure_values = [row[3] if len(row) > 3 else ''] + [''] * 5

                    data_meta = meta_data.get(data_uid, {})
                    org_unit_meta = meta_data.get(org_unit_uid, {})
                    period_meta = meta_data.get(period_uid, {})

                    flat_row = [
                        data_uid, org_unit_uid, period_uid,
                        *measure_values,
                        data_meta.get('name', data_name),
                        data_meta.get('code', ''),
                        data_meta.get('valueType', ''),
                        data_meta.get('aggregationType', data_meta.get('totalAggregationType', '')),
                        org_unit_meta.get('name', org_unit_name),
                        period_meta.get('name', period_name),
                        period_meta.get('startDate', ''),
                        period_meta.get('endDate', '')
                    ]
                    writer.writerow(flat_row)
                    valid_rows += 1

                if valid_rows == 0:
                    logger.warning("No valid rows processed, CSV file is empty")
                    return None

                logger.info(f"Flattened CSV saved to: {csv_output_path} with {valid_rows} rows")
                return csv_output_path
        except Exception as e:
            logger.error(f"Failed to flatten JSON to CSV: {e}")
            raise

    def upload_to_minio(csv_path, bucket_name, object_name):
        """Upload the CSV file to MinIO."""
        try:
            validate_env_vars()
            s3 = boto3.client(
                "s3",
                endpoint_url=os.getenv("MINIO_ENDPOINT"),
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            )
            if not os.path.exists(csv_path):
                logger.error(f"CSV file not found: {csv_path}")
                raise FileNotFoundError(f"CSV file not found: {csv_path}")

            s3.upload_file(csv_path, bucket_name, object_name)
            logger.info(f"Uploaded {csv_path} to s3://{bucket_name}/{object_name}")
            return f"s3a://{bucket_name}/{object_name}"
        except NoCredentialsError:
            logger.error("Unable to locate MinIO credentials. Ensure AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are set.")
            raise
        except ClientError as e:
            logger.error(f"MinIO client error: {e}")
            raise
        except Exception as e:
            logger.error(f"Failed to upload to MinIO: {e}")
            raise

    @task
    def data_extraction():
        """Process DHIS2 JSON, generate CSV, and upload to MinIO."""
        try:
            json_input_path = "/home/moha/dataEngineering/kenya-health-etl/data/FP data2.json"
            output_dir = "/home/moha/dataEngineering/kenya-health-etl/data"
            os.makedirs(output_dir, exist_ok=True)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            json_output_path = os.path.join(output_dir, f"dhis2_raw_{timestamp}.json")
            csv_output_path = os.path.join(output_dir, f"dhis2_flat_{timestamp}.csv")

            if not os.path.exists(json_input_path):
                logger.error(f"Input JSON file not found: {json_input_path}")
                raise FileNotFoundError(f"Input JSON file not found: {json_input_path}")

            with open(json_input_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            logger.info(f"Loaded JSON from: {json_input_path}")

            with open(json_output_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            logger.info(f"Raw JSON saved to: {json_output_path}")

            csv_path = flatten_dhis2_response(data, csv_output_path)
            if csv_path is None:
                logger.warning("No valid CSV generated, skipping upload")
                raise ValueError("No valid CSV generated")

            minio_object_name = f"data_{timestamp}.csv"
            csv_s3_path = upload_to_minio(csv_path, "dhis2-raw", minio_object_name)
            logger.info(f"Data extraction completed, CSV uploaded to: {csv_s3_path}")
            return csv_s3_path
        except Exception as e:
            logger.error(f"Data extraction failed: {e}")
            raise

    @task
    def create_iceberg_table():
        """Create Iceberg table for DHIS2 analytics data."""
        spark = None
        try:
            spark = SparkSession.builder \
                .appName("DHIS2 to Iceberg") \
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
                .config("spark.driver.memory", "4g") \
                .config("spark.executor.memory", "4g") \
                .getOrCreate()
            logger.info("Spark session initialized successfully for table creation")

            spark.catalog.setCurrentCatalog("local")

            s3 = boto3.client(
                "s3",
                endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            )
            try:
                s3.head_bucket(Bucket="dhis2-raw")
                logger.info("MinIO bucket dhis2-raw is accessible")
            except ClientError as e:
                logger.error(f"Failed to access MinIO bucket dhis2-raw: {e}")
                raise

            spark.sql("CLEAR CACHE")

            spark.sql("DROP TABLE IF EXISTS local.default.dhis2_analytics PURGE")

            spark.sql("CREATE DATABASE IF NOT EXISTS local.default")
            spark.sql("""
                CREATE TABLE local.default.dhis2_analytics (
                    data_uid STRING,
                    org_unit_uid STRING,
                    period_uid STRING,
                    value FLOAT,
                    numerator FLOAT,
                    denominator FLOAT,
                    factor FLOAT,
                    multiplier FLOAT,
                    divisor FLOAT,
                    data_name STRING,
                    data_code STRING,
                    data_value_type STRING,
                    data_aggregation_type STRING,
                    org_unit_name STRING,
                    period_name STRING,
                    period_start_date STRING,
                    period_end_date STRING
                ) USING iceberg
                PARTITIONED BY (period_uid)
            """)
            logger.info("Created Iceberg table local.default.dhis2_analytics")

            spark.sql("USE local")
            tables = spark.sql("SHOW TABLES IN default")
            tables.show()
            if tables.filter("tableName = 'dhis2_analytics'").count() == 0:
                logger.error("Table local.default.dhis2_analytics was not created successfully")
                raise ValueError("Table local.default.dhis2_analytics was not created successfully")
            logger.info("Table local.default.dhis2_analytics verified")

            logger.info("Iceberg table schema:")
            spark.sql("DESCRIBE local.default.dhis2_analytics").show(truncate=False)
        except Exception as e:
            logger.error(f"Failed to create Iceberg table: {e}")
            raise
        finally:
            if spark is not None:
                spark.stop()
                logger.info("Spark session stopped")

    @task
    def load_to_iceberg(csv_s3_path: str):
        """Load CSV data from MinIO into Iceberg table."""
        if not csv_s3_path:
            logger.warning("No CSV path provided, skipping Iceberg load")
            return
        spark = None
        try:
            spark = SparkSession.builder \
                .appName("DHIS2 to Iceberg") \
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
                .config("spark.driver.memory", "2g") \
                .config("spark.executor.memory", "2g") \
                .config("spark.log.level", "DEBUG") \
                .getOrCreate()
            logger.info("Spark session initialized successfully")

            spark.catalog.setCurrentCatalog("local")

            s3 = boto3.client(
                "s3",
                endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
            )
            bucket_name = "dhis2-raw"
            object_name = csv_s3_path.replace("s3a://dhis2-raw/", "")
            try:
                s3.head_object(Bucket=bucket_name, Key=object_name)
                logger.info(f"Confirmed CSV exists at s3://{bucket_name}/{object_name}")
            except ClientError as e:
                logger.error(f"CSV not found at s3://{bucket_name}/{object_name}: {e}")
                raise

            df = spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .csv(csv_s3_path)
            row_count = df.count()
            logger.info(f"Read {row_count} rows from {csv_s3_path}")

            if row_count == 0:
                logger.warning(f"No data in {csv_s3_path}, skipping Iceberg load")
                return

            logger.info("CSV DataFrame schema:")
            df.printSchema()

            expected_columns = [
                'data_uid', 'org_unit_uid', 'period_uid',
                'value', 'numerator', 'denominator', 'factor', 'multiplier', 'divisor',
                'data_name', 'data_code', 'data_value_type', 'data_aggregation_type',
                'org_unit_name', 'period_name', 'period_start_date', 'period_end_date'
            ]

            actual_columns = df.columns
            missing_columns = [col for col in expected_columns if col not in actual_columns]
            if missing_columns:
                logger.error(f"Missing columns in CSV: {missing_columns}")
                raise ValueError(f"CSV schema does not match expected schema. Missing columns: {missing_columns}")

            df = df.select(
                col("data_uid").cast("string"),
                col("org_unit_uid").cast("string"),
                col("period_uid").cast("string"),
                col("value").cast("float"),
                col("numerator").cast("float"),
                col("denominator").cast("float"),
                col("factor").cast("float"),
                col("multiplier").cast("float"),
                col("divisor").cast("float"),
                col("data_name").cast("string"),
                col("data_code").cast("string"),
                col("data_value_type").cast("string"),
                col("data_aggregation_type").cast("string"),
                col("org_unit_name").cast("string"),
                col("period_name").cast("string"),
                col("period_start_date").cast("string"),
                col("period_end_date").cast("string")
            )

            df.write \
                .mode("append") \
                .saveAsTable("local.default.dhis2_analytics")
            logger.info("Loaded data into Iceberg table local.default.dhis2_analytics")

            logger.info("Verifying Iceberg table data:")
            iceberg_df = spark.sql("SELECT * FROM local.default.dhis2_analytics")
            iceberg_row_count = iceberg_df.count()
            logger.info(f"Iceberg table contains {iceberg_row_count} rows")
            logger.info("Iceberg table schema after load:")
            spark.sql("DESCRIBE local.default.dhis2_analytics").show(truncate=False)
            logger.info("Sample data from Iceberg table:")
            iceberg_df.show(5, truncate=False)
        except Exception as e:
            logger.error(f"Failed to load data to Iceberg: {e}")
            raise
        finally:
            if spark is not None:
                spark.stop()
                logger.info("Spark session stopped")

    @task
    def load_to_pg():
        spark = None
        try:
            validate_postgres_connection()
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

            spark.catalog.setCurrentCatalog("local")
            spark.sql("CLEAR CACHE")
            spark.sql("USE local")

            logger.info("Tables in catalog local:")
            tables = spark.sql("SHOW TABLES IN default")
            tables.show()

            if tables.filter("tableName = 'dhis2_analytics'").count() == 0:
                logger.error("Table local.default.dhis2_analytics does not exist")
                raise ValueError("Table local.default.dhis2_analytics does not exist")

            logger.info("Describing local.default.dhis2_analytics:")
            schema_df = spark.sql("DESCRIBE local.default.dhis2_analytics")
            schema_df.show(truncate=False)
            actual_columns = [row.col_name for row in schema_df.collect()]
            logger.info(f"Actual columns in Iceberg table: {actual_columns}")

            # Define expected columns (based on flattened schema from create_iceberg_table)
            expected_columns = [
                "data_uid", "org_unit_uid", "period_uid",
                "value", "numerator", "denominator", "factor", "multiplier", "divisor",
                "data_name", "data_code", "data_value_type", "data_aggregation_type",
                "org_unit_name", "period_name", "period_start_date", "period_end_date"
            ]

            # Validate schema
            missing_cols = [col for col in expected_columns if col not in actual_columns]
            if missing_cols:
                logger.error(f"Missing expected columns in Iceberg table: {missing_cols}")
                raise ValueError(f"Iceberg table schema mismatch. Missing columns: {missing_cols}")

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

            # Define schema for PostgreSQL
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

            # Select and cast columns to match PostgreSQL schema
            final_df = df.select(
                col("data_uid").cast("string"),
                col("org_unit_uid").cast("string"),
                col("period_uid").cast("string"),
                col("value").cast("string"),
                col("numerator").cast("string"),
                col("denominator").cast("string"),
                col("factor").cast("string"),
                col("multiplier").cast("string"),
                col("divisor").cast("string"),
                col("data_name").cast("string"),
                col("data_code").cast("string"),
                col("data_value_type").cast("string"),
                col("data_aggregation_type").cast("string"),
                col("org_unit_name").cast("string"),
                col("period_name").cast("string"),
                col("period_start_date").cast("string"),
                col("period_end_date").cast("string")
            )

            # Ensure all columns have default values for nulls
            final_df = final_df.fillna({
                "data_uid": "",
                "org_unit_uid": "",
                "period_uid": "",
                "value": "",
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

            final_df.cache()
            logger.info("Transformed DataFrame cached")
            logger.info("Transformed DataFrame schema:")
            final_df.printSchema()
            logger.info("Sample transformed data:")
            final_df.show(5, truncate=False)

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
                # logger.info(f" THOUSAND_SEPARATOR f"Writing batch {batch_num + 1}/{total_batches} with {batch_row_count} rows to PostgreSQL")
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

    task_start = print_start()
    task_testing = testing_function()
    task_create_iceberg_table = create_iceberg_table()
    task_dhis2_extraction = data_extraction()
    task_load_to_iceberg = load_to_iceberg(task_dhis2_extraction)
    task_load_to_pg = load_to_pg()

    task_start >> task_testing >> task_create_iceberg_table >> task_dhis2_extraction >> task_load_to_iceberg >> task_load_to_pg

kenya_health_etl()