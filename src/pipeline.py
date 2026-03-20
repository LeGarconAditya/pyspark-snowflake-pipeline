import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round, avg, count
import snowflake.connector
from cryptography.hazmat.primitives import serialization


def create_spark_session():
    """Create and return a Spark session."""
    spark = SparkSession.builder \
        .appName("SupplierDataPipeline") \
        .master("local[*]") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def extract(spark, filepath):
    """Extract data from CSV file."""
    print("📥 Extracting data from CSV...")
    df = spark.read.csv(filepath, header=True, inferSchema=True)
    print(f"✅ Extracted {df.count()} records")
    return df


def transform(df):
    """Apply PySpark transformations."""
    print("🔄 Transforming data...")

    # 1. Add risk category based on trust score
    df = df.withColumn("risk_category",
        when(col("trust_score") >= 90, "Low Risk")
        .when(col("trust_score") >= 75, "Medium Risk")
        .otherwise("High Risk")
    )

    # 2. Round trust score to 1 decimal
    df = df.withColumn("trust_score", round(col("trust_score"), 1))

    # 3. Filter only active suppliers
    active_df = df.filter(col("status") == "Active")

    # 4. Aggregate — average trust score by category
    summary_df = active_df.groupBy("category").agg(
        count("id").alias("supplier_count"),
        round(avg("trust_score"), 2).alias("avg_trust_score")
    )

    print(f"✅ Transformed data — {active_df.count()} active suppliers")
    print("\n📊 Summary by category:")
    summary_df.show()

    return active_df, summary_df


def load_to_snowflake(df, table_name):
    """Load PySpark DataFrame to Snowflake."""
    print(f"📤 Loading data to Snowflake table: {table_name}...")

    private_key_str = os.environ["SNOWFLAKE_PRIVATE_KEY"]
    private_key = serialization.load_pem_private_key(
        private_key_str.encode(),
        password=None
    )
    private_key_bytes = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key=private_key_bytes,
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"]
    )

    cursor = conn.cursor()

    # Create table if not exists
    if table_name == "ACTIVE_SUPPLIERS":
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS ACTIVE_SUPPLIERS (
                id INTEGER,
                name VARCHAR,
                category VARCHAR,
                country VARCHAR,
                status VARCHAR,
                trust_score FLOAT,
                risk_category VARCHAR
            )
        """)
    else:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS SUPPLIER_SUMMARY (
                category VARCHAR,
                supplier_count INTEGER,
                avg_trust_score FLOAT
            )
        """)

    # Truncate and reload
    cursor.execute(f"TRUNCATE TABLE IF EXISTS {table_name}")

    # Convert to pandas and insert
    pandas_df = df.toPandas()
    for _, row in pandas_df.iterrows():
        placeholders = ", ".join(["%s"] * len(row))
        values = tuple(row)
        cursor.execute(
            f"INSERT INTO {table_name} VALUES ({placeholders})", values
        )

    conn.commit()
    cursor.close()
    conn.close()
    print(f"✅ Loaded {len(pandas_df)} records to {table_name}")


def run_pipeline():
    """Run the full ETL pipeline."""
    print("🚀 Starting Supplier Data Pipeline...")
    print("=" * 50)

    spark = create_spark_session()

    # Extract
    df = extract(spark, "data/suppliers.csv")

    # Transform
    active_df, summary_df = transform(df)

    # Load to Snowflake
    load_to_snowflake(active_df, "ACTIVE_SUPPLIERS")
    load_to_snowflake(summary_df, "SUPPLIER_SUMMARY")

    spark.stop()
    print("=" * 50)
    print("✅ Pipeline completed successfully!")


if __name__ == "__main__":
    run_pipeline()