import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
from src.pipeline import transform


@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder \
        .appName("TestPipeline") \
        .master("local[*]") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


@pytest.fixture
def sample_df(spark):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("country", StringType(), True),
        StructField("status", StringType(), True),
        StructField("trust_score", FloatType(), True),
    ])
    data = [
        (1, "Acme Corp", "Raw Materials", "India", "Active", 95.5),
        (2, "Global Tech", "Electronics", "USA", "Active", 88.2),
        (3, "Eastern Logistics", "Logistics", "Singapore", "Inactive", 72.0),
        (4, "Low Trust Co", "Electronics", "UK", "Active", 60.0),
    ]
    return spark.createDataFrame(data, schema)


def test_transform_filters_active_only(sample_df):
    active_df, _ = transform(sample_df)
    statuses = [row["status"] for row in active_df.collect()]
    assert all(s == "Active" for s in statuses)


def test_transform_adds_risk_category(sample_df):
    active_df, _ = transform(sample_df)
    assert "risk_category" in active_df.columns


def test_risk_category_low(sample_df):
    active_df, _ = transform(sample_df)
    row = active_df.filter(active_df.id == 1).collect()[0]
    assert row["risk_category"] == "Low Risk"


def test_risk_category_medium(sample_df):
    active_df, _ = transform(sample_df)
    row = active_df.filter(active_df.id == 2).collect()[0]
    assert row["risk_category"] == "Medium Risk"


def test_risk_category_high(sample_df):
    active_df, _ = transform(sample_df)
    row = active_df.filter(active_df.id == 4).collect()[0]
    assert row["risk_category"] == "High Risk"


def test_summary_has_correct_columns(sample_df):
    _, summary_df = transform(sample_df)
    assert "category" in summary_df.columns
    assert "supplier_count" in summary_df.columns
    assert "avg_trust_score" in summary_df.columns