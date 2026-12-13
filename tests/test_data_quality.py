"""Automated Pytest Data Quality & Star Schema Assertions."""
import pytest
from src.generate_synthetic_data import generate_claims, generate_members
from src.medallion_etl_pyspark import build_gold_star_schema, get_spark, transform_silver


@pytest.fixture(scope="module")
def spark():
    session = get_spark("HealthcareLakehouseTests")
    yield session
    session.stop()


def test_silver_and_gold_quality(spark, tmp_path):
    members_pd = generate_members(100)
    claims_pd = generate_claims(members_pd, 500)

    m_bronze = spark.createDataFrame(members_pd).withColumn("_ingested_at", spark.sql("SELECT current_timestamp()").first()[0])
    c_bronze = spark.createDataFrame(claims_pd).withColumn("_ingested_at", spark.sql("SELECT current_timestamp()").first()[0])

    m_silver, c_silver = transform_silver(m_bronze, c_bronze)
    gold = build_gold_star_schema(m_silver, c_silver, str(tmp_path / "gold"))

    assert gold["dim_member"].count() == gold["dim_member"].select("member_id").distinct().count()
    assert gold["fact_healthcare_claims"].count() == 500

    null_members = gold["fact_healthcare_claims"].filter("member_id IS NULL OR paid_amount < 0").count()
    assert null_members == 0
