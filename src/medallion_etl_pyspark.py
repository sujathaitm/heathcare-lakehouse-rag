"""PySpark Medallion ELT Pipeline (Bronze -> Silver -> Gold Star Schema) for Databricks Delta Lake."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def get_spark(app_name: str = "HealthcareMedallionLakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def build_bronze(spark: SparkSession, raw_dir: str, bronze_dir: str) -> tuple[DataFrame, DataFrame]:
    members_bronze = (
        spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_dir}/members.csv")
        .withColumn("_ingested_at", F.current_timestamp())
    )
    claims_bronze = (
        spark.read.option("header", True).option("inferSchema", True).csv(f"{raw_dir}/claims.csv")
        .withColumn("_ingested_at", F.current_timestamp())
    )
    members_bronze.write.format("delta").mode("overwrite").save(f"{bronze_dir}/members")
    claims_bronze.write.format("delta").mode("overwrite").save(f"{bronze_dir}/claims")
    return members_bronze, claims_bronze


def transform_silver(members_bronze: DataFrame, claims_bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    member_win = Window.partitionBy("member_id").orderBy(F.col("updated_at").desc())
    members_silver = (
        members_bronze.filter(F.col("member_id").isNotNull())
        .withColumn("rn", F.row_number().over(member_win))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("state", F.upper(F.trim(F.col("state"))))
    )

    claim_win = Window.partitionBy("claim_id").orderBy(F.col("_ingested_at").desc())
    claims_silver = (
        claims_bronze.filter(F.col("claim_id").isNotNull() & (F.col("billed_amount") >= 0))
        .withColumn("rn", F.row_number().over(claim_win))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("service_date", F.to_date("service_date"))
        .withColumn("member_out_of_pocket", F.round(F.col("billed_amount") - F.col("paid_amount"), 2))
        .join(members_silver.select("member_id"), on="member_id", how="inner")
    )
    return members_silver, claims_silver


def build_gold_star_schema(
    members_silver: DataFrame, claims_silver: DataFrame, gold_dir: str
) -> dict[str, DataFrame]:
    dim_member = members_silver.select(
        "member_id", "first_name", "last_name", "ssn", "dob", "state", "plan_type", "risk_score"
    )

    dim_medication = (
        claims_silver.select("ndc_code", "drug_name", "drug_class")
        .dropDuplicates(["ndc_code"])
    )

    fact_claims = claims_silver.select(
        "claim_id",
        "member_id",
        "ndc_code",
        "claim_type",
        "icd10_code",
        "service_date",
        F.year("service_date").alias("service_year"),
        F.month("service_date").alias("service_month"),
        "billed_amount",
        "paid_amount",
        "member_out_of_pocket",
        "adherence_days_supply",
        F.when(F.col("adherence_days_supply") >= 80, F.lit(1)).otherwise(F.lit(0)).alias("is_adherent_80_pdc"),
    )

    dim_member.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_member")
    dim_medication.write.format("delta").mode("overwrite").save(f"{gold_dir}/dim_medication")
    (
        fact_claims.write.format("delta")
        .mode("overwrite")
        .partitionBy("service_year", "service_month")
        .save(f"{gold_dir}/fact_healthcare_claims")
    )
    return {
        "dim_member": dim_member,
        "dim_medication": dim_medication,
        "fact_healthcare_claims": fact_claims,
    }


if __name__ == "__main__":
    spark_session = get_spark()
    m_bronze, c_bronze = build_bronze(spark_session, "data/raw", "data/lakehouse/bronze")
    m_silver, c_silver = transform_silver(m_bronze, c_bronze)
    build_gold_star_schema(m_silver, c_silver, "data/lakehouse/gold")
    print("Medallion ETL completed: Gold Star Schema tables written to Delta Lake.")
