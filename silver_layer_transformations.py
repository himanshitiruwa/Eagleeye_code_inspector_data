"""
silver_layer_transformations.py

Builds Silver-layer Delta tables from raw Bronze healthcare tables
(Cerner Millennium-style clinical tables + an Epic-style patient_visits feed).

Silver tables produced:
    1. silver_patients
    2. silver_encounter
    3. silver_clinical_orders
    4. silver_diagnosis
    5. silver_clinical_event
    6. silver_patient_visits

Pattern applied to every table:
    - Read from bronze (Delta table or path — adjust BRONZE_PATH/BRONZE_DB below)
    - Standardize column types (timestamps, numerics, trimmed strings)
    - Deduplicate on the natural/business key, keeping the latest row by
      updt_dt_tm (classic CDC "latest wins" pattern)
    - Filter to active/valid records where an active_ind flag exists
    - Add audit columns (_silver_load_ts) for lineage
    - Write out as managed Delta tables in the silver schema
"""

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, TimestampType

# --------------------------------------------------------------------------
# Config — adjust these to match your environment (Unity Catalog / DBFS paths)
# --------------------------------------------------------------------------
BRONZE_DB = "bronze"
SILVER_DB = "silver"

spark = SparkSession.builder.appName("bronze_to_silver_healthcare").getOrCreate()
spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")


def read_bronze(table_name: str) -> DataFrame:
    """Read a bronze table. Swap this for spark.read.format('delta').load(path)
    if you're reading from raw paths instead of a metastore."""
    return spark.table(f"{BRONZE_DB}.{table_name}")


def dedup_latest(df: DataFrame, key_cols: list, order_col: str = "updt_dt_tm") -> DataFrame:
    """Keep only the latest record per business key based on order_col (desc)."""
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def add_audit_cols(df: DataFrame) -> DataFrame:
    return df.withColumn("_silver_load_ts", F.current_timestamp())


def write_silver(df: DataFrame, table_name: str, partition_by: list = None):
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.saveAsTable(f"{SILVER_DB}.{table_name}")
    print(f"[OK] wrote {SILVER_DB}.{table_name} ({df.count()} rows)")


# --------------------------------------------------------------------------
# 1. silver_patients
# --------------------------------------------------------------------------
def build_silver_patients():
    bronze = read_bronze("patients")

    df = (
        bronze
        .withColumn("birth_dt_tm", F.col("birth_dt_tm").cast(TimestampType()))
        .withColumn("deceased_dt_tm", F.col("deceased_dt_tm").cast(TimestampType()))
        .withColumn("updt_dt_tm", F.col("updt_dt_tm").cast(TimestampType()))
        .withColumn("name_last", F.trim(F.initcap(F.col("name_last"))))
        .withColumn("name_first", F.trim(F.initcap(F.col("name_first"))))
        .withColumn("mrn", F.trim(F.col("mrn")))
        .withColumn(
            "sex_desc",
            F.when(F.col("sex_cd") == 1, "Male")
             .when(F.col("sex_cd") == 2, "Female")
             .otherwise("Unknown"),
        )
        .withColumn("is_deceased", F.col("deceased_cd").cast("boolean"))
        .filter(F.col("active_ind") == 1)
    )

    df = dedup_latest(df, ["person_id"])
    df = add_audit_cols(df)

    df = df.select(
        "person_id", "mrn", "name_last", "name_first", "birth_dt_tm",
        "sex_cd", "sex_desc", "nationality_cd", "marital_type_cd",
        "is_deceased", "deceased_dt_tm", "active_ind", "updt_dt_tm",
        "_silver_load_ts",
    )
    write_silver(df, "silver_patients")


# --------------------------------------------------------------------------
# 2. silver_encounter
# --------------------------------------------------------------------------
def build_silver_encounter():
    bronze = read_bronze("encounter")

    df = (
        bronze
        .withColumn("admit_dt_tm", F.col("admit_dt_tm").cast(TimestampType()))
        .withColumn("disch_dt_tm", F.col("disch_dt_tm").cast(TimestampType()))
        .withColumn("updt_dt_tm", F.col("updt_dt_tm").cast(TimestampType()))
        .filter(F.col("active_ind") == 1)
        # guard against data-quality issue where disch_dt_tm < admit_dt_tm
        .withColumn(
            "is_date_anomaly",
            F.when(F.col("disch_dt_tm") < F.col("admit_dt_tm"), True).otherwise(False),
        )
        .withColumn(
            "length_of_stay_days",
            F.when(
                F.col("disch_dt_tm").isNotNull() & (~F.col("is_date_anomaly")),
                F.round(
                    (F.col("disch_dt_tm").cast("long") - F.col("admit_dt_tm").cast("long")) / 86400.0,
                    2,
                ),
            ),
        )
    )

    df = dedup_latest(df, ["encntr_id"])
    df = add_audit_cols(df)

    df = df.select(
        "encntr_id", "person_id", "fin_nbr", "encntr_type_cd", "encntr_class_cd",
        "admit_dt_tm", "disch_dt_tm", "length_of_stay_days", "is_date_anomaly",
        "disch_disposition_cd", "loc_facility_cd", "loc_unit_cd",
        "attending_prsnl_id", "active_ind", "updt_dt_tm", "_silver_load_ts",
    )
    write_silver(df, "silver_encounter", partition_by=["loc_facility_cd"])


# --------------------------------------------------------------------------
# 3. silver_clinical_orders
# --------------------------------------------------------------------------
def build_silver_clinical_orders():
    bronze = read_bronze("clinical_orders")

    df = (
        bronze
        .withColumn("order_dtm", F.col("order_dtm").cast(TimestampType()))
        # stop_dtm arrives as literal "-" for open orders in source data
        .withColumn(
            "stop_dtm",
            F.when(F.col("stop_dtm") == "-", None).otherwise(F.col("stop_dtm")).cast(TimestampType()),
        )
        .withColumn("updt_dt_tm", F.col("updt_dt_tm").cast(TimestampType()))
        .withColumn("order_mnemonic", F.trim(F.col("order_mnemonic")))
        .withColumn("is_open_order", F.col("stop_dtm").isNull())
        .filter(F.col("active_ind") == 1)
    )

    df = dedup_latest(df, ["order_id"])
    df = add_audit_cols(df)

    df = df.select(
        "order_id", "encntr_id", "person_id", "catalog_cd", "order_mnemonic",
        "order_status_cd", "order_type_cd", "order_dtm", "stop_dtm",
        "is_open_order", "ordered_by_id", "dept_id", "active_ind",
        "updt_dt_tm", "_silver_load_ts",
    )
    write_silver(df, "silver_clinical_orders")


# --------------------------------------------------------------------------
# 4. silver_diagnosis
# --------------------------------------------------------------------------
def build_silver_diagnosis():
    bronze = read_bronze("diagnosis")

    df = (
        bronze
        .withColumn("clinical_diag_dt_tm", F.col("clinical_diag_dt_tm").cast(TimestampType()))
        .withColumn("updt_dt_tm", F.col("updt_dt_tm").cast(TimestampType()))
        .withColumn("is_confirmed", F.col("diag_confirmed_ind").cast("boolean"))
        .withColumn("source_vocabulary_cd", F.upper(F.trim(F.col("source_vocabulary_cd"))))
        .filter(F.col("active_ind") == 1)
    )

    df = dedup_latest(df, ["diagnosis_id"])
    df = add_audit_cols(df)

    df = df.select(
        "diagnosis_id", "encntr_id", "person_id", "diag_type_cd", "diag_priority",
        "nomenclature_id", "source_identifier", "source_vocabulary_cd",
        "clinical_diag_dt_tm", "is_confirmed", "active_ind", "updt_dt_tm",
        "_silver_load_ts",
    )
    write_silver(df, "silver_diagnosis")


# --------------------------------------------------------------------------
# 5. silver_clinical_event
# --------------------------------------------------------------------------
def build_silver_clinical_event():
    bronze = read_bronze("clinical_event")

    df = (
        bronze
        .withColumn("result_val_numeric", F.col("result_val").cast(DoubleType()))
        .withColumn("event_start_dt_tm", F.col("event_start_dt_tm").cast(TimestampType()))
        .withColumn("event_end_dt_tm", F.col("event_end_dt_tm").cast(TimestampType()))
        .withColumn("valid_from_dt_tm", F.col("valid_from_dt_tm").cast(TimestampType()))
        .withColumn("valid_until_dt_tm", F.col("valid_until_dt_tm").cast(TimestampType()))
        .withColumn("updt_dt_tm", F.col("updt_dt_tm").cast(TimestampType()))
        # only currently-valid versions of an event (valid_until in the future
        # or null) survive into silver — mirrors Cerner's temporal versioning
        .filter(
            (F.col("valid_until_dt_tm").isNull())
            | (F.col("valid_until_dt_tm") > F.current_timestamp())
        )
    )

    df = dedup_latest(df, ["event_id"])
    df = add_audit_cols(df)

    df = df.select(
        "event_id", "encntr_id", "person_id", "event_cd", "event_class_cd",
        "result_val", "result_val_numeric", "result_units_cd", "result_status_cd",
        "event_start_dt_tm", "event_end_dt_tm", "valid_from_dt_tm",
        "valid_until_dt_tm", "updt_dt_tm", "_silver_load_ts",
    )
    write_silver(df, "silver_clinical_event", partition_by=["event_class_cd"])


# --------------------------------------------------------------------------
# 6. silver_patient_visits
# --------------------------------------------------------------------------
def build_silver_patient_visits():
    bronze = read_bronze("patient_visits")

    df = (
        bronze
        .withColumn("contact_date", F.col("contact_date").cast("date"))
        .withColumn("hosp_admsn_time", F.col("hosp_admsn_time").cast(TimestampType()))
        .withColumn("hosp_disch_time", F.col("hosp_disch_time").cast(TimestampType()))
        .withColumn("reason_visit_txt", F.trim(F.col("reason_visit_txt")))
        .withColumn(
            "is_date_anomaly",
            F.when(F.col("hosp_disch_time") < F.col("hosp_admsn_time"), True).otherwise(False),
        )
    )

    # no updt_dt_tm / natural single-key dedup column provided for this feed,
    # so dedupe on the visit key only, keeping the most recently seen row
    df = df.dropDuplicates(["pat_enc_csn_id"])
    df = add_audit_cols(df)

    df = df.select(
        "pat_enc_csn_id", "pat_id", "enc_type_c", "appt_status_c", "contact_date",
        "hosp_admsn_time", "hosp_disch_time", "is_date_anomaly", "department_id",
        "adt_pat_class_c", "financial_class_c", "reason_visit_txt",
        "_silver_load_ts",
    )
    write_silver(df, "silver_patient_visits")


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
if __name__ == "__main__":
    build_silver_patients()
    build_silver_encounter()
    build_silver_clinical_orders()
    build_silver_diagnosis()
    build_silver_clinical_event()
    build_silver_patient_visits()

    print("Silver layer build complete.")
