-- ============================================================================
-- gold_layer_ddl.sql
--
-- Builds Gold-layer analytical tables from the Silver healthcare tables
-- produced by silver_layer_transformations.py.
--
-- Gold tables:
--   1. gold_patient_360          - one row per patient: demographics + rollups
--   2. gold_encounter_summary    - one row per encounter: LOS, order/dx/event counts
--   3. gold_diagnosis_utilization- diagnosis-code level utilization & confirmation rates
--
-- Assumes silver tables live in the `silver` schema and gold tables are
-- written to the `gold` schema. Adjust schema names to match your catalog.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS gold;

-- ----------------------------------------------------------------------------
-- 1. gold_patient_360
--    Patient-level dimension enriched with encounter, order, and diagnosis
--    rollups. Intended as the primary "single view of patient" table for
--    dashboards and clinical demos.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE gold.gold_patient_360 AS
WITH encounter_rollup AS (
    SELECT
        person_id,
        COUNT(DISTINCT encntr_id)                                   AS total_encounters,
        SUM(CASE WHEN encntr_class_cd = 2 THEN 1 ELSE 0 END)        AS inpatient_encounters,
        ROUND(AVG(length_of_stay_days), 2)                          AS avg_length_of_stay_days,
        MAX(admit_dt_tm)                                            AS most_recent_admit_dt_tm
    FROM silver.silver_encounter
    GROUP BY person_id
),
order_rollup AS (
    SELECT
        person_id,
        COUNT(DISTINCT order_id)                                    AS total_orders,
        SUM(CASE WHEN is_open_order THEN 1 ELSE 0 END)              AS open_orders
    FROM silver.silver_clinical_orders
    GROUP BY person_id
),
diagnosis_rollup AS (
    SELECT
        person_id,
        COUNT(DISTINCT diagnosis_id)                                AS total_diagnoses,
        SUM(CASE WHEN is_confirmed THEN 1 ELSE 0 END)               AS confirmed_diagnoses,
        MAX(clinical_diag_dt_tm)                                    AS most_recent_diag_dt_tm
    FROM silver.silver_diagnosis
    GROUP BY person_id
)
SELECT
    p.person_id,
    p.mrn,
    p.name_first,
    p.name_last,
    p.birth_dt_tm,
    ROUND(DATEDIFF(CURRENT_DATE(), p.birth_dt_tm) / 365.25, 1)      AS approx_age_years,
    p.sex_desc,
    p.nationality_cd,
    p.marital_type_cd,
    p.is_deceased,
    COALESCE(e.total_encounters, 0)                                 AS total_encounters,
    COALESCE(e.inpatient_encounters, 0)                             AS inpatient_encounters,
    e.avg_length_of_stay_days,
    e.most_recent_admit_dt_tm,
    COALESCE(o.total_orders, 0)                                     AS total_orders,
    COALESCE(o.open_orders, 0)                                      AS open_orders,
    COALESCE(d.total_diagnoses, 0)                                  AS total_diagnoses,
    COALESCE(d.confirmed_diagnoses, 0)                              AS confirmed_diagnoses,
    d.most_recent_diag_dt_tm,
    CURRENT_TIMESTAMP()                                             AS _gold_load_ts
FROM silver.silver_patients p
LEFT JOIN encounter_rollup e  ON p.person_id = e.person_id
LEFT JOIN order_rollup     o  ON p.person_id = o.person_id
LEFT JOIN diagnosis_rollup d  ON p.person_id = d.person_id;


-- ----------------------------------------------------------------------------
-- 2. gold_encounter_summary
--    Encounter-level fact table: one row per encounter, with counts of
--    orders, diagnoses, and clinical events tied to that encounter, plus
--    length of stay. Useful for operational/utilization dashboards.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE gold.gold_encounter_summary AS
WITH order_counts AS (
    SELECT encntr_id, COUNT(DISTINCT order_id) AS order_count
    FROM silver.silver_clinical_orders
    GROUP BY encntr_id
),
diagnosis_counts AS (
    SELECT encntr_id, COUNT(DISTINCT diagnosis_id) AS diagnosis_count
    FROM silver.silver_diagnosis
    GROUP BY encntr_id
),
event_counts AS (
    SELECT encntr_id, COUNT(DISTINCT event_id) AS clinical_event_count
    FROM silver.silver_clinical_event
    GROUP BY encntr_id
)
SELECT
    enc.encntr_id,
    enc.person_id,
    pat.mrn,
    pat.name_first,
    pat.name_last,
    enc.fin_nbr,
    enc.encntr_type_cd,
    enc.encntr_class_cd,
    enc.admit_dt_tm,
    enc.disch_dt_tm,
    enc.length_of_stay_days,
    enc.is_date_anomaly,
    enc.disch_disposition_cd,
    enc.loc_facility_cd,
    enc.loc_unit_cd,
    enc.attending_prsnl_id,
    COALESCE(oc.order_count, 0)          AS order_count,
    COALESCE(dc.diagnosis_count, 0)      AS diagnosis_count,
    COALESCE(ec.clinical_event_count, 0) AS clinical_event_count,
    CURRENT_TIMESTAMP()                  AS _gold_load_ts
FROM silver.silver_encounter enc
LEFT JOIN silver.silver_patients pat  ON enc.person_id = pat.person_id
LEFT JOIN order_counts oc             ON enc.encntr_id = oc.encntr_id
LEFT JOIN diagnosis_counts dc         ON enc.encntr_id = dc.encntr_id
LEFT JOIN event_counts ec             ON enc.encntr_id = ec.encntr_id;


-- ----------------------------------------------------------------------------
-- 3. gold_diagnosis_utilization
--    Diagnosis-code level utilization: how often each source diagnosis code
--    appears, how often it's confirmed, distinct patients/encounters
--    affected, and the vocabulary it's coded in. Useful for case-mix /
--    epidemiology style reporting.
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TABLE gold.gold_diagnosis_utilization AS
SELECT
    d.source_identifier,
    d.source_vocabulary_cd,
    d.diag_type_cd,
    COUNT(DISTINCT d.diagnosis_id)                                        AS total_diagnosis_records,
    COUNT(DISTINCT d.person_id)                                           AS distinct_patients,
    COUNT(DISTINCT d.encntr_id)                                           AS distinct_encounters,
    SUM(CASE WHEN d.is_confirmed THEN 1 ELSE 0 END)                       AS confirmed_count,
    ROUND(
        SUM(CASE WHEN d.is_confirmed THEN 1 ELSE 0 END) / COUNT(*), 4
    )                                                                      AS confirmation_rate,
    MIN(d.clinical_diag_dt_tm)                                            AS first_seen_dt_tm,
    MAX(d.clinical_diag_dt_tm)                                            AS last_seen_dt_tm,
    CURRENT_TIMESTAMP()                                                   AS _gold_load_ts
FROM silver.silver_diagnosis d
GROUP BY
    d.source_identifier,
    d.source_vocabulary_cd,
    d.diag_type_cd
ORDER BY total_diagnosis_records DESC;
