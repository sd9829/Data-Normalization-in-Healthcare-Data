import os
import sys

from pyspark.sql import SparkSession

# DataProcessor.py lives in the same src/ directory
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from DataProcessor import DataProcesser


def create_spark_session(memory: str = "4g") -> SparkSession:
    return (
        SparkSession.builder.appName("HealthcareDataNormalization")
        .config("spark.driver.memory", memory)
        .getOrCreate()
    )


def print_header():
    print("*" * 80)
    print("        HEALTHCARE DATA NORMALIZATION — SNOWFLAKE SCHEMA PIPELINE")
    print("                DSCI-644 Project 3 | Legacy Healthcare Dataset 34")
    print("*" * 80)


def run_validation(processor, all_tables):
    """Run PK uniqueness, FK integrity, and null checks across all tables."""
    print("\n" + "=" * 80)
    print("STEP 4: DATA QUALITY VALIDATION")
    print("-" * 80)

    (
        dim_patient,
        dim_insurance,
        dim_billing,
        dim_provider,
        dim_location,
        dim_primary_diag,
        dim_secondary_diag,
        dim_treatment,
        dim_prescription,
        dim_lab_order,
        fact_visit,
    ) = all_tables

    print("\n PRIMARY KEY UNIQUENESS")
    processor.validate_pk_uniqueness(dim_patient, "patient_id", "DimPatient")
    processor.validate_pk_uniqueness(dim_insurance, "insurance_id", "DimInsurance")
    processor.validate_pk_uniqueness(dim_billing, "billing_id", "DimBilling")
    processor.validate_pk_uniqueness(dim_provider, "provider_id", "DimProvider")
    processor.validate_pk_uniqueness(dim_location, "location_id", "DimLocation")
    processor.validate_pk_uniqueness(
        dim_primary_diag, "primary_diagnosis_id", "DimPrimaryDiagnosis"
    )
    processor.validate_pk_uniqueness(
        dim_secondary_diag, "secondary_diagnosis_id", "DimSecondaryDiagnosis"
    )
    processor.validate_pk_uniqueness(dim_treatment, "treatment_id", "DimTreatment")
    processor.validate_pk_uniqueness(
        dim_prescription, "prescription_id", "DimPrescription"
    )
    processor.validate_pk_uniqueness(dim_lab_order, "lab_order_id", "DimLabOrder")
    processor.validate_pk_uniqueness(fact_visit, "visit_id", "FactVisit")

    print("\n FOREIGN KEY INTEGRITY")
    # Snowflake chain: DimPatient <- DimInsurance <- DimBilling
    processor.validate_fk_relationships(
        dim_insurance,
        dim_patient,
        "patient_id",
        "patient_id",
        "DimInsurance",
        "DimPatient",
    )
    processor.validate_fk_relationships(
        dim_billing,
        dim_insurance,
        "insurance_id",
        "insurance_id",
        "DimBilling",
        "DimInsurance",
    )
    # FactVisit -> all dimension tables
    processor.validate_fk_relationships(
        fact_visit,
        dim_patient,
        "patient_id",
        "patient_id",
        "FactVisit",
        "DimPatient",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_insurance,
        "insurance_id",
        "insurance_id",
        "FactVisit",
        "DimInsurance",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_billing,
        "billing_id",
        "billing_id",
        "FactVisit",
        "DimBilling",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_provider,
        "provider_id",
        "provider_id",
        "FactVisit",
        "DimProvider",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_location,
        "location_id",
        "location_id",
        "FactVisit",
        "DimLocation",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_primary_diag,
        "primary_diagnosis_id",
        "primary_diagnosis_id",
        "FactVisit",
        "DimPrimaryDiagnosis",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_treatment,
        "treatment_id",
        "treatment_id",
        "FactVisit",
        "DimTreatment",
    )
    # Nullable FKs — only non-null values checked inside validate_fk_relationships
    processor.validate_fk_relationships(
        fact_visit,
        dim_secondary_diag,
        "secondary_diagnosis_id",
        "secondary_diagnosis_id",
        "FactVisit",
        "DimSecondaryDiagnosis",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_prescription,
        "prescription_id",
        "prescription_id",
        "FactVisit",
        "DimPrescription",
    )
    processor.validate_fk_relationships(
        fact_visit,
        dim_lab_order,
        "lab_order_id",
        "lab_order_id",
        "FactVisit",
        "DimLabOrder",
    )

    print("\n NULL / BLANK CHECKS")
    processor.validate_nulls(
        dim_patient,
        ["patient_id", "patient_first_name", "patient_last_name", "patient_status"],
        "DimPatient",
    )
    processor.validate_nulls(
        fact_visit,
        ["visit_id", "patient_id", "visit_datetime", "visit_type"],
        "FactVisit",
    )

    print("=" * 80)


def print_row_counts(all_tables):
    """Print a row count summary for all 11 tables."""
    names = [
        "DimPatient",
        "DimInsurance",
        "DimBilling",
        "DimProvider",
        "DimLocation",
        "DimPrimaryDiagnosis",
        "DimSecondaryDiagnosis",
        "DimTreatment",
        "DimPrescription",
        "DimLabOrder",
        "FactVisit",
    ]
    print("\n" + "=" * 80)
    print("ROW COUNT SUMMARY")
    print("-" * 80)
    for name, df in zip(names, all_tables):
        print(f"  {name:<28} {df.count():>8} rows")
    print("=" * 80)


def main():
    print_header()

    spark = create_spark_session()
    io = spark
    print("\nSpark session initialized.")

    processor = DataProcesser(
        spark=spark,
        spark_io=io,
        input_path="legacy_healthcare_data.csv",
        output_dir="output",
    )

    # STEP 1: Load raw legacy data
    print("\n" + "=" * 80)
    print("STEP 1: LOADING RAW DATA")
    processor.load_data()

    # STEP 2: Build dimension tables
    # Build order respects FK chain
    print("\n" + "=" * 80)
    print("STEP 2: BUILDING DIMENSION TABLES")

    dim_patient = processor.build_dim_patient()
    dim_insurance = processor.build_dim_insurance()
    dim_billing = processor.build_dim_billing()

    dim_provider, provider_map = processor.build_dim_provider()
    dim_location, location_map = processor.build_dim_location()

    dim_primary_diag, primary_diag_map = processor.build_dim_primary_diagnosis()
    dim_secondary_diag, secondary_diag_map = processor.build_dim_secondary_diagnosis()
    dim_treatment, treatment_map = processor.build_dim_treatment()

    dim_prescription = processor.build_dim_prescription()
    dim_lab_order = processor.build_dim_lab_order()

    # STEP 3: Build fact table
    print("\n" + "=" * 80)
    print("STEP 3: BUILDING FACT TABLE")

    fact_visit = processor.build_fact_visit(
        provider_map,
        location_map,
        primary_diag_map,
        secondary_diag_map,
        treatment_map,
    )

    all_tables = (
        dim_patient,
        dim_insurance,
        dim_billing,
        dim_provider,
        dim_location,
        dim_primary_diag,
        dim_secondary_diag,
        dim_treatment,
        dim_prescription,
        dim_lab_order,
        fact_visit,
    )

    # STEP 4: Validaet data quality
    run_validation(processor, all_tables)

    # STEP 5: Print row count summary
    print_row_counts(all_tables)

    # STEP 6: Save all 11 tables to output folder
    print("\n" + "=" * 80)
    print("STEP 6: SAVING CSV FILES")
    print("-" * 80)

    processor.save_to_csv(dim_patient, "DimPatient.csv")
    processor.save_to_csv(dim_insurance, "DimInsurance.csv")
    processor.save_to_csv(dim_billing, "DimBilling.csv")
    processor.save_to_csv(dim_provider, "DimProvider.csv")
    processor.save_to_csv(dim_location, "DimLocation.csv")
    processor.save_to_csv(dim_primary_diag, "DimPrimaryDiagnosis.csv")
    processor.save_to_csv(dim_secondary_diag, "DimSecondaryDiagnosis.csv")
    processor.save_to_csv(dim_treatment, "DimTreatment.csv")
    processor.save_to_csv(dim_prescription, "DimPrescription.csv")
    processor.save_to_csv(dim_lab_order, "DimLabOrder.csv")
    processor.save_to_csv(fact_visit, "FactVisit.csv")

    print("\n" + "=" * 80)
    print("PIPELINE COMPLETE")
    print(f"All 11 CSV files saved to: {os.path.abspath(processor.output_dir)}")
    print("=" * 80)

    spark.stop()


if __name__ == "__main__":
    main()
