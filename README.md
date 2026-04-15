# Project-3

## Name
Healthcare Data Normalization with Snowflake Schema Pipeline

## Description
This project processes legacy flat-file healthcare appointment data (Dataset 34) and normalizes it into an 11-table snowflake schema using PySpark. The source data is a single denormalized CSV file containing 47 columns covering patient demographics, insurance, billing, provider, clinic location, diagnoses, treatments, prescriptions, and lab orders — all collapsed into one row per visit. The pipeline extracts each entity into its own dimension table and builds a central fact table (`FactVisit`) that connects them all via foreign keys, producing 11 CSV files ready for analytical querying or Tableau visualization.

The workflow includes:
- Loading the legacy flat CSV into PySpark
- Extracting 10 normalized dimension tables
- Building the central `FactVisit` fact table with FK references
- Running automated data quality checks (PK uniqueness, FK integrity, null checks)
- Saving all 11 tables as CSVs to the `output/` directory


## Dataset Description
The project uses one input dataset:

## CSV Input (Legacy Flat File)
- `legacy_healthcare_data.csv` — placed in project root before running
- 47 columns, one row per doctor visit
- Contains:
    - visit_id
    - visit_datetime
    - visit_type
    - patient demographics (id, name, dob, gender, address, phone, email)
    - insurance details (id, payer, policy, group, plan type)
    - billing details (id, total charge, amount paid, date, status)
    - provider details (name, title, department)
    - location details (clinic name, room number)
    - primary and secondary diagnosis (code, description)
    - treatment (code, description)
    - prescription (id, drug, dosage, frequency, duration)
    - lab order (id, test code, lab name, result value, units, date)


## Generated Output Tables

The pipeline produces 11 CSV files in the `output/` directory:
- DimPatient.csv
- DimInsurance.csv
- DimBilling.csv
- DimProvider.csv
- DimLocation.csv
- DimPrimaryDiagnosis.csv
- DimSecondaryDiagnosis.csv
- DimTreatment.csv
- DimPrescription.csv
- DimLabOrder.csv
- FactVisit.csv


## Required Packages

Install dependencies:
```
pip install pyspark
pip install black
```

System Requirements:
- Python 3.10+
- Java (must be installed and on your PATH for PySpark to run)
- Apache Spark (via PySpark)


## Running the project

## Step 1 — Place Input File
Place `legacy_healthcare_data.csv` in the project root directory:
```
project_root/
├── legacy_healthcare_data.csv
├── src/
└── output/
```

## Step 2 — Run the Pipeline
From the project root directory, run:
```
python src/main.py
```

The pipeline performs the following:
1. Loads legacy CSV into PySpark
2. Builds DimPatient (derives Active/Inactive status from last visit date)
3. Builds DimInsurance (FK → DimPatient)
4. Builds DimBilling (FK → DimInsurance)
5. Builds DimProvider, DimLocation 
6. Builds DimPrimaryDiagnosis, DimSecondaryDiagnosis, DimTreatment 
7. Builds DimPrescription, DimLabOrder
8. Builds FactVisit with FK references to all 10 dimension tables
9. Runs data quality validation
10. Saves all 11 CSV files to `output/`


## Expected Outputs

1. DimPatient.csv — patient_id, patient_first_name, patient_last_name, patient_date_of_birth, patient_gender, patient_address_line1, patient_address_line2, patient_city, patient_state, patient_zip, patient_phone, patient_email, patient_status
2. DimInsurance.csv — insurance_id, patient_id, insurance_payer_name, insurance_policy_number, insurance_group_number, insurance_plan_type
3. DimBilling.csv — billing_id, insurance_id, billing_total_charge, billing_amount_paid, billing_date, billing_payment_status
4. DimProvider.csv — provider_id, doctor_name, doctor_title, doctor_department
5. DimLocation.csv — location_id, clinic_name, room_number
6. DimPrimaryDiagnosis.csv — primary_diagnosis_id, primary_diagnosis_code, primary_diagnosis_desc
7. DimSecondaryDiagnosis.csv — secondary_diagnosis_id, secondary_diagnosis_code, secondary_diagnosis_desc
8. DimTreatment.csv — treatment_id, treatment_code, treatment_desc
9. DimPrescription.csv — prescription_id, prescription_drug_name, prescription_dosage, prescription_frequency, prescription_duration_days
10. DimLabOrder.csv — lab_order_id, lab_test_code, lab_name, lab_result_value, lab_result_units, lab_result_date
11. FactVisit.csv — visit_id, patient_id, insurance_id, billing_id, provider_id, location_id, primary_diagnosis_id, secondary_diagnosis_id, treatment_id, prescription_id, lab_order_id, visit_datetime, visit_type

All output files are saved to the `output/` folder. See Table Definitions for more detail.


### Table Definitions

| Table | PK | PK Type | Notes |
|---|---|---|---|
| `DimPatient` | `patient_id` | string | `patient_status` derived from last visit date |
| `DimInsurance` | `insurance_id` | string | FK `patient_id` → DimPatient |
| `DimBilling` | `billing_id` | string | FK `insurance_id` → DimInsurance |
| `DimProvider` | `provider_id` | bigint | Surrogate key — generated, no source ID in CSV |
| `DimLocation` | `location_id` | bigint | Surrogate key — generated, no source ID in CSV |
| `DimPrimaryDiagnosis` | `primary_diagnosis_id` | bigint | Surrogate key per unique diagnosis code |
| `DimSecondaryDiagnosis` | `secondary_diagnosis_id` | bigint | Surrogate key; nullable FK in FactVisit |
| `DimTreatment` | `treatment_id` | bigint | Surrogate key per unique treatment code |
| `DimPrescription` | `prescription_id` | string | Nullable FK in FactVisit |
| `DimLabOrder` | `lab_order_id` | string | Nullable FK in FactVisit |
| `FactVisit` | `visit_id` | string | FK references to all 10 dimension tables |

## Snowflake Design

The snowflake schema has one central fact table connected to 10 dimension tables. A subset of dimension tables are further normalized into a sub-chain rather than connecting flat to the fact table:

```
DimPatient <- DimInsurance <- DimBilling <- FactVisit
                                  ^
                                  |
                      (also direct: FactVisit -> DimPatient)
                      (also direct: FactVisit -> DimInsurance)
```

All other dimension tables connect directly to `FactVisit`.

## Q1: What was done for database normalization

The source data is a fully denormalized flat file — every attribute for every entity (patient, insurance plan, billing record, doctor, clinic, diagnosis, treatment, prescription, lab order) is repeated on every row for every visit that entity appears in. This violates all normal forms.

The normalization process applied was:

**1NF:** Each column in every output table holds a single atomic value. No multi-valued fields exist in the output. Each table has a clearly defined primary key that uniquely identifies each row.

**2NF:** All non-key attributes in each table depend on the whole primary key, not a partial subset of it. Because all dimension tables have single-column PKs, partial dependency is not possible by construction.

**3NF:** Transitive dependencies were eliminated by separating entities into their own tables. For example, insurance attributes (`payer_name`, `plan_type`, etc.) were pulled out of the patient rows into `DimInsurance`. Billing attributes were pulled out into `DimBilling`, which references `DimInsurance` rather than repeating insurance data. Doctor and clinic data were separated into `DimProvider` and `DimLocation`. This prevents, for example, a change to an insurance payer name requiring updates across thousands of visit rows — it is now a single row in `DimInsurance`.

The result is a **snowflake schema**: a star schema where selected dimension tables are themselves normalized, creating the sub-chain `DimPatient ← DimInsurance ← DimBilling`. This reduces redundancy further compared to a flat star schema while keeping the fact table queryable via standard joins.


## Q2: Is the normalization result correct?

Yes, with high confidence. The schema was provided as part of the project specification (the `healthcare_diagram.png`), so the target table names, column names, column order, and data types were treated as ground truth rather than designed from scratch. The normalization logic was then implemented to match that schema exactly.

The correctness of the data placed into each table was verified programmatically (see Q3).


## Q3: How was correctness verified?

Four categories of automated checks run after every table is built, implemented as methods on the `DataProcesser` class:

**Primary key uniqueness** (`validate_pk_uniqueness`): Confirms that the count of rows equals the count of distinct PK values in every table. A duplicate PK would indicate that the deduplication logic during extraction failed.

**Foreign key integrity** (`validate_fk_relationships`): For every FK relationship in the schema, checks that every non-null FK value in the child table exists as a PK in the parent table. Orphaned keys are counted and reported. This validates both the snowflake sub-chain (`DimInsurance.patient_id → DimPatient`, `DimBilling.insurance_id → DimInsurance`) and all 11 FK columns in `FactVisit`.

**Null and blank checks** (`validate_nulls`): Confirms that required fields (e.g. `patient_id`, `patient_first_name`, `patient_last_name`, `patient_status`, `visit_id`, `visit_datetime`, `visit_type`) contain no null or empty string values.

**Row count summary**: Printed to console for every table so totals can be cross-checked manually — for example, `FactVisit` should have one row per row in the source CSV (minus any rows with a blank `visit_id`), and `DimPatient` should have one row per unique `patient_id`.

These checks guarantee structural correctness of the normalized schema: no duplicates, no broken references, no missing required values.

## Summary Dashboard

This project includes an interactive Tableau dashboard that provides a high-level overview of healthcare visit and billing data. The dashboard combines key performance indicators (KPIs) with multiple visualizations to help identify trends, patterns, and operational insights.

### Key Components:
- **KPIs**: Total Visits, Average Charge, Paid Percentage, and Top Clinic
- **Top Clinic Chart**: Compares visit volume across clinics
- **Billing Revenue Heatmap**: Highlights average billing charges by clinic and visit type
- **Insurance Analysis**: Shows payment status distribution across insurance plan types
- **Provider Performance**: Visualizes provider workload and revenue efficiency using a scatter/bubble chart

The dashboard is interactive, if the Tableau workbook is opened, allowing users to filter and explore data dynamically by selecting specific clinics or categories.

## Author
Soumya Dayal \
DSCI 644 \
Prof. Richard Hanulewicz \
GCCIS, RIT

## Project status
Pipeline produces all 11 normalized CSV tables with passing data quality checks for PK uniqueness, FK integrity, and required field validation.
