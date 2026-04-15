import glob
import os
import shutil
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


class DataProcesser:
    def __init__(
        self,
        spark: SparkSession,
        spark_io: SparkSession,
        input_path: str,
        output_dir: str,
    ):
        self.spark = spark
        self.spark_io = spark_io
        self.input_path = input_path
        self.output_dir = output_dir
        self.raw_rows = []

    # DATA LOADING
    def load_data(self) -> DataFrame:
        print(f"\nLoading input data from: {self.input_path}")

        df = (
            self.spark_io.read.option("header", "true")
            .option("inferSchema", "false")
            .csv(self.input_path)
        )

        self.print_df_info(df, "RAW LEGACY DATA")
        self.raw_rows = df.collect()
        print(f"Rows collected to driver: {len(self.raw_rows)}")
        return df

    # UTILITIES
    def print_df_info(self, df: DataFrame, title: str, truncate: bool = False) -> None:
        """Print DataFrame preview and dimensions (Project 2 style)."""
        print("\n" + "=" * 80)
        print(title)
        print("-" * 80)
        print(f"Rows:    {df.count()}")
        print(f"Columns: {len(df.columns)}")
        print(f"Schema:  {df.columns}")
        print("-" * 80)
        df.show(5, truncate=truncate)

    def _val(self, row, field):
        """Return stripped string value, or None if null/blank."""
        v = row[field]
        if v is None:
            return None
        v = str(v).strip()
        return v if v else None

    # DIMENSION BUILDERS
    def build_dim_patient(self) -> DataFrame:
        """
        DimPatient: one row per unique patient_id.
        patient_status = 'Active'   if last visit_datetime > 2021-12-31
                       = 'Inactive' otherwise
        """
        print("\n" + "=" * 80)
        print("BUILDING DimPatient")
        print("-" * 80)

        cutoff = datetime(2021, 12, 31, 23, 59, 59)

        # Pass 1: finding last visit datetime per patient
        last_visit: dict[str, datetime] = {}
        for row in self.raw_rows:
            pid = self._val(row, "patient_id")
            vdt_str = self._val(row, "visit_datetime")
            if not pid or not vdt_str:
                continue
            try:
                vdt = datetime.fromisoformat(vdt_str)
            except ValueError:
                continue
            if pid not in last_visit or vdt > last_visit[pid]:
                last_visit[pid] = vdt

        # Pass 2: building deduplicated records
        seen_ids: set = set()
        records = []
        warnings = 0

        for row in self.raw_rows:
            pid = self._val(row, "patient_id")
            if not pid or pid in seen_ids:
                continue

            fname = self._val(row, "patient_first_name")
            lname = self._val(row, "patient_last_name")
            if not fname or not lname:
                print(f"  [WARN] Blank name for patient_id={pid} — skipping row")
                warnings += 1
                continue

            seen_ids.add(pid)
            lv = last_visit.get(pid)
            status = "Active" if (lv and lv > cutoff) else "Inactive"

            records.append(
                (
                    pid,
                    fname,
                    lname,
                    self._val(row, "patient_date_of_birth") or "",
                    self._val(row, "patient_gender") or "",
                    self._val(row, "patient_address_line1") or "",
                    self._val(row, "patient_address_line2") or "",
                    self._val(row, "patient_city") or "",
                    self._val(row, "patient_state") or "",
                    self._val(row, "patient_zip") or "",
                    self._val(row, "patient_phone") or "",
                    self._val(row, "patient_email") or "",
                    status,
                )
            )

        if warnings:
            print(
                f"  [WARN] {warnings} patient(s) skipped due to blank required fields"
            )

        schema = StructType(
            [
                StructField("patient_id", StringType(), False),
                StructField("patient_first_name", StringType(), True),
                StructField("patient_last_name", StringType(), True),
                StructField("patient_date_of_birth", StringType(), True),
                StructField("patient_gender", StringType(), True),
                StructField("patient_address_line1", StringType(), True),
                StructField("patient_address_line2", StringType(), True),
                StructField("patient_city", StringType(), True),
                StructField("patient_state", StringType(), True),
                StructField("patient_zip", StringType(), True),
                StructField("patient_phone", StringType(), True),
                StructField("patient_email", StringType(), True),
                StructField("patient_status", StringType(), False),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimPatient PREVIEW")
        return df

    def build_dim_insurance(self) -> DataFrame:
        """
        DimInsurance: one row per unique insurance_id.
        patient_id is FK -> DimPatient.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimInsurance")
        print("-" * 80)

        seen_ids: set = set()
        records = []

        for row in self.raw_rows:
            iid = self._val(row, "insurance_id")
            if not iid or iid in seen_ids:
                continue
            seen_ids.add(iid)
            records.append(
                (
                    iid,
                    self._val(row, "patient_id") or "",
                    self._val(row, "insurance_payer_name") or "",
                    self._val(row, "insurance_policy_number") or "",
                    self._val(row, "insurance_group_number") or "",
                    self._val(row, "insurance_plan_type") or "",
                )
            )

        schema = StructType(
            [
                StructField("insurance_id", StringType(), False),
                StructField("patient_id", StringType(), True),
                StructField("insurance_payer_name", StringType(), True),
                StructField("insurance_policy_number", StringType(), True),
                StructField("insurance_group_number", StringType(), True),
                StructField("insurance_plan_type", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimInsurance PREVIEW")
        return df

    def build_dim_billing(self) -> DataFrame:
        """
        DimBilling: one row per unique billing_id.
        insurance_id is FK -> DimInsurance.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimBilling")
        print("-" * 80)

        seen_ids: set = set()
        records = []

        for row in self.raw_rows:
            bid = self._val(row, "billing_id")
            if not bid or bid in seen_ids:
                continue
            seen_ids.add(bid)

            total_raw = self._val(row, "billing_total_charge")
            paid_raw = self._val(row, "billing_amount_paid")
            try:
                total = float(total_raw) if total_raw else None
            except ValueError:
                total = None
            try:
                paid = float(paid_raw) if paid_raw else None
            except ValueError:
                paid = None

            records.append(
                (
                    bid,
                    self._val(row, "insurance_id") or "",
                    total,
                    paid,
                    self._val(row, "billing_date") or "",
                    self._val(row, "billing_payment_status") or "",
                )
            )

        schema = StructType(
            [
                StructField("billing_id", StringType(), False),
                StructField("insurance_id", StringType(), True),
                StructField("billing_total_charge", DoubleType(), True),
                StructField("billing_amount_paid", DoubleType(), True),
                StructField("billing_date", StringType(), True),
                StructField("billing_payment_status", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimBilling PREVIEW")
        return df

    def build_dim_provider(self):
        """
        DimProvider: surrogate bigint PK generated for each unique
        (doctor_name, doctor_title, doctor_department) combination.
        No FK connection in source data -> IDs generated sequentially.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimProvider")
        print("-" * 80)

        id_map: dict = {}
        counter = 1

        for row in self.raw_rows:
            key = (
                self._val(row, "doctor_name") or "",
                self._val(row, "doctor_title") or "",
                self._val(row, "doctor_department") or "",
            )
            if key[0] and key not in id_map:
                id_map[key] = counter
                counter += 1

        records = [
            (pid, name, title, dept)
            for (name, title, dept), pid in sorted(id_map.items(), key=lambda x: x[1])
        ]

        schema = StructType(
            [
                StructField("provider_id", LongType(), False),
                StructField("doctor_name", StringType(), True),
                StructField("doctor_title", StringType(), True),
                StructField("doctor_department", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimProvider PREVIEW")
        return df, id_map

    def build_dim_location(self):
        """
        DimLocation: surrogate bigint PK generated for each unique
        (clinic_name, room_number) combination.
        No FK connection in source data -> IDs generated sequentially.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimLocation")
        print("-" * 80)

        id_map: dict = {}
        counter = 1

        for row in self.raw_rows:
            key = (
                self._val(row, "clinic_name") or "",
                self._val(row, "room_number") or "",
            )
            if key[0] and key not in id_map:
                id_map[key] = counter
                counter += 1

        records = [
            (lid, clinic, room)
            for (clinic, room), lid in sorted(id_map.items(), key=lambda x: x[1])
        ]

        schema = StructType(
            [
                StructField("location_id", LongType(), False),
                StructField("clinic_name", StringType(), True),
                StructField("room_number", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimLocation PREVIEW")
        return df, id_map

    def build_dim_primary_diagnosis(self):
        """
        DimPrimaryDiagnosis: surrogate bigint PK per unique primary_diagnosis_code.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimPrimaryDiagnosis")
        print("-" * 80)

        code_to_desc: dict = {}
        id_map: dict = {}
        counter = 1

        for row in self.raw_rows:
            code = self._val(row, "primary_diagnosis_code")
            desc = self._val(row, "primary_diagnosis_desc")
            if not code:
                continue
            if code not in id_map:
                id_map[code] = counter
                counter += 1
            if code not in code_to_desc:
                code_to_desc[code] = desc or ""

        records = [
            (did, code, code_to_desc.get(code, ""))
            for code, did in sorted(id_map.items(), key=lambda x: x[1])
        ]

        schema = StructType(
            [
                StructField("primary_diagnosis_id", LongType(), False),
                StructField("primary_diagnosis_code", StringType(), True),
                StructField("primary_diagnosis_desc", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimPrimaryDiagnosis PREVIEW")
        return df, id_map

    def build_dim_secondary_diagnosis(self):
        """
        DimSecondaryDiagnosis: surrogate bigint PK per unique secondary_diagnosis_code.
        Rows with no secondary diagnosis are skipped.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimSecondaryDiagnosis")
        print("-" * 80)

        code_to_desc: dict = {}
        id_map: dict = {}
        counter = 1

        for row in self.raw_rows:
            code = self._val(row, "secondary_diagnosis_code")
            desc = self._val(row, "secondary_diagnosis_desc")
            if not code:
                continue
            if code not in id_map:
                id_map[code] = counter
                counter += 1
            if code not in code_to_desc:
                code_to_desc[code] = desc or ""

        records = [
            (did, code, code_to_desc.get(code, ""))
            for code, did in sorted(id_map.items(), key=lambda x: x[1])
        ]

        schema = StructType(
            [
                StructField("secondary_diagnosis_id", LongType(), False),
                StructField("secondary_diagnosis_code", StringType(), True),
                StructField("secondary_diagnosis_desc", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimSecondaryDiagnosis PREVIEW")
        return df, id_map

    def build_dim_treatment(self):
        """
        DimTreatment: surrogate bigint PK per unique treatment_code.
        Returns (DataFrame, id_map) where id_map = {code: treatment_id}.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimTreatment")
        print("-" * 80)

        code_to_desc: dict = {}
        id_map: dict = {}
        counter = 1

        for row in self.raw_rows:
            code = self._val(row, "treatment_code")
            desc = self._val(row, "treatment_desc")
            if not code:
                continue
            if code not in id_map:
                id_map[code] = counter
                counter += 1
            if code not in code_to_desc:
                code_to_desc[code] = desc or ""

        records = [
            (tid, code, code_to_desc.get(code, ""))
            for code, tid in sorted(id_map.items(), key=lambda x: x[1])
        ]

        schema = StructType(
            [
                StructField("treatment_id", LongType(), False),
                StructField("treatment_code", StringType(), True),
                StructField("treatment_desc", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimTreatment PREVIEW")
        return df, id_map

    def build_dim_prescription(self) -> DataFrame:
        """
        DimPrescription: one row per unique prescription_id.
        Visits with no prescription (null prescription_id) are skipped.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimPrescription")
        print("-" * 80)

        seen_ids: set = set()
        records = []

        for row in self.raw_rows:
            pid = self._val(row, "prescription_id")
            if not pid or pid in seen_ids:
                continue
            seen_ids.add(pid)

            duration_raw = self._val(row, "prescription_duration_days")
            try:
                duration = int(float(duration_raw)) if duration_raw else None
            except ValueError:
                duration = None

            records.append(
                (
                    pid,
                    self._val(row, "prescription_drug_name") or "",
                    self._val(row, "prescription_dosage") or "",
                    self._val(row, "prescription_frequency") or "",
                    duration,
                )
            )

        schema = StructType(
            [
                StructField("prescription_id", StringType(), False),
                StructField("prescription_drug_name", StringType(), True),
                StructField("prescription_dosage", StringType(), True),
                StructField("prescription_frequency", StringType(), True),
                StructField("prescription_duration_days", IntegerType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimPrescription PREVIEW")
        return df

    def build_dim_lab_order(self) -> DataFrame:
        """
        DimLabOrder: one row per unique lab_order_id.
        Visits with no lab order (null lab_order_id) are skipped.
        """
        print("\n" + "=" * 80)
        print("BUILDING DimLabOrder")
        print("-" * 80)

        seen_ids: set = set()
        records = []

        for row in self.raw_rows:
            lid = self._val(row, "lab_order_id")
            if not lid or lid in seen_ids:
                continue
            seen_ids.add(lid)
            records.append(
                (
                    lid,
                    self._val(row, "lab_test_code") or "",
                    self._val(row, "lab_name") or "",
                    self._val(row, "lab_result_value") or "",
                    self._val(row, "lab_result_units") or "",
                    self._val(row, "lab_result_date") or "",
                )
            )

        schema = StructType(
            [
                StructField("lab_order_id", StringType(), False),
                StructField("lab_test_code", StringType(), True),
                StructField("lab_name", StringType(), True),
                StructField("lab_result_value", StringType(), True),
                StructField("lab_result_units", StringType(), True),
                StructField("lab_result_date", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "DimLabOrder PREVIEW")
        return df

    def build_fact_visit(
        self,
        provider_map: dict,
        location_map: dict,
        primary_diag_map: dict,
        secondary_diag_map: dict,
        treatment_map: dict,
    ) -> DataFrame:
        """
        FactVisit: one row per visit_id with FK references to all dimension tables.
        Surrogate FKs (provider_id, location_id, *_diagnosis_id, treatment_id)
        are resolved via the maps returned by each dimension builder.
        prescription_id, lab_order_id, secondary_diagnosis_id may be null.
        """
        print("\n" + "=" * 80)
        print("BUILDING FactVisit")
        print("-" * 80)

        records = []
        orphan_count = 0

        for row in self.raw_rows:
            vid = self._val(row, "visit_id")
            if not vid:
                continue

            provider_key = (
                self._val(row, "doctor_name") or "",
                self._val(row, "doctor_title") or "",
                self._val(row, "doctor_department") or "",
            )
            location_key = (
                self._val(row, "clinic_name") or "",
                self._val(row, "room_number") or "",
            )
            primary_code = self._val(row, "primary_diagnosis_code")
            secondary_code = self._val(row, "secondary_diagnosis_code")
            treatment_code = self._val(row, "treatment_code")

            provider_id = provider_map.get(provider_key)
            location_id = location_map.get(location_key)
            primary_diag_id = (
                primary_diag_map.get(primary_code) if primary_code else None
            )
            secondary_diag_id = (
                secondary_diag_map.get(secondary_code) if secondary_code else None
            )
            treatment_id = treatment_map.get(treatment_code) if treatment_code else None

            if provider_id is None:
                print(f"  [WARN] Orphaned provider key for visit_id={vid}")
                orphan_count += 1
            if location_id is None:
                print(f"  [WARN] Orphaned location key for visit_id={vid}")
                orphan_count += 1

            records.append(
                (
                    vid,
                    self._val(row, "patient_id"),
                    self._val(row, "insurance_id"),
                    self._val(row, "billing_id"),
                    provider_id,
                    location_id,
                    primary_diag_id,
                    secondary_diag_id,
                    treatment_id,
                    self._val(row, "prescription_id"),
                    self._val(row, "lab_order_id"),
                    self._val(row, "visit_datetime"),
                    self._val(row, "visit_type"),
                )
            )

        if orphan_count:
            print(f"  [WARN] Total orphaned FK warnings in FactVisit: {orphan_count}")

        schema = StructType(
            [
                StructField("visit_id", StringType(), False),
                StructField("patient_id", StringType(), True),
                StructField("insurance_id", StringType(), True),
                StructField("billing_id", StringType(), True),
                StructField("provider_id", LongType(), True),
                StructField("location_id", LongType(), True),
                StructField("primary_diagnosis_id", LongType(), True),
                StructField("secondary_diagnosis_id", LongType(), True),
                StructField("treatment_id", LongType(), True),
                StructField("prescription_id", StringType(), True),
                StructField("lab_order_id", StringType(), True),
                StructField("visit_datetime", StringType(), True),
                StructField("visit_type", StringType(), True),
            ]
        )

        df = self.spark.createDataFrame(records, schema=schema)
        self.print_df_info(df, "FactVisit PREVIEW")
        return df

    # DATA QUALITY CHECKS

    def validate_pk_uniqueness(
        self, df: DataFrame, pk_col: str, table_name: str
    ) -> bool:
        """Check that every value in pk_col is unique."""
        total = df.count()
        distinct = df.select(pk_col).distinct().count()
        if total == distinct:
            print(f"  [OK]   {table_name}.{pk_col}: {total} unique PKs")
            return True
        dupes = total - distinct
        print(
            f"  [FAIL] {table_name}.{pk_col}: {total} rows but {distinct} unique "
            f"PKs — {dupes} duplicate(s)"
        )
        return False

    def validate_fk_relationships(
        self,
        child_df: DataFrame,
        parent_df: DataFrame,
        fk_col: str,
        pk_col: str,
        child_name: str,
        parent_name: str,
    ) -> bool:
        """Check that every non-null FK value in child exists in parent PK."""
        child_keys = {
            row[fk_col]
            for row in child_df.select(fk_col).collect()
            if row[fk_col] is not None
        }
        parent_keys = {row[pk_col] for row in parent_df.select(pk_col).collect()}
        orphans = child_keys - parent_keys
        if not orphans:
            print(
                f"  [OK]   {child_name}.{fk_col} → {parent_name}.{pk_col}: "
                f"no orphaned keys"
            )
            return True
        print(
            f"  [FAIL] {child_name}.{fk_col} → {parent_name}.{pk_col}: "
            f"{len(orphans)} orphaned FK value(s)"
        )
        return False

    def validate_nulls(
        self, df: DataFrame, required_cols: list, table_name: str
    ) -> bool:
        """Check that required columns have no null or blank values."""
        all_ok = True
        for col_name in required_cols:
            null_count = df.filter(df[col_name].isNull() | (df[col_name] == "")).count()
            if null_count:
                print(
                    f"  [WARN] {table_name}.{col_name}: "
                    f"{null_count} null/blank value(s)"
                )
                all_ok = False
            else:
                print(f"  [OK]   {table_name}.{col_name}: no nulls or blanks")
        return all_ok

    # CSV SAVE HELPER (following Project 2 pattern)

    def save_to_csv(self, df: DataFrame, filename: str) -> None:
        """Save a Spark DataFrame to a single CSV file with headers."""
        os.makedirs(self.output_dir, exist_ok=True)
        full_path = os.path.join(self.output_dir, filename)
        temp_dir = os.path.join(self.output_dir, "_temp")

        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(temp_dir)

        csv_files = glob.glob(f"{temp_dir}/part-*.csv")
        if not csv_files:
            print(f"  [ERROR] No part file generated for {filename}")
            return

        shutil.move(csv_files[0], full_path)
        shutil.rmtree(temp_dir)
        print(f"  Saved → {full_path}")
