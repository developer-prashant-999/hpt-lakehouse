from pyspark import pipelines as dp
from pyspark.sql import functions as F

# 1. CLEAN: turn text like "$1,250.00" into a number
def number(c):
    return F.expr(f"try_cast(regexp_replace({c}, '[$,%]', '') AS DECIMAL(18,2))")

def cleaned():
    codes = F.array(*[F.struct(F.trim(F.col(f"code_{i}")).alias("code"),
                               F.upper(F.trim(F.col(f"code_{i}_type"))).alias("code_type"))
                      for i in range(1, 5)])
    return (spark.readStream.table("bronze.mrf_csv_tall_raw").select(
                F.regexp_extract("_source_file", r"hospital=([^/]+)", 1).alias("hospital_slug"),
                F.trim(F.col("description")).alias("description"),
                F.filter(codes, lambda x: x["code"].isNotNull()).alias("codes"),
                F.col("modifiers"),
                F.trim(F.col("drug_unit_of_measurement")).alias("drug_size"),
                F.trim(F.col("drug_type_of_measurement")).alias("drug_unit"),
                F.lower(F.trim(F.col("setting"))).alias("setting"),
                F.trim(F.col("payer_name")).alias("payer_name"),
                F.trim(F.col("plan_name")).alias("plan_name"),
                number("standard_charge_gross").alias("gross_charge"),
                number("standard_charge_discounted_cash").alias("discounted_cash"),
                number("standard_charge_negotiated_dollar").alias("negotiated_dollar"),
                number("standard_charge_negotiated_percentage").alias("negotiated_percentage"),
                F.col("standard_charge_negotiated_algorithm").alias("negotiated_algorithm"),
                F.lower(F.trim(F.col("standard_charge_methodology"))).alias("methodology"),
                number("standard_charge_min").alias("min_charge"),
                number("standard_charge_max").alias("max_charge"),
                F.col("_source_file"), F.col("_ingested_at"))
                .withColumn("item_key", F.sha2(F.concat_ws("||",
                "hospital_slug", "description", F.to_json("codes"), "setting",
                F.coalesce(F.col("modifiers"), F.lit("")),
                F.coalesce(F.col("drug_size"), F.lit("")),
                F.coalesce(F.col("drug_unit"), F.lit("")),
                F.coalesce(F.col("gross_charge").cast("string"), F.lit(""))), 256)))

# 2. RULES: what every good row must pass
RULES = {
    "has_hospital":    "hospital_slug <> ''",
    "has_description": "length(description) > 0",
    "valid_setting":   "setting IN ('inpatient', 'outpatient', 'both')",
    "has_a_price":     "coalesce(negotiated_dollar, negotiated_percentage) IS NOT NULL OR negotiated_algorithm IS NOT NULL",
    "not_negative":    "coalesce(negotiated_dollar, 0) >= 0",
}
PASSES = " AND ".join(f"coalesce({r}, false)" for r in RULES.values())

# 3. TABLES: good rows here, bad rows there
@dp.table(name="silver.standard_charge", comment="Clean, typed hospital prices")
@dp.expect_all_or_drop(RULES)
@dp.expect("min_not_above_max", "min_charge IS NULL OR max_charge IS NULL OR min_charge <= max_charge")
def standard_charge():
    return cleaned()

@dp.table(name="ops.quarantine_standard_charge", comment="Rows that failed a rule")
def quarantine_standard_charge():
    return cleaned().where(f"NOT ({PASSES})")