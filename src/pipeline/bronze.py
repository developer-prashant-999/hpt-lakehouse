import re
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("hpt.catalog", "hpt_dev")
LANDING = f"/Volumes/{CATALOG}/landing"

def clean(c):   # "standard_charge|gross" -> "standard_charge_gross"
    return re.sub(r"[^0-9a-zA-Z]+", "_", c).strip("_").lower()

@dp.table(name="bronze.mrf_csv_tall_raw", comment="Tall MRF rows as loaded")
def mrf_csv_tall_raw():
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", "true")
          .option("skipRows", 2)
          .option("multiLine", "true")
          .option("escape", '"')
          .option("cloudFiles.inferColumnTypes", "false")
          .option("rescuedDataColumn", "_rescued_data")
          .load(f"{LANDING}/mrf_files/layout=csv_tall/"))
    cols = [F.col(f"`{c}`").alias(c if c.startswith("_") else clean(c)) for c in df.columns]
    return df.select(*cols,
                     F.col("_metadata.file_path").alias("_source_file"),
                     F.current_timestamp().alias("_ingested_at"))