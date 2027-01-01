from pyspark import pipelines as dp
from pyspark.sql import functions as F

# the bucket: an empty table
dp.create_streaming_table(name="ops.flow_demo", comment="Practice: two flows, one table")

# hose 1: Aetna rows
@dp.append_flow(target="ops.flow_demo", name="from_aetna")
def from_aetna():
    return (spark.readStream.table("bronze.mrf_csv_tall_raw")
            .where("payer_name = 'Aetna'")
            .select("description", "payer_name", "standard_charge_negotiated_dollar")
            .withColumn("came_from", F.lit("flow 1")))

# hose 2: Cigna rows
@dp.append_flow(target="ops.flow_demo", name="from_cigna")
def from_cigna():
    return (spark.readStream.table("bronze.mrf_csv_tall_raw")
            .where("payer_name = 'Cigna'")
            .select("description", "payer_name", "standard_charge_negotiated_dollar")
            .withColumn("came_from", F.lit("flow 2")))