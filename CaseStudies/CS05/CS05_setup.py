# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: NordicStream Ad Quality Scoring
# MAGIC
# MAGIC Creates the catalog, schema and volume, then loads `bronze_ad_quality`.
# MAGIC
# MAGIC Before running, upload `bronze_ad_quality.csv` to:
# MAGIC
# MAGIC `/Volumes/databricksbootcamp/nordicstream/nordicstreamvol/`
# MAGIC
# MAGIC Run cell 2 first to create the volume, then upload, then run the rest.

# COMMAND ----------

CATALOG = "databricksbootcamp"
SCHEMA  = "nordicstream"
VOLUME  = "nordicstreamvol"

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
CSV_PATH    = f"{VOLUME_PATH}/bronze_ad_quality.csv"
TABLE       = f"{CATALOG}.{SCHEMA}.bronze_ad_quality"

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

print(VOLUME_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC Upload `bronze_ad_quality.csv` to the path printed above, then continue.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# The CSV carries no types of its own, so they are declared here rather than inferred.
schema = StructType([
    StructField("ad_asset_id",       StringType(),  False),
    StructField("review_score",      DoubleType(),  False),
    StructField("animation_seconds", IntegerType(), False),
])

df = (spark.read
      .option("header", True)
      .schema(schema)
      .csv(CSV_PATH))

df.write.mode("overwrite").saveAsTable(TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

check = spark.read.table(TABLE)

print("rows:", check.count())
check.printSchema()
display(check.limit(3))
