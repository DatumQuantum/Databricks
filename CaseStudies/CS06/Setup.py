# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Create Catalog, Schema, Volume
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS databricksbootcamp;
# MAGIC USE CATALOG databricksbootcamp

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS continentalpowermarkets;
# MAGIC CREATE VOLUME IF NOT EXISTS continentalpowermarkets.continentalpowermarketsvol;

# COMMAND ----------

# DBTITLE 1,Load DQ Rules
from pyspark.sql.types import *

rules_schema = StructType([
    StructField("rule_id", StringType(), True),
    StructField("rule_name", StringType(), True),
    StructField("condition", StringType(), True),
    StructField("active", BooleanType(), True)
])

rules_df = spark.read.csv("/Volumes/databricksbootcamp/continentalpowermarkets/continentalpowermarketsvol/metadata/dq_rules.csv", header=True, schema=rules_schema)

rules_df.write.mode("overwrite").saveAsTable("databricksbootcamp.continentalpowermarkets.dq_rules")