# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

catalog_name = "databricksbootcamp"
schema_name = "continentalpowermarkets"
volume_name = "continentalpowermarketsvol"

incoming_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/incoming/"
archive_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/archive/"

dataschema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("producer", StringType(), True),
    StructField("country", StringType(), True),
    StructField("energy_type", StringType(), True),
    StructField("kwh", DoubleType(), True),
    StructField("transaction_ts", TimestampType(), True)
])

files = dbutils.fs.ls(incoming_path)

print(files)