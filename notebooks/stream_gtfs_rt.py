# Databricks notebook source
# MAGIC %md
# MAGIC # GTFS-Realtime streaming on Databricks
# MAGIC
# MAGIC Runs the same jobs as `python -m streaming.run`, reading the Event Hubs
# MAGIC topics. Open it from a Git folder of this repository, attach a Databricks
# MAGIC Runtime 15.4 LTS cluster, and set the widgets. Tables go under the
# MAGIC catalog's `bronze`, `silver` and `gold` schemas; checkpoints go to a
# MAGIC volume in its `streaming` schema. Event Hubs' listen connection string
# MAGIC comes from the `ctlake` secret scope.
# MAGIC
# MAGIC In `continuous` mode the cell runs until it's cancelled. The jobs import
# MAGIC `prometheus-client` for their metrics, which the runtime doesn't include,
# MAGIC though nothing scrapes them here.

# COMMAND ----------

# MAGIC %pip install "prometheus-client>=0.26,<0.27"

# COMMAND ----------

dbutils.widgets.text("bootstrap_servers", "evhns-ctlake-hm34.servicebus.windows.net:9093")
dbutils.widgets.text("catalog", "dbw_ctlake_hm34")
dbutils.widgets.dropdown("mode", "continuous", ["continuous", "available-now"])

# COMMAND ----------

import os
import sys

# A Git folder notebook runs in its own folder; the package is in ../src.
sys.path.insert(0, os.path.abspath("../src"))

from streaming.run import parser, run

catalog = dbutils.widgets.get("catalog")
spark.sql(f"create schema if not exists {catalog}.streaming")
spark.sql(f"create volume if not exists {catalog}.streaming.checkpoints")

argv = [
    "--bootstrap-servers", dbutils.widgets.get("bootstrap_servers"),
    "--catalog", catalog,
    "--checkpoint-root", f"/Volumes/{catalog}/streaming/checkpoints",
]
if dbutils.widgets.get("mode") == "available-now":
    argv.append("--available-now")

run(spark, parser().parse_args(argv), dbutils.secrets.get("ctlake", "eventhubs-listen"))
