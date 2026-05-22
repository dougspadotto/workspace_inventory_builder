# Databricks notebook source
# MAGIC %md
# MAGIC # inventory_genie_spaces
# MAGIC
# MAGIC Genie can't ride the YAML harness because `w.genie.list_spaces()` (in
# MAGIC databricks-sdk >= 0.55) returns a `GenieListSpacesResponse` wrapper
# MAGIC object, not an iterator. The harness expects to call `next()` on the
# MAGIC return value.
# MAGIC
# MAGIC This notebook unwraps the response and writes one row per space with
# MAGIC the same audit columns as the YAML-driven tables.

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("catalog_schema", "shared.workspace_inventory",
                    "Target catalog.schema for the genie_spaces table")
target_schema = dbutils.widgets.get("catalog_schema")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from pyspark.sql.functions import current_timestamp, lit

w = WorkspaceClient()
workspace_id = str(w.get_workspace_id())
me = w.current_user.me().as_dict()
exec_user_name = me.get("displayName")
exec_user_id   = me.get("id")

# COMMAND ----------

rows = []
try:
    resp = w.genie.list_spaces()
    # The response is a paginated wrapper. .spaces holds the page; .next_page_token
    # exists on newer SDKs. Older SDKs return a wrapper without pagination support.
    spaces = getattr(resp, "spaces", None) or []
    while True:
        for s in spaces:
            try:
                rows.append(s.as_dict())
            except Exception as e:
                print(f"row error: {e}")
        token = getattr(resp, "next_page_token", None)
        if not token:
            break
        resp = w.genie.list_spaces(page_token=token)
        spaces = getattr(resp, "spaces", None) or []
except AttributeError as e:
    print(f"SDK does not expose w.genie.list_spaces ({e}); skipping.")
except Exception as e:
    print(f"Genie list_spaces error: {e}")

print(f"Genie spaces collected: {len(rows)}")

# COMMAND ----------

if rows:
    schema = ",".join([k + " string" for k in rows[0].keys()])
    df = (
        spark.createDataFrame(rows, schema)
        .withColumn("api_updated_at", current_timestamp())
        .withColumn("api_workspace_id", lit(workspace_id))
        .withColumn("api_execution_user_name", lit(exec_user_name))
        .withColumn("api_execution_user_id", lit(exec_user_id))
    )
    fqn = f"{target_schema}.genie_spaces"
    (
        df.write
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(fqn)
    )
    print(f"wrote {len(rows)} rows -> {fqn}")
else:
    # Still register an empty table so downstream queries don't fail
    fqn = f"{target_schema}.genie_spaces"
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {fqn} (
        space_id STRING,
        title STRING,
        api_updated_at TIMESTAMP,
        api_workspace_id STRING,
        api_execution_user_name STRING,
        api_execution_user_id STRING
      ) USING DELTA
    """)
    print(f"no spaces found; empty table ensured at {fqn}")
