# Databricks notebook source
# MAGIC %md
# MAGIC # inventory_iteration_extras
# MAGIC
# MAGIC Companion to `APIToDelta.ipynb`. Handles inventory of objects whose SDK
# MAGIC list calls require parent context (catalog/schema/endpoint) and therefore
# MAGIC don't fit the static-arg YAML harness:
# MAGIC
# MAGIC | Output table             | Source call                                    | Fan-out                          |
# MAGIC |--------------------------|------------------------------------------------|----------------------------------|
# MAGIC | schemas                  | w.schemas.list(catalog_name=...)               | per catalog                      |
# MAGIC | tables                   | w.tables.list(catalog_name=..., schema_name=…) | per (catalog, schema)            |
# MAGIC | metric_views             | (subset of tables where table_type=METRIC_VIEW)| derived from tables              |
# MAGIC | online_tables            | (subset of tables where table_type=ONLINE_TABLE) | derived from tables            |
# MAGIC | volumes                  | w.volumes.list(catalog_name=…, schema_name=…)  | per (catalog, schema)            |
# MAGIC | vector_search_indexes    | w.vector_search_indexes.list_indexes(endpoint_name=…) | per VS endpoint            |
# MAGIC | functions                | w.functions.list(catalog_name=..., schema_name=...)| per (catalog, schema)            |
# MAGIC | quality_monitors         | w.quality_monitors.get(table_name=...)         | per table (404-tolerant)         |
# MAGIC
# MAGIC Same write convention as APIToDelta.ipynb (overwrite, all STRING columns,
# MAGIC `api_updated_at`, `api_workspace_id`, `api_execution_user_*` audit cols).

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("catalog_schema", "shared.bigc",
                    "Target catalog.schema for inventory tables")
dbutils.widgets.text("catalog_filter", "",
                    "Optional comma-separated allow-list of catalogs (empty = all)")

target_schema = dbutils.widgets.get("catalog_schema")
catalog_allowlist = {
    c.strip() for c in dbutils.widgets.get("catalog_filter").split(",") if c.strip()
}

# COMMAND ----------

import traceback
from databricks.sdk import WorkspaceClient
from pyspark.sql.functions import current_timestamp, lit

w = WorkspaceClient()
workspace_id = str(w.get_workspace_id())
me = w.current_user.me().as_dict()
exec_user_name = me.get("displayName")
exec_user_id   = me.get("id")

print(f"Workspace ID:    {workspace_id}")
print(f"Target schema:   {target_schema}")
print(f"Catalog filter:  {catalog_allowlist or '(none)'}")

# COMMAND ----------

def safe_iter(iterable_factory, ctx_label):
    """Yield .as_dict() rows; swallow per-item errors but log the context."""
    try:
        for item in iterable_factory():
            try:
                yield item.as_dict()
            except Exception as e:
                print(f"[{ctx_label}] row error: {e}")
    except Exception as e:
        print(f"[{ctx_label}] list error: {e}")
        traceback.print_exc()


def write_rows(rows, table):
    if not rows:
        print(f"  no rows for {table}")
        return
    schema = ",".join([k + " string" for k in rows[0].keys()])
    df = (
        spark.createDataFrame(rows, schema)
        .withColumn("api_updated_at", current_timestamp())
        .withColumn("api_workspace_id", lit(workspace_id))
        .withColumn("api_execution_user_name", lit(exec_user_name))
        .withColumn("api_execution_user_id", lit(exec_user_id))
    )
    fqn = f"{target_schema}.{table}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fqn)
    print(f"  wrote {len(rows)} rows -> {fqn}")

# COMMAND ----------

# MAGIC %md ## Discover catalogs to fan out over

# COMMAND ----------

catalogs = [c for c in w.catalogs.list()]
if catalog_allowlist:
    catalogs = [c for c in catalogs if c.name in catalog_allowlist]
print(f"Catalogs in scope: {len(catalogs)}")
for c in catalogs:
    print(f"  - {c.name}")

# COMMAND ----------

# MAGIC %md ## schemas (per catalog)

# COMMAND ----------

schema_rows = []
for cat in catalogs:
    for row in safe_iter(lambda c=cat: w.schemas.list(catalog_name=c.name),
                         f"schemas.{cat.name}"):
        schema_rows.append(row)
write_rows(schema_rows, "schemas")

# COMMAND ----------

# MAGIC %md ## tables (per catalog.schema) + metric_views + online_tables

# COMMAND ----------

table_rows = []
for cat in catalogs:
    try:
        schemas = list(w.schemas.list(catalog_name=cat.name))
    except Exception as e:
        print(f"[tables.{cat.name}] schemas list error: {e}")
        continue
    for sch in schemas:
        # Skip system schemas that always exist and add noise
        if sch.name in ("information_schema",):
            continue
        for row in safe_iter(
            lambda c=cat, s=sch: w.tables.list(
                catalog_name=c.name, schema_name=s.name
            ),
            f"tables.{cat.name}.{sch.name}",
        ):
            table_rows.append(row)
write_rows(table_rows, "tables")

# Derive metric_views and online_tables from the tables list (avoids re-listing).
metric_view_rows  = [r for r in table_rows if (r.get("table_type") or "").upper() == "METRIC_VIEW"]
online_table_rows = [r for r in table_rows if (r.get("table_type") or "").upper() == "ONLINE_TABLE"]
write_rows(metric_view_rows,  "metric_views")
write_rows(online_table_rows, "online_tables")

# COMMAND ----------

# MAGIC %md ## volumes (per catalog.schema)

# COMMAND ----------

volume_rows = []
for cat in catalogs:
    try:
        schemas = list(w.schemas.list(catalog_name=cat.name))
    except Exception as e:
        print(f"[volumes.{cat.name}] schemas list error: {e}")
        continue
    for sch in schemas:
        if sch.name in ("information_schema",):
            continue
        for row in safe_iter(
            lambda c=cat, s=sch: w.volumes.list(
                catalog_name=c.name, schema_name=s.name
            ),
            f"volumes.{cat.name}.{sch.name}",
        ):
            volume_rows.append(row)
write_rows(volume_rows, "volumes")

# COMMAND ----------

# MAGIC %md ## vector_search_indexes (per VS endpoint)

# COMMAND ----------

vsi_rows = []
try:
    endpoints = list(w.vector_search_endpoints.list_endpoints())
except Exception as e:
    print(f"vector_search_endpoints list error: {e}")
    endpoints = []

for ep in endpoints:
    for row in safe_iter(
        lambda e=ep: w.vector_search_indexes.list_indexes(endpoint_name=e.name),
        f"vs_indexes.{ep.name}",
    ):
        vsi_rows.append(row)
write_rows(vsi_rows, "vector_search_indexes")

# COMMAND ----------

# MAGIC %md ## functions (per catalog.schema) — UC-registered UDFs

# COMMAND ----------

function_rows = []
for cat in catalogs:
    try:
        schemas = list(w.schemas.list(catalog_name=cat.name))
    except Exception as e:
        print(f"[functions.{cat.name}] schemas list error: {e}")
        continue
    for sch in schemas:
        if sch.name in ("information_schema",):
            continue
        for row in safe_iter(
            lambda c=cat, s=sch: w.functions.list(
                catalog_name=c.name, schema_name=s.name
            ),
            f"functions.{cat.name}.{sch.name}",
        ):
            function_rows.append(row)
write_rows(function_rows, "functions")

# COMMAND ----------

# MAGIC %md ## quality_monitors (per table — Lakehouse Monitoring)
# MAGIC
# MAGIC `w.quality_monitors.get(table_name=...)` is one call per table and 404s
# MAGIC when no monitor exists. We only probe MANAGED + EXTERNAL tables (skipping
# MAGIC views / MVs / streaming tables to keep the call count down). Even so,
# MAGIC this is the most expensive section in the notebook — on metastores with
# MAGIC many tables, expect significant runtime. Use `catalog_filter` to scope.

# COMMAND ----------

from databricks.sdk.errors import NotFound

monitor_rows = []
monitorable = [
    r for r in table_rows
    if (r.get("table_type") or "").upper() in ("MANAGED", "EXTERNAL")
]
print(f"Probing {len(monitorable)} tables for quality monitors...")

for r in monitorable:
    fqn = r.get("full_name") or f"{r.get('catalog_name','')}.{r.get('schema_name','')}.{r.get('name','')}"
    try:
        mi = w.quality_monitors.get(table_name=fqn)
        d = mi.as_dict()
        d["table_full_name"] = fqn
        monitor_rows.append(d)
    except NotFound:
        pass
    except Exception as e:
        print(f"  [quality_monitors.{fqn}] {type(e).__name__}: {e}")
write_rows(monitor_rows, "quality_monitors")

# COMMAND ----------

# MAGIC %md ## Done.
# MAGIC
# MAGIC New tables written to `{catalog_schema}.{schemas, tables, metric_views, online_tables, volumes, vector_search_indexes, functions, quality_monitors}`.

# COMMAND ----------

print("inventory_iteration_extras complete.")
