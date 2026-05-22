# Databricks notebook source
# MAGIC %md
# MAGIC # inventory_export
# MAGIC
# MAGIC Final step of the inventory workflow. Reads every inventory table under
# MAGIC `${catalog_schema}` (created by the upstream YAML tasks and the iteration
# MAGIC notebooks) and consolidates them into a single JSON document.
# MAGIC
# MAGIC ## Output channels
# MAGIC
# MAGIC 1. **Notebook output (default, always on)** — the full JSON payload is
# MAGIC    printed to the cell output for interactive inspection, and a smaller
# MAGIC    summary (row counts per table + workspace metadata) is sent through
# MAGIC    `dbutils.notebook.exit()` so it appears in the Workflow run's task
# MAGIC    output panel and is available to any downstream task via
# MAGIC    `dbutils.jobs.taskValues`.
# MAGIC 2. **UC volume (optional)** — commented cell below. Uncomment after
# MAGIC    completing the one-time setup described in the cell.
# MAGIC 3. **Azure Storage container (optional)** — commented cell below.
# MAGIC    Includes two auth recipes: UC storage credential (recommended) and
# MAGIC    SAS token via secret scope (ad-hoc).
# MAGIC
# MAGIC ## Size note
# MAGIC
# MAGIC `dbutils.notebook.exit()` payloads are capped (≈5 MB depending on
# MAGIC workspace). The summary is small by design; the full JSON only goes to
# MAGIC stdout + (if enabled) volume/Azure. If your full payload is huge, prefer
# MAGIC the volume / Azure sink.

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("catalog_schema", "shared.workspace_inventory",
                    "Catalog and schema where inventory tables were written")
dbutils.widgets.text("max_rows_per_table", "50000",
                    "Safety cap on rows pulled per table (prevents OOM on giant inventories)")

target_schema = dbutils.widgets.get("catalog_schema")
max_rows = int(dbutils.widgets.get("max_rows_per_table"))

# COMMAND ----------

import json
from datetime import datetime, timezone
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
workspace_id = str(w.get_workspace_id())
exported_at = datetime.now(timezone.utc).isoformat()

print(f"Workspace:       {workspace_id}")
print(f"Source schema:   {target_schema}")
print(f"Exported at:     {exported_at}")
print(f"Row cap / table: {max_rows}")

# COMMAND ----------

# MAGIC %md ## Discover inventory tables present in the target schema

# COMMAND ----------

# Use information_schema so we see exactly what was written (and skip tables
# that didn't get created because their SDK list returned 0 rows).
catalog_name, schema_name = target_schema.split(".", 1)
# Backtick-quote the schema in case it has a hyphen (e.g. "fdehub1-synapse").
fq_schema = f"`{catalog_name}`.`{schema_name.strip('`')}`"

tables_df = spark.sql(f"""
  SELECT table_name
  FROM `{catalog_name}`.information_schema.tables
  WHERE table_schema = '{schema_name.strip("`")}'
    AND table_catalog = '{catalog_name}'
  ORDER BY table_name
""")
inventory_tables = [r.table_name for r in tables_df.collect()]
print(f"Found {len(inventory_tables)} inventory tables:")
for t in inventory_tables:
    print(f"  - {t}")

# COMMAND ----------

# MAGIC %md ## Build the consolidated payload

# COMMAND ----------

def _json_default(v):
    # Make Spark Row values JSON-friendly (dates, decimals, bytes, etc.)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", errors="replace")
    return str(v)


payload = {
    "export_metadata": {
        "workspace_id": workspace_id,
        "exported_at": exported_at,
        "source_schema": target_schema,
        "max_rows_per_table": max_rows,
        "table_count": len(inventory_tables),
    },
    "tables": {},
}
summary = {}

for t in inventory_tables:
    try:
        df = spark.table(f"{fq_schema}.`{t}`").limit(max_rows)
        rows = [r.asDict(recursive=True) for r in df.collect()]
        payload["tables"][t] = rows
        summary[t] = len(rows)
        print(f"  read {t}: {len(rows)} rows")
    except Exception as e:
        summary[t] = -1
        payload["tables"][t] = {"_error": str(e)}
        print(f"  read {t}: ERROR — {e}")

payload["export_metadata"]["row_counts"] = summary

# COMMAND ----------

# MAGIC %md ## Surface in the notebook output
# MAGIC
# MAGIC `display()` renders the per-table row counts as a Databricks data table
# MAGIC (good for interactive use). The full JSON is printed below it.

# COMMAND ----------

display(spark.createDataFrame(
    [(k, v) for k, v in sorted(summary.items())],
    "table_name string, row_count int",
))

# COMMAND ----------

full_json = json.dumps(payload, indent=2, default=_json_default)
print(full_json)

# COMMAND ----------

# MAGIC %md ## OPTIONAL — write the full JSON to a UC volume
# MAGIC
# MAGIC One-time setup (run in a SQL cell or DBSQL editor; the runner needs
# MAGIC `CREATE VOLUME` on the schema):
# MAGIC
# MAGIC ```sql
# MAGIC CREATE VOLUME IF NOT EXISTS ${catalog_schema}.workspace_inventory_exports;
# MAGIC -- or any other catalog.schema.volume of your choice
# MAGIC ```
# MAGIC
# MAGIC Then grant the job runner (service principal or user) `WRITE FILES`:
# MAGIC
# MAGIC ```sql
# MAGIC GRANT WRITE VOLUME ON VOLUME ${catalog_schema}.workspace_inventory_exports
# MAGIC   TO `<principal>`;
# MAGIC ```
# MAGIC
# MAGIC Then UNCOMMENT the block below, set `volume_path` to your volume, and
# MAGIC re-run the notebook. Files land at
# MAGIC `/Volumes/<catalog>/<schema>/<volume>/inventory_<timestamp>.json`.

# COMMAND ----------

# volume_path = "/Volumes/<catalog>/<schema>/workspace_inventory_exports"  # <-- EDIT
# file_path = f"{volume_path}/inventory_{exported_at.replace(':', '-')}.json"
# with open(file_path, "w") as f:
#     f.write(full_json)
# print(f"Wrote full payload to {file_path}")

# COMMAND ----------

# MAGIC %md ## OPTIONAL — write the full JSON to an Azure Storage container
# MAGIC
# MAGIC ### Recipe A (recommended): UC storage credential + external location
# MAGIC
# MAGIC 1. Register an Entra service principal with **Storage Blob Data
# MAGIC    Contributor** on the container.
# MAGIC 2. Create a UC storage credential pointing at the SP:
# MAGIC    ```sql
# MAGIC    CREATE STORAGE CREDENTIAL inv_export_sp
# MAGIC      WITH AZURE_SERVICE_PRINCIPAL (
# MAGIC        directory_id = '<tenant-id>',
# MAGIC        application_id = '<sp-client-id>',
# MAGIC        client_secret = '<sp-secret>'   -- prefer SECRET() expr in real envs
# MAGIC      );
# MAGIC    ```
# MAGIC 3. Create an external location for the container:
# MAGIC    ```sql
# MAGIC    CREATE EXTERNAL LOCATION inv_export_loc
# MAGIC      URL 'abfss://<container>@<account>.dfs.core.windows.net/'
# MAGIC      WITH (STORAGE CREDENTIAL inv_export_sp);
# MAGIC    GRANT READ FILES, WRITE FILES ON EXTERNAL LOCATION inv_export_loc
# MAGIC      TO `<job runner>`;
# MAGIC    ```
# MAGIC 4. UNCOMMENT the Recipe-A block below and update the URI.
# MAGIC
# MAGIC ### Recipe B (ad-hoc): SAS token via secret scope
# MAGIC
# MAGIC 1. Generate a time-bounded SAS with `write`, `create`, `list`
# MAGIC    permissions for the container.
# MAGIC 2. Store it in a Databricks secret scope:
# MAGIC    ```bash
# MAGIC    databricks secrets create-scope inv_export
# MAGIC    databricks secrets put-secret inv_export sas_<container> \
# MAGIC      --string-value '<sas-token>'
# MAGIC    ```
# MAGIC 3. UNCOMMENT the Recipe-B block below and update placeholders.

# COMMAND ----------

# --- Recipe A: write via UC external location ---
# azure_uri = "abfss://<container>@<account>.dfs.core.windows.net/workspace_inventory/"
# file_uri = f"{azure_uri}inventory_{exported_at.replace(':', '-')}.json"
# dbutils.fs.put(file_uri, full_json, overwrite=True)
# print(f"Wrote full payload to {file_uri}")

# COMMAND ----------

# --- Recipe B: write via SAS token from secret scope ---
# container = "<container>"
# account   = "<storage-account>"
# spark.conf.set(
#     f"fs.azure.account.auth.type.{account}.dfs.core.windows.net", "SAS")
# spark.conf.set(
#     f"fs.azure.sas.token.provider.type.{account}.dfs.core.windows.net",
#     "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider")
# spark.conf.set(
#     f"fs.azure.sas.fixed.token.{account}.dfs.core.windows.net",
#     dbutils.secrets.get(scope="inv_export", key=f"sas_{container}"))
# azure_uri = f"abfss://{container}@{account}.dfs.core.windows.net/workspace_inventory/"
# file_uri = f"{azure_uri}inventory_{exported_at.replace(':', '-')}.json"
# dbutils.fs.put(file_uri, full_json, overwrite=True)
# print(f"Wrote full payload to {file_uri}")

# COMMAND ----------

# MAGIC %md ## Emit summary to the Workflow output / task value channel

# COMMAND ----------

exit_payload = json.dumps({
    "workspace_id": workspace_id,
    "exported_at": exported_at,
    "source_schema": target_schema,
    "table_count": payload["export_metadata"]["table_count"],
    "row_counts": summary,
}, indent=2)

# Also publish as a job task value so downstream tasks can read it.
dbutils.jobs.taskValues.set(key="export_summary", value=exit_payload)

print("Exit payload preview:")
print(exit_payload[:1000])
dbutils.notebook.exit(exit_payload)
