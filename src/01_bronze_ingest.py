# %% [markdown]
# # 01 Bronze: ingest raw HR extracts
# Lands each source-system extract in the lakehouse **as is**: every column as text, plus
# audit columns (source system, file, load time). Nothing is cleaned here, so bronze is
# always a faithful copy of what the source sent and any later fix can be replayed.
#
# **Sources** (uploaded to the lakehouse under `Files/raw/<system>/`):
# | System | File | Bronze table |
# |---|---|---|
# | HRIS | employees.csv | bronze_hris_employees |
# | Applicant tracking | applications.csv, application_stages.csv | bronze_ats_applications, bronze_ats_application_stages |
# | Time & attendance | absence.csv, monthly_hours.csv | bronze_ta_absence, bronze_ta_monthly_hours |
# | Learning | training.csv | bronze_lms_training |

# %% tags=["parameters"]
RAW_PATH = "Files/raw"      # lakehouse Files folder holding the extracts
TABLE_FORMAT = "delta"      # Fabric lakehouse tables are Delta
LOAD_ID = None              # optional run id passed by a pipeline

# %%
from datetime import datetime, timezone
from pyspark.sql import functions as F

load_ts = datetime.now(timezone.utc)
LOAD_ID = LOAD_ID or load_ts.strftime("%Y%m%d%H%M%S")

SOURCES = [
    ("hris", "employees.csv", "bronze_hris_employees"),
    ("ats", "applications.csv", "bronze_ats_applications"),
    ("ats", "application_stages.csv", "bronze_ats_application_stages"),
    ("time_attendance", "absence.csv", "bronze_ta_absence"),
    ("time_attendance", "monthly_hours.csv", "bronze_ta_monthly_hours"),
    ("learning", "training.csv", "bronze_lms_training"),
]

# %%
results = []
for system, file_name, table in SOURCES:
    df = (spark.read
          .option("header", True)
          .option("inferSchema", False)          # keep everything as text in bronze
          .option("multiLine", False)
          .csv(f"{RAW_PATH}/{system}/{file_name}"))
    df = (df
          .withColumn("_source_system", F.lit(system))
          .withColumn("_source_file", F.lit(file_name))
          .withColumn("_load_id", F.lit(LOAD_ID))
          .withColumn("_ingested_at", F.lit(load_ts.isoformat()))
          .withColumn("_row_number", F.monotonically_increasing_id()))
    (df.write.mode("overwrite").format(TABLE_FORMAT)
       .option("overwriteSchema", "true").saveAsTable(table))
    results.append((table, df.count()))

for table, rows in results:
    print(f"{table:<32} {rows:>8,} rows")
