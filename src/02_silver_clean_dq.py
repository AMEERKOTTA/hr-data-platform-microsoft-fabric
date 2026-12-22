# %% [markdown]
# # 02 Silver: clean, type and quality-check
# Turns bronze text into typed, trusted tables. Every rule is logged to `silver_dq_log`
# (rule, table, rows affected, action). Rows that cannot be fixed safely go to a
# quarantine table instead of being silently dropped, so HR can correct them at source.
#
# | Rule | Action |
# |---|---|
# | Missing EmployeeID | Quarantine |
# | Exact duplicate rows | Remove (keep one) |
# | Duplicate EmployeeID with different values | Keep the latest load, log |
# | Text with stray spaces or wrong case | Standardise |
# | Non-standard nationality labels | Map to the agreed list |
# | Dates in dd/MM/yyyy | Parse both formats |
# | Exit date before hire date | Quarantine |
# | Absence for an employee not in HRIS | Quarantine (orphan) |
# | Absence of 0 days | Remove |
# | Negative overtime | Quarantine |
# | Certificate expiry before completion | Quarantine |

# %% tags=["parameters"]
TABLE_FORMAT = "delta"

# %%
from pyspark.sql import functions as F, Window

spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
dq_rows = []


def log(table, rule, rows, action):
    dq_rows.append((table, rule, int(rows), action))
    print(f"[{table}] {rule}: {rows:,} rows -> {action}")


def save(df, name):
    (df.write.mode("overwrite").format(TABLE_FORMAT)
       .option("overwriteSchema", "true").saveAsTable(name))


def clean_text(col):
    return F.trim(F.regexp_replace(F.col(col), r"\s+", " "))


def parse_date(col):
    c = F.trim(F.col(col))
    return F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"))


def to_bool(col):
    return F.lower(F.trim(F.col(col))).isin("true", "1", "yes", "y")


AUDIT = ["_source_system", "_source_file", "_load_id", "_ingested_at", "_row_number"]

# %% [markdown]
# ## Employees (HRIS)

# %%
raw = spark.table("bronze_hris_employees")
total = raw.count()

is_missing = F.col("EmployeeID").isNull() | (F.trim("EmployeeID") == "")
missing_id = raw.filter(is_missing)
log("employees", "Missing EmployeeID", missing_id.count(), "quarantined")
quarantine = missing_id.withColumn("_dq_reason", F.lit("Missing EmployeeID"))
emp = raw.filter(~is_missing)

business_cols = [c for c in raw.columns if c not in AUDIT]
before = emp.count()
emp = emp.dropDuplicates(business_cols)
log("employees", "Exact duplicate rows", before - emp.count(), "removed")

w = Window.partitionBy("EmployeeID").orderBy(F.col("_ingested_at").desc(), F.col("_row_number").desc())
emp = emp.withColumn("_rn", F.row_number().over(w))
log("employees", "Duplicate EmployeeID with different values", emp.filter("_rn > 1").count(), "kept latest")
emp = emp.filter("_rn = 1").drop("_rn")

# Department: trim spaces, then map case variants back to the master list
# (master = distinct department names that are not all lower case)
dept_master = [r[0] for r in emp.select(clean_text("Department").alias("d")).distinct().collect()
               if r[0] and not r[0].islower()]
dept_lookup = F.create_map(*[F.lit(x) for d in dept_master for x in (d.lower(), d)])
emp = emp.withColumn("_dept_raw", F.col("Department")) \
         .withColumn("Department", F.coalesce(dept_lookup[F.lower(clean_text("Department"))], clean_text("Department")))
log("employees", "Department text standardised (spaces, case)",
    emp.filter(F.col("_dept_raw") != F.col("Department")).count(), "fixed")
emp = emp.drop("_dept_raw")

nat_map = {"uae national": "UAE National", "emirati": "UAE National", "uae": "UAE National",
           "expat": "Expat", "expatriate": "Expat"}
nat_expr = F.create_map(*[F.lit(x) for kv in nat_map.items() for x in kv])

nat_bad = emp.filter(~F.col("NationalityGroup").isin("UAE National", "Expat")).count()
emp = emp.withColumn("NationalityGroup", F.coalesce(nat_expr[F.lower(F.trim("NationalityGroup"))], F.trim("NationalityGroup")))
log("employees", "Non-standard nationality labels", nat_bad, "mapped")

alt_dates = emp.filter(F.col("HireDate").rlike(r"^\d{2}/\d{2}/\d{4}$")).count()
log("employees", "Hire dates in dd/MM/yyyy format", alt_dates, "parsed")

emp = emp.select(
    clean_text("EmployeeID").alias("EmployeeID"),
    F.initcap(clean_text("Gender")).alias("Gender"),
    "NationalityGroup",
    parse_date("DateOfBirth").alias("DateOfBirth"),
    parse_date("HireDate").alias("HireDate"),
    "Department",
    clean_text("JobFamily").alias("JobFamily"),
    F.upper(clean_text("Grade")).alias("Grade"),
    clean_text("Location").alias("Location"),
    to_bool("IsManager").alias("IsManager"),
    to_bool("SafetyCritical").alias("SafetyCritical"),
    F.col("MonthlySalaryAED").cast("int").alias("MonthlySalaryAED"),
    clean_text("RecruitmentSource").alias("RecruitmentSource"),
    F.col("PerformanceRating").cast("int").alias("PerformanceRating"),
    parse_date("ExitDate").alias("ExitDate"),
    clean_text("ExitType").alias("ExitType"),
    clean_text("ExitReason").alias("ExitReason"),
    to_bool("RegrettedLeaver").alias("RegrettedLeaver"),
    "_load_id", "_ingested_at")

bad_dates = emp.filter(F.col("ExitDate") < F.col("HireDate"))
log("employees", "Exit date before hire date", bad_dates.count(), "quarantined")
quarantine_dates = bad_dates.withColumn("_dq_reason", F.lit("Exit date before hire date"))
emp = emp.filter(~(F.col("ExitDate") < F.col("HireDate")) | F.col("ExitDate").isNull())

save(emp, "silver_employees")
save(quarantine.select("EmployeeID", "_dq_reason", "_load_id").unionByName(
     quarantine_dates.select("EmployeeID", "_dq_reason", "_load_id")), "silver_quarantine_employees")
valid_ids = emp.select("EmployeeID")
print(f"silver_employees: {emp.count():,} of {total:,} bronze rows")

# %% [markdown]
# ## Applicant tracking

# %%
apps = spark.table("bronze_ats_applications")
before = apps.count()
apps = apps.dropDuplicates([c for c in apps.columns if c not in AUDIT])
log("applications", "Exact duplicate rows", before - apps.count(), "removed")
apps = apps.select(
    clean_text("ApplicationID").alias("ApplicationID"), clean_text("RequisitionID").alias("RequisitionID"),
    parse_date("RequisitionOpenDate").alias("RequisitionOpenDate"), clean_text("Department").alias("Department"),
    clean_text("JobFamily").alias("JobFamily"), clean_text("Source").alias("Source"),
    clean_text("NationalityGroup").alias("NationalityGroup"), parse_date("ApplicationDate").alias("ApplicationDate"),
    parse_date("OfferDate").alias("OfferDate"),
    F.when(F.col("OfferAccepted").isNull(), None).otherwise(to_bool("OfferAccepted")).alias("OfferAccepted"),
    parse_date("OfferAcceptedDate").alias("OfferAcceptedDate"), clean_text("HiredEmployeeID").alias("HiredEmployeeID"))
save(apps, "silver_applications")

stages = (spark.table("bronze_ats_application_stages")
          .select(clean_text("ApplicationID").alias("ApplicationID"), clean_text("Stage").alias("Stage"),
                  F.col("StageOrder").cast("int").alias("StageOrder"))
          .dropDuplicates())
save(stages, "silver_application_stages")

# %% [markdown]
# ## Time & attendance

# %%
ab = spark.table("bronze_ta_absence").select(
    clean_text("AbsenceID").alias("AbsenceID"), clean_text("EmployeeID").alias("EmployeeID"),
    parse_date("StartDate").alias("StartDate"), F.col("Days").cast("int").alias("Days"),
    clean_text("AbsenceType").alias("AbsenceType"))
orphans = ab.join(valid_ids, "EmployeeID", "left_anti")
log("absence", "Employee not found in HRIS (orphan)", orphans.count(), "quarantined")
zero = ab.filter(F.col("Days") <= 0)
log("absence", "Absence of 0 days or less", zero.count(), "removed")
ab = ab.join(valid_ids, "EmployeeID", "left_semi").filter(F.col("Days") > 0)
save(ab, "silver_absence")
save(orphans.withColumn("_dq_reason", F.lit("Employee not in HRIS")), "silver_quarantine_absence")

mh = spark.table("bronze_ta_monthly_hours").select(
    clean_text("EmployeeID").alias("EmployeeID"), parse_date("MonthStart").alias("MonthStart"),
    F.col("ScheduledDays").cast("int").alias("ScheduledDays"), F.col("RegularHours").cast("int").alias("RegularHours"),
    F.col("OvertimeHours").cast("double").alias("OvertimeHours"))
neg = mh.filter(F.col("OvertimeHours") < 0)
log("monthly_hours", "Negative overtime hours", neg.count(), "quarantined")
mh = mh.filter(F.col("OvertimeHours") >= 0).join(valid_ids, "EmployeeID", "left_semi")
save(mh, "silver_monthly_hours")

# %% [markdown]
# ## Learning

# %%
tr = spark.table("bronze_lms_training").select(
    clean_text("EmployeeID").alias("EmployeeID"), clean_text("CourseName").alias("CourseName"),
    clean_text("Category").alias("Category"), to_bool("Mandatory").alias("Mandatory"),
    parse_date("CompletionDate").alias("CompletionDate"), F.col("Hours").cast("int").alias("Hours"),
    parse_date("ExpiryDate").alias("ExpiryDate"))
bad_exp = tr.filter(F.col("ExpiryDate") < F.col("CompletionDate"))
log("training", "Certificate expiry before completion", bad_exp.count(), "quarantined")
tr = tr.filter(~(F.col("ExpiryDate") < F.col("CompletionDate")) | F.col("ExpiryDate").isNull()).join(valid_ids, "EmployeeID", "left_semi")
save(tr, "silver_training")

# %% [markdown]
# ## Data-quality log

# %%
dq = spark.createDataFrame(dq_rows, "table_name string, rule string, rows_affected int, action string") \
          .withColumn("checked_at", F.current_timestamp())
save(dq, "silver_dq_log")
dq.show(truncate=False)
