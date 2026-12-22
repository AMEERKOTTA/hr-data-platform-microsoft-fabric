# %% [markdown]
# # 03 Gold: star schema for Power BI (Direct Lake)
# Builds the reporting layer the semantic model reads directly from OneLake.
#
# | Table | Grain | Purpose |
# |---|---|---|
# | gold_dim_employee | One row per employee | Attributes, status, tenure and salary bands |
# | gold_dim_date | One row per day | Calendar for all facts |
# | gold_fact_headcount_monthly | Employee x month end | Point-in-time headcount, hires, leavers. Pre-computed so Power BI measures stay simple and fast |
# | gold_fact_absence | Absence spell | Unplanned vs planned absence |
# | gold_fact_monthly_hours | Employee x month | Scheduled days, regular and overtime hours |
# | gold_fact_training | Course completion | Certification validity |
# | gold_fact_applications | Application | Recruitment funnel and time to hire |
# | gold_fact_application_stages | Application x stage | Funnel stages |
# | gold_dq_summary | Rule | Data-quality results for a report page |

# %% tags=["parameters"]
TABLE_FORMAT = "delta"
AS_OF_DATE = "2026-11-30"     # data cut-off used for tenure and "current" status
CALENDAR_START = "2022-01-01"

# %%
from pyspark.sql import functions as F


def save(df, name):
    (df.write.mode("overwrite").format(TABLE_FORMAT)
       .option("overwriteSchema", "true").saveAsTable(name))
    print(f"{name:<32} {df.count():>8,} rows")


as_of = F.to_date(F.lit(AS_OF_DATE))
emp = spark.table("silver_employees")

# %% [markdown]
# ## Dimensions

# %%
end_date = F.coalesce(F.col("ExitDate"), as_of)
tenure_yrs = F.datediff(end_date, F.col("HireDate")) / 365.25
dim_employee = (emp
    .withColumn("Status", F.when(F.col("ExitDate").isNull() | (F.col("ExitDate") > as_of), "Active").otherwise("Left"))
    .withColumn("TenureYears", F.round(tenure_yrs, 1))
    .withColumn("TenureBandSort", F.when(tenure_yrs < 1, 1).when(tenure_yrs < 3, 2).when(tenure_yrs < 5, 3)
                                   .when(tenure_yrs < 10, 4).otherwise(5))
    .withColumn("TenureBand", F.element_at(F.array(*[F.lit(x) for x in ["< 1 yr", "1-3 yrs", "3-5 yrs", "5-10 yrs", "10+ yrs"]]),
                                           F.col("TenureBandSort")))
    .withColumn("SalaryBandSort", F.when(F.col("MonthlySalaryAED") < 12000, 1).when(F.col("MonthlySalaryAED") < 16000, 2)
                                   .when(F.col("MonthlySalaryAED") < 22000, 3).when(F.col("MonthlySalaryAED") < 30000, 4).otherwise(5))
    .withColumn("SalaryBand", F.element_at(F.array(*[F.lit(x) for x in ["< 12k", "12-16k", "16-22k", "22-30k", "30k+"]]),
                                           F.col("SalaryBandSort")))
    .withColumn("Resigned", F.when(F.col("ExitType") == "Voluntary", "Yes").otherwise("No"))
    .drop("_load_id", "_ingested_at"))
save(dim_employee, "gold_dim_employee")

dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{CALENDAR_START}'), to_date('{AS_OF_DATE}'), interval 1 day)) AS Date")
    .withColumn("Year", F.year("Date"))
    .withColumn("MonthNumber", F.month("Date"))
    .withColumn("Month", F.date_format("Date", "MMM"))
    .withColumn("YearMonthKey", F.col("Year") * 100 + F.col("MonthNumber"))
    .withColumn("YearMonth", F.date_format("Date", "MMM yyyy"))
    .withColumn("MonthEnd", F.last_day("Date"))
    .withColumn("IsMonthEnd", F.col("Date") == F.last_day("Date")))
save(dim_date, "gold_dim_date")

# %% [markdown]
# ## Monthly headcount snapshot
# One row for every employee active at each month end, plus hire and leaver flags for that month.
# This replaces complex date logic in DAX: Headcount = COUNTROWS on the month-end rows.

# %%
month_ends = dim_date.filter("IsMonthEnd").select(F.col("Date").alias("MonthEnd"))
month_start = F.trunc("MonthEnd", "month")
snap = (emp.select("EmployeeID", "HireDate", "ExitDate").crossJoin(month_ends)
        .filter((F.col("HireDate") <= F.col("MonthEnd")) &
                (F.col("ExitDate").isNull() | (F.col("ExitDate") >= month_start)))
        .withColumn("IsActiveAtMonthEnd", F.col("ExitDate").isNull() | (F.col("ExitDate") > F.col("MonthEnd")))
        .withColumn("IsHire", F.col("HireDate").between(month_start, F.col("MonthEnd")))
        .withColumn("IsLeaver", F.col("ExitDate").between(month_start, F.col("MonthEnd")))
        .select("EmployeeID", "MonthEnd", "IsActiveAtMonthEnd", "IsHire", "IsLeaver"))
save(snap, "gold_fact_headcount_monthly")

# %% [markdown]
# ## Facts

# %%
save(spark.table("silver_absence")
     .withColumn("IsUnplanned", F.col("AbsenceType") != "Annual Leave"), "gold_fact_absence")
save(spark.table("silver_monthly_hours"), "gold_fact_monthly_hours")
save(spark.table("silver_training")
     .withColumn("IsValidAtAsOf", (F.col("CompletionDate") <= as_of) & (F.col("ExpiryDate") > as_of)), "gold_fact_training")
save(spark.table("silver_applications")
     .withColumn("DaysToHire", F.datediff("OfferAcceptedDate", "ApplicationDate"))
     .withColumn("DaysToFill", F.datediff("OfferAcceptedDate", "RequisitionOpenDate")), "gold_fact_applications")
save(spark.table("silver_application_stages"), "gold_fact_application_stages")

# %% [markdown]
# ## Data-quality summary and reconciliation

# %%
save(spark.table("silver_dq_log"), "gold_dq_summary")

check = (spark.table("gold_fact_headcount_monthly")
         .filter((F.col("MonthEnd") == as_of) & F.col("IsActiveAtMonthEnd")).count())
direct = dim_employee.filter("Status = 'Active'").count()
print(f"Reconciliation at {AS_OF_DATE}: snapshot headcount {check:,} vs dimension active {direct:,} ->",
      "OK" if check == direct else "MISMATCH")
