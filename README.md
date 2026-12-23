# HR Data Platform on Microsoft Fabric

**An end-to-end people-analytics platform for Dunecrest Transport, a fictional UAE transport and logistics operator with about 1,450 employees across six depots and hubs.** Four HR source systems are brought together in a Microsoft Fabric lakehouse using a bronze, silver and gold (medallion) design. Data-quality rules are applied and logged along the way, and the result feeds an 8-page Power BI report for HR leadership.

![Architecture](docs/images/architecture.png)

> All data is synthetic and Dunecrest Transport is a fictional company. I modelled it on a transport operator on purpose, to work on the questions that matter in that industry: shift overtime, safety certification and attrition in fleet maintenance. The raw extracts include deliberate data problems, so the quality rules have real issues to catch.

---

## Contents
1. [Business problem](#1-business-problem)
2. [Project charter](#2-project-charter)
3. [How it was built](#3-how-it-was-built)
4. [Results](#4-results)
5. [The Power BI report](#5-the-power-bi-report)
6. [How to open the dashboard](#6-how-to-open-the-dashboard)
7. [How to run the pipeline in Microsoft Fabric](#7-how-to-run-the-pipeline-in-microsoft-fabric)
8. [Run it locally without Fabric](#8-run-it-locally-without-fabric)
9. [Repository structure](#9-repository-structure)

---

## 1. Business problem

Dunecrest's HR data lives in four separate systems:

| System | What it holds |
|---|---|
| HRIS | Employees, departments, grades, pay, hire and exit dates |
| Applicant tracking (ATS) | Requisitions, applications, offers, funnel stages |
| Time & attendance | Absence spells, monthly scheduled days, overtime |
| Learning (LMS) | Course completions and certificate expiry dates |

Before this project, monthly HR reports were assembled by hand in Excel. Headcount numbers did not match between teams, and nobody saw data errors until a manager complained. The goal was **one trusted, automatically refreshed source for people data**, with every quality issue visible and traceable.

## 2. Project charter

| | |
|---|---|
| **Sponsor** | Chief HR Officer |
| **Users** | HR business partners, HR leadership |
| **Data owners** | HR operations (HRIS), talent acquisition (ATS), workforce management (time & attendance), L&D (LMS) |
| **Goal** | One governed HR data model, refreshed daily, with data-quality issues logged and corrected at source |
| **In scope** | Ingestion of four extracts · cleaning and 12 quality rules · star schema · Power BI semantic model with row-level security · data-quality page |
| **Out of scope** | Changes to source systems · payroll · real-time streaming |
| **Milestones** | 1. Bronze ingestion of all sources → 2. Quality rules agreed with HR operations → 3. Gold star schema reconciled to HRIS headcount → 4. Power BI report and RLS → 5. Handover and documentation |
| **Key risks** | Employee IDs that don't match across systems (HRIS is the master, unmatched rows are quarantined) · exposure of sensitive data (row-level security by department, salary hidden from most roles) · differing KPI definitions (glossary agreed with HR) |
| **Success measures** | Gold headcount matches HRIS exactly · 100% of quality issues logged with an action · monthly HR pack produced with no manual work |

## 3. How it was built

### Step 1: Bronze, land the raw data (`01_bronze_ingest`)
Each extract is written to a Delta table **exactly as received**: every column stays as text, plus audit columns (`_source_system`, `_source_file`, `_load_id`, `_ingested_at`). Bronze is never edited, so any later fix can be replayed from the original data.

| Bronze table | Source file | Rows |
|---|---|---:|
| bronze_hris_employees | hris/employees.csv | 2,429 |
| bronze_ats_applications | ats/applications.csv | 34,556 |
| bronze_ats_application_stages | ats/application_stages.csv | 62,714 |
| bronze_ta_absence | time_attendance/absence.csv | 15,766 |
| bronze_ta_monthly_hours | time_attendance/monthly_hours.csv | 67,851 |
| bronze_lms_training | learning/training.csv | 8,307 |

### Step 2: Silver, clean and quality-check (`02_silver_clean_dq`)
Text is cast to the right types, standardised and checked. Every rule writes a row to `silver_dq_log`. **Rows that can't be fixed safely go to quarantine tables instead of being silently dropped**, so HR can correct them at source.

| Rule | Action |
|---|---|
| Missing EmployeeID | Quarantine |
| Exact duplicate rows | Remove, keep one |
| Same EmployeeID with different values | Keep the latest load, log it |
| Department text with stray spaces or wrong case | Standardise to the master list |
| Non-standard nationality labels ("Emirati", "EXPAT") | Map to the agreed values |
| Dates in dd/MM/yyyy from a legacy screen | Parse both formats |
| Exit date before hire date | Quarantine |
| Absence for an employee not in HRIS | Quarantine (orphan record) |
| Absence of 0 days | Remove |
| Negative overtime | Quarantine |
| Certificate expiry before completion | Quarantine |

### Step 3: Gold, model for reporting (`03_gold_star_schema`)
A star schema that Power BI reads directly from OneLake in **Direct Lake** mode.

| Gold table | Grain | Rows |
|---|---|---:|
| gold_dim_employee | Employee (with status, tenure band, salary band) | 2,412 |
| gold_dim_date | Day | 1,795 |
| gold_fact_headcount_monthly | Employee x month end | 67,788 |
| gold_fact_absence | Absence spell | 15,718 |
| gold_fact_monthly_hours | Employee x month | 67,784 |
| gold_fact_training | Course completion, with a "valid at as-of date" flag | 8,293 |
| gold_fact_applications | Application, with days to hire and days to fill | 34,536 |
| gold_fact_application_stages | Application x funnel stage | 62,714 |
| gold_dq_summary | Quality rule | 12 |

**Design decision: a monthly headcount snapshot.** Point-in-time headcount ("how many people were employed on 31 March?") is costly to calculate in DAX across every month. Calculating it once in Spark keeps the Power BI measures simple and fast:

```dax
Headcount = CALCULATE ( COUNTROWS ( gold_fact_headcount_monthly ), gold_fact_headcount_monthly[IsActiveAtMonthEnd] = TRUE () )
Hires     = CALCULATE ( COUNTROWS ( gold_fact_headcount_monthly ), gold_fact_headcount_monthly[IsHire] = TRUE () )
Leavers   = CALCULATE ( COUNTROWS ( gold_fact_headcount_monthly ), gold_fact_headcount_monthly[IsLeaver] = TRUE () )
```

**Reconciliation check** (end of notebook 03): gold headcount at 30 Nov 2026 = **1,445**, exactly the number of active employees in the HRIS dimension.

### Step 4: Semantic model and report
- Star schema relationships from the facts to `gold_dim_employee` and `gold_dim_date`.
- 40+ DAX measures in display folders (Workforce, Attrition, Recruitment, Absence & Learning, Data Quality, Employee Profile).
- Rolling 12-month attrition = leavers in the last 12 months ÷ **average** headcount over the period.
- Row-level security by department for HR business partners.
- The report follows the Dunecrest brand theme, with a left-hand filter pane synced across pages, page navigation, and drill-through to employee and department profiles.

## 4. Results

![Data-quality results](docs/images/data_quality.png)

| Metric (12 months to 30 Nov 2026) | Value |
|---|---:|
| Headcount | 1,445 (up 13% from 1,278) |
| Rolling 12-month attrition | 18.2% (13.1% voluntary) |
| Emiratisation | 47% |
| Offer acceptance | 55.7% |
| Unplanned absence rate | 1.67% |
| Safety-certification compliance | 98.0% |
| Data-quality issues caught | 127 rows across 12 rules |

## 5. The Power BI report

| Page | What it answers |
|---|---|
| Workforce Overview | Headcount trend, hires and leavers, Emiratisation and gender mix, tenure |
| Attrition & Retention | Rolling attrition, why people resign, attrition by department, Key Influencers analysis |
| Recruitment | Funnel from application to hire, source effectiveness, time to hire and fill |
| Absence & Learning | Unplanned absence, overtime, safety-certification compliance, Bradford Factor |
| Data Quality | Every rule, rows affected and action taken, with the pipeline explained |
| Employee Directory | Searchable list of current and former employees |
| Employee Profile *(drill-through)* | One person's details, absence history, training record and overtime |
| Department Profile *(drill-through)* | KPIs, trend, resignation reasons and staff list for one department |

Right-click any department or employee and choose **Drill through** to open the profile pages.

## 6. How to open the dashboard

You only need **Power BI Desktop**, which is free. No Fabric account is needed.

1. **Download the project:** click the green **Code** button → **Download ZIP**.
2. **Extract** the ZIP first (right-click → **Extract All**). Don't double-click the `.pbip` while it is still inside the ZIP: Windows copies only that one file to a temp folder, and Power BI reports `definition.pbir` as missing. Extract to `C:\`, so you have `C:\hr-data-platform-microsoft-fabric-main\`.
3. **Install Power BI Desktop** from the Microsoft Store if you don't have it.
4. **Turn on project files:** in Power BI Desktop go to **File → Options and settings → Options → Preview features**, tick **Power BI Project (.pbip) save option** and **Store reports using enhanced metadata format (PBIR)**, then restart.
5. **Open** `C:\hr-data-platform-microsoft-fabric-main\powerbi\Dunecrest HR Analytics.pbip`.
6. Click **Refresh** on the Home ribbon. The report loads the CSV files from `powerbi\data\`.

> **Extracted somewhere else?** Go to **Home → Transform data → Edit parameters**, set **DataFolder** to your `powerbi\data\` folder (keep the backslash at the end), then click **Apply changes**.
>
> **Want a single file?** After refreshing, use **File → Save as** and choose `.pbix`.

## 7. How to run the pipeline in Microsoft Fabric

1. Create a workspace on a Fabric capacity (a free trial works) and a lakehouse, for example `lh_hr`.
2. In the lakehouse **Files** area, upload the folders from `sample_raw/` to `Files/raw/`, so you have `Files/raw/hris/employees.csv` and so on.
3. **Import** the three notebooks from `notebooks/`, attach each one to the lakehouse, and run them in order: `01_bronze_ingest` → `02_silver_clean_dq` → `03_gold_star_schema`.
4. *(Optional)* Create a **Data Pipeline** with three Notebook activities in sequence and a daily schedule.
5. From the lakehouse, choose **New semantic model**, select the `gold_` tables, and create the relationships described in Step 4.
6. Add an RLS role, for example `HR Business Partner`, on `gold_dim_employee` with a filter such as `[Department] = "Fleet Operations"`, or map users to departments with a security table and `USERPRINCIPALNAME()`.

## 8. Run it locally without Fabric

The same notebook code runs with Spark in local mode. Delta is swapped for Parquet; everything else is identical.

```bash
pip install pyspark==3.5.3 pandas
python tools/run_local.py sample_raw ./warehouse
```

To regenerate the raw extracts and their deliberate data problems from clean CSVs: `python tools/make_raw_extracts.py <clean_csv_folder> sample_raw`

## 9. Repository structure

```
├── notebooks/                 Fabric notebooks (.ipynb) to import into a workspace
│   ├── 01_bronze_ingest.ipynb
│   ├── 02_silver_clean_dq.ipynb
│   └── 03_gold_star_schema.ipynb
├── src/                       The same notebooks as plain Python, easy to read on GitHub
├── sample_raw/                Raw extracts per source system (with deliberate quality issues)
├── tools/
│   ├── make_raw_extracts.py   Builds the raw extracts and injects the data problems
│   └── run_local.py           Runs the notebooks with local Spark for testing
├── powerbi/
│   ├── Dunecrest HR Analytics.pbip            Open this in Power BI Desktop
│   ├── Dunecrest HR Analytics.Report/         Report pages (PBIR format)
│   ├── Dunecrest HR Analytics.SemanticModel/  Tables, relationships, DAX measures (TMDL)
│   └── data/                                CSV exports the report reads
└── docs/images/               Architecture diagram and charts
```

## Tech stack
Microsoft Fabric (Lakehouse, Notebooks, Data Pipelines, Direct Lake) · PySpark · Delta Lake · Power BI (DAX, TMDL, PBIR, RLS) · Python · pandas

## Related project
[Attrition Risk & Workforce Planning](https://github.com/AMEERKOTTA/attrition-risk-workforce-planning) runs on this platform's gold layer to predict which teams are most likely to lose people and forecast headcount to the end of 2027.

---
**Author:** Ameer Shahul Hameed Kotta · [LinkedIn](https://www.linkedin.com/in/ameer-shahul-hameed-kotta-634688176/)
