"""Create raw source-system extracts with realistic data-quality problems.

Takes the clean synthetic HR dataset and splits it into the four systems an HR
analytics team usually integrates (HRIS, applicant tracking, time & attendance,
learning), then injects the kinds of issues found in real extracts so the
silver-layer checks have something to catch.

Usage: python make_raw_extracts.py <clean_csv_folder> <output_raw_folder>
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

rng = np.random.default_rng(7)
SRC, OUT = Path(sys.argv[1]), Path(sys.argv[2])


def save(df, system, name):
    d = OUT / system
    d.mkdir(parents=True, exist_ok=True)
    df.to_csv(d / name, index=False)
    print(f"{system}/{name}: {len(df):,} rows")


# ---------------------------------------------------------------- HRIS
emp = pd.read_csv(SRC / "employees.csv", dtype=str)
dupes = emp.sample(12, random_state=1)                                    # exact duplicate rows
emp = pd.concat([emp, dupes], ignore_index=True)
idx = emp.sample(15, random_state=2).index                                # inconsistent text
emp.loc[idx, "Department"] = "  " + emp.loc[idx, "Department"].str.lower() + " "
idx = emp.sample(10, random_state=3).index
emp.loc[idx, "NationalityGroup"] = emp.loc[idx, "NationalityGroup"].map({"UAE National": "Emirati", "Expat": "EXPAT"})
idx = emp[emp.ExitDate.isna()].sample(8, random_state=4).index            # dd/MM/yyyy dates from a legacy screen
emp.loc[idx, "HireDate"] = pd.to_datetime(emp.loc[idx, "HireDate"]).dt.strftime("%d/%m/%Y")
idx = emp[emp.ExitDate.notna()].sample(3, random_state=5).index           # exit before hire (keying error)
emp.loc[idx, "ExitDate"] = (pd.to_datetime(emp.loc[idx, "HireDate"], format="mixed") - pd.Timedelta(days=30)).dt.strftime("%Y-%m-%d")
idx = emp.sample(2, random_state=6).index                                 # missing business key
emp.loc[idx, "EmployeeID"] = None
save(emp, "hris", "employees.csv")

# ---------------------------------------------------------------- Applicant tracking
apps = pd.read_csv(SRC / "recruitment_applications.csv", dtype=str)
apps = pd.concat([apps, apps.sample(20, random_state=7)], ignore_index=True)
save(apps, "ats", "applications.csv")
save(pd.read_csv(SRC / "recruitment_stages.csv", dtype=str), "ats", "application_stages.csv")

# ---------------------------------------------------------------- Time & attendance
ab = pd.read_csv(SRC / "absence.csv", dtype=str)
idx = ab.sample(25, random_state=8).index                                 # employees unknown to HRIS
ab.loc[idx, "EmployeeID"] = [f"E9{n:04d}" for n in range(25)]
idx = ab.sample(10, random_state=9).index                                 # zero-day spells
ab.loc[idx, "Days"] = "0"
save(ab, "time_attendance", "absence.csv")
mh = pd.read_csv(SRC / "monthly_hours.csv", dtype=str)
idx = mh.sample(5, random_state=10).index                                 # negative overtime
mh.loc[idx, "OvertimeHours"] = "-" + mh.loc[idx, "OvertimeHours"]
save(mh, "time_attendance", "monthly_hours.csv")

# ---------------------------------------------------------------- Learning system
tr = pd.read_csv(SRC / "training.csv", dtype=str)
idx = tr[tr.ExpiryDate.notna()].sample(6, random_state=11).index         # expiry before completion
tr.loc[idx, "ExpiryDate"] = (pd.to_datetime(tr.loc[idx, "CompletionDate"]) - pd.Timedelta(days=10)).dt.strftime("%Y-%m-%d")
save(tr, "learning", "training.csv")
