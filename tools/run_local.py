"""Run the Fabric notebooks locally with Spark in local mode (Parquet instead of Delta).
Usage: python tools/run_local.py <raw_folder> <warehouse_folder> [notebook ...]"""
import re, sys, os
from pathlib import Path
from pyspark.sql import SparkSession

raw, wh = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
nbs = sys.argv[3:] or sorted(str(p) for p in (Path(__file__).parent.parent / "src").glob("0*.py"))
spark = (SparkSession.builder.master("local[2]").appName("hr-local")
         .config("spark.sql.warehouse.dir", str(wh)).config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false").enableHiveSupport().getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
for nb in nbs:
    code = Path(nb).read_text()
    code = code.replace('RAW_PATH = "Files/raw"', f'RAW_PATH = "{raw}"').replace('TABLE_FORMAT = "delta"', 'TABLE_FORMAT = "parquet"')
    print(f"\n===== {Path(nb).name} =====")
    exec(compile(code, nb, "exec"), {"spark": spark, "__name__": "__main__"})
