import os
from pyspark.sql import SparkSession, functions as F
from etl.etl_read import read_data
from etl.etl_load import write_parquet
from etl.etl_transform import transform, pivot
from config import DATA_RAW_PATH, DATA_CLEAN_PATH

def run_daily():
    """
    ETL daily:
    - Đọc JSON raw
    - Transform + Pivot (schema chuẩn 5 loại)
    - Lưu parquet partition theo ngày
    """
    spark = SparkSession.builder.appName("etl_daily").getOrCreate()

    for fn in os.listdir(DATA_RAW_PATH):
        if fn.endswith(".json") and fn[:8].isdigit():
            etl_date = fn.replace(".json", "")  # YYYYMMDD
            print(f"\n=== Processing daily file {etl_date} ===")

            # 1. Đọc JSON raw
            df_raw = read_data("json", os.path.join(DATA_RAW_PATH, fn), multiLine=False)

            # 2. Transform
            df_clean = transform(df_raw, etl_date)
            
            df_clean.groupBy("Contract").count().show(50, truncate=False)
            df_clean.select("Contract", "AppName", "Type").distinct().show(50, truncate=False)

            # 3. Pivot (ép schema 5 loại)
            df_pivot = pivot(df_clean).withColumn("Date", F.lit(etl_date))

            # 4. Lưu parquet
            output_path = f"{DATA_CLEAN_PATH}/etl_date={etl_date}"
            write_parquet(df_pivot, output_path)

if __name__ == "__main__":
    run_daily()
    print("\n>>> ETL Daily Pipeline Finished")

