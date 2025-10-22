from pyspark.sql import SparkSession, functions as F
from config import DATA_CLEAN_PATH, DATA_MONTHLY_PATH
import os, calendar

def get_months_from_files(raw_path: str):
    """
    Lấy danh sách tháng (YYYYMM) từ thư mục daily parquet
    (etl_date=YYYYMMDD). Chỉ lấy folder hợp lệ 8 ký tự số.
    """
    months = set()
    for fn in os.listdir(raw_path):
        if fn.startswith("etl_date="):
            date_str = fn.replace("etl_date=", "")  # ví dụ: 20220401
            if date_str.isdigit() and len(date_str) == 8:
                months.add(date_str[:6])
    return sorted(months)

def get_month_days(month: str):
    """Tính số ngày trong tháng (28/29/30/31)."""
    year, m = int(month[:4]), int(month[4:])
    return calendar.monthrange(year, m)[1]

def run_monthly_pipeline(month: str):
    spark = SparkSession.builder.appName("etl_monthly_pipeline").getOrCreate()
    total_days = get_month_days(month)

    print(f"\n=== Running monthly pipeline cho {month} ({total_days} ngày) ===")

    # 1. Đọc toàn bộ daily parquet trong tháng
    df_daily = spark.read.parquet(f"{DATA_CLEAN_PATH}/etl_date={month}*")
    duration_cols = [c for c in df_daily.columns if c not in ["Contract", "Date"]]

    # 2. Monthly Aggregation (sum theo Contract)
    df_monthly = df_daily.groupBy("Contract").agg(*[F.sum(c).alias(c) for c in duration_cols])

    # 3. Most_Watch: thể loại có Duration lớn nhất
    if len(duration_cols) >= 2:
        max_expr = F.greatest(*[F.col(c) for c in duration_cols])
    else:
        max_expr = F.col(duration_cols[0])

    df_monthly = (
        df_monthly.withColumn(
            "Most_Watch",
            F.when(F.col("TVDuration") == max_expr, "TV")
             .when(F.col("MovieDuration") == max_expr, "Movie")
             .when(F.col("RelaxDuration") == max_expr, "Relax")
             .when(F.col("ChildDuration") == max_expr, "Child")
             .when(F.col("SportDuration") == max_expr, "Sport")
             .otherwise("Unknown")
        )
    )

    # 4. Customer_Taste: concat các loại > 0
    df_monthly = df_monthly.withColumn(
        "Customer_Taste",
        F.concat_ws("-",
            *[F.when(F.col(c) > 0, F.lit(c.replace("Duration", ""))) for c in duration_cols]
        )
    )

    # 5. Activeness: % ngày active trong tháng
    df_active = (
        df_daily.groupBy("Contract")
          .agg(F.countDistinct("Date").alias("ActiveDays"))
          .withColumn("Activeness", (F.col("ActiveDays") / total_days * 100).cast("int"))
          .withColumn("ActiveLevel",
              F.when(F.col("Activeness") >= 70, "High")
               .when(F.col("Activeness") >= 30, "Normal")
               .otherwise("Low")
          )
    )

    # 6. EngagementType: phân loại dựa trên tổng Duration
    df_monthly = df_monthly.withColumn("TotalDuration", sum([F.col(c) for c in duration_cols]))
    df_monthly = df_monthly.withColumn(
        "EngagementType",
        F.when(F.col("TotalDuration") < 360, "Low engagement")
         .when(F.col("TotalDuration") < 1080, "Normal engagement")
         .otherwise("High engagement")
    )

    # 7. Join với Activeness
    df_report = df_monthly.join(df_active, "Contract")

    
    # 9. Chọn cột output theo yêu cầu
    df_output = df_report.select(
        "Contract", "Most_Watch", "Customer_Taste", "Activeness",
        "EngagementType"
    )

    # 10. Lưu kết quả
    out_path = f"{DATA_MONTHLY_PATH}/etl_monthly_report/{month}"
    df_output.write.mode("overwrite").parquet(out_path)

    print(f"[MONTHLY] Saved report {month} → {out_path}")

if __name__ == "__main__":
    months = get_months_from_files("./data-output/daily")
    print(f"Phát hiện các tháng: {months}")
    for month in months:
        run_monthly_pipeline(month)
