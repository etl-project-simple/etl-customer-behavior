from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from datetime import timedelta, datetime


def get_range_dates(from_date_str: str, to_date_str: str):
    """
    Tạo danh sách ngày từ from_date đến to_date (YYYYMMDD).
    """
    from_date = datetime.strptime(from_date_str, "%Y%m%d").date()
    to_date = datetime.strptime(to_date_str, "%Y%m%d").date()
    return [from_date + timedelta(days=i) for i in range((to_date - from_date).days + 1)]


def transform(df: DataFrame, etl_date: str) -> DataFrame:
    """
    Transform JSON raw:
    - Chọn cột cần thiết
    - Chuẩn hóa AppName -> UPPER
    - Map AppName -> Type (TV, Movie, Relax, Child, Sport, Other)
    - Loại bỏ Contract invalid
    """
    # B1: Chọn cột cần dùng
    df = df.select(
        F.col("_source.Contract").alias("Contract"),
        F.col("_source.AppName").alias("AppName"),
        F.col("_source.TotalDuration").alias("TotalDuration")
    )

    # B2: Làm sạch Contract
    df = df.withColumn("Contract", F.trim(F.col("Contract")))

    # B3: Lọc bỏ Contract invalid
    df = df.filter((F.col("Contract") != "0") & (F.col("Contract") != ""))

    # B4: Làm sạch TotalDuration
    df = df.withColumn(
        "TotalDuration",
        F.when(F.col("TotalDuration") < 0, None).otherwise(F.col("TotalDuration"))
    )

    # B5: Normalize AppName -> UPPER để tránh mismatch
    df = df.withColumn("AppName", F.upper(F.col("AppName")))

    # B6: Map AppName -> Type
    df = df.withColumn(
        "Type",
        F.when(F.col("AppName").isin("CHANNEL", "KPLUS"), "TV")
         .when(F.col("AppName").isin(
             "VOD", "FIMS", "FIMS_RES",
             "BHD", "BHD_RES", "VOD_RES",
             "DSHD", "DANET"
         ), "Movie")
         .when(F.col("AppName") == "RELAX", "Relax")
         .when(F.col("AppName") == "CHILD", "Child")
         .when(F.col("AppName") == "SPORT", "Sport")
         .otherwise("Other")  # Giữ lại để không mất Contract
    )

    return df


def pivot(df: DataFrame) -> DataFrame:
    """
    Pivot dữ liệu để ép schema đủ 6 loại Duration:
    TV, Movie, Relax, Child, Sport, Other
    """
    # B1: Pivot với danh sách type cố định
    df_pivot = (
        df.groupBy("Contract")
          .pivot("Type", ["TV", "Movie", "Relax", "Child", "Sport", "Other"])
          .sum("TotalDuration")
    )

    # B2: Fill null -> 0
    df_pivot = df_pivot.fillna(0, subset=["TV", "Movie", "Relax", "Child", "Sport", "Other"])

    # B3: Đảm bảo đủ cột nếu Spark không tạo ra
    for col_name in ["TV", "Movie", "Relax", "Child", "Sport", "Other"]:
        if col_name not in df_pivot.columns:
            df_pivot = df_pivot.withColumn(col_name, F.lit(0))

    # B4: Rename cột cho chuẩn schema
    df_pivot = (
        df_pivot
          .withColumnRenamed("TV", "TVDuration")
          .withColumnRenamed("Movie", "MovieDuration")
          .withColumnRenamed("Relax", "RelaxDuration")
          .withColumnRenamed("Child", "ChildDuration")
          .withColumnRenamed("Sport", "SportDuration")
          .withColumnRenamed("Other", "OtherDuration")
    )

    return df_pivot
