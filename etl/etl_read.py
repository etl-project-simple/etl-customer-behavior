from pyspark.sql import SparkSession, DataFrame

def read_data(file_format: str, file_path: str, **options) -> DataFrame:
    """
    Đọc dữ liệu với Spark (json/csv/parquet).
    Tự tạo SparkSession nếu chưa có.
    """
    spark = SparkSession.builder.appName("etl_project").getOrCreate()
    reader = spark.read.format(file_format)

    if options:
        reader = reader.options(**options)

    print(f"[READ] {file_format.upper()} in {file_path}")
    return reader.load(file_path)
