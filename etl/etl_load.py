from pyspark.sql import DataFrame

def write_parquet(df: DataFrame, path: str):
    df.write.mode("overwrite").option("header", True).parquet(path)
    print(f"[WRITE] Saved parquet → {path}")
