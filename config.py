from datetime import date

# === PATH cấu hình ===
DATA_RAW_PATH = "./json/Filejson"        # dữ liệu gốc JSON
DATA_CLEAN_PATH = "./data-output/daily"  # parquet daily
DATA_MONTHLY_PATH = "./data-output/monthly"  # parquet monthly + report


REPORT_DATE = date.today()

# === Tham số báo cáo ===
GROUP_THRESHOLDS = {"low": 36000, "medium": 108000}