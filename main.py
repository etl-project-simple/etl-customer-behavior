from etl.etl_daily import run_daily
from etl.etl_monthly import run_monthly_pipeline, get_months_from_files
from config import DATA_CLEAN_PATH

def main():
    print(">>> ETL Pipeline Started")
    run_daily()                    # handle daily
    months= get_months_from_files(DATA_CLEAN_PATH)
    
    print(f"Detected months: {months}")
    for month in months:
        run_monthly_pipeline(month)# handle monthly + report
    print(">>> ETL Pipeline Finished")

if __name__ == "__main__":
    main()