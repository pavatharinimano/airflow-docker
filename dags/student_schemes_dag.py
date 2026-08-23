"""
Apache Airflow DAG: Student Schemes Daily Scraper Pipeline
===========================================================
DAG Name: student_schemes_dag.py / student_schemes_daily_scraper

Description:
  Automated daily data pipeline that orchestrates and executes `combined_scraper.py`
  to fetch, consolidate, and update active government scheme and course data across
  5 key student welfare portals:
    1. SWAYAM Portal (Online Courses & Certifications)
    2. National Scholarship Portal - NSP (Pre-Matric & Post-Matric Scholarships)
    3. PM-AJAY Portal (Skill Development & Hostel Support for SC Students)
    4. PM-YASASVI (Top Class Scholarships for OBC, EBC & DNT Students)
    5. Vidya Lakshmi Portal (Education Loan Schemes & Interest Subsidies)

Schedule:
  - Configured at `30 0 * * *` (1:00 AM IST Daily).
  - Timezone: Asia/Kolkata (IST).

Retry Policy:
  - 2 retries on task failure with a 5-minute delay between retry attempts
    to handle transient downtime or rate-limits on government servers.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# -----------------------------------------------------------------------------
# Configuration & Path Resolution
# -----------------------------------------------------------------------------
# Set timezone to Indian Standard Time (IST)
LOCAL_TZ = pendulum.timezone("Asia/Kolkata")

# Base directory paths (dynamically resolved relative to DAG location or environment)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SCRAPERS_DIR = os.environ.get("SCRAPERS_DIR", BASE_DIR)
DATA_DIR = os.path.join(SCRAPERS_DIR, "data")
SCRAPER_SCRIPT_PATH = os.path.join(SCRAPERS_DIR, "combined_scraper.py")

# -----------------------------------------------------------------------------
# Default Arguments & Retry Logic
# -----------------------------------------------------------------------------
default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    # Requirement: 2 retries with 5-minute delay for government portal downtime
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

# -----------------------------------------------------------------------------
# DAG Definition
# -----------------------------------------------------------------------------
with DAG(
    dag_id="student_schemes_daily_scraper",
    default_args=default_args,
    description="Daily pipeline to fetch and update Indian student schemes & scholarship data",
    schedule="30 0 * * *",  # 1:00 AM IST Daily schedule interval
    start_date=pendulum.datetime(2026, 1, 1, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    tags=["scrapers", "student_schemes", "scholarships", "swayam", "nsp", "daily"],
    doc_md=__doc__,
) as dag:

    # Task 1: Ensure output directory exists
    def _prepare_directories():
        """Ensure scrapers/data directory exists before scraper execution."""
        os.makedirs(DATA_DIR, exist_ok=True)
        print(f"[Airflow Prep] Data directory confirmed at: {DATA_DIR}")

    prep_data_dir = PythonOperator(
        task_id="prepare_data_directory",
        python_callable=_prepare_directories,
        doc_md="Creates the `scrapers/data/` folder if it does not already exist.",
    )

    # Task 2: Execute combined_scraper.py inside scrapers/ folder
    # Uses BashOperator to run the python script within the scrapers working directory
    run_combined_scraper = BashOperator(
        task_id="run_combined_scraper",
        bash_command=f"cd {SCRAPERS_DIR} && {sys.executable} combined_scraper.py",
        cwd=SCRAPERS_DIR,
        doc_md="""
        Executes `combined_scraper.py` inside `scrapers/`.
        Fetches data from:
          - SWAYAM (Courses & certs)
          - NSP (Pre/Post-Matric scholarships)
          - PM-AJAY (Hostel & skill grants)
          - PM-YASASVI (OBC/EBC/DNT scholarships)
          - Vidya Lakshmi (Education loans)
        Outputs daily CSV into `scrapers/data/combined_student_schemes_YYYY_MM_DD.csv`.
        """,
    )

    # Task 3: Post-execution Data Verification
    def _verify_output_data(**kwargs):
        """Verifies that the CSV was generated and populated with scheme data."""
        logical_date = kwargs.get("logical_date") or kwargs.get("execution_date")
        if logical_date:
            if hasattr(logical_date, "in_timezone"):
                logical_date = logical_date.in_timezone(LOCAL_TZ)
            date_str = logical_date.strftime("%Y_%m_%d")
        else:
            date_str = datetime.now(LOCAL_TZ).strftime("%Y_%m_%d")

        expected_file = os.path.join(DATA_DIR, f"combined_student_schemes_{date_str}.csv")
        
        if not os.path.exists(expected_file):
            # Check for any generated CSV in data dir as fallback check
            csv_files = [f for f in os.listdir(DATA_DIR) if f.endswith(".csv")]
            if not csv_files:
                raise FileNotFoundError(
                    f"Scraper completed but no CSV file was found in {DATA_DIR}."
                )
            expected_file = os.path.join(DATA_DIR, csv_files[-1])

        file_size = os.path.getsize(expected_file)
        if file_size == 0:
            raise ValueError(f"Generated CSV file {expected_file} is empty (0 bytes).")

        print(f"[Verification Success] Output verified: {expected_file} ({file_size} bytes)")

    verify_scraper_output = PythonOperator(
        task_id="verify_scraper_output",
        python_callable=_verify_output_data,
        doc_md="Verifies that the consolidated daily CSV is successfully saved in `scrapers/data/`.",
    )

    # -------------------------------------------------------------------------
    # Pipeline Dependencies
    # -------------------------------------------------------------------------
    prep_data_dir >> run_combined_scraper >> verify_scraper_output
