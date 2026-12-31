from datetime import datetime as DateTime,timezone
from airflow.sdk import DAG,CronTriggerTimetable
import sys
from pathlib import Path
youbike_root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(youbike_root))

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import RetryPolicy, RetryDecision
from src.extract.office_calendar import ingest_calendar
import requests
class Retry_Policy(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        if isinstance(exception, requests.Timeout) or isinstance(exception, requests.ConnectionError):
            return RetryDecision.retry()
        if isinstance(exception, requests.HTTPError):
            if exception.response is not None:
                HttpError = exception.response.status_code
                if (HttpError >= 500 and HttpError < 600) or HttpError == 429:
                    return RetryDecision.retry()
        return RetryDecision.fail()
with DAG(
    dag_id="youbike_calendar_dag",
    schedule=CronTriggerTimetable("41 3 * * 1", timezone="Asia/Taipei"),
    start_date=DateTime(2023, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
) as dag:
    fetch = PythonOperator(
        task_id="scrape_calendar",
        python_callable=ingest_calendar,
        retries=4,
        op_kwargs={"year": "{{data_interval_end}}", "retry_count": "{{ti.try_number-1}}"},## 先傳完整日期，function那邊再轉成整數年份
        retry_delay=60,  # Retry after 60 seconds
        retry_exponential_backoff=True,  # Exponential backoff for retries
        max_retry_delay=600,  # Maximum retry delay of 10 minutes
        retry_policy=Retry_Policy(),
    )
    build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"set -a; . {youbike_root}/.env; set +a; "
            f"{youbike_root}/.venv-dbt/bin/dbt build --select tag:calendar --target production "
            f"--project-dir {youbike_root}/dbt --profiles-dir {youbike_root}/dbt"
        )
    )
    fetch >> build
