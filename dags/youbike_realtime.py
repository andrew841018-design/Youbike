from datetime import datetime as DateTime,timezone
from airflow.sdk import DAG
import sys
from pathlib import Path
youbike_root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(youbike_root))

from src.extract.youbike import extract_youbike
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import RetryPolicy, RetryDecision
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
    dag_id="youbike_realtime_dag",
    schedule="*/30 * * * *",
    start_date=DateTime(2023, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=4,  # 前一輪的 dbt 還沒跑完，下一格擷取也能開始：即時資料過了 30 分鐘就抓不到
) as dag:
    fetch = PythonOperator(
        task_id="scrape_youbike_realtime",
        python_callable=extract_youbike,  # Replace with actual scraping logic
        op_kwargs={
            "retry_count":"{{ti.try_number-1}}",
            "slot_time": "{{ data_interval_end }}",
        },
        priority_weight=10,  # 執行名額滿的時候先跑擷取：新鮮度那三支串在一起，預設的優先序會比擷取高
        retries=4,
        retry_delay=60,  # Retry after 60 seconds
        retry_exponential_backoff=True,  # Exponential backoff for retries
        max_retry_delay=600,  # Maximum retry delay of 10 minutes
        retry_policy=Retry_Policy(),
    )
    build = BashOperator(
        task_id="dbt_build",
        max_active_tis_per_dag=1,  # dbt 一次只跑一個，其他輪的排隊等
        bash_command=(
            f"set -a; . {youbike_root}/.env; set +a; "
            f"{youbike_root}/.venv-dbt/bin/dbt build --target production "
            f"--project-dir {youbike_root}/dbt --profiles-dir {youbike_root}/dbt"
        )
    )
    fetch >> build