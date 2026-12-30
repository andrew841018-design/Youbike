# Airflow＋dbt 的映像，版本跟正式環境一樣。build 的時候以專案根目錄為起點（docker-compose.yml 的 context: ..）
FROM apache/airflow:slim-3.3.2-python3.12

USER root
RUN mkdir /opt/youbike && chown airflow:0 /opt/youbike
USER airflow
WORKDIR /opt/youbike

# Airflow 這邊的套件
COPY docker/airflow/requirements-airflow.txt /tmp/
RUN pip install --no-cache-dir --requirement /tmp/requirements-airflow.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt

# dbt 放自己的 venv：它要的套件版本跟 Airflow 的不一樣。路徑跟專案裡一樣，DAG 不用改
COPY requirements-dbt.txt docker/airflow/constraints-dbt.txt /tmp/
RUN python -m venv .venv-dbt
RUN .venv-dbt/bin/pip install --no-cache-dir --requirement /tmp/requirements-dbt.txt --constraint /tmp/constraints-dbt.txt

# 程式最後才放：只改程式的時候，上面的套件不用重裝
COPY --chown=airflow:0 config.py ./
COPY --chown=airflow:0 src ./src
COPY --chown=airflow:0 dags ./dags
COPY --chown=airflow:0 dbt ./dbt
RUN .venv-dbt/bin/dbt deps --project-dir dbt --profiles-dir dbt

# DAG 的指令會先載入 .env，檔案不在就整個停掉。容器的連線設定由 docker-compose.yml 給，這裡放空的
RUN touch .env
