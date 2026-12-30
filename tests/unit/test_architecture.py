"""scripts/architecture.py：用暫存資料夾做一個假專案來測，不碰資料庫。"""
import importlib.util
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "architecture.py"
spec = importlib.util.spec_from_file_location("architecture", SCRIPT)
architecture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(architecture)

README_TEXT = (
    "# 標題\n\n## 架構\n\n"
    + architecture.START + "\n" + architecture.END + "\n\n"
    + "- 說明文字要留著\n"
)


def write(root, path, text):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def make_project(root):
    write(root, "dags/a.py", 'from airflow import DAG\nwith DAG(dag_id="a_dag", schedule="*/30 * * * *"):\n    pass\n')
    write(root, "dags/b.py", 'with DAG(dag_id="b_dag", schedule=CronTriggerTimetable("41 3 * * 1", timezone="Asia/Taipei")):\n    pass\n')
    write(root, "sql/practice/public.sql", "CREATE TABLE response (\n id int\n);")
    write(root, "sql/practice/ops.sql", "create table ops.quarantine_records (id int);\nCREATE TABLE IF NOT EXISTS ops.check_dbt_results (id int);\n")
    write(root, "dbt/models/staging/stg_x.sql", "select * from {{ source('youbike', 'response') }}\n")
    write(root, "dbt/models/intermediate/int_x.sql", 'select * from {{ref("stg_x")}}\n')
    write(root, "dbt/models/marts/mart_x.sql", "select * from {{ ref('int_x') }}\n")
    write(root, "dbt/tests/bad_rows.sql", "select * from {{ source('ops', 'quarantine_records') }}\n")
    write(root, "docker/docker-compose.yml", "services:\n  metabase:\n    image: metabase\n")
    write(root, "README.md", README_TEXT)


def test_both_schedule_styles_are_read(tmp_path):
    make_project(tmp_path)
    files = architecture.Files(tmp_path, None)
    assert architecture.find_dags(files) == [("a_dag", "*/30 * * * *"), ("b_dag", "41 3 * * 1")]


def test_table_names_drop_schema_prefix_and_if_not_exists(tmp_path):
    make_project(tmp_path)
    files = architecture.Files(tmp_path, None)
    tables = architecture.find_tables(files)
    assert tables == {"public": ["response"], "ops": ["check_dbt_results", "quarantine_records"]}


def test_ref_and_source_become_arrows(tmp_path):
    make_project(tmp_path)
    diagram = architecture.build_diagram(architecture.Files(tmp_path, None))
    assert "t_public_response --> m_stg_x" in diagram       # source 用表名對回 public 的表
    assert "m_stg_x --> m_int_x" in diagram                  # 雙引號、沒空白的 ref 也抓得到
    assert "m_int_x --> m_mart_x" in diagram
    assert "t_ops_quarantine_records -.-> dbt_tests" in diagram   # dbt/tests 讀的表畫虛線
    assert "dbt_marts --> metabase" in diagram


def test_cron_labels_are_quoted(tmp_path):
    make_project(tmp_path)
    diagram = architecture.build_diagram(architecture.Files(tmp_path, None))
    assert 'd_a_dag["a_dag<br>*/30 * * * *"]' in diagram


def test_same_input_gives_same_diagram(tmp_path):
    make_project(tmp_path)
    files = architecture.Files(tmp_path, None)
    assert architecture.build_diagram(files) == architecture.build_diagram(files)


def test_replace_keeps_text_outside_markers_and_check_matches(tmp_path):
    make_project(tmp_path)
    diagram = architecture.build_diagram(architecture.Files(tmp_path, None))
    new_readme = architecture.replace_block(README_TEXT, diagram)
    assert new_readme.startswith("# 標題\n\n## 架構\n\n" + architecture.START)
    assert new_readme.endswith(architecture.END + "\n\n- 說明文字要留著\n")
    assert architecture.current_block(new_readme) == diagram
    assert architecture.current_block(README_TEXT) != diagram   # 還沒產生過 → --check 會不一致


@pytest.mark.parametrize("readme", [
    "沒有標記\n",
    architecture.START + "\n" + architecture.START + "\n" + architecture.END + "\n",
    architecture.END + "\n" + architecture.START + "\n",
])
def test_broken_markers_raise(readme):
    with pytest.raises(ValueError):
        architecture.current_block(readme)


def test_ref_reads_the_committed_version(tmp_path):
    make_project(tmp_path)
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    subprocess.run(git + ["commit", "-q", "-m", "x"], cwd=tmp_path, check=True)
    # 工作區改排程，commit 裡的版本不受影響
    write(tmp_path, "dags/a.py", 'with DAG(dag_id="a_dag", schedule="0 * * * *"):\n    pass\n')
    committed = architecture.find_dags(architecture.Files(tmp_path, "HEAD"))
    working = architecture.find_dags(architecture.Files(tmp_path, None))
    assert ("a_dag", "*/30 * * * *") in committed
    assert ("a_dag", "0 * * * *") in working
