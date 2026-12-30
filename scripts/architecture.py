"""從程式產生 README 的架構圖（Mermaid）。

讀的東西：
- dags/*.py：每個 DAG 的 dag_id 和排程
- sql/practice/public.sql、ops.sql：建了哪些表
- dbt/models/<層>/*.sql：每個 model 用了哪些 ref()、source()，畫成箭頭
- dbt/tests/*.sql：dbt 檢查讀了哪些表，畫成虛線
- docker/docker-compose.yml：有 metabase 服務就畫 Metabase

用法：
    python3 scripts/architecture.py               # 重新產生，寫回 README.md
    python3 scripts/architecture.py --check       # 只比對，README 的圖過時就 exit 1
    python3 scripts/architecture.py --check --ref <commit>   # 比對某個 commit 裡的檔（pre-push 用）
"""
import argparse
import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
README = "README.md"
START = "<!-- architecture:start -->"
END = "<!-- architecture:end -->"
TABLE_FILES = ["sql/practice/public.sql", "sql/practice/ops.sql"]
DBT_LAYERS = ["staging", "intermediate", "marts"]

# create table [if not exists] [schema.]名稱
CREATE_TABLE = re.compile(r"create\s+table\s+(?:if\s+not\s+exists\s+)?(?:(\w+)\.)?(\w+)", re.IGNORECASE)
# {{ ref('x') }}、{{ source('a', 'b') }}：引號單雙都可，可以有空白
REF = re.compile(r"""ref\(\s*['"](\w+)['"]\s*\)""")
SOURCE = re.compile(r"""source\(\s*['"]\w+['"]\s*,\s*['"](\w+)['"]\s*\)""")


class Files:
    """讀專案檔案。ref 是 None 就讀工作區，否則讀那個 commit 裡的版本。"""

    def __init__(self, root, ref):
        self.root = root
        self.ref = ref

    def read(self, path):
        if self.ref is None:
            return (self.root / path).read_text(encoding="utf-8")
        result = subprocess.run(
            ["git", "show", f"{self.ref}:{path}"],
            cwd=self.root, capture_output=True, text=True, check=True,
        )
        return result.stdout

    def exists(self, path):
        if self.ref is None:
            return (self.root / path).exists()
        result = subprocess.run(
            ["git", "cat-file", "-e", f"{self.ref}:{path}"],
            cwd=self.root, capture_output=True,
        )
        return result.returncode == 0

    def list_sql_or_py(self, folder, suffix):
        """folder 底下（不含子資料夾）副檔名是 suffix 的檔，回傳排序好的路徑。"""
        if self.ref is None:
            names = []
            for path in (self.root / folder).glob(f"*{suffix}"):
                names.append(f"{folder}/{path.name}")
            return sorted(names)
        result = subprocess.run(
            ["git", "ls-tree", "--name-only", f"{self.ref}:{folder}"],
            cwd=self.root, capture_output=True, text=True,
        )
        if result.returncode != 0:
            return []
        names = []
        for name in result.stdout.splitlines():
            if name.endswith(suffix):
                names.append(f"{folder}/{name}")
        return sorted(names)


def schedule_text(node):
    """DAG(schedule=...) 的值：字串就用字串；CronTriggerTimetable("...") 取第一個參數。"""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Call) and node.args:
        first = node.args[0]
        if isinstance(first, ast.Constant) and isinstance(first.value, str):
            return first.value
    return "?"


def find_dags(files):
    """回傳 [(dag_id, 排程)]。"""
    dags = []
    for path in files.list_sql_or_py("dags", ".py"):
        tree = ast.parse(files.read(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            keywords = {}
            for keyword in node.keywords:
                keywords[keyword.arg] = keyword.value
            if "dag_id" not in keywords:
                continue
            dag_id_node = keywords["dag_id"]
            if not isinstance(dag_id_node, ast.Constant):
                continue
            schedule = "?"
            if "schedule" in keywords:
                schedule = schedule_text(keywords["schedule"])
            dags.append((dag_id_node.value, schedule))
    return sorted(dags)


def find_tables(files):
    """回傳 {schema: [表名]}。沒寫 schema 的表算 public。"""
    tables = {}
    for path in TABLE_FILES:
        if not files.exists(path):
            continue
        for match in CREATE_TABLE.finditer(files.read(path)):
            schema = match.group(1)
            if schema is None:
                schema = "public"
            schema = schema.lower()
            name = match.group(2).lower()
            if schema not in tables:
                tables[schema] = []
            tables[schema].append(name)
    for schema in tables:
        tables[schema] = sorted(tables[schema])
    return tables


def find_models(files):
    """回傳 {層: [model 名]} 和箭頭 [(從, 到)]。source 用表名對到上面的表。"""
    models = {}
    edges = set()
    for layer in DBT_LAYERS:
        models[layer] = []
        for path in files.list_sql_or_py(f"dbt/models/{layer}", ".sql"):
            name = Path(path).stem
            models[layer].append(name)
            text = files.read(path)
            for used in REF.findall(text):
                edges.add((used, name))
            for table in SOURCE.findall(text):
                edges.add((table, name))
        models[layer] = sorted(models[layer])
    return models, sorted(edges)


def find_test_reads(files):
    """dbt/tests 讀了哪些 model 或表（ref、source 都算）。"""
    used = set()
    for path in files.list_sql_or_py("dbt/tests", ".sql"):
        text = files.read(path)
        for name in REF.findall(text):
            used.add(name)
        for name in SOURCE.findall(text):
            used.add(name)
    return sorted(used)


def has_metabase(files):
    path = "docker/docker-compose.yml"
    if not files.exists(path):
        return False
    return re.search(r"^\s{2}metabase:\s*$", files.read(path), re.MULTILINE) is not None


def label(text):
    """Mermaid 節點文字：一律加引號，裡面的雙引號換掉，cron 的 * / , 才不會壞。"""
    return '"' + text.replace('"', "#quot;") + '"'


def table_id(schema, name):
    return f"t_{schema}_{name}"


def build_diagram(files):
    dags = find_dags(files)
    tables = find_tables(files)
    models, edges = find_models(files)
    test_reads = find_test_reads(files)

    # 表名 → 節點 id（source 只給表名，用它對回去）
    node_of_table = {}
    for schema in sorted(tables):
        for name in tables[schema]:
            node_of_table[name] = table_id(schema, name)

    def node_id(name):
        if name in node_of_table:
            return node_of_table[name]
        return f"m_{name}"

    lines = ["```mermaid", "flowchart LR"]

    lines.append("    subgraph airflow[\"Airflow 排程\"]")
    for dag_id, schedule in dags:
        lines.append(f"        d_{dag_id}[{label(dag_id + '<br>' + schedule)}]")
    lines.append("    end")

    for schema in sorted(tables):
        lines.append(f"    subgraph s_{schema}[\"PostgreSQL {schema}\"]")
        for name in tables[schema]:
            lines.append(f"        {table_id(schema, name)}[({label(name)})]")
        lines.append("    end")

    for layer in DBT_LAYERS:
        if not models[layer]:
            continue
        lines.append(f"    subgraph dbt_{layer}[\"dbt {layer}\"]")
        for name in models[layer]:
            lines.append(f"        m_{name}[{label(name)}]")
        lines.append("    end")

    if test_reads:
        lines.append("    dbt_tests{{\"dbt 檢查\"}}")
    if has_metabase(files):
        lines.append("    metabase[\"Metabase 儀表板\"]")

    # 固定的箭頭：Airflow 寫進資料庫
    for schema in sorted(tables):
        lines.append(f"    airflow --> s_{schema}")
    # 從 dbt 檔案抓到的箭頭
    for source_name, target_name in edges:
        lines.append(f"    {node_id(source_name)} --> {node_id(target_name)}")
    for name in test_reads:
        lines.append(f"    {node_id(name)} -.-> dbt_tests")
    if has_metabase(files) and models["marts"]:
        lines.append("    dbt_marts --> metabase")

    lines.append("```")
    return "\n".join(lines) + "\n"


def current_block(readme):
    """README 裡標記之間的內容；標記缺少、重複或順序錯就丟錯。"""
    if readme.count(START) != 1 or readme.count(END) != 1:
        raise ValueError(f"README 裡要剛好各有一個 {START} 和 {END}")
    start = readme.index(START) + len(START)
    end = readme.index(END)
    if end < start:
        raise ValueError(f"{END} 在 {START} 前面")
    return readme[start:end].strip("\n") + "\n"


def replace_block(readme, diagram):
    start = readme.index(START) + len(START)
    end = readme.index(END)
    return readme[:start] + "\n" + diagram + readme[end:]


def main():
    parser = argparse.ArgumentParser(description="產生 README 的架構圖")
    parser.add_argument("--check", action="store_true", help="只比對，不寫檔；過時就 exit 1")
    parser.add_argument("--ref", help="讀這個 commit 裡的檔（只能跟 --check 一起用）")
    args = parser.parse_args()
    if args.ref is not None and not args.check:
        parser.error("--ref 只能跟 --check 一起用")

    files = Files(ROOT, args.ref)
    readme = files.read(README)
    diagram = build_diagram(files)

    if args.check:
        if current_block(readme) == diagram:
            return 0
        print("README 的架構圖跟程式對不上，請跑：python3 scripts/architecture.py，再把 README.md 一起 commit")
        return 1

    new_readme = replace_block(readme, diagram)
    if new_readme != readme:
        (ROOT / README).write_text(new_readme, encoding="utf-8")
        print("README 的架構圖已更新")
    else:
        print("README 的架構圖已經是最新的")
    return 0


if __name__ == "__main__":
    sys.exit(main())
