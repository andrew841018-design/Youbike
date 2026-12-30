#!/bin/bash
# 把備份還原進 compose。會換掉 compose 裡現有的 YouBike 資料。用法：bash docker/restore.sh 備份檔
set -euo pipefail
file="$1"
folder="$(dirname "$0")"
compose() { docker compose --file "$folder/docker-compose.yml" "$@"; }

# 1. 整份備份先從頭讀到尾：檔名打錯、檔案斷掉，就在這裡停，什麼都還沒動
compose exec -T postgres pg_restore --file /dev/null < "$file"

# 還沒做完就停下來（失敗或按 Ctrl-C）時，印出現在的狀況和怎麼接著做
start_again="docker compose --file $folder/docker-compose.yml up --detach airflow-scheduler"
advice="資料還是原本的，只有排程停著。要開回來：$start_again"
print_advice() {
    if [ -n "$advice" ]; then
        echo "還原沒有做完。$advice" >&2
    fi
}
trap print_advice EXIT

# 2. 停掉會寫資料的
compose stop airflow-scheduler

# 3. 清空和還原放在同一個 transaction：中途失敗就整個退回，原本的資料還在。restart identity 讓流水號也一起退回
# 從這裡開始停下來，分不出資料換了沒，所以一律重跑。資料換了、dbt 沒重算就開排程的話，
# 平常那種只算新資料的 dbt 不會補舊的，圖會一直少資料
rebuild="docker compose --file $folder/docker-compose.yml run --rm dbt-init run --full-refresh --select \"*\" --target production --project-dir dbt --profiles-dir dbt"
advice="資料可能已經換掉了，先不要開排程。重跑一次這支 restore.sh；磁碟滿了的話要先清出空間。
一直失敗、想先用現在的資料的話，不管資料換了沒，照這兩步做都對：
1. 重算 dbt 的表：$rebuild
2. 上面那行成功之後，再開排程：$start_again
第 1 步也一直失敗的話，還是先開排程：停著的時候漏抓的即時資料補不回來，圖少掉的部分等第 1 步成功就會補齊"
# 2026-12-29 之前的備份還有 ops.alert_events（已經拿掉的通知表）的資料，新的資料庫沒有這張表，還原會整批失敗：
# 那種備份要先在 youbike 庫建一張同名的空表（照備份裡的欄位）再還原，或改用 pg_restore -l 列出內容、拿掉那一行後用 -L 還原
# 2026-12-30 晚上拿掉檢查紀錄表之前的備份，還有 ops.check_results 或 ops.check_dbt_results 的資料，這張表已經不存在，還原也會整批失敗：
# 用 pg_restore -l 列出內容、拿掉那一行後用 -L 還原（跟上面 ops.alert_events 的做法一樣）
{
    echo "begin;"
    echo "truncate raw_bytes, response, run_status, weather, weather_observation, calendar, calendar_day,"
    echo "         ops.quarantine_records restart identity;"
    compose exec -T postgres pg_restore --data-only --disable-triggers --file - < "$file"
    echo "commit;"
    echo "analyze;"
} | compose exec -T postgres psql --username postgres --dbname youbike --quiet --output /dev/null --set ON_ERROR_STOP=1

# 4. dbt 的表整批重算，再把排程開回來
compose run --rm dbt-init run --full-refresh --select "*" --target production --project-dir dbt --profiles-dir dbt
advice="資料都還原好了，只差開排程：$start_again"
compose up --detach airflow-scheduler
advice=""
