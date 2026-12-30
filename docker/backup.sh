#!/bin/bash
# 備份 compose 裡的 YouBike 資料（不含 Airflow 的執行紀錄和 Metabase 的帳號、圖）。用法：bash docker/backup.sh 備份檔
set -euo pipefail
file="$1"
folder="$(dirname "$0")"
compose() { docker compose --file "$folder/docker-compose.yml" "$@"; }

# 不蓋掉舊的備份：剛清掉重建時手滑跑了這支，唯一一份好的備份會變成空的
if [ -e "$file" ]; then
    echo "$file 已經存在，換一個檔名" >&2
    exit 1
fi

# production_dbt 不備份：裡面的表都是 dbt 從來源表算出來的，還原之後重算就有
compose exec -T postgres pg_dump --username postgres --format custom --exclude-schema production_dbt youbike > "$file.partial"
# 整份從頭讀到尾、沒有斷掉才算數，再換成正式的檔名：備份到一半失敗時，不會留下看起來正常的壞檔
compose exec -T postgres pg_restore --file /dev/null < "$file.partial"
mv "$file.partial" "$file"
ls -lh "$file"
