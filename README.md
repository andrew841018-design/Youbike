# 台北 YouBike 資料平台

YouBike 官方 API 只給「現在」每一站有幾台車、幾個空位，過了就查不到。這個專案每 30 分鐘存一次，再接上天氣和行事曆，用來回答一個問題：**哪一站、什麼時候、什麼情況下，會借不到車或還不了車？**

## 架構

<!-- architecture:start -->
```mermaid
flowchart LR
    subgraph airflow["Airflow 排程"]
        d_youbike_calendar_dag["youbike_calendar_dag<br>41 3 * * 1"]
        d_youbike_freshness_dag["youbike_freshness_dag<br>20,50 * * * *"]
        d_youbike_monthly_dag["youbike_monthly_dag<br>15 07 1 * *"]
        d_youbike_realtime_dag["youbike_realtime_dag<br>*/30 * * * *"]
        d_youbike_weather_dag["youbike_weather_dag<br>23 * * * *"]
    end
    subgraph s_ops["PostgreSQL ops"]
        t_ops_quarantine_records[("quarantine_records")]
    end
    subgraph s_public["PostgreSQL public"]
        t_public_calendar[("calendar")]
        t_public_calendar_day[("calendar_day")]
        t_public_raw_bytes[("raw_bytes")]
        t_public_response[("response")]
        t_public_run_status[("run_status")]
        t_public_weather[("weather")]
        t_public_weather_observation[("weather_observation")]
    end
    subgraph dbt_staging["dbt staging"]
        m_stg_calendar_day["stg_calendar_day"]
        m_stg_weather_observation["stg_weather_observation"]
        m_stg_youbike_snapshot["stg_youbike_snapshot"]
    end
    subgraph dbt_intermediate["dbt intermediate"]
        m_int_calendar_day["int_calendar_day"]
        m_int_station_hourly_availability["int_station_hourly_availability"]
        m_int_station_latest["int_station_latest"]
        m_int_station_weather_mapping["int_station_weather_mapping"]
        m_int_station_weather_nearest["int_station_weather_nearest"]
        m_int_weather_station_hourly["int_weather_station_hourly"]
    end
    subgraph dbt_marts["dbt marts"]
        m_dim_date["dim_date"]
        m_dim_station["dim_station"]
        m_mart_station_hourly["mart_station_hourly"]
        m_mart_station_hourly_youbike_merge["mart_station_hourly_youbike_merge"]
    end
    dbt_tests{{"dbt 檢查"}}
    metabase["Metabase 儀表板"]
    airflow --> s_ops
    airflow --> s_public
    t_public_calendar --> m_stg_calendar_day
    t_public_calendar_day --> m_stg_calendar_day
    m_int_calendar_day --> m_dim_date
    m_int_station_hourly_availability --> m_mart_station_hourly
    m_int_station_latest --> m_dim_station
    m_int_station_weather_mapping --> m_mart_station_hourly_youbike_merge
    m_int_station_weather_nearest --> m_int_station_weather_mapping
    m_int_weather_station_hourly --> m_mart_station_hourly_youbike_merge
    m_mart_station_hourly --> m_mart_station_hourly_youbike_merge
    t_public_response --> m_stg_youbike_snapshot
    m_stg_calendar_day --> m_int_calendar_day
    m_stg_weather_observation --> m_int_station_weather_nearest
    m_stg_weather_observation --> m_int_weather_station_hourly
    m_stg_youbike_snapshot --> m_int_station_hourly_availability
    m_stg_youbike_snapshot --> m_int_station_latest
    m_stg_youbike_snapshot --> m_int_station_weather_mapping
    m_stg_youbike_snapshot --> m_int_station_weather_nearest
    t_public_weather_observation --> m_stg_weather_observation
    m_mart_station_hourly -.-> dbt_tests
    m_stg_youbike_snapshot -.-> dbt_tests
    dbt_marts --> metabase
```
<!-- architecture:end -->

- 先把官方回的內容原封不動存下來（raw），再解析。解析失敗、規則改了，都能從 raw 重跑，不用再抓一次。
- 同一個時段重跑幾次，結果都一樣：解析後的每張表都有唯一約束，重複的不會再寫一份。
- 壞掉的列進隔離表，好的列照樣寫入；壞太多（超過 1%）就整批停下來，因為那通常是官方改了格式。
- dbt 算到一半出錯，那張表會整個退回，儀表板留著上一次的結果。
- DAG 開著的時候，每小時的數字另外會跟來源對帳，不一致的話大約一小時後會發現。

上面的圖由 `scripts/architecture.py` 從 DAG、建表 SQL、dbt model 產生，不要手改。改了這些之後跑 `python3 scripts/architecture.py` 更新圖、跟著 commit。clone 下來後跑一次 `git config core.hooksPath .githooks`，push 時圖過時會被擋下。

## 從零開始跑起來

需要 Docker Desktop（分給它至少 6 GB 記憶體）和大約 10 GB 磁碟空間。在 Apple 晶片的 Mac 上實測：整套開著用 2.6 GB 記憶體，映像和資料占 6 GB 磁碟；第一次建映像大約 15 分鐘（看網路），之後啟動 1 分鐘多。

1. 下載專案，準備密碼檔。`docker/.env` 不會進 git。

   ```bash
   git clone https://github.com/andrew841018-design/Youbike.git
   ```

   ```bash
   cd Youbike
   ```

   ```bash
   cp docker/env.example docker/.env
   ```

   裡面會放密碼，改成只有自己讀得到：

   ```bash
   chmod 600 docker/.env
   ```

   打開 `docker/.env`，照裡面的說明把每個密碼都填好。

2. 確認沒有舊的資料。下面這行沒有印出東西才是「從零開始」。

   ```bash
   docker volume ls --quiet --filter label=com.docker.compose.project=youbike
   ```

   有印出東西的話，代表這台電腦上已經有一套了。**不要刪掉它**，那裡面的即時資料補不回來。先到原本的資料夾停掉那一套（兩套用同樣的埠，不能同時開）：

   ```bash
   docker compose --file docker/docker-compose.yml down
   ```

   再回到新的資料夾，打開 `docker/.env`，把最後一行 `COMPOSE_PROJECT_NAME=youbike-clean` 前面的 `#` 拿掉。這樣兩套的資料分開放，在這個資料夾做的「還原」「全部清掉」只會動到練習的這一套。確認有生效，下面這行印出來的要是 `youbike-clean-airflow:3.3.2`，不是 `youbike-airflow:3.3.2`：

   ```bash
   docker compose --file docker/docker-compose.yml config --images
   ```

   也查一次練習的這一套有沒有上次留下的資料。有印出東西的話，先做最後的「全部清掉」：舊資料卷裡的帳號還是舊密碼，會連不上。

   ```bash
   docker volume ls --quiet --filter label=com.docker.compose.project=youbike-clean
   ```

3. 啟動。第一次要下載和安裝，會比較久。

   ```bash
   docker compose --file docker/docker-compose.yml up --build --detach
   ```

   會依序：建資料庫、帳號和表 → 建 Airflow 自己的表 → 開 Airflow 和 Metabase。

4. 看每個服務的狀態。`airflow-init` 應該是 `Exited (0)`，其他都是 `healthy`。

   ```bash
   docker compose --file docker/docker-compose.yml ps --all
   ```

   剛開始會是 `health: starting`，等幾分鐘再看一次。`postgres` 一直不健康的話，先看它的 log：

   ```bash
   docker compose --file docker/docker-compose.yml logs postgres
   ```

   - 第一次啟動、還沒抓過資料：是建表建到一半失敗，修好原因後「全部清掉」再來一次。
   - 已經有資料：**不要清**。log 寫還在復原（recovery）的話就等它做完，中途重開要從頭復原；磁碟滿了就先清出空間。好了之後再跑一次第 3 步。

5. 第一次才要做的設定：先用 dbt 把所有的表建出來（還是空的），再建儀表板。

   ```bash
   docker compose --file docker/docker-compose.yml run --rm dbt-init
   ```

   ```bash
   docker compose --file docker/docker-compose.yml run --rm dashboard-init
   ```

6. 抓一次資料，在每小時的 **:25 到 :50** 之間開始：天氣大約 :20 才有這個小時的，太早開始的話，車和天氣會抓到不同的小時，接不起來。

   DAG 一開始都是暫停的，第一次打開會馬上補跑最近的那一格。照這個順序開：天氣的表要接 YouBike 的，行事曆的表要接前面兩個的。

   在 Airflow 網頁（<http://localhost:18081>，不用登入）依序打開 `youbike_realtime_dag`、`youbike_weather_dag`、`youbike_calendar_dag` 左邊的開關，每一個都等到兩個任務變綠，再開下一個。

   **跑完把三個開關都關掉**，不關的話它會一直抓下去。不要按 Trigger：手動觸發會用「現在」當時段，存進一個沒對齊半小時的時段。

   確認 YouBike 和天氣接起來了，下面這行印出來的數字要大於 0：

   ```bash
   docker compose --file docker/docker-compose.yml exec postgres psql --username postgres --dbname youbike --command "select count(*) from production_dbt.mart_station_hourly_youbike_merge"
   ```

   是 0 的話，等下一個小時的 :25 之後，把前兩個 DAG 照順序再開一次，再跑一次第 5 步的 `dbt-init`。

7. 看儀表板：<http://localhost:13000>，帳密是 `docker/.env` 裡的 `METABASE_ADMIN_EMAIL` 和 `METABASE_ADMIN_PASSWORD`。各跑一輪之後，下雨那張圖是空的：要有連續三筆整點的天氣才算得出有沒有下雨。

8. 跑測試。用另一個資料庫 `youbike_test`，不會動到剛才抓的資料。

   ```bash
   docker compose --file docker/docker-compose.yml run --rm tests
   ```

9. 對帳：每張圖的數字，跟直接從來源表重算的比一次。要在 DAG 都關掉、沒有任務在跑的時候做，不然來源表會比圖新。重播過舊的時段的話，先跑一次第 5 步的 `dbt-init`，讓每張表都算到最新。印出「一樣（0 列）」代表那張圖還沒有資料可以比，不算對過。

   ```bash
   docker compose --file docker/docker-compose.yml run --rm dashboard-init metabase/check_dashboard.py
   ```

### 停止、備份、還原、清掉

停止（資料會留著，用第 3 步的指令再開，第 5 步不用再做）。DAG 開著的話，再開之後會繼續抓。

```bash
docker compose --file docker/docker-compose.yml down
```

備份。只含 YouBike 的資料。沒有備份的：dbt 的表（還原時會重算）、儀表板（重跑第 5 步的 `dashboard-init`）、Airflow 的執行紀錄（不能重建，但資料和 `run_status` 都在）。

```bash
bash docker/backup.sh youbike.dump
```

還原。要先做完第 3 步，整套都開著再做。會**換掉**這套環境裡現有的 YouBike 資料。三個月的資料（749 萬列）在外接硬碟上花了 24 分鐘，這段時間排程是停的：

```bash
bash docker/restore.sh youbike.dump
```

全部清掉，**資料也會刪除，救不回來**：

```bash
docker compose --file docker/docker-compose.yml down --volumes
```

## 指標定義

三張圖都看最近 28 天，時間都是台北時間，官方標為停用的站不算。SQL 在 [sql/dashboard](sql/dashboard)，對帳用的另一份在 [sql/dashboard/check](sql/dashboard/check)。

| 指標 | 定義 | 來源欄位 | 一列是什麼 | 沒有值的時候 | 多新 | 參考 SQL |
|---|---|---|---|---|---|---|
| 借不到車的小時 | 那個小時的快照裡，至少有一次可借車輛是 0 | `mart_station_hourly.min_rent_bikes` | 一站一小時 | 那個小時沒抓到資料就沒有這一列，不算進分母 | 每 30 分鐘 | [station_shortage.sql](sql/dashboard/station_shortage.sql) |
| 還不了車的小時 | 那個小時的快照裡，至少有一次可停空位是 0 | `mart_station_hourly.min_return_bikes` | 一站一小時 | 同上 | 每 30 分鐘 | [station_shortage.sql](sql/dashboard/station_shortage.sql) |
| 停用 | 那個小時官方標過停用；停用的不算進分子和分母 | `mart_station_hourly.was_closed` | 一站一小時 | — | 每 30 分鐘 | 三張圖都有用到 |
| 上班日 | 官方行事曆不放假的日子，含補班的週六 | `dim_date.is_workday` | 一天 | 行事曆沒有的日期不算 | 每週 | [shortage_by_hour.sql](sql/dashboard/shortage_by_hour.sql) |
| 那個小時有下雨 | 「今天到現在的雨量」比前一個小時多。只用來判斷有沒有下雨，不提供那個小時下了多少 | `mart_station_hourly_youbike_merge.rainfall_daily_cumulative` | 一個氣象站一小時 | 雨量計故障或中途歸零、微量雨（官方不給數字）、前後兩個小時缺一個，都不算 | 每小時 | [shortage_by_rain.sql](sql/dashboard/shortage_by_rain.sql) |
| 資料更新到 | mart 裡最新的一個小時 | `mart_station_hourly.slot_hour` | — | — | 每 30 分鐘 | [data_until.sql](sql/dashboard/data_until.sql) |

看圖要注意：

- 每 30 分鐘只看一次，兩次之間發生什麼不知道。「借不到車的小時占 30%」是指有 30% 的小時**碰到過** 0 台，不是有 30% 的時間都沒有車。
- 分母是「一站一小時」，全部的站、全部的小時都一樣重，半夜沒人借車的時段也算。
- 有些站車和空位同時是 0、官方卻沒有標停用（占 2.5%），這裡照樣算成借不到也還不了。
- 開站時間不到一半的站不列進「哪一站」那張表：只開幾個小時的站，比例很容易變成 100%。
- 這裡沒有租借量。車變少可能是被借走，也可能是被調度車載走，從快照分不出來。
- 下雨那張圖只能說兩件事一起出現，不能說是下雨造成的。

## 做了什麼、證據在哪

| 做了什麼 | 證據 |
|---|---|
| 重跑、重播不會多一份 | `tests/unit/test_youbike_load.py`、`test_weather_load.py`、`test_calendar_load.py` |
| 壞資料隔離、修好規則後能重播 | `tests/unit/test_youbike_quarantine.py`、`test_weather_load.py` |
| 寫到一半資料庫斷線，不會留下半批，重跑會補齊 | `tests/unit/test_youbike_quarantine.py` |
| dbt 失敗不會動到舊的結果 | `tests/unit/test_dbt_publish.py` |
| 資料太舊會發現（Airflow 上的新鮮度任務變紅燈） | `dags/youbike_freshness.py`、`dbt/models/staging/sources.yml` |
| 每小時的結果跟來源一致 | `dbt/tests/mart_station_hourly_reconcile_*.sql` |
| 圖上的數字跟來源一致 | `docker/metabase/check_dashboard.py` |

## 查詢變快多少

`response`（每站每次快照一列）有 749 萬列、1.2 GB，每半小時多 1,800 列。原本每一輪都把整張表讀好幾遍，現在只讀剛進來的那一小段。

| 查詢 | 改之前讀了多少 | 改之後讀了多少 | 時間 | 靠什麼 |
|---|---|---|---|---|
| 擷取：這一格寫過了沒 | 1.2 GB | 0.7 MB | 0.36 秒 → 0.01 秒以內 | `response_slot_time_index` |
| 新鮮度：最新一筆是什麼時候進來的 | 1.2 GB | 33 kB | 0.41 秒 → 0.01 秒以內 | `response_ingested_at_index` |
| mart 加上新的小時 | 1.5 GB，另外寫 2.4 GB 暫存檔 | 1.7 MB | 56 秒 → 0.03 秒（只算查詢；加上寫入，dbt 這一步是 58 秒 → 4 秒） | 先找出哪幾個小時有新資料，只重算那幾個；`response_slot_hour_index` |
| 最近兩天的對帳 | 1.5 GB，另外寫 2.7 GB 暫存檔 | 127 MB，另外寫 62 MB 暫存檔 | 42 秒 → 3 秒 | 同上 |
| 一站一小時只有一列 | 380 MB | 不用另外查 | 5 秒 → 0 | 改成 `mart_station_hourly` 的唯一索引，寫進去的時候就擋 |
| **整輪 `dbt build`** | | | **118 秒 → 8 秒**（電腦忙的時候 14 秒） | |

- 量的方法：正式資料庫的備份還原到另一個 PostgreSQL 16（預設設定，資料在外接硬碟），同一份資料先跑舊的、再跑新的，每個查詢跑三次，表裡是資料已經在記憶體裡的時間。要從硬碟讀的時候差更多：同一個新鮮度查詢，舊的第一次要 58 秒。
- 代價：三個索引各 50 MB；上線時 dbt 的表要整批重算一次，大約 3 分鐘。
- 結果沒有變：整張重建之後跟改之前逐列比，343 萬列全部一樣；再補進一批晚到的舊資料、用平常的增量跑，結果也跟從頭重算一樣。
- 比過、沒有採用的：小時那個索引改用 BRIN 只要 48 kB，剛建好時一樣快。但新寫進來的區塊要等 vacuum 才會登記，這張表大約 17 天才自動做一次，而 mart 每次要找的剛好是最新的資料：讀的量會從 5 MB 慢慢變成 233 MB。B-tree 一直是 3.5 MB，用 50 MB 換穩定。

開發過程中碰到的問題和解法：[docs/engineering_challenges_log.md](docs/engineering_challenges_log.md)。

## 沒有做的

- 沒有部署到雲端，全部在一台電腦上跑；電腦關機的那段時間，YouBike 的資料就補不回來。
- 沒有預測，也沒有即時（秒級）資料。
- 天氣用最近的氣象站，全部的站只對到 18 個（`int_station_weather_mapping`），站跟站之間的差別看不出來。
- 容器版的 Airflow 不用登入：埠只開給這台電腦，但這台電腦上任何程式都能開關 DAG、刪執行紀錄。
- 容器的程序結束會自己重開；程序還在、只是卡住，不會自己重開，要自己看第 4 步那行有沒有 `unhealthy`。
- Metabase 會把資料庫連線的密碼存在它自己的資料庫裡，沒有加密。這組帳號只能讀 marts，埠也只開給這台電腦。
