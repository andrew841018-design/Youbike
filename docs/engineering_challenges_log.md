# YouBike 工程筆記

歷史紀錄（2026-09-23）：新專案設計起點，當時尚無實作驗收。最新進度見 [project_state.md](project_state.md)；以下依 Andrew 授權累積具體問題與重點，不把筆記交付算成閉卷掌握。

整理說明（2026-11-13）：Andrew 要求把重複的概念整合。筆記改成依主題分組：每個主題開頭的「主題重點」整合了各則的結論；原本各則保留在主題底下（含日期、範例和核對依據），重複的段落改成指向主題重點或相關小節。新的筆記照主題放進對應的段落。

整理說明（2026-11-23）：同一個問題分散在幾則的，合併成一則：標題用最早的日期，併進來的那幾則在小標題標「（日期 補）」，原本的小節降一級；完全重複的句子刪掉，改成指向保留的那一處。

整理說明（2026-12-04）：Andrew 要求把對話重點寫進筆記、去掉重複。12/03「watermark 已經是最新時」併進 11/17「incremental 怎麼運作」那則；12/04「view、table、incremental 怎麼選」併進 11/12「view 和 table 差在哪」那則，兩張比較表合成一張；放錯節的條目搬回對應的節（11/26 三則 Pydantic 到第 6 節、11/27 fixture scope 到第 3 節，`id`／`raw_id` 與 `ON CONFLICT` 兩則到新的第 10 節）。新概念能補進原本那則的就補（小標題標「12-04 補」），找不到對應的才開新的一則。

整理說明（2026-12-17）：Andrew 要求寫入 quarantine.py 的筆記並統整。新增第 11 節「壞列隔離」；同一則裡的 Python 寫法（dict 收集、`.items()`、`join`）搬到第 2 節自成一則；第 6 節 11/26「少了必填欄位整份失敗」與 12/14 schema drift 兩處已不是現況，主題重點和各則開頭補上現況（12-17 補），原文保留當時紀錄；第 10 節主題重點補上和 quarantine 的關係。

## 目錄

- 1. 環境設定與 import
- 2. Python 語法
- 3. pytest：fixture、收尾與 HTTP 失敗測試
- 4. 受控時鐘
- 5. Airflow 重試與排程對帳
- 6. Pydantic 來源模型
- 7. dbt
- 8. SQL：window function
- 9. SQL：join 與時間對齊
- 10. SQL：寫入、key 與版本
- 11. 壞列隔離（quarantine）
- 12. 串流與 Kafka 觀念

## 1. 環境設定與 import

### 主題重點

- `monkeypatch.setenv` 只負責設定環境變數；`NO_PROXY` 是逗號分隔的免代理名單，Requests 讀到後對名單內的目的地直接連線，本機測試伺服器就靠它不走代理。
- `from config import ...` 找不找得到，看程式怎麼啟動：在 `Youbike` 根目錄用 `-m` 啟動，`sys.path` 第一個就是根目錄；用檔案路徑跑時，第一個是那個檔案所在的資料夾。
- 引用路徑一律從根目錄寫起（`from src.source_id import Source`）；兩個檔案不要在最上面互相 `from ... import` 對方。
- 撞名也可能反過來：自己的檔名跟 Python 內建模組同名（例如 `calendar.py`），用檔案路徑跑時會蓋掉內建的那個，`import requests` 就失敗；檔名要避開內建模組（2026-12-04）。
- 連線字串有兩種格式：SQLAlchemy／Airflow 用 `postgresql+psycopg2://…`，psycopg（libpq）只認 `postgresql://…`；給錯格式時，錯誤訊息會把整串連同密碼印出來，所以只印例外的類別名稱（2026-12-04）。

### 2026-09-26：setenv、NO_PROXY 與 Requests 的分工

#### 一句話重點

`NO_PROXY` 的用途像一份「免代理名單」：實際儲存的是逗號分隔的字串，Requests 讀取後，會對符合名單的目的地略過代理、直接連線。

#### setenv 始終只負責設定值

目前測試中的兩行：

```python
monkeypatch.setenv("YOUBIKE_DATABASE_URL", test_dsn)
monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
```

兩次都是設定環境變數；已存在就覆寫，不存在就建立。`setenv()` 不會因為名稱是 `NO_PROXY` 而改變功能，也不會發出任何連線。

| 環境變數名稱 | 存入的值 | 誰讀取、如何使用 |
|---|---|---|
| `YOUBIKE_DATABASE_URL` | `test_dsn` 的字串值 | 產品程式讀出後交给 `psycopg.connect()`，作為資料庫連線設定 |
| `NO_PROXY` | 字串 `"127.0.0.1,localhost"` | Requests 內部讀取，解讀成免代理地址清單 |

#### 為什麼沒有程式去「連 NO_PROXY」？

`NO_PROXY` 是設定的名稱，並非主機名稱。產品程式不用自己寫讀取它的邏輯，Requests 套件內部已經會做。

```text
1. setenv 設好 NO_PROXY = "127.0.0.1,localhost"
2. extract_youbike(url="http://127.0.0.1:8000/") 指定真正目的地
3. 函式內的 requests.get(url) 準備發送 HTTP 請求
4. Requests 讀取免代理設定，發現目的地 127.0.0.1 符合清單
5. 直接連本機 8000 port，略過代理
```

即使 URL 已指定本機，Requests 仍可能受到環境中的代理設定影響。這行是為了避免本機故障測試被代理干擾；若原本就沒有代理，直接連本機即可，這行不會帶來額外效果。

#### 三個容易混淆的地方

- **像清單，但不是 Python `list`**：環境變數存的是字串 `"127.0.0.1,localhost"`；Requests 再依逗號拆開使用。這是兩個地址，不是一個名叫 `127.0.0.1,localhost` 的主機。
- **覆寫，不是追加**：這個 `setenv()` 呼叫把整個值設成指定字串，不會自動保留舊名單再加入兩個地址。
- **設定暫時生效**：pytest 的 `monkeypatch` fixture 結束時會還原原值；原本不存在就移除。它不會修改 `.env`，也沒有模擬 HTTP 回應或逾時。

本機 Requests 實作補充：若小寫 `no_proxy` 已有非空值，會優先於大寫 `NO_PROXY`。因此不能把「只設定大寫」理解成一定覆蓋所有代理設定。

對照位置：[正式測試的環境設定](../tests/unit/test_youbike_extract.py)、本機 Requests 的 `utils.should_bypass_proxies()` 與 pytest 的 `MonkeyPatch.setenv()`／fixture 清理行為。本次為概念筆記，不新增驗收項目。

### 2026-11-08：from config import 為什麼有時找得到、有時找不到

問題：任何位置都能只靠 `from config import get_env_variable` 拿到 function 嗎？為什麼好像 `src` 底下可以，其他資料夾不行？

結論：**找不找得到，看的是程式怎麼啟動，不是寫 import 的檔案放在哪個資料夾。** Python 啟動時會建一份搜尋清單 `sys.path`，整個程式共用這一份；`from config import ...` 就照這份清單找 `config.py`。在 `Youbike` 根目錄用 `-m` 啟動，清單第一個就是根目錄，任何資料夾裡的檔案都找得到根目錄的 `config.py`。`src` 沒有特別。

#### 清單第一個資料夾怎麼決定

| 啟動方式 | `sys.path[0]` |
|---|---|
| `python 資料夾/檔案.py` | 那個檔案所在的資料夾 |
| `python -m 模組名` | 目前所在的資料夾 |
| Airflow 跑 DAG | DAG 自己插進去的 `Youbike` 根目錄（`dags/youbike_realtime.py` 第 5–6 行） |

#### 範例 1：同一個檔案，換啟動方式結果就不同

`helper.py` 放在根目錄，內容是 `def hello(): return "found helper"`。

```python
# pkg/run.py
import sys
print("sys.path[0] =", repr(sys.path[0]))
from helper import hello
print(hello())
```

```python
# pkg/run_insert.py
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from helper import hello
print(hello())
```

```text
-- 1 by path, from root
    from helper import hello
ModuleNotFoundError: No module named 'helper'
-- 2 with -m, from root
sys.path[0] = '<root>'
found helper
-- 3 insert root first, from /tmp
found helper
```

- **跑法 1（在根目錄執行 `python pkg/run.py`）：** 用檔案路徑跑，清單第一個是 `pkg/`，找不到上一層的 `helper.py`。
- **跑法 2（在根目錄執行 `python -m pkg.run`）：** 清單第一個是目前所在的根目錄，找得到。
- **跑法 3（在 `/tmp` 執行 `run_insert.py`）：** DAG 的做法。`parents[1]` 是檔案往上兩層，也就是根目錄；先插進清單，從哪裡跑都找得到。

#### 範例 2：不同資料夾的檔案都找得到

`tools/a.py` 和 `reports/deep/b.py` 內容一樣：先印出自己所在的資料夾和 `sys.path[0]`，再 `from helper import hello`。四次都在根目錄執行：

```text
-- python -m tools.a
file folder: tools | sys.path[0]: '<root>'
found helper
-- python -m reports.deep.b
file folder: reports/deep | sys.path[0]: '<root>'
found helper
-- python tools/a.py
file folder: tools | sys.path[0]: '<root>/tools'
ModuleNotFoundError: No module named 'helper'
-- python reports/deep/b.py
file folder: reports/deep | sys.path[0]: '<root>/reports/deep'
ModuleNotFoundError: No module named 'helper'
```

用 `-m` 啟動時，檔案放在 `tools` 或更深的 `reports/deep` 都找得到；用路徑啟動時都找不到。

#### 在專案裡怎麼寫

在 `Youbike` 根目錄用 `-m` 啟動後，任何檔案都能用「從根目錄算起的路徑」引用別的檔案：資料夾用 `.` 連起來，不寫 `.py`。

| 檔案位置 | 引用寫法 |
|---|---|
| `config.py` | `from config import get_env_variable` |
| `src/source_id.py` | `from src.source_id import Source` |
| `src/extract/youbike.py` | `from src.extract.youbike import extract_youbike` |

`src/extract/youbike.py` 第 8 行的 `from src.source_id import Source` 早就是這種寫法。

目前的入口都在 `Youbike` 根目錄執行：`python -m pytest`、`python -m src.schedule_reconciliation`。Airflow 不受從哪裡啟動影響，因為 DAG 自己把根目錄插進清單。

#### 注意

1. **路徑一律從根目錄寫起：** `youbike.py` 雖然在 `src/extract/` 裡，也要寫 `from src.source_id import Source`，不能只寫 `from source_id import Source`。
2. **兩個檔案不要在最上面互相 `from ... import` 對方：** 會因為循環引用出現 `ImportError`。`config.py` 沒有引用專案裡的其他檔案，所以沒有這個問題。
3. **編輯器的「執行檔案」按鈕通常用檔案路徑跑：** 子資料夾裡的檔案會出現 `No module named ...`，改在終端機用 `-m` 執行。
4. **撞名：** 清單前面如果有別的 `config` 模組，會先被找到。2026-11-04 查過 `.venv` 和 Airflow 環境都沒有。反過來也會發生：自己的檔名跟 Python 內建模組同名，用檔案路徑跑時，資料夾裡的檔會蓋掉內建的那個。2026-12-04 實測：資料夾裡放一個空的 `calendar.py`，`import requests` 就失敗（`cannot import name 'timegm' from 'calendar'`，`requests` 間接用到內建的 `calendar`），所以任務 8 的日曆程式叫 `office_calendar.py`。
5. **專案變大後：** 常見做法是把專案安裝成套件，或在 pytest 設定搜尋路徑，從哪裡執行都可以。目前不用改。

一句話記法：import 找檔案靠的是啟動時的 `sys.path`；在 `Youbike` 根目錄用 `-m` 啟動，就能用「根目錄起算的路徑」引用任何檔案。

核對依據：兩個範例都在本機 Youbike/.venv（Python 3.9.6）實跑，`<root>` 是範例資料夾。專案入口的說法依 `dags/youbike_realtime.py` 第 5–6 行，以及 2026-11-04 的實跑結果（`python src/schedule_reconciliation.py` 出現 `No module named 'src'`，改用 `-m` 可以）。本筆記不增加驗收完成數。

### 2026-12-04：連線字串的兩種格式；格式給錯時，錯誤訊息會把整串（含密碼）印出來

**一句話：** SQLAlchemy 和 Airflow 用的連線字串長這樣：`postgresql+psycopg2://使用者:密碼@主機:埠/資料庫`；psycopg（底下是 libpq）只認 `postgresql://…` 或 `key=value` 的寫法。把前者直接交給 `psycopg.connect`，會報 `ProgrammingError: missing "=" after "…" in connection info string`，引號裡就是整串連線字串，密碼也在裡面。

起因（12/04 檢查）：助理用 psycopg 唯讀查 Airflow 的 metadata DB，`.env` 的 `AIRFLOW_METADATA_DATABASE_URL` 是 SQLAlchemy 格式。第一次連線失敗，錯誤訊息把整串印在助理的工具輸出裡（沒寫進檔案、沒送出去）；助理過濾輸出的條件只擋 `postgres://`，沒擋到 `postgresql+psycopg2://`。

做法：

- 換掉開頭再連：`url.replace('postgresql+psycopg2://', 'postgresql://', 1)`。
- 連線失敗時只印例外的類別名稱（`type(ex).__name__`），不印整個訊息。
- 過濾輸出要涵蓋所有寫法：`postgres://`、`postgresql://`、`postgresql+psycopg2://`，以及 `:密碼@` 這種樣子。

面試會問：連線字串和密碼怎麼管？怎麼避免 log 或錯誤訊息把秘密印出來？

核對依據：2026-12-04 檢查時實際發生；錯誤訊息是 psycopg 3 的 `conninfo_to_dict`。本筆記不增加驗收完成數。

## 2. Python 語法

### 主題重點

- `*args` 收沒寫名字的值（tuple），`**kwargs` 收寫了名字的值（dict）；兩者都是傳值，差別在呼叫時有沒有寫參數名稱。
- `@classmethod` 的 `cls` 是呼叫它的那個類別，由 Python 自動傳入，不是關鍵字，也不用自己建立。
- 同一個 `*` 有兩種位置：寫在 `def` 的參數（`def run_dbt(*extra)`）是「收」，把呼叫時多給的值收成 tuple；寫在清單裡（`[..., *extra]`）是「攤」，把 tuple 的每一項依序放進清單。
- CSV 開頭的 BOM：Excel 或政府開放資料常存成 UTF-8 帶 BOM，用 `utf-8` 解碼時第一個欄名會多一個看不見的 `\ufeff`，用欄名找就對不上；改用 `utf-8-sig` 解碼（2026-12-04，任務 8 的日曆檔就是這樣）。
- `datetime.date` 物件內建 `.year`、`.month`、`.day` 三個屬性和 `.isoweekday()` 方法（星期一是 1）；字串 `"20261010"` 沒有這些，要先轉成 `date` 才能用（2026-12-08，辦公日曆模型第 54 行）。
- 用 dict 按某個鍵收集：迴圈裡「這個鍵第一次出現就先開空 list，再 append」；判斷寫在迴圈裡，每圈都看得到前面圈加進去的東西。之後 `for k, v in d.items()` 一次拿一對鍵和值，`v` 是前面 append 進去的整個 list；`"; ".join(list)` 的分隔字只放在元素之間，開頭結尾不會有（2026-12-17，`quarantine.py` 的 `errors_by_row`）。`join` 一定回傳 str，元素也都要是 str（數字先 `str()`）；對單一字串 join 會把它拆成一個一個字元，同一個鍵用 `=` 指定會蓋掉前面的值（12-17 補，見那則「踩到的錯」）。
- list 的位置從 0 數：`rows[0]` 是第一個、`rows[1]` 是第二個。對 dict 用 `in`／`not in` 查的是 key，不看 value；要查 value 得寫 `in d.values()`（2026-12-17，`quarantine.py` 的 `partition_rows`，見第 11 節「`partition_rows` 的 `rows`」那則）。
- 函式可以當參數傳：傳的時候不加 `()`，交出去的是函式本身，接的那邊加 `()` 才執行；同一段程式換傳不同函式就能共用（2026-12-17，`partition_rows` 的 `validate`、`key`，見第 11 節同一則）。
- `zip(a, b, c)` 把幾個 list 照位置一對一配成 tuple（第 i 個配第 i 個），照最短的停，有一個空的就 0 圈；吐的是 tuple 不是 dict，兩個 list 才能 `dict(zip(a, b))`（2026-12-17，`partition_rows` 第 100 行，見第 11 節同一則）。

### 2026-09-26：`*args`、`**kwargs` 與傳入參數的方式；`*` 在清單裡攤開

#### 核心觀念

兩種都是傳入值，差別在呼叫時有沒有寫出參數名稱；不是「傳參數進 args、傳值進 kwargs」。

在 `def f(*args, **kwargs)` 這種寫法中：

| 呼叫方式 | 種類 | 收到哪裡 |
|---|---|---|
| `f("apple", 10)` | 位置參數，沒有寫 `名稱=` | `args` 是 tuple：`("apple", 10)` |
| `f(name="apple", quantity=10)` | 具名參數，有寫 `名稱=值` | `kwargs` 是 dict：`{"name": "apple", "quantity": 10}` |

#### 變數名稱不等於具名參數

```python
url = "http://127.0.0.1:8000/"

f(url)      # 位置參數：把 url 變數的值放進 args
f(url=url)  # 具名參數：把值放進 kwargs 的 "url" 欄位
```

`url=url` 左邊是傳給函式的參數名稱，右邊是目前變數的值。只寫 `url` 時，雖然它是變數名稱，呼叫方式仍是位置參數。

#### 對照目前的 HTTP 呼叫

產品程式使用：

```python
requests.get(url, stream=True, timeout=(5, 10))
```

測試將它暫時替換成：

```python
lambda *args, **kwargs: response
```

這個替身接到的內容相當於：

```python
args = (url,)  # tuple 裡存的是 url 變數的值
kwargs = {"stream": True, "timeout": (5, 10)}
```

`*args`、`**kwargs` 分別接住兩種傳法；這個 lambda 不使用它們的內容，只回傳準備好的 `response`。

#### 為什麼不能只寫 `*args`？

```python
def fake_get(*args):
    return response
```

這個版本只接位置參數。產品仍傳入 `stream=True`、`timeout=(5, 10)`，就會遇到 `TypeError`，指出不接受 `stream` 這個具名參數。

所以「能接很多個」不代表兩種傳法都能接；目前替身使用兩者，是為了配合產品既有的呼叫方式。

對照位置：[測試的 http_200_response](../tests/unit/test_youbike_extract.py) 與 [產品的 requests.get 呼叫](../src/extract/youbike.py)。本節只記錄概念，不修改程式或增加測試要求。

#### `*extra`：在 def 收集多給的參數，在清單裡攤開（2026-11-23 補）

**一句話：** 同一個 `*`，寫在 `def` 的參數裡是「收」，把呼叫時多給的值收成 tuple；寫在清單裡是「攤」，把 tuple 的每一項依序放進清單。`extra` 只是名字，和上面 9/26 的 `*args` 是同一個語法。

情境：D19 要從 pytest 跑兩次 dbt，一次正常、一次加 `--vars`。用同一個函式，多給的參數接在指令最後面。

##### 範例（2026-11-23 實跑，圖書館情境的 `dbt compile`）

```python
def run_dbt(*extra):
    cmd = [DBT, "compile", "--project-dir", P, "--profiles-dir", P, "--select", "stg_loans", *extra]
    return subprocess.run(cmd, capture_output=True, text=True, env=ENV)

r1 = run_dbt()
r2 = run_dbt("--vars", "{lib_schema: library_v2}")
```

| 呼叫 | `extra` 的值 | `cmd` 最後幾項 | `len(cmd)` |
|---|---|---|---|
| `run_dbt()` | `()`，空 tuple | `'--select', 'stg_loans'` | 8 |
| `run_dbt("--vars", "{lib_schema: library_v2}")` | `('--vars', '{lib_schema: library_v2}')` | `'--select', 'stg_loans', '--vars', '{lib_schema: library_v2}'` | 10 |

結果：`r1` 編譯出的 SQL 讀 `"public"."loans"`，`r2` 讀 `"library_v2"."loans"`；兩次結束碼都是 0，因為 `compile` 不建表。

##### 兩個位置的 `*`

| 寫在哪 | 作用 | 例子 |
|---|---|---|
| `def` 的參數 | 收：呼叫時多給的值收成 tuple；沒多給就是 `()` | `def run_dbt(*extra)` |
| 清單裡 | 攤：把 tuple 的每一項依序放進清單；空 tuple 什麼都不加 | `[..., *extra]` |

##### 容易搞混的地方

- **清單裡少寫 `*`：** `["dbt", "compile", extra]` 會把整個 tuple 當成清單的一項（長度 3，不是 4），交給 `subprocess.run` 會報 `TypeError: expected str, bytes or os.PathLike object, not tuple`（2026-11-23 實跑）。
- **為什麼指令用清單：** 清單的每一項原封不動當成一個參數，像 `{lib_schema: library_v2}` 這種有空格和大括號的值，不用煩惱引號。
- **名字自己取：** `*extra`、`*args` 都可以，重點是前面的 `*`。

核對依據：表格和錯誤訊息都是 2026-11-23 在 scratchpad 實跑的輸出（`dbt compile` 只寫 scratchpad 的 target，不寫資料庫）。

### 2026-10-16：classmethod 的 cls 代表誰，為什麼使用它

`cls` 是普通參數名稱，慣例上取自 class 的縮寫。它不是 Python 關鍵字，不是時間，也不是要另外建立的變數。`@classmethod` 讓 Python 在呼叫類別方法時，自動把呼叫的類別交給第一個參數。

```python
class Counter:
    value = 0

    @classmethod
    def add_one(cls):
        cls.value = cls.value + 1
        return cls.value

print(Counter.add_one())
print(Counter.add_one())
```

輸出為整數 1、2。`class Counter:` 建立類別，內部的 `value = 0` 建立類別屬性，因此 `Counter.value` 起初是 0。定義 `add_one` 時尚未執行加法。

第一次呼叫 `Counter.add_one()` 時，`@classmethod` 讓 Python 自動將 Counter 類別交給 cls。方法內 `cls.value` 此時就是 `Counter.value`。賦值先計算右邊，讀到 0、加 1 得到 1，再寫回左邊；return 將 1 交回呼叫處，外面的 print 才印出 1。第二次從保留的 1 加到 2；不會每次呼叫都重新執行類別內的 `value = 0`。

如果只用這一個類別，寫死 `Counter.value` 也能得到上述結果。使用 cls 的用途，是讓同一個方法依「這次由哪個類別呼叫」操作該類別的資料；子類別沿用方法時，差異就會顯現。

先前只 `return "09:00"` 的 DemoClock 範例沒有使用 cls，只能展示自動傳參，無法充分展示用途。如果方法不需要類別資料或類別行為，也不必為形式硬加 classmethod。

接續繼承的完整可執行例及逐步說明見 [D11 引導第5節](d11_function_guide.md)。本筆記不代表 Andrew 已獨立掌握，不增加 D11 驗收完成數；Counter 範例已獨立執行核對 1、2。

### 2026-12-04：CSV 開頭的 BOM：用 `utf-8-sig` 解碼

**一句話：** 有些 CSV 在檔案最前面多了 3 個看不見的位元組（BOM，`EF BB BF`）。用 `utf-8` 解碼，第一個欄名會變成 `\ufeff西元日期`，用名字找欄位就找不到；用 `utf-8-sig` 解碼會把它拿掉，沒有 BOM 的檔也照常讀。

最小例子（實跑，庫存表）：

```python
import csv
import io

raw = '\ufeff品名,數量\n牛奶,3\n'.encode('utf-8')   # an inventory CSV saved by Excel: the file starts with a BOM
for enc in ('utf-8', 'utf-8-sig'):
    rows = list(csv.reader(io.StringIO(raw.decode(enc))))
    print(f'{enc:9s} header={rows[0]}  first column name={rows[0][0]!r}')
```

```text
utf-8     header=['\ufeff品名', '數量']  first column name='\ufeff品名'
utf-8-sig header=['品名', '數量']  first column name='品名'
```

- 看一個檔有沒有 BOM：`open(檔名, 'rb').read(3) == b'\xef\xbb\xbf'`。
- **放回 YouBike（任務 8）：** 行政機關辦公日曆 115 年（2026）、116 年（2027）的 CSV 都是 UTF-8 帶 BOM；欄位 `西元日期`（YYYYMMDD）、`星期`、`是否放假`（0 上班、2 放假）、`備註`，各 365 列。2026 年已經有新增的教師節、光復節（10/25，10/26 補假）、行憲紀念日；兩年都沒有補班。

核對依據：2026-12-04 在 Youbike/.venv（Python 3.9.6）實跑；日曆檔從 data.gov.tw 資料集 14718 的下載連結唯讀下載到助理的 scratchpad 看格式，沒放進專案。本筆記不增加驗收完成數。

### 2026-12-08：`date` 物件：`.year`、`.month`、`.day` 是內建的屬性，字串沒有

**一句話：** `datetime.date` 是 Python 內建的日期物件，本身就帶 `.year`、`.month`、`.day` 三個屬性和 `.isoweekday()` 這類方法；字串 `"20261010"` 沒有這些，要先轉成 `date` 才能用。

問題（Andrew 12/08）：`office_calendar_model.py` 第 54 行 `day.local_date.year`，為什麼 `local_date` 底下有 `year`？

| 寫法 | 是什麼 | 從哪來 |
|---|---|---|
| `day` | 一列，是一個 `Office_Calendar_Day` 物件 | 第 53 行 `for day in self.days` |
| `day.local_date` | 這一列的日期，是 `date` 物件 | 第 32 行把型別宣告成 `date`；第 9 行把 `"20261010"` 轉成 `date(2026, 10, 10)` |
| `day.local_date.year` | 年份，是 `int`（2026） | `date` 物件內建的屬性，不是我們寫的欄位 |

- 屬性：`.year`、`.month`、`.day`，取值不用加括號。
- 方法：`.isoweekday()`，要加括號，星期一是 1、星期日是 7；第 40 行算星期就是用它。
- 迴圈變數叫 `day`（一列），跟 `date` 物件的 `.day`（幾號）是兩回事。

最小例子（實跑）：

```python
from datetime import date

text = "20260302"                                          # 圖書館 CSV 裡的日期，還是字串
d = date(int(text[:4]), int(text[4:6]), int(text[6:]))     # 轉成 date 物件（跟第 9 行一樣）
print("1. type(d):", type(d).__name__, "| d =", d)
print("2. d.year, d.month, d.day:", d.year, d.month, d.day, "| type(d.year):", type(d.year).__name__)
print("3. d.isoweekday():", d.isoweekday())
try:
    text.year
except AttributeError as error:
    print("4. 字串 text.year:", type(error).__name__, "-", error)
```

```text
1. type(d): date | d = 2026-03-02
2. d.year, d.month, d.day: 2026 3 2 | type(d.year): int
3. d.isoweekday(): 1
4. 字串 text.year: AttributeError - 'str' object has no attribute 'year'
```

第 4 行的意思：`local_date` 如果還是字串 `"20261010"`，就沒有 `.year`。第 54 行能寫 `day.local_date.year`，是因為第 9 行已經先把字串轉成了 `date`；這也是 model_validator 用 `mode="after"` 的原因（第 6 節 12/08 那則的第 4 小節）。

核對依據：2026-12-08 在 Youbike/.venv（Python 3.9.6）實跑一次；行號是 `office_calendar_model.py` 12/08 13:47 的存檔。本筆記不增加驗收完成數。

### 2026-12-17：用 dict 按鍵收集：先開空 list 再 append、`.items()` 一次拿一對、`join` 只放在中間

**一句話：** `errors_of_row` 一開始是空的 `{}`，但判斷寫在 `for` 迴圈裡，迴圈每圈都往裡面加，所以下一圈判斷時可能已經有內容；最後 `.items()` 把每一列和它的整個錯誤 list 一對一對拿出來，用 `"; ".join(...)` 接成一句。

問題（Andrew 12/17）：`errors_of_row` 預設是空的，中間沒任何修改，卻在下方做判斷，是為什麼？`errors_of_row.items()` 是什麼意思？`messages` 會抓到整個之前 append 的內容嗎？`"; "` 放在前面，不就變成以分號開頭？（12-17 補）`message_of_row` 和 `errors_of_row` 有什麼差異？`errors_of_row[row_index].append(f"{path}: {e['msg']}")` 是什麼？用 join 串接會變 str？不能在 `errors_of_row` 上 join、直接回傳它嗎？

位置：`src/extract/quarantine.py` 的 `errors_by_row`（第 30–59 行，12/17 15:11 存檔）；它在整個 quarantine 流程裡的角色見第 11 節。

#### `errors_of_row` 一開始是 `{}`，為什麼後面還要判斷（`errors_by_row` 第 51–54 行）

第 52 行的判斷在 `for` 迴圈裡面，第 53、54 行每一圈都會改 `errors_of_row`，所以下一圈判斷時它可能已經有內容。第 52 行問的是「這一列是不是第一次出錯」：第一次 → 先開空 list；不是第一次 → 跳過 53 行，直接 append 到同一個 list。少了第 52 行，第二個錯誤進來時 53 行會把那一列重設成空 list，前面的錯誤就不見了。

例：三個錯依序是第 5 列站號、第 5 列時間、第 8 列溫度 → 跑完是 `{5: [站號錯, 時間錯], 8: [溫度錯]}`。

```python
students = [("A班", "小明"), ("A班", "小華"), ("B班", "小美")]

names_of_class = {}
for class_name, name in students:
    if class_name not in names_of_class:      # 這班第一次出現 → 先開空 list
        names_of_class[class_name] = []
    names_of_class[class_name].append(name)   # 這行每圈都會改 names_of_class
```

#### `.items()`：一次拿一對「鍵、值」（第 57 行）

`for row_index, messages in errors_of_row.items():` 每圈拿一對，左邊是鍵（第幾列），右邊是值（這一列的錯誤 list）。`messages` 拿到的就是前面迴圈 append 進去的整個 list，全部都在，不是只有最後一個。比較：`for k in d` 只拿鍵，`for v in d.values()` 只拿值，`for k, v in d.items()` 兩個都拿。

```python
names_of_class = {"A班": ["小明", "小華"], "B班": ["小美"]}
for class_name, names in names_of_class.items():   # 每圈：班名、那班的整份名單
    line = "、".join(names)
```

#### `"; ".join(messages)`：分隔字只放在中間（第 58 行）

寫法看起來像 `"; "` 在前面，意思是「用 `"; "` 當連接符號」：`["A"]` → `"A"`、`["A", "B"]` → `"A; B"`、`["A", "B", "C"]` → `"A; B; C"`，開頭和結尾都不會有分號。第 49 行組欄位路徑的 `".".join(field_path)` 一樣：`["ObsTime", "DateTime"]` → `"ObsTime.DateTime"`。

#### `errors_of_row[row_index].append(f"{path}: {e['msg']}")` 拆開看（第 54 行，12-17 補）

從右往左三塊：

1. `e['msg']`：`e` 是第 34 行 `for e in error.errors():` 每圈拿到的一個錯誤，是 dict，大概是 `{"type": "missing", "loc": (5, "StationId"), "msg": "Field required", "input": ...}`；`loc` 拿去算 `row_index` 和 `path`，`msg` 是 pydantic 寫好的說明。
2. `f"{path}: {e['msg']}"`：把欄位路徑和說明組成一句，例如 `"StationId: Field required"`。裡面用單引號 `'msg'`，因為外面的 f-string 已經用雙引號。
3. `errors_of_row[row_index].append(...)`：用列號拿出這一列的 list（第 52–53 行保證已經開好），把這句加到最後。

#### `errors_of_row` 和 `message_of_row`：值一個是 list、一個是字串（12-17 補）

| | 鍵 | 值 | 例 |
|---|---|---|---|
| `errors_of_row`（收集時） | 第幾列 | list，每個錯一格 | `{5: ["StationId: Field required", "ObsTime.DateTime: ..."]}` |
| 回傳時 | 第幾列 | 字串，同一列接成一句 | `{5: "StationId: Field required; ObsTime.DateTime: ..."}` |

收集時用 list，因為錯誤一個一個進來、同一列可能好幾次；回傳時用字串，因為 quarantine 一列只存一筆，`error_message` 是 `text`。

原本（14:49 存檔）另外開一個 `message_of_row` 裝字串版；Andrew 問「不能在 `errors_of_row` 上 join、直接回傳它嗎」：可以。三種寫法結果一樣：

| 寫法 | 怎麼做 | 取捨 |
|---|---|---|
| ① 另開 `message_of_row` | 迴圈跑完，`.items()` 把每個 list join 好放進新的 dict | 多 3 行，名字直接說明「每列一句訊息」 |
| ② 在 `errors_of_row` 上 join | 迴圈跑完，`errors_of_row[row_index] = "; ".join(messages)` 原地換掉值 | 少一個變數；同一個名字前面裝 list、後面裝字串 |
| ③ 不用 list | 收集時就接字串：第一個錯直接放，之後 `舊的 + "; " + 新的` | 一路都是字串；`"; "` 要自己判斷何時加 |

邊跑 `.items()` 邊改**已經存在的鍵的值**是安全的；迴圈裡新增或刪除鍵才會丟 `RuntimeError`。現行（15:11 存檔）是 ②：第 56–59 行。

#### `join` 一定回傳 str，元素都要是 str（12-17 補）

`"; ".join([...])` 不管幾個元素都回傳 str：一個是 `"A"`、空 list 是 `""`。list 裡只要有一個不是 str 就丟 `TypeError`（`"; ".join(["A", 5])`）。第 48 行 `field_path.append(str(col))` 先轉 str，就是因為 `loc` 裡可能有數字（陣列位置 `0`），不轉的話第 49 行的 `".".join(field_path)` 會錯。

#### 踩到的錯：在迴圈裡對單一字串 join（12-17 補）

改成 ② 的過程中，第 54 行一度寫成 `errors_of_row[row_index] = "; ".join(f"{path}: {e['msg']}")`，有兩個錯：

- `join` 收的是「一串東西」，給它一個字串，它會把字串當成一個一個字元，變成 `"t; :;  ; F; i; e; l; d; ..."`。
- 用 `=` 指定，同一列的第二個錯會蓋掉第一個，list 也白開了。

12/17 15:10 實跑：第 1 列少 `sid` 和 `t` 兩個欄位，回傳 `{1: 't; :;  ; F; i; e; l; d;  ; r; e; q; u; i; r; e; d'}`，`sid` 那個錯不見了。修法：第 54 行改回 `append`，迴圈跑完再對每一列的 list join（寫法 ②）；修完同一個例子回傳 `{1: 'sid: Field required; t: Field required'}`。測試只看哪幾列進 quarantine、不看訊息內容，所以 27 個相關測試在改錯的版本也會過，這個錯是靠直接呼叫 `errors_by_row` 看出來的。

```python
words = ["站號錯", "時間錯"]
"; ".join(words)        # 給 list：接成 "站號錯; 時間錯"
"; ".join("站號錯")      # 給單一字串：拆成字元，"站; 號; 錯"
```

核對依據：`quarantine.py`（12/17 14:49:33 存檔；12-17 補的小節照 15:11:15 存檔）。範例行為已用 `/usr/bin/python3` 實跑核對：`"; ".join(["A"])` 是 `A`、兩個元素是 `A; B`；收集 dict 的結果是 `{5: ['x', 'y'], 8: ['z']}`，`.items()` 是 `[(5, ['x', 'y']), (8, ['z'])]`；改錯與修好的 `errors_by_row` 輸出照上面「踩到的錯」12/17 15:10 實跑。本筆記不增加驗收完成數。

## 3. pytest：fixture、收尾與 HTTP 失敗測試

### 主題重點

- fixture：測試在參數列寫它的名字就會執行；`return`／`yield` 的值交給測試，都沒有時是 None；`yield` 後面的程式在測試結束後才執行，用來收尾。
- 收尾：assert 失敗會立刻丟例外，接著一定先執行 `finally`；會「等」的是帶 timeout 的呼叫。`finally` 要收什麼得自己寫：先放行、再 kill、最後 communicate。
- HTTP 失敗路徑：容量和時間的判斷用 `MagicMock` 回應、替換 `monotonic` 測邏輯；讀取逾時（T4）用真實的本機 TCP 連線，只連上不回應。替換要換「產品查名字的那個模組」裡的名字：下載搬到共用模組後，patch 的位置要跟著搬（見 09/26 那則的 12-04 補）。
- 每個案例只改一個值：`dict(基準, 欄位=新值)` 複製一份再改，案例之間不互相污染（例子見主題 6 的 test_station_model_quantity）。
- fixture 的 scope：沒寫是 function，每個測試重新做一次、測完就收；`scope="module"` 整個測試檔只做一次，所有測試共用，整個檔跑完才收（2026-11-27）。
- fixture 寫在 test 的參數裡就會先執行，就算 test 沒用到它的回傳值（像 test_dsn，要的是它把資料庫換成測試庫）；只要準備步驟、不要值時，可以寫成 `@pytest.mark.usefixtures(...)`。`conftest.py` 裡的 fixture 不用 import，pytest 自動提供（2026-12-07）。
- `monkeypatch.setitem(dict, key, 值)`：測試期間暫時改 dict 的一個 key。呼叫時先記原值，測試結束時倒著還原：原本沒有的 key 刪掉，原本有的改回原值；同一個 key 設兩次也回到最初，測試失敗也會還原。它改的是 dict 物件本身，從哪個模組拿到這個 dict 都一樣；直接寫 `dict[key] = 值` 不會還原。`setenv` 就是對 `os.environ` 做 setitem（2026-12-11）。

### 2026-10-14：pytest fixture 的設定、回傳值與 yield 清理

問題：fixture 內已用 monkeypatch.setenv 設定環境，拿掉 yield 是否仍會套用設定？

結論：會。只要測試有要求使用這個 fixture（或由其他 fixture 依賴它／設定 autouse），pytest 就會執行它的設定程式。沒有 return 或 yield 時，函式執行完隱含回傳 None；設定的副作用仍存在，測試的同名 fixture 參數則收到 None。

#### 三種寫法的差別

| fixture 最後的寫法 | 測試收到的值 | 執行方式 |
|---|---|---|
| 不寫 return／yield | None | 設定程式執行完，接著執行測試 |
| return tmp_path | pathlib.Path 路徑物件 | 設定程式執行完，將路徑交給測試 |
| yield tmp_path | pathlib.Path 路徑物件 | 執行到 yield 暫停，將路徑交給測試；測試結束後接續執行 yield 後面的清理程式 |

yield 在這裡是 pytest 的 fixture setup／teardown 機制：yield 前是準備，yield 提供測試使用的值，yield 後是清理。return 是一般函式回傳，return 後的程式不會繼續執行。只需要提供值、沒有自訂清理時，可以使用 return。

#### monkeypatch 自己負責還原

```python
import pytest

@pytest.fixture
def report_mode(monkeypatch):
    monkeypatch.setenv("REPORT_MODE", "preview")
```

這是不同情境的語法範例，不要求放入 YouBike 專案。測試使用 report_mode 時，REPORT_MODE 在測試期間為 preview；report_mode 參數本身是 None。

使用 pytest 提供的 monkeypatch fixture，環境變數會在其生命週期結束時自動還原：原本有值就恢復原值，原本不存在就移除。這由 monkeypatch 自己的清理負責，不依賴上面 report_mode 是否寫 yield；也不會修改 .env 檔案。

因此只設定測試環境、不需要把物件交給測試、也沒有其他資源要自行清理時，不必寫 yield。若 fixture 額外啟動 HTTP 服務或子程序，這些資源仍需安排自己的清理，monkeypatch 不會自動替它們關閉。

#### 與 dotenv_values 的接線

dotenv_values("report.env") 讀取設定並回傳類字典的 mapping，本身不設定 os.environ。fixture 從 mapping 取出字串，再傳給 monkeypatch.setenv，才會暫時改變程序環境。相對檔案路徑以執行當下的工作目錄為基準。

核對依據：本機 Youbike/.venv 的 pytest 原始實作 _pytest.fixtures.call_fixture_func、_teardown_yield_fixture，以及 _pytest.monkeypatch.monkeypatch（內部 yield mpatch 後執行 mpatch.undo）。這是概念筆記與來源核對，不代表新增正式測試、實作完成或增加 D11 驗收。

### 2026-11-01：測試裡的 try／finally，assert 失敗時會卡住還是進 finally

問題：D11 第一個排他測試把「啟動 A 到最後檢查」用 try 包住後，其中一個 assert 失敗，是會卡死，還是會進 finally？

結論：**會進 finally，assert 本身不會卡。** 會「等」的是 assert 裡面呼叫的東西（`Event.wait`、`Popen.communicate`），它們帶 timeout，最久等到逾時就失敗，一樣進 finally。進了 finally 也不代表子程序被收掉，收回要自己寫。

#### 機制：Python 的規則，不是 pytest 特例

1. `assert` 條件為 False 就立刻拋 `AssertionError`，不等待；條件為 True 就往下一行。
2. try 區塊內只要有一行拋例外，Python 會跳過 try 剩下的行，直接執行 finally；finally 做完，原本的例外才繼續往外丟，pytest 這時才把測試判成 failed。
3. 如果 finally 自己也拋例外，外面看到的是 finally 的例外；原本的例外退到「During handling of the above exception, another exception occurred」上面那一段。

#### 範例 1：等不到訊號的 assert

```python
import time
from threading import Event

received = Event()                    # 沒人會 set，模擬「A 一直沒到 HTTP」
start = time.monotonic()
try:
    print("1. 進入 try")
    assert received.wait(timeout=0.5), "等不到 A 的請求"
    print("2. 這行不會執行")
finally:
    print(f"3. 進入 finally（距離開始 {time.monotonic() - start:.1f} 秒）")
```

實際輸出：

```text
1. 進入 try
3. 進入 finally（距離開始 0.5 秒）
Traceback (most recent call last):
  File "note_ex1_wait_assert.py", line 8, in <module>
    assert received.wait(timeout=0.5), "等不到 A 的請求"
AssertionError: 等不到 A 的請求
```

- `Event()` 的內部狀態一開始是 False，也沒有人呼叫 `set()`。
- `received.wait(timeout=0.5)` 因為狀態是 False 所以等；0.5 秒到了還沒訊號，回傳 `False`（bool）。等待只發生在這一步，而且有上限。
- `assert False, "…"` 立刻拋出 `AssertionError`，逗號後面是訊息。
- `print("2. …")` 被跳過，所以輸出沒有 2。
- finally 印出 3，距離開始 0.5 秒：進 finally 前沒有多等。
- finally 結束後 `AssertionError` 才往外丟，所以 Traceback 出現在 3 之後。整段約 0.53 秒。

#### 範例 2：finally 自己出錯，會蓋掉真正的失敗

```python
def check():
    try:
        assert False, "A 沒有到 HTTP"
        b = "worker B"
    finally:
        print(b)


check()
```

實際輸出（Python 3.9.6）：

```text
Traceback (most recent call last):
  File "note_ex2_unbound.py", line 3, in check
    assert False, "A 沒有到 HTTP"
AssertionError: A 沒有到 HTTP

During handling of the above exception, another exception occurred:

Traceback (most recent call last):
  File "note_ex2_unbound.py", line 9, in <module>
    check()
  File "note_ex2_unbound.py", line 6, in check
    print(b)
UnboundLocalError: local variable 'b' referenced before assignment
```

- assert 在 `b = "worker B"` 之前就失敗，所以 `b` 還沒賦值。
- finally 讀 `b`，拋出 `UnboundLocalError`。pytest 看到的主要錯誤變成它，真正的原因（`AssertionError`）被擠到「During handling…」上面。新版 Python 的訊息措辭可能不同，錯誤名稱不變。
- 做法：try 之前先 `b = None`，finally 內用 `if b is not None` 判斷後再處理。

#### 範例 3：收回還在跑的子程序

```python
import subprocess
import sys

worker = None
try:
    worker = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    assert False, "中途檢查失敗"
finally:
    if worker is not None and worker.poll() is None:
        try:
            worker.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            print("等 1 秒還沒結束 → kill")
            worker.kill()
            worker.communicate()
        print("returncode:", worker.returncode)
```

實際輸出：

```text
等 1 秒還沒結束 → kill
returncode: -9
Traceback (most recent call last):
  File "note_ex3_reap.py", line 7, in <module>
    assert False, "中途檢查失敗"
AssertionError: 中途檢查失敗
```

- `worker = None`：先讓名稱存在，finally 才能判斷有沒有啟動過。
- `Popen([... sleep(30)])`：啟動一個會跑 30 秒的子程序，回傳 Popen 物件。
- `assert False`：模擬中途檢查失敗，直接跳到 finally。
- `worker.poll() is None`：子程序還在跑。
- `communicate(timeout=1)`：最多等 1 秒；到期還沒結束就拋 `TimeoutExpired`，**但不會終止子程序**。
- `kill()`：送出 SIGKILL，程序無法忽略；接著的 `communicate()` 等它結束並回收輸出，這次不會卡。
- `returncode: -9`：負數表示被訊號 9 終止。
- 整段約 1.04 秒，沒有等滿 30 秒；事後沒有殘留的 sleep 程序。

#### 對照本專案

`tests/unit/test_youbike_scheduling.py::test_two_youbike_workers_enter_at_same_time` 有三個等待點，都有 timeout：

| 呼叫 | 在等什麼 | 逾時後 |
|---|---|---|
| `assert control["received"].wait(timeout=5)` | A 的 HTTP 請求到達本機 server | 回傳 False → AssertionError |
| `b.communicate(timeout=5)` | B 結束（B 應在 HTTP 之前因搶不到鎖而退出） | 拋 TimeoutExpired，B 還活著 |
| `a.communicate(timeout=5)` | 放行後 A 結束 | 拋 TimeoutExpired，A 還活著 |

其餘 assert（B 的退出碼、`a.poll() is None`、A 的退出碼、GET 次數、raw／response 筆數）都是立刻判斷，沒有等待。三種失敗都是例外，都會進 finally。

卡住的是 A，不是 assert：A 是另一個程序，可能正在 HTTP 等 `release`，但 pytest 這邊的 assert 照樣判斷、照樣進 finally。所以 finally 第一件事要先 `release.set()` 讓 A 不再卡，再收回仍在跑的 A／B。不先放行的話，A 會等到 handler 的 `release.wait(timeout=5)` 逾時、回 504，之後以非 0 結束。

#### 容易混淆的地方

1. **assert 失敗不是卡死。** 真正會永遠卡住的是沒有 timeout 的等待，例如對還在跑的程序呼叫不帶 timeout 的 `communicate()`。
2. **進 finally 不等於子程序被收掉。** `release.set()` 只負責放行；`communicate(timeout)` 逾時不會殺程序；要自己 `kill()`，再 `communicate()` 回收。
3. **finally 本身不能出錯**，否則真正的失敗原因會被蓋掉：先設 `None`，用 `is not None` 判斷。
4. **正常路徑沒有東西要收。** 主體裡已經等過 A、B 並檢查退出碼，finally 對已結束的程序什麼都不做。

一句話記法：assert 只負責立刻失敗；等待交給有 timeout 的呼叫；失敗後 finally 一定先跑，但跑什麼要自己寫：先放行、再 kill、最後 communicate。

核對依據：三個範例在本機 Youbike/.venv（Python 3.9.6）獨立執行，沒有啟動專案程式、HTTP server、DB 或正式 pytest；專案內的位置依 2026-11-01 14:23 的存檔。與 [重點整理.md](重點整理.md) KH-014 第 13 節互補：該節從 fixture 收尾的角度談逾時，本篇談測試本體的 try／finally。這是概念筆記，不代表第一個排他測試已完成，不增加 D11 驗收完成數。

### 2026-09-26：模擬 HTTP 回應、容量與時間測試

以下對照目前 [test_youbike_extract.py](../tests/unit/test_youbike_extract.py)。T5／T6已依 Andrew 要求簡化成邏輯測試；舊的 `local_body_server`、Thread、Event、contextmanager 配套已移除，不再列為目前程式或學習門檻。

#### http_200_response：提供可控制的回應

```python
response = MagicMock()
response.status_code = 200
response.__enter__.return_value = response
monkeypatch.setattr("src.extract.youbike.requests.get", lambda *args, **kwargs: response)
return response
```

- `MagicMock()` 建立可設定屬性、方法回傳值的測試替身。
- `status_code = 200` 讓產品通過既有 HTTP 狀態檢查。
- 產品使用 `with requests.get(...) as response`；Python會呼叫 `__enter__()`，設定它回傳自己，讓 `as response` 取得同一個替身。
- `.return_value` 是 mock 方法被呼叫時的回傳值設定；fixture 最後的 `return response` 則把物件交給測試的同名參數。
- `monkeypatch.setattr()` 暫時替換產品使用的 `requests.get`，所以這兩個測試不發真實 HTTP 請求。測試結束會還原。
- 測試自行設定 `iter_content.return_value`，決定產品迴圈收到哪些 bytes。例外仍由真正的產品判斷拋出，沒有直接模擬那個例外。

#### T5 test_response_size_limit：累積超過 5 MiB

```python
http_200_response.iter_content.return_value = [b"x" * (64 * 1024)] * 80 + [b"x"]
```

拆開理解：`b"x"` 是1 byte；內層乘法產生一塊64 KiB資料；外層清單乘法重複80塊，剛好5 MiB；最後再加一塊1 byte。共81塊，總量是 **5 MiB＋1 byte（5,242,881 bytes）**。

產品前80塊累積剛好上限，第81塊讓 `len(buffer) + len(chunk) > size_limit` 成立，因此在加入buffer之前拋出 `ValueError("Response size limit exceeded")`。

`pytest.raises(ValueError, match=r"^Response size limit exceeded$")` 同時檢查錯誤類別及訊息。未拋錯、錯誤類別不對或訊息不符合，都會讓測試失敗。這是固定T5的一個案例，沒有新增獨立邊界測試。

#### T6 test_stream_time_budget：指定時間讀值跨過 30 秒

```python
http_200_response.iter_content.return_value = [b"x"]
monkeypatch.setattr("src.extract.youbike.monotonic", MagicMock(side_effect=[0, 31]))
```

提供1 byte讓產品進入一次chunk迴圈，避免容量限制先觸發。

| 產品執行位置 | mock回傳值 | 結果 |
|---|---|---|
| `start_time = monotonic()` | 第一次回傳0 | 起點記為0 |
| 迴圈內呼叫 `monotonic()` | 第二次回傳31 | `31 - 0 >= 30` 成立 |

`side_effect=[0, 31]` 是依呼叫順序回傳兩個讀值，不是等待31秒。替換 `src.extract.youbike.monotonic` 是因為產品以 `from time import monotonic` 匯入，應替換產品實際使用的名稱。

產品自己拋出內建 `TimeoutError("Time limit exceeded")`，由 `pytest.raises` 驗證。這只確認現有迴圈的時間判斷，沒有新增總下載硬截止，也不代表實際網路等待31秒。

#### 下載搬到共用模組後，patch 要跟著搬（2026-12-04 補）

任務 8 第 1 步要把下載迴圈抽到 `src/extract/http_download.py`，三個來源共用。`monkeypatch.setattr` 換的是「某個模組裡的某個名字」，所以要看產品搬完之後是在哪裡查這個名字（`tests/unit/test_youbike_extract.py`）：

- **第 41 行** `"src.extract.youbike.requests.get"`：換的是 `requests` 這個模組的 `get`。大家共用同一個 `requests` 模組，共用函式只要寫 `requests.get(...)`，照樣會被換掉；寫成 `from requests import get` 就換不到了。
- **第 65 行** `"src.extract.youbike.monotonic"`：換的是 youbike.py 自己的 `monotonic` 這個名字。計時搬到共用模組後，要改成 `"src.extract.http_download.monotonic"`；共用函式也要照原本的順序呼叫（開始時一次、每塊檢查一次），`side_effect=[0, 31]` 才對得上。

核對依據：依 2026-12-04 的 `tests/unit/test_youbike_extract.py` 第 41、65 行與上面 T6 的說明推得，還沒實跑（共用模組還沒寫）。

### 2026-09-26：T4 test_http_read_timeout 的真實連線逾時

T4保留真實TCP連線與Requests讀取逾時；沒有使用 `http_200_response` fixture，也沒有替換時鐘。

```python
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    with pytest.raises(requests.exceptions.ReadTimeout):
        extract_youbike(url=f"http://127.0.0.1:{port}/")
```

- `AF_INET` 選IPv4；`SOCK_STREAM` 在這裡建立TCP socket。
- `bind(("127.0.0.1", 0))` 綁在本機，port 0表示請作業系統選空閒port。
- `listen(1)` 開始監聽，參數1是待accept連線佇列的backlog設定，不是1秒，也不是一生只能連一次。
- `getsockname()` 回傳目前綁定的 `(地址, port)`，`[1]` 取出實際port。
- listener仍開著，作業系統可以完成TCP連線並放入等待佇列；測試沒有呼叫accept處理請求，也沒有送HTTP回應。
- `extract_youbike()` 的 Requests 因此連得上，但等不到HTTP回應；依產品原本 `timeout=(5, 10)` 的10秒讀取等待設定，拋出 `requests.exceptions.ReadTimeout`。
- `pytest.raises` 確認例外類型；離開外層with時socket自動關閉，pytest結束時monkeypatch還原環境。

T4的 `requests.exceptions.ReadTimeout` 是Requests實際等待回應逾時；T6的內建 `TimeoutError` 是產品自行檢查時間預算後拋出的錯誤。兩個案例的失敗位置不同。本次只整理重點，不修改測試或新增驗收。

#### 2026-09-27補充：這次沒有連到YouBike官方

關鍵在呼叫時傳入的URL：

```python
extract_youbike(url=f"http://127.0.0.1:{port}/")
```

`extract_youbike()` 不傳URL時會使用函式定義中的官方網址；這次明確傳入本機網址，因此產品內的 `requests.get(url, ...)` 會連到本機測試端點。函式名稱叫YouBike，不代表每次都固定連官方。

| 呼叫方式 | 實際目的地 | 誰決定回應 |
|---|---|---|
| `extract_youbike()` | 預設的YouBike官方API | 官方服務 |
| `extract_youbike(url=本機網址)` | 測試自己建立的listener | 本機測試程式；此案例刻意沒有回應動作 |

因此能預期讀取逾時，是因為測試控制了本機端點，沒有程式送出HTTP回應；不是預測YouBike官方不會回應，也不是反覆請求官方等待隨機故障。「真實TCP／HTTP客戶端行為」不等於「連官方API」。

#### 正常服務與逾時測試的流程差異

正常服務端流程（實際服務框架通常會代做這些步驟）：

```text
bind綁定地址／port → listen監聽
→ 客戶端建立TCP連線
→ accept接手連線 → 讀取GET請求
→ 送出HTTP狀態與標頭 → 送出body
```

產品使用 `stream=True`，取得回應標頭後先檢查狀態，再以 `iter_content()` 讀取body；TCP連線成功本身不代表已收到HTTP回應。

本機逾時測試流程：

```text
listener完成bind及listen，保持開啟
→ extract_youbike連到本機端點並送出GET
→ 作業系統完成TCP連線，但測試沒有accept處理或傳送HTTP回應
→ Requests持續等待回應
→ 約10秒後拋出ReadTimeout
→ pytest.raises確認例外，離開with時關閉listener
```

這是測試刻意安排的故障條件。既有實測約10.00秒觸發；如果實際發生其他錯誤，或沒有拋出預期的ReadTimeout，測試仍會失敗，不會直接假定通過。本補充僅釐清目的地與流程，不新增驗收。

### 2026-11-27：fixture 的 scope：預設（每個測試一次）和 `scope="module"`（整個檔一次）

**一句話：** 沒寫 `scope` 的 fixture 是 function：每個測試都重新做一次、測完就收。`scope="module"` 是整個測試檔只做一次，所有測試共用同一份，整個檔跑完才收。

問題（Andrew 11/27）：`scope=module` 和一般的 fixture 差在哪？

#### 1. 在你的檔案的哪裡

- `tests/unit/test_weather_load.py` 第 12–14 行 `weather_body`：`scope="module"`，整個檔只呼叫一次 `extract_weather()`，四個測試共用抓回來的 bytes。
- `tests/conftest.py` 第 14 行 `test_conn`：沒寫 scope，就是 function。每個測試拿到自己的連線，測完 `rollback`，前一個測試寫的東西不會留給下一個。

#### 2. 差在哪

| | 預設（function） | `scope="module"` |
|---|---|---|
| 做幾次 | 每個測試一次 | 整個檔一次 |
| `yield` 後面（收尾）什麼時候跑 | 每個測試結束就跑 | 整個檔的測試都跑完才跑 |
| 幾個測試拿到的是不是同一個東西 | 不是，每個測試各一份 | 是，大家共用同一份 |
| 適合放 | 會被改的、要每次乾淨的（連線、交易） | 做一次很花時間、又不會被改的（下載回來的資料） |

#### 3. 最小例子（咖啡店，實跑）

```python
@pytest.fixture                      # 沒寫 scope：預設 function
def cup():
    log.append("開一個杯子")
    yield "杯子"
    log.append("收杯子")

@pytest.fixture(scope="module")      # 整個檔一次
def coffee_beans():
    log.append("磨一次豆子")
    yield "豆子"
    log.append("倒掉豆子")

def test_a(cup, coffee_beans): ...
def test_b(cup, coffee_beans): ...
def test_c(cup, coffee_beans): ...
```

```text
磨一次豆子 → 開一個杯子 → test_a → 收杯子 → 開一個杯子 → test_b → 收杯子
→ 開一個杯子 → test_c → 收杯子 → 倒掉豆子
```

豆子只磨一次，最後才倒；杯子三個測試各開一次、各收一次。

#### 4. 兩個坑

**共用的東西如果會被改，前面的測試會影響後面的。**

```text
module fixture 回傳 list ["拿鐵"]，test_1 append("美式")
→ test_2 看到 ['拿鐵', '美式']（被 test_1 改過了）
module fixture 回傳 bytes，每個測試自己 json.loads 一份再改
→ test_2 看到 ['拿鐵']（沒被影響）
```

所以 `weather_body` 回傳 bytes，每個測試自己 `json.loads(weather_body)` 拿一份 dict 來改，測試 3、4 改副本也不會影響別的測試。

**module 的 fixture 不能用 function 的 fixture。**

```text
ScopeMismatch: You tried to access the function scoped fixture conn with a module scoped request object.
```

整個檔只做一次的東西，不能依賴「每個測試都會換掉」的東西。所以 `weather_body` 只負責下載，不碰 `test_conn`；存 raw、載入都寫在測試裡，用各自的 `test_conn`。

#### 5. 為什麼氣象測試這樣分

| fixture | scope | 為什麼 |
|---|---|---|
| `weather_body` | module | 下載一次約 1.36 MB；四個測試要的都是同一份，抓四次只是變慢，官方也多被打三次 |
| `test_conn` | function | 每個測試要有自己的交易，測完收回；共用的話，測試 2 存的列會留給測試 3，結果互相干擾 |

核對依據：2026-11-27 實跑。pytest（Youbike/.venv，Python 3.9.6），咖啡店三個例子在 scratchpad 單次執行；行號是當天 12:16 的 `test_weather_load.py` 與 11/10 的 `conftest.py`。

### 2026-12-07：fixture 的回傳值沒用到，參數為什麼還要留著（test_dsn、conftest.py）

（10/14 那則講 fixture 這一邊：沒有 yield 時測試收到 None，但設定照樣生效。這則講測試這一邊：參數寫著，fixture 才會執行。）

#### 1. 問題

`tests/unit/test_youbike_extract.py` 第 45、55、62 行的三個 test，和第 88 行的 `local_server`，參數都寫了 `test_dsn`，函式裡卻沒用到它。而且這個檔裡沒有定義、也沒有 import `test_dsn`，看起來像一個沒用的變數，甚至不像 fixture。

#### 2. test_dsn 在哪裡、做什麼

它在 `tests/conftest.py`：

```python
5   @pytest.fixture
6   def test_dsn(monkeypatch):
7       dsn = get_env_variable("YOUBIKE_TEST_DATABASE_URL")
...
10      monkeypatch.setenv("YOUBIKE_DATABASE_URL", dsn)
11      monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
12      yield dsn
```

- 第 5 行的 `@pytest.fixture` 就是把它標成 fixture 的那一行。
- 第 10 行把產品讀的 `YOUBIKE_DATABASE_URL` 換成測試庫，第 11 行讓連到 127.0.0.1 的請求不走代理，第 12 行把測試庫的連線字串交給要用的人。
- `conftest.py` 是 pytest 的特殊檔名：裡面的 fixture，pytest 會自動提供給同一個資料夾和底下所有的測試檔，不用 import。所以在測試檔裡找不到它的定義。
- 在專案跑 `pytest --fixtures tests/unit/test_youbike_extract.py`，pytest 自己列出：

```text
test_conn -- tests/conftest.py:15
test_dsn -- tests/conftest.py:6
```

- 名字用 `test_` 開頭容易讓人以為是 test，但 `conftest.py` 不會被當成測試檔收集，所以它不會被當成 test 執行。

#### 3. 參數寫著，就會先執行（就算值沒用到）

一般 Python 函式的參數只是接收值。pytest 的 test 不一樣：pytest 看到參數名稱是某個 fixture，就先執行 fixture 到 `yield`，再跑 test 的內容，test 結束後再執行 `yield` 後面的收尾。參數沒寫，那段程式根本不會執行。

最小例子（廚房的測試模式，實跑）：

```python
@pytest.fixture
def kitchen_test_mode():
    print("1. fixture runs: switch the kitchen to TEST mode")
    yield "test-mode"
    print("3. fixture cleanup: switch back")

def test_listed(kitchen_test_mode):   # kitchen_test_mode is never used below
    print("2. test body runs")

def test_not_listed():
    print("2. test body runs (nothing ran before me)")
```

```text
  1. fixture runs: switch the kitchen to TEST mode
  2. test body runs
.  3. fixture cleanup: switch back
  2. test body runs (nothing ran before me)
```

- `test_listed` 裡完全沒用到 `kitchen_test_mode`，但參數寫著，第 1 步先跑、結束後第 3 步收尾。
- `test_not_listed` 沒寫，直接跑第 2 步，前面什麼都沒發生。

所以留著的不是「沒用的變數」，而是「一個準備步驟」，它剛好也回傳一個值。

#### 4. 對到這個檔：每個位置要它做什麼

| 位置 | 用到它的什麼 |
|---|---|
| 第 16 行 `test_db_failure` | 用它的值：第 21 行拿測試庫的連線字串改成一個沒人監聽的 port |
| 第 45 行 `test_http_read_timeout` | 只要它的準備步驟：換成測試庫、設 `NO_PROXY`（這個 test 連本機的 127.0.0.1） |
| 第 55 行 `test_response_size_limit` | 只要換成測試庫 |
| 第 62 行 `test_stream_time_budget` | 只要換成測試庫 |
| 第 88 行 `local_server` | fixture 依賴 fixture：用它的是第 101 行的 503 測試，那個 test 自己沒寫 `test_dsn`，全靠 `local_server` 帶進來；第 102 行直接讀 `os.environ["YOUBIKE_DATABASE_URL"]`，也要靠它先設好 |

#### 5. 拿掉會怎樣

`extract_youbike` 一開始就連資料庫（`src/extract/youbike.py` 第 90 行），用的是 `get_env_variable("YOUBIKE_DATABASE_URL")`：環境變數沒被換掉，就讀 `.env` 裡的**正式庫**。

- 第 45、55、62 行三個 test 照樣會過（它們只檢查丟出來的錯誤），但每跑一次，就在正式庫的 run_status 留一筆 2099 年時段的紀錄：先寫 running，下載失敗後改成 failed。測試全綠，所以看不出來，這比測試失敗更危險。
- 第 101 行的 503 測試：shell 沒設 `YOUBIKE_DATABASE_URL` 時，第 102 行是 KeyError、測試報錯；有設的話，就連到正式庫去數列數，也同樣留一筆 2099 年的紀錄。
- 少了 `NO_PROXY`：你的環境如果有設代理，連 127.0.0.1 的請求會被送到代理，第 45、101 行的測試會用別的錯誤失敗。

最小例子（商店程式：有環境變數就用測試庫，沒有就連正式庫，實跑）：

```python
@pytest.fixture
def shop_env(monkeypatch):
    monkeypatch.setenv("SHOP_DB", "shop_test")   # side effect: point the code at the test database
    yield "shop_test"

def connect_shop():
    # like get_env_variable: environment first, otherwise the production default
    return os.environ.get("SHOP_DB", "shop_production")

def test_with_fixture(shop_env):                 # shop_env is never used in the body
    print("with fixture   ->", connect_shop())

def test_without_fixture():
    print("without fixture ->", connect_shop())

@pytest.mark.usefixtures("shop_env")
def test_usefixtures():
    print("usefixtures    ->", connect_shop())
```

```text
with fixture   -> shop_test
without fixture -> shop_production
usefixtures    -> shop_test
```

#### 6. 只要準備步驟時，可以寫得更清楚

- 只需要 fixture 的準備步驟、不需要它的值時，業界常寫成 `@pytest.mark.usefixtures("test_dsn")` 放在 test 上面，參數就不用寫。效果一樣（上面第三個 test），看的人一眼就知道「這裡要的是它的準備步驟」。
- 第 88 行的 `local_server(test_dsn)` 是「這個 fixture 需要另一個 fixture 先跑」的標準寫法，保留。
- 第 45、55、62 行要不要改成 `usefixtures` 由 Andrew 決定，現在的寫法功能上沒有問題。

#### 7. 面試會怎麼問

- pytest 的 fixture 跟一般函式參數有什麼不同？（參數名稱就是「我需要這個準備步驟」，pytest 先執行它、結束後收尾。）
- `conftest.py` 是做什麼的？（放同一個資料夾底下共用的 fixture，不用 import。）
- 怎麼確保測試不會連到正式環境？（環境切換集中在一個 fixture；連線時檢查資料庫名稱，像 `tests/conftest.py` 第 18 行 `test_conn` 檢查是不是 youbike_test；產品從環境變數讀設定，測試才換得掉。）

核對依據：2026-12-07 實跑。`pytest --fixtures` 用 Youbike/.venv；兩個例子在 scratchpad 單次執行。行號是當天 14:05 的 `test_youbike_extract.py`（只改過第 41、65 行 patch 的位置，行數沒變）、14:05 的 `youbike.py` 與 11/10 的 `conftest.py`。

### 2026-12-11：`monkeypatch.setitem`：測試期間暫時改 dict 的一個 key（calendar_url 加 2099）

（10/14 那則講 monkeypatch 什麼時候還原、`setenv` 改環境變數；09/26 那則與主題重點第 3 點講 `setattr` 要換在「產品查名字的那個模組」。這則講改 dict 用的 `setitem`。）

#### 1. 問題

`tests/unit/test_calendar_load.py` 第 25 行（在 `use_fake_calendar` 裡）用 `monkeypatch.setitem` 給 `office_calendar.calendar_url` 暫時加 2099 這個 key。它怎麼用？測完 calendar_url 會變回原樣嗎？

#### 2. 語法和還原規則

`monkeypatch.setitem(dic, key, value)`

- `dic`：要改的 dict 物件本身，不是字串（`setattr` 可以寫成 `"模組.名字"` 的字串，`setitem` 沒有這種寫法）。第 25 行傳的是 `office_calendar.calendar_url`。
- `key`：要改哪個 key。第 25 行是 `YEAR`（2099）。
- `value`：測試期間這個 key 的值。第 25 行是一個不會被真的下載的假網址。
- 呼叫時，pytest 先記下這個 key 原本的值（原本沒有這個 key，就記「原本沒有」），再寫入新值。
- 測試結束時，monkeypatch 收尾，把記下的倒著一筆一筆還原：原本沒有的 key 刪掉，原本有的改回原值。測試失敗也一樣會還原。所以每個測試結束後，calendar_url 又只剩 2026、2027。
- 同一個測試裡對同一個 key 設兩次也沒問題：還原時倒著做，最後回到第一次設之前的樣子。

#### 3. 對到你的檔

- `src/extract/office_calendar.py` 第 9–12 行的 `calendar_url` 只有 2026、2027 兩個 key。
- 第 27 行 `store_raw` 用 `calendar_url[year]` 把網址存進 `source_url`。測試用 2099 年，沒有這個 key 就會 KeyError，所以要先加。
- 第 15 行 `extract_calendar` 也讀 `calendar_url`，但測試第 28 行已經用 `setattr` 把 `extract_calendar` 換成假的，所以假網址不會真的被下載。
- `use_fake_calendar`（第 23 行）是普通函式，不是 fixture：test 把自己拿到的 `monkeypatch` 傳進去，所以還原跟著那個 test，test 結束時還原。
- 測試②（第 90 行 `test_new_version_replaces_old_days`）在第 92、94 行呼叫兩次（先 v1 再 v2），等於同一個 key 設兩次。照上面的規則，測完一樣回到只有 2026、2027；第 28 行的 `setattr` 換了兩次也一樣，測完換回原本的 `extract_calendar`。

#### 4. 跟其他寫法的差別

| 寫法 | 改的是什麼 | 測完 |
|---|---|---|
| `calendar_url[2099] = "..."`（直接改） | dict 的一個 key | 不還原：2099 一直留著，同一次 pytest 後面的測試都看得到 |
| `monkeypatch.setitem(calendar_url, 2099, "...")` | dict 的一個 key | 還原（規則見第 2 點） |
| `monkeypatch.setattr(office_calendar, "calendar_url", {2099: "..."})` | 模組上 `calendar_url` 這個名字，整個換成另一個 dict | 還原；但測試期間 2026、2027 都不見了 |
| `monkeypatch.setenv("NAME", "值")` | 環境變數 | 還原；pytest 內部就是對 `os.environ` 做 setitem |

- `setitem` 是直接改 dict 物件本身。所以不管 dict 是從 `office_calendar.calendar_url` 拿到，還是用 `from src.extract.office_calendar import calendar_url` 拿到，都是同一個物件，第 15、27 行都會看到改過的值。
- `setattr` 不一樣：它換的是「名字」，所以要換在產品查名字的那個模組（主題重點第 3 點）。第 28 行換 `office_calendar.extract_calendar` 就是這個道理。

#### 5. 範例（不同情境：簡訊方案的額度；只附程式碼）

`notifier.py`：

```python
QUOTA = {"free": 1, "pro": 3}           # 方案 → 一次最多發幾封（像你的 calendar_url：年份 → 網址）


def quota_of(plan):
    return QUOTA[plan]                   # 呼叫時才查 key（像 store_raw 第 27 行）：沒有這個方案就 KeyError
```

`test_notifier.py`：

```python
import notifier


def use_trial_plan(monkeypatch, quota):   # 普通函式，跟你的 use_fake_calendar 一樣，由 test 把 monkeypatch 傳進來
    monkeypatch.setitem(notifier.QUOTA, "trial", quota)


def test_new_key(monkeypatch):
    use_trial_plan(monkeypatch, 2)        # 原本沒有 "trial"：測試期間多一個，測完刪掉
    assert notifier.quota_of("trial") == 2


def test_same_key_twice(monkeypatch):
    use_trial_plan(monkeypatch, 2)
    use_trial_plan(monkeypatch, 5)        # 同一個 key 再設一次：值變成 5；測完倒著還原，最後還是沒有 "trial"
    assert notifier.quota_of("trial") == 5


def test_existing_key(monkeypatch):
    monkeypatch.setitem(notifier.QUOTA, "pro", 10)   # 原本就有的 key：測試期間是 10，測完改回 3
    assert notifier.quota_of("pro") == 10


def test_restored():
    # 只為了示範還原才放最後面；正式測試不要依賴執行順序
    assert "trial" not in notifier.QUOTA
    assert notifier.QUOTA["pro"] == 3
```

- `test_same_key_twice` 對到你第 92、94 行的寫法。
- `test_restored` 會過，是因為前面三個測試結束時，monkeypatch 已經把 `QUOTA` 還原了。

#### 6. 面試會怎麼問

- 測試要暫時改一個全域的設定 dict，怎麼做才不會影響其他測試？（用 `monkeypatch.setitem`，測完自動還原；不要直接賦值。）
- `setattr` 和 `setitem` 差在哪？（`setattr` 換名字，要換在查名字的模組；`setitem` 改 dict 物件本身，不管從哪裡拿到這個 dict 都一樣。）

核對依據：2026-12-11 讀了 Youbike/.venv 裝的 pytest 8.4.2 原始碼 `_pytest/monkeypatch.py`：`setitem`（第 291–295 行，先記原值再寫入）、`setenv`（第 329 行呼叫 `setitem`）、`undo`（第 398–408 行倒著還原，原本沒有就刪、原本有就改回），也對過 Context7 的 pytest 文件。範例在 scratchpad 用 Youbike/.venv 實跑過一次，另外跑過「測試失敗後也會還原」的情況（照 12-10 規則只附程式碼、不貼結果）。行號是 12-11 16:03 存檔的 `test_calendar_load.py` 與 `office_calendar.py`。

## 4. 受控時鐘

### 主題重點

- 產品自己讀系統時間時，測試要換掉產品模組裡的時間名稱（例如 `DateTime`），讓 `now()` 回傳指定時間；不改標準函式庫。
- 同一個程序裡用 `monkeypatch.setattr` 換；worker 子程序在自己的程序裡換（`set_worker_clock`）。
- missing 測試把 now 凍結在 slot＋30 分鐘，才測得到「剛好滿 30 分鐘就算過期」，界線含等號。

### 2026-10-16：直接閱讀實作的受控時鐘

Andrew本次明確授權Codex代寫set_worker_clock，供閱讀理解；其他函式與正式tests的分工不外推。

實作位於tests/helpers/youbike_worker.py第14行：先把--now解析為aware datetime並存成UTC；內層WorkerDateTime繼承datetime，覆寫classmethod now，持續讀取外層fixed_now；最後將產品模組的DateTime名稱指向新類別。return fixed_now只是維持舊回傳介面，真正影響產品的是模組名稱替換。

cls由Python自動傳入，此方法無須另外使用。fixed_now不是方法參數，它來自外層函式；內層方法保留對它的引用，所以set_worker_clock回傳後，now仍能取得該指定時間。替換影響目前程序；不改stdlib、磁碟上的產品檔或其他worker。

修改前確認「函式回傳指定時間，但產品now仍是真實時間」；修改後一次性核對產品引用、UTC／UTC+8、繼承解析與建構、無tz、非法輸入及再次設定，通過。輸入2040-01-01T11:10:00+02:00，產品UTC為09:10、UTC+8為17:10。沒有執行HTTP、DB或正式pytest；D11仍未完成。完整閱讀順序見[d11_function_guide.md](d11_function_guide.md)第5節。

### 2026-11-02：missing 測試為什麼要凍結產品時鐘

問題：D11 第三個測試（`test_expired_without_raw_is_missing`）為什麼要寫一個繼承 `datetime` 的類別，讓 `now()` 固定回傳 slot＋30 分鐘，再用 `monkeypatch.setattr` 換掉產品模組的 `DateTime`？只要「過期」的話，直接用過去的 slot，或「現在−30 分鐘」不行嗎？

結論：**改的是產品自己讀到的「現在」，目的是讓產品剛好站在過期界線上做判斷。** 產品判斷過期要兩個值：`expire_at` 由傳進去的 slot 決定，測試控制得到；`DateTime.now(...)` 是產品自己讀系統時鐘，測試原本控制不到。把 `now` 凍結在 slot＋30 分鐘，才測得到「剛好滿 30 分鐘就算過期」；只用過去的 slot，只能證明「早就過期」。

#### 規則與目的

- **為什麼要有 missing：** API 只給當下的資料。slot 過了時段才去抓（重試、延遲、手動補跑），抓回來的是後面時段的資料，卻記在舊 slot 底下，時間序列就錯了。所以過期又沒有 raw 就記 missing，留下看得見的缺口，不拿現在的資料冒充過去。2026-10-28 曾有 15:30 的 slot 因看門狗重啟延到 15:43、第 3 次嘗試才完成；若晚過 16:00 就必須記 missing。
- **界線（2026-10-14 Andrew 採用，11/02 再確認）：** slot ≤ now − 30 分鐘就算過期，等號包含在內；14:30 的 slot 從 15:00 起過期。產品寫的是 `if DateTime.now(timezone.utc) >= expire_at:`。
- **為什麼不能改成 `>`：** 產品對齊 slot 的算法已經把 15:00:00 算成 15:00 那一格；用 `>` 時那一刻 14:30 還沒過期，同一刻就同時屬於兩格，抓回來的 15:00 資料會被存成 14:30。

#### 名字對照

| 位置 | 名字 |
|---|---|
| 測試用 SQL 取出 | `slot` |
| 傳進產品 | `scrape_time=slot.isoformat()` |
| 產品轉成 UTC 後 | `request_time` |
| 產品算的到期時間 | `expire_at = request_time + timedelta(minutes=30)` |
| 測試凍結的現在 | `expire_time = slot + timedelta(minutes=30)` |

`expire_at` 是 `extract_youbike` 裡的區域變數，要執行到那一行才算出來，測試拿不到；所以測試用同樣的算法自己算一次，兩邊才會剛好相等。

#### `now` 停在哪裡，結果差在哪

| `now` 的位置 | `>=`（現行） | `>`（寫錯） | 用處 |
|---|---|---|---|
| 比 expire 早 | 沒過期 | 沒過期 | 分不出 |
| 剛好等於 expire | 過期 | 沒過期 | 只有這裡分得出 |
| 比 expire 晚 | 過期 | 過期 | 分不出 |

#### 範例 1：剛好到期 vs 很久以後

```python
from datetime import datetime, timedelta, timezone

slot = datetime(2026, 9, 24, 23, 0, tzinfo=timezone.utc)
expire_at = slot + timedelta(minutes=30)
for now in (expire_at, datetime(2026, 11, 2, tzinfo=timezone.utc)):
    print(now >= expire_at, now > expire_at)
```

```text
True False
True True
```

第一行剛好到期，`>=` 和 `>` 結果不同；第二行很久以後，兩種寫法都說過期。所以只用過去的 slot，產品被寫成 `>` 也測不出來。

#### 範例 2：真實時鐘一直在走

```python
slot = datetime.now(timezone.utc) - timedelta(minutes=30)
expire_at = slot + timedelta(minutes=30)
now = datetime.now(timezone.utc)      # 產品稍後才讀時鐘
print(now == expire_at, now > expire_at, now - expire_at)
```

```text
False True 0:00:00.000208
```

從算 slot 到讀時鐘已經過了 0.000208 秒，永遠等不到「剛好相等」。這就是要凍結時鐘，而不是用真實時間加減的原因。

#### 範例 3：凍結時鐘（繼承＋monkeypatch）

```python
import sys
from datetime import datetime, timedelta, timezone

import pytest

DateTime = datetime


def is_expired(slot):
    return DateTime.now(timezone.utc) >= slot + timedelta(minutes=30)


slot = datetime(2026, 9, 24, 23, 0, tzinfo=timezone.utc)
fixed_now = slot + timedelta(minutes=30)


class FixedDateTime(datetime):
    @staticmethod
    def now(tz=None):
        return fixed_now.astimezone(tz) if tz else fixed_now


print(DateTime.now(timezone.utc) > fixed_now)

with pytest.MonkeyPatch.context() as monkeypatch:
    monkeypatch.setattr(sys.modules[__name__], "DateTime", FixedDateTime)
    print(DateTime.now(timezone.utc))
    print(is_expired(slot))
    print(is_expired(slot + timedelta(minutes=1)))

print(DateTime.now(timezone.utc) == fixed_now)
```

```text
True
2026-09-24 23:30:00+00:00
True
False
False
```

- `DateTime = datetime`、`is_expired`：模仿產品檔頭 `from datetime import datetime as DateTime` 與過期判斷；`is_expired` 執行時才用名字 `DateTime` 去找。
- `FixedDateTime(datetime)`：其他功能都和 `datetime` 一樣，只有 `now()` 固定回傳；`@staticmethod` 讓 `tz` 直接收呼叫者給的時區，和 worker 的寫法相同。
- 換掉之後，剛好到期的 slot 判成過期（`True`），晚 1 分鐘的 slot 判成沒過期（`False`）；離開 `with` 就還原（最後一行 `False`）。測試裡 `monkeypatch` 是參數，結束時自動還原；`with` 只是讓範例能在 pytest 外跑。

#### 範例 4：類別寫在測試函式裡，讀同一個函式的變數

```python
from datetime import datetime, timedelta, timezone

def test_like():
    slot = datetime(2026, 9, 24, 23, 0, tzinfo=timezone.utc)
    fixed_now = slot + timedelta(minutes=30)

    class FixedDateTime(datetime):
        @staticmethod
        def now(tz=None):
            return fixed_now.astimezone(tz) if tz else fixed_now

    print(FixedDateTime.now(timezone.utc))

test_like()
```

```text
2026-09-24 23:30:00+00:00
```

`fixed_now` 是 `test_like` 的區域變數，寫在同一個函式裡的類別讀得到（closure）；worker 的 `WorkerDateTime` 讀 `set_worker_clock` 裡的 `new_now` 也是同一個機制。

#### 對照本專案

依 2026-11-02 18:15 的存檔。這一段是 Andrew 明確要求後由助理依他的寫法修正：slot 改用 SQL、補上 `monkeypatch.setattr`、入口改傳 `slot.isoformat()`；他寫的 GET0 與 raw0 兩個 assert 保留。

```python
def test_expired_without_raw_is_missing(youbike_test_env,controlled_raw_http_server,monkeypatch):
    control = controlled_raw_http_server
    conn = youbike_test_env
    with conn.cursor() as cursor:
        slot = cursor.execute("SELECT date_trunc('hour', COALESCE(MIN(fetched_start_at),NOW()),'UTC') - INTERVAL '60 minutes' FROM raw_bytes").fetchone()[0]
        # 產品呼叫 DateTime.now(...) 時固定回傳 expire_time（slot 剛好到期的那一刻）
        expire_time = slot + timedelta(minutes=30)
        class NewDateTime(datetime):
            @staticmethod
            def now(tz=None):
                return expire_time.astimezone(tz) if tz else expire_time

        monkeypatch.setattr(youbike_module, "DateTime", NewDateTime)
        youbike_module.extract_youbike(url=control["url"],scrape_time=slot.isoformat())
        count = cursor.execute("SELECT count(*) FROM raw_bytes WHERE fetched_start_at = %s", (slot,)).fetchone()[0]
        assert control["get_count"] == 0
        assert count == 0
```

結果：第三個測試 1 passed；把 `>=` 改成 `>` 的產品副本失敗在 `assert 1 == 0`（到期那一刻去發了 HTTP），代表等號邊界測得到；整個測試檔 3 passed，沒有殘留 worker。

#### 容易混淆的地方

1. **改 `now` 不是做「現在−30」：** 是把產品讀到的現在固定在 slot＋30 分鐘，不管測試哪天跑都一樣。
2. **−60 和 +30 不是互相抵消：** 兩者算的是兩個不同的值。−60 是 SQL 挑一個沒有 raw 的 slot，改成 −30 也可以，一樣對齊、一樣早於最早的 raw；+30 是算凍結的現在，不能省。只用一個值時，`now = slot` 得到 `False`（沒過期，產品會去抓），`now = slot + 30` 才是 `True`。
3. **`monkeypatch.setattr(youbike_module, "DateTime", NewDateTime)` 換的是模組上的名字：** 不是覆蓋整個模組，也不是直接改 `now`。內建型別的方法本來就改不了：`TypeError: can't set attributes of built-in/extension type 'datetime.datetime'`。測試結束自動換回。
4. **類別放在測試函式裡：** `now()` 被呼叫時才讀外層的 `expire_time`。VS Code 標「未定義」，是因為還沒寫賦值那一行。放在函式外或包成 fixture，都得另外想辦法把 slot 傳進去，反而更繞。
5. **slot 要保持 datetime：** `.isoformat()` 只在傳進產品時用。先轉字串再加時間會出錯：`TypeError: can only concatenate str (not "datetime.timedelta") to str`。
6. **`from datetime import datetime as timezone` 的 `timezone` 其實是 `datetime`：** `timezone.now()` 沒有時區（`tzinfo` 是 `None`），產品會拒絕；「現在−30 分鐘」也不是對齊整點或半點的 slot。
7. **不要把 now 設成 slot 本身：** 那代表「還在時段內」，產品會去抓；第一個測試的 worker 正是用 `--now` 等於 slot 讓產品去抓。
8. **只測「過期」可以不改時鐘：** 用過去的 slot 也會走 missing，但測不到等號邊界；HTML 現行驗收要邊界，Andrew 11/02 選擇維持。

一句話記法：讓產品看到「剛好到期」的那一刻——時間由測試凍結，名字換在產品模組上，類別寫在測試函式裡。

核對依據：範例都在本機 Youbike/.venv（Python 3.9.6）獨立執行；專案結果依 2026-11-02 18:15 的存檔，第三個測試與 `>` 副本對照都在 youbike_test 實跑（副本對照會在該 slot 寫入一組測試資料）。第三個情境還差用 caplog 核對 missing 紀錄，正式情境仍 2/3；本筆記不增加 D11 驗收完成數。

## 5. Airflow 重試與排程對帳

### 主題重點

- 重試由 Airflow 負責：`retries=4`（最多 5 次），退避約 66、171、324、600 秒，600 秒上限實際生效；Python 只做單次。退避要自己開 `retry_exponential_backoff`：Airflow 3.3.2 它是倍數，沒寫就是固定間隔，`max_retry_delay` 也不起作用；寫 `True` 會存成 true、讀回來換成 2.0（2026-12-04 氣象 DAG 漏了，已補）。
- `retry_count` 用模板 `{{ ti.try_number - 1 }}` 傳進產品，模板算完是字串，寫入前用 `int()`；`op_kwargs` 的 key 要和函式參數名稱對上，對不上的會被默默丟掉。
- 用 Airflow 跑 dbt 靠 `BashOperator`：`bash_command` 是一段交給終端機跑的文字，不是 function；dbt 程式（`.venv-dbt/bin/dbt`）用標籤找到 `dbt/tests/` 裡自己寫的 SQL，Airflow 看結束碼判斷成敗。每個檔的 `dag_id` 不能重複：重複時只會留下一個，沒有錯誤也沒有警告（2026-11-24）。
- 排程對帳：`generate_series` 列出應該有的 slot，再用 `NOT EXISTS` 找出缺的；缺口記成 missing（2026-11-10 起由 `record_missing` 寫入）。
- 自訂 `RetryPolicy.evaluate` 要照 Airflow 的參數寫：`(self, exception, try_number, max_tries, context=None)`。Airflow 用關鍵字呼叫，少寫參數會丟 `TypeError`，被 Airflow 接住後改走預設（任何錯都重試），task 不會因此失敗，所以看不出來（2026-12-04）。
- 排程時間要對上游真正的發布時間：氣象署整點觀測最早 :08、常常 :18 才發布，:20 只剩約 2 分鐘，改成 :23。改 `schedule` 存檔時，Airflow 會立刻補跑最近錯過的那一格。Airflow 實際用的設定，查 metadata 的 `serialized_dag`，不是看檔案（2026-12-04）。

### 2026-10-08 D10：Airflow有限重試的實際證據

- DAG省略url參數，官方網址僅由產品函式預設值提供。故障入口用一次性Airflow程序代理指向本機拒絕連線端點，沒有修改系統代理或.env，也沒有要求增加source_url功能。
- 同一故障run首次加4次重試，共5次；前四次觀察到up_for_retry，第五次task／DagRun最終failed。五份原生attempt log均記錄ProxyError，沒有第六次；這是ConnectionError驗證，不宣稱收到503。
- 框架允許等待66、171、324、600秒；實際間隔約66.750、171.824、325.120、600.202秒。退避含jitter，scheduler延遲另計；600秒上限實際生效。
- 正常環境恢復後，14:30 slot首次成功：raw 1列／949673 bytes、來源1813站／response1813列。catchup=False未補昨天缺失時段。本次相關既有pytest回歸8 passed（1既有LibreSSL warning）。
- D10完成，核心1/8、驗收7/36、Phase2 2/4。D11待處理跨程序slot排他與入口raw重播；已採用下一個30分鐘slot開始即過期，過期無raw記missing、不可抓現在snapshot假回補，已有raw仍可重播。

限制：此證據證明實際重試上限／退避／原生日誌，不等於所有HTTP狀態都經過真實scheduler故障；分類另有既有policy方向檢查。完整ops run觀測留在D12，未宣稱exactly-once。

#### 指數退避要自己開：沒寫就是固定間隔（2026-12-04 補）

- Airflow 3.3.2 的 `retry_exponential_backoff` 是倍數，預設 0，也就是不退避，每次都等 `retry_delay`；`max_retry_delay` 只在退避時用來設上限（`airflow/models/taskinstance.py` 的 `next_retry_datetime`）。
- 寫 `True`：存進 metadata 時是 `true`，讀回來換成 2.0（`airflow/serialization/serialized_objects.py`），所以 `youbike_realtime.py` 第 40 行有效。
- 實際等待（用 Airflow 自己的 `next_retry_datetime` 在一個假的 task 上算）：沒退避是 60、60、60、60 秒，共 240 秒；寫 `True` 是 95、216、308、573 秒，共 1,192 秒。第 n 次落在 60×2^(n−1) 秒到它的兩倍之間，用 DAG、task、時間算 hash 分散開（jitter），所以每個 task 的秒數不一樣；上面的 66、171、324、600 也是這樣來的。
- 12/04 檢查時發現氣象 DAG 的 fetch 沒寫這個參數，第 36 行的 `max_retry_delay=600` 等於沒用；Andrew 照建議 17:06 加上。

核對依據：2026-12-04 讀 Youbike/.venv-airflow 的 Airflow 3.3.2 原始碼，等待秒數在 scratchpad 實跑；metadata 的 `serialized_dag` 用唯讀連線查。

### 2026-11-04：retry_count 怎麼從 Airflow 傳進產品，為什麼要傳、為什麼加 int()

問題：DAG 的 `"retry_count": "{{ ti.try_number - 1 }}"` 是什麼？重試不是看 Airflow 就好，為什麼要把變數抓進來？參數預設是 `retry_count=0`，為什麼還要寫 `int(retry_count)`？

結論：**這一行請 Airflow 在每次執行前算出「這是第幾次重試」，當成參數交給 `extract_youbike`。** 傳進來不是為了控制重試，重試仍由 Airflow 決定；要傳是因為 D12-B 要求 `run_status` 自己記 `retry_count`。Airflow 傳來的是字串 `"0"`，不是 int；`int()` 不是必要的，但能把型別統一成數字。

#### 這一行怎麼拆

| 片段 | 意思 |
|---|---|
| `op_kwargs` | Airflow 呼叫 `python_callable` 時要帶的具名參數 |
| `"{{ ... }}"` | Jinja 模板；DAG 檔被讀取時只是字串，任務要跑時 Airflow 才算出裡面的值 |
| `ti` | task instance，代表現在這次執行的任務；和 `data_interval_end` 一樣由 Airflow 提供，不用 import |
| `ti.try_number` | 現在是第幾次嘗試，第一次是 1 |
| `- 1` | `retry_count` 記的是重試幾次，第一次還沒重試，所以要是 0 |

`retries=4` 代表最多跑 5 次，傳進去的值依序是 `"0"` 到 `"4"`。

#### 為什麼不是只看 Airflow

只想知道有沒有重試，Airflow 的畫面和 log 就看得到。要傳進來有兩個原因：

- **契約要求：** [dashboard](de_transition_daily_dashboard.html) 的 D12-B 要 `run_status` 記 `retry_count`。
- **函式自己不知道：** `extract_youbike` 是普通 Python 函式，命令列和測試也直接呼叫它，所以數字要由外面傳進來。不傳的話欄位一直是預設值 0，真的重試過的那筆也顯示 0。

這個欄位和 Airflow 確實重複：每次嘗試都會新增一筆 run，同一個 `scheduled_at` 有幾筆，大致就看得出跑了幾次。`retry_count` 多給的是兩件事：

- **分得出重試和手動重跑：** 手動重跑也會多一筆，但它的 `retry_count` 是 0。
- **查詢方便：** 用 SQL 查 `run_status` 就看得到，不用再去對 Airflow。

決定（2026-11-04）：Andrew 選擇保留這個欄位。HTML 原本只要求「記 retry_count」；「DAG 用 `ti.try_number - 1` 傳進來」是助理補的做法，同日由 Andrew 確認採用。

#### 範例 1：模板算出來是字串

```python
from jinja2 import Template

class FakeTI:
    try_number = 3

rendered = Template("{{ ti.try_number - 1 }}").render(ti=FakeTI())
print(repr(rendered), type(rendered).__name__)
print(int(rendered))
```

```text
'2' str
2
```

`FakeTI` 只是假裝成 Airflow 的 `ti`，讓範例不用開 Airflow 也能跑。算出來的 `'2'` 有引號，是字串；`int()` 才把它變成數字。這段不放進專案，Airflow 會自己處理模板。

#### 範例 2：沒傳 vs 有傳

```python
def save_order(log, retry_count=0):
    log.append(retry_count)

no_pass = []
for try_number in [1, 2]:
    save_order(no_pass)

passed = []
for try_number in [1, 2]:
    save_order(passed, retry_count=try_number - 1)

print('沒傳：', no_pass)
print('有傳：', passed)
```

```text
沒傳： [0, 0]
有傳： [0, 1]
```

迴圈代表 Airflow，只有它知道第幾次；`save_order` 代表產品函式。第 2 次明明是重試，沒傳就記成 0。

#### 範例 3：字串也寫得進 integer 欄位

在 `Youbike/` 底下執行，用暫存表，連線結束就消失：

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]
with psycopg.connect(dsn, autocommit=True) as conn:
    conn.execute("CREATE TEMP TABLE runs (retry_count integer NOT NULL DEFAULT 0)")
    conn.execute("INSERT INTO runs (retry_count) VALUES (%s)", ("2",))
    row = conn.execute("SELECT retry_count, pg_typeof(retry_count)::text FROM runs").fetchone()
    print(row)
```

```text
(2, 'integer')
```

傳進去的是字串 `"2"`，PostgreSQL 自己轉成了整數，所以不加 `int()` 也寫得進去。

#### 範例 4：字串在 Python 裡不能和數字比

```python
retry_count = "2"
print(int(retry_count) > 0)
try:
    print(retry_count > 0)
except TypeError as error:
    print(error)
```

```text
True
'>' not supported between instances of 'str' and 'int'
```

這就是建議加 `int()` 的原因：同一個參數可能是 int 也可能是 str，先統一成數字，之後在 Python 裡比較或計算才不會出錯。

#### 對照本專案

依 2026-11-04 16:09 的存檔。

| 位置 | 寫法 |
|---|---|
| `src/extract/youbike.py` 的參數 | `retry_count=0` |
| `src/extract/youbike.py` 寫 running 的 INSERT | 多寫 `retry_count` 欄位，值是 `int(retry_count)` |
| `dags/youbike_realtime.py` 的 `op_kwargs` | `"retry_count":"{{ti.try_number-1}}"` |

| 誰呼叫 | 傳進來的值 | 型別 |
|---|---|---|
| 命令列、測試（沒傳） | `0` | int |
| Airflow | `"0"` | str |

真實 Airflow 的 11/04 16:00 那次：

| 看哪裡 | 值 |
|---|---|
| Airflow 算出的 `op_kwargs` | `{'retry_count': '0', 'scrape_time': '2026-11-04 08:00:00+00:00'}` |
| Airflow 的 `try_number` | 1 |
| 正式庫的 `run_status.retry_count` | 0 |

`scrape_time` 走同一個模板機制，也是字串，所以產品才有 `isinstance(scrape_time, str)` 那段轉換。

如果來源第一次回 503，依程式推演會是這樣（這個情況還沒真的發生過）：

```text
第一次：extract_youbike(scrape_time=這個 slot, retry_count="0")
        丟出 HTTPError，run_status 新增一筆 failed，retry_count = 0

重試：  extract_youbike(scrape_time=同一個 slot, retry_count="1")
        這次成功，run_status 再新增一筆 succeeded，retry_count = 1
```

#### 容易混淆的地方

1. **`retry_count=0` 不代表傳進來的是 int：** 0 只是沒人傳值時的預設值。
2. **傳值不是控制重試：** 要不要重試、等多久，還是 `retries` 和 `Retry_Policy` 決定。
3. **`- 1` 不能拿掉：** `try_number` 從 1 開始，拿掉的話第一次執行就記成重試 1 次。
4. **不用在專案裡 import jinja2：** Airflow 自己處理模板，範例 1 只是示範。`{{ti.try_number-1}}` 和 `{{ ti.try_number - 1 }}` 一樣，空格不影響。
5. **寫得進去是 PostgreSQL 在轉型：** 不是 Python 幫忙。字串 `"abc"` 會被 PostgreSQL 拒絕（`InvalidTextRepresentation`）。
6. **DAG 和函式的參數名要對上：** DAG 多了這一項而函式沒有這個參數時，不會報錯。PythonOperator 會依函式的參數過濾 `op_kwargs`，對不上的 key 直接丟掉，欄位就一直是預設值 0，所以不能只看到 0 就當作有傳進來。自己直接呼叫函式才會報 `TypeError`。（2026-11-04 更正：原本寫 DAG 先上線會報 `TypeError`，Airflow 3.3.2 實跑不會。）
7. **參數放第一個目前沒有影響：** 現有呼叫都用名字傳。如果有人直接寫 `extract_youbike("http://...")`，網址會被當成 `retry_count`。

一句話記法：Airflow 知道第幾次，函式不知道，所以要傳；模板算完是字串，寫進資料庫前用 `int()` 統一。

核對依據：範例 2、3、4 在本機 Youbike/.venv（Python 3.9.6）獨立執行，範例 3 連 youbike_test 但只用暫存表；範例 1 在 Youbike/.venv-airflow（Python 3.12.13）執行，因為 .venv 沒有 jinja2。16:00 的 `op_kwargs` 與 `try_number` 查自 Airflow metadata，`retry_count` 查自正式庫。那次跑的是 16:09 之前的存檔，16:09 的存檔要到下一次排程才上線。只驗證到第一次嘗試；`retry_count` 大於 0 的情況還沒實際發生過。本筆記不增加 D12 驗收完成數。

### 2026-11-04：generate_series 和 expect.slot，先列出應該有的時間，再找缺少的

問題：`generate_series(...) AS expect(slot)` 是什麼？`expect.slot` 是怎麼來的，要怎麼用？

結論：**`generate_series(開始, 結束, 間隔)` 會產生一串值，一個值一列，不用先有資料表。`AS expect(slot)` 替這串值取名字：整組叫 `expect`，裡面那一欄叫 `slot`，後面用 `expect.slot` 拿到這一列的值。** 它只負責列出「應該有的」，要知道缺哪些，還要用 `NOT EXISTS` 去比對別的表。

`expect` 和 `slot` 都是自己取的。聊天裡的範例叫 `expected`，這裡照 Andrew 11/04 18:30 的存檔寫 `expect`，效果一樣。

#### 這段怎麼拆

| 片段 | 意思 |
|---|---|
| `generate_series(開始, 結束, 間隔)` | PostgreSQL 內建函式，從開始每次加一個間隔，超過結束就停；寫在 `FROM` 裡，用起來像一張表 |
| `TIMESTAMPTZ '2026-01-01 09:00+00'` | 告訴 PostgreSQL 這段文字是含時區的時間；`+00` 是 UTC，`+08` 是台北 |
| `INTERVAL '1 hour'` | 一段時間長度 |
| `AS expect(slot)` | 括號外是這組資料的名字，括號內是欄位的名字 |
| `expect.slot` | `expect` 這組資料的 `slot` 欄，和 `d.due_at` 是同一種寫法 |

#### 範例 1：不用資料表就能產生資料

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]

with psycopg.connect(dsn, autocommit=True) as conn:
    print(conn.execute("SELECT n FROM generate_series(1, 3) AS nums(n)").fetchall())
    print(conn.execute("SELECT n FROM generate_series(1, 7, 2) AS nums(n)").fetchall())

    rows = conn.execute(
        """
        SELECT t.slot
        FROM generate_series(
            TIMESTAMPTZ '2026-01-01 09:00+08',
            TIMESTAMPTZ '2026-01-01 10:45+08',
            INTERVAL '30 minutes'
        ) AS t(slot)
        """
    ).fetchall()
    print([r[0].strftime("%H:%M") for r in rows])
```

```text
[(1,), (2,), (3,)]
[(1,), (3,), (5,), (7,)]
['09:00', '09:30', '10:00', '10:30']
```

數字省略間隔時是 1。結束點剛好落在格子上才會出現，所以第二行有 7；時間那行的下一格是 11:00，超過 10:45，所以停在 10:30。

#### 範例 2：`AS expect(slot)` 取的兩個名字

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]

with psycopg.connect(dsn, autocommit=True) as conn:
    for sql in [
        "SELECT * FROM generate_series(1, 2)",
        "SELECT * FROM generate_series(1, 2) AS expect",
        "SELECT * FROM generate_series(1, 2) AS expect(slot)",
    ]:
        cursor = conn.execute(sql)
        print([column.name for column in cursor.description], cursor.fetchall())

    try:
        conn.execute("SELECT expected.slot FROM generate_series(1, 2) AS expect(slot)")
    except psycopg.Error as error:
        print(type(error).__name__, str(error).splitlines()[0])
```

```text
['generate_series'] [(1,), (2,)]
['expect'] [(1,), (2,)]
['slot'] [(1,), (2,)]
UndefinedTable missing FROM-clause entry for table "expected"
```

前三行是欄位名和資料：

- **不取名：** 欄位叫 `generate_series`。
- **只寫 `AS expect`：** 欄位也跟著叫 `expect`，沒有 `slot`。
- **寫 `AS expect(slot)`：** 欄位才叫 `slot`。

最後一行是名字對不上：`AS` 後面叫 `expect`，卻去拿 `expected.slot`，PostgreSQL 找不到這個名字。

#### 範例 3：用 `expect.slot` 找出兩張表都沒有的時間點

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]

with psycopg.connect(dsn, autocommit=True) as conn:
    conn.execute("CREATE TEMP TABLE deliveries (due_at timestamptz PRIMARY KEY)")
    conn.execute("CREATE TEMP TABLE receipts (due_at timestamptz PRIMARY KEY)")
    conn.execute("INSERT INTO deliveries VALUES ('2026-01-01 09:00+00'), ('2026-01-01 10:00+00')")
    conn.execute("INSERT INTO receipts VALUES ('2026-01-01 11:00+00')")
    rows = conn.execute(
        """
        SELECT expect.slot
        FROM generate_series(
            TIMESTAMPTZ '2026-01-01 09:00+00',
            TIMESTAMPTZ '2026-01-01 12:00+00',
            INTERVAL '1 hour'
        ) AS expect(slot)
        WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.due_at = expect.slot)
          AND NOT EXISTS (SELECT 1 FROM receipts r WHERE r.due_at = expect.slot)
        ORDER BY expect.slot
        """
    ).fetchall()
    print(len(rows), [r[0].strftime("%H:%M %Z") for r in rows])
```

```text
1 ['20:00 CST']
```

可以想成一列一列比對：

| `expect.slot`（UTC） | deliveries | receipts | 結果 |
|---|---|---|---|
| 09:00 | 有 | 沒有 | 不留 |
| 10:00 | 有 | 沒有 | 不留 |
| 11:00 | 沒有 | 有 | 不留 |
| 12:00 | 沒有 | 沒有 | 留下 |

`expect.slot` 在這段有三種用法：

- **`SELECT expect.slot`：** 把這個時間印出來。
- **`d.due_at = expect.slot`：** 拿這一列的時間去另一張表查。輪到 09:00 時，這句就是在問「deliveries 有沒有 09:00」。
- **`ORDER BY expect.slot`：** 照時間排序。

`SELECT 1` 的 1 沒有特別意思，`EXISTS` 只看查不查得到列。留下的 12:00 UTC 就是台北 20:00；連線的時區是台北，所以印成 `20:00 CST`。

#### 範例 4：為什麼要寫 `expect.slot`，不要只寫 `slot`

這裡故意把欄位取成和 deliveries 一樣的 `due_at`。

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]

with psycopg.connect(dsn, autocommit=True) as conn:
    conn.execute("CREATE TEMP TABLE deliveries (due_at timestamptz PRIMARY KEY)")
    conn.execute("INSERT INTO deliveries VALUES ('2026-01-01 09:00+00'), ('2026-01-01 10:00+00')")
    sql = """
        SELECT count(*)
        FROM generate_series(
            TIMESTAMPTZ '2026-01-01 09:00+00',
            TIMESTAMPTZ '2026-01-01 12:00+00',
            INTERVAL '1 hour'
        ) AS expect(due_at)
        WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.due_at = {right_side})
    """
    print("expect.due_at:", conn.execute(sql.format(right_side="expect.due_at")).fetchone()[0])
    print("due_at:", conn.execute(sql.format(right_side="due_at")).fetchone()[0])
```

```text
expect.due_at: 2
due_at: 0
```

11:00、12:00 明明沒有，只寫 `due_at` 卻查出 0 個，而且不會報錯。子查詢會先找自己這層的表，所以這句變成 `d.due_at = d.due_at`，只要 deliveries 有資料就成立。前面加上 `expect.` 才是外面這一列的時間。

#### 範例 5：起點決定查到什麼

deliveries 有 09:00、10:00、11:00，真正缺的只有 12:00，所以正確答案是 1。

```python
from dotenv import dotenv_values
import psycopg

dsn = dotenv_values(".env")["YOUBIKE_TEST_DATABASE_URL"]

with psycopg.connect(dsn, autocommit=True) as conn:
    conn.execute("CREATE TEMP TABLE deliveries (due_at timestamptz PRIMARY KEY)")
    conn.execute("INSERT INTO deliveries VALUES ('2026-01-01 09:00+00'), ('2026-01-01 10:00+00'), ('2026-01-01 11:00+00')")
    sql = """
        SELECT count(*)
        FROM generate_series({start}, TIMESTAMPTZ '2026-01-01 12:00+00', INTERVAL '1 hour') AS expect(slot)
        WHERE NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.due_at = expect.slot)
    """
    starts = {
        "對齊": "date_trunc('hour', TIMESTAMPTZ '2026-01-01 09:17+00')",
        "沒對齊": "TIMESTAMPTZ '2026-01-01 09:17+00'",
        "太早": "TIMESTAMPTZ '2025-12-31 09:00+00'",
    }
    for name, start in starts.items():
        print(name, conn.execute(sql.format(start=start)).fetchone()[0])
```

```text
對齊 1
沒對齊 3
太早 25
```

- **對齊：** `date_trunc('hour', ...)` 把 09:17 切回 09:00，結果正確。
- **沒對齊：** 產生的是 09:17、10:17、11:17，每個都比不到資料，全被算成缺少；真正缺的 12:00 反而沒列出來。
- **太早：** 從前一天 09:00 開始，資料開始之前的 24 個時間也被算成缺少。

#### 對照本專案

| 範例 | 專案 |
|---|---|
| `deliveries.due_at` | `raw_bytes.fetched_start_at` |
| `receipts.due_at` | `run_status.scheduled_at` |
| `INTERVAL '1 hour'` | `INTERVAL '30 minutes'`，和排程一樣每 30 分鐘一個 slot |
| 寫死的開始和結束 | 最近 7 天，起點對齊整點，終點 `now() - INTERVAL '30 minutes'`，避開還在跑的 slot |

起點要對齊，是因為正式排程寫入的時間都在 :00 或 :30，差一分鐘就比不到。

[dashboard](de_transition_daily_dashboard.html) 的 D12-D 要的是「查得出應有卻沒有 run 的 slot」。最近 7 天和同時查 `raw_bytes` 是助理的建議，不是 HTML 的字句：11/03 18:30 之前還沒有 run 紀錄，只看 `run_status` 的話，舊 slot 全會被算成缺口。

2026-11-04 查正式庫時，最近 7 天兩張表都沒有的是 11/03 17:30、18:00 兩個 slot。

#### 容易混淆的地方

1. **名字不是關鍵字：** `expect`、`slot` 換成別的也可以，只要 `AS` 後面和使用的地方一致。
2. **`INTERVAL` 的數字和單位都放在引號裡：** `INTERVAL 30 'minutes'` 會報 `syntax error at or near "30"`，要寫 `INTERVAL '30 minutes'`。
3. **時間一定要給間隔：** 少了第三個參數會報 `function generate_series(timestamp with time zone, timestamp with time zone) does not exist`。
4. **三個參數不能全是沒標型別的字串：** 會報 `function generate_series(unknown, unknown, unknown) is not unique`，PostgreSQL 分不出要用哪個版本。其中一個有明確型別就可以，例如第二個參數是 `NOW() - INTERVAL '30 minutes'` 時，前後用字串也跑得動。
5. **開始比結束晚不會報錯：** 只會回 0 列，看起來像「沒有缺口」。查到 0 列時要先確認範圍對不對。

一句話記法：`generate_series` 列出應該有的時間，`AS expect(slot)` 替它取名，`expect.slot` 拿這個時間去別的表比對。

核對依據：範例都在本機 Youbike/.venv（Python 3.9.6）獨立執行，要在 `Youbike/` 底下跑才讀得到 `.env`；連 youbike_test（PostgreSQL 16.13），只用暫存表。第 2～5 點的訊息和結果也是同一環境實跑。兩個缺口來自 2026-11-04 下午的正式庫查詢，這次沒有重查。本筆記不增加 D12 驗收完成數。

### 2026-11-24：每月對帳 DAG：BashOperator 跑的是一行指令，怎麼跑到自己寫的測試

**一句話：** 這個 DAG 檔只決定「什麼時候跑、跑哪一行指令」。指令啟動 dbt 程式，dbt 用標籤找到 `dbt/tests/` 裡自己寫的 SQL 去跑，Airflow 看結束碼決定 success 或 failed。

問題（Andrew 11/24 依序問）：每月對帳的 DAG 怎麼寫？`Retry_Policy` 那個 class 要留嗎？`test --select tag:...` 要放哪裡？這個檔在做什麼，bash 指令怎麼呼叫到對應的 function？dbt 不是資料夾嗎？排程不是應該跑我開發的測試嗎？

#### 從 Airflow 到自己寫的 SQL

1. 到了 `schedule` 的時間，Airflow 執行 `bash_command` 那段文字，和自己在終端機手打一樣。
2. 指令啟動 dbt 程式（`.venv-dbt/bin/dbt`）。
3. dbt 到 `--project-dir` 的 `tests/` 找貼了 `monthly` 標籤的檔，也就是 `mart_station_hourly_reconcile_full.sql`。
4. dbt 把 `{{ref(...)}}` 換成真正的表名，其餘一字不差，送到正式庫。
5. 查到 0 列回結束碼 0，task 是 success；查到任何一列回 1，task 是 failed（判斷規則見第 7 主題 D17 那則）。

#### BashOperator 沒有呼叫 function

| | 寫什麼 | Airflow 做什麼 |
|---|---|---|
| `PythonOperator`（realtime 的擷取） | `python_callable=extract_youbike` | 呼叫 Python function |
| `BashOperator`（dbt） | `bash_command="..."` | 把這段文字交給終端機跑 |

從專案的 DAG 印出 Airflow 實際拿到的值，型別是 `str`（路徑縮寫）：

```text
set -a; . <Youbike>/.env; set +a; <Youbike>/.venv-dbt/bin/dbt test --select tag:monthly --target production --project-dir <Youbike>/dbt --profiles-dir <Youbike>/dbt
```

| 這一段 | 意思 |
|---|---|
| `set -a; . .../.env; set +a;` | 把 `.env` 載進來，dbt 的 `env_var` 才讀得到連線設定 |
| `.../.venv-dbt/bin/dbt` | 要執行的程式 |
| `test` | 只跑測試，不建表 |
| `--select tag:monthly` | 只跑貼了這個標籤的測試 |
| `--target production` | 用 profiles.yml 的哪一組連線 |
| `--project-dir`、`--profiles-dir` | dbt 專案和 profiles.yml 在哪個資料夾 |

DAG 檔裡寫成三段 f-string，中間沒有逗號，Python 會接成一行；`{youbike_root}` 換成專案路徑。

#### 兩個都叫 dbt：資料夾和程式

| | `Youbike/dbt/` | `Youbike/.venv-dbt/bin/dbt` |
|---|---|---|
| 是什麼 | 資料夾，自己寫的 dbt 專案 | 檔案，dbt 程式，pip 安裝時產生 |
| `ls -ld` | `drwxr-xr-x`（`d`＝資料夾） | `-rwxr-xr-x`（`x`＝可以執行） |

程式檔只有 6 行，真正被呼叫的 function 是 dbt 自己的 `cli()`，`sys.exit(...)` 把結果變成結束碼：

```python
from dbt.cli.main import cli
if __name__ == '__main__':
    sys.argv[0] = sys.argv[0].removesuffix('.exe')
    sys.exit(cli())
```

- **和 pytest 一樣：** `python -m pytest` 是工具，`tests/unit/test_*.py` 是自己寫的測試；`.venv-dbt/bin/dbt test` 是工具，`dbt/tests/*.sql` 是自己寫的測試。
- 直接執行資料夾會得到 `permission denied: ./dbt`。

#### 標籤寫在兩個地方

| 地方 | 寫什麼 | 作用 |
|---|---|---|
| 測試檔第 1 行 | `{{config(tags=['monthly'])}}` | 替這個測試貼標籤 |
| `bash_command` 裡 `dbt` 的後面 | `test --select tag:monthly` | 只跑貼了標籤的測試 |

寫進 `DAG(...)` 的括號會變成語法錯誤：那裡只能放 `名字=值` 的 Python 參數，`test --select ...` 是終端機指令。

#### 範例：咖啡店每週盤點（獨立 Airflow 3.3.2 實跑）

```python
with DAG(
    dag_id="cafe_weekly_stocktake",
    schedule="15 4 * * 1",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="full_stocktake",
        bash_command=f"set -a; . {ENV}; set +a; {DBT} test --select tag:weekly --project-dir {PROJECT} --profiles-dir {PROJECT}",
    )
```

```text
## 帳面和實際一致
Found 2 data tests
1 of 1 PASS stocktake_full
Command exited with return code 0
DagRun state=success
## 實際少一杯（指令多加 --vars '{lost_one: true}'）
1 of 1 FAIL 2 stocktake_full
Command exited with return code 1
DagRun state=failed
```

`FAIL 2`：帳面 `(mocha, 3)` 和實際 `(mocha, 2)` 各多出一列。

#### schedule 的五欄

依序是分、時、幾號、月、星期幾，`*` 代表每一個。DAG 的 `start_date` 用 UTC，所以時間是 UTC，台北要加 8 小時。

| schedule | 意思 | 從 11/24 06:00 UTC 起算的三次 |
|---|---|---|
| `*/30 * * * *` | 每 30 分鐘 | 11/24 06:30、07:00、07:30 |
| `15 4 * * 1` | 每週一 04:15 | 11/30、12/07、12/14 |
| `30 2 1 * *` | 每月 1 號 02:30 | 12/01、01/01、02/01 |

每月對帳的分鐘要避開 `:00`、`:30`：新一批剛進來時，int 是 view，馬上看得到新資料，mart 卻還沒更新，對帳會誤報不一致。這一點是照邏輯推的，沒有實測。

#### 容易踩到的

- **`dag_id` 重複：** 複製 realtime DAG 當每月 DAG 的起點時，要先改 `dag_id` 再改其他地方。兩個檔用同一個 `dag_id`，獨立 Airflow 實跑的結果是沒有 import error、沒有 warning，只留下一個，而且每次重新讀檔會互換：

```text
## 兩個檔第一次被讀到     -> 留下 */30 * * * *
## 重存每 30 分鐘那個檔   -> 留下 15 4 1 * *
## 再重存每月那個檔       -> 留下 */30 * * * *
```

- **`Retry_Policy` 不用留：** 它只認 `requests` 的錯誤（Timeout、ConnectionError、HTTP 429 和 5xx），其他一律不重試。dbt 失敗時 `BashOperator` 丟的是 `airflow.sdk.exceptions.AirflowException: Bash command failed. The command returned a non-zero exit code 1.`，掛上去也沒有作用。
- **新 DAG 預設暫停：** 專案的 `airflow.cfg` 是 `dags_are_paused_at_creation = True`，要在 UI 打開開關，排程才會跑。

核對依據：咖啡店範例、`dag_id` 互換都是 2026-11-24 在 scratchpad 的獨立 Airflow（SQLite）實跑，沒有碰專案的 Airflow；`bash_command` 的值、dbt 程式檔內容、`airflow.cfg` 設定是當天讀專案檔案得到的；cron 的時間用 croniter 算出來。

### 2026-12-04：氣象 DAG 上線檢查：重試規則的參數、排程時間、改 schedule 會立刻補跑

**一句話：** 框架呼叫你寫的方法時，參數要照框架的寫法；排程時間要對上游真正的發布時間；改 `schedule` 存檔時 Airflow 會補跑錯過的那一格；Airflow 實際用了什麼設定，要查 metadata，不是看檔案。

#### 1. 自訂 RetryPolicy 的 `evaluate` 要照 Airflow 的參數寫

- Airflow 3.3.2 在 `airflow/sdk/execution_time/task_runner.py` 的 `_evaluate_retry_policy` 用關鍵字呼叫：`policy.evaluate(exception=…, try_number=…, max_tries=…, context=…)`。
- 寫成 `def evaluate(self, exception)` 時，多出來的關鍵字讓 Python 丟 `TypeError`；Airflow 接住、記一行「Retry policy evaluation failed, falling back to default behaviour」，改走預設：什麼錯都重試到次數用完。task 不會因此失敗，所以看不出來。
- 正確寫法照 `youbike_realtime.py` 第 15 行：`def evaluate(self, exception, try_number, max_tries, context=None)`。
- 怎麼驗：直接呼叫 Airflow 的 `_evaluate_retry_policy`，把 DAG 裡的 policy 傳進去。12/04 用改好的氣象 DAG 實跑：

| 錯誤 | 結果 |
|---|---|
| `requests.Timeout`、`ConnectionError`、HTTP 503、429 | retry |
| HTTP 404、`ValueError`（超過大小） | fail |

#### 2. 排程時間要對上游真正的發布時間

- 氣象署整點觀測第一次發布在 :08 或 :18。12/04 實查：13:00 那筆 13:09 抓還沒有，13:20 抓到的是 13:18:05 發布的檔；12/03 17:00 那筆 17:09 也還沒有。:20 抓只剩約 2 分鐘，晚一點就抓到上一小時的檔。
- 同一分鐘還有 `youbike_freshness.py`（:20、:50）在 `dbt/` 跑：13:20 兩個都成功，新鮮度檢查 61.5 秒（今天其他輪 48–55 秒）。
- 12/04 改成 :23：發布餘裕約 5 分鐘、跟新鮮度檢查錯開、dbt 約 95 秒在 :30 前結束。
- 業界做法：照上游的發布時間（SLA）排，或用 sensor、資料到了才觸發（data-aware scheduling）。

#### 3. 改 `schedule` 存檔時，Airflow 會立刻補跑錯過的那一格

- 12/04 17:05 把 `20 * * * *` 改成 `23 * * * *` 存檔，Airflow 馬上建了一輪 logical date 16:23 的 run（上一輪是 16:20；16:23 在它之後、在現在之前），成功；之後照 :23 跑。
- B 是比版本增量，多跑一輪結果不變；會對外送東西、或不冪等的 DAG，改排程前要想到這一輪。

#### 4. Airflow 實際用了什麼設定：查 `serialized_dag`

- Airflow 讀 DAG 檔之後，在 metadata 的 `serialized_dag` 表存一份 JSON；scheduler 用的是這份，不是檔案裡的字。
- 12/04 唯讀查：氣象 DAG 17:06:24 那版 `"expression": "23 * * * *"`、`"retry_exponential_backoff": true`；realtime DAG 也是 `true`。
- 存檔後先確認這裡更新了，再說「上線了」。

#### 5. 面試會怎麼問

- 排程時間怎麼決定？上游晚發布怎麼辦？
- 你怎麼確認框架真的用了你寫的設定？
- 自訂的重試規則寫錯了，系統會怎樣？

核對依據：2026-12-04 實查。Airflow 3.3.2（Youbike/.venv-airflow）的 `task_runner.py`、`taskinstance.py`、`serialized_objects.py`；metadata 用唯讀連線查 `dag_run`、`task_instance`、`serialized_dag`；發布時間來自正式庫 `weather_observation` 的 `publish_time`（唯讀）。本筆記不增加驗收完成數。

## 6. Pydantic 來源模型

### 主題重點

- 角色：繼承 `BaseModel` 的類別寫規則；`模型.model_validate(dict)` 檢查一筆，回傳模型物件或丟 `ValidationError`；JSON 文字用 `model_validate_json`；整批 list 用 `TypeAdapter(List[模型])`。沒呼叫就沒檢查。
- `model_config = ConfigDict(...)` 管整個模型。YouBike 用 `strict=True`：`"300"`、`True` 不算 int，int 給 float 欄位可以（會變成 float）。
- `extra` 維持預設的 ignore：官方每列有 18 個 key，模型只宣告 10 個，設成 `forbid` 會讓每一列都被擋下。不用 `str_strip_whitespace`，它會改到原值；目前模型用 `pattern=r"\S"` 擋只有空白的文字。
- `YoubikeStations = TypeAdapter(Annotated[List[YoubikeStation], Field(min_length=1)])` 一次驗整批：不是 list 報 `list_type`，空的報 `too_short`，某列不是 object 報 `model_type`；錯誤的 `loc` 寫出第幾列、哪個欄位；1,824 站約 4 毫秒。
- `ValidationError` 是 `ValueError` 的子類：`extract_youbike` 照樣記 failed 再往外丟，Airflow 照舊不重試。
- alias：API 的名字只留在模型（`Field(alias="sno")`），程式和資料庫一律用 `station_id` 這類名字（2026-11-10 起）。
- 現況：2026-11-09 已接進產品（`check_json` 移除，`load_youbike` 入口整批驗）；2026-11-10 起屬性改用資料庫名字。下面 11/09 的範例保留當時的 API 名字寫法。
- 氣象回應的值全是字串：型別寫什麼，pydantic 就轉成什麼；`-99`、`X` 這類記號不是數字，要在轉換之前先換成 `None`，記號另外存一欄（2026-11-26）。
- 多層 JSON：`AliasPath` 每一格往下走一層，字串在 dict 找鍵、數字在 list 拿位置（從 0 算）；座標照位置拿 WGS84，再用 `coordinate_name: Literal["WGS84"]` 比對名稱，順序一換就擋下（2026-11-26）。
- class 有寫的欄位，JSON 一定要有而且要對；JSON 多出來的直接忽略；清單裡只要有一站少了必填欄位，整份就失敗（2026-11-26）。12-17 補：天氣與 YouBike 改成逐列隔離，`Weather_Response.stations` 改成 `List[Any]` 只收原文，每站由 `partition_rows` 驗；一站壞了只有那站進 quarantine，壞列超過 1% 才整批擋（見第 11 節）。
- 要同時看好幾個欄位、或要看整份檔才判斷得出對錯的規則，用 `@model_validator(mode="after")`：拿到轉好型別的 `self`，合格一定要 `return self`；整份的規則（不重複、年份）要包一層整份的模型，預期的年份從外面傳進去（2026-12-08）。
- alias 只在輸入的名字跟欄位名不一樣時才寫：外層模型（`Office_Calendar` 的 `year`、`days`）是自己的程式傳進去的，名字跟欄位一樣就不用寫；沒寫 alias，key 就要跟欄位名一模一樣（2026-12-08）。
- 來源多加欄位，pydantic 不會報錯（多的直接忽略），要自己比：`match_schema_drift(origin, now, source, raw_id)` 把這份 raw 每一層實際出現的 key（`now`，是 Python dict，不是 JSON）跟基準（`origin`）逐層比，多的記 warning、帶來源和 raw 的 id；少了必要欄位仍由模型擋（2026-12-14）。12-17 補：同日 Andrew 評估後整段拿掉（code 與 HTML），`schema_drift.py` 已不存在；下面 12/14 那則只留當時紀錄。

### 2026-11-09：Pydantic 和 model_validate 的關係：類別寫規則，model_validate 執行檢查；接收什麼、回傳什麼

問題：Pydantic 和 `model_validate` 是什麼關係？

結論：**Pydantic 是套件；繼承 `BaseModel` 的類別把規則寫下來；`model_validate` 是拿一筆資料去照這些規則檢查的入口。** 合格就回傳模型物件，不合格就丟出 `ValidationError`。類別本身只是規則，沒有呼叫 `model_validate` 或其他驗證入口之前，什麼都不會被檢查。

#### 三者的分工

| 角色 | 是什麼 | 誰寫 |
|---|---|---|
| Pydantic | 套件，提供 `BaseModel`、`Field`、`ConfigDict`、`field_validator` 等工具 | 現成的 |
| 模型類別（繼承 `BaseModel`） | 寫規則：有哪些欄位、什麼型別、什麼限制 | 你 |
| `模型.model_validate(資料)` | 照類別的規則檢查一筆資料，回傳物件或丟錯 | 你在程式裡呼叫 |

`model_validate` 是 `BaseModel` 內建的 classmethod。類別只要繼承 `BaseModel`，就能直接用 `類別名.model_validate(...)`，不用自己定義。

#### 呼叫 model_validate 時發生什麼

1. 照欄位宣告檢查型別和限制，例如 `ConfigDict(strict=True)`、`Field(ge=0)`。
2. 跑 `@field_validator`：單一欄位的自訂檢查。
3. 所有欄位都過了，才跑 `@model_validator(mode="after")`：拿整筆資料一起檢查。
4. 全部通過就回傳物件；只要有一關沒過，就把所有錯誤收集起來，一次丟出 `ValidationError`。

#### 範例：五種寫法實跑

```python
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator


class Ticket(BaseModel):
    model_config = ConfigDict(strict=True)

    seat: str
    price: int = Field(ge=0)

    @field_validator("seat")
    @classmethod
    def seat_not_blank(cls, value):
        print("  field_validator seat:", repr(value))
        if not value.strip():
            raise ValueError("seat cannot be empty")
        return value

    @model_validator(mode="after")
    def whole_ticket(self):
        print("  model_validator after:", self.seat, self.price)
        return self


print("-- 1. model_validate(dict)")
ticket = Ticket.model_validate({"seat": "A1", "price": 300})
print(type(ticket).__name__, ticket.seat, ticket.price)

print("-- 2. Ticket(...) runs the same checks")
print(Ticket(seat="B2", price=100).model_dump())

print("-- 3. bad data")
try:
    Ticket.model_validate({"seat": "  ", "price": -1})
except ValidationError as error:
    print([(e["loc"], e["type"]) for e in error.errors()])

print("-- 4. model_validate_json")
print(Ticket.model_validate_json('{"seat": "C3", "price": 50}').model_dump())

print("-- 5. model_construct skips validation")
print(Ticket.model_construct(seat="  ", price=-1).model_dump())
```

```text
-- 1. model_validate(dict)
  field_validator seat: 'A1'
  model_validator after: A1 300
Ticket A1 300
-- 2. Ticket(...) runs the same checks
  field_validator seat: 'B2'
  model_validator after: B2 100
{'seat': 'B2', 'price': 100}
-- 3. bad data
  field_validator seat: '  '
[(('seat',), 'value_error'), (('price',), 'greater_than_equal')]
-- 4. model_validate_json
  field_validator seat: 'C3'
  model_validator after: C3 50
{'seat': 'C3', 'price': 50}
-- 5. model_construct skips validation
{'seat': '  ', 'price': -1}
```

1. **`model_validate(dict)`：** 先跑欄位檢查，再跑整筆檢查，回傳 `Ticket` 物件。
2. **`Ticket(...)` 也會檢查：** 直接用類別建立物件，跑的是同一套檢查。差別只在輸入寫法：`model_validate` 收一個 dict，`Ticket(...)` 收具名參數。從 JSON 解出來的 dict 用 `model_validate` 比較直接。
3. **不合格：** `seat` 和 `price` 兩個錯誤一次回報；欄位沒過，`model_validator` 就不會執行。
4. **`model_validate_json`：** 直接收 JSON 字串，解析和檢查一起做。
5. **`model_construct` 不檢查：** 空白座位和負價格都照收。它是給已經確定合法的資料用的，來源資料不要用它。

#### 容易搞混的名字

| 名字 | 是什麼 |
|---|---|
| `model_validate` | classmethod，呼叫它去檢查一筆資料 |
| `model_validator` | 裝飾器，寫在類別裡的整筆資料自訂檢查，在 `model_validate` 執行過程中被呼叫 |
| `field_validator` | 裝飾器，單一欄位的自訂檢查，也在 `model_validate` 執行過程中被呼叫 |
| `TypeAdapter(...).validate_python(...)` | 要檢查的不是模型、而是 list 這類型別時用的入口，例如一次檢查整批 |

（YouBike 的用法整合在本主題的重點。）

一句話記法：類別寫規則，`model_validate` 執行規則；沒呼叫就沒檢查。

核對依據：範例在本機 Youbike/.venv（Python 3.9.6、pydantic 2.13.5）實跑一次；`ValidationError` 是 `ValueError` 子類，是 2026-11-04 在同一環境實測的結果。本筆記不增加驗收完成數。

#### model_validate 接收什麼、回傳什麼（2026-11-09 補）

問題：Pydantic 的 `model_validate` 接收什麼參數、什麼型別？回傳什麼？出錯會怎樣？

結論：**`模型.model_validate(obj)` 是類別方法，第一個參數 `obj` 通常是一個 dict（key 對應欄位名稱）。** 它不接受 JSON 文字，也不接受 list：JSON 文字用 `model_validate_json`，整批 list 用 `TypeAdapter(List[模型])`。

##### 參數

| 參數 | 型別 | 用途 |
|---|---|---|
| `obj`（第一個，照位置傳） | 通常是 `dict`；搭配 `from_attributes=True` 時可以是有屬性的物件 | 要檢查的資料 |
| `strict` | `bool` 或 `None` | 這次呼叫要不要用嚴格模式；`None` 時照類別的 `model_config` |
| `extra` | `"ignore"`、`"allow"`、`"forbid"` 或 `None` | 這次呼叫怎麼處理多出來的 key；`None` 時照 `model_config` |
| `from_attributes` | `bool` 或 `None` | 允許從物件的屬性讀值，例如 dataclass |
| `context` | 任意 | 傳額外資訊給自訂的 validator 用 |
| `by_alias`、`by_name` | `bool` 或 `None` | 欄位有 alias 時，要用 alias 還是欄位名稱去對 key |

簽名裡的 `*` 表示後面的參數只能用關鍵字傳，例如 `strict=True`。

##### 範例：不同輸入、回傳值與錯誤

```python
import inspect
from dataclasses import dataclass
from typing import List

import pydantic
from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError


class Item(BaseModel):
    name: str
    count: int


def show(label, call):
    try:
        result = call()
        print(f"{label:22} -> {result!r} ({type(result).__name__})")
    except ValidationError as error:
        print(f"{label:22} -> {[(e['loc'], e['type']) for e in error.errors()]}")


print("pydantic", pydantic.VERSION)
print("signature:", inspect.signature(Item.model_validate))
show("dict", lambda: Item.model_validate({"name": "pen", "count": 2}))
show("dict, extra key", lambda: Item.model_validate({"name": "pen", "count": 2, "color": "red"}))
show("JSON text", lambda: Item.model_validate('{"name": "pen", "count": 2}'))
show("model_validate_json", lambda: Item.model_validate_json('{"name": "pen", "count": 2}'))
show("list of dicts", lambda: Item.model_validate([{"name": "pen", "count": 2}]))
show("TypeAdapter list", lambda: TypeAdapter(List[Item]).validate_python([{"name": "pen", "count": 2}]))


@dataclass
class Row:
    name: str
    count: int


show("object", lambda: Item.model_validate(Row("cup", 5)))
show("object, from_attributes", lambda: Item.model_validate(Row("cup", 5), from_attributes=True))
show("'5', default", lambda: Item.model_validate({"name": "pen", "count": "5"}))
show("'5', strict=True", lambda: Item.model_validate({"name": "pen", "count": "5"}, strict=True))

item = Item.model_validate({"name": "pen", "count": 2})
print("attribute access:", item.name, item.count, "| model_dump:", item.model_dump())
try:
    Item.model_validate({"name": "pen", "count": "two"})
except ValidationError as error:
    first = error.errors()[0]
    print("isinstance ValueError:", isinstance(error, ValueError), "| error count:", error.error_count())
    print("one error dict keys:", sorted(first))
    print("type/loc/msg/input:", first["type"], first["loc"], first["msg"], repr(first["input"]))
```

```text
pydantic 2.13.5
signature: (obj: 'Any', *, strict: 'bool | None' = None, extra: 'ExtraValues | None' = None, from_attributes: 'bool | None' = None, context: 'Any | None' = None, by_alias: 'bool | None' = None, by_name: 'bool | None' = None) -> 'Self'
dict                   -> Item(name='pen', count=2) (Item)
dict, extra key        -> Item(name='pen', count=2) (Item)
JSON text              -> [((), 'model_type')]
model_validate_json    -> Item(name='pen', count=2) (Item)
list of dicts          -> [((), 'model_type')]
TypeAdapter list       -> [Item(name='pen', count=2)] (list)
object                 -> [((), 'model_type')]
object, from_attributes -> Item(name='cup', count=5) (Item)
'5', default           -> Item(name='pen', count=5) (Item)
'5', strict=True       -> [(('count',), 'int_type')]
attribute access: pen 2 | model_dump: {'name': 'pen', 'count': 2}
isinstance ValueError: True | error count: 1
one error dict keys: ['input', 'loc', 'msg', 'type', 'url']
type/loc/msg/input: int_parsing ('count',) Input should be a valid integer, unable to parse string as an integer 'two'
```

- **dict：** 回傳 `Item` 物件。多出來的 key（`color`）預設會被忽略。
- **JSON 文字：** 報 `model_type`，因為它要的是 dict。同一段文字改用 `model_validate_json` 就可以。
- **list：** 同樣報 `model_type`。整批要用 `TypeAdapter(List[Item]).validate_python(...)`，回傳的是 list。
- **一般物件：** 預設不接受，加 `from_attributes=True` 才會從屬性讀值。
- **嚴格模式：** 預設會把 `'5'` 轉成 `5`；這次呼叫傳 `strict=True` 就會擋下（`int_type`）。寫在類別的 `model_config = ConfigDict(strict=True)`，就是每次呼叫都嚴格。
- **回傳值：** 用 `.name`、`.count` 取值；`model_dump()` 轉回 dict。
- **錯誤：** `ValidationError` 是 `ValueError` 的子類。`error.errors()` 是一個 list，每個錯誤是一個 dict，`type` 是錯誤種類、`loc` 是位置、`msg` 是說明、`input` 是收到的值；`error.error_count()` 是錯誤數量。

一句話記法：`model_validate` 吃 dict、回傳模型物件、錯了丟 `ValidationError`；JSON 文字用 `model_validate_json`，list 用 `TypeAdapter`。

核對依據：範例在本機 Youbike/.venv（Python 3.9.6、pydantic 2.13.5）實跑，簽名取自 `inspect.signature`。18 個 key 的實測用 youbike_test 裡一列真實資料。本筆記不增加驗收完成數。

### 2026-11-09：Pydantic 的 ConfigDict：寫在哪裡、有什麼用

問題：`model_config = ConfigDict(strict=True)` 是什麼？除了 `strict` 還能設定什麼？

結論：**`ConfigDict` 是整個模型的共同設定，寫在類別裡，名字固定叫 `model_config`。** 欄位宣告管「每個欄位是什麼型別、有什麼限制」，`ConfigDict` 管「整個模型怎麼驗證」，例如要不要自動轉型、遇到沒宣告的 key 怎麼辦。

#### 寫法

```python
from pydantic import BaseModel, ConfigDict

class StrictBook(BaseModel):
    model_config = ConfigDict(strict=True)

    pages: int
    price: float
```

- **名字固定：** `model_config` 是 Pydantic 規定的名字，寫成別的名字只是普通的類別屬性，不會生效。
- **它就是 dict：** `ConfigDict(strict=True)` 在執行時等於 `{'strict': True}`，可以用 `StrictBook.model_config` 讀回來。
- **不寫就用預設值。**
- **版本：** 舊版 Pydantic v1 是在類別裡寫 `class Config:`；專案用的是 v2（2.13.5），要用 `ConfigDict`。

#### 常用設定

| 設定 | 預設 | 作用 |
|---|---|---|
| `strict=True` | `False` | 不自動轉型：`"300"` 不算 int、`True` 不算 int、`"9.5"` 不算 float；int 給 float 欄位可以 |
| `extra="ignore"` | 預設就是這個 | 沒宣告的 key 直接丟掉 |
| `extra="forbid"` | — | 有沒宣告的 key 就報 `extra_forbidden` |
| `extra="allow"` | — | 沒宣告的 key 也保留下來 |
| `str_strip_whitespace=True` | `False` | 文字欄位自動去掉前後空白，會改到值 |

#### 範例：五種情況實跑

```python
import warnings

from pydantic import BaseModel, ConfigDict, ValidationError


def check(model, data):
    try:
        print(model.__name__, "accepted", model.model_validate(data).model_dump())
    except ValidationError as error:
        print(model.__name__, "rejected", [(e["loc"], e["type"]) for e in error.errors()])


print("-- 1. strict")


class LaxBook(BaseModel):
    pages: int
    price: float


class StrictBook(BaseModel):
    model_config = ConfigDict(strict=True)

    pages: int
    price: float


for data in ({"pages": "300", "price": "9.5"}, {"pages": True, "price": 10}):
    check(LaxBook, data)
    check(StrictBook, data)

print("-- 2. extra")


class IgnoreExtra(BaseModel):
    title: str


class ForbidExtra(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str


class AllowExtra(BaseModel):
    model_config = ConfigDict(extra="allow")

    title: str


for model in (IgnoreExtra, ForbidExtra, AllowExtra):
    check(model, {"title": "Data", "shelf": "A3"})

print("-- 3. str_strip_whitespace")


class Stripped(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    title: str


check(IgnoreExtra, {"title": "  Data  "})
check(Stripped, {"title": "  Data  "})

print("-- 4. misspelled key")
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")

    class Typo(BaseModel):
        model_config = ConfigDict(strick=True)

        pages: int

check(Typo, {"pages": "300"})
print("warnings:", [str(w.message)[:70] for w in caught])

print("-- 5. read the settings back")
print(StrictBook.model_config)
print(type(ConfigDict(strict=True)).__name__)
```

```text
-- 1. strict
LaxBook accepted {'pages': 300, 'price': 9.5}
StrictBook rejected [(('pages',), 'int_type'), (('price',), 'float_type')]
LaxBook accepted {'pages': 1, 'price': 10.0}
StrictBook rejected [(('pages',), 'int_type')]
-- 2. extra
IgnoreExtra accepted {'title': 'Data'}
ForbidExtra rejected [(('shelf',), 'extra_forbidden')]
AllowExtra accepted {'title': 'Data', 'shelf': 'A3'}
-- 3. str_strip_whitespace
IgnoreExtra accepted {'title': '  Data  '}
Stripped accepted {'title': 'Data'}
-- 4. misspelled key
Typo accepted {'pages': 300}
warnings: []
-- 5. read the settings back
{'strict': True}
dict
```

1. **strict：** 沒設時，`"300"` 被轉成 300、`True` 被轉成 1，資料默默變了；設了 strict 就報 `int_type`、`float_type`。第二組的 `price: 10` 在 strict 下也接受，會變成 `10.0`。
2. **extra：** 同一筆多了 `shelf`，預設丟掉，`forbid` 報錯，`allow` 保留。
3. **str_strip_whitespace：** 沒設時保留原本的空白；設了以後值被改成 `'Data'`。
4. **拼錯不會報錯：** `strick=True` 沒有任何警告，也沒有生效，`"300"` 照樣被轉成 300。寫完可以用 `model_config` 讀回來確認，或拿一筆應該被擋的資料試一次。
5. **讀回設定：** `StrictBook.model_config` 印出 `{'strict': True}`，`ConfigDict(...)` 的型別就是 `dict`。

（YouBike 的用法整合在本主題的重點。）

一句話記法：欄位宣告管單一欄位，`model_config = ConfigDict(...)` 管整個模型；YouBike 用 `strict=True`，其餘保持預設。

核對依據：範例在本機 Youbike/.venv（Python 3.9.6、pydantic 2.13.5）實跑一次。8 個欄位名來自 2026-11-04 對正式庫最新 raw 的唯讀檢查。本筆記不增加驗收完成數。

### 2026-11-09：TypeAdapter 整批驗證：YoubikeStations 怎麼組成、做了什麼、怎麼接進產品

問題：`YoubikeStations = TypeAdapter(...)` 這一行在做什麼？已經有 `YoubikeStation`（BaseModel）的欄位了，為什麼還要它？實際要怎麼接進 `youbike.py`？

結論：**`YoubikeStation` 一次只驗「一個站」，官方回傳的是「一整個 list 的站」。`TypeAdapter` 把「list、至少 1 筆、每一筆都照 `YoubikeStation` 驗」包成一個驗證器，一次呼叫就把整批驗完，錯誤會寫出第幾列、哪個欄位。** 它不是必要的：只用 BaseModel 加迴圈也行，但「批次不能空、要是 list」就得保留手寫判斷。HTML 的 E3-2 要把「非空批次、逐列 object」也集中到模型，所以建議用 TypeAdapter。

現行寫法（`src/extract/youbike_model.py`，2026-11-09 存檔）：

```python
YoubikeStations = TypeAdapter(Annotated[List[YoubikeStation], Field(min_length=1)])
```

#### 為什麼不能只靠 BaseModel

- **整個 list 直接丟給 `YoubikeStation.model_validate`：** 不行。它只收一個 dict，收到 list 就報 `model_type`。
- **用迴圈一列一列丟：** 可以，但整批的規則會漏掉。

```python
import sys

sys.path.insert(0, ".")
from pydantic import ValidationError
from src.extract.youbike_model import YoubikeStation

good = {"sno": "1", "sna": "model check", "sarea": "fixture", "latitude": 25.03, "longitude": 121.56, "Quantity": 6,
        "available_rent_bikes": 2, "available_return_bikes": 4, "act": "1", "srcUpdateTime": "2023-08-01 00:00:00"}


def loop_validate(batch):
    return [YoubikeStation.model_validate(row) for row in batch]


for label, batch in (("list of rows", [good]), ("empty list", []), ("one dict, no list", good)):
    try:
        print(f"{label:18} -> {loop_validate(batch)!r}")
    except ValidationError as error:
        print(f"{label:18} -> {[(e['loc'], e['type'], e['input']) for e in error.errors()]}")
try:
    YoubikeStation.model_validate([good])
except ValidationError as error:
    print(f"{'whole list at once':18} -> {[(e['loc'], e['type']) for e in error.errors()]}")
```

```text
list of rows       -> [YoubikeStation(sno='1', sna='model check', ..., srcUpdateTime='2023-08-01 00:00:00')]
empty list         -> []
one dict, no list  -> [((), 'model_type', 'sno')]
whole list at once -> [((), 'model_type')]
```

（第一行太長，中間以 `...` 省略。）

- **空 list：** 迴圈一次都沒跑，回傳 `[]`、不報錯，空資料會被當成成功。
- **不是 list 而是一個 dict：** 迴圈會去跑 dict 的 key，拿字串 `'sno'` 去驗、報 `model_type`。有擋下，但錯誤看不出真正的問題是「這不是 list」。

| 做法 | 單列規則 | 「批次不能空、要是 list」 |
|---|---|---|
| 只用 `YoubikeStation`＋迴圈 | 模型負責 | 留著 `load_youbike` 原本的手寫判斷 |
| 再加 `YoubikeStations`（TypeAdapter） | 模型負責 | 也由它負責，錯誤寫出第幾列 |

#### TypeAdapter 是什麼

`BaseModel` 只能驗「有欄位的物件」；`TypeAdapter` 可以替任何型別產生驗證器，例如 list、int，或加了限制的型別。常用的兩個方法：

- **`validate_python(資料)`：** 驗 Python 物件，例如 `loads(body)` 得到的 list。
- **`validate_json(文字或 bytes)`：** 直接驗 JSON 原文，解析和驗證一起做。

#### 這一行怎麼組起來（由內往外）

| 片段 | 意思 |
|---|---|
| `YoubikeStation` | 一個站的規則 |
| `List[YoubikeStation]` | 一個 list，裡面每個元素都照上面的規則驗 |
| `Field(min_length=1)` | 這個 list 至少要有 1 個元素 |
| `Annotated[型別, 限制]` | 把限制貼在型別上；不在 BaseModel 類別裡，沒辦法寫 `欄位: 型別 = Field(...)`，所以用這種寫法 |
| `TypeAdapter(...)` | 把整個型別變成驗證器；放在模組最上層，import 時建一次，之後重複使用 |

`List` 和 `Annotated` 從 `typing` 匯入，Python 3.9 可以用；不要用 3.9 不支援的 `int | None` 寫法。

#### validate_python 依序做的事

1. **確認最外層是 list：** 不是就報 `list_type`。
2. **每個元素用 `YoubikeStation` 驗：** 不是 dict 就報 `model_type`，欄位不合規則就報對應的錯。
3. **確認至少 1 筆：** 空的就報 `too_short`。
4. **錯誤全部收集：** 不會遇到第一個錯就停；最後一次丟出 `ValidationError`，每個錯誤的 `loc` 是「第幾列（從 0 開始）、哪個欄位」。
5. **全部通過：** 回傳一個 list，裡面是 `YoubikeStation` 物件；傳進去的原始 dict 不會被改動。

#### validate_python 回傳什麼

全部通過時才有回傳值；只要有一個錯，就不回傳，直接丟 `ValidationError`。回傳值的內容：

| 項目 | 內容 |
|---|---|
| 型別 | 一般的 Python `list` |
| 長度與順序 | 和傳進去的 list 一樣；第幾個站就在第幾個位置 |
| 每個元素 | 一個 `YoubikeStation` 物件，用 `.sno`、`.Quantity` 這種寫法取值 |
| 欄位 | 只有模型宣告的 10 個；官方多給的 8 個 key（`mday`、`infoTime` 等）不會出現在物件裡 |
| 值 | 和原始 dict 相同；只有 float 欄位收到 int 時會變成 float（`25` 變 `25.0`） |
| 原始資料 | 回傳的是新物件，傳進去的 dict 不會被改動，還是 18 個 key |
| 轉回 dict | `物件.model_dump()`，得到只含這 10 個欄位的 dict |

```python
"""Read-only: what validate_python returns, using one real raw body from youbike_test."""
import sys
from json import loads

sys.path.insert(0, ".")
import psycopg
from config import get_env_variable
from src.extract.youbike_model import YoubikeStations

with psycopg.connect(get_env_variable("YOUBIKE_TEST_DATABASE_URL")) as conn:
    conn.read_only = True
    body = bytes(conn.execute("SELECT body FROM raw_bytes WHERE octet_length(body) > 100000 ORDER BY fetched_start_at DESC LIMIT 1").fetchone()[0])
rows = loads(body)
stations = YoubikeStations.validate_python(rows)

print("type:", type(stations).__name__, "| length:", len(stations), "(input", len(rows), ")")
print("same order:", [s.sno for s in stations[:3]] == [r["sno"] for r in rows[:3]])
first = stations[0]
print("element type:", type(first).__name__)
print("attribute access:", first.sno, first.Quantity, first.srcUpdateTime)
dumped = first.model_dump()
print("model_dump keys:", len(dumped), list(dumped))
print("original dict keys:", len(rows[0]), "| dropped:", sorted(set(rows[0]) - set(dumped)))
print("values equal for the 10 fields:", all(dumped[k] == rows[0][k] for k in dumped))
print("new objects, not the input dicts:", first is not rows[0], "| input dict unchanged:", type(rows[0]).__name__, len(rows[0]))

int_lat = dict(rows[0], latitude=25)
converted = YoubikeStations.validate_python([int_lat])[0]
print("int latitude in:", repr(int_lat["latitude"]), "-> out:", repr(converted.latitude))
```

```text
type: list | length: 1824 (input 1824 )
same order: True
element type: YoubikeStation
attribute access: 500101001 28 2026-11-09 15:12:52
model_dump keys: 10 ['sno', 'sna', 'sarea', 'latitude', 'longitude', 'Quantity', 'available_rent_bikes', 'available_return_bikes', 'act', 'srcUpdateTime']
original dict keys: 18 | dropped: ['ar', 'aren', 'infoDate', 'infoTime', 'mday', 'sareaen', 'snaen', 'updateTime']
values equal for the 10 fields: True
new objects, not the input dicts: True | input dict unchanged: dict 18
int latitude in: 25 -> out: 25.0
```

- **只當關卡時：** 回傳值可以不用，原本的 dict 完全沒變，照舊拿去跑 `parse_station`。
- **改用回傳的物件時：** 取值要改成 `.sno` 這種寫法；物件裡只剩 10 個欄位，`parse_station` 用到的也正好是這 10 個，所以不會缺。
- **正式資料的經緯度本來就是 float**，`25` 變 `25.0` 這種轉換實際上不會發生；範例是刻意把一筆改成 int 才看得到。

#### 範例 1：小批次

`good` 是測試裡 `VALID_STATION` 那一筆，`bad_row` 是把它的 `Quantity` 改成 `-1`。

```python
import sys

sys.path.insert(0, ".")
from pydantic import ValidationError
from src.extract.youbike_model import YoubikeStations

good = {"sno": "1", "sna": "model check", "sarea": "fixture", "latitude": 25.03, "longitude": 121.56, "Quantity": 6,
        "available_rent_bikes": 2, "available_return_bikes": 4, "act": "1", "srcUpdateTime": "2023-08-01 00:00:00"}
bad_row = dict(good, Quantity=-1)

result = YoubikeStations.validate_python([good, good])
print("two good rows ->", type(result).__name__, len(result), type(result[0]).__name__, result[0].Quantity)
for label, batch in (("empty list", []), ("one dict, no list", good), ("2nd row is text", [good, "x"]), ("2nd row Quantity -1", [good, bad_row])):
    try:
        YoubikeStations.validate_python(batch)
        print(f"{label:20} -> accepted")
    except ValidationError as error:
        print(f"{label:20} -> {[(e['loc'], e['type']) for e in error.errors()]}")
```

```text
two good rows -> list 2 YoubikeStation 6
empty list           -> [((), 'too_short')]
one dict, no list    -> [((), 'list_type')]
2nd row is text      -> [((1,), 'model_type')]
2nd row Quantity -1  -> [((1, 'Quantity'), 'greater_than_equal')]
```

| 情況 | 錯誤 | 取代 `load_youbike` 的哪個手寫判斷 |
|---|---|---|
| 空 list | `too_short` | `json==[]` |
| 不是 list | `list_type` | `isinstance(json,list)==False` |
| 某一列不是 object | `model_type`，`loc` 是第幾列 | `isinstance(row,dict)` |
| 某一列欄位不合法 | `loc` 同時寫出第幾列、哪個欄位 | `parse_station` 裡的 `check_json` |

#### 範例 2：真實一批（youbike_test 裡最新的一份完整 raw）

```python
"""Read-only: run the saved YoubikeStations adapter on one real raw body from youbike_test."""
import sys
from json import loads
from time import perf_counter
from typing import List

sys.path.insert(0, ".")
import psycopg
from pydantic import Field, TypeAdapter, ValidationError
from typing_extensions import Annotated
from config import get_env_variable
from src.extract.youbike_model import YoubikeStation, YoubikeStations

with psycopg.connect(get_env_variable("YOUBIKE_TEST_DATABASE_URL")) as conn:
    conn.read_only = True
    body = bytes(conn.execute("SELECT body FROM raw_bytes WHERE octet_length(body) > 100000 ORDER BY fetched_start_at DESC LIMIT 1").fetchone()[0])
rows = loads(body)

t = perf_counter()
stations = YoubikeStations.validate_python(rows)
print(f"validate_python: {len(rows)} rows -> {type(stations).__name__} of {type(stations[0]).__name__}, {1000 * (perf_counter() - t):.1f} ms")
t = perf_counter()
stations_json = YoubikeStations.validate_json(body)
print(f"validate_json:   bytes -> {len(stations_json)} stations, {1000 * (perf_counter() - t):.1f} ms")
print("first station:", stations[0].sno, stations[0].Quantity, "| original dict untouched:", type(rows[0]).__name__)

two_bad = [dict(r) for r in rows]
two_bad[3]["Quantity"] = -1
two_bad[7]["sno"] = "   "
try:
    YoubikeStations.validate_python(two_bad)
except ValidationError as error:
    print("two bad rows ->", error.error_count(), "errors:", [(e["loc"], e["type"]) for e in error.errors()])

all_bad = [dict(r, Quantity=-1) for r in rows]
try:
    YoubikeStations.validate_python(all_bad)
except ValidationError as error:
    text = str(error)
    print("every row bad ->", error.error_count(), "errors; str(error) is", len(text), "characters; first line:", text.splitlines()[0])

t = perf_counter()
TypeAdapter(Annotated[List[YoubikeStation], Field(min_length=1)])
print(f"building a new TypeAdapter: {1000 * (perf_counter() - t):.1f} ms")
```

```text
validate_python: 1824 rows -> list of YoubikeStation, 4.4 ms
validate_json:   bytes -> 1824 stations, 6.0 ms
first station: 500101001 28 | original dict untouched: dict
two bad rows -> 2 errors: [((3, 'Quantity'), 'greater_than_equal'), ((7, 'sno'), 'string_pattern_mismatch')]
every row bad -> 1824 errors; str(error) is 372857 characters; first line: 1824 validation errors for list[YoubikeStation]
building a new TypeAdapter: 0.5 ms
```

- **速度：** 1,824 站驗一次 4.4 毫秒，每 30 分鐘跑一次不用擔心。
- **同時有兩列壞掉：** 兩個錯都列出來（第 3 列的 `Quantity`、第 7 列的 `sno`），一次就知道要修哪裡。
- **整批都壞：** 例如官方改了格式，會有 1,824 個錯誤，`str(error)` 長達 37 萬字。
- **建立驗證器：** 0.5 毫秒；放在最上層建一次就好。

#### 接進 youbike.py 時要注意的事

（2026-11-09 已照這裡接上：`check_json` 已移除，`parse_station` 改收模型物件；2026-11-10 起屬性改用資料庫的名字，見 alias 一節。）

1. **放的位置：** 在 `load_youbike` 拿到 `loads(body)` 之後、逐列處理之前，整批先驗一次。原本「空批次、不是 list、某列不是 dict」的手寫判斷可以拿掉；`parse_station` 裡那 10 行 `check_json` 也可以拿掉，之後 `parse_station` 只負責改名和時間轉換。`check_json` 函式本身先留著，`test_check_json` 還在測它。
2. **回傳值怎麼用，二選一：**
   - **只當關卡（改動最小）：** 驗過之後照舊拿原本的 dict 跑 `parse_station`，回傳值不用。
   - **改用回傳的物件：** `parse_station` 要把 `row["sno"]` 這種寫法改成 `row.sno`，改動比較多。
3. **順序不變：** raw 還是先存、先 commit，再驗證。`ValidationError` 是 `ValueError` 的子類，`extract_youbike` 的 except 照樣記 `failed` 和 `error_code` 再往外丟，Airflow 也照舊不重試。
4. **`error_code` 可能很長（建議，不是驗收要求）：** 整批都壞時，37 萬字會整段寫進 `run_status.error_code`。存得進去，只是很肥；如果在意，可以只記 `error.error_count()` 加前幾筆 `error.errors()`。
5. **`validate_json` 可以省掉 `loads`：** 但後面還要用 dict 跑 `parse_station`，所以用 `validate_python(loads(body))` 比較順。
6. **存檔就上線：** `youbike.py` 存檔後下一個 :00 或 :30 就會用到。模型先寫完、測過再接；存檔挑 :01 到 :25 之間，存完馬上跑 `tests/unit`（2026-11-08 12:00–13:00 就因為存到中間版本漏掉 3 個 slot）。

一句話記法：`BaseModel` 驗一個站，`TypeAdapter(List[...])` 驗一整批；錯誤的 `loc` 會告訴你第幾列、哪個欄位。

核對依據：三段範例都在本機 Youbike/.venv（Python 3.9.6、pydantic 2.13.5）用 2026-11-09 存檔的 `youbike_model.py` 實跑；範例 2 讀 youbike_test 的 raw，只讀不寫。毫秒數是單次量測，會隨機器狀態變動。本筆記不增加驗收完成數。

### 2026-11-10：Pydantic alias：API 的名字只留在模型，程式一律用資料庫的名字

問題：`youbike_model.py` 裡加的 `alias` 是做什麼的？

結論：**`alias` 是「這個欄位在輸入資料裡叫什麼名字」。** 官方 API 的欄位名改不了（`sno`、`sna`、`Quantity`、`act`、`srcUpdateTime`），但程式和資料庫想用同一套名字。把對照寫成 `Field(alias="sno")`，讀資料時去 JSON 找 `"sno"`，讀進來之後一律用 `station.station_id`。API 的名字只出現在模型這一個地方，`parse_station`、`load_youbike` 都不再看到它們。

#### YouBike 的對照

| 官方 JSON（alias） | 程式與資料庫 |
|---|---|
| `sno` | `station_id` |
| `sna` | `station_name` |
| `sarea` | `station_area` |
| `Quantity` | `quantity` |
| `act` | `station_active` |
| `srcUpdateTime` | `source_update_time` |
| `latitude`、`longitude`、`available_rent_bikes`、`available_return_bikes` | 兩邊同名，不用 alias |

#### 範例：氣象資料的 tmp、stn

```python
from pydantic import BaseModel, ConfigDict, Field, ValidationError

class Reading(BaseModel):
    model_config = ConfigDict(strict=True)
    temperature: float = Field(alias="tmp")
    station_code: str = Field(alias="stn")

r = Reading.model_validate({"tmp": 21.5, "stn": "A01", "extra": 1})
print(r.temperature, r.station_code)
print(r.model_dump())
print(r.model_dump(by_alias=True))
try:
    Reading.model_validate({"temperature": 21.5, "station_code": "A01"})
except ValidationError as e:
    print([(x["loc"], x["type"]) for x in e.errors()])
```

```text
21.5 A01
{'temperature': 21.5, 'station_code': 'A01'}
{'tmp': 21.5, 'stn': 'A01'}
[(('tmp',), 'missing'), (('stn',), 'missing')]
```

- **第 1 行：** 輸入用 `tmp`、`stn`，讀進來後用 `r.temperature`、`r.station_code` 取值；多出來的 `extra` 預設忽略。
- **第 2、3 行：** 轉回 dict 時預設用程式裡的名字；加 `by_alias=True` 就換回原始名字。
- **第 4 行：** 直接拿程式名字當輸入會被當成缺欄位。輸入一定要用 alias 的名字，錯誤訊息也用 alias 指出是哪一欄。

#### 注意

1. **規則不受影響：** `strict=True`、`pattern=r"\S"`（不能空白）、`ge=0`（不能負數）照樣作用在欄位上，加 alias 只改「去哪裡找值」和「之後叫什麼」。
2. **測試資料照舊用 API 名字：** `test_station_model_quantity` 的 `VALID_STATION` 還是寫 `Quantity`，因為它模擬的是官方 JSON。
3. **和命名統一同一個原則：** 同一個值在程式、資料庫、dbt 只用一個名字；外部來源的名字改不了，就在進門的地方（模型）對照一次。

一句話記法：`Field(alias="外面的名字")`，外面怎麼叫都只寫在模型，裡面一律用自己的名字。

核對依據：範例在本機 Youbike/.venv（Python 3.9.6、pydantic 2.13.5）實跑。專案的模型在 2026-11-10 命名統一時改成 alias 寫法，`tests/unit` 同半小時連跑兩次 16 passed，16:00、16:30 正式擷取都 succeeded。本筆記不增加驗收完成數。

### 2026-11-09：test_station_model_quantity 在測什麼，為什麼這樣寫

問題：`tests/unit/test_youbike_extract.py` 的 `test_station_model_quantity` 在做什麼？為什麼是這 5 個值？

結論：**它證明新的 `YoubikeStation` 模型對 `Quantity` 的規則，和原本 `check_json` 一樣嚴格。** 5 個案例就是原本 `test_check_json` 測 `Quantity` 用的那 5 個值，只是檢查的對象從 `check_json` 換成模型；這正是 E3-2「先用既有測試證明行為一樣，再替換」的做法。

#### 測試本體（2026-11-09 15:11 存檔，函式在第 82 行）

```python
VALID_STATION = {"sno":"1","sna":"model check","sarea":"fixture","latitude":25.03,"longitude":121.56,"Quantity":6,
                 "available_rent_bikes":2,"available_return_bikes":4,"act":"1","srcUpdateTime":"2023-08-01 00:00:00"}
@pytest.mark.parametrize("quantity,should_raise",
    [
        (0,False),
        (10,False),
        (-1,True),
        (True,True),
        (1.5,True)
    ]
)
def test_station_model_quantity(quantity,should_raise):
    row = dict(VALID_STATION, Quantity=quantity)
    if should_raise:
        with pytest.raises(ValidationError):
            YoubikeStation.model_validate(row)
    else:
        YoubikeStation.model_validate(row)
```

#### 怎麼跑

1. **`VALID_STATION`：** 一筆 10 個欄位都合法的站，是基準，單獨丟進模型一定會通過。
2. **`@pytest.mark.parametrize`：** 同一個測試跑 5 次，每次帶一組 `(quantity, should_raise)`。
3. **`row = dict(VALID_STATION, Quantity=quantity)`：** 複製一份基準，只把 `Quantity` 換掉。每個案例只有 `Quantity` 不同，失敗就一定是 `Quantity` 造成的；而且是新的 dict，5 個案例之間不會互相污染。
4. **檢查結果：** `should_raise` 是 `True` 時放在 `pytest.raises(ValidationError)` 裡，模型有丟錯才算過；是 `False` 時直接呼叫，沒丟錯就算過。

#### 範例：`dict(基準, 欄位=新值)` 會複製，不會改到基準

```python
base = {"name": "pen", "Count": 2}
row = dict(base, Count=-1)
print("row: ", row)
print("base:", base)
print("same object:", row is base)
```

```text
row:  {'name': 'pen', 'Count': -1}
base: {'name': 'pen', 'Count': 2}
same object: False
```

#### 為什麼是這 5 個值

| 值 | 預期 | 被哪條規則擋 |
|---|---|---|
| `0` | 通過 | 邊界值，`ge=0` 包含 0 |
| `10` | 通過 | 一般值 |
| `-1` | 擋下 | `Field(ge=0)` |
| `True` | 擋下 | `strict=True`；不開嚴格會被當成 `1` 通過 |
| `1.5` | 擋下 | `strict=True`，int 欄位不收 float |

#### 為什麼只測 Quantity

另外兩個車位數欄位（`available_rent_bikes`、`available_return_bikes`）用的是同一條 `Field(ge=0)`。依 2026-10-14 的去重原則，同一個機制沒有新的失敗方式，就不再各測一遍。

一句話記法：基準一筆合法資料，每次只改一個值，看模型有沒有在該擋的時候丟 `ValidationError`。

核對依據：測試本體逐字取自 2026-11-09 15:11 的存檔；`dict` 範例在本機 Youbike/.venv（Python 3.9.6）實跑；`True` 在不嚴格時會被當成 `1`，依同日 LaxBox／StrictBox 範例的實跑結果。這次沒有重跑這支測試，本筆記不增加驗收完成數。

### 2026-11-26：氣象來源模型：字串怎麼變數字、記號（-99）怎麼處理、TypeAdapter 在做什麼

**一句話：** 氣象回應的值全是字串；型別寫什麼，pydantic 就轉成什麼。`-99`、`X` 這類記號不是數字，要在轉換之前先換成 `None`，記號本身另外記下來。

問題（Andrew 11/26 依序問）：BeforeValidator 只處理 N/A，數字誰轉？那字串怎麼辦？源頭都是字串嗎？哪些要變 float？TypeAdapter 在幹嘛、為什麼不是放 float？那個函式需要嗎、寫在哪？經緯度為什麼不用？代碼是什麼意思？-99 不就是負數？不轉成 float 不是更糟？-99 為什麼不會被當負數？有意義的記號怎麼保留？欄位變兩倍佔空間值得嗎？能不能跳過、另外記？Optional 碰到 None 是跳過嗎？計算時怎麼處理？要不要用 Enum、值要不要改成 1、2、3？

#### 1. 字串轉數字是 pydantic 做的

- `BeforeValidator(函式)` 在 pydantic 轉型別**之前**先跑。函式只把記號換成 `None`，其他原樣交出去。
- 接著 pydantic 照型別轉：`Optional[float]` 把 `'12.5'` 轉成 `12.5`；轉不了就報錯（`'abc'` → `float_parsing`）。
- `strict=True` 會禁止字串轉數字（`float_type`），氣象模型不能開。
- 11/24 那份回應的 26,288 個值全是字串。YouBike 的數字本來就是數字，所以那邊能開 strict。

```text
'12.5'  函式交出 '12.5' → pydantic 轉成 12.5
'-99'   函式交出 None   → 收下 None
'-3.2'  函式交出 '-3.2' → -3.2（真的負溫度照常保留）
```

#### 2. 哪些欄位轉什麼

| 變成什麼 | 欄位 | 型別 |
|---|---|---|
| 數字，記號變 None | 氣溫、濕度、風速、氣壓、當日降水 | `Annotated[Optional[float], BeforeValidator(...)]` |
| 數字，沒有記號 | WGS84 經緯度 | `float`（官方文件這兩欄沒有特殊代碼，876 站都轉得過去） |
| 帶時區的時間 | 觀測時間、官方發布時間 | `AwareDatetime` |
| 不動 | 站號 | `str`（`int("00123")` → `123`，前面的 0 會不見；很多站號有英文） |

#### 3. class 和 TypeAdapter 的分工

- class（例如 `Weather_Station`）只描述「一站」；每個欄位的型別都寫在 class 裡。
- TypeAdapter 把同一套規則套到「一整串」：效果等於自己跑 `[Weather_Station.model_validate(d) for d in data]`，再加上清單本身的規則 `Field(min_length=1)`。
- TypeAdapter 裡放什麼型別就檢查什麼。放 `Optional[float]` 意思會變成「整份回應是一個數字」，要放 `List[Weather_Station]`。
- `Annotated[型別, 附加規則]` 兩處都會出現：欄位那裡附的是換記號的函式，清單那裡附的是「至少一站」。

```text
Product.model_validate(data)                      → 報錯 model_type（整串丟給「一件」的 class）
TypeAdapter(List[Product]).validate_python(data)  → [Product(...), Product(...)]
```

#### 4. 記號（sentinel value）

官方文件 V1.05 的特殊代碼：

| 記號 | 意思 | 會出現在 |
|---|---|---|
| `-99` | 缺值或資料異常 | 五個要素 |
| `X` | 儀器故障 | 五個要素 |
| `T` | 雨跡：有下雨，少到量不出來 | 只有降水 |
| `-98` | 連續 6 小時無降水 | 只有降水 |

11/24 那份只出現 `-99`（每個要素 24–28 站）。`T` 其實是「有下雨」，`-98` 是「最近 6 小時沒下」、不等於「今天都沒下」，要不要當 0 到 D25 再定。（2026-12-01 定案：都不轉。Andrew：T 接近 0 但不是 0，不可以轉成 0；-98、-99、X 也留 NULL，看記號欄分辨。）

`-99` 能轉成數字，問題是意思錯：

```text
三站平均：-99 存成數字 → -21.5
          存成 NULL    → 17.2
```

函式比對的是字串：`'-99'` 對到記號就換成 `None`，`'-3.2'` 對不上就放行。不能用「小於 0」判斷。

#### 5. Optional 與 NULL 怎麼算

- `Optional[float]` = float 或 None。收到 `None` 是收下，不是跳過；欄位整個不見還是報 `missing`。
- SQL：`avg`、`max` 跳過 NULL；`count(*)` 數列（3）、`count(欄位)` 數有值的（2）；`NULL + 1` 還是 NULL；`where t > 15` 不含 NULL。
- Python：`sum([17.8, 16.6, None])` → `TypeError`，要先排除 `None`。

#### 6. 記號的意思怎麼留：最後改成明細表

| 存法 | 一天（876 站 × 24 小時，只算五個要素的欄位） |
|---|---|
| 數字＋整份原字串 | 2.26 MB |
| 數字＋只存記號 | 1.63 MB |
| 只有數字 | 1.56 MB |

最後定案（Andrew 11/26）：主表的數字遇到記號放 NULL、不存原字串；另開**記號明細表**，一個記號一列（raw_id、站號、觀測時間、要素、記號）；再一張**記號說明表**（記號 → 意思）。11/24 那份會有 130 列明細（876 站裡 37 站帶記號）。同站同小時更新時，明細也要一起改。表名別叫 error，`T`、`-98` 不是錯誤。

#### 7. 用 Enum 寫記號清單

```python
class PayCode(str, Enum):      # 值是字串，所以繼承 str
    CARD_DECLINED = "-1"
    BANK_TIMEOUT = "X"
```

```text
PayCode("-1") → PayCode.CARD_DECLINED；.name 'CARD_DECLINED'；.value '-1'
code: Optional[PayCode] 收到 'abc' → 報錯 enum（官方出新記號會當場發現）
```

- 值用官方記號，不改成 1、2、3：名字已經負責看得懂；改成數字要多一份對照表（`Renumbered('-1')` → `ValueError`）；raw 和明細才對得上；D23 要求保留來源的記號。
- Python 3.9 沒有 `StrEnum`，要寫 `class X(str, Enum)`。
- 同一個值讀兩次：數字欄掛「記號換成 None」，記號欄掛「是記號才留下」，兩個函式都從 Enum 取記號清單。

核對依據：2026-11-26 實跑。Pydantic 2.13.5 範例在 Youbike/.venv（Python 3.9.6）；SQL 範例在 youbike_test 唯讀查詢或臨時表，跑完 rollback；記號與數量來自 11/24 下載的官方回應與官方文件 V1.05；空間數字是臨時表實測。

### 2026-11-26：座標怎麼抓：AliasPath 字串找鍵、數字拿位置；照位置拿 WGS84，再用 coordinate_name 比對名稱

**一句話：** JSON 讀進 Python 就是一層層的 dict 和 list。`AliasPath` 每一格往下走一層：字串在 dict 找鍵，數字在 list 拿位置（從 0 算）。`Coordinates` 是 list，WGS84 在 index 1，所以照位置拿；再用 `coordinate_name: Literal["WGS84"]` 比對那一組的名稱，順序一換就當場報錯。

問題（Andrew 11/26 依序問）：第 17–18 行每站都失敗，該怎麼抓？`AliasPath("GeoInfo", "Coordinates")["StationLongitude"]` 可以嗎？建議怎麼抓？資料有好幾層也能用小 class 嗎？是不是就不需要 AliasPath？第 17–18 行能不能直接改成 `alias=`？能不能透過拆解直接抓，一定要另外寫 function 嗎？`Coordinates` 下面不是 JSON 嗎，這樣抓得到？完整資料格式長怎樣？`1` 是 index 嗎？AliasPath 是數字當 index、字串當階層去比對？`coordinate_name` 是不是多餘？

#### 1. 完整資料格式：哪裡是 dict、哪裡是 list

11/24 那份真實回應，第一站展開（`{ }` 是 dict，`[ ]` 是 list）：

```text
{                                              dict
  "cwaopendata": {                             dict
    "sent": "2026-11-24T19:28:05+08:00",       官方發布時間（第 4 步比新舊用）
    "dataid": "O-A0001-001",
    ...（identifier、sender、status、msgType、scope）
    "dataset": {                               dict
      "Station": [                             list：876 站
        {                                      dict：一站（模型讀這一層）
          "StationName": "崇德",
          "StationId": "C0TB40",
          "ObsTime": {"DateTime": "2026-11-24T19:00:00+08:00"},
          "GeoInfo": {
            "Coordinates": [                   list：兩組座標
              {"CoordinateName": "TWD67", "CoordinateFormat": "decimal degrees",
               "StationLatitude": "24.167948", "StationLongitude": "121.649251"},   ← index 0
              {"CoordinateName": "WGS84", "CoordinateFormat": "decimal degrees",
               "StationLatitude": "24.166144", "StationLongitude": "121.657414"}    ← index 1
            ],
            "StationAltitude": "8.0", "CountyName": "花蓮縣", "TownName": "秀林鄉", ...
          },
          "WeatherElement": {
            "Weather": "陰", "Now": {"Precipitation": "5.5"},
            "WindDirection": "268.0", "WindSpeed": "1.7", "AirTemperature": "17.8",
            "RelativeHumidity": "79", "AirPressure": "1020.7",
            "GustInfo": {...}, "DailyExtreme": {...}
          }
        },
        …其餘 875 站，格式一樣
      ]
    }
  }
}
```

- 整份只有兩個 list：`Station`（876 站）和 `Coordinates`（兩組座標），其他都是 dict。
- 值全是字串，連數字也是（`"17.8"`、`"79"`）。

#### 2. AliasPath 怎麼往下走

- 每一格照順序往下走一層：**字串**在這層的 dict 找鍵；**數字**在這層的 list 拿位置（index，從 0 算）。格數不限。
- JSON 讀進來就是 dict 和 list，所以 `Coordinates` 底下抓得到。真實資料第一站一步一步走：

```text
station               → dict
["GeoInfo"]           → dict
["Coordinates"]       → list   兩組座標
[1]                   → dict   WGS84 那組
["StationLatitude"]   → str    '24.166144'
```

- 型別要對上那一層：在 list 上用字串就找不到。原本第 17–18 行 `AliasPath("GeoInfo", "Coordinates", "CoordinateName", "StationLatitude")` 在 list 上找 `"CoordinateName"`，876 站 × 2 欄 = 1,752 個 `missing`。
- `index 1` 不是網站給的數字：是打開資料看到 WGS84 排第二。
- `alias=` 只看這一層的鍵（例如 `alias="StationId"`）；要往下走好幾層才用 `AliasPath`（例如 `AliasPath("ObsTime", "DateTime")`）。

#### 3. 行不通的寫法

```text
AliasPath("GeoInfo", "Coordinates")["StationLongitude"]
→ TypeError: 'AliasPath' object is not subscriptable（AliasPath 只是路線說明，不是資料）

資料["GeoInfo"]["Coordinates"]["StationLongitude"]
→ TypeError: list indices must be integers or slices, not str（list 只能用位置取）

第 17 行直接改成 alias="StationLatitude"
→ missing：站這一層只有 StationName、StationId、ObsTime、GeoInfo、WeatherElement 五個鍵
```

#### 4. 抓法比較

| 做法 | 要不要另外寫 function | 順序換了 |
|---|---|---|
| 只照位置拿 index 1 | 不用 | 默默拿到 TWD67（這站兩組差約 800 公尺），不報錯 |
| **照位置拿＋`coordinate_name` 比對名稱（採用）** | 不用，三行都是拆解 | 當場報錯 |
| 整個 list 讀進來，交給小 class，再用 `next()` 挑名字 | 要（property） | 照樣拿對 |

#### 5. 採用的寫法（Andrew 11/26 選，請助理代寫）

```python
from typing import Annotated,List,Literal,Optional        # 第 1 行加 Literal

class Weather_Station(BaseModel):
    ...
    Latitude: float = Field(validation_alias=AliasPath("GeoInfo", "Coordinates", 1, "StationLatitude"))       # 第 17 行
    Longitude: float = Field(validation_alias=AliasPath("GeoInfo", "Coordinates", 1, "StationLongitude"))     # 第 18 行
    coordinate_name: Literal["WGS84"] = Field(validation_alias=AliasPath("GeoInfo", "Coordinates", 1, "CoordinateName"))  # 第 19 行
```

- 站上直接有扁平的 `Latitude`、`Longitude`，形狀跟 YouBike 的模型一樣；但名稱大小寫不同（YouBike 是 `latitude`、`longitude`），照 YouBike 類推寫 `站.latitude` 會 `AttributeError`。
- 字串 `'24.166144'` 變成數字，是因為欄位寫 `float`。

#### 6. coordinate_name 的用法：比對名稱

- `Literal["WGS84"]` 的意思是「這一格只能是 `"WGS84"`」。收到別的字（`"TWD67"`、`"WGS 84"`）就報 `literal_error`。
- 照位置拿 index 1，靠的是「第二組一定是 WGS84」；第 19 行讀同一個位置的 `CoordinateName` 來比對，確認這件事。
- 它存下來的值永遠是 `"WGS84"`，工作是檢查，不是存資料；但 `model_dump()` 會帶出這一欄，寫進資料表時要自己挑欄位，或在欄位加 `exclude=True` 讓它不進 dump（待 Andrew 決定）。
- 真實資料第一站把兩組順序對調後實跑：

```text
拿掉第 19 行  → 24.167948 121.649251（這是 TWD67 的值，沒報錯）
有第 19 行    → literal_error ('GeoInfo', 'Coordinates', 1, 'CoordinateName')
```

- 驗證結果：876 站通過，經緯度和原始資料裡名稱是 WGS84 那組逐站一致；五種壞資料都在驗證時就失敗：兩組順序對調、只剩 TWD67、座標清單是空的、沒有 `Coordinates`、名稱拼成 `"WGS 84"`。
- 代價：官方哪天換了順序，這種寫法會當場失敗，要改程式；要不要留第 19 行由 Andrew 決定。
- 已知限制（修完再審找到，待 Andrew 決定）：只檢查 index 1，index 0 不看；兩組都標 WGS84 時會默默取 index 1（官方格式不會這樣，11/24 那份 876 站都是 TWD67、WGS84）。經緯度收得下 `true`（變成 1.0）、`"NaN"`、`"Infinity"`；之後資料表的範圍 CHECK 擋得到 NaN、inf 和超出範圍的值，擋不到 `true`，要不要在 Python 先擋 bool 再決定。

#### 7. 第一版寫法（已換掉）

一開始是「整個 list 讀進來（`List[小 class]`）＋ `wgs84` property 用 `next()` 挑名字」。事後審查找到兩個缺口：少了 WGS84（只剩 TWD67 或清單是空的）也能通過驗證，到取 `.wgs84` 時才出錯；站上沒有扁平的經緯度，`model_dump()` 還會帶出 TWD67。Andrew 問「能不能透過拆解直接抓」，改成第 5 節的寫法，兩個缺口都在驗證時擋下。

核對依據：2026-11-26 實跑。Pydantic 2.13.5、Python 3.9.6（Youbike/.venv）；真實資料是 `Youbike/data/raw/weather/O-A0001-001_20261124_1928.json`（11/24 下載的官方回應）；驗證腳本在助理的 scratchpad，不在專案內。

### 2026-11-26：`List[Weather_Station]` 要不要跟 JSON 完全一樣：多的忽略，少的整份失敗

**一句話：** class 有寫的欄位，JSON 一定要有而且要對；JSON 多出來的欄位直接忽略。清單裡只要有一站少了必填欄位，整份就失敗。

> 12-17 補：這是 11/26 當時的行為。任務 12 加了 quarantine 之後，`weather_model.py` 的 `Weather_Response.stations` 改成 `List[Any]`（只收原文），每站改由 `Weather_Stations` 在 `partition_rows` 驗：一站少了必填欄位只有那站進 quarantine，壞列超過 1% 才整批擋（見第 11 節）。「多的忽略」不變。

問題（Andrew 11/26）：`List[Weather_Station]` 這一步，是必須完全符合 `Weather_Station` 的格式嗎？JSON 的欄位看起來比這個 class 多很多。

#### 1. 在檔案的哪裡

- `src/extract/weather_model.py` 有兩處 `List[Weather_Station]`，行為相同：清單裡每一站都用第 13 行的 `Weather_Station` 檢查一次。
  - 第 33 行 `Weather_Stations`：TypeAdapter，直接收站的清單。
  - 第 38 行 `stations`：外層模型 `Weather_Response`（第 36 行起）的欄位，從整份回應的 `cwaopendata → dataset → Station` 讀進來。
- 第 14 行 `model_config = ConfigDict()` 沒有設定 `extra`，用的是預設的「忽略多的」。

#### 2. 規則

| JSON 的情況 | 結果 |
|---|---|
| 多了 class 沒寫的欄位（`StationName`、`CountyName`、`Weather`、`GustInfo`、`DailyExtreme`…） | 忽略，不報錯，也不會出現在讀出來的結果（`model_dump()`）裡 |
| 少了 class 有寫的欄位（例如某站沒有 `AirPressure`） | 報錯 `missing`，而且整份失敗，不是只跳過那一站 |

#### 3. 最小例子（菜單）

```python
class Dish(BaseModel):
    name: str

TypeAdapter(List[Dish]).validate_python([{"name": "湯", "price": 60, "spicy": False}, {"name": "飯", "price": 20}])
```

```text
多出 price、spicy        → [Dish(name='湯'), Dish(name='飯')]，結果裡只有 name
第二道少了 name          → missing (1, 'name')：第 1 號那道少了 name，整串失敗
改成 extra='forbid'      → extra_forbidden (0, 'price')：多一個欄位就報錯
```

#### 4. 為什麼不改成 `extra='forbid'`

官方哪天多加一個我們用不到的欄位，整份就會失敗。我們只在乎用到的欄位在不在、對不對。

#### 5. 真實資料

11/26 18:38 發布的那份（測試庫 `weather` 表 `id` 1）每站都有一堆 class 沒寫的欄位，876 站仍然全部通過。

核對依據：2026-11-26 實跑。Pydantic 2.13.5、Python 3.9.6（Youbike/.venv）；菜單例子在 .venv 單次執行；行號是當天 19:11 的存檔。

### 2026-12-08：model_validator：一列裡的欄位互相核對、整份檔一起檢查（辦公日曆）

**一句話：** `@model_validator(mode="after")` 等一筆資料的每個欄位都轉好、檢查過才跑，拿到的是整個物件 `self`。要同時看兩個以上欄位、或要看整份檔才判斷得出對錯的規則，寫在這裡。不合格就 `raise ValueError`，合格一定要 `return self`。

問題（Andrew 12/08）：把 `office_calendar_model.py` 裡 model_validator 的部分寫進筆記。這個檔是第 2 步 Ⓐ，12/08 13:10 由助理照 Andrew「這部分你幫我做」代寫。「欄位先檢查、model_validator 後跑、欄位沒過就不跑」見本節 11/09 那則，這則只寫新的部分。

#### 1. 在檔案的哪裡

`src/extract/office_calendar_model.py` 有兩個 model_validator：

| 行 | 在哪個類別 | 看得到什麼 | 檢查什麼 |
|---|---|---|---|
| 37–43 `weekday_matches_date` | `Office_Calendar_Day`（一列） | 這一列的 4 個欄位 | 檔案寫的星期，要跟日期算出來的一樣 |
| 50–60 `whole_year` | `Office_Calendar`（整份） | 所有列，加上呼叫的人給的 `year` | ① 每一列都在那一年 ② 日期不重複（原本還有第 ③ 項，12/08 拿掉，見本則最後一段） |

#### 2. 規則寫在哪一層：看判斷對錯要看到多少資料

| 規則 | 要看到什麼 | 寫在哪（行） |
|---|---|---|
| 西元日期是 8 位數字、是真的日期 | 一個欄位 | `BeforeValidator`（第 5–9、32 行） |
| 是否放假只能是 0 或 2 | 一個欄位 | `BeforeValidator`（第 11–17、34 行） |
| 星期只能是一～日 | 一個欄位 | `Literal`（第 33 行） |
| 星期要跟日期對得上 | 同一列的兩個欄位 | 一列的 model_validator（第 37–43 行） |
| 每列都在那一年、日期不重複 | 整份所有列 | 整份的 model_validator（第 50–60 行） |
| 我們需要的每一天都有日曆 | YouBike 的資料和日曆 | 第 4 步（D31）三來源對帳（12/08 起） |

一列的模型只看得到自己那一列，所以整份的規則要另外包一層模型（`Office_Calendar`：`year` ＋ `days` 清單），把 model_validator 寫在那一層。

#### 3. 最小例子：圖書館的開館表

第 2 步引導用過的情境，這次把每一步印出來：① 是欄位轉換，② 是一列的 model_validator，③ 是整份的 model_validator。

```python
WEEKDAY_TEXT = {1: "一", 2: "二", 3: "三", 4: "四", 5: "五", 6: "六", 7: "日"}

def parse_yyyymmdd(value):
    print("    ① 欄位轉換 日期:", repr(value))
    return date(int(value[:4]), int(value[4:6]), int(value[6:]))

class LibraryDay(BaseModel):
    day: Annotated[date, BeforeValidator(parse_yyyymmdd)] = Field(alias="日期")
    weekday_text: Literal["一", "二", "三", "四", "五", "六", "日"] = Field(alias="星期")
    open_code: Literal["Y", "N"] = Field(alias="開館")

    @model_validator(mode="after")
    def weekday_matches_date(self):
        print("    ② 這一列 after:", repr(self.day), self.weekday_text)
        real = WEEKDAY_TEXT[self.day.isoweekday()]
        if real != self.weekday_text:
            raise ValueError(f"{self.day} 是星期{real}，檔案寫星期{self.weekday_text}")
        return self

class LibraryMonth(BaseModel):
    month: int
    days: List[LibraryDay] = Field(min_length=1)

    @model_validator(mode="after")
    def whole_month(self):
        print("    ③ 整份 after: 列數", len(self.days))
        for d in self.days:
            if d.day.month != self.month:
                raise ValueError(f"{d.day} 不在 {self.month} 月")
        all_days = [d.day for d in self.days]
        if len(set(all_days)) != len(all_days):
            raise ValueError("同一天出現兩次")
        return self

def check(label, month, text):
    print(label)
    rows = list(csv.DictReader(io.StringIO(text)))
    try:
        m = LibraryMonth(month=month, days=rows)
        print("  → 通過:", [(d.day.isoformat(), d.open_code) for d in m.days])
    except ValidationError as error:
        for e in error.errors():
            print("  → 擋下:", e["loc"], e["msg"])

HEAD = "日期,星期,開館\n"
check("A. 好的檔（要 3 月，兩列）", 3, HEAD + "20260301,日,N\n20260302,一,Y\n")
check("B. 第 1 號那列星期寫錯", 3, HEAD + "20260301,日,N\n20260302,二,Y\n")
check("C. 每列都對，但要的是 4 月", 4, HEAD + "20260301,日,N\n20260302,一,Y\n")
check("D. 同一天出現兩次", 3, HEAD + "20260302,一,Y\n20260302,一,N\n")
```

```text
A. 好的檔（要 3 月，兩列）
    ① 欄位轉換 日期: '20260301'
    ② 這一列 after: datetime.date(2026, 3, 1) 日
    ① 欄位轉換 日期: '20260302'
    ② 這一列 after: datetime.date(2026, 3, 2) 一
    ③ 整份 after: 列數 2
  → 通過: [('2026-03-01', 'N'), ('2026-03-02', 'Y')]
B. 第 1 號那列星期寫錯
    ① 欄位轉換 日期: '20260301'
    ② 這一列 after: datetime.date(2026, 3, 1) 日
    ① 欄位轉換 日期: '20260302'
    ② 這一列 after: datetime.date(2026, 3, 2) 二
  → 擋下: ('days', 1) Value error, 2026-03-02 是星期一，檔案寫星期二
C. 每列都對，但要的是 4 月
    （兩列的 ①② 跟 A 一樣，這裡省略）
    ③ 整份 after: 列數 2
  → 擋下: () Value error, 2026-03-01 不在 4 月
D. 同一天出現兩次
    （兩列的 ①② 都通過，這裡省略）
    ③ 整份 after: 列數 2
  → 擋下: () Value error, 同一天出現兩次
```

- **順序（A）：** 每一列先 ① 再 ②；所有列都過了，才跑 ③。
- **一列被擋（B）：** ③ 就不跑。錯誤的位置 `loc` 是 `('days', 1)`：`days` 清單的第 1 號（從 0 算）。`raise ValueError` 被包成 `ValidationError`，訊息前面加上 `Value error, `。
- **每一列都對、整份不對（C、D）：** 只有 ③ 擋得下。整份的錯誤不屬於哪一列，`loc` 是空的 `()`，要知道哪裡錯只能看訊息，所以辦公日曆第 55 行的訊息寫出了是哪一天。

#### 4. mode="before" 和 mode="after" 拿到什麼

```python
class Peek(BaseModel):
    day: Annotated[date, BeforeValidator(parse_yyyymmdd)] = Field(alias="日期")

    @model_validator(mode="before")
    @classmethod
    def see_before(cls, data):
        print("    before 拿到:", type(data).__name__, data)
        return data

    @model_validator(mode="after")
    def see_after(self):
        print("    after 拿到:", type(self).__name__, repr(self.day))
        return self

Peek.model_validate({"日期": "20260302"})
```

```text
    before 拿到: dict {'日期': '20260302'}
    ① 欄位轉換 日期: '20260302'
    after 拿到: Peek datetime.date(2026, 3, 2)
```

| | before | after |
|---|---|---|
| 什麼時候跑 | 欄位轉換之前 | 所有欄位都轉好、檢查過之後 |
| 拿到什麼 | 原始輸入：dict，key 還是中文欄名，值還是字串 | 模型物件 `self`，日期已經是 `date` |
| 寫法 | 加 `@classmethod`，參數是 `cls, data` | 一般方法，參數是 `self` |
| 回傳 | 交給欄位檢查的資料（通常是 dict） | `self` |

辦公日曆的兩個檢查都要用轉好的日期（`isoweekday()`、`.year`），所以用 after；用 before 的話，要自己再把 `"20261010"` 解析一次。

#### 5. 一定要 return self

```python
class Book(BaseModel):
    pages: int

    @model_validator(mode="after")
    def pages_positive(self):
        if self.pages <= 0:
            raise ValueError("頁數要大於 0")
        # 忘了 return self

class Shelf(BaseModel):
    books: List[Book]
```

| 忘了 `return self` 時怎麼呼叫 | 結果 |
|---|---|
| `Book.model_validate({"pages": 100})` | 回傳 `None` |
| `Book(pages=100)` | 物件照樣建好，但跳出 ``UserWarning: A custom validator is returning a value other than `self`.`` |
| `Shelf(books=[{"pages": 100}])`：一列放在清單裡 | 那一列變成 `None`（`Shelf(books=[None])`），**沒有任何警告** |
| `Shelf` 加上整份的 model_validator，裡面讀 `b.pages` | `AttributeError: 'NoneType' object has no attribute 'pages'` |

辦公日曆就是後兩種：每一列都放在 `Office_Calendar.days` 裡。照上面的例子推，第 43 行少了 `return self`，`days` 會變成 `[None, None, …]`，`whole_year` 第 54 行一讀 `day.local_date` 就丟 `AttributeError`。這是程式錯誤，不是資料不合格的 `ValidationError`，訊息也不會說是哪一列。

#### 6. 為什麼 year 要從外面傳進去

CSV 裡只有日期，沒有寫「這份應該是哪一年」。呼叫的人才知道要的是哪一年（`office_calendar.py` 第 7–10 行 `calendar_url` 的 key）。如果網址表貼錯，例如 2027 的位置貼成 2026 的網址，每一列單獨看都對，只有 `whole_year` 的第 ① 項擋得下（就像例子 C）。

Ⓒ 的呼叫方式（pydantic 沒有 `model_validate_csv`）：

```python
Office_Calendar(year=year, days=list(csv.DictReader(io.StringIO(body.decode("utf-8-sig")))))
```

#### 7. 業界做法與面試會怎麼問

- 業界常把來源檢查分三層：欄位（型別、值域）、單列（欄位之間）、整份（不重複、筆數、期間）。整份的規則常在載進資料庫後再擋一次：primary key、unique，或 dbt 的 `unique` test。
- 面試會問：
  - 一列裡兩個欄位要互相核對，寫在哪？→ 整筆的 model_validator（after），因為要等兩個欄位都轉好型別。
  - 「不重複」「筆數對不對」寫在哪？→ 一列的模型看不到別列，要包一層整份的模型；載進資料庫後再用 primary key 或 dbt test 擋一次。
  - 怎麼確定下載到的是要的那一份？→ 把預期（年份、天數）從外面傳進去比對，不只相信檔案自己寫的內容。

核對依據：2026-12-08 實跑。Pydantic 2.13.5、Python 3.9.6（Youbike/.venv）；圖書館、Peek、Book／Shelf 例子在 scratchpad 各單次執行，不進專案；行號是 12/08 13:47 的存檔。`office_calendar_model.py` 本身沒有跑（照 12/01 條，測試留到「幫我檢查」）。本筆記不增加驗收完成數。

#### 外層模型為什麼不用 alias；year、days 從哪來（2026-12-08 補）

問題（Andrew 12/08）：`Office_Calendar` 的欄位為什麼沒有 alias？這樣不就無法從 JSON 抓資料？`year`、`days` 的資料從哪來？

- alias 只在「輸入的名字跟欄位名不一樣」時才寫。沒寫 alias，pydantic 就直接拿欄位名去找 key。
- `Office_Calendar`（第 45–48 行）不直接讀官方檔案，是我們的程式自己組出來的外層：`year`、`days` 是自己傳進去的名字，跟欄位名一樣，所以不用 alias。
- 名字對不上的是每一列：官方 CSV 的第一行是中文欄名，所以 alias 寫在 `Office_Calendar_Day`（第 32–35 行，`alias="西元日期"` 那幾個）。
- 來源是 CSV，不是 JSON；CSV 讀成 dict 以後，pydantic 檢查的方式跟 JSON 一樣。

year、days 從哪來（`office_calendar.py`，Ⓒ 的 `store_calendar_day`）：

```text
ingest_calendar(2026)                                    第 45 行
 └ 用 calendar_url[2026] 下載                             第 13、16 行
 └ store_raw 存進 calendar 表：year=2026，body=整份 CSV 的 bytes   第 22 行

store_calendar_day（Ⓒ）
 └ select body, year from calendar where id = raw_id     第 34 行
 └ body, year = raw                                      第 37 行
    year → 直接傳給 year=
    body → .decode("utf-8-sig")   bytes 變字串，順便去掉開頭的 BOM
         → io.StringIO(...)       讓字串可以當成檔案來讀
         → csv.DictReader(...)    第一行當 key，之後每一列變成一個 dict
         → list(...)              一整年的 dict → 傳給 days=
```

最小例子（圖書館開館表，實跑）：

```python
text = "日期,開館\n20260301,N\n20260302,Y\n"     # 圖書館的 CSV：第一行是中文欄名
rows = list(csv.DictReader(io.StringIO(text)))
print("1. DictReader 給的 rows:", rows)

class LibraryDay(BaseModel):            # 對到 Office_Calendar_Day：key 是 CSV 的中文欄名，要 alias
    day: str = Field(alias="日期")
    open_code: str = Field(alias="開館")

class LibraryMonth(BaseModel):          # 對到 Office_Calendar：key 是自己傳的 month、days，不用 alias
    month: int
    days: List[LibraryDay]

m = LibraryMonth(month=3, days=rows)
print("2. LibraryMonth(month=3, days=rows):", m.month, [(d.day, d.open_code) for d in m.days])

try:
    LibraryMonth.model_validate({"月": 3, "days": rows})
except ValidationError as error:
    print("3. key 寫成「月」:", [(e["loc"], e["type"]) for e in error.errors()])
```

```text
1. DictReader 給的 rows: [{'日期': '20260301', '開館': 'N'}, {'日期': '20260302', '開館': 'Y'}]
2. LibraryMonth(month=3, days=rows): 3 [('20260301', 'N'), ('20260302', 'Y')]
3. key 寫成「月」: [(('month',), 'missing')]
```

1. `DictReader` 給的每個 dict，key 都是 CSV 第一行的中文欄名，這就是 `days` 裡裝的東西。
2. 外層的 `month`、`days` 用欄位名就對得上；每一列再靠 `LibraryDay` 的 alias，把中文 key 對到 `day`、`open_code`。
3. 沒寫 alias 的欄位，key 一定要跟欄位名一模一樣；寫成「月」就會報 `missing`。

核對依據：2026-12-08 在 Youbike/.venv（Pydantic 2.13.5、Python 3.9.6）實跑一次；`office_calendar.py` 的行號是 12/07 18:51 的存檔，`office_calendar_model.py` 是 12/08 13:47 的存檔。本筆記不增加驗收完成數。

#### 整份的第 ③ 項：先改成「不缺日子」，最後整個拿掉（2026-12-08 改兩次）

原本的第 ③ 項（第 60–63 行）：

```python
# 3. 列數等於那一年的天數（365 或 366）
days_in_year = (date(self.year + 1, 1, 1) - date(self.year, 1, 1)).days
if len(dates) != days_in_year:
    raise ValueError(f"{self.year} 年應該有 {days_in_year} 天，檔案有 {len(dates)} 列")
```

**第一次改（15:32，Andrew 選 B）：** Andrew 指出這等於先假設正確的檔一定是 1/1～12/31 的整年；來源如果改成從 2/12 開始就會被擋下，這件事沒辦法 100% 肯定，也沒有對應的機制。改成只要求「最早到最晚那天之間不缺日子」：

```python
first, last = min(dates), max(dates)
days_between = (last - first).days + 1
if len(dates) != days_between:
    raise ValueError(f"{first} 到 {last} 之間缺了 {days_between - len(dates)} 天（應該有 {days_between} 天，檔案只有 {len(dates)} 列）")
```

`len(dates)`（有幾列）和 `days_between`（第一天到最後一天有幾天）都從 `dates` 算，但算的是不同的東西：日期不重複時，中間少一天，列數就比天數少，所以不是兩個一樣的數字互比。

**第二次改（15:48，Andrew：拿掉）：** Andrew 問「中間少一天真的代表是錯的嗎？說不定只是因為某些原因跳過」。不一定是錯的；但不管原因是什麼，少掉的那天就是不知道放不放假（也不能用星期幾猜，補假、補班要靠這份檔才知道）。照 B 的同一個道理：載入時只檢查每一列本身一定要對的事，「我們需要的每一天都有」交給下游。留著的代價，是為了 1 天不知道的日子，整份 364 天都存不進去。

現在 `whole_year`（第 50–60 行）只剩 ① 每一列都在那一年、② 日期不重複；第 46 行的說明改成「不要求整年，少的日子由下游對帳檢查」。

| 檔案 | 原本：要整年 | B：中間不缺日子 | 現在：拿掉 |
|---|---|---|---|
| 官方改成 2/12～12/31，內容正確 | 擋下 | 通過 | 通過 |
| 下載被截斷：1/1～8/15 | 擋下 | 通過 | 通過 |
| 中間少了 7/4 | 擋下 | 擋下 | 通過，7/4 沒有資料 |
| 同一天出現兩次 | 擋下（②） | 擋下（②） | 擋下（②） |
| 2027 的日期混進 2026 的檔 | 擋下（①） | 擋下（①） | 擋下（①） |

- **少的日子在哪裡抓：** 第 4 步（D31）的三來源對帳：YouBike 有資料的每一天，`calendar_day` 都要查得到。第 4 步做好之前，少的日子不會有人發現。
- **面試會問：** 來源驗證該擋什麼、不該擋什麼？→ 擋「這份資料本身一定錯」的事（日期不是真的、星期對不上、同一天兩列、不是那一年）；「我們需要的資料齊不齊」是下游的需求，放在對帳。整份擋下會連對的資料一起丟掉，不確定是不是錯的，就不要在載入時擋。

核對依據：2026-12-08 照 12/01 條直接改兩次（15:32、15:48 存檔），沒跑測試；上面的表是推出來的，沒有實跑。第 1、2 小節的表格和第 3 小節的行號已改成現在的存檔。本筆記不增加驗收完成數。

### 2026-12-14：schema drift 比對（`match_schema_drift`）：這一份的 key 跟基準逐層比，多的記 warning

**一句話：** 來源多加欄位時 pydantic 不會報錯（多的直接忽略），所以要自己比：把這份 raw 每一層實際出現的 key（`now`）跟事先寫好的基準（`origin`）逐層比，`now` 有、`origin` 沒有的就是新欄位，記一筆 warning，帶來源和 raw 的 id。

> 12-17 補：同日（12/14）Andrew 評估後拿掉：會影響資料的改變模型已經擋下、raw 全留，警告只寫進 Airflow task log 沒人看得到，對專案目的沒用。code（`src/extract/schema_drift.py`）與 HTML 都刪了，本則只留當時紀錄。

問題（Andrew 12/14）：`now` 是什麼格式？JSON 嗎？這個 function 的目的是什麼、誰和誰比？`extra` 是每次 overwrite 嗎？

#### 1. 在檔案的哪裡

- `src/extract/schema_drift.py` 第 5–17 行 `match_schema_drift(origin,now,source,raw_id)`。Andrew 12/14 開了檔、取了函式名和 `origin`、`now`；助理寫完函式內容，加了 `source`、`raw_id`。
- 任務 12 第 1 步（D43）第 2 點。三個入口（`youbike.py`、`weather.py`、`office_calendar.py`）怎麼收 `now`、基準放哪，是第 3 點，還沒做。

#### 2. 目的：誰和誰比

| | 是什麼 | 從哪來 |
|---|---|---|
| `origin`（基準） | 這個來源平常有哪些 key，每一層一組 | 事先寫好、固定，例如 YouBike 每站那 18 個 |
| `now`（這一份） | 這份 raw 每一層實際出現了哪些 key | 入口每次從 raw 收 |

- 只看「多的」：`now` 有、`origin` 沒有的才列。少了必要欄位不歸它管，來源模型本來就會丟 `ValidationError`。
- 為什麼分層：天氣的 raw 一層包一層（站 → GeoInfo → Coordinates…），新 key 可能出現在任何一層；每層各比各的，才知道是哪一層多了什麼。YouBike、日曆只有一層。
- 回傳每一層多出來的 key（排好序，log 和測試每次長一樣）；沒有多的層不列，回傳空的 dict 就是沒有新欄位。

#### 3. `now` 是什麼格式：Python dict，不是 JSON

- JSON 是 raw 表裡存的 body（bytes）。`json.loads(body)` 之後才變成 Python 的 list、dict，再從裡面把每一層的 key 收進 `now`。
- `now`、`origin` 都是 `{層名: 那一層的 key}`。層名是自己取的字串，兩邊要用同一組名字，寫錯會 `KeyError`；值用 set 裝，日曆的 `reader.fieldnames` 是 list 也能直接傳，第 11 行會先轉成 set。

```python
from json import loads

body = b'[{"id": "M1", "reading": 3.2, "meta": {"site": "N"}}, {"id": "M2", "reading": 1.0, "voltage": 220, "meta": {"site": "S"}}]'
records = loads(body)                      # JSON bytes → Python list，每一列是 dict

now = {"meter": set(), "meta": set()}      # 層名自己取，跟 origin 的一樣
for r in records:
    now["meter"] |= r.keys()               # 這一層出現過的 key 全部收進來
    now["meta"] |= r["meta"].keys()        # 下一層另外收
# now 的樣子：{"meter": {"id", "reading", "meta", "voltage"}, "meta": {"site"}}
```

#### 4. 走一次（假設 YouBike 哪天每站多了 bikeType）

```python
origin = {"station": {"sno", "sna"}}               # 基準（真的是那 18 個，這裡縮成 2 個）
now    = {"station": {"sno", "sna", "bikeType"}}   # 這份 raw 實際出現的 key
match_schema_drift(origin, now, "youbike", 123)    # 123 是這份 raw 的 raw_bytes.id

# 進到函式裡：
new_fields = {}                                    # 第 8 行：準備放「每層多了什麼」
for col, values in now.items():                    # 第 9 行：一層一層看；這裡只有 "station"，values 是 {"sno", "sna", "bikeType"}
    extra = set(values).difference(origin[col])    # 第 11 行：now 這層有、origin 這層沒有的 → {"bikeType"}
    if extra:                                      # 第 12 行：這層有多的才記
        new_fields[col] = sorted(extra)            # 第 13 行：new_fields 變成 {"station": ["bikeType"]}
if new_fields:                                     # 第 14 行：只要有任何一層多了
    logger.warning(...)                            # 第 16 行：記一筆 warning，帶 "youbike" 和 123
return new_fields                                  # 第 17 行：交回給呼叫的人，測試可以拿來 assert
```

沒有多欄位時，`now` 和 `origin` 一樣，每一層的 `extra` 都是空的：不記 warning，回傳空的 dict。

#### 5. `extra` 每一圈都會被蓋掉，不會掉資料

`extra` 只是「這一層多了什麼」的暫存，第 11 行每圈重新算；同一圈裡第 13 行已經存進 `new_fields[col]`，`new_fields` 才是跨圈累積的那個。下一圈是讓 `extra` 這個名字指到新算出來的 set，存進 `new_fields` 的那份不會被改到。

```python
origin = {"station": {"sno"}, "meta": {"site"}}
now    = {"station": {"sno", "bikeType"}, "meta": {"site", "rssi"}}

# 第 1 圈 col="station"：extra = {"bikeType"}   → 第 13 行存進去：new_fields = {"station": ["bikeType"]}
# 第 2 圈 col="meta"   ：extra 換成 {"rssi"}     → 第 13 行存進去：new_fields = {"station": ["bikeType"], "meta": ["rssi"]}
# 某一層沒多的話：extra 換成空的 set()，第 12 行的 if 跳過，new_fields 不動
```

- **面試會問：** 上游多了一個欄位，你的 pipeline 會怎樣、你怎麼知道？→ 必要欄位由來源模型擋，少了就整份停；多的欄位照常載入，但跟基準比對、記 warning（schema drift），D46 再接通知。不直接設 `extra='forbid'`：官方多加一個用不到的欄位，整份就會失敗（見 11/26 那則）。

核對依據：2026-12-14 照 12/01 條直接寫，函式沒跑測試，留到「幫我檢查」；上面的例子都沒有實跑，走一次的值是照程式推的。行號和變數名（`col`、`values`）是 12/14 17:30 的存檔。本筆記不增加驗收完成數。

## 7. dbt

### 主題重點

- 讀表：原始表用 `{{ source('群組名', '表名') }}`，在 `sources.yml` 登記，`schema: public` 要明寫；dbt 自己建的 model 用 `{{ ref('檔名') }}`。`{{ }}` 讓 dbt 記下誰讀誰，才能擋壞資料、排順序、只跑受影響的部分、畫 lineage。
- 名字三層：資料庫（`profiles.yml` 的 `dbname`）→ schema（原始表在 `public`，model 放 `profiles.yml` 寫的 `dbt`）→ 表。schema 有兩個意思：表的結構，或資料庫裡的資料夾；設定檔裡的 `schema:` 一律是資料夾。
- 分層看用途：staging 清理每張來源表，是翻譯層；intermediate 是可重用的零件；mart 依需求組出給人用的表。需求來了先用零件組 mart，組不出來才補零件。
- view、table、incremental 是 dbt 的建法（materialization），不是資料類型；沒寫 `materialized` 時預設建成 view。view 存的是查詢，不是資料：每次有人查才重跑 SELECT，所以永遠是最新、但每次都重算；上游的 view 被重建時，它會被 `drop … cascade` 連帶刪掉，所以讀它的模型要跟它在同一次執行裡建（nearest、mapping 的上游在另一輪重建，12/04 改成 table）。table 在 dbt build 時跑一次 SELECT、存下那一刻的結果，查詢快，但要重新 build 才看得到新資料；要像快取一樣存結果用 `materialized='table'`。incremental 第一次跑等於 table，之後每次只把 SELECT 選出的列寫進原表：沒有 `unique_key` 就直接附加，有 `unique_key` 加 delete+insert 就先刪同 key 再插入；選哪些列由 `is_incremental()` 裡的篩選決定，沒篩會重複寫入；SQL 的欄位改了要 `--full-refresh`。`materialized` 只決定 model 自己被建成什麼（ephemeral 不建），從哪裡讀看 `FROM` 裡的 `ref()`／`source()`（見 11/12 那則，含 12/04 補）。
- watermark 是記錄「資料處理到哪裡」的值：用只會隨新資料變大的欄位（YouBike 用 `ingested_at`），處理完存下來、下次當起點，處理完再往後移。YouBike 的 mart 用 `(select max(last_ingested_at) from {{this}})` 每次現算，不是另一張表。
- 增量找新資料看寫入時間（`ingested_at` 或已處理批次清單），不看 `slot_time`：dbt 已經算過較新的 slot 之後，舊 slot 的資料才寫進來（手動重跑、補跑），用 `slot_time` 篩會永遠漏掉，而且不會報錯。選到新資料後，用它的 `slot_time` 決定屬於哪個小時，用那個小時全部的樣本重算，再靠 key（站點＋小時）delete+insert 換掉舊列，所以舊的小時也會被更新。
- 檢查三種：unit test（建之前，驗 SQL 邏輯）、contract（建的當下，驗欄位名稱與型別）、data test（建之後，驗真實資料）。檢查放在會出錯的那層；失敗會擋下游，但不刪資料。
- unit test 的 yml：寫在 `unit_tests:` 底下，每個測試由 `name`、`model`（被測 model 的 `.sql` 檔名）、`given`（被測 model 直接讀的 `input`，加上手寫的 `rows`）、`expect`（從 `given` 手算的答案）組成；`given`、`rows` 這種可能有好幾個的地方用 `-` 開頭，只有一項也一樣。
- 測增量 model 的 unit test：yml 寫兩張假的查詢結果，int 的「現在」和 mart 的「上一版」（`input: this`，開 `is_incremental: true` 時必填），讓 mart 真正的 SQL 跑一次再比 expect；watermark 每次只從 `this` 算一次，int 每列都跟它比（大於或等於就選，小於或 NULL 不動）。每筆測資都要對現行程式測到別筆測不到的情況（Andrew 2026-11-17）。確認的方法：在副本把 model 改壞，看 test 是不是 FAIL 在那一列（12/04 B 的 test（二）改壞 9 種都抓到，見 D17 unit test 那則的 12-04 補）。
- 對帳測試（singular test）：在 `dbt/tests/` 寫一段 SELECT，把「增量的 mart 和重算結果不一樣的列」查出來，dbt 自動數列數，0 列 PASS、有列 FAIL；它驗的是增量過程沒漏，公式本身對不對要靠手算答案的 unit test。每次 build 只比最近 2 天有樣本寫入的小時、每 30 天全量（Andrew 2026-11-18）；篩選要寫在 GROUP BY 之前，所以從 stg 讀樣本自己分組。
- 測失敗情境用假來源表：放在自己的 schema（`schema.表`），用 `(like 來源表)` 照抄欄位（不抄資料、預設值、約束），fixture 建好要 commit，dbt 的連線才看得到；`drop schema … cascade` 連同 schema 裡的東西和建在它上面的物件一起刪，不動 `public`（D19，2026-11-23）。
- 沒 commit 的 `alter table` 會拿著整張表最強的鎖（`AccessExclusiveLock`），別的連線連 `select` 都要等到它 commit；測試改完表要先 commit 再叫 dbt，否則測試等 dbt、dbt 等鎖，整個卡住（2026-11-23）。
- `--vars` 的字串是 YAML：`鍵: 值` 的冒號後面要空一格；寫成 `{a:b}` 會變成一個叫 `a:b`、值是空的鍵，變數根本沒設到，`var()` 默默用預設值，dbt 不會報錯。`subprocess.run` 的清單裡整串當成一個元素就好，在 shell 裡要用單引號把整串包起來（D19，2026-11-23）。
- 指令：`dbt run` 只建、`dbt test` 只檢查、`dbt build` 照上下游順序邊建邊檢查（沒過就 SKIP 下游）、`dbt show` 只看結果。會不會建表看兩件事：檔案在 `models/`，而且指令是 `run` 或 `build`。全新的資料庫第一次要先 `dbt run` 建出 mart：`dbt build` 會先跑 unit test，而 `input: this` 要表先存在（2026-11-24）。
- 測試要能在全新的 schema 跑：用 `select to_regclass('schema.表')` 問 mart 在不在（不在回 `None`，不報錯，不用 `FROM`），沒有就先 `run` 再 `build`，有就直接 `build`。不要用查表會不會報錯來判斷：交易裡一句出錯，後面每句都會被拒絕，直到 `rollback`（D19，2026-11-24）。
- 新鮮度檢查：`dbt source freshness --select source:來源.表` 查那張表最新一筆（`max(loaded_at_field)`）離現在多久；WARN 結束碼 0（task 還是 success），ERROR STALE 結束碼 1。`source` 是固定指令，不是檔案；名字寫在 `models/` 底下任何一個 `.yml`，dbt 全部讀完再用名字找，不用指名檔案。一定要寫 `--select`：預設選擇器選不到來源表，會什麼都沒查就成功（2026-11-24）。門檻寫成 `{count: 數字, period: minute／hour／day}`：`count` 是數字，不是筆數，要用整數（1.5 小時寫 90 分鐘）；少寫其中一個不會報錯，那一級就不會觸發（2026-11-24）。
- 目前的決定：`coverage` 與 `sample_count` 於 2026-11-13 拿掉（漏抓看 `run_status`）；mart 用 `ref` 讀 intermediate、不重算；新鮮度要不要放 mart 待 Andrew 決定。
- dbt 失敗不會變成 Python 的例外，只會回傳結束碼 1：`subprocess.run` 預設不 raise（加 `check=True` 才會），D19 用 `assert returncode != 0` 加上錯誤訊息確認；正式環境由 Airflow 看結束碼，把 task 標成 failed。
- 中斷安全靠交易加 watermark：mart 自己記上次寫到哪（最大的 `last_ingested_at`），整批寫入在同一個交易、最後才 COMMIT，中斷就整批不算、watermark 不動，下次從同一個位置重做；每列各自 commit 會讓 watermark 跳過還沒寫的舊列。delete+insert 管的是另一件事：mart 一小時一列、資料每半小時一批，同一站同一小時會被重寫，先刪再寫才不會變兩列。
- watermark 已經是最新（這次沒有新資料）時，incremental 這次幾乎沒輸出，但表不會被清掉：SELECT 的結果只是「這次要換的那一批」，delete+insert 只刪表裡跟這批同 key 的列，再插入這批。用 `>=` 時，剛好等於 watermark 的列會再輸出一次，刪掉再插回一樣的內容；用 `>` 就是 0 列。真的會一直沒輸出的是空表：max 是 NULL，`>= NULL` 永遠不成立，所以第一次真的建置要加 `--full-refresh`（2026-12-03，見 11/17「incremental 怎麼運作」那則的 12/03 補）。
- 兩個來源、兩個排程寫同一張下游表時（B），不用「比最大值」，改成「比版本」：每個來源的載入時間各存一欄，增量時用 `not exists` 到 `{{this}}` 找站號、小時、兩個版本都一樣的列，找不到才重算。不怕晚 commit；代價是每輪要跟整張表比（見 12/04「載入時間怎麼設計」那則）。
- yml 的 `description`：替 model 和欄位寫給人看的說明，dbt 解析時讀進 manifest，`dbt docs` 看得到；只寫看名字會誤解、或意思跟上游不一樣的欄位，用白話加例子；它不檢查任何東西（欄位名寫錯也不報錯，要檢查用 contract／test），而 yml 一寫壞整個專案都解析失敗（見本節 12/04「yml 的 description」那則）。

### 2026-11-10：sources.yml 是做什麼的，以及資料庫、schema、表三層名字

問題：`sources.yml` 要幹嘛？應該寫什麼？為什麼 `schema` 寫 `public`，不是 `profiles.yml` 裡那個 schema，也不是 `youbike_test`？`raw_bytes`、`response` 對應的 schema 在哪？

結論：**`sources.yml` 是一本登記簿：替資料庫裡本來就有的表取短名字。model 用短名字讀表，dbt 把它換成完整表名，並記下「這個 model 的資料從這張表來」。** 你的既有表在 `youbike_test` 資料庫的 `public` schema 裡，所以 `schema` 寫 `public`，`tables` 底下寫 `response`（要用時再加 `raw_bytes`）。

#### 「schema」有兩種意思

| 意思 | 指什麼 | `raw_bytes` 的例子 |
|---|---|---|
| ① 表的結構 | 一張表有哪些欄位、什麼型別 | `sql/practice/raw_response.sql` 的 `CREATE TABLE raw_bytes (...)` |
| ② PostgreSQL 的 schema | 資料庫裡放表的「資料夾」 | `public` |

`.yml` 裡的 `schema:` 一律是意思 ②。表的結構（意思 ①）寫在 `columns:` 底下；HTML D14 的「來源 schema／型別」指的是意思 ①。這裡的「資料夾」是資料庫裡的分區，Finder 看不到。

#### 三層名字：資料庫.schema.表

```text
youbike_test（資料庫）
└── public（意思②的 schema）
    ├── raw_bytes（表）── 欄位 id、body、batch_id、fetched_start_at（意思①的結構）
    ├── response（表）
    └── run_status（表）
```

| 層 | 你的實際值 | 寫在哪 |
|---|---|---|
| 資料庫 | 測試 `youbike_test`、正式 `youbike` | `profiles.yml` 的 `dbname`（`YOUBIKE_TEST_DB_NAME`） |
| schema | `public` | `sources.yml` 的 `schema` |
| 表 | `response`、`raw_bytes` | `sources.yml` 的 `tables` 底下的 `name` |

在測試庫實跑三種寫法：

```text
connected to: youbike_test
schemas here: ['public']
SELECT count(*) FROM public.response                 -> 36327 rows
SELECT count(*) FROM youbike_test.response           -> UndefinedTable: relation "youbike_test.response" does not exist
SELECT count(*) FROM youbike_test.public.response    -> 36327 rows
```

兩段式名字的第一段會被當成 schema；`youbike_test` 是資料庫名，不是 schema，所以第 2 種找不到表。

（`schema.表` 點號的其他實跑結果，見〈D19 的假來源表〉一則的「`schema.表` 的點號」。）

#### public 是哪來的

PostgreSQL 建資料庫時就會自動建一個叫 `public` 的 schema。建表時沒寫 schema（例如 `CREATE TABLE response (...)`），表就放進 `public`。兩個資料庫實查：

```text
youbike_test: search_path = "$user", public | tables: ['public.raw_bytes', 'public.response', 'public.run_status']
youbike: search_path = "$user", public | tables: ['public.raw_bytes', 'public.response', 'public.run_status']
```

`search_path` 是沒寫 schema 時 PostgreSQL 依序去找的地方：先找和帳號同名的 schema（沒有建），再用 `public`。所以平常寫 `response`，其實是在用 `public.response`。

`sources.yml` 不寫 `schema` 時，dbt 不會用這個預設，而是把來源的 `name` 當成 schema 名（例如取名 `youbike`，就會去找 `youbike.response`，找不到）。所以要明確寫 `schema: public`。來源的 `name` 只是自己取的標籤，和資料庫名無關；怕和 `youbike` 資料庫混淆，可以取 `raw` 之類的名字。

#### 範例：有沒有登記的差別（商店訂單，獨立小專案）

```yaml
# models/sources.yml
sources:
  - name: shop          # 分類名，自己取
    schema: public      # 表在哪個 schema（資料夾）
    tables:
      - name: orders    # 表的真名
```

```sql
-- models/stg_orders.sql
select * from {{ source('shop', 'orders') }}
```

```text
-- 拿掉 sources.yml 時
Compilation Error
Model 'model.no_version_demo.stg_orders' (models/stg_orders.sql) depends on a source named 'shop.orders' which was not found
-- 放回 sources.yml，dbt compile 的結果
select * from "none"."public"."orders"
```

`"none"` 是範例 profile 填的資料庫名，`"public"` 來自 `sources.yml` 的 `schema`，`"orders"` 來自 `tables`。換成你的專案，連測試庫時會編譯成 `"youbike_test"."public"."response"`。

跑 dbt 時：先讀所有 `.yml` 建好登記簿；讀到 `{{ source(...) }}` 時查登記簿換成完整表名；同時記下依賴，所以 `dbt ls --select +模型` 能一路列到 `source:...`，這就是 lineage。直接在 SQL 寫 `public.response` 也能跑，但 lineage 會斷在 staging，之後的新鮮度檢查也是掛在 source 上，表改名時還得每個 model 都改。

#### profiles.yml 的 schema 和 sources.yml 的 schema

| 寫在哪 | 意思 | 方向 |
|---|---|---|
| `profiles.yml` 的 `schema` | dbt 把自己建的 staging、mart 放在哪 | 寫出去 |
| `sources.yml` 的 `schema` | 要讀的既有表放在哪 | 讀進來 |

圖書館範例裡 `profiles.yml` 寫 `demo_library`、`sources.yml` 寫 `demo_library_src`，dbt 從 `demo_library_src.loans` 讀，建出來的放進 `demo_library`：

```text
OK created sql view model demo_library.stg_loans
```

要分開的原因：dbt 每次會砍掉重建自己的 model；和原始表放在同一個 schema，萬一 model 和原始表撞名，原始資料會被蓋掉。`profiles.yml` 的 schema 取新名字（例如 `analytics`），不存在 dbt 會自己建。

#### 為什麼先接測試庫

任務 3 在開發：會反覆建、砍、重建 view 或表，正反測試要故意放不合格資料，寫錯的 SQL 也可能掃整張大表。正式庫每 30 分鐘就有 Airflow 寫入，而且在 USB 2.0 的硬碟上；測試庫帳號已確認能建 schema，正式庫權限還沒開；dbt 接 DAG 和正式庫排在任務 5（D20）。測試庫的 `response` 有 36,327 列，夠開發；其中有測試留下的未來時間 slot（例如 2098、2099 年），算小時資料時看到是正常的。

#### version: 2

`.yml` 開頭的 `version: 2` 是 dbt 這類設定檔的格式版本，不是專案版本（專案版本是 `dbt_project.yml` 的 `version: "1.0"`）。官方文件說 dbt 1.5 起可以省略；用 dbt 1.12.6 實測，沒寫 `version: 2` 的 `sources.yml` 照樣能讀：

```text
no_version_demo.stg_orders
source:no_version_demo.shop.orders
```

#### 你的 sources.yml 要寫什麼

- `sources` 底下的 `name`：分類名，自己取。
- `schema`：`public`。
- `tables` 底下每張表一個 `- name:`：`response`；要用 `raw_bytes` 時再加。
- `columns`：想記錄表的結構就加，照 `CREATE TABLE` 寫欄位與 `data_type`；只是紀錄，不會擋錯（source 不能用 contract）。
- source tests：不用加。`response` 的 NOT NULL、站點＋採樣時間不重複、數量不為負、`station_active` 只能 0／1 都已經由資料庫約束（D3）擋住，在 dbt 再驗一次抓不到新的錯；正反測試放在 staging。

#### 2026-11-13 補充：怎麼分辨兩種 schema、DDL、dbt 的 schema 何時建立

- **怎麼分辨：** 出現在設定檔或 SQL 關鍵字裡的 schema（`schema: public`、`CREATE SCHEMA`、`public.response`）一律是意思 ②；講設計或結構時（「schema 設計」「schema 變更」「這張表的 schema」）通常是意思 ①。
- **DDL：** 定義結構的 SQL（`CREATE TABLE`、`ALTER TABLE`）統稱 DDL（Data Definition Language），寫的就是意思 ①。dbt 社群慣例常把描述 model 欄位的 yml 命名成 `schema.yml`，那也是意思 ①。
- **`dbt` 這個 schema 何時出現：** `profiles.yml` 寫的 `schema: dbt` 要等第一次成功 build 出 model，dbt 才會建立。2026-11-13 查測試庫時只有 `public`，原始表 `raw_bytes`、`response`、`run_status` 都在裡面，`search_path` 是 `"$user", public`。

一句話記法：`.yml` 的 `schema` 是資料夾，`public` 就是你既有表所在的資料夾；資料庫名交給 `profiles.yml`，表名寫在 `tables` 底下。

核對依據：2026-11-10 在本機 Youbike/.venv（Python 3.9.6）連 youbike_test 與 youbike 唯讀實查；商店範例用 Youbike/.venv-dbt 的 dbt-core 1.12.6 實跑（只 parse／compile，不連資料庫建東西）；圖書館範例是 2026-11-09 在 youbike_test 另開 schema 實跑、跑完已刪除。本筆記不增加驗收完成數。

### 2026-11-11：dbt 為什麼用 source() 讀表，不直接寫表名

問題：staging 的 SQL 可以直接寫 `from public.response`，為什麼要寫 `{{ source('youbike', 'response') }}`？只是換個寫法，dbt 能多知道什麼？有什麼好處？

結論：**`{{ }}` 裡的東西是 dbt 在 compile 時自己執行的；直接寫的表名只是一段文字，dbt 不會去讀懂它。** `source()` 執行時做兩件事：去 `sources.yml` 查出這張表真正的位置，換進 SQL；同時把「這個 model 讀了這張表」記進 `target/manifest.json`。有了這份依賴紀錄，dbt 才能在來源檢查失敗時自動停下下游、自動排執行順序、只跑受影響的部分，並畫出 lineage。model 之間互相讀用 `ref()`，道理相同。

#### 範例 1：compile 之後長怎樣

同一個專案裡，`stg_product_snapshot` 用 `source()`，`stg_hardcoded` 直接寫表名。跑 `dbt compile` 後：

```text
-- compiled stg_product_snapshot.sql
select
    product_id,
    captured_at,
    price,
    stock,
    discontinued,
    import_batch
from "youbike_test"."demo_store_src"."product_snapshot"
-- compiled stg_hardcoded.sql
select product_id, captured_at, stock
from demo_store_src.product_snapshot
-- manifest.json depends_on
stg_product_snapshot -> ['source.store_demo.store.product_snapshot']
stg_hardcoded -> []
```

- **用 `source()` 的：** 被換成完整的 `"資料庫"."schema"."表"`，manifest 也記下它依賴 `product_snapshot`。
- **直接寫的：** 送出去的 SQL 原封不動，依賴是空的 `[]`。

#### 範例 2：dbt 看得到的依賴（lineage）

```text
-- dbt ls --select +stg_product_snapshot
    store_demo.stg_product_snapshot
    source:store_demo.store.product_snapshot
-- dbt ls --select +stg_hardcoded
    store_demo.stg_hardcoded
-- dbt ls --select source:store+
    store_demo.stg_product_snapshot
    source:store_demo.store.product_snapshot
```

`+model` 列出往上游依賴的東西，`source:store+` 列出這個來源往下游影響到的東西。直接寫表名的 `stg_hardcoded` 兩邊都看不到它和來源的關係。

#### 範例 3：來源有問題，下游自動停下來

來源表放一列 `product_id` 是 NULL，`sources.yml` 對它設 `not_null`，跑 `dbt build`：

```text
    1 of 3 OK created sql view model demo_store.stg_hardcoded ...................... [CREATE VIEW in 0.15s]
    2 of 3 FAIL 1 source_not_null_store_product_snapshot_product_id ................ [FAIL 1 in 0.08s]
    3 of 3 SKIP relation demo_store.stg_product_snapshot ........................... [SKIP]
    Done. PASS=1 WARN=0 ERROR=1 SKIP=1 NO-OP=0 REUSED=0 TOTAL=3
```

用 `source()` 的 model 因為來源檢查失敗被 `SKIP`；直接寫表名的照樣建出來，壞資料就流下去了。

#### 放到任務 3 的好處

1. **擋壞資料：** `response` 的 source tests 失敗時，staging、小時統計、mart 都會停下來，不會算出錯的數字。
2. **順序不用自己排：** 三層用 `ref()` 串起來，`dbt build` 自動照 staging、小時統計、mart 的順序跑；以後加 weather、calendar 也一樣。
3. **只跑受影響的部分：** `--select stg_youbike_snapshot+` 只重建它和所有下游。任務 4（增量）和任務 5（接排程）會用到。
4. **往上追問題：** mart 數字怪時，用 `dbt ls --select +mart_station_hourly` 看它從哪幾張表算出來。D14 要的 lineage 就是這個。
5. **位置只寫一次：** schema 只寫在 `sources.yml`。用 `var` 切到壞資料做反測時，所有 model 跟著換，不用改每支 SQL。

#### 同一串問答的其他觀念

- **staging 是新建的 view：** `stg_youbike_snapshot` 是 dbt 用 `.sql` 檔名新建的 view。`.sql` 決定內容；`.yml` 是它的說明書（contract 型別、tests），描述的是 model 的輸出，不是來源表。來源表的欄位寫在 `sources.yml`，靠縮排分哪張表。
- **`.yml` 怎麼對到 model：** 靠 `- name: stg_youbike_snapshot` 這一行，不是靠檔名；一個 model 一個 `.yml` 只是習慣。
- **兩張表都有 `id`：** 在 SQL 用別名指定來源（`o.id`），再用 `as` 改成不同名字。`.yml` 寫 `as` 之後的名字；寫錯時 contract 會列出 `missing in definition`（yml 有、SQL 沒有）和 `missing in contract`（SQL 有、yml 沒有）。
- **先寫 SQL 再寫 `.yml`：** 比較順。型別不確定可以先猜，contract 失敗時 `definition_type` 就是實際型別；欄位沒寫齊前先不要開 contract。`dbt show --select 模型 --limit 5` 可以預覽輸出。
- **staging 只選欄位：** 一列仍是一站一個 slot；不分組、不 join、不刪資料、不補值。`station_active` 可以是 NULL（9/24、9/29 定案），`ingested_at` 舊資料是 NULL 代表不知道（9/29 定案）。
- **反測怎麼做：** `response` 有 DB 約束，壞資料寫不進去，所以要另開沒有約束的 fixture 放壞資料，讓 `sources.yml` 的 schema 用 `var` 讀，執行時用 `--vars` 指過去。`accepted_values` 不把 NULL 算失敗。

#### ref 和 source 的寫法（2026-11-13 補）

| 用途 | 寫法 | 幾個名字 |
|---|---|---|
| 讀 dbt 外面的原始表（入口） | `{{ source('youbike', 'response') }}` | 兩個：來源群組名＋表名 |
| 讀 dbt 自己建的 model（之後全部） | `{{ ref('int_station_hourly_availability') }}` | 一個：檔名，不含 `.sql` |

- **一定要有 `{{ }}`：** 這是 dbt 的 Jinja 語法，dbt 先把它換成真正的表名，再交給 PostgreSQL。沒有大括號時，PostgreSQL 會把 `ref(...)` 當成一個叫 `ref` 的函式，執行就報錯。
- **source 的第一個名字不是資料庫名稱：** `'youbike'` 是 `sources.yml` 裡 `- name: youbike` 取的群組名，對應 `schema: public`；連哪個資料庫由 `profiles.yml` 決定。dbt 專案名稱剛好也叫 `youbike`，但那是另一個名字。
- **ref 只寫檔名、不寫資料夾：** 檔案放在 staging、intermediate 還是 marts 都一樣，所以整個專案的 model 檔名不能重複。

```text
-- 圖書館範例的 dbt ls 輸出
library_demo.marts.latest_loan
library_demo.staging.stg_loans
source:library_demo.library.loans
```

model 會列出所在資料夾，但 `ref` 只需要 `stg_loans`；source 要兩段（`library` 群組裡的 `loans` 表）。兩種寫法最後都會換成真正的表名：source 換成 `public.response`，ref 換成 `profiles.yml` 設的 `dbt` schema 底下 dbt 建出來的表。

一句話記法：`source()`／`ref()` 是讓 dbt 記下「誰讀誰」；有了這份紀錄，dbt 才能幫你擋壞資料、排順序、挑範圍、畫 lineage。

核對依據：三個範例在 2026-11-11 用本機 Youbike/.venv-dbt（dbt-core 1.12.6、dbt-postgres 1.11.0）連 youbike_test 實跑，用的是暫時的示範 schema，跑完已刪除。本筆記不增加驗收完成數。

### 2026-11-12：view、staging 和資料庫上下游的關係；materialized 決定建出什麼，view 和 table 差在哪

問題：staging（`stg_youbike_snapshot`）只是原樣 select，為什麼要有它？下游不是一樣要改？DB 約束不是已經會抓錯？view 是不是 cache？是不是為了資安？大家要資料是不是去敲 staging，再由它連 DB？

結論：**staging 是原始表和所有下游 model 之間唯一的一道門，像翻譯層：左邊接來源的名字，右邊輸出固定的名字和型別。** 它建成 view，而 view 存的是「查詢」不是「資料」：本身在 DB 裡、佔 0 bytes，每次被查都由 PostgreSQL 當場展開去讀原表，所以永遠是最新資料。dbt 只在 `dbt run` 時建立或更新這些 view，查資料時不參與。

#### 整條上下游

```text
查 mart_station_hourly（一般人或 Metabase 查這層）
  → PostgreSQL 展開 mart 的 SELECT，讀小時統計那層
  → 展開小時統計的 SELECT，讀 stg_youbike_snapshot
  → 展開 staging 的 SELECT，讀 public.response 的實際資料
```

全部在同一個 PostgreSQL 裡一次跑完。staging 不是另一個「去連 DB」的服務，它就是 `dbt` schema 裡的一個 view。

#### staging 為什麼存在

1. **來源變了只改一處：** 來源表的欄位名稱只出現在 staging。11/10 的改名如果發生在下游都寫好之後，只要把 staging 從 `select fetched_start_at as slot_time` 改成 `select slot_time`；小時統計和 mart 讀的是 staging 給的 `slot_time`，一個字都不用改。下游從第一天就寫 `ref('stg_youbike_snapshot')`，所以「把 response 換成 stg」只在寫 model 時做一次。
2. **型別在門口擋下：** `.yml` 的 contract 鎖住欄位型別，來源型別被改掉時 staging build 就失敗，不會一路流到 mart。
3. **只給下游需要的欄位：** 例如 `id` 不選。
4. **lineage 和自動停止的起點：** `response` → staging → 小時統計 → mart。
5. **之後每個來源都照這個模式：** weather、calendar 各有自己的 `stg_`，跨來源 join 在小時統計或 mart 層做。

#### DB 約束和 contract 擋的東西不一樣

- **DB 約束擋「寫進來的資料值」：** NOT NULL、UNIQUE、CHECK、FK。所以 2026-11-11 Andrew 決定 staging 不寫 tests，正反測試移到小時統計層。
- **contract 擋「來源結構被改掉」：** 改欄位型別在 DB 是合法操作，不會報錯，下游結果卻會悄悄變掉。

```text
before: stock / 2 = 2
ALTER TABLE ... TYPE numeric: no error
after:  stock / 2 = 2.5000000000000000
```

同一句 `stock / 2`，欄位從 integer 改成 numeric 後，從整數除法的 2 變成 2.5，NOT NULL 和 CHECK 都照樣通過，沒有任何錯誤。staging 有 contract 的話，build 時就會出現 `data type mismatch`。

#### view 不是 cache

10 萬列的表和讀它的 view：

```text
table size: 4608 kB | view size: 0 bytes
what the view stores: SELECT id, value FROM readings WHERE (value > (10)::numeric);
querying the view runs: ->  Seq Scan on readings  (cost=0.00..1490.40 rows=24384 width=0)
```

view 佔 0 bytes，存的是那句 SELECT；查 view 時執行計畫掃的是原表。像 cache 的是 dbt 的 `materialized='table'`：

```text
right after dbt run (source has 1 row): view 1 | table 1
after inserting 1 more row       : view 2 | table 1
after the second dbt run          : view 2 | table 2
```

view 馬上看到新資料；table 停在舊結果，要再跑一次 `dbt run` 才更新。table 要在 model 最上面寫 `{{ config(materialized='table') }}`；任務 4 的 incremental 是只把新資料加進表裡。

#### view 的用處和代價

- **把查詢取名字：** 下游像讀表一樣讀它，查詢邏輯只寫一次。
- **翻譯層：** 隱藏來源細節，讀的人只認 view 給的欄位。
- **永遠最新、不佔空間。**
- **控制權限：** 只開 view 不開原表，Phase 9 讓 Metabase 唯讀時會用到。
- **代價：** 每次查都要重算。很重又常被讀的查詢（之後的小時統計、mart）可能改用 table 或 incremental，任務 4 評估。

view 最核心的目的是讓「看到的資料樣子」和「實際怎麼存」分開（資料庫裡叫邏輯資料獨立性），資安是同一個特性延伸出來的用法。view 也不一定是原表的子集：可以只挑部分欄位或列，也可以算出原表沒有的值，例如每小時平均和 coverage（coverage 已於 2026-11-13 拿掉）。

一句話記法：view 是存起來的查詢，不是存起來的資料；staging 這個 view 是來源和下游之間的翻譯層，來源怎麼變都只改它。

核對依據：範例在 2026-11-12 用本機 Youbike/.venv（psycopg）與 .venv-dbt（dbt-core 1.12.6、dbt-postgres 1.11.0）連 youbike_test 實跑，用的是暫存表與暫時的示範 schema，跑完已刪除。staging 不寫 tests 的決定見 HTML 的 D14、D15 列。本筆記不增加驗收完成數。

#### dbt 預設把 model 建成 view；materialized 決定建出什麼（2026-11-17 補）

model 的 `.sql` 檔裡只寫 `SELECT`。「把結果存成什麼」的那句 SQL 是 dbt 自己包在外面的；沒寫 `config(materialized=...)` 時，預設建成 **view**。

例如 `mart_station_hourly.sql` 只寫了 `Select ... from int`，2026-11-17 build 時 dbt 實際送出的 SQL（在 `dbt/target/run/` 裡）是：

```text
create view "youbike_test"."dbt"."mart_station_hourly__dbt_tmp"
as (
  Select station_id,slot_hour,max_rent_bikes, ...
from "youbike_test"."dbt"."int_station_hourly_availability"
);
```

`create view ... as (` 是 dbt 加的；`__dbt_tmp` 是暫時名字，建好後 dbt 會改回 `mart_station_hourly`。

`materialized` 只管這個 model **自己被建成什麼**。它從哪裡讀資料，看的是 `FROM` 裡的 `ref()`／`source()`，跟 `materialized` 無關。同一段 `select 'apple' as name, 3 as qty`，四種值實跑的結果：

| `materialized` | dbt 送出的 SQL | Postgres 裡出現的東西 |
|---|---|---|
| 不寫（預設 view） | `create view ...` | `VIEW` |
| `'table'` | `create table ...` | `BASE TABLE` |
| `'incremental'`（第一次跑） | `create table ...` | `BASE TABLE` |
| `'ephemeral'` | 不送任何 SQL | 什麼都沒有 |

- **table、incremental：** 存的是跑出來的每一列資料。第一次跑兩者看起來一樣，差別在之後再跑的時候（任務 4）。
- **ephemeral：** 不在資料庫建任何東西；下游 model 用到它時，dbt 把它的 SELECT 直接嵌進下游的 SQL。

核對依據：mart 的 SQL 讀自 2026-11-17 15:53 build 留下的 `dbt/target/run/youbike/models/marts/mart_station_hourly.sql`；四種值在測試庫的暫存專案實跑（dbt 1.12.6），Postgres 類型查自 `information_schema.tables`，跑完已刪除。ephemeral 嵌進下游是 dbt 的既定行為，這次沒有另外實跑下游。本筆記不增加驗收完成數。

#### view、table、incremental 怎麼運作、差在哪（2026-11-17 補；12/04 加上 incremental 那欄，以及「回來查某一段時間」「上游 view 被重建」「欄位改了」三列）

| | view | table | incremental |
|---|---|---|---|
| 資料庫裡存什麼 | 只存那段 SELECT 的文字（VIEW） | SELECT 跑出來的每一列資料（BASE TABLE） | 同 table，也是真的表 |
| SELECT 什麼時候跑 | 每次有人查它的時候 | dbt build 的時候整段跑一次，存成新表再換掉舊表 | 第一次跟 table 一樣；之後只跑 `{% if is_incremental() %}` 那段選出的列，換進原本的表（B 用 delete+insert） |
| 來源有新資料時 | 下次查詢就看得到 | 看不到，要重新 build 才會更新 | 要重新 build，每次只補新的或變了的 |
| 可以回來查某一段時間嗎 | 可以，查的當下從來源重算（來源表的歷史要還在） | 可以，讀存好的列 | 可以，讀存好的列 |
| 查詢的成本 | 每次都從來源重算一遍，資料越多越慢 | 直接讀存好的列，很快 | 直接讀存好的列，很快 |
| build 的成本 | 只存文字，很快，跟資料量無關 | 要把整段 SELECT 跑完，資料越多越慢 | 只算新的或變了的（前提是篩選條件真的讓它少讀） |
| 佔用空間 | 幾乎不佔 | 每一列都存在磁碟上 | 每一列都存在磁碟上 |
| 上游的 view 被 dbt 重建時 | 會被 `drop … cascade` 一起刪掉（見下面 12/04 補） | 不受影響 | 不受影響 |
| SQL 的欄位改了 | 下次 build 就照新的 | 下次 build 就照新的 | 表結構不會自己改，要 `--full-refresh` |

**實測：** 兩個 model 的 SELECT 完全一樣，只差 table 那個檔案第一行多了 `{{ config(materialized='table') }}`：

```sql
select shop, sum(amount) as total
from {{ source('demo', 'sales') }}
group by shop
```

來源表 `sales` 先放兩筆（100、50），接著依序操作：

```text
## 1. dbt run (sales: 100, 50)
   1 of 2 OK created sql table model demo_vt.shop_total_table .. [SELECT 1 in 0.13s]
   2 of 2 OK created sql view model demo_vt.shop_total_view .. [CREATE VIEW in 0.05s]
## 2. query both
    view | A | 150
    table | A | 150
## 3. insert 30 into sales, no dbt run, query both
    view | A | 180
    table | A | 150
## 4. EXPLAIN (what Postgres does when you query each)
  -- view:
    HashAggregate  (cost=29.05..31.05 rows=200 width=40)
      Group Key: sales.shop
      ->  Seq Scan on sales  (cost=0.00..22.70 rows=1270 width=36)
  -- table:
    Seq Scan on shop_total_table  (cost=0.00..22.00 rows=1200 width=40)
## 5. dbt run again, query both
    view | A | 180
    table | A | 180
## 6. what is stored
    shop_total_view |  SELECT shop, sum(amount) AS total FROM demo_vt.sales GROUP BY shop;
    sales | 3
    shop_total_table | 1
```

- **第 3 步：** 來源多了 30，沒有重跑 dbt。view 馬上變成 180，table 還停在 150，因為 table 存的是上次 build 那一刻的結果。
- **第 4 步：** 查 view 時，Postgres 實際上是去掃 `sales` 再分組加總（`HashAggregate`、`Seq Scan on sales`），也就是把 SELECT 重跑一遍；查 table 只是把存好的列讀出來（`Seq Scan on shop_total_table`）。
- **第 5 步：** 再跑一次 dbt，table 重新跑了整段 SELECT（`SELECT 1` 表示寫入 1 列），這時才變成 180。
- **第 6 步：** view 在資料庫裡只有一段定義文字；table 真的存了 1 列資料。

**放回 YouBike：** 目前 staging、int、mart 都是 view，所以每查一次 mart，Postgres 都要從 `response` 的全部列重新分組計算。好處是重播寫進來的資料，下次查詢就看得到；壞處是 `response` 每 30 分鐘就多一批，查詢會越來越慢。任務 4 把 mart 改成表（增量），就是為了不用每次重算；代價是表要重新 build 才會更新。

**怎麼選：** 業界常見的做法是，輕量的整理層（例如 staging）用 view；會被頻繁查詢、計算又重的 mart 存成 table 或 incremental。

核對依據：上面的輸出是 2026-11-17 在測試庫的暫存專案實跑（dbt 1.12.6）；查詢計畫用 `EXPLAIN`，儲存內容查自 `pg_views` 與 `pg_stat_user_tables`，跑完已刪除。第 6 步的 view 定義原本分成四行，這裡合成一行。本筆記不增加驗收完成數。

#### view 會被上游的重建連帶刪掉；incremental 改欄位要 full refresh；怎麼選（2026-12-04 補）

問題（Andrew 12/04）：「3,4為什麼要改成table?」「那什麼情況適合用view?」「incremental是一種資料類型？所以類似table可以隨時查到？」「為什麼hourly這種資料用view?我以為他更像是table(就是我要知道特定時間段時可以回來查）」「你掃我的code base判斷一下是不是有某些view可以改成table，然後view/table/incremental的差異，幫我寫入筆記」

結論：**view、table、incremental 都是 dbt 的「建法」（materialization），不是資料類型。** view 只存一段 SELECT，被查的時候才算；table 和 incremental 在資料庫裡都是真的表，差在 dbt 每次怎麼更新：table 整張重建，incremental 只換新的或變了的列。三種一起比見上面那張表（11/17 補，12/04 加上 incremental 那欄與三列），incremental 怎麼找新資料見 2026-11-17 那則；這段補 view 會被連帶刪掉、incremental 改欄位要 full refresh、怎麼選，以及專案裡的 view 要不要改。

正式庫 12/04 查 `information_schema.tables`：`mart_station_hourly`、B（`mart_station_hourly_youbike_merge`）是 `BASE TABLE`；`stg_youbike_snapshot`、`stg_weather_observation`、`int_station_hourly_availability`、`int_weather_station_hourly` 是 `VIEW`。12/04 中午也用唯讀連線查了 `int_weather_station_hourly`（view）12/04 08:00–11:00 這段，三個小時各 876 站，view 一樣可以回來查任何一段時間。

##### 1. view 會被上游的重建連帶刪掉（實測）

dbt 重建 view 的步驟在 dbt-core 的 `materializations/models/view.sql`：先建 `__dbt_tmp`，第 52 行把舊的改名成 `__dbt_backup`，第 55 行把新的改成正式名字，第 66 行刪掉 backup；刪的語法在 `relations/view/drop.sql` 第 13 行：`drop view if exists … cascade`。PostgreSQL 的 view 認的是「建它的時候用的那個物件」，舊的被 cascade 刪掉時，建在它上面的 view 跟著被刪；用它建出來的 table 已經把結果存成資料，不受影響。

測試庫的暫存 schema 實跑（`stg` 像 `stg_youbike_snapshot`；`child_view`、`child_table` 像改之前、改之後的 nearest、mapping）：

```text
## before: child_table=TABLE, child_view=VIEW, src=TABLE, stg=VIEW
## rebuild stg the way dbt does it
   create view stg__dbt_tmp as select id, v from src
   alter view stg rename to stg__dbt_backup
   alter view stg__dbt_tmp rename to stg
   drop view if exists stg__dbt_backup cascade
   NOTICE: drop cascades to view notes_cascade_demo.child_view
## after:  child_table=TABLE, src=TABLE, stg=VIEW
## select from child_table: [(1, 20), (2, 40)]
## select from child_view: UndefinedTable - relation "notes_cascade_demo.child_view" does not exist
```

- 重建 `stg` 之後，`child_view` 不見了，查它報 `relation … does not exist`；`child_table` 還在，資料也在。
- 同一次 dbt 執行裡，上游重建完會接著重建下游的 view，所以平常看不出來；**上游和下游不在同一次執行裡建**時，下游的 view 就會消失，直到下次它自己被建。
- **放回 YouBike：** `int_station_weather_nearest`、`int_station_weather_mapping` 原本是 view，建在 `stg_youbike_snapshot` 上。`stg_youbike_snapshot` 每 :00、:30 由 YouBike 那輪重建，nearest、mapping 卻在 :20 由氣象 DAG 讀。12/04 11:30 那輪跑完，11:47 查正式庫這兩個已經不存在。所以照 2026-12-03 約 20:13 的決定，12/04 改成 table。

##### 2. incremental 改欄位要 full refresh

- dbt-core `materializations/models/incremental/incremental.sql` 第 15 行：`on_schema_change` 沒設時是 `ignore`；第 55–57 行：這時插入用的是**正式庫那張表現在的欄位**。
- SQL 少一欄（12/04 B 拿掉 `last_ingested_at`）：表還有那欄、SQL 沒有，下一次增量插入就失敗。SQL 多一欄：表沒有那欄，新欄位被默默丟掉，不會報錯。
- 改了 incremental 的欄位或算法，要 `dbt run --select 模型 --full-refresh` 重建一次。用 `run` 不用 `build`：`build` 會先跑 unit test，用到 `this` 的 test 從資料庫現在那張表讀欄位，表還是舊欄位時會報 `Invalid column name`。

##### 3. 怎麼選

適合 view：
1. 讀它的模型跟它在同一次 dbt 執行裡建：上游重建、把它刪掉的那一刻，同一次執行會馬上把它建回來。
2. 只會被讀一兩次，或計算很簡單（只是選欄位、改名、轉型）。
3. 要永遠最新，又不想另外排程更新它。
4. 不想佔空間。

改 table：計算重又會被反覆讀（例如之後給 Metabase 查）；上游跟它不在同一次執行裡建；要一份固定的結果、不跟著來源變。

改 incremental：資料大、每次只想處理新的或變了的列（`mart_station_hourly`、B）。

##### 4. 專案裡的 view 要不要改 table（12/04 掃 `dbt/models`）

| 模型 | 誰讀它、在哪一輪 | 判斷 |
|---|---|---|
| `stg_youbike_snapshot` | `int_station_hourly_availability`（:00/:30 同一輪）；nearest、mapping（:20） | 不改。只選欄位；改成 table 等於每半小時把 `response`（12/03 約 537 萬列、1.7 GB）整張複製一份到 WD_BLACK。nearest、mapping 已經是 table，它被重建也刪不到它們 |
| `stg_weather_observation` | nearest、`int_weather_station_hourly`（:20 同一輪） | 不改。只選欄位，資料小 |
| `int_station_hourly_availability` | `mart_station_hourly`（:00/:30 同一輪） | 不改成 table：下面的效能問題，改 table 解決不了 |
| `int_weather_station_hourly` | B（:20 同一輪） | 現在不改：天氣資料小。它每次被讀都把全部觀測重排一次，累積幾個月後會變重，到時改 incremental |

**順帶發現的效能問題（改 table 解決不了）：** `mart_station_hourly` 的增量條件 `last_ingested_at >= (select max(last_ingested_at) from {{this}})` 套在小時統計**分組之後**（`last_ingested_at` 是 `max(ingested_at)`）。測試庫 `EXPLAIN`：

```text
HashAggregate  (cost=3574.97..3738.82 rows=2185 width=57)
  Group Key: response.station_id, date_trunc('hour'::text, response.slot_time, 'UTC'::text)
  Filter: (max(response.ingested_at) >= (now() - '01:00:00'::interval))
  ->  Seq Scan on response  (cost=0.00..2100.28 rows=65542 width=33)
```

`Filter` 在 `HashAggregate` 裡，`Seq Scan on response` 沒有任何條件：每次都先把 `response` 整張讀完分組，最後才丟掉舊的小時。所以 :00、:30 那輪每次都掃整張 `response`；把 int 改成 table 一樣要整張算。要省得在分組**之前**先過濾（只算有新資料的那幾個小時），跟 D54 的索引一起處理。

##### 5. 面試怎麼問

- 「dbt 的 materialization 怎麼選？」→ 看被讀幾次、計算成本、要多新、上游是不是同一次建；staging 用 view，mart 用 table 或 incremental。
- 「incremental 模型加了一個欄位，跑完表裡卻沒有，為什麼？」→ `on_schema_change` 預設 `ignore`；要 `--full-refresh`，或設 `append_new_columns`、`sync_all_columns`。
- 「下游的 view 為什麼突然不見？」→ 上游被重建時用 `drop … cascade` 刪舊的，建在舊物件上的 view 一起被刪；讓它們在同一次執行裡建，或改成 table。

核對依據：2026-12-04 實查。dbt-core 1.12.6 安裝檔（`Youbike/.venv-dbt`）的 `view.sql`、`view/drop.sql`、`incremental.sql`；第 1 小節在測試庫的暫存 schema `notes_cascade_demo` 實跑，跑完已刪除；正式庫的物件類型、11:47 nearest 與 mapping 不存在、`int_weather_station_hourly` 那段查詢，都用唯讀連線；`EXPLAIN` 在測試庫跑（`dbt.int_station_hourly_availability`，資料比正式庫少，計畫的形狀一樣）。

#### 不是所有 mart 都用 table；三個常見誤解；上游 table 重建也會刪掉 view（2026-12-10 補）

問題（Andrew 12/10，任務 8 第 3 步看到 `mart_station_hourly_calendar.sql` 第 1 行要寫 `materialized='table'` 時）：「要怎麼判斷是不是要用table?是所有mart都用table嗎？」「重建很快，為什麼不是view?」「所以要計算就要存table、會更新就要increment、純展示就是view?」

結論：**不是所有 mart 都用 table，要一個模型一個模型看。** 先看這段 SQL 輕不輕、會不會常被查，再看存起來的話整張重建要多久、舊列會不會變。「重建很快」比的是 table 的 build 成本；view 本來就不用 build，所以要不要用 view，看的是另外兩件事：上游會不會被整張重建（會把 view 一起刪掉），以及每次查詢都要重算的成本。

##### 1. 三個常見誤解

| 說法 | 要修正的地方 | 專案裡的反例 |
|---|---|---|
| 要計算就存 table | 三種都會算，差在什麼時候算：view 每次被查才算，table 和 incremental 在 build 時算好存起來 | `int_station_hourly_availability` 用 group by 算每站每小時的 min、max、avg，是真的在計算，但它是 view：主要是 `mart_station_hourly` 在讀，算完就存進 mart（incremental） |
| 會更新就用 incremental | table 也會更新，只是整張重建；幾乎所有資料都會更新，所以「會不會更新」分不出該用哪種。要看整張重建要多久、舊列會不會變 | `int_station_weather_nearest`、`int_station_weather_mapping` 每小時都在更新，但列數跟站數差不多，整張重建很快，所以是 table；`dim_date` 會修訂，也是 table |
| 純展示就用 view | 剛好相反：專案裡的 view 都是給下游 dbt 模型讀的中間步驟；給 Metabase 展示、會一直被查的，通常存成 table 或 incremental，查起來才快 | `stg_*`、`int_station_hourly_availability`、`int_weather_station_hourly` 都是 view，沒有拿來展示 |

##### 2. 比較準的判斷：依序問兩個問題

1. 這段 SQL 輕不輕？會不會常被查？
   - 輕、查得少、又要永遠最新 → view。
   - 計算重，或會常被查（例如給 Metabase）→ 存起來，接著問第 2 題。
2. 存起來的話，整張重建要多久？
   - 很快（資料小）→ table。上游改了舊資料，下次重建就自動對。
   - 很久（資料大、一直長）→ incremental。舊列會變的話，要自己寫「哪些列要重算」，像 B（`mart_station_hourly_youbike_merge.sql`）第 32–40 行比兩個版本那段。

dbt 官方文件的建議順序也是這樣：先用 view；查太慢再改 table；table 重建太久再改 incremental（best practices 的 materializations 指南）。官方另外建議：會被 BI 工具查的、或有多個下游的，用 table。上面 12/04「怎麼選」那節是細項，這兩題是先後順序。

專案現在的建法（`dbt_project.yml` 沒設 `materialized`，沒寫的模型就是 view）：

| 建法 | 模型 |
|---|---|
| view | `stg_youbike_snapshot`、`stg_weather_observation`、`stg_calendar_day`、`int_station_hourly_availability`、`int_weather_station_hourly` |
| table | `int_station_weather_nearest`、`int_station_weather_mapping`、`dim_date`、`mart_station_hourly_calendar`（任務 8 第 3 步） |
| incremental | `mart_station_hourly`、B（`mart_station_hourly_youbike_merge`） |

##### 3. 上游是 table，重建時一樣會刪掉建在它上面的 view（實測）

12/04 第 1 小節實測的是上游 view 重建。上游是 table 也一樣：dbt 重建 table 時先建新表（`__dbt_tmp`），dbt-core `materializations/models/table.sql` 第 42 行把舊表改名成 `__dbt_backup`，第 46 行把新表改成正式名字，第 59 行刪掉 backup；Postgres 刪 table 的語法在 dbt-postgres `relations/table/drop.sql` 第 2 行：`drop table if exists … cascade`。view 認的是舊表，舊表被 cascade 刪掉時，view 跟著被刪。

測試庫用暫存表照這四步實跑（價目表 `price_list` 是 table，`price_view` 建在它上面；暫存表在連線關掉時就消失）：

```text
before rebuild: view exists = True | view gives [(1, 60)]
  NOTICE: drop cascades to view price_view
after rebuild:  view exists = False | table has [(1, 35)]
```

**放回 YouBike：** 如果 `mart_station_hourly_calendar` 用 view，`dim_date`（table）每次重建都會把它刪掉。同一輪 `tag:calendar` 會在 `dim_date` 之後把它建回來，平常看不出來；但那一輪只要 mart 沒建成，view 就不見了，查它的人直接報錯。例如 mart 的 unit test 沒過，dbt 會跳過 mart（這是照 build 的順序推的，沒有實跑）。用 table 的話，`dim_date` 重建刪不到它，至少還留著上一版。

##### 4. `mart_station_hourly_calendar` 為什麼現在用 table（2026-12-08 Andrew「照建議」）

- 之後會被拿去分析，會常被查，所以要存起來。
- 現在資料小（12/08 測試庫的 B 是 3,652 列），整張重建很快；日曆修訂（例如政府改了放假日）時，整張重建就會跟著改。用 incremental 的話，已經建好的舊列不會變。
- view 真正比較好的地方是新資料馬上看得到：B 每小時進新資料，view 下次查就看得到；table 要重新 build 才有。第 3 步只在測試庫手動 build，這點還沒有差別。
- 第 4 步上正式排程時，table 要排在 B 後面每小時重建。12/08 測試庫的 B 每個小時 1,826 列，照這個算一天約 4.4 萬列、一年約 1,600 萬列；到時整張重建太久，就改 incremental，並且加上「日曆改了哪幾天，就重算那幾天的列」。

##### 5. 面試怎麼問

- 「view、table、incremental 你怎麼選？」→ 先看計算輕重和被查的次數，再看整張重建的成本和舊列會不會變；從 view 開始，查太慢改 table，重建太久改 incremental。
- 「incremental 遇到上游修正舊資料（例如假日表改了）怎麼辦？」→ 記下每列用的上游版本，版本變了就重算那些列（像 B 比 `youbike_last_ingested_at`、`weather_ingested_at`）；或定期 full refresh。

核對依據：2026-12-10 實查。各模型的建法讀自 `dbt/models` 各檔的 config，`dbt_project.yml` 沒有設 `materialized`；dbt-core 與 dbt-postgres 的行號讀自 `Youbike/.venv-dbt` 的安裝檔；第 3 小節的 script 只放 scratchpad，在測試庫用暫存表跑一次；dbt 官方建議查自 docs.getdbt.com 的 materializations best practices；B 的列數是 12/08 唯讀查測試庫 `dbt.mart_station_hourly_youbike_merge`（12-03 14:00、12-04 13:00 兩個小時各 1,826 列）。

### 2026-11-13：staging、intermediate、mart 怎麼分工，需求來了改哪一層；mart 怎麼寫

問題：`mart_station_hourly` 看起來和 `int_station_hourly_availability` 一模一樣，為什麼還要 mart？intermediate 是不是一個來源一張、mart 才整合多來源？一張 intermediate 該放多少、事先怎麼知道要做哪些、新需求來了改哪一層？

結論：**分層看用途，不看來源數。** staging 清理每張來源表；intermediate 是事先備好、可重用的中間零件（計算步驟）；mart 是依需求從零件組出來、給人直接用的答案。平常接到需求，就用既有零件組 mart（Andrew 的說法）；零件組不出來時，才新增或修改 intermediate。

#### 三層各做什麼

```text
staging（一張來源表一個）      intermediate（計算步驟）              marts（給人用的最終表）
stg_youbike_snapshot   ──→  int_station_hourly_availability  ──┐
stg_weather            ──→  int_station_weather_mapping  ──────┼──→  mart_station_hourly
calendar 來源          ──→  dim_date  ─────────────────────────┘
```

- **staging：** 每張來源表一個，只清理、改名、統一型別，不做商業邏輯。
- **intermediate：** 一個計算步驟一張。它還不是答案，但答案一定要先算它，例如「每站每小時平均可借車」。像 Excel 的小計工作表，帶業務意義，不是＋－×÷ 那種通用運算。
- **mart：** 依分析問題和 grain 組出的最終表，給分析的人和 Metabase 直接讀。

分辨看用途，不看來源數，兩個反例：`int_station_weather_mapping` 用到 YouBike 和氣象兩個來源，但它是零件，所以在 intermediate；Phase 6 規劃過的 `mart_daily_usage` 只用租借一個來源，但它是給人用的最終表，所以是 mart（Phase 6 歷史租借 2026-12-13 拿掉，這裡只當例子）。

#### 現在 mart 和 intermediate 一樣，為什麼還要 mart

1. **對外的固定介面：** 規格寫「BI 角色唯讀 marts」，D56 的 Metabase 也只讀 marts。intermediate 可以隨時重構，只要 mart 欄位不變，報表就不會壞。
2. **發布邊界（D18，任務 4）：** 新結果先放候選，品質通過才替換 mart；失敗時 mart 保留舊的、仍可查的結果。
3. **後面會長大：** 任務 7 接天氣，任務 8 接台北日期、假日與尖峰（`is_rush_hour` 在 station-hour 推導）。到時 intermediate 仍只算 YouBike 的可借車，mart 負責把三個來源組起來。

現在的寫法有兩種選擇：A. 兩層都留，mart 先照搬 intermediate（業界常見的 dbt 寫法）；B. 先只做 mart，等組合變複雜再拆。另外，intermediate 照規範應讀 `ref('stg_youbike_snapshot')`，不直接讀 `source(...)`。

#### mart_station_hourly 的內容（依現行文件）

- **grain：** 一站 × 一個 UTC 小時，和 intermediate 相同。
- **可借狀況：** avg／min／max 可借車、avg 可還位。
- **不放 `sample_count`、`coverage`：** 2026-11-13 Andrew 定案拿掉。漏抓與站數變化看 `run_status`（例如 `inserted_count` 從 1,824 變 1,823），跨小時彙總直接從 staging 算。
- **新鮮度：** 指官方的 `source_update_time` 落後 `slot_time` 多久，擷取每次都成功時，官方資料仍可能是舊的。要不要放進 mart 還待 Andrew 決定，規格 4.3 那列的「quality／freshness」也待同步。
- **不放 `rental_count`：** snapshot 推不出借車次數。10:00 有 8 台、10:30 剩 5 台，可能是借走 3 台、借 6 還 3，或調度車載走 3 台，三種在 snapshot 裡長得一樣。借車次數要有租借紀錄才算得出來；Phase 6 歷史租借 2026-12-13 拿掉，本專案不算借車次數。

技術細節：計數只能在做 GROUP BY 的那一層算。彙總成「一組一列」之後再數，每組永遠只剩 1 列。

```text
count in the same GROUP BY: [('amy', 20, 3), ('ben', 50, 1)]
count after aggregating:     [('amy', 1), ('ben', 1)]
```

#### 一張 intermediate 放多少

- **一個 grain：** 說得出「一列代表什麼」，並對它加 unique test。
- **一件事：** 名字一句話說得清楚；需要寫成「可借車和天氣和假日」就是做太多。
- **欄位：** 只放這一步算得出來、下游會用到的。
- **拆出新的一張的時機：** grain 不同、兩個以上下游要用、邏輯複雜到值得單獨寫 unit test。只用一次又簡單的，直接寫在 mart 的 CTE 裡。

#### 事先怎麼知道要做哪些

1. **從已知需求倒推：** 本專案的需求寫在課表：D57 要 2–3 張可借狀況加天氣、日曆的圖，倒推出規格 4.3 的那幾個 model。
2. **資料最自然的彙總：** 每 30 分鐘一筆的站點快照，幾乎每個問題都從「每站每段時間」開始。
3. **重構時才拆：** 新問題先寫在 mart，重複或變複雜時再拆成 intermediate。

前提是 raw 和 staging 完整保留，之後出現沒料到的問題，隨時能從底層重算。

需求從哪來：問使用者、看他們現有的報表、看資料本身的形狀、看上線後實際被查哪些欄位。

#### 日常的循環（Andrew 的說法）

```text
① 先建共用的重要零件（intermediate），依資料的 grain、核心實體與已知主要問題
② 使用者提出需求
③ 用既有零件組出 mart 回給使用者        ← 日常大多在這裡
④ 組不出來 → 新增或修改 intermediate，回到 ①；新零件之後也能給別的需求用
```

#### 新需求來了改哪一層

| 變更 | 改哪層 | 例子 |
|---|---|---|
| 新問題、新欄位組合 | mart | 想看下雨時的可借車，就在 mart 接天氣 |
| 計算規則改了 | intermediate | 天氣對應從 20 公里改成 10 公里 |
| 來源格式改了 | staging | 官方 API 改欄位名，只改 staging 的對應 |
| 新來源 | staging 新增，必要時加 intermediate，再接進 mart | Phase 4 加入 Weather |
| 效能或處理方式改了 | intermediate | 任務 4 把每小時這層改成增量處理 |

越下游越常改、波及越小；越上游越少動、一改影響所有下游。改了 intermediate，下游要一起重跑重驗：`dbt build --select <model>+`。mart 加欄位通常安全，改名或刪欄位會讓報表壞掉，contract 會讓這種改動在 build 時直接失敗。

#### 業界參考與 SOP

- **dbt 官方的專案結構指南：** 分三層；intermediate 命名 `int_<實體>_<動作>`，只讀 staging 或其他 intermediate，不直接給終端使用者。
- **Kimball：** 先保留最細的粒度（atomic grain），彙總從最細的往上算。本專案的 `response`（一站一次採樣）就是最細粒度。
- **intermediate 常見類型：** 改粒度（彙總）、對應或橋接、去重取最新、時間骨架（D12 對帳腳本的 `generate_series`）、轉置。

#### 面試可能的問法

- 「需求還不清楚時，你怎麼設計資料模型？」用這個專案回答：raw 和 staging 完整保留，先定 station-hour 這個最常用的 grain，其他依需求從既有零件組 mart，組不出來才補 intermediate。
- 「staging、intermediate、mart 怎麼分？」答用途，不答來源數，並用天氣對應和 `mart_daily_usage` 兩個反例說明。

一句話記法：staging 清理來源，intermediate 備零件，mart 組答案；需求來了先用零件組，組不出來才補零件。

核對依據：規格 4.3、D15／D18／D56／D57 的現行內容與 2026-11-13 拿掉 sample_count、coverage 的定案；計數範例在 youbike_test 用暫存表實跑一次；dbt 指南與 Kimball 是業界一般做法的整理，不是本專案文件。本筆記不增加驗收完成數。

#### mart 怎麼寫、mart.yml 放什麼、ref 和 source 怎麼寫（2026-11-13 補）

問題：現在 intermediate 和 mart 會不會完全一樣，是不是 copy & paste？那 mart.yml 是不是就不需要了？`from ref('int_station_hourly_availability')` 這樣寫對嗎？dbt 裡是不是 source 兩層、之後就直接找檔名？

結論：**mart 用 `ref` 讀 intermediate，不重算一次。** 欄位可能幾乎一樣，但計算只留在 intermediate 一份。mart.yml 不寫重複的檢查，但 contract 和欄位描述要寫。`ref` 要包在 `{{ }}` 裡；source 用兩個名字，ref 只用檔名。

（ref 與 source 的寫法併到〈dbt 為什麼用 source() 讀表〉一節；mart.yml 放什麼併到〈dbt 的 yml 怎麼對上 SQL〉一節。）

##### mart 不是 copy & paste

- **不要做的：** 把 intermediate 的 `GROUP BY` 和 `min()`、`max()`、`avg()` 整段複製到 mart。分組規則會有兩份，改一邊漏一邊就對不上。
- **還會直接出錯：** intermediate 輸出的欄位是 `slot_hour`、`min_rent_bikes`、`avg_rent_bikes` 這些，已經沒有 `slot_time`、`available_rent_bikes`。mart 如果照抄原本的計算，會報「欄位不存在」（2026-11-13 14:10 的存檔就是這樣）。
- **該做的：** mart 直接選 intermediate 算好的欄位，不需要彙總函式，也不需要 `group by`。

```sql
-- 換個情境的寫法（學校成績，示意）：不重算平均，直接讀已算好的零件
select
    class,
    avg_score
from {{ ref('int_class_avg') }}
```

##### 現在 mart 可以和 intermediate 不一樣的地方

1. **台北時間的顯示欄位：** 規格寫「小時區間為 UTC `[hour,hour+1h)`，台北顯示轉 Asia/Taipei」。intermediate 照 UTC 分小時；mart 是給人看的那層，可以多一欄台北時間。

```text
-- SELECT TIMESTAMPTZ '2026-11-13 02:00:00+00' AT TIME ZONE 'Asia/Taipei'
hour_utc   : 2026-11-13 10:00:00+08:00 datetime tz-aware
hour_taipei: 2026-11-13 10:00:00 datetime naive
```

結果不帶時區，適合直接顯示。第一行顯示成 `+08:00`，只是 psycopg 照連線時區印出來；同一個時間點換算成 UTC 就是 02:00。

2. **新鮮度（待 Andrew 決定要不要放）：** 「這小時官方最新的 `source_update_time`」要在 intermediate 的 `GROUP BY` 裡用 `max()` 取，彙總之後就取不到了；mart 再算它落後 `slot_time` 幾分鐘。

一句話記法：mart 用 `{{ ref() }}` 讀零件、不重算；mart.yml 寫 contract 和描述，檢查放在會出錯的那層；source 兩個名字進 dbt，之後全部用檔名 ref。

核對依據：規格 4.3 與 availability 段、D56、規格風險表的 weather fanout；台北時間範例在 youbike_test 實跑一次；`dbt ls` 輸出取自 2026-11-09 的圖書館範例實跑。本筆記不增加驗收完成數。

### 2026-11-12：dbt 的 yml 怎麼對上 SQL、檢查在哪一層發生、衍生欄位怎麼驗

問題：yml 怎麼知道 SQL 的輸出？資料是不是一層一層從 DB 過濾下來、每層都被 yml 擋一次？一個欄位拆成 min、max、avg 三欄，yml 要寫幾個 name？三欄都來自同一個變數，一個對不就全對？

結論：**yml 靠名字掛到同名的 model 上；它描述和檢查的是「這一層的輸出」。檢查會讓下游停下，但不會刪資料。一個輸入變成幾個輸出欄，yml 就列幾個 name；同一個來源算出來的欄位不保證一起對，但不用一欄一欄驗，用一個 unit test 加一個欄位間的關係檢查就能一起驗。**

#### 1. yml 和 SQL 用名字配對

- `int_station_hourly_availability.sql` 的檔名就是 model 名字。yml 寫 `models:`，底下 `- name: int_station_hourly_availability`，dbt 就把說明、tests、contract、欄位設定掛到這個 model。不用 import，也沒有另外的介面。
- 頂層一定要是 `models:`（複數），底下是清單。寫成 `model:` 時 dbt 不報錯，直接略過：2026-11-12 跑 `dbt parse` 後查 manifest，兩個 model 都是 contract 沒開、沒有欄位、沒有對應的 yml。

```yaml
models:
  - name: int_station_hourly_availability
    config:
      contract:
        enforced: true
    columns:
      - name: station_id
        data_type: text
```

#### 2. 資料流：每層讀上一層，也會改變資料

`response` → `stg_youbike_snapshot` → `int_station_hourly_availability` → `mart_station_hourly`。每個 model 用 `ref()`／`source()` 讀上一層。每一層不只過濾：staging 改名、統一型別，intermediate 把一站一次的採樣彙總成一站一小時。

#### 3. 三種檢查，時間點不同

| 檢查 | 什麼時候跑 | 驗什麼 |
|---|---|---|
| unit test | model 建好之前 | 用手寫的假資料驗 SQL 邏輯 |
| contract | 建 model 的當下 | 輸出的欄位名稱、型別、欄數要和 yml 一致，不一致就建不起來 |
| data test | model 建好之後 | 查真實資料有沒有違反規則 |

每層的 yml 驗的是自己那層的輸出：staging 驗一站一個 slot 不重複，intermediate 驗一站一小時不重複、coverage 在 0 到 1 之間（coverage 已於 2026-11-13 拿掉），內容不同，不是同一個檢查做兩次。

#### 4. test 失敗會擋下游，但不會刪資料

圖書館範例在 source 放一筆重複的 `loan_id`，跑 `dbt build`：

```text
-- dbt build with a duplicate loan_id in the source
    5 of 9 FAIL 1 unique_stg_loans_loan_id ......................................... [FAIL 1 in 0.08s]
    6 of 9 SKIP unit_test latest_loan_picks_newest_time ............................ [SKIP]
    7 of 9 SKIP relation demo_library.latest_loan .................................. [SKIP]
    8 of 9 SKIP unit_test member_fees_adds_up_each_member .......................... [SKIP]
    9 of 9 SKIP relation demo_library.member_fees .................................. [SKIP]
    Done. PASS=4 WARN=0 ERROR=1 SKIP=4 NO-OP=0 REUSED=0 TOTAL=9
-- rows still in the staging view: 3
```

staging 的 test 失敗，下游的 model 和 unit test 全部 SKIP；但 staging 自己已經建好，壞的那列還在。test 只負責發現問題、讓這次執行失敗。要剔除壞資料，得在 SQL 裡寫，或交給之後的 quarantine。

#### 5. 一個輸入變成三欄，yml 就列三個 name

yml 描述的是輸出。intermediate 的輸出沒有 `available_rent_bikes`，只有 `min_rent_bikes`、`max_rent_bikes`、`avg_rent_bikes`，所以列三個 name，各寫各的型別。開了 contract 時每一個輸出欄都要列。原本的 `available_rent_bikes` 寫在 staging 的 yml。

同一個來源算出來，型別也可能不同（2026-11-12 在測試庫查）：

```text
date_trunc(...)          -> timestamp with time zone
min(integer)             -> integer
max(integer)             -> integer
avg(integer)             -> numeric
count(*)                 -> bigint
count(*)::numeric / 2    -> numeric
```

min、max 一定是出現過的值，所以還是 integer；平均可能有小數，所以是 numeric。

#### 6. 同一個來源，不代表一個對就全對

三欄是三個不同的計算，可以只錯一個。範例故意把 `max_fee` 寫成 `min(fee)`：

```sql
select member_id, min(fee) as min_fee, min(fee) as max_fee, avg(fee) as avg_fee
from {{ ref('stg_loans') }}
group by member_id
```

```sql
-- tests/fee_stats_in_order.sql：一個 singular test，回傳任何一列就算失敗
select * from {{ ref('fee_stats') }}
where not (min_fee <= avg_fee and avg_fee <= max_fee)
```

```text
    6 of 7 OK created sql view model demo_library.fee_stats ........................ [CREATE VIEW in 0.03s]
    7 of 7 FAIL 1 fee_stats_in_order ............................................... [FAIL 1 in 0.04s]
-- fee_stats rows: member 7 -> min 1.5, max 1.5, avg 1.75；member 9 -> 0.5, 0.5, 0.5
```

`min_fee` 和 `avg_fee` 都對，只有 `max_fee` 錯；一個「min ≤ avg ≤ max」的檢查就抓到了。只有一筆資料的會員 9 三個值相同，這個檢查抓不到，所以 data test 要搭配 unit test：在 fixture 裡放有高有低的資料，手算 min、max、avg，一次驗三欄。

不必一欄一欄驗：contract 列出每一欄是在宣告輸出的形狀（必要）；數值正確性用一個 unit test（一次驗多欄）加一個欄位間的關係檢查就夠。

#### mart.yml 放什麼（2026-11-13 補）

| 內容 | 現在需要嗎 | 原因 |
|---|---|---|
| 和 intermediate 一樣的值檢查 | 不用 | mart 只是照搬，重跑抓不到新錯誤；重複的測試要刪 |
| contract（欄位名稱和型別） | 要 | mart 是對外介面；之後重構 intermediate 不小心改了欄位，build 會直接失敗，不會悄悄弄壞 Metabase 報表 |
| 欄位描述 | 要 | D56 要給 Metabase 一份指標字典：來源、grain、null 的意思、新鮮度 |
| station-hour 不重複 | 現在可省，接天氣後一定要 | 任務 7 接天氣時，一站對到兩個測站，一列會變兩列（規格風險表叫 weather fanout），join 發生在 mart，所以檢查放 mart |

原則：**檢查放在可能出錯的那一層。** 值算錯只會發生在做計算的 intermediate；欄位被改壞、join 讓列數變多，發生在 mart。

一句話記法：yml 用名字掛上 model，描述這一層的輸出；檢查擋下游、不刪資料；每個輸出欄各列一個 name，數值用一個 unit test 加一個關係檢查一起驗。

核對依據：範例都在 Youbike/.venv-dbt（dbt-core 1.12.6、dbt-postgres 1.11.0）對 youbike_test 另開 schema 實跑，跑完已刪除；manifest 檢查是 2026-11-12 對 Andrew 當時的 yml 執行 `dbt parse`。本筆記不增加驗收完成數。

### 2026-11-13：dbt unit test 的 yml 每個欄位怎麼寫；YAML 的 `-` 代表清單裡的一項

問題：寫任務 3 的手算對帳時，`unit_tests` 底下的 `name`、`model`、`given`、`expect` 各是什麼？`.yml` 是不是都用 `models:` 開頭？`expect` 要寫幾筆？

結論：**`.yml` 最上層的 key 決定這一段在描述什麼，檔名不重要。unit test 寫在 `unit_tests:` 底下，每個測試由 `name`、`model`、`given`、`expect` 四塊組成：dbt 用 `given` 的假資料取代被測 model 讀的上游，跑那個 model 的 SQL，再和 `expect` 裡你手算的答案比對，一樣就 PASS。**

#### 最上層的 key

依本機 dbt 1.12.6 原始碼（`dbt/parser/schemas.py`），除了可省略的 `version`，共有 14 個：

| 熟悉程度 | key | 用途 |
|---|---|---|
| 要熟（任務 3 在用） | `models`、`sources`、`unit_tests` | model 的欄位與 tests；原始資料表；手寫輸入＋預期輸出 |
| 知道有、用到再查 | `data_tests`、`seeds`、`snapshots`、`macros`、`exposures` | 自訂 SQL 測試的說明；專案內的小 CSV；記錄資料隨時間的變化（SCD2）；可重用的 SQL 片段；誰在用這些資料（例如儀表板） |
| 聽過就好 | `analyses`、`groups`、`functions`、`metrics`、`semantic_models`、`saved_queries` | 這個專案用不到 |

- `version: 2` 見〈sources.yml 是做什麼的〉一則的「version: 2」；寫或不寫，全專案統一一種就好。
- 一個檔可以同時放好幾個 key，例如上面 `models:`、下面 `unit_tests:`。
- `dbt_project.yml`（專案設定）和 `profiles.yml`（連線設定）不在這套規則裡。

#### unit test 的四個欄位

| 欄位 | 寫什麼 | 注意 |
|---|---|---|
| `name` | 這個測試自己的名字，用英文加底線，描述在驗什麼情況 | 同一個 model 可以有好幾個 unit test，`name` 各自不同；dbt 輸出顯示成 `model::name` |
| `model` | 被測的 model 名稱，也就是 `.sql` 的檔名 | 不是測試名字，和 `name` 是兩件事 |
| `given` | 一個清單；每一項有 `input`（被測 model 直接讀的 `ref(...)` 或 `source(...)`）和 `rows`（手寫的假資料） | `input` 不一定是最源頭，是被測 model 的 SQL 裡寫的那個；`rows` 只寫 model 有用到的欄位，其他欄位 dbt 自動補 NULL；時間要帶時區，例如 `"2026-11-13 09:00:00+00"` |
| `expect` | `rows`：你預期 model 輸出的每一列 | 一筆＝輸出的一列；欄位名稱要和 SQL 輸出一樣；可以只寫要比對的欄位；順序不用和輸出一樣；值要從 `given` 手算 |

#### 範例（圖書館情境，2026-11-09 在 youbike_test 實跑）

```yaml
version: 2
unit_tests:
  - name: latest_loan_picks_newest_time
    model: latest_loan
    given:
      - input: ref('stg_loans')
        rows:
          - {loan_id: 1, member_id: 7, borrowed_at: "2026-01-01 08:00:00+00"}
          - {loan_id: 2, member_id: 7, borrowed_at: "2026-01-03 09:30:00+00"}
          - {loan_id: 3, member_id: 9, borrowed_at: "2026-01-02 10:00:00+00"}
    expect:
      rows:
        - {member_id: 7, last_borrowed_at: "2026-01-03 09:30:00+00"}
        - {member_id: 9, last_borrowed_at: "2026-01-02 10:00:00+00"}
```

```text
PASS latest_loan::latest_loan_picks_newest_time
```

`latest_loan` 的 SQL 讀的是 `ref('stg_loans')`，所以 `input` 寫 `ref('stg_loans')`，不是最源頭的 `loans` 表。

2026-11-13 另跑了一次：`expect` 兩筆的順序和輸出相反，而且少寫一個輸出欄位 `loan_count`，結果還是 `PASS member_fees::member_fees_reversed_rows_partial_columns`。所以順序不影響，沒寫的欄位不比對。

#### expect 要寫幾筆

`expect` 是測資的正確答案。它的筆數不用自己決定，由 `given` 決定：`given` 裡有幾個「一站×一小時」的組合，`expect` 就有幾筆。

`given` 不用多，夠手算、又能把三種錯誤都抓出來就好。例如 4 筆：

| 站 | slot_time（UTC） | 可借車 |
|---|---|---|
| A | 09:00 | 3 |
| A | 09:30 | 6 |
| A | 10:00 | 2 |
| B | 09:00 | 7 |

可以分成 3 組，所以 `expect` 寫 3 筆：A 的 09 時（min 3、max 6、avg 4.5）、A 的 10 時（2、2、2）、B 的 09 時（7、7、7）。

這 4 筆分別在驗：
- 同站同小時兩筆：min、max、avg 有沒有算對。
- 同站下一個小時：分小時有沒有切對，10:00 不能算進 09 時。
- 另一站：分站有沒有分開。

#### 常見錯誤

1. **先跑 SQL 再把輸出抄進 `expect`。** 這樣不管 SQL 對錯都會過，等於沒測。答案一定要從 `given` 手算。
2. **時間沒帶時區。** 照 UTC 分小時時，可能整整差 8 小時。
3. **contract 把 avg 寫成 integer。** 手算 4.5，輸出被當成整數就對不起來。
4. **`input` 寫錯。** model 讀 `ref(...)` 卻在 `given` 寫 `source(...)`，或反過來。

#### 相關問答

- **model 是什麼：** 見〈view、staging 和資料庫上下游的關係〉一則的「dbt 預設把 model 建成 view」。
- **分層：** 見〈staging、intermediate、mart 怎麼分工〉一則。

一句話記法：`given` 是假的輸入，`expect` 是手算的答案；dbt 只測一個 model，用假輸入取代它直接讀的上游。

核對依據：最上層 key 依本機 dbt 1.12.6 的 `dbt/parser/schemas.py`；`latest_loan` 範例 2026-11-09 在 youbike_test 實跑 PASS；順序與部分欄位那次是 2026-11-13 另跑的，也是 PASS；兩次都用暫存 schema，跑完已刪除。本筆記不增加驗收完成數。

#### YAML 的 `-` 代表清單裡的一項（2026-11-13 補）

問題：unit test 的 `given` 只有一個 input，為什麼前面還要加 `-`？

結論：**`-` 在 YAML 裡代表「清單裡的一項」。dbt 規定某些欄位一定要是清單，因為那裡可能有好幾個；就算只有一個，也要寫成「只有一項的清單」。少了 `-`，dbt 讀不懂，`dbt parse` 會直接報錯。**

##### 有沒有 `-`，讀出來差在哪

同一段 YAML，用 dbt 環境裡的 YAML 讀法實跑：

```yaml
given:
  - input: ref('stg_loans')
    rows: []
```

```yaml
given:
  input: ref('stg_loans')
  rows: []
```

```text
with -   : {'given': [{'input': "ref('stg_loans')", 'rows': []}]}
without -: {'given': {'input': "ref('stg_loans')", 'rows': []}}
```

- 有 `-`：`given` 是清單 `[...]`，裡面放一個 input，這是 dbt 要的格式。
- 沒有 `-`：`given` 變成單一的 `{...}`，不是清單。

把範例的 `given` 改成沒有 `-` 再跑 `dbt parse`，結果是：

```text
Parsing Error
  Invalid unit_tests config given in ... member_open_fees.yml
```

##### unit test 裡出現三次

| 位置 | 為什麼是清單 |
|---|---|
| `unit_tests:` 底下的 `- name:` | 一個檔可以放好幾個測試 |
| `given:` 底下的 `- input:` | 一個 model 可以讀好幾張表 |
| `rows:` 底下的 `- {...}` | 迷你表有好幾列 |

`models:` 底下的 `- name:`、`columns:` 底下的 `- name:`、`sources:` 底下的 `- name:` 也是同一個規則。

##### 縮排

`-` 後面那一項的其他 key 要和 `-` 後的第一個 key 對齊，例如：

```yaml
given:
  - input: ref('stg_loans')
    rows:
      - {loan_id: 1, fee: 1.5}
```

`rows` 和 `input` 對齊，表示兩個都屬於同一項；`rows` 底下的每一列再用 `-` 開頭。

一句話記法：看到「這裡可能有好幾個」的地方就用 `-` 開頭，只有一個也一樣。

核對依據：兩種寫法的讀法用 `.venv-dbt` 的 PyYAML 實跑；少了 `-` 的錯誤訊息是 2026-11-13 在暫存範例專案跑 `dbt parse` 得到的（dbt 1.12.6），跑完已還原。本筆記不增加驗收完成數。

### 2026-11-17：incremental 怎麼運作、watermark 是什麼，D16 用寫入時間找新資料

**一句話：** incremental 第一次跑和 table 一樣，`create table ... as (SELECT)`；之後每次跑都**不重建表**，而是先把 SELECT 的結果放進暫存表（`__dbt_tmp...`），再照設定的方式寫進原本的表。**哪些列算新的，dbt 不會自己判斷，完全由你寫的 SELECT 決定。**

| 名稱 | 作用 |
|---|---|
| `materialized='incremental'` | 第一次建表，之後只寫入 SELECT 選出的列 |
| `is_incremental()` | 表已經存在、而且這次不是 `--full-refresh` 時才是 true；寫在 `{% if is_incremental() %}` 裡的篩選，第一次跑時不會出現 |
| `{{ this }}` | 這個 model 自己目前那張表，常用來讀「上次處理到哪」 |
| 沒有 `unique_key` | 直接把選出的列附加到表的最後（insert） |
| `unique_key` 加 `incremental_strategy='delete+insert'` | 先刪掉表裡 key 相同的舊列，再插入新算的列 |
| `dbt run --full-refresh` | 不管增量，整張表刪掉重建 |

**實測：** 三個 model 都讀同一張來源表 `events`，差別只在篩選和 key。

```sql
-- inc_plain：沒有篩選，也沒有 unique_key
{{ config(materialized='incremental') }}
select shop, amount, loaded_at from {{ source('demo', 'events') }}

-- inc_filtered：只選比上次更晚寫入的列
{{ config(materialized='incremental') }}
select shop, amount, loaded_at from {{ source('demo', 'events') }}
{% if is_incremental() %}
where loaded_at > (select max(loaded_at) from {{ this }})
{% endif %}

-- inc_keyed：每家店一列總額；找出有新資料的店，用它全部的資料重算，再換掉舊列
{{ config(materialized='incremental', unique_key='shop', incremental_strategy='delete+insert') }}
with changed as (
    select distinct shop from {{ source('demo', 'events') }}
    {% if is_incremental() %}
    where loaded_at > (select max(last_loaded_at) from {{ this }})
    {% endif %}
)
select e.shop, sum(e.amount) as total, max(e.loaded_at) as last_loaded_at
from {{ source('demo', 'events') }} e
join changed c on c.shop = e.shop
group by e.shop
```

`events` 一開始有兩筆（A 100、B 70），之後加一筆 A 30：

```text
## run 1 (events: A 100, B 70)
   1 of 3 OK created sql incremental model demo_inc.inc_filtered .. [SELECT 2]
   2 of 3 OK created sql incremental model demo_inc.inc_keyed .. [SELECT 2]
   3 of 3 OK created sql incremental model demo_inc.inc_plain .. [SELECT 2]
   SQL sent for inc_keyed:
      create  table "youbike_test"."demo_inc"."inc_keyed"
      as
      (
      with changed as (
      select distinct shop from "youbike_test"."demo_inc"."events"
      )
      ...
## run 2 (new event: A 30)
   1 of 3 OK created sql incremental model demo_inc.inc_filtered .. [INSERT 0 1]
   2 of 3 OK created sql incremental model demo_inc.inc_keyed .. [INSERT 0 1]
   3 of 3 OK created sql incremental model demo_inc.inc_plain .. [INSERT 0 3]
    inc_plain | 5
    inc_filtered | 3
    inc_keyed | 2
   SQL sent for inc_filtered:
      insert into "youbike_test"."demo_inc"."inc_filtered" ("shop", "amount", "loaded_at")
      (
      select "shop", "amount", "loaded_at"
      from "inc_filtered__dbt_tmp172002278415"
      )
   SQL sent for inc_keyed:
      delete from "youbike_test"."demo_inc"."inc_keyed" as DBT_INTERNAL_DEST
      where (shop) in (
      select distinct shop
      from "inc_keyed__dbt_tmp172002415755" as DBT_INTERNAL_SOURCE
      );
      insert into "youbike_test"."demo_inc"."inc_keyed" ("shop", "total", "last_loaded_at")
      (
      select "shop", "total", "last_loaded_at"
      from "inc_keyed__dbt_tmp172002415755"
      )
   inc_keyed rows:
    A | 130 | 2026-11-02 09:00:00+08:00
    B | 70 | 2026-11-01 10:00:00+08:00
## run 3 (nothing new)
   1 of 3 OK created sql incremental model demo_inc.inc_filtered .. [INSERT 0 0]
   2 of 3 OK created sql incremental model demo_inc.inc_keyed .. [INSERT 0 0]
   3 of 3 OK created sql incremental model demo_inc.inc_plain .. [INSERT 0 3]
    inc_plain | 8
    inc_filtered | 3
    inc_keyed | 2
   inc_plain rows:
    A | 30 | 2
    A | 100 | 3
    B | 70 | 3
## run 4: --full-refresh on inc_plain
   1 of 1 OK created sql incremental model demo_inc.inc_plain .. [SELECT 3]
    inc_plain | 3
```

- **run 1：** 三個都是第一次，dbt 送的是 `create table ... as`，和 table 一樣；`is_incremental()` 是 false，所以 inc_keyed 的 SQL 裡沒有那段 `where`。
- **inc_plain：** 沒有篩選，每次都把 `events` 全部三列再附加一次：run 2 變 5 列、run 3 變 8 列，A 100 已經重複 3 次。incremental 只會照 SELECT 的結果寫入，SELECT 沒篩，就會一直重複。
- **inc_filtered：** 有篩選，run 2 只選到新的 A 30（`INSERT 0 1`），run 3 沒有新資料（`INSERT 0 0`）。dbt 送的是單純的 `insert into ... select ... from 暫存表`。
- **inc_keyed：** run 2 只有 A 有新資料，A 用它全部的資料重算成 130；dbt 先 `delete ... where (shop) in (暫存表裡的 shop)`，再 `insert`，所以 A 被換掉、B 沒動，表還是 2 列。
- **run 4：** `--full-refresh` 把 inc_plain 整張重建，從 8 列回到正確的 3 列。

**三種比較：**

| | view | table | incremental |
|---|---|---|---|
| 每次 build 做什麼 | 只存 SELECT 文字 | 整段 SELECT 重跑，整張表重建 | 只跑 SELECT 選出的部分，寫進原表 |
| 每次 build 處理多少資料 | 不處理 | 全部 | 只有新的（看你的篩選） |
| 要自己負責的事 | 無 | 無 | 篩出新資料、決定怎麼寫入（附加或換掉） |

**另外兩個實測過的限制（2026-11-17）：**
- model 開了 contract 又改成 incremental，一定要在 config 加 `on_schema_change: fail`（或 `append_new_columns`），不然整個 dbt 都跑不起來：「Models materialized as incremental with contracts enabled must set on_schema_change to 'append_new_columns' or 'fail'」。
- unit test 用到 `input: this` 時，資料庫裡要先有這張表，不然會報「Not able to get columns … because the relation doesn't exist」；第一次先 `dbt run --select` 建表再測。

**放回 YouBike：** 任務 4 要把 mart 改成 incremental，用的是 inc_keyed 這一類：用 `ingested_at`（或批次清單）篩出新資料，key 是站點＋小時，用 delete+insert 換掉受影響的那幾組。

核對依據：上面的輸出是 2026-11-17 在測試庫的暫存專案實跑（dbt 1.12.6），跑完已刪除；log 的執行秒數已拿掉，run 1 的 SQL 只節錄開頭。兩個限制的錯誤訊息出自同日另一個暫存專案的實跑。本筆記不增加驗收完成數。

#### watermark 是什麼：記錄「資料處理到哪裡」的那條線（2026-11-17 補）

##### 定義

watermark（水位線）是一個記錄「資料已經處理到哪裡」的值，用來劃分「處理過」和「還沒處理」的資料。下一次執行只處理超過這條線的資料，處理完再把線往後移。名字來自河岸或船身上標示「水曾經漲到這裡」的那條線：只會往上移，不會往回退。

##### 三個要點，對照 YouBike 的 mart

| 要點 | 在 YouBike（Andrew 2026-11-17 存檔） |
|---|---|
| 要用「只會隨新資料變大」的欄位 | `ingested_at`：資料越晚寫入，值越大 |
| 處理完要記下來，下次拿來當起點 | int 第 4 行 `max(ingested_at) as last_ingested_at`：每個站點小時記下最新一筆樣本的寫入時間；mart 第 7 行把它存進表；mart 第 11 行 `(select max(last_ingested_at) from {{this}})` 取出最大的那個，這就是 watermark |
| 只會往後移 | 處理過新批次後，mart 裡最大的 `last_ingested_at` 跟著變大 |

watermark 不是另外一張表，也不是存在別處的變數，而是每次執行時才從 mart 表裡算出來；mart 一更新，下一次算出來的值就跟著往後移。

##### 實際的值

2026-11-17 在 youbike_test 查到：

```text
mart rows / watermark: (54643, datetime.datetime(2026, 11, 11, 15, 49, 15, 419377, tzinfo=zoneinfo.ZoneInfo(key='Asia/Taipei')))
hours a run would touch: 1
```

所以下一次增量只會從 int 挑出 `last_ingested_at >= 2026-11-11 15:49:15` 的小時，當時只有 1 個。

| 時間點 | watermark（mart 裡最大的 `last_ingested_at`） | 下一次會處理 |
|---|---|---|
| 查詢當時 | 2026-11-11 15:49:15 | `last_ingested_at` ≥ 15:49:15 的小時 |
| 某個新批次在時間 T 寫入，再跑一次之後 | T | `last_ingested_at` ≥ T 的小時 |

晚到資料的例子（同日在 scratchpad 副本模擬）：替站點 00123 最舊的小時（09/27 08:00）補一筆晚到的樣本，它的 `ingested_at` 是當下時間，比 watermark 新，所以下一次 build 選到了這個小時：log 是 `INSERT 0 2`，這個小時從 max 7、avg 7 重算成 max 17、avg 12，`last_ingested_at` 從 10/24 變成 11/17 19:55。

##### 為什麼 `slot_time` 不能當 watermark

見下面 D16 那段的「為什麼不能用「`slot_time` 大於上次的最大值」」。

##### 容易搞混：串流系統的 watermark

Spark、Flink 這類串流系統裡的 watermark 是另一個意思：指「等晚到資料最多等到哪個時間點」，過了就不再等。YouBike 現在用的是批次處理的這一種。

核對依據：定義與對照整理自 2026-11-17 D16 問答；watermark 的值是同日在 youbike_test 實際查到的；晚到樣本是助理在 scratchpad 副本的一次性模擬，跑完已刪除，沒有改 Andrew 的檔案。本筆記不增加驗收完成數。

#### D16 增量要用寫入時間找新資料，不能用 slot_time；舊的小時一樣會被更新（2026-11-17 補）

**一句話：** `ingested_at`（或已處理批次清單）決定「哪些資料是新的」，`slot_time` 決定「新資料屬於哪個小時」。

##### 兩個時間欄位

| 欄位 | 意思 | 用在哪一步 |
|---|---|---|
| `slot_time` | 這筆資料描述的是哪一次採樣的車況 | 決定它屬於哪個小時 |
| `ingested_at` | 這筆資料什麼時候寫進 `response` | 決定它算不算新資料 |

##### 為什麼不能用「`slot_time` 大於上次的最大值」

- **問題不在擷取層：** 重播（D11）把 09:30 的資料寫進 `response`，這一步是對的。問題在 dbt 層：增量 model 每次都要判斷 `response` 裡哪些列還沒算進 mart。
- **會不會出錯，要看順序：**

| 順序 | 用 `slot_time` 篩 | 用 `ingested_at` 篩 |
|---|---|---|
| ① 09:30 重播完成 → 10:00 寫入 → dbt 才跑 | dbt 上次只算到 09:00，兩批都比 09:00 新，抓得到 | 抓得到 |
| ② 10:00 寫入 → dbt 跑（mart 記到 10:00）→ 09:30 才寫入 → dbt 再跑 | 09:30 比 10:00 舊，永遠抓不到 | 09:30 是上次 dbt 之後才寫入的，抓得到 |

- **順序②什麼時候發生：** 在 Airflow 手動重跑過去的那一次，或補跑以前漏掉的 slot。篩選規則不能靠順序剛好是①才正確。
- **漏掉的後果：** `response` 的資料是完整的，int view（全量重算）也是對的，只有 mart 錯。錯法有兩種：那個小時只用部分樣本算，值是錯的；或整個小時都晚到，mart 根本沒有那一列。`dbt build` 照樣全過、不會報錯，之後也不會自己補上。

實測：三筆資料，最後一筆是 09:30 的採樣、10:20:05 才寫入；上次處理到 `slot_time` 10:00、`ingested_at` 10:00:40。

```sql
with response(station_id, slot_time, ingested_at, bikes) as (values
  ('X', time '09:00', time '09:00:40', 3),
  ('X', time '10:00', time '10:00:40', 5),
  ('X', time '09:30', time '10:20:05', 6)
)
select 'A: slot_time > 10:00' as rule, slot_time, ingested_at, bikes
from response where slot_time > time '10:00'
union all
select 'B: ingested_at > 10:00:40', slot_time, ingested_at, bikes
from response where ingested_at > time '10:00:40'
```

```text
rows returned: 1
('B: ingested_at > 10:00:40', '09:30:00', '10:20:05', '6')
```

A 一筆都沒選到，只有 B 選到晚到的那筆。

##### 舊的小時也會被更新：用整個小時重算，靠 key 換掉

用 `ingested_at` 選到晚到的 09:30 那筆之後：

1. **算出它屬於哪個小時：** 用它的 `slot_time` 算，屬於站點 X 的 09 點。
2. **用這個小時全部的樣本重算：** 09:00 的 3 台＋09:30 的 6 台 → avg 4.5、min 3、max 6。只用新的那筆算會得到 avg 6，是錯的；直接再加一列，會變成同一站同一小時兩列，grain 壞掉。平均值沒辦法只靠新資料更新。
3. **換掉舊列：** `unique_key`（站點＋小時）加 `delete+insert`，先刪掉 mart 裡 X／09 點的舊列（avg 3），再插入新列。靠 key 對上，不管這個小時是多久以前。

##### 每次跑的三步（網店範例，停在 run 2 那一刻）

輸入有兩樣：`orders` 共 4 筆，最後一筆是 11/01 的 30 元、11/04 才載入；上一次建好的表共 3 列，每列都存著 `last_loaded_at`。

| 步驟 | SQL | 實際結果 |
|---|---|---|
| 1. 上次處理到哪（watermark） | `select max(last_loaded_at) from this` | `2026-11-03 09:00:00+08:00` |
| 2. 之後寫進來的資料屬於哪些 key | `select distinct shop, order_day from orders where loaded_at > (select max(last_loaded_at) from this)` | `('A', '2026-11-01')` |
| 3. 只重算這些 key，用它們全部的資料 | `orders` 和第 2 步的結果 `join` 後 `group by` | `('A', '2026-11-01', '130', '2', '2026-11-04 09:00:00+08:00')` |

- **log 的 `INSERT 0 1`：** 第 3 步只輸出 1 列，dbt 用它換掉表裡 A／11-01 的舊列。
- **watermark 讀得出來的原因：** 表裡每列都多存了 `last_loaded_at`。這列重算後變成 11/04，下次第 1 步就會讀到這個新位置。
- **第一次跑為什麼是全量：** 第 2 步的 `where` 包在 `{% if is_incremental() %}` 裡，表還不存在時不會加上去，所有 key 都被選到（`SELECT 3`）。
- **對應到專案：** `orders` → staging、`loaded_at` → `ingested_at`、「店＋日」→「站點＋小時」（小時用 `slot_time` 算）、`last_loaded_at` → mart 要多加的那一欄。

##### 要不要做（依現行文件）

- **要，這就是 D16：** HTML 的 D16 寫「選新 ingestion 批次，不按 observed_at 最大值丟晚到資料」（`observed_at` 是 11/10 改名前的 `slot_time`）；spec 寫「正式驗收需具備 incremental model：只選新增 ingestion 批次，重新算所有受影響 station-hour」。
- **哪些一定要：** 第 2、3 步一定要。第 1 步「記住上次處理到哪」二選一，由 Andrew 決定：mart 多存一欄最大的 `ingested_at`（watermark 欄），或另外記下已處理的 `batch_id`（批次清單，mart 就不用多一欄）。
- **主要改哪些檔：** `dbt/models/marts/mart_station_hourly.sql`（config、找出受影響的站點小時、只輸出重算結果、watermark 欄）和 `mart_station_hourly.yml`（`on_schema_change: fail`、contract 補新欄位）；int 要不要改，看平均、最小、最大的公式放在哪裡。

核對依據：兩段 SQL 的輸出是 2026-11-17 在 youbike_test 實跑的唯讀查詢（只用 `values`，沒有建表）；文件依據是當日現行的 dashboard HTML D16 列與 platform_spec。本筆記不增加驗收完成數。

#### watermark 已經是最新時，incremental 這次幾乎沒輸出，表也不會被清掉（2026-12-03 補）

問題：B（`dbt/models/marts/mart_station_hourly_youbike_merge.sql`）第 29–33 行是：

```sql
select *
from merge
{% if is_incremental() %}
where last_ingested_at >= (select max(last_ingested_at) from {{this}})
{% endif %}
```

如果上次的 watermark 已經是最晚的（這次沒有新資料），這個 model 不就沒輸出了？

（12/03 23:15 起 B 改成比版本，12/04 也拿掉了 `last_ingested_at`，B 已經不用這種寫法，見 12/04「載入時間怎麼設計」那則。這則講的道理仍適用 `mart_station_hourly.sql` 第 9–11 行。）

**一句話：** 會幾乎沒輸出，但這是正常的，表不會被清掉。沒有新資料，本來就沒東西要更新。

##### 1. 輸出是「這一批」，不是整張表

SELECT 出來的是「這次要換的那一批」，不是整張表（見上面一句話：先放進暫存表，再照 delete+insert 換進原表）。這批是空的，就是什麼都不刪、什麼都不插，表裡原本的列全部留著。

##### 2. 第 32 行是 `>=`，不會真的變空

剛好等於 watermark 的那幾列（上次最後進來的那批）會再輸出一次，被刪掉後插回一模一樣的內容，表不變。上面的 inc_filtered、inc_keyed 用的是 `>`，所以 run 3（沒有新資料）是 `INSERT 0 0`。

##### 3. 最小例子（實跑）

情境：上次跑完表裡有 3 列，最大的 last_ingested_at 是 10:10；這次上游沒有新資料。

```sql
with this_table(station_id, slot_hour, temperature, last_ingested_at) as (   -- 上次跑完、表裡已經有的（像 {{this}}）
    values ('S1', timestamptz '2026-11-30 08:00+08', 20.0, timestamptz '2026-11-30 09:10+08'),
           ('S1', timestamptz '2026-11-30 09:00+08', 21.0, timestamptz '2026-11-30 10:10+08'),
           ('S2', timestamptz '2026-11-30 09:00+08', 22.0, timestamptz '2026-11-30 10:10+08')
),
merge as (          -- 像 B 第 19–28 行：這次上游算出來的。沒有新資料，所以跟上次一模一樣
    select * from this_table
),
batch as (          -- 像 B 第 29–33 行：這次 model 的輸出
    select * from merge
    where last_ingested_at >= (select max(last_ingested_at) from this_table)
),
after_run as (      -- 像 B 第 4、5 行的 delete+insert：表裡跟 batch 同 station_id＋slot_hour 的先刪掉，再插入 batch
    select * from this_table t
    where not exists (select 1 from batch b where b.station_id = t.station_id and b.slot_hour = t.slot_hour)
    union all
    select * from batch
)
select which, station_id, to_char(slot_hour, 'HH24:MI') as slot_hour, temperature,
       to_char(last_ingested_at, 'HH24:MI') as last_ingested_at
from (select '1 batch' as which, * from batch
      union all
      select '2 after_run' as which, * from after_run) x
order by which, station_id, slot_hour;
```

輸出：

| 哪一份 | station_id | slot_hour | temperature | last_ingested_at |
|---|---|---|---|---|
| 這次的輸出（batch） | S1 | 09:00 | 21.0 | 10:10 |
| 這次的輸出（batch） | S2 | 09:00 | 22.0 | 10:10 |
| 跑完後的表 | S1 | 08:00 | 20.0 | 09:10 |
| 跑完後的表 | S1 | 09:00 | 21.0 | 10:10 |
| 跑完後的表 | S2 | 09:00 | 22.0 | 10:10 |

- 這次的輸出只有剛好等於 10:10 的兩列。
- 跑完後的表還是那 3 列。S1 08:00 不在這次的輸出裡，所以沒被刪。
- 同一次也把 `>=` 換成 `>` 跑了：這次的輸出是 0 列，跑完後的表一樣 3 列。

##### 4. 真的會出問題的「沒輸出」：空表

表存在、但是空的，例如檢查時用 `dbt run --empty` 先建的空表：

- max(last_ingested_at) 是 NULL，`>= NULL` 永遠不成立。每次都 0 列，表會一直是空的。
- 所以第一次真的建置要加 `--full-refresh`：`is_incremental()` 變成 false，第 31–33 行整段不加，整張表從頭算。

核對依據：2026-12-03 在測試庫用唯讀連線實跑上面的 SQL（只用 VALUES，不讀寫任何表），dbt 沒有跑；delete+insert 是用「先刪同 key、再插入」的 SELECT 模擬的，dbt 真正送的 SQL 見上面。空表那點沒有實跑，依據是 NULL 比較的規則與 12/02 模式 A 檢查的紀錄。行號是 B 12/02 19:49 的存檔。本筆記不增加驗收完成數。

### 2026-11-17：D17 增量 mart 的 unit test：input、this、watermark 怎麼對上

**一句話：** unit test 用 yml 寫的兩張假查詢結果（int 的「現在」、mart 的「上一版」也就是 `this`），讓 mart 真正的 SQL 跑一次，檢查它選出來的列；每筆測資都要對現行程式測到別筆測不到的情況。

問題（Andrew 11/17 晚上依序問）：`input` 是什麼？`this` 底下是假的嗎、不給會怎樣？unit test 跟 mart 有什麼關係？`model:` 寫別的 model 會怎樣？10:15、10:00:40、10:30:40 這幾筆是不是重複？watermark 是一筆一筆比、邊比邊更新嗎？`this` 裡是不是同一個時間點？D17 剩下三樣要幹嘛、寫在哪？

#### 一個 unit test 的三塊

| 部分 | 真或假 | 寫在哪 |
|---|---|---|
| mart 的 SQL | 真的，被測的就是它 | `model: mart_station_hourly` |
| int 的資料 | 假的：模擬「這次跑時查 int 會得到的結果」 | `input: ref('int_station_hourly_availability')` |
| mart 的上一版 | 假的：模擬「上次跑完那一刻查 mart 會得到的結果」 | `input: this` |

- **`input`：** 見〈dbt unit test 的 yml 每個欄位怎麼寫〉一則 `given` 那一列。
- **dbt 怎麼換：** 把 `{{ref(...)}}`、`{{this}}` 換成這些假資料，編譯後變成 `__dbt__cte__int_station_hourly_availability`、`__dbt__cte__mart_station_hourly`。不讀真表的資料，只讀真表的欄位型別，所以第一次跑之前 mart 表要先存在。
- **一定要給 `this`：** 開了 `is_incremental: true` 卻不給，讀設定時就報錯，整個 dbt 都跑不了：`Unit test ... for incremental model 'mart_station_hourly' must have a 'this' input`。

#### `model:` 決定測哪一份 SQL

| `model:` 寫成 | 結果（副本實跑） |
|---|---|
| `mart_station_hourly` | PASS |
| `int_station_hourly_availability` | 改跑 int 的 SQL；int 讀 stg，但沒給 stg 的假資料，所以 ERROR：`depends on a node named 'stg_youbike_snapshot' which was not found` |
| 不存在的名字 | Parsing Error：`Unable to find model ...` |

build 輸出 `mart_station_hourly::測試名` 裡，`::` 前面就是 model，後面是 unit test 的 `name`。

#### watermark 怎麼比：一次一批，不是一筆一筆

1. **每次跑只算一次 watermark：** `select max(last_ingested_at) from {{this}}`，跑的過程中不變。
2. **int 每一列都跟這同一個數字比，不是跟自己的舊版本比：** 大於或等於 watermark 就選出來；小於或 NULL 不動。
3. **寫回：** 選出來的列靠 `unique_key` 加 `delete+insert` 寫回 mart，同一站同一小時就換掉，沒有就新增。寫完 mart 的最大值變大，下次的 watermark 自動往後，不用另外存。

- 等於 watermark 的列每次都會被重寫，值不變，所以沒有新資料時 build 也會顯示 `INSERT 0 1`。
- unit test 只做到第 2 步，不會寫回，`this` 不會變，所以每次結果都一樣。

#### 兩種時間不要混在一起

| | 意思 | 這個測試 |
|---|---|---|
| `this` 代表的時間點 | 上次跑完去看表的那一刻，整張表是同一刻 | 10:05 |
| 每列的 `last_ingested_at` | 那個小時最新一筆樣本寫進資料庫的時間 | 09:30:40、10:00:40、NULL |

最大的 `last_ingested_at` 代表「上次看過的資料最新到哪」，也就是 watermark，不是看表的時間。

#### 這個測試每一筆在測什麼（watermark 10:00:40）

| int 的列 | last_ingested_at | 選不選 | 意義 | 抓得到的寫錯（副本實跑） |
|---|---|---|---|---|
| 1 號站 09 點 | 10:15 | 選 | 晚到：舊的小時多了一筆晚到樣本，重算後換掉，平均從 6 變 4.5 | watermark 改用 `slot_hour`：FAIL 1 |
| 1 號站 10 點 | 10:00:40 | 選 | 相同邊界：等於 watermark 也要選 | `>=` 改成 `>`：FAIL 1 |
| 2 號站 09 點 | NULL | 不選 | 舊資料沒有寫入時間，不重算 | 無 |
| 2 號站 10 點 | 10:30:40 | 選 | 現行 SQL 下和晚到那筆是同一個判斷（都比 watermark 新），沒有自己的意義 | 只防「只更新 mart 已有的小時」這種假設性寫法 |

- **`this` 不能隨便給：** watermark 由它決定。假如最大值填成 11:00，int 四筆都不會被選，什麼都測不到。其他欄位（站、小時、車數）對現行 SQL 的結果沒有影響，照「10:05 跑完時的樣子」填，讓情境前後一致。
- **Andrew 的原則：任何測資都要有其意義。** 依這個原則，助理判斷 2 號站 10 點那筆應該拿掉（given 和 expect 各刪一筆）；要不要拿掉由 Andrew 動手或指示。

#### D17 剩下的測試：寫一次，之後每次 dbt build 自動跑

| 測試 | 寫在哪 | 防什麼 |
|---|---|---|
| 重跑沒有新資料 | 不寫（2026-11-18 Andrew 決定） | mart 每次用 int 的完整結果 delete+insert，沒有新資料時重跑必然一樣；重播和全量是否一致，由對帳測試每次 build 驗證 |
| 缺的小時不補 | 不寫，改用證據（2026-11-18 Andrew 決定） | 補 0 或抄上一小時會做出假資料（漏抓看 `run_status`，11/13 定案）。但 int 用 GROUP BY，只替有樣本的小時產生列，專門寫的測試在現行程式下永遠不會失敗。證據：A 站只有 09:10、11:20 兩筆樣本，實跑結果只有 09:00、11:00 兩列；測試庫有樣本的站點小時 54,643 個，mart、int 也各 54,643 列（11/17 查），之後由對帳測試每次 build 確認 |
| 對帳 | `dbt/tests/` 新增 .sql，兩個方向的 `except`，0 列才 PASS。2026-11-18 Andrew 決定：每次 build 只比最近 2 天有樣本寫入的小時（用 `ingested_at` 找、含重播的舊小時，撈這些小時的全部樣本重算），另每 30 天一次全量 | 增量篩選寫錯，mart 和全量結果對不上；只比最近 2 天是為了資料變大時每次 build 的時間固定 |

**2026-11-18 補充：** 助理一度代寫「重跑沒有新資料」的 unit test：等於 watermark 的那列和第一個測試的邊界列重複；比 watermark 舊的那列守的是「只處理新資料」（就算壞了，結果仍然正確，只是變成每次全部重算），跟重跑正確與否無關。Andrew 說「一樣規則下重跑一定是完全一樣」，判定多餘，已拿掉。D17 剩缺小時不補與對帳兩個測試。同日 Andrew 再決定，缺小時不補也不另寫測試，改用上表的證據，**D17 只剩對帳測試**。

核對依據：this 被換成假資料、`model:` 寫錯、拿掉 this，以及四筆各自抓不抓得到錯，都在 2026-11-17 晚上用 scratchpad 副本實跑（youbike_test 裡的獨立 schema，跑完已刪）；專案的 dbt build 6/6 PASS。mart unit test 的 `this` 與 expect 由 Andrew 要求助理補完。

#### 用改壞的副本確認每筆測資都有用（2026-12-04 補）

12/04 檢查 B 的 test（二）`new_or_changed_versions_reprocessed`：在助理 scratchpad 的 dbt 副本把 B 第 32–39 行改壞 9 種，每種只跑 B 的 unit test（`dbt test --select "mart_station_hourly_youbike_merge,test_type:unit"`，測試庫）：

| 改壞的寫法 | test（二）的結果 |
|---|---|
| 拿掉 not exists | 多出 08:00 那列 |
| not exists 漏比天氣版本 | 少 09:00 那列 |
| 比最大值（watermark） | 少 09:00 |
| 往前多抓 1 小時 | 少 09:00 |
| not exists 漏比 YouBike 版本 | 少 10:00 |
| 只存一欄 greatest | 少 10:00 |
| not exists 漏比站號 | 少 11:00 |
| 只挑 B 裡已有、版本不同的列 | 少 11:00 |
| 兩個版本欄放反 | 多 08:00，09:00–11:00 的版本欄對不上 |

- 9 種都 FAIL，而且少的或多的那列，正好是 test 註解寫「這列在防什麼」的那列：每筆測資各抓一種錯。test（一）9 種都 PASS，因為它不管增量。
- 改壞要在副本做，不動專案的檔；只跑 unit test，不建表。
- 業界叫 mutation testing：故意把程式改壞，test 沒 FAIL，就表示那筆測資沒在保護什麼。

核對依據：2026-12-04 實跑（dbt-core 1.12.6、youbike_test）；行號是 B 12/04 12:09 的存檔。

### 2026-11-18：D17 對帳測試：比什麼、為什麼只比兩天、SQL 怎麼寫、dbt 怎麼判斷

**一句話：** 對帳測試是一段把「mart 和重算結果不一樣的列」查出來的 SELECT，dbt 只負責數列數判斷 PASS／FAIL；每次 build 只比最近 2 天有樣本寫入的小時，每 30 天全量比一次。

問題（Andrew 11/18 依序問）：對帳在幹嘛、是不是抽樣？資料變大會不會卡？兩邊都錯怎麼辦，有沒有更根本的測試？最近兩天用 `slot_time` 還是 `ingested_at`、mart 那邊用哪個欄位？為什麼從 stg 讀、不從 int 或原始表讀？GROUP BY 和 WHERE 誰先？JOIN 和 `except` 哪個好？SQL 的結果怎麼存成變數？dbt 怎麼知道 PASS／FAIL，`dbt/tests` 能不能改名？

#### 對帳在測什麼，抓不到什麼

| 測試 | 標準答案從哪來 | 抓什麼錯 |
|---|---|---|
| int unit test（D15） | 依定義手算 | 公式本身錯（int、mart 一起錯也抓得到） |
| mart unit test（D17） | 依選取規則手寫 | 該選的小時沒選到或選錯 |
| 對帳（D17） | 從樣本重算的全量結果 | 公式對，但增量拼的過程漏掉或沒更新到 |

- **不是抽樣：** `except` 比的是整張（或整個範圍）每一列。
- **兩邊一起錯時對帳抓不到：** 副本把 int 的平均故意寫成取最大值，mart 對 int 對帳 0 列不同，但手算的 int unit test `FAIL 1`。所以「更根本」的測試是答案由人依定義算的 unit test；對帳負責的是真實資料上「增量＝全量」。

#### 資料變大：每次 build 只比 2 天，另每 30 天全量（Andrew 決定）

- **實測：** 測試庫 61,875 筆樣本，全量對帳 0.45 秒；正式庫約 435 萬筆（每天多約 8.7 萬），照比例推算一次約幾十秒到一分鐘，沒在正式庫實跑。
- **為什麼可以只比最近的：** 增量每次只動有新資料的小時，更早的小時之前對過、之後沒人動。
- **為什麼還要每 30 天全量：** 補抓晚了 2 天以上才重播的資料。只做 30 天一次的話，錯誤最多藏 30 天才發現，所以要和每次的 2 天對帳搭配。

#### 「最近兩天」怎麼定：時間只用一次

1. **起點（`since`）：** stg 最新的 `ingested_at` 往回 2 天。不用 `now()`（測試庫資料停在 11/11，往回 2 天一個小時都沒有，測試永遠比 0 列、等於沒測）；也不用 mart 的 watermark（被檢查的一方不該決定檢查範圍）。
2. **stg 那邊：** `ingested_at >= since` 的樣本屬於哪些小時（用 `ingested_at`，不是 `slot_time`；重播進來的舊小時 `slot_time` 很早，`ingested_at` 才是最近的），再拿**這些小時的全部樣本**重算。
3. **mart 那邊：** `last_ingested_at >= since`，起點同一個。

- **兩邊標準看起來不同，其實是同一條規則：** 「這小時最大的 `ingested_at` 在兩天內」等於「這小時至少有一筆樣本在兩天內」。實測兩邊都挑出 25,548 個小時、完全相同。mart 若出錯，兩邊挑到的範圍不同，差異本身就會讓測試 FAIL。
- **不能直接用 `ingested_at` 篩樣本再分組：** 同一小時較早寫進來的樣本會被丟掉。例子：09 點有 3 台（舊）和 7 台（剛重播）兩筆，直接篩算出 7，先找小時再拿全部樣本算出 5（正確）。

#### 先篩再算：WHERE、GROUP BY 與 view

- **順序：** `FROM → WHERE → GROUP BY → HAVING → SELECT`。WHERE 在分組前一筆一筆篩；HAVING 在分組後篩每組的結果。
- **對 view 下 WHERE 不會跑到它的 GROUP BY 前面：** 讀 int 再寫 WHERE 是外層查詢，int 自己的 SELECT（含 GROUP BY）是內層，要先跑完。實際執行計畫：讀出全部樣本 → HashAggregate 分組 → `Filter: max(ingested_at) >= ...`，等於分組後的 HAVING。`last_ingested_at` 分組前根本不存在。
- **所以要從 stg 讀：** int 本身就是「讀 stg 再分組」，測試讀 stg、自己先篩再分組，就和 int 同一層。不直接讀原始表 `response`，是為了和 int 用同一份輸入（staging 以後若加清理規則，兩邊才不會因輸入不同而假 FAIL），也符合「原始表只讓 staging 讀」的分層。
- **省的是分組，不是讀取：** 實測讀 int 再篩要分組全部 61,875 筆（247 ms），從 stg 先篩只分組 25,548 筆（97 ms）。但兩種都把 `response` 整張掃過，因為 `ingested_at` 沒有索引；要連讀取都只碰最近 2 天，需要 `ingested_at` 索引，等任務 5 接正式庫時再決定。
- **篩選不能寫進 int：** int 要保持全量，mart 第一次建表和 30 天全量對帳都要讀它。

#### SQL 寫法

- **CTE 當變數：** `with anchor as (select max(ingested_at) - interval '2 days' as since from ...)`，之後用 `(select since from anchor)` 取值。`anchor` 是一列一欄的臨時表，`since` 型別是 timestamptz；它只在這段 SQL 跑的期間存在，跑完就不見，不會寫進資料庫。
- **`max()` 不能直接寫在 WHERE：** 報錯 `aggregate functions are not allowed in WHERE`；包成子查詢 `(select max(...) from ...)` 就可以，mart 第 11 行就是這種寫法。
- **檢查 NULL：** SELECT 裡沒有 `if`，用 `is null`、`case when ... then ... else ... end`、`coalesce(值, 備用值)`；不能寫 `= null`。
- **結構：** `recent_hours`（① 用 `ingested_at` 找小時）→ `recomputed`（② 這些小時的全部樣本，WHERE 寫在 GROUP BY 前）→ `mart_recent`（③ mart 同範圍）→ 兩個方向的 `except`（④ 不需要 WHERE）。
- **`except` 是「扣掉」：** `A except B` = A 扣掉 B 裡也有的列，兩邊一樣的抵銷，剩下的就是差異。兩個方向都做，少一列、多一列、值不同都抓得到，NULL 自動當成相同；每邊前面加 `'only in ...' as side` 標示欄，FAIL 時好查。兩邊欄位要一樣多、順序一樣、型別相容。
- **想用 JOIN：** 要用 FULL OUTER JOIN（一般 JOIN 會讓配不到的列消失），每一欄都用 `is distinct from`（`<>` 遇到 NULL 不會判定為不同）。好處是失敗時兩邊的值並排；代價是 7 個欄位都要寫條件，漏寫一欄就變成沒在比。

#### dbt 怎麼判斷 singular test

- **外層判斷是 dbt 自動包的：** 放在 `dbt/tests/` 的 SELECT，dbt 會包成 `select count(*) as failures, count(*) != 0 as should_error from (你的 SQL)`，0 列 PASS、1 列以上 `FAIL N`。不用自己寫 if，也不用加任何設定（`severity`、`error_if` 是可選的）。
- **數的是列數，不是值：** `select 0` 會 `FAIL 1`；要把有問題的列直接查出來。
- **dbt 不懂 SQL 的意思：** 一段毫不相關、永遠查不到東西的 SQL 也會 PASS。所以要故意製造錯誤，確認測試真的會 FAIL。
- **想讓「沒資料」算失敗：** 寫成在那種情況吐出一列，例如 `select '沒有最近資料' as problem where not exists (...)`。
- **資料夾名稱：** `tests` 是 `dbt_project.yml` 的 `test-paths` 預設值，可以改；檔名就是測試名。空的 `.sql` 檔會被略過。
- **看結果：** 寫的時候用 `dbt show --inline "select ... {{ ref(...) }}"` 看任一段 SQL 的結果（預設 5 列，`--limit` 調整）；測試失敗時加 `--store-failures`，失敗的列會存進 `dbt_dbt_test__audit` schema。
- **全量對帳平常不跑（2026-11-18 採用）：** 全量測試檔第一行寫 `{{ config(tags=['monthly']) }}`；`dbt/selectors.yml` 的預設選擇器 `default_build` 排除 `tag:monthly`，所以沒加參數的 `dbt build` 不會跑它；要跑時用 `dbt test --select tag:monthly`。用 `--select` 指定範圍時預設選擇器不套用，要自己加 `--exclude tag:monthly`。

#### 三種結果、三種測試怎麼算 PASS（2026-11-24 補）

| 發生什麼 | 結果 | 實際遇過的例子 |
|---|---|---|
| SQL 跑不起來 | `ERROR` | 正式庫還沒有 mart 表：`ERROR mart_station_hourly_unit_tests` |
| 跑得起來，查到列 | `FAIL 幾列` | 咖啡店少一杯：`FAIL 2 stocktake_full` |
| 跑得起來，查到 0 列 | `PASS` | `PASS mart_station_hourly_reconcile_full` |

SQL 沒有錯不等於 PASS，要查到 0 列才算。「0」是 0 列，不是數字 0；同一個條件兩種寫法實跑：

| 寫法 | 查到什麼 | dbt 的結果 |
|---|---|---|
| `select * ... where qty < 0` | `[]`，0 列 | `PASS` |
| `select count(*) ... where qty < 0` | `[(0,)]`，1 列，值是 0 | `FAIL 1` |

| 種類 | 寫什麼 | 怎樣算 PASS |
|---|---|---|
| `dbt/tests/*.sql`（對帳） | 找出有問題的列 | 0 列 |
| yml 的 `data_tests`（grain） | 只寫名字和欄位，SQL 由套件產生 | 一樣是 0 列 |
| yml 的 `unit_tests`（int、mart） | given 和 expect | 算出來的列和 expect 一樣 |

- **SQL 的註解用 `--`：** `.sql` 檔裡寫 Python 的三個雙引號註解會變成 `Database Error`（11/24 在全量對帳檔第 10 行實際遇到），改成 `-- ...` 後 PASS。

核對依據：本則數字都是 2026-11-18 在 youbike_test 實跑（唯讀查詢、EXPLAIN，以及 scratchpad 副本的獨立 schema，跑完已刪）；30 天全量的時間是推算，沒在正式庫跑。決定（每次 2 天、每 30 天全量；重播與缺小時不另寫 unit test）已同步到兩份 HTML 和三份 md。

### 2026-11-23：D19 的假來源表：`like` 照抄欄位、`schema.表` 的點號、`drop schema … cascade`

**一句話：** 假來源表放在自己的 schema，用 `create table 假schema.表 (like 來源表)` 照抄欄位（不抄資料、預設值和約束），再改掉一欄名字模擬來源改版；fixture 建好要 commit，dbt 才看得到；測完用 `drop schema 假schema cascade` 連同裡面的表一起刪，`public` 不受影響。

問題（Andrew 11/23 依序問）：在獨立 schema 建一張欄位改名的表、測完刪掉，給個範例？`drop schema` 會不會砍到 `public`？可以這樣建 `XXX.XXX` 嗎，中間的點 SQL 怎麼看待？`yield conn` 要不要加引號？`cascade` 的用途和 `like public.response` 的用法？

#### 範例：fixture 建假來源表（網店情境，`orders` 的 `amount` 改名成 `total`）

```python
@pytest.fixture
def fake_orders(test_conn):
    test_conn.execute("drop schema if exists fixture_shop cascade")   # 上次沒清乾淨也能重跑
    test_conn.execute("create schema fixture_shop")
    test_conn.execute("create table fixture_shop.orders (like public.orders)")
    test_conn.execute("alter table fixture_shop.orders rename column amount to total")
    test_conn.commit()           # dbt 用另一條連線，只看得到 commit 過的表
    yield "fixture_shop"         # 測試拿到 schema 名稱，之後交給 --vars
    test_conn.execute("drop schema fixture_shop cascade")
    test_conn.commit()
```

- **`(like 來源表)`：** 照抄欄位，抄了什麼見下一節。
- **`commit()` 一定要有：** dbt 會開自己的連線，看不到沒 commit 的表；`conftest.py` 的 `test_conn` 收尾時還會 `rollback()`，沒 commit 的東西最後都會被撤掉。
- **`yield`：** 之前是準備，之後是收尾；測試失敗也照樣收尾。
- **開頭的 `drop schema if exists`：** 上次跑到一半當掉、沒走到收尾，這次照樣能重新建立，符合「測試要能反覆執行」。
- **`yield conn` 不加引號，`yield "fixture_shop"` 加引號：** 不加引號是變數名稱，交出變數裡裝的東西（conftest 交出的是連線物件）；加引號是一段文字，這裡要交出的就是 schema 的名字。實跑：`yield conn -> dict {...}`、`yield "conn" -> str 'conn'`。

SQL 實跑（youbike_test，全部在最後撤銷的交易裡；外面那層 pytest fixture 沒有另外跑）：

```text
## demo_fixture.orders columns: [('shop', 'text'), ('order_day', 'date'), ('total', 'integer'), ('loaded_at', 'timestamp with time zone')]
## model query: UndefinedColumn - column "amount" does not exist
## other connection sees demo_fixture before commit: 0
## after drop schema ... cascade: 0
```

- 第 2 行：還在讀舊欄位名的查詢會直接報錯，stg 讀到假表時就是這樣建不起來。
- 第 3 行：commit 之前，另一條連線看不到這個 schema。

#### `create table … (like 來源表)` 抄了什麼

用 `public.response` 實跑（youbike_test，PostgreSQL 16.13，最後撤銷）：

```text
## column names and types same as source: True | columns: 14
## NOT NULL same as source: True
## defaults  source: [('id', "nextval('response_id_seq'::regclass)"), ('ingested_at', 'now()')]
##           like: [] | like ... including all: [('id', "nextval('response_id_seq'::regclass)"), ('ingested_at', 'now()')]
## constraints (p=primary key, u=unique, f=foreign key, c=check, n=not null)
##   source: [('c', 10), ('f', 3), ('p', 1), ('u', 2)] | like: [] | including all: [('c', 10), ('p', 1), ('u', 2)]
## rows copied by like: 0 (source has 63700 )
```

| 項目 | `(like 來源表)` | `(like 來源表 including all)` |
|---|---|---|
| 欄位名稱、型別 | 抄 | 抄 |
| NOT NULL | 抄 | 抄 |
| 預設值（`id` 的流水號、`ingested_at` 的 `now()`） | 不抄 | 抄 |
| CHECK、主鍵、唯一約束 | 不抄 | 抄 |
| 外鍵 | 不抄 | 也不抄 |
| 資料 | 不抄（0 筆） | 不抄 |

- **假來源表用不加選項的 `like` 就夠：** 只要欄位對得上，讓 stg 讀得到（或讀不到改名的那欄），約束和預設值都用不到。
- **建好之後和來源表沒有關聯：** 之後改來源表，假表不會跟著變；刪假表也不會動到來源表。
- **`including all` 會共用流水號：** `id` 的預設值照抄成 `nextval('response_id_seq')`，假表新增資料時，會用掉正式表的流水號。假來源表不需要它。

#### `cascade` 的用途

`drop schema` 預設是 `restrict`：schema 裡還有東西就拒絕刪。加上 `cascade`，才會連同裡面的東西一起刪。

```text
## drop schema without cascade: DependentObjectsStillExist - cannot drop schema demo_like because other objects depend on it
## drop schema with cascade, schema still exists: 0
```

`cascade` 刪的範圍是 schema 裡的所有物件，**加上建在這些物件上面的其他物件，就算它們在別的 schema**（例如一個查假表的 view）。`public` 本身和裡面的表不會被刪：

```text
## notices from drop: ['drop cascades to 2 other objects']
## public.response still exists: True
## public.response rows before / after: 63700 / 63700
## demo_other.v (built on the fake table) still exists: False
```

- **對 D19：** stg 建不起來，就沒有東西建在假表上，刪 schema 只刪假表。
- **改錯欄位的風險：** 如果改名的是 stg 沒讀的欄位，stg 會成功改建成讀假表；這時刪假 schema，會連 `dbt.stg_youbike_snapshot` 和建在它上面的 int view 一起刪。`public` 的資料不受影響，下次正常 build 也會重建，但測試就沒測到要的情況。所以要改 stg 真的有讀的欄位，並在測試裡確認第二次 dbt 的結束碼不是 0。
- **唯一要避免的寫法：** 讓 `drop schema` 後面的名字變成 `public`。假 schema 的名稱寫死，就不會發生。

#### `schema.表` 的點號

| 寫法 | PostgreSQL 怎麼看 |
|---|---|
| `demo_a.t` | `demo_a` 這個 schema 裡的 `t` 表 |
| `t`（沒有點） | 照 `search_path`（預設 `"$user", public`）依序找，通常落在 `public` |
| `youbike_test.demo_a.t` | 資料庫.schema.表；資料庫只能是目前連上的那個 |

```text
## create table demo_x.t before the schema exists:
   InvalidSchemaName - schema "demo_x" does not exist
## same table name, two schemas: demo_a.t rows = 1 | demo_b.t rows = 2
## search_path: "$user", public
## no prefix -> created in schema: public
## three parts, same database: 2
## three parts, another database:
   FeatureNotSupported - cross-database references are not implemented: "other_db.demo_b.t"
```

- **schema 要先存在：** 所以 fixture 要先 `create schema`，再建表。
- **同名的表可以放在不同 schema：** 資料各自分開，所以假來源表也能叫 `response`，不會碰到 `public.response`。
- **沒寫點號：** 見〈sources.yml 是做什麼的〉一則的「public 是哪來的」。
- **三段寫法：** dbt 編譯出來的 `"youbike_test"."dbt"."mart_station_hourly"` 就是三段；PostgreSQL 不能跨資料庫查。

核對依據：各段 SQL 輸出都是 2026-11-23 在 youbike_test（PostgreSQL 16.13）實跑，全部在最後 rollback 的交易裡，沒有留下任何物件；`yield` 的對照是 scratchpad 裡的獨立 pytest；網店範例的 fixture 本身沒有另外跑。範例用網店情境，不是 D19 的答案；換成自己的專案時，來源表是 `response`，改哪一欄由 Andrew 決定。

### 2026-11-23：D19 dbt 失敗時誰會知道：結束碼、測試照樣往下跑、Airflow 標 failed

**一句話：** dbt 是另一個程式，失敗不會變成 Python 的例外，只會用結束碼 1 告訴呼叫它的人。誰看這個結束碼，誰就知道失敗了：D19 測試用 `assert` 看，正式環境由 Airflow 看。

問題（Andrew 11/23 依序問）：dbt 出錯是 raise 嗎？`result_2` 出錯後測試還能繼續跑嗎？改欄位預期會錯，怎麼驗證是這個錯？pipeline 出錯還會繼續跑，正式環境出錯不就不知道？

#### dbt 失敗時，Python 這邊拿到什麼

```text
## no check -> no exception, returncode = 1 | stdout = model failed
## check=True -> raised CalledProcessError | e.returncode = 1
```

（2026-11-23 實跑：用一支印一行、回傳 1 的小程式代替 dbt。）

- **預設不 raise：** `subprocess.run(...)` 照常回傳 `CompletedProcess`，失敗只寫在 `.returncode`，程式繼續跑下一行。
- **加 `check=True` 才 raise：** 結束碼不是 0 就丟 `CalledProcessError`。D19 第 3 步本來就預期失敗，所以不加，或用 `pytest.raises` 包住。
- **會讓測試停下來的只有兩種：** `check=True` 丟出例外，或某個 `assert` 不成立。

#### 驗證是「這個錯」，不是別的錯

光看 `returncode != 0` 只知道有東西失敗；連不上資料庫、`--vars` 打錯也一樣不是 0。dbt 會把資料庫回的錯誤原文印到 stdout，用 `in` 檢查：

```python
r = subprocess.run([sys.executable, "failing_job.py"], capture_output=True, text=True)
assert r.returncode != 0
assert 'column "available_rent_bikes" does not exist' in r.stdout
```

```text
returncode: 1
stdout    : Database Error in model stg_demo: column "available_rent_bikes" does not exist
both asserts passed
```

（2026-11-23 實跑：`failing_job.py` 照 dbt 的樣子，對一個沒有該欄位的子查詢做唯讀查詢，失敗就印錯誤、回傳 1。）

- **要找的欄位名稱：** 是假表改名前的「原本名字」，因為 stg 用原本的名字去找。
- **另一個做法：** 讀 dbt 寫的 `dbt/target/run_results.json`，每個 model 或測試各有一筆 `unique_id` 和 `status`。每跑一次 dbt 就會覆蓋，所以要在第 3 步跑完馬上讀。失敗時的 `error`、`skipped` 狀態，本筆記沒有實際產生過。

#### 「繼續跑」指的是誰

| 在哪裡 | 誰看結束碼 | dbt 失敗時會怎樣 |
|---|---|---|
| D19 測試 | `assert result_2.returncode != 0` | 預期結果，測試接著查 mart 比較；dbt 竟然成功時，這行讓測試 FAIL |
| 正式環境（任務 5） | Airflow | task 標成 failed（紅色），後面的 task 不跑，畫面上看得到 |

dbt 本身沒有「當作沒事」：上游失敗時下游 SKIP，結束時回 1。正式環境那一列，D20 的咖啡店示範用 BashOperator 跑 dbt 實跑過：

```text
## cafe_bad
   2 of 3 FAIL 1 unique_orders_store_order_day ................. [FAIL 1 in 0.04s]
   3 of 3 SKIP relation demo_cafe2.store_day ................... [SKIP]
   Command exited with return code 1
   task state -> failed
```

這就是 D20 驗收的「失敗狀態可見」，不用另寫檢查。之後還有任務 5 的新鮮度檢查和 Phase 7 D46 的本機 alert 會主動通知，這兩樣都還沒做。D19 要證明的是另一半：失敗的那段期間，mart 裡的資料是安全的。

核對依據：前兩段的輸出是 2026-11-23 在 scratchpad 實跑（只有一次唯讀查詢，沒有寫資料庫）；Airflow 那段取自 D20 session 2026-11-18 的實跑輸出；新鮮度檢查與 D46 alert 尚未實作。

### 2026-11-23：沒 commit 的 `alter table` 會鎖住整張表：dbt 跟著等，測試整個卡住

**一句話：** `alter table` 一執行就拿到整張表最強的鎖 `AccessExclusiveLock`，一直拿到這個交易 commit 或 rollback 才放；在那之前，別的連線連 `select` 都要排隊。測試改完表要先 commit，再叫 dbt。

問題：D19 測試（2026-11-23 16:34 存檔）在 fixture 建好假表並 commit 之後，test 裡再用 `alter table … rename` 改欄位名，沒有 commit 就呼叫 dbt。會發生什麼？

#### 範例：兩條連線，A 改欄位名不 commit，B 去讀（youbike_test 實跑，跑完已刪）

```python
a = psycopg.connect(dsn)                    # 一般連線：要自己 commit
b = psycopg.connect(dsn, autocommit=True)   # 另一條連線，代表 dbt
a.execute("alter table notes_lock_demo.t rename old_name to new_name")   # 沒有 commit
b.execute("set lock_timeout = '2s'")        # 只是為了示範：等 2 秒就放棄
b.execute("select * from notes_lock_demo.t")
a.commit()
b.execute("select * from notes_lock_demo.t")
```

```text
## A: alter table notes_lock_demo.t rename old_name to new_name  (not committed)
## B: locks on notes_lock_demo.t: [('AccessExclusiveLock', True)]
## B: select with lock_timeout 2s -> LockNotAvailable - canceling statement due to lock timeout
## A: commit
## B: select again -> columns = ['id', 'new_name'] | rows = [(1, 'x')]
```

- **`AccessExclusiveLock`：** B 從 `pg_locks` 查到 A 拿著這把鎖（`True` 代表已經拿到）。它是 PostgreSQL 最強的鎖，和其他所有鎖都衝突，所以連只讀的 `select` 都要等。改名、加減欄位、`drop table` 都會拿這種鎖。
- **B 被擋下：** 這裡設了 `lock_timeout` 才會在 2 秒後放棄並報錯；dbt 的連線沒有設，會一直等下去。
- **commit 之後：** A 放掉鎖，B 馬上讀得到，看到的已經是改名後的欄位。

#### 為什麼 D19 測試會整個卡住，而不是報錯

| 誰 | 在做什麼 | 在等什麼 |
|---|---|---|
| 測試的連線（`test_conn`） | 改完欄位名，交易還沒結束，手上拿著整張表的鎖 | 等 `subprocess.run` 叫的 dbt 跑完 |
| dbt（另一個程式、另一條連線） | 要讀這張表來建 stg | 等測試的連線放掉鎖 |

兩邊互相等，誰都不會先結束。PostgreSQL 會偵測死結，但只看得到資料庫裡連線之間的互等；這裡測試那一邊是在等一個程式（dbt）跑完，資料庫看不出來，所以不會報錯，只會一直卡著。

#### D19 測試裡怎麼避免

- **改完表先 commit，再呼叫 dbt；** 或把改名放進 fixture，跟建表一起 commit。
- **和同日上一則「dbt 看不到沒 commit 的表」是同一個原因：** 交易結束前，改動對別的連線不可見，改表拿的鎖也還沒放掉。
- **（選用）不想讓測試無限等：** `subprocess.run(..., timeout=秒數)` 超時會拋 `TimeoutExpired`，測試會失敗，不會卡住。

核對依據：範例在 2026-11-23 於 youbike_test 實跑（自建 `notes_lock_demo` schema，跑完已刪）；同日檢查 D19 時另一次實跑（`lock_timeout` 2 秒）也得到同樣的 `canceling statement due to lock timeout`。`timeout=` 那一點依 Python 文件，這次沒有實跑。

### 2026-11-23：`--vars` 的值是 YAML，冒號後面要空一格

**一句話：** dbt 用 YAML 讀 `--vars` 的字串。YAML 的「鍵: 值」冒號後面一定要有空格；寫成 `{test_schema:test_schema}`，會變成一個叫 `test_schema:test_schema`、值是空的鍵，`test_schema` 根本沒設到，`var('test_schema','public')` 就默默用預設值 `public`，而且 dbt 不會報錯。

問題：D19 測試（2026-11-23 16:34 存檔）第 33 行寫 `run_dbt("--vars","{test_schema:test_schema}")`，想讓 `sources.yml` 的 `schema: "{{var('test_schema','public')}}"` 改讀假表所在的 `test_schema`。為什麼沒換過去？要怎麼寫？

#### 範例 1：同一串字，有沒有空格，dbt 讀出來完全不同（dbt 自己的解析函式，實跑）

```python
from dbt.config.utils import parse_cli_vars    # dbt 處理 --vars 用的就是這個函式
for s in ['{test_schema:test_schema}', '{test_schema: test_schema}', '{"test_schema":"test_schema"}']:
    print(f"{s!r:34} -> {parse_cli_vars(s)}")
```

```text
'{test_schema:test_schema}'        -> {'test_schema:test_schema': None}
'{test_schema: test_schema}'       -> {'test_schema': 'test_schema'}
'{"test_schema":"test_schema"}'    -> {'test_schema': 'test_schema'}
```

- **第一行（沒空格）：** 整串 `test_schema:test_schema` 被當成一個鍵，值是 `None`，所以沒有任何一個叫 `test_schema` 的變數。
- **第二行（冒號後面有空格）：** 才是你要的：鍵 `test_schema`，值 `test_schema`。
- **第三行（JSON 寫法）：** 鍵和值都加了雙引號，冒號後面沒空格也讀得對。JSON 本身就是合法的 YAML。

#### 範例 2：用 dbt compile 看實際讀的是哪張表（實跑，只編譯、不寫資料庫）

```bash
dbt compile --select stg_youbike_snapshot --vars '{test_schema:test_schema}'
dbt compile --select stg_youbike_snapshot --vars '{test_schema: test_schema}'
```

編譯後 `target/compiled/youbike/models/staging/stg_youbike_snapshot.sql` 的 `from` 那一行：

```text
## --vars '{test_schema:test_schema}'   (exit=0)
from "youbike_test"."public"."response"
## --vars '{test_schema: test_schema}'  (exit=0)
from "youbike_test"."test_schema"."response"
```

- **沒空格的那次照樣成功（exit=0）：** 多一個用不到的變數，dbt 不會提醒你，只會用預設值 `public`。所以 D19 的第二次 dbt 還是讀真的 `response`，stg 照常建好，故障情境根本沒發生。
- **想確認變數有沒有換到：** 跑一次 `dbt compile`，看編譯出來的 `from` 那一行 schema 名，最直接。

#### 為什麼冒號後面要空格

YAML 在 `{ }` 裡，要「冒號＋空格」才代表鍵和值的分隔；冒號後面緊接文字，冒號會被當成文字的一部分，跟網址 `http://` 裡的冒號一樣，所以整串變成一個鍵。JSON 寫法因為鍵有雙引號，引號一結束 YAML 就知道鍵到這裡為止，冒號後面不空格也行。

#### 解法

- **冒號後面加一個空格：** `{test_schema: test_schema}`；或改用 JSON 寫法 `{"test_schema": "test_schema"}`。
- **在 `subprocess.run` 的清單裡：** 整串是清單裡的一個元素，不用另外加引號，例如 `["--vars", "{test_schema: test_schema}"]`。
- **在 shell 裡：** 要用單引號把整串包起來，例如 `--vars '{test_schema: test_schema}'`。不包的話，shell 會在空格處把它切成兩個參數。

核對依據：範例 1 用 `.venv-dbt` 的 dbt 1.12.6 實跑 `parse_cli_vars`；範例 2 在 scratchpad 的 dbt 專案副本實跑 `dbt compile`（只編譯，沒有寫入資料庫），兩者都是 2026-11-23。同日檢查 D19 時，在副本照「冒號後面有空格」實跑過一次：stg ERROR、其餘 6 個 SKIP、結束碼 1，mart 列數和 watermark 都沒變。

### 2026-11-23：寫到一半中斷會怎樣：交易保證全有或全無，watermark 才能放心存在 mart 裡

**一句話：** mart 自己記「上次寫到哪」（最大的 `last_ingested_at`）；整批寫入在同一個交易，中斷就整批不算、watermark 不動，下次從同一個位置重做。delete+insert 管的是另一件事：同一站同一小時重寫時不會變兩列。

問題（Andrew 11/23 傍晚依序問）：資訊怎麼傳、上游根據什麼判斷要寫哪些？寫到一半中斷，mart 是不是接著寫？只記最新一個值，怎麼知道哪些是舊的？這跟 delete+insert 有沒有關係？正常運作為什麼也會重寫？每列各自 commit 為什麼會漏？目前有沒有處理？

#### 資訊怎麼一路傳到 mart

| 層 | 帶著的時間 | 怎麼來的 |
|---|---|---|
| `response` | `ingested_at` | 寫入時資料庫自動填；同一批約 1,825 站在同一個交易寫入，值都一樣 |
| int | `last_ingested_at` | 這個小時所有樣本裡最大的 `ingested_at` |
| mart | `last_ingested_at` | 照 int 存下來 |

mart 每次開始先查自己最大的 `last_ingested_at`（watermark），再從 int 挑大於或等於它的列。不是上游往下推，而是 mart 自己去問；「寫到哪」就存在 mart 這張表裡，不另外存。

#### dbt 實際跑的 SQL（測試庫最後一次 mart build 的 log）

```text
from "youbike_test"."dbt"."int_station_hourly_availability"
    last_ingested_at >= (select max(last_ingested_at) from "youbike_test"."dbt"."mart_station_hourly")
SQL status: SELECT 1825
        delete from "youbike_test"."dbt"."mart_station_hourly" as DBT_INTERNAL_DEST
        where (station_id, slot_hour) in (
    insert into "youbike_test"."dbt"."mart_station_hourly" (...)
SQL status: INSERT 0 1825
On model.youbike.mart_station_hourly: COMMIT
```

選出要寫的列放進暫存表 → 刪掉同一站同一小時的舊列 → 一句 insert 寫入整批 → 最後一個 COMMIT 才一起生效。

#### 中斷時：不是接著寫，而是整批重做

- COMMIT 之前，別人查 mart 看到的都是舊資料；中途斷掉就整筆取消。mart 沒變，watermark 就沒變，下次從同一個位置把整批重做一次。
- D19 的失敗情境停得更早：stg 失敗、mart 被 SKIP，上面這段 SQL 根本沒有執行。

#### 只記最新一個值，怎麼分新舊（像書籤）

規則只有一條：大於或等於 watermark 的是新的，這次要處理；小於 watermark 的是舊的，已經處理過了。這條規則成立要靠兩個前提：

1. **寫入時間只會往後走：** 每一批的 `ingested_at` 都比上一批晚。晚到的樣本 `slot_time` 是舊的，但 `ingested_at` 是新的，所以算新資料，這也是不能用 `slot_time` 當 watermark 的原因。
2. **每次都把 watermark 以後的全部處理完：** 同一個交易，要嘛全寫、要嘛全不寫，所以 watermark 往前移的時候，它前面的一定都處理過了。

#### 反例：每列各自 commit 會漏資料（SQLite 實跑）

mart 原本的 watermark 是 10:00；int 有兩列新的：甲（11:00 這個小時，11:15）、乙（10:30 這個小時，10:45）。寫完甲、還沒寫乙就中斷：

```text
## one transaction, killed before COMMIT
   mart rows=2, watermark=10:00 -> next run selects ['11:00', '10:30']
## each row committed on its own, killed after the first row
   mart rows=3, watermark=11:15 -> next run selects ['11:00']
```

- **同一個交易：** 甲一起被取消，watermark 還是 10:00，下次甲、乙都選得到。
- **各自 commit：** 甲已經生效，watermark 跳到 11:15；乙是 10:45，比它舊，被當成處理過了，永遠不會再被選到。比較新的進去了、比較舊的還沒進去，「比 watermark 舊的都處理過了」就不成立。

#### 交易和 delete+insert 各管什麼

| 問題 | 靠什麼 |
|---|---|
| 中斷時會不會看到寫一半的資料、資料會不會漏 | 交易＋watermark |
| 同一站同一小時被重寫時會不會變兩列 | delete+insert（`unique_key` 是站＋小時） |

dbt 其他增量寫法（append、merge）也一樣包在交易裡；delete+insert 不是「中斷安全」的原因。

#### 正常運作也會重寫：mart 一小時一列，資料每半小時一批

以一站的 10 點那列為例（照 `>=` 規則）：

| 哪次 dbt 跑 | watermark | 這列的 `last_ingested_at` | 選不選 | mart 這列 |
|---|---|---|---|---|
| 10:00 那批進來後 | 上一個小時的值 | 10:00:40 | 選 | 新增，1 筆樣本的平均 |
| 10:30 那批進來後 | 10:00:40 | 10:30:40 | 選 | 換掉，2 筆樣本的平均 |
| 11:00 那批進來後 | 10:30:40 | 10:30:40 | 選（剛好相等） | 刪掉再寫回，值不變 |
| 11:30 那批進來後 | 11:00:40 | 10:30:40 | 不選 | 不再動（除非之後又有晚到的樣本） |

- mart 存的是每小時的平均，不是一筆一筆的樣本。新樣本屬於已經存在的小時時，平均只能重算後整列換掉。D17 的 unit test 就是這件事：1 號站 09 點從 6 台（只有 09:30 那筆）換成 4.5 台（加上晚到的 09:00 那筆 3 台）。
- 證據：每次 build 都會重寫等於 watermark 的那一批（log 裡的 1,825 列），但 mart 一直是 56,468 列。照邏輯，如果只追加，每跑一次就會多 1,825 列重複的資料。

#### 目前有沒有處理

- 每列各自 commit 的情況不會發生：dbt 用一句 insert 寫入整批，刪和寫在同一個交易裡，最後才 COMMIT。
- 前提是同一時間只有一個擷取在寫（D11 的排他鎖）。`ingested_at` 填的是交易開始的時間，如果兩個擷取同時跑，先開始、後寫完的那一批，時間可能比 watermark 舊。之後要讓擷取平行跑時，要重新檢查這個前提。

#### 面試怎麼答

「如果 dbt 寫 mart 寫到一半中斷，使用者會看到一半的資料嗎？」可以答：「整批寫入在同一個交易裡，COMMIT 之前別人只看得到舊資料，中途斷掉就整批取消。watermark 就是 mart 自己的最大 `last_ingested_at`，寫入沒生效它就不會動，下次從同一個位置重跑。D19 的測試也證明了 build 失敗時，mart 的列數和 watermark 都不變。」（11/23 一開始把原因講成 delete+insert，Andrew 追問後更正：中斷安全靠的是交易，不是 delete+insert。）

核對依據：dbt log 是測試庫 youbike_test 最後一次 mart build 的紀錄（`dbt/logs/dbt.log`）；SQLite 例子在 scratchpad 實跑；「只追加會多 1,825 列」是推論，沒有實跑。

### 2026-11-24：dbt run、test、build、show 差在哪；正式庫第一次要先 dbt run

**一句話：** 差在會不會建表、會不會跑測試；會不會建表要看「檔案」和「指令」兩邊。

問題（Andrew 11/24 依序問）：`dbt build` 和 `dbt test` 差在哪？建表與否是不是和檔案內容有關？如果是純 query，就得用 test 嗎？

#### 四個指令

| 指令 | 建表／view | 跑測試 | 會得到什麼 | 專案哪裡用 |
|---|---|---|---|---|
| `dbt run` | 會 | 不會 | `OK created ...` | 正式庫第一次建 mart |
| `dbt test` | 不會 | 會 | PASS／FAIL／ERROR | 每月對帳 DAG |
| `dbt build` | 會 | 會，沒過就 SKIP 下游 | 建立和測試照上下游順序穿插 | 每 30 分鐘 DAG |
| `dbt show` | 不會 | 不會 | 查到的列 | 想看資料時（寫法見 D17 那則） |

- **每 30 分鐘用 `build`：** 有新資料要更新 mart，而且品質沒過就不能更新。
- **每月用 `test`：** mart 平常已經一直在更新，這裡只要從頭到尾比一次。

#### 會不會建表：檔案和指令都要符合

- **檔案**決定能不能建、建成什麼：`models/` 裡的是 model，`materialized` 決定是 view 還是表；`tests/` 裡的是測試，永遠不會建表。
- **指令**決定這次要不要建：`run`、`build` 會建，`test` 不會。

| 指令 | 選到什麼 | 建表嗎 | 實際輸出 |
|---|---|---|---|
| `dbt run --select mart_station_hourly` | mart | 建 | `OK created sql incremental model ... [INSERT 0 2120970]` |
| `dbt test --select mart_station_hourly` | 同一個 mart | 沒建 | 3 個 PASS，沒有任何 created |
| `dbt build --select tag:monthly` | 只有測試檔 | 沒建 | `1 of 1 PASS mart_station_hourly_reconcile_full` |

前兩列選的是同一個 mart，只換指令；第三列的指令會建表，但選到的只有測試檔。

#### 查詢是為了什麼

| 要的是 | 用什麼 |
|---|---|
| 檢查對不對 | 寫在 `tests/`，用 `dbt test` |
| 看一下資料 | `dbt show` |
| 結果要給別人一直用 | 寫成 model，用 `dbt run`／`build` |

#### 全新的資料庫第一次要先 dbt run

正式庫第一次由排程跑 `dbt build`（11/24 13:30）就卡住：

```text
5 of 7 ERROR mart_station_hourly::mart_station_hourly_unit_tests
   Not able to get columns for unit test 'mart_station_hourly' ... because the relation doesn't exist
6 of 7 SKIP relation production_dbt.mart_station_hourly
```

- **原因：** mart 的 unit test 用到 `input: this`，要先有 mart 表才跑得了；`dbt build` 會先跑 unit test，沒過就不建 mart。所以在全新的資料庫會每次都失敗。
- **做法：** 先跑一次 `dbt run --select mart_station_hourly`，它只建表、不跑測試。13:39 在正式庫跑了一次：2,120,970 列、55.96 秒、188 MB，一站一小時一列沒有重複。
- **之後：** 在正式庫跑和 mart 有關的三個測試全過：全量對帳 47.76 秒、2 天對帳 40.20 秒、unit test 1.06 秒。14:00 的 `dbt build` 裡 unit test 也過了。
- **還沒解決：** 14:00 那次在更新 mart 時失敗，訊息是 `could not open file "base/16389/t14_182108": Interrupted system call`，是資料庫開檔案失敗，不是 SQL 或測試。mart 和 watermark 都沒動，擷取成功。原因沒有查（Andrew 選先不查）。

核對依據：輸出來自 2026-11-24 的實跑：正式庫的 `dbt run` 由 Andrew 同意後執行一次，其餘在正式庫只跑不寫資料的測試與唯讀查詢；`dbt build --select tag:monthly` 在測試庫跑；13:30、14:00 取自專案 Airflow 的 task log。

### 2026-11-24：D19 測試：全新的 schema 還沒有 mart，先判斷再決定 `run` 或 `build`

**一句話：** 測試先用 `to_regclass` 問 `test_dbt` 有沒有 mart：有就 `build`，沒有就先 `run` 建出來再 `build`。不要用「查表看會不會報錯」來判斷。

問題（Andrew 11/24 依序問）：要不要有條件判斷 mart 存不存在？不判斷的話 `action` 要放 `build` 還是 `run`？`run` 和 `build` 差在哪？先 `run` 後 `build`？至少要判斷第一次吧？每次都跑很沒必要；怎麼知道 mart 在不在，query 看有沒有錯嗎？`to_regclass` 不用 `FROM` 嗎？

#### 為什麼會卡住

D19 加了 `--target error_test` 之後，dbt 寫到 `test_dbt`，這個 schema 一開始沒有 mart。`dbt build` 的第 5 步要先知道 mart 有哪些欄位，mart 卻到第 6 步才建，所以第一次會卡在第 5 步；`dbt run` 沒有第 5 步，建得出來：

| 步驟 | `dbt build` | `dbt run` |
|---|---|---|
| 1. 建 stg | 有 | 有 |
| 2. int 的 unit test | 有 | 沒有 |
| 3. 建 int | 有 | 有 |
| 4. grain 測試 | 有 | 沒有 |
| 5. mart 的 unit test | 有 | 沒有 |
| 6. 建 mart | 有 | 有 |
| 7. 2 天對帳 | 有 | 沒有 |

```text
## schema 裡還沒有 mart
test_as_saved.py:28: AssertionError: assert 1 == 0
## 先用 dbt run 建過一次
1 passed in 10.30s
```

正式庫 11/24 13:30 也是同一個原因（見上一則「全新的資料庫第一次要先 dbt run」）。

#### 三種做法，Andrew 選「先判斷」

| 做法 | 沒有 mart | 已經有 mart | 差別 |
|---|---|---|---|
| 每次都先 `run` | `run` → `build` | `run` → `build` | 不用判斷；每次多跑一趟 dbt |
| 第一次呼叫直接換成 `run` | `run` | `run` | 不用判斷也不多跑；但不再檢查「正常的 `build` 會全過」 |
| **先判斷（Andrew 採用）** | `run` → `build` | `build` | 正常那一次永遠是完整的 `build`，和正式排程同一個指令；多一段判斷 |

- **之後都一樣：** 記下 mart 的列數和 watermark → 來源壞掉的 `build` → 再查一次比較。
- **前兩種為什麼不用判斷：** `dbt run` 自己會看表在不在，不存在就整張建，存在就照增量寫法更新（輸出見同主題 2026-11-17 incremental 那則的 run 1～3）。判斷是為了少跑一趟，不是為了讓結果正確。

`run_dbt` 原本把 `"build"` 寫死，要能跑 `run` 就多收一個參數 `action`。`action` 填什麼，是寫測試的人在每次呼叫時寫上去的（`*extra` 見第 2 主題）：

```python
def run_shop(action, *extra):
    cmd = ["echo", "shop", action, "--store", "S1", *extra]
    return subprocess.run(cmd, capture_output=True, text=True)

run_shop("open")
run_shop("close", "--late")
```

```text
shop open --store S1
shop close --store S1 --late
```

#### 怎麼問「表在不在」：`to_regclass`

咖啡店例子（測試庫唯讀實跑）：

```python
for name in ["cafe.orders", "public.response"]:
    row = conn.execute("select to_regclass(%s)", (name,)).fetchone()
    found = row[0]
    print(name, "| row =", row, "| found =", found)
    if found is None:
        print("   not there: create it first, then open the shop")
    else:
        print("   already there: open the shop")
```

```text
cafe.orders | row = (None,) | found = None
   not there: create it first, then open the shop
public.response | row = ('response',) | found = response
   already there: open the shop
```

| 問的名字 | `fetchone()` |
|---|---|
| `no_such_schema.orders`（schema 不存在） | `(None,)` |
| `public.no_such_table`（表不存在） | `(None,)` |
| `public.response` | `('response',)` |
| `test_dbt.mart_station_hourly` | `('test_dbt.mart_station_hourly',)` |

- **不存在不會報錯：** schema 或表不存在都回 NULL，Python 裡是 `None`。
- **只看 `row[0] is None`，不要比名字：** `public` 在 search_path 裡，回來的名字會省略 schema。
- **不用 `FROM`：** `FROM` 是要從某張表讀資料才寫；這裡只是呼叫函式，表名是傳進去的一段文字。這種寫法固定回一列，所以 `fetchone()` 一定拿得到東西。

| 寫法 | 問的事 | `FROM` |
|---|---|---|
| `select current_database()` | 現在連哪個資料庫 | 不用 |
| `select to_regclass('cafe.orders')` | 有沒有叫這個名字的表 | 不用 |
| `select count(*) from cafe.orders` | 這張表有幾列 | 要 |

#### 為什麼不要「查了看會不會錯」

```text
first query  UndefinedTable - relation "no_such_schema.orders" does not exist
next query   InFailedSqlTransaction - current transaction is aborted, commands ignored until end of transaction block
after rollback (1,)
```

PostgreSQL 的交易裡只要有一句出錯，後面每一句都會被拒絕，直到 `rollback`。第二句只是 `select 1`，一樣失敗。

#### `%s` 的值要放成一組

| 第二個參數 | 結果 |
|---|---|
| `"public.response"` | `TypeError: query parameters should be a sequence or a mapping, got str` |
| `"public.response",`（函式呼叫結尾的逗號） | 同上 |
| `("public.response")`（只有括號） | 同上 |
| `("public.response",)` | `('response',)` |

只有最後一種是 tuple：逗號要在自己那層括號裡面。11/24 第 27 行先後遇到第一、二種。

#### 寫的時候注意

- **判斷和正常那一次放在記下「之前」的前面：** 它們造成的變動才不會算進比較。
- **查的 schema 要和 dbt 寫入的一樣：** `error_test` 寫到 `test_dbt`，測試就查 `test_dbt.mart_station_hourly`。查 `dbt.mart_station_hourly` 的話，前後兩次比的都是沒動過的表，怎麼跑都會過。副本裡故意讓失敗的 `build` 仍寫進一列，舊寫法 PASS，新寫法 FAIL（`56468 == 56469`）。
- **`run` 的結束碼也要檢查：** 16:48 的存檔裡，`run` 的結果馬上被 `build` 的結果蓋掉，等於沒檢查；`run` 失敗時要到 `build` 才看得到。改不改由 Andrew 決定。
- **`run` 只放在測試，不放進正式 DAG：** `run` 不跑測試，放在 `build` 前面，有問題的資料會先寫進 mart。
- **沒有加的檢查：** 記下「之前」時沒有確認列數大於 0。mart 如果是空的，比較會變成 `0 == 0`、`None == None`，照樣 PASS。這是照程式推的，沒有實跑。

#### 結果（11/24 16:48 的存檔，在只連得到測試庫的副本）

| 情況 | 結果 |
|---|---|
| 沒有 mart | PASS |
| 已經有 mart | PASS |
| 故意弄錯：失敗的 `build` 仍寫進一列 | FAIL：`56468 == 56469` |

核對依據：2026-11-24 實跑。副本裡的 `sources.yml` 換成修好的版本，因為當時專案的那份讀不起來；專案裡的這個測試，寫這則時還沒有實跑過。`to_regclass`、`InFailedSqlTransaction`、參數寫法只對測試庫跑唯讀查詢；`run_shop` 是獨立小例子。7 步的順序取自正式庫 14:30 的 `dbt build` log；「還沒有 mart」和「先用 dbt run 建過一次」那兩行輸出，是 15:21 的存檔在副本跑的。「第一次呼叫換成 `run`」也在副本跑過：沒有 mart 11.06 秒、已經有 mart 9.58 秒，都是 1 passed。

### 2026-11-24：新鮮度檢查的指令：每個字是什麼、怎麼找到那張表

**一句話：** `dbt source freshness --select source:youbike.response` 查 `response` 表最新一筆是多久以前，超過門檻就警告或失敗。`source freshness`、`--select`、`source:` 是 dbt 的固定字；`youbike`、`response` 是自己在 yml 取的名字，dbt 用名字找，不用指名檔案。

問題（Andrew 11/24 依序問）：新鮮度 DAG 照每月 DAG 寫，舉個例；完整的 bash 指令是什麼？`source freshness --select source:youbike.response` 逐句解釋；`source` 不是檔案，是固定的指令嗎？名字定義在 yml 裡，不用指名 yml 就找得到嗎？這條指令在幹嘛？

#### 整條指令在做什麼

```text
set -a; . <Youbike>/.env; set +a; <Youbike>/.venv-dbt/bin/dbt source freshness --select source:youbike.response --target production --project-dir <Youbike>/dbt --profiles-dir <Youbike>/dbt
```

| 這一段 | 做什麼 |
|---|---|
| `set -a; . …/.env; set +a;` | 載入連線設定，並讓後面啟動的程式（dbt）讀得到 |
| `…/.venv-dbt/bin/dbt` | 啟動 dbt |
| `source freshness --select source:youbike.response` | 查那張表最新一筆的時間，和門檻比 |
| `--target production` | 用 profiles.yml 的哪一組連線（正式庫） |
| `--project-dir`、`--profiles-dir` | 去哪裡讀專案（yml、SQL）和 profiles.yml |

和每月 DAG 只差第三段（每月是 `test --select tag:monthly`，見第 5 主題 2026-11-24 那則）。

第三段送出的 SQL（咖啡店範例的 log）：

```sql
select
  max(loaded_at) as max_loaded_at,
  now() as snapshotted_at
from "youbike_test"."demo_cafe_fresh"."orders"
```

`max(...)` 裡的欄位是 `sources.yml` 的 `loaded_at_field`。dbt 把兩個時間相減，和 `warn_after`、`error_after` 比。咖啡店範例（90 分鐘警告、3 小時失敗）用 `BashOperator` 實跑：

| 最新一筆 | dbt 印出 | task |
|---|---|---|
| 80 分鐘前 | `PASS` | success |
| 2 小時前 | `WARN` | success（結束碼 0，只有 log 看得到警告） |
| 4 小時前 | `ERROR STALE` | failed（結束碼 1） |

`set -a` 的用途（獨立小例子，`cafe.env` 裡是 `COFFEE=latte`）：

```text
## . cafe.env
bash 自己讀到 latte，它啟動的 Python 讀到 None
## set -a; . cafe.env; set +a
bash 自己讀到 latte，它啟動的 Python 讀到 latte
```

#### `source freshness --select source:youbike.response` 每個字

| 字 | 意思 | 誰決定的 |
|---|---|---|
| `source`（第一個） | 對誰做事：來源表，也就是在 yml 登記、但不是 dbt 建的表（`raw_bytes`、`response` 是擷取程式寫進去的） | dbt 固定 |
| `freshness` | 做什麼事：查最新一筆是什麼時候 | dbt 固定 |
| `--select` | 只處理後面指定的 | dbt 固定 |
| `source:`（第二個） | 怎麼找：用來源的名字找。每月 DAG 的 `tag:` 在同一個位置，是用標籤找 | dbt 固定 |
| `youbike` | 來源的名字，`sources.yml` 的 `- name: youbike` | 自己取 |
| `.response` | 那個來源底下的哪張表，`- name: response` | 自己取 |

兩個 `source` 同字不同事：第一個是做什麼，第二個是怎麼找。`source` 是指令，不是檔案；`dbt source --help` 的輸出：

```text
Usage: dbt source [OPTIONS] COMMAND [ARGS]...
Commands:
  freshness  check the current freshness of the project's sources
```

`.response` 有寫和沒寫的差別：

```text
--select source:youbike            → raw_bytes、response   （整個來源，兩張）
--select source:youbike.response   → response              （一張）
```

#### 不用指名 yml：先讀完 models 底下的 yml，再用名字找

1. `--project-dir` 告訴 dbt 專案在哪。
2. dbt 讀裡面的 `dbt_project.yml`：`model-paths: ["models"]`。
3. 把 `models/` 底下所有 `.yml`（含子資料夾）讀進來，合成一份名單，裡面有 `youbike.response`。
4. `--select source:youbike.response` 拿名字去名單裡找，和檔名、放在哪個子資料夾無關。

| yml 放哪裡 | 同一個選擇器的結果 |
|---|---|
| `models/staging/abc.yml`（只改檔名） | 找得到 |
| `models/x/y/z/abc.yml`（搬到更深） | 找得到 |
| `elsewhere/abc.yml`（`models/` 外面） | 找不到，exit 2 |

最後一種的錯誤：

```text
Model 'model.youbike.stg_youbike_snapshot' (models/staging/stg_youbike_snapshot.sql)
depends on a source named 'youbike.response' which was not found
```

staging 的 `{{source('youbike','response')}}` 是同一個機制，也只寫名字（登記簿見同主題 2026-11-10 `sources.yml` 那則）。固定的是檔案裡 `sources:` 這個字，不是檔名。

#### 為什麼一定要寫 --select

`selectors.yml` 設了預設選擇器，它選不到來源表。沒寫 `--select` 就用預設：什麼都沒查，結束碼還是 0，排程永遠是綠的。咖啡店同一個 task 實跑：

```text
最新訂單 20 分鐘前，有 --select   → PASS           → task success
最新訂單 5 小時前， 有 --select   → ERROR STALE    → task failed
最新訂單 5 小時前， 沒有 --select → Nothing to do  → task success
```

把每月 DAG 的 `test --select tag:monthly` 改成 `test --select source:monthly` 也永遠是綠的：`dbt test` 跑的是測試，不查新鮮度；`monthly` 是標籤，不是來源的名字。

```text
The selection criterion 'source:monthly' does not match any enabled nodes
Nothing to do
exit 0
```

#### 範例：咖啡店的新鮮度 DAG

複製每月 DAG，換名字（`dag_id`、`task_id`）、時間（`schedule`）、dbt 動作，其他不動：

```python
with DAG(
    dag_id="cafe_freshness_dag",
    schedule="20 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
):
    BashOperator(
        task_id="check_orders_fresh",
        bash_command=(
            f"{DBT} source freshness --select source:cafe.orders --target shop "
            f"--project-dir {P} --profiles-dir {P}"
        ),
    )
```

- 例子省略了載入 `.env` 的那段，每月 DAG 有，要留著。
- 目錄要寫完整路徑（`{youbike_root}/dbt`）：`BashOperator` 在暫存資料夾執行，實際印出的 `pwd` 是 `/private/tmp/airflowtmp…`，所以 `--project-dir dbt` 這種相對路徑找不到。

#### `count` 和 `period`：門檻怎麼寫（2026-11-24 補）

問題（Andrew 11/24 問）：`{count: 1, period: hour}` 的 `count` 是幹嘛的？

`count` 是數字，`period` 是單位，合起來是一段時間。`count` 不是資料筆數，和 SQL 的 `count(*)` 無關。

| 寫法 | 意思 |
|---|---|
| `{count: 1, period: hour}` | 1 小時 |
| `{count: 90, period: minute}` | 90 分鐘 |
| `{count: 3, period: hour}` | 3 小時 |

- `period` 只收 `minute`、`hour`、`day` 三個字。
- 專案的門檻是 1.5 小時警告、3 小時失敗（Andrew 11/24 決定），要寫成 `{count: 90, period: minute}` 和 `{count: 3, period: hour}`。

咖啡店範例實跑，`warn_after: {count: 90, period: minute}`、`error_after: {count: 3, period: hour}`：

| 最新一筆 | dbt 印出 | 結束碼 |
|---|---|---|
| 80 分鐘前 | `PASS` | 0 |
| 100 分鐘前 | `WARN` | 0 |
| 200 分鐘前 | `ERROR STALE` | 1 |

dbt 把這兩個值換成一段時間（`{count: 90, period: minute}` → `timedelta(minutes=90)` → 5400 秒），再和「最新一筆離現在多久」比。要超過才算：剛好 90 分鐘是 PASS，90.1 分鐘才是 WARN。

寫錯會怎樣（咖啡店範例實跑，只換門檻的寫法）：

| 寫法 | 結果 |
|---|---|
| `{ period: 90 minute }`（數字和單位都放進 `period`） | 讀檔就失敗，`dbt parse` 結束碼 2：`'90 minute' is not a valid TimePeriod` |
| `{count: 1.5, period: hour}` | 不報錯，1.5 被當成 1：80 分鐘前的資料就 `WARN`。1.5 小時要寫 90 分鐘 |
| `warn_after` 少寫 `count`，`error_after` 完整 | 不報錯，警告那一級永遠不觸發：100 分鐘前 `PASS`，200 分鐘前 `ERROR STALE` |
| 兩級都少寫 `count`，或都少寫 `period` | 不報錯，5 小時前的資料也只印 `Nothing to do`，結束碼 0 |

第一種會直接報錯，後三種不會；最後一種和沒寫 `--select` 一樣，什麼都沒查就成功。

核對依據：2026-11-24 實跑。咖啡店的 task 用 Airflow 的 `BashOperator` 直接執行，沒經過排程器；dbt 只連測試庫，用的 schema 跑完已刪。選到哪些表、改名、搬位置、`source:monthly` 在專案 dbt 的副本跑，用假連線、沒連資料庫。`set -a` 是獨立小例子。專案那條完整指令沒有在正式庫跑過，當時 `sources.yml` 還讀不起來。`count` 和 `period` 那節：表格裡的結果是用 `dbt parse` 和 `dbt source freshness` 在測試庫跑的，schema 跑完已刪；5400 秒和「剛好 90 分鐘」是在 Python 直接用 dbt 自己的類別（`FreshnessThreshold`）算的，不是 dbt 指令跑出來的。


### 2026-12-04：載入時間怎麼設計：YouBike、天氣、B（ingested_at、last_ingested_at、兩個版本欄）

**一句話：** 每一列資料都記著「它什麼時候被寫進資料庫」（`ingested_at`，載入時間）。下游的 incremental 模型靠它找「哪些格子要重算」：YouBike 的 mart 用「比最大值」，只重算載入時間 ≥ 上次最大值的格子；B 有 YouBike、天氣兩個來源，改成「比版本」，兩個來源的載入時間各存一欄，跟 B 上次記的一模一樣就不重算，有一個不同（或 B 還沒有這格）就重算。

問題（Andrew 12/04）：「幫我把last_ingested_at這部分的設計（weather&youbike...)詳細寫入筆記，記得要清楚，因為我非常不熟」。

#### 1. 先分清楚幾個名詞

| 名詞 | 意思 | 例子 |
|---|---|---|
| 資料本身的時間 | 這筆資料描述的是哪個時刻 | `slot_time`（YouBike 採樣時間）、`observe_time`（氣象觀測時間） |
| `ingested_at`（載入時間） | 這一列被寫進資料庫的時間 | 12/03 14:30 那輪，14:33:14 寫進測試庫 |
| `last_ingested_at` | 一格裡有好幾列時，取最晚的載入時間 | 同一站同一小時有 :00、:30 兩輪，取 :30 那輪的 |
| watermark（水位線） | 下游表記住「上次處理到哪個載入時間」，下次只拿 ≥ 它的 | `mart_station_hourly` 裡最大的 `last_ingested_at` |
| 版本 | 把載入時間當成版本號：內容一變，載入時間就跟著變 | B 的 `youbike_last_ingested_at`、`weather_ingested_at` |

為什麼看載入時間、不看資料本身的時間：補跑、重播的舊資料，資料時間很舊，載入時間卻是新的；用資料時間篩，它永遠不會被選到，而且不會報錯（見 11/17「incremental 怎麼運作、watermark 是什麼」那則）。

#### 2. 載入時間怎麼來：資料庫在寫入當下自動填

- `response` 和 `weather_observation` 的 `ingested_at` 預設值都是 `now()`（12/04 查過測試庫和正式庫）。INSERT 沒給這一欄時，資料庫自己填。
- `now()` 是**交易開始**的時間，不是 commit 的時間。同一個交易裡寫的每一列，時間都一樣。
- 所以同一輪的列，載入時間完全相同（12/04 實查）：
  - YouBike：測試庫 12/03 14:30 那輪 1,826 站，`ingested_at` 只有一個值（14:33:14.258820）；正式庫最新一輪也是 1,826 站、一個值。`src/extract/youbike.py` 第 31 行 `with psycopg.connect(dsn) as conn:` 預設不自動 commit，整輪寫完、離開 `with` 才 commit，所以整輪是同一個交易。
  - 天氣：測試庫 12/03 14:00 的觀測 876 站，一個值（14:33:17.580362）；正式庫最新的 12/04 11:00 也是 876 站、一個值。`src/extract/weather.py` 第 34 行 `with conn.transaction():` 把 876 站包在同一個交易。
- 內容會不會變、載入時間會不會跟著變：
  - YouBike：同一個 slot 寫過就不改（`youbike.py` 第 40–50 行：已經有的站內容一樣就跳過，不一樣就報錯）。一個小時的「YouBike 版本」只會在這小時多一輪（:30 那輪）或重播時變。
  - 天氣：同一站、同一個觀測時間又抓到一次時（第 44 行 `ON CONFLICT`），只有官方發布時間比較新才更新，而且更新時把 `ingested_at` 改成新的 `now()`（第 59、60 行）。發布時間沒比較新就整列不動，載入時間也不變。

#### 3. 一路往下傳：每一層的載入時間

| 層 | 檔案（行號） | 欄位 | 怎麼算 |
|---|---|---|---|
| YouBike 來源 | `response` 表 | `ingested_at` | 寫入時資料庫填 `now()` |
| staging | `stg_youbike_snapshot.sql` 第 2 行 | `ingested_at` | 原封不動帶過來 |
| intermediate | `int_station_hourly_availability.sql` 第 4 行 | `last_ingested_at` | `max(ingested_at)`：同站同小時取最晚那輪 |
| YouBike mart | `mart_station_hourly.sql` 第 7 行 | `last_ingested_at` | 帶過來；第 9–11 行拿它當 watermark |
| 天氣來源 | `weather_observation` 表 | `ingested_at` | 新的一列填 `now()`；發布時間較新時改成新的 `now()` |
| staging | `stg_weather_observation.sql` 第 4 行 | `ingested_at` | 原封不動 |
| intermediate | `int_weather_station_hourly.sql` 第 4、16、24 行 | `ingested_at` | 這格挑到的那筆觀測（第 26 行 `rn = 1`，這小時內最新一筆）的載入時間 |
| B | `mart_station_hourly_youbike_merge.sql` 第 22 行 | `youbike_last_ingested_at`、`weather_ingested_at` | 兩個來源的版本分開存 |
| B | 同檔第 32–40 行 | （增量條件） | 比版本：`not exists` |

#### 4. YouBike 這段：`mart_station_hourly` 用「比最大值」

`mart_station_hourly.sql` 第 9–11 行：只拿 `last_ingested_at` ≥ mart 裡最大值的格子來重算；第 3、4 行的 delete+insert 用站號＋小時把舊的那一列換掉。

最小例子（實跑）：S1 每 30 分鐘一輪，10:30 那輪剛寫進來；跑之前，mart 裡最大的 `last_ingested_at` 是 10:00 那輪的 10:00:06。

```sql
with response(station_id, slot_time, ingested_at) as (   -- 像 response：每輪一列；ingested_at 是那輪寫進資料庫的時間
    values ('S1', timestamptz '2026-11-30 09:00+08', timestamptz '2026-11-30 09:00:05+08'),
           ('S1', timestamptz '2026-11-30 09:30+08', timestamptz '2026-11-30 09:30:04+08'),
           ('S1', timestamptz '2026-11-30 10:00+08', timestamptz '2026-11-30 10:00:06+08'),
           ('S1', timestamptz '2026-11-30 10:30+08', timestamptz '2026-11-30 10:30:05+08')   -- 10:30 這輪剛寫進來
),
hourly as (                                               -- 像 int_station_hourly_availability 第 1–6 行：同站同小時取最晚的載入時間
    select station_id, date_trunc('hour', slot_time) as slot_hour, max(ingested_at) as last_ingested_at
    from response
    group by station_id, date_trunc('hour', slot_time)
),
mart_now(max_last_ingested_at) as (                       -- 10:30 這輪建置之前，mart 裡最大的 last_ingested_at（10:00 那輪留下的）
    values (timestamptz '2026-11-30 10:00:06+08')
)
select to_char(slot_hour, 'HH24:MI') as slot_hour,
       to_char(last_ingested_at, 'HH24:MI:SS') as last_ingested_at,
       last_ingested_at >= max_last_ingested_at as recomputed     -- 像 mart_station_hourly 第 11 行
from hourly, mart_now
order by 1;
```

```text
slot_hour | last_ingested_at | recomputed
09:00     | 09:30:04         | F    ← 比 10:00:06 舊，不重算，mart 裡那列不動
10:00     | 10:30:05         | T    ← 10:30 那輪進來，整個 10 點重算
```

- 10:00 那格本來只有 10:00 那輪；10:30 那輪進來後，最晚的載入時間變成 10:30:05，所以重算。重算時是 10:00、10:30 兩輪一起算整個小時（平均、最大、最小都要兩輪一起算）。
- 跑完後 mart 裡最大值變成 10:30:05，下一輪從這裡開始比。
- 為什麼 YouBike 用「比最大值」不會漏：只有一個 DAG 在寫，而且一次只跑一輪（`dags/youbike_realtime.py` 第 29 行 `max_active_runs=1`），每輪先載入、commit，再建 mart（第 52 行 `fetch >> build`）。下一輪的交易一定在上一輪建完之後才開始，所以新的一批載入時間一定比 mart 裡的最大值晚。
- `>=` 會讓剛好等於最大值的那批再算一次，表不會變；空表時最大值是 NULL，一列都不會進，第一次要 `--full-refresh`（都見 11/17「incremental 怎麼運作」那則的 12/03 補）。

#### 5. 天氣這段：「天氣版本」什麼時候會變

`int_weather_station_hourly` 每格挑「這小時內最新的一筆觀測」，這格的天氣版本＝那筆觀測的載入時間。會變的情況：

1. 這小時有更新的觀測進來。整點那筆同時算前後兩格（第 14 行註解），例如 12:00 那筆進來後，11:00 那格改挑 12:00 那筆，版本就變成 12:00 那筆的載入時間。
2. 同一筆觀測被官方重新發布，發布時間比較新：`weather.py` 第 59、60 行把載入時間改成新的 `now()`。
3. 再抓到一模一樣的發布：不更新，版本不變。

#### 6. B 為什麼不能沿用「比最大值」

B 有兩個來源、兩個排程：YouBike 由 `youbike_realtime_dag` 每 :00、:30 抓並建 `mart_station_hourly`；照 12/03 20:13 的決定，天氣由 `dags/youbike_weather.py` 每小時 :20 抓，接著建 B。兩個 DAG 各寫各的，「新的一批載入時間一定比較晚」這件事就不成立了。

改過的經過：

| 時間 | B 怎麼找要重算的格子 | 問題 |
|---|---|---|
| 12/02 決定 ③ | 存一欄 `last_ingested_at = greatest(兩個載入時間)`，≥ B 裡的最大值 | 晚 commit 的那批會被永遠跳過（見下表） |
| 12/03 17:25 | 同上，但往前多抓 1 小時（≥ 最大值 − 1 小時） | 只補得到 1 小時內的；Andrew：「-1h這方法留有很大的錯誤空間」 |
| 12/03 23:15 | Andrew「改成此版本」：兩個載入時間分開存，用 `not exists` 比 | 現在的做法 |
| 12/04 11:45 | Andrew 刪掉 `greatest` 那欄 | 只剩兩個版本欄 |

晚 commit 為什麼會被跳過（示意，沒有實跑）：

| 時間 | 發生什麼 |
|---|---|
| 11:19:50 | 某一批（例如重試拖到 :20 前後的 YouBike）開始寫入。`now()` 是交易開始的時間，這批的載入時間就定為 11:19:50 |
| 11:20:05 | 另一批寫入並 commit，載入時間 11:20:05 |
| 11:20:30 | B 建置：看得到 11:20:05 那批，看不到 11:19:50 那批（還沒 commit，別的連線看不到）。B 裡的最大值變成 11:20:05 |
| 11:20:40 | 11:19:50 那批 commit |
| 下一輪 | 比最大值：11:19:50 < 11:20:05，永遠不會被選到。比版本：跟 B 記的不同，照樣重算 |

#### 7. B 現在怎麼做：比版本（not exists）

B 第 32–40 行（12/04 11:49 的存檔）：merge 算出來的每一格，到 B 自己現在那張表（`{{this}}`）找「站號、小時、YouBike 版本、天氣版本」四個都一樣的列：

- **找得到：** 這格跟上次算的時候用的是同一批資料，不輸出、不重算。
- **找不到：** B 還沒有這格，或兩個版本至少有一個變了，就輸出；第 4、5 行的 delete+insert 用站號＋小時把舊的那列換掉。

三個重點：

- **比的是「一不一樣」，不是「誰比較新」：** 晚 commit 的那批不管時間多早，只要跟 B 記的版本不同，就會被重算。
- **兩個版本要分開存：** 只存一欄 `greatest` 的話，YouBike 版本變了、但天氣版本比它新時，`greatest` 前後一樣，會漏（下面例子的 c）。
- **一定要比站號：** 同一輪的站版本全部一樣（第 2 節），只比小時和版本的話，別站同一小時的列會擋到這一站（下面例子的 d）。

另外，B 是空表時 `not exists` 一列都找不到，全部輸出；不會像比最大值那樣，遇到空表就一列都不進。

最小例子（實跑）：B 上次跑完有 4 列，這次 merge 算出 5 格，用四種寫法看各挑出哪幾格。正確答案是 b、c、d；a、e 沒變，不用重算。

```sql
with b_now(station_id, slot_hour, youbike_last_ingested_at, weather_ingested_at) as (   -- 像 {{this}}：B 上次跑完的樣子
    values ('S1', time '08:00', time '08:30', time '09:20'),
           ('S1', time '09:00', time '09:30', time '10:20'),
           ('S1', time '10:00', time '10:00', time '10:20'),
           ('S2', time '11:00', time '11:00', time '11:20')
),
merge(case_no, station_id, slot_hour, youbike_last_ingested_at, weather_ingested_at) as (   -- 像 B 的 merge：這次重新算出來的
    values ('a', 'S1', time '08:00', time '08:30', time '09:20'),   -- 兩個版本都沒變
           ('b', 'S1', time '09:00', time '09:30', time '11:19'),   -- 天氣版本變了，但新版本比 B 裡最大的 11:20 早（晚 commit）
           ('c', 'S1', time '10:00', time '10:15', time '10:20'),   -- YouBike 版本變了，天氣版本比它新
           ('d', 'S1', time '11:00', time '11:00', time '11:20'),   -- B 還沒有這格；B 裡有 S2 同一小時、版本一樣的列
           ('e', 'S2', time '11:00', time '11:00', time '11:20')    -- 兩個版本都沒變
)
select m.case_no, m.station_id, to_char(m.slot_hour, 'HH24:MI') as slot_hour,
       to_char(m.youbike_last_ingested_at, 'HH24:MI') as youbike_ver,
       to_char(m.weather_ingested_at, 'HH24:MI') as weather_ver,
       -- 方法 1：比最大值（12/02 的做法：一欄 greatest，>= B 裡最大的）
       greatest(m.youbike_last_ingested_at, m.weather_ingested_at)
           >= (select max(greatest(t.youbike_last_ingested_at, t.weather_ingested_at)) from b_now t) as m1_max,
       -- 方法 2：比版本，但只存一欄 greatest
       not exists (select 1 from b_now t
                   where t.station_id = m.station_id and t.slot_hour = m.slot_hour
                     and greatest(t.youbike_last_ingested_at, t.weather_ingested_at)
                       = greatest(m.youbike_last_ingested_at, m.weather_ingested_at)) as m2_one_col,
       -- 方法 3：比兩個版本，但漏比 station_id
       not exists (select 1 from b_now t
                   where t.slot_hour = m.slot_hour
                     and t.youbike_last_ingested_at = m.youbike_last_ingested_at
                     and t.weather_ingested_at = m.weather_ingested_at) as m3_no_station,
       -- 方法 4：B 現在的寫法（站、小時、兩個版本都比）
       not exists (select 1 from b_now t
                   where t.station_id = m.station_id and t.slot_hour = m.slot_hour
                     and t.youbike_last_ingested_at = m.youbike_last_ingested_at
                     and t.weather_ingested_at = m.weather_ingested_at) as m4_b_now
from merge m
order by m.case_no;
```

輸出（✓＝這次會重算）：

| 格 | 情況 | 方法 1 比最大值 | 方法 2 只存一欄 greatest | 方法 3 漏比站號 | 方法 4 B 現在 |
|---|---|---|---|---|---|
| a | 兩個版本都沒變 | ✗ | ✗ | ✗ | ✗ |
| b | 天氣版本變了，但比 B 裡最大的 11:20 早 | ✗ 漏 | ✓ | ✓ | ✓ |
| c | YouBike 版本變了，天氣版本比它新 | ✗ 漏 | ✗ 漏 | ✓ | ✓ |
| d | B 還沒有這格（B 裡有 S2 同一小時、版本一樣） | ✓ | ✓ | ✗ 漏 | ✓ |
| e | 兩個版本都沒變（S2） | ✓（多算一次，結果一樣） | ✗ | ✗ | ✗ |

只有方法 4 剛好挑出 b、c、d。C 的 test（二）`new_or_changed_versions_reprocessed`（第 55 行起）用的也是這幾種情況。

**正式庫上線第一輪（12/04 13:20）：** B 寫入 3,652 列：12:00 那小時改用 13:00 的觀測（天氣版本變了），重算 1,826 列；13:00 新增 1,826 列。天氣版本是 13:20 以後的列剛好這 3,652 列，其他小時沒被重寫。17:23 那輪也是 3,652 列，之後 B 47,476 列和獨立查詢兩邊差集 0。

#### 8. 代價與限制

- **每輪都整個重算：** B 第 7–18 行的 CTE 沒有時間條件，每輪先把整個 join 算一遍，再對 B 整張表做一次 anti-join（`not exists`）。資料越多越慢，要少讀得等 D54 的索引。
- **版本只追資料、不追算法：** 改了 B 或上游的算法（例如 mapping 的條件），兩個版本都不會變，B 不會自己重算，要另外 `--full-refresh`。
- **mapping 換到別的氣象站時，不一定會重算：** 同一次抓取的 876 站載入時間一樣（第 2 節），新配到的站那格挑到的觀測如果來自同一次抓取，天氣版本跟原本相同，B 不知道換了站；挑到另一次抓取的觀測時才會重算。
- **NULL 比不出相等：** `=` 遇到 NULL 不成立，哪個版本是 NULL，那格每輪都會被當成「變了」重算。目前兩個版本都不會是 NULL：正式庫兩張來源表的 `ingested_at` 都是 NOT NULL；測試庫 `response` 這一欄允許 NULL（9/29 決定：在那之前寫進來的舊資料留 NULL），那些小時沒有天氣，不會進 B。
- **B 的欄位改了要 `--full-refresh`：** dbt 增量是照表現在的欄位插入，舊表還留著被拿掉的欄位（例如 12/04 拿掉的 `last_ingested_at`）就會失敗（12/04 11:47 那次檢查的提醒）。

#### 9. 面試會怎麼問

- **incremental 模型怎麼找要重算的列？** watermark（比最大值）只讀新的，便宜，但前提是「新的一定比較晚」；比版本（change detection：anti-join 或比 hash）不怕晚到、晚 commit，代價是每次要跟整張表比。
- **watermark 為什麼用寫入時間，不用事件時間？** 事件時間舊的資料可能很晚才寫進來（補跑、重播），用事件時間篩會永遠漏掉它。
- **兩個來源、兩個排程寫同一張下游表，watermark 會出什麼問題？** 交易開始比 commit 早，晚 commit 那批的時間可能比 watermark 舊而被跳過。解法有三種：往前多抓一段（要猜多長）、只讓一個流程寫、改成比版本。

核對依據：
- 第 2 節的預設值與「同一輪一個載入時間」：2026-12-04 在測試庫、正式庫唯讀查詢。
- 第 4、7 節的例子：2026-12-04 在測試庫用 `VALUES` 實跑（唯讀，不讀寫任何表）。
- 第 6 節的晚 commit 時間表：示意，沒有實跑。
- 改過的經過與限制：來自 `docs/platform_spec.md` 12/02–12/04 的紀錄。
- 行號：B 是 12/04 11:49 的存檔，C 是 12/04 11:12 的存檔，其他檔照 12/04 當時的版本。本筆記不增加驗收完成數。

### 2026-12-04：yml 的 `description`：替 model 和欄位寫白話說明（B 的 yml）

起因：D27 驗收要「不把 nearest 當精確站點天氣」，所以 B 的 yml（`dbt/models/marts/mart_station_hourly_youbike_merge.yml`）要寫說明。Andrew 12/04 請助理整份代寫，看完說「太饒口，你descrption用白話文一點寫」，17:33 換成現在的白話版；同時要求把這個用法補進筆記。

#### 1. description 是什麼

- 寫給「用資料的人」看的說明，放在 model 的 yml 裡：
  - `models:` 底下的 `- name:` 對到 model 的檔名（不含 `.sql`）。
  - 同一層的 `description:` 是整張表的說明。
  - `columns:` 底下每個 `- name:` 對到一個欄位，它的 `description:` 是那一欄的說明。
- dbt 解析專案時把它讀進 `target/manifest.json`；`dbt docs generate` 產生的文件網站、之後接 BI 時看到的說明，都從這裡來。
- 它**不會改變 SQL 跑出來的結果，也不檢查任何東西**。檢查是 contract、data test、unit test 的工作（見本節 11/12「dbt 的 yml 怎麼對上 SQL、檢查在哪一層發生」那則）。
- 想讓資料庫裡也看得到，可以設 `persist_docs`，把說明寫成資料庫的註解（這個專案還沒用）。

#### 2. B 現在的寫法（第 1–8 行）

```yaml
models:
  - name: mart_station_hourly_youbike_merge
    description: "每個 YouBike 站、每小時一筆，加上附近的天氣。天氣是 20 公里內最近的氣象站量的，不是站點本身的天氣。沒配到氣象站、或那小時沒有天氣，就不會有這筆。"
    columns:
      - name: weather_station_id
        description: "用的是哪個氣象站：離站點最近、20 公里內的那一站。"
      - name: observe_time
        description: "這筆天氣是幾點量的。例：8 點這筆（8 點到 9 點）用 9 點量的天氣；9 點的資料還沒進來前，先暫時用 8 點的，進來後就換成 9 點的。"
```

- 第 3 行：整張表的說明。
- 第 5–8 行：兩個欄位的說明。12/04 17:39 Andrew 自己刪掉 `rainfall_daily_cumulative`、`youbike_last_ingested_at`、`weather_ingested_at` 三欄的說明，`weather_station_id` 只留第一句；同一分鐘助理照 Andrew「observe_time 寫得更白話一點，還是不太好懂」，把 `observe_time` 改成用 8 點、9 點舉例。

#### 3. 哪些欄位要寫

只寫「**看名字會誤解、或意思跟上游不一樣**」的欄位。名字就說清楚、意思跟上游一樣的欄位不寫，寫了只是把名字再講一遍。

| 欄位 | 不寫會被誤解成 | 實際意思（12/04 查過的證據） |
|---|---|---|
| `weather_station_id` | 這個 YouBike 站自己的氣象站 | 那小時結束時，站點座標 20 km 內最近的氣象站；D27 的「不把 nearest 當精確站點天氣」要寫的就是這欄。 |
| `observe_time` | 跟 `slot_hour` 同一個時間 | slot_hour＋1 小時；正式庫 B 裡定案的小時全部差 1 小時，只有最新那小時差 0。 |
| `rainfall_daily_cumulative` | 這一小時的雨量，可以加總 | 當天累積到那個時間的雨量；`weather_observation` 裡有一站 22:00、23:00、00:00 都是 1.5，01:00 歸 0，00:00 那筆是前一天的總量。 |
| `youbike_last_ingested_at`、`weather_ingested_at` | 觀測時間或資料時間 | 增量用的版本（存進資料庫的時間），不是業務時間。 |

沒寫的：`station_id`、`slot_hour`、六個車數欄原樣來自 `mart_station_hourly`；`temperature`、`humidity`、`wind_speed`、`pressure`、`rainfall_code` 原樣來自 `weather_observation`。業界的 dbt 文件也一樣：在意思被改變或容易誤解的那一層寫，沿用的欄位寫在上游一次就好。（表中後兩列的說明，12/04 17:39 Andrew 已從 B 的 yml 拿掉，見第 2 小節。）

#### 4. 寫的時候要注意

- **白話加例子：** 「8 點這筆（8 點到 9 點）用 9 點量的天氣」比「第 H 小時用 H+1:00 的觀測」好懂（12/04 Andrew：「太饒口」「還是不太好懂」）。
- **字串用雙引號包起來**，裡面有冒號（例如 9:00）也沒關係；太長想分行可以用 `>`，幾行會接成一段（見下面範例）。
- **`name` 要跟真的欄位名一樣：** 沒有 contract 時，寫錯名字 dbt 不會報錯，也不會警告，說明就掛在一個不存在的欄位上。12/04 在副本實跑：yml 多列一個 SQL 沒有的 `not_in_the_sql`，`dbt parse` 照樣成功，manifest 裡多出這個欄位。
- **要 dbt 檢查欄位名稱和型別，要加 contract**（像 `mart_station_hourly.yml` 第 4–7 行）；B 這次不加，12/04 決定等 D56 Metabase 指標字典再定。
- **yml 是整個 dbt 專案一起解析的：** 任何一個 yml 寫壞（例如 `- name:` 後面空著、縮排錯），三個 DAG 的 dbt 都會停。所以 `dbt/` 的存檔要避開正式排程讀檔的時間（:00、:30，以及 :20、:23、:50 前後 3 分鐘）。
- **兩個人改同一個檔：** 編輯器沒重新載入就存檔，會把對方的修改蓋掉；12/04 17:15 就這樣蓋掉了 17:14 寫進去的 `observe_time`。改之前先重新載入。

#### 5. 範例（實跑，不同情境）

貨車×小時接最近的路況感測器，放在助理 scratchpad 的 dbt 副本裡（`models/examples/mart_van_hourly_traffic.yml`），不在專案裡：

```yaml
models:
  - name: mart_van_hourly_traffic
    description: >
      One row per van per hour. Traffic comes from the nearest road sensor within 5 km
      of the van's depot, not from the road the van actually drove on.
      Row H uses the sensor reading taken at H+1:00, so the newest hour is provisional
      until the next reading is loaded (about 20 minutes past each hour).
    meta:
      grain: "van_id, slot_hour"
    columns:
      - name: sensor_id
        description: "Nearest road sensor within 5 km of the depot (not the van's own route)."
```

`dbt ls --select mart_van_hourly_traffic --output json --output-keys "name description meta"` 的輸出（節錄）：

```text
{"name": "mart_van_hourly_traffic", "description": "One row per van per hour. Traffic comes from the nearest road sensor within 5 km of the van's depot, ... (about 20 minutes past each hour).\n", "meta": {"grain": "van_id, slot_hour"}}
```

`>` 把四行接成一段（最後多一個換行）；`meta` 放給程式讀的東西（例如 grain），人看的意思還是寫在 `description`。

#### 6. 面試會怎麼問

- 你的 dbt 專案怎麼做資料字典？哪些欄位會寫說明，為什麼？
- `description`、contract、test 差在哪？哪一個會擋下錯的資料？
- 欄位說明怎麼讓用資料的人看到？（`dbt docs`；`persist_docs` 寫成資料庫的註解）

## 8. SQL：window function

### 主題重點

- `lead(欄位) over (partition by 分組欄 order by 排序欄)`：在同一組裡照排序找「下一列」，把下一列這個欄位的值放到這一列的新欄位；沒有下一列就是 NULL，下一列本身不會被改。YouBike 用它算 mapping 的 `end_time`（有效期終點）：同一站下一組座標的起點。
- `row_number() over (partition by 分組欄 order by 排序欄 desc)` ＋ 外面 `where rn = 1`：每組由新到舊編號，只留第 1 筆（最新的）。第 4 步模型用它讓每站每小時只留最新的觀測（見第 9 節）。

### 2026-12-01：`lead()`：把同一組下一列的值，放到這一列

**一句話：** `lead(valid_from) over (partition by drink order by valid_from) as valid_to`：同一種飲料裡照 `valid_from` 排好，把下一列的 `valid_from` 放到這一列的 `valid_to`；後面沒有下一列，`lead` 自己回傳 NULL。

問題（Andrew 12/01 依序問）：`effective_to` 要給什麼？NULL？從 query 新增欄位，不是要先有內容才能新增嗎？`lead` 是去抓下一欄的開始時間，放回自己這一欄的結束時間嗎？

#### 1. 寫法拆開看

| 部分 | 意思 |
|---|---|
| `lead(valid_from)` | 要抓哪一欄的值 |
| `over (...)` | 在什麼範圍裡、照什麼順序找「下一列」 |
| `partition by drink` | 同一組的列放在一起，只在組內找，不會抓到別組的值 |
| `order by valid_from` | 組內照這欄排，排在後面的那列就是「下一列」 |
| `as valid_to` | 抓到的值放在這個新欄位 |

#### 2. 最小例子（飲料調價，實跑）

```sql
with price_change(drink, valid_from, price) as (
    values ('latte', timestamptz '2026-01-01 00:00+08', 120),
           ('latte', timestamptz '2026-03-01 00:00+08', 130),
           ('tea',   timestamptz '2026-01-01 00:00+08', 50)
)
select drink, price, valid_from,
       lead(valid_from) over (partition by drink order by valid_from) as valid_to
from price_change
order by drink, valid_from;
```

```text
latte | 120 | 2026-01-01 00:00+08 | 2026-03-01 00:00+08   ← 拿下一列的 valid_from
latte | 130 | 2026-03-01 00:00+08 | NULL                  ← 後面沒有下一列
tea   |  50 | 2026-01-01 00:00+08 | NULL                  ← 只在 tea 這組裡找，不會拿到 latte 的值
```

#### 3. 幾個細節

- 抓的是「下一列」（row），不是下一欄（column）。下一列本身不會被改，只是被讀。
- 沒有下一列就是 NULL，這是 `lead` 自己給的，不用另外處理。用在有效期上，NULL 的意思是「到現在還在用」。
- 欄位不用先建、也不用先有內容：dbt 模型就是一句 `select`，寫「算式 `as` 欄位名」，這一欄就出現了，每一列的值由算式算出來。跟 `int_station_hourly_availability.sql` 第 2 行的 `min(available_rent_bikes) as min_rent_bikes` 是同一回事：來源表沒有 `min_rent_bikes`，是那行算式造出來的。
- 要對 `min()` 算出來的值做 `lead`，先把 `group by` 那段寫成一個 CTE，下一段再用 `lead`。

#### 4. 用在 YouBike（任務 7 第 3 步）

`int_station_weather_mapping` 的 `effective_to` = 同一站下一組座標的 `effective_from`。以 500104111 為例：

| 座標 | `effective_from`（`min(slot_time)`） | `effective_to`（`lead` 抓下一列的起點） |
|---|---|---|
| 舊（25.09013, 121.52054） | 10/05 22:15 | 10/21 16:00 |
| 新（25.090293…, 121.520365…） | 10/21 16:00 | NULL（還在用） |

- `partition by station_id`：只在同一站裡找下一列；`order by effective_from`：起點早的排前面。
- 不用 `max(slot_time)` 當結束：舊座標最後一次出現是 10/21 15:30，用它的話兩段之間會空出一段，不屬於任何一版；500106123 新舊座標之間沒資料的時段約 27 小時（10/07 11:45～10/08 14:30）。用下一組的起點，前後剛好接上。
- 某個 `slot_time` 屬於「`effective_from` ≤ slot_time < `effective_to`」的那一版（`effective_to` 是 NULL 就只看前半）。這個比對是第 5 步 join 時寫在 `on` 後面。
- 12/01 定案：模型輸出的欄位名是 `start_time`、`end_time`（就是上面說的 `effective_from`、`effective_to`，Andrew 照自己的命名改），`mapping_version` 拿掉了：判斷某個小時用哪一版靠起訖時間就夠，站號＋`start_time` 也已經分得出每一版。

核對依據：飲料例子 2026-11-30 在測試庫用 `VALUES` 實跑（唯讀，不讀寫任何表）；500104111、500106123 的時間來自 2026-12-01 和 2026-11-30 正式庫的唯讀查詢（500104111 舊座標 10/05 22:15～10/21 15:30、新座標 10/21 16:00 起）。

## 9. SQL：join 與時間對齊

### 主題重點

- cross join：兩份清單每一列都互相配對，不比對任何條件，用來「開格子」。第 4 步用「氣象站 × 小時」開出每站每小時一格。
- 時間骨架（time spine）：先用 `generate_series` 列出完整的時間，再把資料 left join 上去；沒資料的時間會留一列 NULL，看得出缺，不會整列消失。dbt_utils 的 `date_spine` 就是做這件事。
- join 是一組一組比對：拿左邊一列跟右邊每一列比，條件成立才配在一起。清單的整體範圍（最早到最晚）只決定有哪些格子，不決定每筆資料放進哪一格；那要靠 `on` 後面的條件。
- left join 的條件放 `on`：只決定右邊哪些列可以接進來，左邊每一列一定留著（接不到就 NULL）。放 `where`：不符合的整列刪掉。
- 一對多兩個方向都會有：一格可以接到好幾筆，一筆也可以接進好幾格。要每格一列，就用 `row_number()` 由新到舊編號、外面留 `rn = 1`。
- as-of join：取某個時間點以前最新的一筆，最多往前找多久（容忍值）。pandas 的 `merge_asof`（`direction='backward'`、`tolerance`）是同一個概念。容忍值是取捨：小一點資料比較新，但容易 NULL；大一點比較少 NULL，但可能拿到太舊的。
- `distinct` 管整列：選出來的欄位全部一樣才算重複。PostgreSQL 的 `distinct on (欄)` 每個值只留一列，其他列丟掉。
- 有效期表（SCD2）怎麼接：同一個 key 會有好幾版，每版 `[start_time, end_time)`；只比 key 會把每一版都接上（一對多）。要照時間挑一版：某一刻 t 用 `start_time <= t < end_time`；一整個小時取「小時結束前最後一刻」，寫成 `start_time < slot_hour＋1 小時 ≤ end_time`（`end_time` 是 NULL 當作還在用）。第 5 步 B 第 25、26 行就是這個（見 12/03 那則）。

### 2026-12-02：第 4 步 `int_weather_station_hourly`：每站每小時一格，接這一小時內最新的觀測

**一句話：** 先用 cross join 開出「氣象站 × 小時」的格子，每格 left join 同一站、這一小時內（slot_hour 到小時結束，兩端都算）的觀測，再用 `row_number()` 由新到舊編號，只留第 1 筆。

問題（Andrew 12/02 在分出來的 session 依序問）：obs_hourly 在做什麼？hourly 沒有站號，怎麼知道是哪一站？hourly 的用處是？cross join 之後資料都一樣嗎？輸出還要符合 left join 條件嗎？時間範圍為什麼是往前 30 分到往後 60 分、90 分鐘怎麼來的？時間條件能不能拿掉？obs 加 distinct 能不能取代 distinct_stations？left join 能不能拆到下一個 CTE？

#### 1. 模型的四個 CTE（12/02 15:04 的版本）

| CTE（行號） | 做什麼 | 輸出欄位 |
|---|---|---|
| `hourly`（第 7–12 行） | 最早到最晚觀測的整點，每小時一列。所有站共用，所以不帶站號 | `slot_hour` |
| `distinct_stations`（第 13–17 行） | 觀測裡出現過的氣象站，不重複 | `weather_station_id` |
| `stations_X_hourly`（第 18–22 行） | 上面兩份 cross join：每站每小時一格 | `weather_station_id`、`slot_hour` |
| `obs_hourly`（第 23–32 行） | 每格 left join 同一站、這一小時內的觀測（第 29–31 行），第 26 行由新到舊編號 | 加上觀測欄位、`rn` |

最後第 36 行 `where rn = 1`：每格只留最新那筆，變成每站每小時剛好一列。

- `hourly` 不帶站號是對的：站號從 `distinct_stations` 來，cross join 之後每一列同時有站號和小時。
- `obs` 不能拿來取代 `distinct_stations`：obs 每個站有幾筆觀測就出現幾次（測試庫 1,752 列、876 站，每站 2 次）。直接拿 obs 當 cross join 左邊，格子會重複；最後 `rn = 1` 會把重複的收掉，所以結果剛好還是對的，但中間列數乘上每站的觀測筆數（例子裡 join 後 5 列變 15 列，真實資料一個月約 720 倍）。
- 加 `distinct` 也沒用：`select distinct 站號, 觀測時間, ...` 管的是整列，每筆觀測時間都不同，一筆都不會少（見第 5 小節）。
- 不想多一個 CTE，可以寫成 `from (select distinct weather_station_id from obs) s`。PostgreSQL 12 以後只用到一次的 CTE 會併進主查詢，兩種寫法執行起來一樣；寫成 CTE 是為了好讀。
- left join 拆到下一個 CTE（Andrew 12/02 14:37 拆出 `stations_X_hourly`）時，`on` 的條件要跟著 left join 一起搬，`row_number()` 要放在 left join 那個 CTE 或更後面（排序用的觀測時間要 join 完才有）。

#### 2. 一格一格比對（實跑）

站 0 有 09:00、10:00 兩筆，站 1 只有 09:00 一筆。下面是 left join 之後、還沒留 `rn = 1` 之前：

```sql
with obs(weather_station_id, observe_time) as (
    values ('0', timestamptz '2026-12-01 09:00+08'),
           ('0', timestamptz '2026-12-01 10:00+08'),
           ('1', timestamptz '2026-12-01 09:00+08')
),
hourly as (
    select generate_series(date_trunc('hour', min(observe_time), 'UTC'),
        date_trunc('hour', max(observe_time), 'UTC'), interval '1 hour') as slot_hour
    from obs
),
distinct_stations as (
    select distinct weather_station_id from obs
),
station_hours as (                     -- 就是模型裡的 stations_X_hourly
    select s.weather_station_id, h.slot_hour
    from distinct_stations s
    cross join hourly h
)
select c.weather_station_id as c_station, c.slot_hour as c_slot_hour,
       o.weather_station_id as o_station, o.observe_time as o_time,
       row_number() over (partition by c.weather_station_id, c.slot_hour order by o.observe_time desc) as rn
from station_hours c
left join obs o
    on o.weather_station_id = c.weather_station_id
    and o.observe_time >= c.slot_hour
    and o.observe_time <= c.slot_hour + interval '1 hour'
order by c.weather_station_id, c.slot_hour, rn;
```

```text
c_station | c_slot_hour | o_station | o_time | rn
0         | 09:00       | 0         | 10:00  | 1    ← 一格接到兩筆，10:00 比較新
0         | 09:00       | 0         | 09:00  | 2
0         | 10:00       | 0         | 10:00  | 1    ← 站 0 的 10:00 同時接進兩格
1         | 09:00       | 1         | 09:00  | 1    ← 站 1 的 09:00 不會接進站 0 的格子
1         | 10:00       | NULL      | NULL   | 1    ← 接不到也留一列
```

- 第 29 行比站號、第 30–31 行比時間，比的都是「這一格」的站號和 slot_hour。站 1 的 09:00 時間也在 09:00～10:00 之間，但站號不是 0，不會接進 (0, 09:00)。
- `hourly` 的範圍（第 9–10 行）只決定有哪些小時。把第 30–31 行拿掉，每格都會接到這站的全部觀測，第 26 行再挑最新的，每個小時都拿到這站最後一筆：X1 在 09:00～13:00 每小時一筆的例子，5 個小時全是 13:00。
- 資料庫還是會拿每一組「格子 × 觀測」去比，只是條件不成立的組合不會出現在結果裡。

#### 3. left join 的條件放 `on` 還是 `where`（實跑）

```sql
with customers(cid) as (values ('C1'), ('C2')),
     orders(cid, amount) as (values ('C1', 500), ('C2', 50))
select c.cid, o.amount
from customers c
left join orders o
    on o.cid = c.cid
    and o.amount >= 100        -- 條件放 on
order by c.cid;
```

```text
C1 | 500
C2 | NULL      ← 訂單不符合，但 C2 這列還在
```

把 `and o.amount >= 100` 改成寫在 `where o.amount >= 100`：

```text
C1 | 500       ← C2 整列不見
```

模型的時間條件寫在 `on`（第 30–31 行），接不到觀測的格子（例如 C0A001 10:00，unit test expect 第 21 行）才會留下來；寫在 `where` 這格會消失。

#### 4. 時間骨架：缺的時間留一列 NULL（實跑）

```sql
with sales(d, amount) as (
    values (date '2026-01-05', 100),
           (date '2026-01-07', 300)
),
days as (
    select generate_series(min(d), max(d), interval '1 day')::date as d
    from sales
)
select x.d, s.amount
from days x
left join sales s on s.d = x.d
order by x.d;
```

```text
2026-01-05 | 100
2026-01-06 | NULL     ← 沒營業的那天也留一列
2026-01-07 | 300
```

直接 `select d, amount from sales` 只有 01-05、01-07 兩列，看不出 01-06 缺了。`days` 就是模型的 `hourly`。小時如果直接從觀測取（每筆觀測取自己的整點），C0A001 就只有 09:00 一列，10:00 那列不會出現。

#### 5. `distinct` 管整列（實跑）

```sql
with orders(customer_id, order_time, amount) as (
    values ('C1', '09:00', 100),
           ('C1', '10:00', 200),
           ('C2', '09:00', 50)
)
select distinct customer_id, order_time, amount from orders order by 1, 2;
```

```text
C1 | 09:00 | 100
C1 | 10:00 | 200     ← C1 還是兩列：order_time 不同，整列就不一樣
C2 | 09:00 | 50
```

```sql
select distinct on (customer_id) customer_id, order_time, amount
from orders order by customer_id, order_time desc;
```

```text
C1 | 10:00 | 200     ← C1 只留一列，09:00 那筆被丟掉
C2 | 09:00 | 50
```

用在 obs 上：`distinct` 一筆都不會少；`distinct on (weather_station_id)` 每站只剩一筆觀測，left join 只能配到那一筆，其他小時都會變 NULL。兩種都不能取代 `distinct_stations`。

#### 6. 往回找多久：90 分鐘改成 60 分鐘

- 90 分鐘是規格第 1309 行寫的工程預設（「待 Phase 4 實測校準」），不是推導出來的。12/01 照建議改時沿用，這個數字本身沒有另外討論過。
- 每小時整點一筆的資料：小時結束那筆離小時結束 0 分、上一筆 60 分、再上一筆 120 分。所以往回 60～119 分鐘結果都一樣：缺一筆就用前一小時的，連缺兩筆就 NULL。
- 測試庫真實觀測 1,752 筆全部落在整點（11/26 19:00、20:00），60 和 90 選到的一樣。Andrew 12/02 改成 60（第 30 行 `>= c.slot_hour`）：範圍就是這一小時，不用另外解釋往前多看的 30 分鐘。第 6 步正式收資料後，要再看有沒有不在整點的觀測。
- 原本 90 分鐘時寫成 `slot_hour + interval '1 hour' - interval '90 minutes'`，跟 `slot_hour - interval '30 minutes'` 完全一樣；寫成前者只是讓「小時結束往回 90 分鐘」看得出來。

換不同往回長度跑一次（A 缺 10:00 那筆；B 連 09:00、10:00 都缺；都看 09:00 那格，小時結束是 10:00）：

```sql
with readings(station, t) as (
    values ('A', timestamp '2026-01-05 08:00'),
           ('A', timestamp '2026-01-05 09:00'),   -- A：缺 10:00
           ('B', timestamp '2026-01-05 08:00')    -- B：缺 09:00、10:00
),
cells(station, slot_hour) as (
    values ('A', timestamp '2026-01-05 09:00'),
           ('B', timestamp '2026-01-05 09:00')
),
lookbacks(minutes) as (values (30), (60), (90), (120))
select c.station, l.minutes as lookback, max(r.t) as picked   -- max 取範圍內最新的，只是為了短；模型用 row_number()
from cells c
cross join lookbacks l
left join readings r
    on r.station = c.station
    and r.t >= c.slot_hour + interval '1 hour' - l.minutes * interval '1 minute'
    and r.t <= c.slot_hour + interval '1 hour'
group by c.station, l.minutes
order by c.station, l.minutes;
```

```text
station | lookback | picked
A       | 30       | NULL     ← 小時結束那筆一缺就 NULL
A       | 60       | 09:00    ← 缺一筆，用前一小時的
A       | 90       | 09:00
A       | 120      | 09:00
B       | 30       | NULL
B       | 60       | NULL     ← 連缺兩筆就 NULL
B       | 90       | NULL
B       | 120      | 08:00    ← 往回 120 會拿到 2 小時前的
```

#### 7. 上限是小時結束；雨量是當天累積

- 上限是小時結束（第 31 行）：09:00 那格代表 09:00～10:00，10:00 的讀數才包含這一小時發生的事；小時結束之後的觀測不拿。
- 雨量欄是當天累積（`src/extract/weather_model.py` 第 27 行讀氣象署 O-A0001-001 的 `WeatherElement.Now.Precipitation`），單看一格看不出是不是這一小時下的，要跟前一小時比。要換成每小時雨量只能自己相減，但跨午夜歸零、缺測、沿用前一筆（相減得 0）、記號（數值是 NULL）都會減錯。規格第 1311 行：沒有可驗證的區間降水，就只留當天累積、不假稱小時雨量。
- 跨午夜：台北 23:00 那格會用隔天 00:00 那筆。12/04 用正式庫真資料核對：氣象署 00:00 那筆的當天累積還是前一天的總量，01:00 才歸 0，所以 23:00 那格拿到的是當天的總雨量，日期剛好對上（例子見第 7 節 12/04「yml 的 description」那則第 3 小節）。
- 天氣讀數比單車快照晚（單車 09:00 那格是 09:00、09:30 的快照，配到 10:00 的天氣）：做報表沒問題；如果拿來預測，就等於用了未來的資料，要改成快照時間以前最新的一筆。

相減會出錯的例子（手環「今日步數」也是每天從 0 開始累加，實跑）：

```sql
with steps(t, today_total) as (
    values (timestamp '2026-01-05 21:00', 8000),
           (timestamp '2026-01-05 23:00', 10000),   -- 22:00 那筆缺了
           (timestamp '2026-01-06 00:00', 0),       -- 午夜歸零
           (timestamp '2026-01-06 01:00', 0)
)
select t, today_total,
       today_total - lag(today_total) over (order by t) as diff
from steps
order by t;
```

```text
01-05 21:00 |  8000 | NULL
01-05 23:00 | 10000 |   2000    ← 其實是 21:00～23:00 兩小時
01-06 00:00 |     0 | -10000    ← 歸零造成的負數
01-06 01:00 |     0 |      0
```

#### 8. 面試會怎麼問

- LEFT JOIN 的條件放 ON 跟放 WHERE 差在哪？放 ON 保留左表每一列；放 WHERE 會把接不到的列刪掉，通常就等於變成 inner join。
- 兩個不同頻率的時間序列怎麼對齊？as-of join：取時間點以前最新的一筆，加容忍值；SQL 用範圍條件加 `row_number()`，pandas 用 `merge_asof`。
- 報表裡怎麼讓沒資料的時段看得到？time spine：先列出完整的時間，再 left join。
- 當天累積雨量、帳戶餘額這種量能不能直接沿時間 SUM？不能；要先換成區間的量，或只在同一個時間點比較。

核對依據：2026-12-02 範例都在測試庫用 `VALUES` 實跑（唯讀，不讀寫任何表）；真實觀測的筆數與分鐘分布來自同日測試庫 `public.weather_observation`、`dbt.stg_weather_observation` 的唯讀查詢；X1 拿掉時間條件、obs 當 cross join 左邊（5 列變 15 列）兩個結果也是同日實跑；模型行號是 12/02 15:04（助理代修第 27 行 CTE 名稱筆誤後）的版本。

#### 補記：16:07 改成只留接到觀測的格子（inner join）

- 12/02 16:07 Andrew 在另一個 session 問「int->mart 本身是一個過濾機制，但現在卻把垃圾也跟著帶過來了」，第 4 步改成 inner join：拿掉 `distinct_stations`、`stations_X_hourly`，`obs_hourly` 改成 `hourly join obs`，只留接到觀測的站×小時。上面第 1、4 點是 15:04 版的寫法。
- 為什麼可以：mart 的列來自 `mart_station_hourly`，第 4 步的空格子本來就不會變成 mart 的列；天氣接不到時，mart 那列照留、天氣 NULL，由第 5 步的 left join 負責。（12/02 17:15 Andrew 改成不留 NULL：第 5 步兩個 join 都用 inner join，天氣接不到的小時不放；見 12/03 那則第 1 小節。）
- 代價：缺測不再是看得到的一列，要查缺測改用 `not exists`。
- 16:38 在測試庫實跑：unit test PASS；1,752 列＝876 站×2 小時，跟另寫的獨立查詢逐欄比對，兩邊差集都是 0。

### 2026-12-03：第 5 步接 mapping：每個站點小時只接「這小時該用的那一版」（B 第 25、26 行）

**一句話：** 搬過家的站在 mapping 有好幾列（每組座標一版）。B 第 24 行只比站號，會把這站的每一版都接上；第 25、26 行用 `start_time`、`end_time` 只留「這小時最後用到的那一版」，兩行連起來是 `start_time < slot_hour＋1 小時 ≤ end_time`（`end_time` 是 NULL 當作還在用）。

問題（Andrew 12/03 依序問）：為什麼是 `start_time < slot_hour＋1h`、`end_time >= slot_hour＋1h`？start、end、slot_hour 之間的關係是？`slot_hour＋1h >= end_time > start_time` 這個設計的用意？已經用 weather_station_id 接過天氣，不就確定是這一站了？start/end 對不上，不是 mapping 那邊的問題嗎？這兩行到底是為了什麼目的寫的？

#### 1. B 第 24–27 行各做什麼（12/02 19:49 存檔的行號）

| 行 | 寫法 | 做什麼 |
|---|---|---|
| 24 | `join weather_mapping w on w.station_id = y.station_id` | 只比站號：這站在 mapping 有幾列，就接幾列 |
| 25 | `and w.start_time < y.slot_hour + interval '1 hour'` | 這一版在這小時**結束以前**就開始了 |
| 26 | `and (w.end_time is null or w.end_time >= y.slot_hour + interval '1 hour')` | 到這小時結束時，這一版還沒被換掉（NULL＝還在用） |
| 27 | `join weather_hourly w1 on w1.weather_station_id = w.weather_station_id and y.slot_hour = w1.slot_hour` | 拿**這一列** mapping 的氣象站號，去找同一小時的天氣 |

- 第 25、26 行的 `slot_hour` 是 `y.slot_hour`（YouBike 那邊）。第 27 行天氣那邊也有一個 `w1.slot_hour`，那是另一回事。
- 兩個 join 都是 inner join（12/02 17:15 Andrew：「但我不想留下null,我只想把符合條件的放上去」）：接不到 mapping 版本或天氣的小時，就不放。
- 第 25、26 行是 12/02 約 19:47 Andrew「不太懂，你幫我寫」之後由助理代寫的。

#### 2. 三個時間各是什麼

- **`y.slot_hour`**（YouBike，`mart_station_hourly`）：一列是一個站的一個小時。slot_hour 08:00 這列講的是 08:00 到 09:00 前這一格；格子結尾是 slot_hour＋1 小時。
- **`w.start_time`、`w.end_time`**（`int_station_weather_mapping`）：一列是一版對應：從 `start_time` 起，這個 YouBike 站用這個氣象站，一直用到 `end_time`。`end_time` 那一刻已經換成下一版（左閉右開 `[start_time, end_time)`）；NULL＝到現在還在用。
- slot_hour 是固定一小時的**格子**；start 到 end 是一段長短不一定的**期間**。兩邊來自不同的表，本來沒有關係，是 join 把它們配在一起。
- 為什麼一站會有好幾列：mapping 是「每組座標一版」（`int_station_weather_mapping.sql` 第 2 行註解）。`start_time` 是這組座標第一次出現的 `slot_time`，`end_time` 是同一站下一組座標的 `start_time`（第 8 節 12/01 那則用 `lead` 算的）。站一搬家（座標變了），mapping 就多一列。

#### 3. 目的：每個站點小時只接一列（最小例子，實跑）

A 站 09:00 搬家，所以 mapping 有兩列。下面是 B 第 24–26 行的寫法；拿掉第 25、26 行就是「只有第 24 行」：

```sql
with youbike(station_id, slot_hour) as (      -- YouBike：A 站兩個小時，一小時一列
    values ('A', timestamptz '2026-11-30 08:00+08'),
           ('A', timestamptz '2026-11-30 09:00+08')
),
mapping(station_id, weather_station_id, start_time, end_time) as (   -- mapping：A 站 09:00 搬家，所以有兩列
    values ('A', 'C0A001', timestamptz '2026-11-30 07:00+08', timestamptz '2026-11-30 09:00+08'),   -- 搬家前
           ('A', 'C0A002', timestamptz '2026-11-30 09:00+08', null::timestamptz)                  -- 搬家後
)
select y.station_id, to_char(y.slot_hour, 'HH24:MI') as slot_hour, w.weather_station_id
from youbike y
join mapping w on w.station_id = y.station_id          -- B 第 24 行
    and w.start_time < y.slot_hour + interval '1 hour'                             -- B 第 25 行
    and (w.end_time is null or w.end_time >= y.slot_hour + interval '1 hour')      -- B 第 26 行
order by 2, 3;
```

```text
只有第 24 行（拿掉第 25、26 行）：
A | 08:00 | C0A001
A | 08:00 | C0A002   ← 09:00 才開始用的那一版也接上
A | 09:00 | C0A001   ← 09:00 就換掉的那一版也接上
A | 09:00 | C0A002
加上第 25、26 行：
A | 08:00 | C0A001   ← 08:00～09:00 還沒搬家
A | 09:00 | C0A002   ← 09:00 已經搬了
```

沒有第 25、26 行，每個小時都會接到這站的每一版，一站一小時變好幾列。第 25、26 行就是用 start/end，把「不是這小時該用的那一列」去掉。

#### 4. 規則：挑「這小時最後用到的那一版」（12/02 決定 ②）

- 小時中間換版時，兩版都碰到這一格。例如 S1 在 08:35 從 C0A001 換成 C0A002：08:00 這格前 35 分鐘用 C0A001、後 25 分鐘用 C0A002。一列只能放一個氣象站，要挑一版；決定 ② 挑「這小時結束前最後一刻在用的那一版」。

```text
              07:00      08:00      09:00      10:00
              |          |          |          |
S1 08:00                 [==========)                slot_hour 08:00 這格
S1 09:00                            [==========)     slot_hour 09:00 這格
C0A001        [================)                     start 07:00，end 08:35
C0A002                         [==================>  start 08:35，end null（還在用）
                                   ^          ^      每格結束前的最後一刻
```

從 `^` 往上看，兩格的最後一刻都落在 C0A002 上，所以兩格都用 C0A002。實跑：只有第 24 行是 4 列；加上第 25、26 行剩 08:00、09:00 各一列，都是 C0A002。

- 推導：某一刻 t 在用的版本是 `start_time <= t < end_time`（第 8 節 12/01 那則第 4 小節）。t 取「slot_hour＋1 小時的前一瞬間」；資料庫時間的最小單位是微秒，08:00 這格就是 08:59:59.999999。
  - 已經開始：`start_time <= 08:59:59.999999`，等於 `start_time < 09:00` → 第 25 行。
  - 還沒結束：`08:59:59.999999 < end_time`，等於 `end_time >= 09:00` → 第 26 行。
  - 連起來：`start_time < slot_hour＋1 小時 ≤ end_time`，slot_hour＋1 小時夾在中間。改成跟格子結尾比，就不用寫 .999999。
- 實跑對照（500101002 的兩版：C0A001 07:00～09:00、C0A002 09:00 起）：「最後一刻在用嗎」跟第 25、26 行，每一列結果都一樣。

| slot_hour | 最後一刻 | 版本 | start_time | end_time | 最後一刻在用嗎 | 第 25、26 行 |
|---|---|---|---|---|---|---|
| 08:00 | 08:59:59.999999 | C0A001 | 07:00 | 09:00 | ✓ | ✓ |
| 08:00 | 08:59:59.999999 | C0A002 | 09:00 | null | ✗ | ✗ |
| 09:00 | 09:59:59.999999 | C0A001 | 07:00 | 09:00 | ✗ | ✗ |
| 09:00 | 09:59:59.999999 | C0A002 | 09:00 | null | ✓ | ✓ |

#### 5. 邊界：為什麼是 `<` 和 `>=`（實跑）

用 C 的 test（一）的資料（小時：C 第 23、25、26 行；mapping：C 第 29–31 行），換寫法看每個站點小時接到幾版：

| 寫法 | 500101001 08:00 | 500101002 08:00 | 500101002 09:00 |
|---|---|---|---|
| B 第 25、26 行 | 1 | 1 | 1 |
| 第 25 行改 `<=` | 1 | **2**：09:00 才開始的 C0A002 也接上 | 1 |
| 第 26 行改 `>` | 1 | **0**：09:00 結束的 C0A001 被排除 | 1 |
| 改看小時開始那一刻（`start_time <= slot_hour`，而且 `end_time` 是 NULL 或 `slot_hour < end_time`） | **0**：08:35 才有第一版 | 1 | 1 |

- `<` 不能寫 `<=`：剛好在小時結束那一刻才開始的版本屬於下一小時，這小時一刻都沒用到。
- `>=` 不能寫 `>`：剛好在小時結束那一刻結束的版本，一直用到這小時最後一刻，它就是這小時最後用到的那一版。
- inner join 下，2 是同一站同一小時兩列，0 是整列不見。

#### 6. 為什麼看小時結束、不看小時開始

- 12/02 決定 ② 時查過測試庫：1,828 站裡有 1,809 站第一次出現不在整點（1,807 站在 :35、2 站在 :30）。這種站的第一版從 :35 才開始，看小時開始那一刻還沒有任何一版，第一個小時就配不到氣象站，inner join 下整列不見（上表最後一列）；看小時結束，它已經有版本了。
- 測試庫 4 次搬遷都在整點，這種情況兩種看法結果一樣。

#### 7. 容易誤會的地方（Andrew 12/03 問過的）

- 「`slot_hour＋1h >= end_time > start_time`」：方向反了。夾在中間的是 slot_hour＋1h：`start_time < slot_hour＋1h ≤ end_time`。
- 「`start_time < slot_hour＋1h` 表示這格開始以前站就在了」：是這格**結束**以前就開始了，08:35 才出現的站也符合。
- 「這兩行是在確認這小時沒搬家」：不是。08:35 搬家的站，08:00 這格照樣留下，用的是搬家後那一版；這兩行是在好幾版裡挑一版。
- 「已經用 weather_station_id 接過天氣，不就確定是這一站了？」：weather_station_id 是從 mapping 那一列帶過來、拿去查天氣的鑰匙，不是另外拿來核對的。mapping 給幾列，第 27 行就查幾次，只要那小時有觀測就都查得到；兩版是同一個氣象站時，查到的是同一筆天氣，但還是兩列。
  - 測試庫真資料（12/03 唯讀查）：4 個站搬過家、各兩版，搬家前後的氣象站都沒變（500104031、500104111 是 C0A770，500106123 是 CAAH60，500107050 是 C0AH70）。只有第 24 行：56,592 列；加上第 25、26 行：56,468 列，跟 `mart_station_hourly` 一樣，一站一小時一列。差的 124 列是這 4 站的小時重複。
  - 搬家後換了氣象站的話（正式庫可能發生；C 的 test（一）500101002 從 C0A001 換到 C0A002 就是這種），那兩列的天氣還會不一樣。
- 「start/end 對不上，不是 mapping 那邊的問題嗎？」：不是錯。同一站有好幾列，是 mapping 刻意留下的歷史（SCD2），start/end 標每一版從什麼時候用到什麼時候。mapping 不知道別人要查哪個小時，只有 B 知道這一列的 slot_hour，所以由用的一方照時間挑一版：歷史留在表裡，用的時候照時間挑，是有效期表的標準用法。
  - 如果不想讓 B 處理時間，就要改 mapping，每站只留最新一版；代價是搬家前的小時也會用搬家後的氣象站。

#### 8. unit test 怎麼抓（C 的 test（一））

- C 第 8 行：500101001 第一版 08:35 才開始，08:00 那格仍要配到 C0A001（看小時開始那一刻會配不到）。
- C 第 10、11 行：500101002 在 09:00 整點從 C0A001 搬到 C0A002，08:00 那格要留在 C0A001（第 25 行寫成 `<=` 或第 26 行寫成 `>` 都會錯），09:00 那格要用 C0A002；只用站號接 mapping，每小時會變兩列。
- 期望 3 列在 C 第 39–41 行。第 5 小節是同樣的資料單獨跑條件，不是跑 dbt unit test。

#### 9. 面試會怎麼問

- 有效期表（SCD2，每版有 valid_from、valid_to）怎麼跟事實表 join？point-in-time join：`valid_from <= 事件時間 < valid_to`（valid_to 是 NULL 當作無限）。用左閉右開，交界那一刻只屬於一版，不會重複也不會漏。
- 事實是一段時間（例如一小時），不是一個時間點時怎麼挑版本？先定一個代表時間點（開始、結束，或佔最久的那一版），再套上面的條件。這裡取結束（最後用到的那一版），寫成 `valid_from < 區間結束 ≤ valid_to`。
- join 之後列數變多怎麼查？先查右表在 join key 上是不是唯一（例如 mapping 同一站有幾列）；一對多就要加條件挑掉多的，最後驗證粒度（一站一小時一列）。

核對依據：第 3、4、5 小節的例子 2026-12-03 在測試庫用 `VALUES` 實跑（唯讀，不讀寫任何表）；第 7 小節的列數是同日測試庫 `dbt.int_station_weather_mapping`、`dbt.mart_station_hourly` 的唯讀查詢；第 6 小節的站數來自 `docs/platform_spec.md` 12/02 決定 ② 的紀錄；B 的行號是 12/02 19:49 的存檔，C 的行號是 12/02 17:17 改寫後的版本。

## 10. SQL：寫入、key 與版本

### 主題重點

- 觀測表的鍵：「站號＋觀測時間」回答「這是哪一列」，`raw_id` 回答「這列來自哪一份 raw」；原本的流水號 `id` 跟「站號＋觀測時間」重複，拿掉。`weather` 一列對觀測表很多列，是一對多（2026-11-26）。
- `ON CONFLICT (鍵)` 決定「要寫的這一列撞到已經有的列時怎麼辦」，括號裡要剛好是主鍵或某個 UNIQUE；`excluded` 是這次想寫、被擋下來的那一列。`DO NOTHING` 跳過；`DO UPDATE SET … WHERE excluded.publish_time > 表.publish_time` 只讓比較新的蓋過去；`default now()` 只在新增時跑，更新時 `ingested_at` 要自己寫 `now()`（2026-11-26）。
- 檔案型的來源用內容的 sha256 當版本：（年度, sha256）設 UNIQUE，寫入時 `ON CONFLICT DO NOTHING`，同一份檔再抓不會多存，官方修訂就是新版本。`DO NOTHING` 沒寫進去也會用掉一個序號，id 會跳號，不能用 id 連不連號判斷有沒有漏資料（2026-12-04）。
- 原始層（raw）存官方原檔、一個 byte 都不改，抓一次一列；標準化層（`calendar_day`、`weather_observation`、`response`）存解析、驗證後的結果，一個東西一列，用 `raw_id` 指回來源。標準化層可以從 raw 重建，反過來不行（見 12/08 那則）。
- 一批寫入（例：一整份日曆）包在一個交易裡：autocommit 底下不包，每句 `INSERT` 各自存進去，出錯就留下一半；包了就全部存或全部回滾。raw 刻意不跟它包在一起，原檔先存，失敗時才能重跑（見 12/08 交易那則）。
- `source_version` 用原檔內容的 sha256，不用 `raw_id`：`raw_id` 是這筆在這個資料庫裡的編號，換資料庫、重建就會變；sha256 只跟內容有關，同一份檔到哪裡都一樣，還能跟官方原檔核對。`raw_id` 留著當接回 raw 的鑰匙、判斷誰比較新（見 12/08 source_version 那則）。
- 標準化表裡的 `raw_id` 回答「來自哪一份檔」，一份檔的每一列都帶同一個值，不能 unique；一天一列的鍵是 `local_date`，`unique` 測試放它。`calendar.id` 在 raw 表是唯一的，抄到 `calendar_day` 就會重複，是一對多（見 12/08 raw_id 那則）。
- 同一個名字只代表一個意思：`calendar_day` 的「是否放假」叫 `is_day_off`（週末也是 true），不要跟「是不是國定假日」混用；改名時一處一處看它指哪個意思，不能全部取代。後來 `dim_date` 乾脆拿掉 `is_holiday`、`holiday_name`：這個專案的計算只看放不放假（`is_workday`），週末的國定假日跟一般週末的騎乘幾乎一樣（見 12/08 is_day_off 那則第 7 小節）。
- 寫入前先用跟 DB 唯一鍵一樣的鍵（天氣的 `observation_key`：站號＋觀測時間）找同一批裡的重複：不擋的話，第二列撞到 `ON CONFLICT` 會被 `WHERE` 默默跳過；擋下來兩列都進 quarantine。整批仍包在一個交易裡，但每列再包一個 savepoint，DB 擋下單列只退那一列（2026-12-17，見第 11 節）。

### 2026-11-26：`id`、`raw_id` 和「站號＋觀測時間」：誰回答哪一列、誰回答來自哪一份；一對多

**一句話：** 觀測表裡，「站號＋觀測時間」回答「這是哪一列」，`raw_id` 回答「這列來自哪一份 raw」。原本的流水號 `id` 跟「站號＋觀測時間」重複，拿掉；`raw_id` 和 `id` 不重複，留著。`weather` 一列對觀測表很多列，是一對多。

問題（Andrew 11/26）：`id` 和 `raw_id` 是不是重複了？可以把 `raw_id` 改名 `id`、原本的 `id` 拿掉嗎？所以每一個 weather 的 id 等於一個 `raw_id`？你說一對多，但例子看起來是一對一。

#### 1. 三個東西各回答什麼

| 欄位 | 回答什麼 | 一份 raw 有幾個值 |
|---|---|---|
| 原本的流水號 `id` | 這一列是哪一列 | 876 個，每列不同 |
| 站號＋觀測時間 | 這一列是哪一列 | 876 種，每列不同 |
| `raw_id` | 這一列來自哪一份 raw | 1 個，876 列都一樣 |

前兩個回答同一件事，所以拿掉流水號 `id`，主鍵改成 `PRIMARY KEY(station_id, observe_time)`。`raw_id` 回答的是另一件事，拿掉就查不到一列是從哪一次抓來的。

#### 2. 一對多：直接看兩張表有幾列

在測試庫存兩份 raw（19 點、20 點各一份），兩張表裡面是這樣：

```text
weather（2 列）
id | 抓的時間
1  | 19:05
2  | 20:05

weather_observation（1,752 列）
raw_id | station_id | 觀測時間
1      | C0TB40     | 19:00
1      | C0SD20     | 19:00
…        （raw_id = 1 一共 876 列）
2      | C0TB40     | 20:00
…        （raw_id = 2 一共 876 列）
```

`weather` 裡 `id = 1` 只有 1 列；觀測表裡 `raw_id = 1` 有 876 列。左邊一列對右邊 876 列，所以是一對多。`raw_id` 存的就是 `weather.id` 的號碼，只是換個名字，看得出它是指回 raw。

**YouBike 一樣：** `raw_bytes` 一個 `batch_id` 是 1 列，`response` 裡同一個 `batch_id` 有 1,826 列。`raw_id` 就是氣象版的 `batch_id`。

#### 3. 為什麼不把 `raw_id` 改名成 `id`

資料庫不會擋，但名字會騙人：看到 `id` 會以為一列一個號碼，實際上 876 列共用同一個值。查詢寫成 `weather.id = weather_observation.id`，看起來像一對一，其實是一份 raw 對 876 列。Andrew 11/26 照建議：拿掉流水號 `id`，`raw_id` 名字留著。

#### 4. 例外

第 4 步「官方發布時間較新的才蓋過去」時，被更新的那列，`raw_id` 會換成較新那份的號碼。所以一份 raw 之後不一定還對到 876 列。

核對依據：2026-11-26 實跑。測試庫一個用完就收回的 schema，用 `sql/practice/weather.sql`（當天 19:3x 版）建表，把 11/24 的真實回應存兩份、各寫進 876 列查回；Python 3.9.6、psycopg（Youbike/.venv）。

### 2026-11-26：`ON CONFLICT` ＋ `excluded`：撞到已經有的列時怎麼辦

**一句話：** `ON CONFLICT (鍵)` 決定「要寫的這一列，鍵跟表裡已經有的撞到時怎麼辦」；`excluded` 是「這次想寫、被擋下來的那一列」。`DO NOTHING` 跳過；`DO UPDATE SET 欄 = excluded.欄` 用新的蓋過去；後面再加 `WHERE`，決定什麼情況才蓋。

問題（Andrew 11/26）：第 4 步「載入」的第 2、3 件看不懂，接著要把 `on conflict`＋`excluded` 的用法寫進筆記。

#### 1. 為什麼氣象需要它

同一個整點的觀測，官方大約每 10 分鐘重發一次（例如 19:08、19:18 兩份都是 19:00 的觀測）。所以同一站、同一個觀測時間，會一直被載入很多次。YouBike 的載入（`youbike.py` 第 38–50 行）是先 `SELECT` 查出已經有的列，在 Python 裡比對：一樣就跳過、不一樣就報錯。氣象改成一句 `INSERT` 就處理完。

#### 2. 每一段的意思

| 寫法 | 意思 |
|---|---|
| `INSERT INTO 表 (...) VALUES (...)` | 照常寫一列 |
| `ON CONFLICT (站號, 觀測時間)` | 如果這兩欄跟表裡某一列一樣（撞到主鍵或 UNIQUE） |
| `DO NOTHING` | 這一列就不寫，也不報錯 |
| `DO UPDATE SET 氣溫 = excluded.氣溫, ...` | 把表裡那一列，改成這次想寫的值 |
| `excluded.欄位` | 這次想寫、被擋下來的那一列的值 |
| `表名.欄位`（例如 `weather_observation.publish_time`） | 表裡原本那一列的值 |
| `WHERE excluded.publish_time > weather_observation.publish_time` | 只有這次的比較新才蓋；條件不成立就跟 `DO NOTHING` 一樣 |

`ON CONFLICT` 括號裡的欄位，一定要剛好是主鍵或某個 UNIQUE。對不上會直接報錯。

#### 3. 最小例子（書價，實跑）

```sql
create temp table book_price(isbn text, day date, price numeric, primary key (isbn, day));

insert into book_price values ('A', '2026-01-02', 100)
on conflict (isbn, day) do nothing;

insert into book_price values ('A', '2026-01-02', 120)
on conflict (isbn, day) do update set price = excluded.price
where book_price.price is distinct from excluded.price;
```

```text
第一次寫                    → rowcount 1，表裡 100
同樣再寫一次（do nothing）   → rowcount 0，表裡 100
價格變 120（do nothing）     → rowcount 0，表裡還是 100
價格變 120（do update）      → rowcount 1，表裡變 120
價格沒變（do update＋where） → rowcount 0，沒有動
```

**只讓比較新的蓋過去**（一個 isbn 一列，多一欄公告時間）：

```sql
insert into book_price values ('A', 120, '2026-01-02 11:00+08')
on conflict (isbn) do update set price = excluded.price, announced_at = excluded.announced_at
where excluded.announced_at > book_price.announced_at;
```

```text
10:00 公告 100       → rowcount 1，表裡 100
11:00 公告 120       → rowcount 1，表裡 120
重播 10:00 那份       → rowcount 0，表裡還是 120
同一份 11:00 再來     → rowcount 0，表裡還是 120
不寫 where、重播 10:00 → 表裡變回 100（舊的蓋掉新的）
```

#### 4. 兩個坑

```text
ON CONFLICT 的欄位沒有 UNIQUE／主鍵
→ there is no unique or exclusion constraint matching the ON CONFLICT specification

更新時沒寫 loaded_at → 價格變了，loaded_at 沒變
（default now() 只在新增時跑，DO UPDATE 要自己寫 loaded_at = now()）
```

#### 5. 對到氣象

以 C0TB40 19:00 那列為例（19:18 的 21.1 是假設的值）：

| 載入哪一份 | 表裡已經有這一列嗎 | 結果 | 表裡變成 |
|---|---|---|---|
| 19:08 發布 | 沒有 | 新增 | 21.3（19:08） |
| 19:18 發布 | 有，19:18 比 19:08 新 | `DO UPDATE` 蓋過去 | 21.1（19:18） |
| 19:08 那份再載一次 | 有，19:08 沒比 19:18 新 | `WHERE` 不成立，不動 | 21.1（19:18） |

氣象這句的 `ON CONFLICT` 用 `(station_id, observe_time)`，也就是 `weather_observation` 的主鍵。蓋過去時，數值、代碼、`publish_time`、`raw_id` 都換成新的，`ingested_at` 要自己寫 `now()`。

核對依據：書價例子 2026-11-24、11-26 在測試庫臨時表實跑（PostgreSQL 16.13、psycopg、Youbike/.venv）；21.3 是 11/26 19:08 那份真實回應裡 C0TB40 的氣溫，21.1 是為了說明假設的值。

#### 用內容雜湊當版本：同一份檔不重存；`DO NOTHING` 也會用掉一個 id（2026-12-04 補）

任務 8 的年度日曆是一個 CSV 檔，沒有「觀測時間」可以當鍵。可以用檔案內容的 sha256 當版本：（年度, sha256）設 UNIQUE，寫入時 `ON CONFLICT DO NOTHING`。同一份檔再抓一次不會多存；官方修訂時內容不同，就是新版本（data.gov.tw 上 114 年就有一份「1141020更新」的修訂檔，放在另一個網址）。

最小例子（實跑，學校午餐菜單檔，測試庫的暫存表）：

```python
conn.execute("create temp table menu_file (id serial primary key, school text not null, body bytea not null, "
             "body_sha256 text not null, unique (school, body_sha256))")
for label, body in [('first fetch', b'mon,rice\ntue,noodle\n'),
                    ('same file again', b'mon,rice\ntue,noodle\n'),
                    ('school revised it', b'mon,rice\ntue,dumpling\n')]:
    version = hashlib.sha256(body).hexdigest()
    row = conn.execute("insert into menu_file (school, body, body_sha256) values (%s, %s, %s) "
                       "on conflict (school, body_sha256) do nothing returning id", ('A', body, version)).fetchone()
    print(f'{label:18s} version={version[:12]}  inserted id={row[0] if row else None}')
```

```text
first fetch        version=e5c1e5509e50  inserted id=1
same file again    version=e5c1e5509e50  inserted id=None
school revised it  version=3ba762f7177b  inserted id=3
rows kept: 2
```

- 同一份檔第二次：`DO NOTHING`，`returning` 沒有回傳任何列。
- 改過的檔拿到 id 3，不是 2：序號在檢查衝突之前就取了，沒寫進去的那次也用掉一個。所以 id 會跳號，不能用 id 連不連號判斷有沒有漏資料。
- 業界常見：用 checksum 判斷檔案有沒有變（data lake 的 ingestion manifest、content-addressed storage）。

核對依據：2026-12-04 在 youbike_test 的暫存表實跑（連線結束就刪），sha256 在 Python 端算。

### 2026-12-08：raw 存原檔、`calendar_day` 存解析結果：`calendar.body` 跟 `calendar_day` 的關係

**一句話：** 內容是同一份官方日曆，但 `calendar.body` 是原檔本身（抓一次一列，一個 byte 都不改），`calendar_day` 是從它解析、驗證出來的結果（一天一列）。`calendar_day` 可以從 `body` 重建，反過來不行。

問題（Andrew 12/08）：所以 calendar 裡面的 body……其實就是 calendar_day？

#### 1. 實際長怎樣（官方 2026 檔實跑）

```text
calendar.body: one value, 6499 bytes, starts with:
   b'\xef\xbb\xbf\xe8\xa5\xbf\xe5\x85\x83...,\r\n20260101,\xe5\x9b\x9b,2,\xe9\x96\x8b...'
calendar_day: 365 rows, the first three as store_calendar_day would insert them (raw_id, local_date, is_holiday, note):
   ('<raw_id>', '2026-01-01', 'Y', '開國紀念日')
   ('<raw_id>', '2026-01-02', 'N', None)
   ('<raw_id>', '2026-01-03', 'Y', None)
```

`body` 開頭的 `\xef\xbb\xbf` 是 BOM，後面是標題列「西元日期,星期,是否放假,備註」，再來才是一天一行；`calendar_day` 是同一份內容解析後的樣子。

#### 2. 兩張表對照

| | `calendar.body` | `calendar_day` |
|---|---|---|
| 一列代表 | 抓一次的一整份檔（一年） | 一天 |
| 2026 年有幾列 | 1 列（6,499 bytes） | 365 列 |
| 內容 | 官方原檔，一個 byte 都不改：BOM、標題列、星期欄、0／2 代碼、空的備註都在 | 驗證過的值：日期、Y／N、備註（空的變 NULL）；星期只拿來核對，不存 |
| 同一年有新版本時 | 原版、修訂版各留一列（`unique(year, sha_256)` 擋掉同一版重存） | 每天只留最新版，`raw_id` 指回它來自哪一份 |
| 誰寫的 | `store_raw` | `store_calendar_day`，讀 `body` 解析出來的 |

#### 3. body 怎麼變成 calendar_day：`store_calendar_day`（`src/extract/office_calendar.py` 第 36–58 行）

1. **第 37–40 行，讀原檔：** 用 `raw_id` 讀出那一份的 `body` 和 `year`。`where id = %s` 用的是主鍵，一定只對到一列；`year` 只是順便讀出來的欄位，不是找的條件。同一年可以有好幾份（原版、修訂版），各有自己的 id，用 `store_raw` 剛回傳的 id 找，就剛好拿到剛存的那一份。
2. **第 42 行，拆成一天一個 dict：** `utf-8-sig` 解碼（去掉 BOM），`csv.DictReader` 變成 365 個 dict，鍵是「西元日期、星期、是否放假、備註」。原檔是 CSV，直接用 csv 讀；先轉成 JSON 再 `model_validate_json` 反而多一道（實測每份 1.16 ms 對 1.53 ms，結果一樣）。天氣用 `model_validate_json`，是因為氣象署的原檔本來就是 JSON。
3. **第 44 行，整份驗證：** `Office_Calendar(year=year, days=rows)`，任何一列不合格就丟例外，一列都不存。
4. **第 46–58 行，寫進 `calendar_day`：** 在一個交易裡逐列 upsert；同一天已經有資料時，只有這次的 `raw_id` 比較新（官方修訂版）才更新。

#### 4. 為什麼要分兩層

- **可以重建：** 解析規則改了、`calendar_day` 寫壞了，拿 raw 的 `body` 重跑 `store_calendar_day` 就回來。反過來不行：`calendar_day` 丟了星期欄、標題列，也只留最新版，回不去原檔。
- **修訂版有地方放：** 原版、修訂版在 raw 各留一列；`calendar_day` 每天只留最新版。
- **出錯好查：** 哪一天的值怪怪的，看 `raw_id` 就知道是哪一份原檔，可以直接打開核對。
- **三個來源同一套：**

| 來源 | 原檔（raw） | 解析後（一個東西一列） |
|---|---|---|
| YouBike | `raw_bytes.body` | `response` |
| 天氣 | `weather.body` | `weather_observation` |
| 日曆 | `calendar.body` | `calendar_day` |

#### 5. 面試會怎麼問

- 為什麼原始資料要另外存一份，不直接存解析後的表？（重建、稽核、官方修訂、解析規則會變）
- 原始層跟標準化層各自用什麼當鍵？（raw：每抓一次一個 id；標準化：一天一列，`raw_id` 記來源）
- 官方修訂了檔案，你的表怎麼更新？舊版還找得到嗎？

核對依據：`src/extract/office_calendar.py` 第 36–58 行（2026-12-08 15:49 存檔）、`sql/practice/calendar.sql` 第 1–17 行；實跑用官方 2026 CSV（6,499 bytes，下載到 scratchpad）與 `office_calendar_model.py`（12/08 15:55 函式改名後），只在記憶體裡解析，沒寫資料庫。

### 2026-12-08：整份日曆包在一個交易裡（`with conn.transaction()`）：要嘛 365 天一起存，要嘛一天都不存

**一句話：** `store_calendar_day` 的連線開著 autocommit，不包交易的話每一次 `INSERT` 都會自己馬上存進去，寫到一半出錯就留下一半；包在 `with conn.transaction():` 裡，整份一起存或一起回滾。dbt 寫 mart 的情況見第 7 節 11/23「寫到一半中斷會怎樣」那則，道理一樣。

問題（Andrew 12/08）：那為什麼是用 transaction？

#### 1. 不包交易會怎樣（實跑）

`src/extract/office_calendar.py` 第 32 行開連線時是 `psycopg.connect(dsn, autocommit=True)`：沒有交易包著，每一句 SQL 都是自己一個交易，執行完就存進去。

不同情境的例子：商店價格表寫三列，第三列的 -5 違反 `check (amount >= 0)`（測試庫的暫存表）：

```text
no transaction   -> rows left after the error: 2
with transaction -> rows left after the error: 0
365 rows: one commit per row 146 ms, one commit for all 27 ms
```

沒包交易，出錯後前兩列還留著；包了交易，三列一起回滾。

#### 2. 換成日曆會怎樣

- **不包：** 官方修訂版寫到第 200 天時斷線，前 199 天已經換成新版、後面還是舊版，`calendar_day` 變成兩個版本混在一起，dim_date 讀到的就是混過的資料，也沒有地方記錄哪幾天換了。
- **包了：** 這次的修訂整個沒寫進去，表還是完整的舊版，修好重跑一次就好。
- **讀的人：** 寫入途中別人（例如 dbt）在讀 `calendar_day`，看到的只會是「全部舊版」或「全部新版」，不會讀到半套。

#### 3. 驗證都過了，為什麼還會失敗

Pydantic（第 44 行）只檢查檔案內容。寫進資料庫時還可能：

- 斷線、逾時；
- 被表上的約束擋下，例如 `is_holiday` 只能是 Y／N、`raw_id` 要對得到 `calendar` 的某一列。

#### 4. raw 刻意不放在同一個交易裡

第 33 行 `store_raw` 先自己存進去（autocommit），第 34 行才解析、寫 `calendar_day`。解析或寫入失敗時，原檔還在，改好之後可以用它重跑；如果 raw 也包在同一個交易裡，失敗時連原檔都一起回滾，就沒得重跑。YouBike、天氣也是「raw 先存」，`src/extract/weather.py` 的 `store_weather_observation` 也是同一個寫法（`with conn.transaction():` 包住逐列寫入）。

#### 5. 順帶的好處：只 commit 一次比較快

上面實跑的 365 列：每列各 commit 一次 146 ms，全部一次 commit 27 ms。這是暫存表的數字；正式表每次 commit 還要寫交易紀錄（WAL）到 WD_BLACK，差距通常更大。

#### 6. 面試會怎麼問

- autocommit 是什麼？什麼時候要自己開交易？
- 一批資料寫到一半失敗，你怎麼確保不會留下一半？
- 原始資料跟解析後的資料，要不要放在同一個交易？為什麼？

核對依據：`src/extract/office_calendar.py` 第 32–34、44、46–58 行（2026-12-08 15:49 存檔）、`src/extract/weather.py` 的 `store_weather_observation`；例子在測試庫的暫存表跑，連線結束就消失，沒留資料。

### 2026-12-08：`source_version` 記的是哪一版官方檔：為什麼用 `sha_256`，不用 `raw_id`

**一句話：** `source_version` 記「這一天的日曆資料是哪一版官方檔給的」，值是原檔內容的 sha256，也就是第 1 步存在 `calendar.sha_256` 的那個值。`raw_id` 是這筆在這個資料庫裡的編號，換資料庫或重建就會變；sha256 只跟內容有關，同一份檔到哪裡都一樣，所以版本用 sha256。`raw_id` 照樣留著，當接回 raw 的鑰匙、判斷誰比較新。

問題（Andrew 12/08）：source_version 是幹嘛的？為什麼是用 sha_256 而不是直接用 raw_id 當作 source_version？

#### 1. sha256 是檔案的指紋（實跑）

不同情境的例子：學校的午餐菜單檔。

```text
Monday fetch               version=e5c1e5509e50
Tuesday fetch, same file   version=e5c1e5509e50
school fixed one dish      version=3ba762f7177b
```

內容一樣，指紋就一樣；改了一道菜（一個字），指紋就完全不同。

#### 2. 用途：跟 B 的版本欄是同一個概念

B 有兩個版本欄 `youbike_last_ingested_at`、`weather_ingested_at`，用來知道「這列是用哪一版資料算的，版本變了就重算」（見第 7 節 12/04 載入時間那則）。`source_version` 是日曆版的同一件事：

- **查得到來源：** dim_date 說 10/26 放假，看 `source_version` 就知道是哪一版官方檔說的。
- **官方修訂時知道要重算哪幾天：** 像 114 年那份「1141020更新」，用新檔載入的日期，`source_version` 會變成新的指紋；第 4 步的「來源修訂與 mart 重算」就靠它找出版本變了的日期。
- **D29 的驗收：** 「保存 source version」就是這一項。

**為什麼用內容的指紋，不像 B 用載入時間：** 年度檔一年可能抓很多次，內容通常都沒變。用載入時間的話，每抓一次都會被當成新版本，下游就白白重算；用指紋的話，內容一樣就是同一版，只有官方真的改了才算新版本。

#### 3. 為什麼不用 `raw_id`（實跑）

同一份菜單檔，存在不同資料庫、或重建之後：

```text
test          raw_id=1  sha256=e5c1e5509e50
prod          raw_id=2  sha256=e5c1e5509e50
test rebuilt  raw_id=2  sha256=e5c1e5509e50
```

三列都是同一份檔。拿 `raw_id` 當版本會誤判：

1. **測試庫和正式庫對不起來：** 正式庫先存過別的檔，同一份官方檔在兩邊的號碼不一樣，`source_version` 就對不上，沒辦法拿來對帳。
2. **重建後被當成新版本：** 自動編號重建後會接著往下算，內容沒變、號碼變了，下游以為官方修訂了，白白重算全部日期。
3. **跟官方檔對不起來：** 任何人下載官方 CSV 算一次 sha256，就能跟 `source_version` 比對是不是同一份；`raw_id` 離開這個資料庫就沒有意義。

誠實補一句：在同一個資料庫裡，`unique(year, sha_256)` 擋掉同一版重存，所以 `raw_id` 其實也分得出版本；差別出在換資料庫、重建的時候。

#### 4. 兩個欄位的分工

| 欄位 | 回答什麼 | 用在哪 |
|---|---|---|
| `raw_id` | 哪一筆、誰比較晚存 | 接回 `calendar` 的鑰匙（`calendar_day.raw_id = calendar.id`）；第 2 步決定③：`raw_id` 比較大的才能蓋掉舊的 |
| `sha_256`（當 `source_version`） | 哪一份內容 | 版本：換資料庫、重建都不變，能跟官方原檔核對 |

#### 5. 在 dbt 怎麼拿到：`stg_calendar_day`

`calendar_day` 每一天只記 `raw_id`；用 `raw_id = calendar.id` 接上 raw 表，把 `sha_256` 取名成 `source_version` 一起選出來。每個 `raw_id` 只會對到 `calendar` 的一列，所以接完列數不會變。不同情境的例子（圖書館開館表，測試庫唯讀用 VALUES 跑）：

```text
day        | is_open | raw_id | source_version
2026-03-02 | True    | 1      | e5c1e550...
2026-03-03 | False   | 2      | 3ba762f7...
2026-03-04 | True    | 1      | e5c1e550...
```

三天各自帶著來源檔的版本：3/3 來自修訂的第 2 個檔，其他兩天來自第 1 個檔；進來 3 列，出去也是 3 列。

#### 6. 面試會怎麼問

- 資料的版本要怎麼定？用自動編號、載入時間，還是內容雜湊？各有什麼問題？
- 同一份來源檔在測試和正式環境，怎麼確認是同一版？
- 上游修訂了資料，你怎麼知道下游哪些要重算？

核對依據：`sql/practice/calendar.sql`（`unique(year, sha_256)`）、`dbt/models/staging/stg_calendar_day.sql`（2026-12-08 16:52 存檔：已用 `raw_id` 接 `calendar`，還沒選 `sha_256 as source_version`）、第 2 步決定③（2026-12-07）；例子在 scratchpad 實跑（指紋與 `raw_id` 兩個例子不連網、不連資料庫；版本那個 join 在測試庫唯讀用 VALUES 跑）。

### 2026-12-08：`calendar_day` 的 `raw_id` 為什麼不能 unique：它是「哪一份檔」的編號，不是「哪一天」

**一句話：** `raw_id` 不是每一天的編號，是「這一天的資料來自哪一份原始檔」的編號。一年一份檔，那一年的 365 天都帶同一個 `raw_id`，所以一定會重複，不能 unique。一天一列、該 unique 的是 `local_date`。

問題（Andrew 12/08）：拿掉 `raw_id` 的 unique？可是一天一個 id 不是應該 unique？`calendar_day` 不同天不會給不同 `raw_id`？

#### 1. 實際資料（測試庫，12/08 唯讀查）

```text
raw_id | file_year | days | first_day  | last_day
1      | 2026      | 365  | 2026-01-01 | 2026-12-31
2      | 2027      | 365  | 2027-01-01 | 2027-12-31

rows | distinct_days
730  | 730
```

`raw_id` 在 730 列裡只有 2 種值；`local_date` 730 列就有 730 個不同日期。

#### 2. 程式怎麼讓 365 天帶同一個 `raw_id`（`src/extract/office_calendar.py`，12/08 的存檔）

1. `store_raw`（第 20–31 行）：整份年度 CSV 只 insert 一列進 `calendar`，資料庫回給它一個 id，例如 1。
2. 第 38 行：`raw_id = store_raw(...)`，`raw_id` 就是那個 1。
3. 第 39 行：把這個 `raw_id` 交給 `store_calendar_day`。
4. 第 52 行起的迴圈 `for day in r.days`：365 天各 insert 一列。每列會變的只有日期、是否放假、備註；`raw_id` 是同一個變數，迴圈裡沒變過。

`calendar_day` 自己沒有自動編號的欄位，主鍵是 `local_date`。`raw_id` 是從 `calendar` 抄過來的，不是 `calendar_day` 產生的。

#### 3. 同樣的模式：訂單和明細（實跑，不同情境）

```text
insert order_line: milk | order_id = 7
insert order_line: bread | order_id = 7
insert order_line: eggs | order_id = 7
```

一張訂單存一次、拿到一個 id，底下每一行明細都抄同一個訂單 id。明細表的 `order_id` 一定重複；每行明細唯一的是別的欄位。

#### 4. 測試該放哪（`dbt/models/marts/dim_date.yml`）

| 欄位 | `unique` | 原因 |
|---|---|---|
| `local_date` | 要 | 一天一列，日期不能重複（D29「日期唯一」） |
| `raw_id` | 不能 | 一份檔的每一天都帶同一個值，730 列只有 2 種，一定 FAIL |

`raw_id` 要檢查的是「有沒有值」（`not_null`），不是「有沒有重複」。

#### 5. 跟天氣那則是同一件事

11/26 那則：`weather` 一份 raw 對 876 個站，876 列帶同一個 `raw_id`。這裡：`calendar` 一份 raw 對 365 天，365 列帶同一個 `raw_id`。兩個都是一對多：在 raw 表裡 id 是唯一的（`calendar.id` 是主鍵），抄到標準化表之後就會重複。

#### 6. 面試會怎麼問

- 外鍵欄位可以設 unique 嗎？什麼時候是一對一、什麼時候是一對多？
- 一張表的 grain（一列代表什麼）怎麼判斷？unique 測試該放在哪個欄位？

核對依據：測試庫 `calendar`、`calendar_day`（2026-12-08 唯讀查詢）、`src/extract/office_calendar.py`（12/08 存檔）、`dbt/models/marts/dim_date.yml`；訂單例子在 scratchpad 實跑（不連網、不連資料庫）。

### 2026-12-08：同一個名字兩種意思：`calendar_day` 的「是否放假」改叫 `is_day_off`，`dim_date` 的 `is_holiday` 不改

**一句話：** 「放不放假」和「是不是假日」是兩件事：週六、週日放假，但不是假日。兩件事都叫 `is_holiday`，寫 SQL 和測試時就只能靠註解分辨哪個是哪個；所以來源那欄改叫 `is_day_off`（true／false），`is_holiday` 只留給 `dim_date` 算出來的「放假而且有備註」。

問題（Andrew 12/08）：看起來是全面把 `is_holiday` 改成 `is_day_off`？答：不是全面，只改指「是否放假」的那些；`dim_date` 算出來的 `is_holiday` 照樣叫 `is_holiday`。

（12/08 19:20 更新：Andrew 後來決定 `dim_date` 拿掉 `is_holiday`、`holiday_name`，見第 7 小節。第 1–4 小節保留當時的說明，其中「照樣叫 `is_holiday`」的部分已經不適用。）

#### 1. 兩個欄位各是什麼意思

| 欄位 | 在哪 | 意思 | 怎麼來 | 2026 年幾天是 true |
|---|---|---|---|---|
| `is_day_off`（原本叫 `is_holiday`、存 Y／N） | `calendar_day`、`stg_calendar_day` | 政府機關那天放不放假（官方的「是否放假」：2 放假、0 上班） | 官方 CSV 直接轉成 true／false | 120 天＝週末 104 天＋平日放假 16 天 |
| `is_holiday` | `dim_date` | 政府公告的假日或補假：放假而且有備註 | `dim_date` 用 `is_day_off` 和 `note` 算出來 | 22 天（其中 6 天剛好是週末） |

#### 2. 真資料：2026 國慶連假那幾天

測試庫 12/08 載入的 `calendar_day`，唯讀查詢：

| 日期 | 星期 | `is_day_off` | 備註 | `is_holiday` |
|---|---|---|---|---|
| 2026-10-09 | 五 | true | 補假 | true |
| 2026-10-10 | 六 | true | 國慶日 | true |
| 2026-10-11 | 日 | true | （沒有） | false |
| 2026-10-12 | 一 | false | （沒有） | false |

10/11 放假，但只是一般的週日，不是假日。如果把「放假」直接當成「假日」，2026 年會多出 98 天假日（120－22），全是一般的週末。

#### 3. 同名的時候出了什麼狀況

- `dim_date.sql` 要寫成「`is_holiday = 'Y' and note is not null` … `as is_holiday`」：同一行裡，右邊的 `is_holiday` 是 stg 的 Y／N，`as` 後面的是新算出來的。只能靠「注意同名」的註解提醒，unit test 的 given 和 expect 也都叫 `is_holiday`，意思卻不一樣。
- 存 Y／N：每個用的人都要記得 Y 是放假，判斷時還要寫 `= 'Y'`；存 boolean 就能直接拿來判斷，資料庫也保證只有 true／false。
- 12/07 第 2 步決定②就是「是否放假存成 boolean `is_day_off`」；實作一開始沿用了 `is_holiday`＋Y／N，12/08 檢查時對出跟決定不一樣。

#### 4. 改了哪些、哪些不改

改成 `is_day_off`（指「是否放假」的那些）：

| 檔案 | 位置 | 狀態（寫這則時，12/08 19:0x） |
|---|---|---|
| `sql/practice/calendar.sql` | 第 13 行：`is_day_off BOOLEAN NOT NULL` | 已改（19:00） |
| `src/extract/office_calendar.py` | 第 58、62、66 行：直接存 `day.is_day_off` | 已改（19:00） |
| `dbt/models/staging/sources.yml` | 第 69 行 | 還沒改 |
| `dbt/models/staging/stg_calendar_day.sql` | 第 2 行 | 還沒改 |
| `dbt/models/marts/dim_date.sql` | 第 8–10 行拿來判斷的那個（`= 'Y'`、`= 'N'` 一起拿掉）、第 2、4 行註解 | 還沒改 |
| `dbt/models/marts/dim_date_unit_tests.yml` | 第 21–24 行 given 改成 `is_day_off: true／false`、第 5–7 行註解 | 還沒改 |

照樣叫 `is_holiday`（`dim_date` 算出來的「假日」）：

| 檔案 | 位置 |
|---|---|
| `dbt/models/marts/dim_date.sql` | 第 9 行 `as is_holiday` |
| `dbt/models/marts/dim_date.yml` | 第 12 行 |
| `dbt/models/marts/dim_date_unit_tests.yml` | 第 27–30 行 expect |

改完兩個名字不一樣了，`dim_date.sql` 第 4 行和 unit test 第 5 行那段「注意同名」的註解就可以拿掉。

#### 5. 什麼時候要改名

- 意思沒變，就沿用同一個名字：`local_date` 從 `calendar_day` 一路到 `dim_date` 都是「那一天」。
- 意思變了，名字就要跟著變：從「放不放假」變成「是不是假日」，就算是用同一欄算出來的，也不能沿用名字。
- 全專案搜尋舊名字時，要一處一處看它指哪個意思，不能全部取代：這次 `is_holiday` 有 6 個檔要改、3 處要留。

#### 6. 面試會怎麼問

- staging 和 mart 有兩個欄位同名、意思卻不同，會出什麼問題？怎麼避免？
- 布林欄位用 Y／N 字元還是 boolean？各有什麼取捨？
- 日期維度表的「假日」怎麼定義？週末算不算？補班日（週六要上班）怎麼處理？

#### 7. 後來：`dim_date` 拿掉 `is_holiday`、`holiday_name`（12/08 19:20）

Andrew 接著問：週末和國定假日不是一樣嗎？以這個專案來說 `is_holiday`、`holiday_name` 有必要嗎？查了規格和課表：後面沒有任何一步拿它們來計算（D30 通勤時段看 `is_workday`，D31 看版本），只出現在 `dim_date` 的欄位清單、D29 驗收的「holiday 分開」、「假日名稱只取有來源的備註」。Andrew 決定拿掉。

依據：正式庫唯讀查，每站「可借車數」在一小時內的變動（最多減最少）當活躍度。這是 :00、:30 兩次採樣之間的變動，不是借車次數（快照不等於交易），拿來比不同天的同一個時段夠用。

| 比較 | 日期 | 那天 | 每站平均變動 |
|---|---|---|---|
| 平日早上 8 點 | 10-09（五） | 補假，放假 | 2.15 |
| | 10-16（五） | 一般上班日 | 3.67 |
| | 10-26（一） | 補假，放假 | 1.87 |
| | 10-19（一）、11-02（一） | 一般上班日 | 3.61、3.58 |
| 週末白天 8–20 點 | 10-10（六） | 國慶日 | 2.42 |
| | 10-17（六） | 一般週六 | 2.48 |
| | 10-25（日） | 光復節 | 2.18 |
| | 10-18（日）、11-01（日） | 一般週日 | 2.25、2.15 |

平日放假那天早上的變動少了約四成，週末的國定假日跟一般週末幾乎一樣：對 YouBike 來說，重要的是那天放不放假（`is_workday`），不是它是不是國定假日。（10/24 白天、10/23 早上 8 點每站變動都是 0，那段時間每小時可能只有一筆樣本，沒拿來比。）

拿掉之後：

- `dim_date` 只留 `weekday`、`is_weekend`、`is_workday`（加上年、月、季、`source_version`）；官方備註照樣放在 `note`，要知道某天是哪個假日看 `note`。
- 同名的問題整個消失：`dim_date` 已經沒有叫 `is_holiday` 的欄位。
- unit test 的四列還是各抓一種錯：03-07 是唯一「放假但沒備註」（`is_workday` 寫成「有備註的放假才不上班」會錯）；10-09 是唯一平日；10-25 是唯一週日（`dow` 和 `isodow` 的差別）；2025-02-08 是唯一「上班而且有備註」（補班）。
- 規格的 `dim_date` 欄位清單和 D29 驗收改成「weekday／weekend／workday 分開」。

核對依據：測試庫 `calendar_day`（2026-12-08 18:08 載入，唯讀查詢 2026 年：放假 120 天、週末 104 天、平日放假 16 天、有備註 22 天、放假而且有備註 22 天、其中週末 6 天、上班日有備註 0 天）、`sql/practice/calendar.sql`（12/08 19:00:09 存檔）、`src/extract/office_calendar.py`（19:00:15）、`dbt/models/marts/dim_date.sql`（18:54:10）、`dbt/models/staging/stg_calendar_day.sql`（18:49:17）、`dbt/models/staging/sources.yml`（18:31:57）、`dbt/models/marts/dim_date_unit_tests.yml`（17:15:01）、12/07 第 2 步決定②④。

## 11. 壞列隔離（quarantine）

### 主題重點

- `src/extract/quarantine.py` 把「一份資料裡有幾列壞掉」分成三關處理：第一關 pydantic 整份驗，壞列照錯誤位置挑出去；第二關同一個鍵出現超過一次的列全部挑出去；第三關寫 DB 時每列一個 savepoint，被 DB 擋下的只回滾那一列。壞列超過 1% 整批擋，沒超過就寫進 `ops.quarantine_records`。
- 判斷重複的鍵由呼叫端傳進去（天氣用 `observation_key`、YouBike 用站號），`quarantine.py` 本身不知道各來源的重複怎麼算。鍵的寫法是 canonical key：先正規化（時間轉 UTC），再組成能代表「同一件事」的值。
- 同一列的多個錯誤先用 dict 收在同一個 list，再接成一句，因為 quarantine 一列只存一筆；dict 收集、`.items()`、`join` 的語法見第 2 節 12/17 那則。
- 和其他節的關係：鍵跟 DB 的唯一鍵一致（第 10 節「站號＋觀測時間」與 `ON CONFLICT`）；第三關的 savepoint 是第 10 節 12/08「整份包在一個交易裡」的延伸：外層交易仍保證全有或全無，savepoint 讓單列失敗只退那一列。
- 第三關怎麼寫一列由呼叫端決定：YouBike 在 `load_youbike` 裡定義巢狀函式 `insert_response`，不加 `()` 交給 `insert_each`，在那裡叫 `insert_one`，同一個函式；交進去的是 `parse_station` 轉好的 tuple，不是 model。傳錯成 model 不會當場報錯，會變成每列 `DataError` 進 `bad`、最後比例超標整批失敗（12/18 那則）。
- `row_index` 是原文 JSON 陣列的位置：第一關驗整份 `rows` 時就從錯誤的 `loc[0]` 定好，分開後靠 `valid_index` 換回原文位置，一路跟著那一站走、不重算。raw 一份只有一列（整份原文是一個 `bytea` 值），找壞站先用 `artifact_id` 找到那一列，再取陣列第 `row_index` 個；表的列沒有固定順序，但一個值裡面的順序是固定的。通常直接看 quarantine 的 `source_row` 就夠（12/18 第二則）。

### 2026-12-17：`quarantine.py` 怎麼運作：三關、`observation_key`（判斷同一筆觀測的鍵）

問題（Andrew 12/17）：解釋 `observation_key`；看起來本質是做 time transform？

#### 三關在哪裡、做什麼

| 關 | 位置（12/17 15:11 存檔） | 做什麼 | 壞列訊息 |
|---|---|---|---|
| 第一關 | `partition_rows` 第 67–91 行 | 整份驗；失敗時用 `errors_by_row` 照「第幾列」分組，壞列放進 bad，剩下的好列再驗一次拿 model | 欄位路徑＋pydantic 的訊息，例如 `ObsTime.DateTime: ...` |
| 第二關 | `partition_rows` 第 93–104 行 | 每列算一次鍵，`Counter` 數出現次數；超過 1 次的那幾列全部放進 bad（不知道哪一列才對） | `duplicate key: <鍵>` |
| 第三關 | `insert_each` 第 149–161 行 | 每列包一個 `with conn.transaction()`（外層已有交易時就是 savepoint）；DB 擋下的錯（CHECK、型別、`\u0000`、孤立 surrogate）只回滾那一列 | DB 的錯誤訊息 |

前兩關之後 `check_bad_ratio` 先檢查一次比例；第三關之後 `finish_quarantine` 再檢查一次，超過就丟錯，外層交易還沒 commit，整批一起回滾；沒超過才把壞列寫進 quarantine。整份格式壞掉（錯誤位置不是某一列，例如不是陣列）時 `errors_by_row` 回傳 `None`，第 74 行直接 `raise`，整批擋。

#### `observation_key`：判斷「同一筆觀測」的鍵（`src/extract/weather.py` 第 19–24 行）

- 只做兩件事：第 22 行把觀測時間轉成 UTC（正規化），第 24 行把「站號＋觀測時間」拼成字串（組出這筆觀測的身份）。數重複的是 `partition_rows` 第二關，不是它。
- 這組鍵和 DB 的唯一鍵一樣：`weather.py` 的 `ON CONFLICT (station_id, observe_time)`。不先在 Python 擋，同一批裡重複的兩列會各 upsert 一次，第二列的 `publish_time` 一樣，`WHERE excluded.publish_time > ...` 不成立，會被默默跳過，留下哪一列沒有依據。先擋的話兩列都進 quarantine，這站這次不寫。
- 為什麼要轉 UTC：因為鍵選了字串（重複時錯誤訊息直接印出這個鍵，字串好讀）。同一刻寫成 `+08:00` 和 `Z`，`isoformat()` 印出來不一樣，就數不出重複；先轉 UTC 才會一樣。如果鍵改用 tuple `(station_id, observe_time)`，不轉也行：兩個有時區的 datetime 比較的是同一刻，`==` 和 hash 都相同。
- 本質不是時間轉換，而是「定義什麼算同一筆」；轉 UTC 只是讓同一刻寫出來的字一定相同。DE 常見說法是 canonical key（business key／natural key）：先正規化（時間轉 UTC、文字去空白或轉小寫、數字統一精度），再組成鍵，用來去重或對帳。

```python
from datetime import datetime, timezone
from collections import Counter

orders = [
    ("A01", datetime.fromisoformat("2026-12-17T14:00:00+08:00")),
    ("A01", datetime.fromisoformat("2026-12-17T06:00:00+00:00")),  # 同一刻，不同寫法
]

keys_raw = []
for shop_id, order_time in orders:
    keys_raw.append(f"{shop_id} {order_time.isoformat()}")       # 兩個字串不同，數不出重複

keys_utc = []
for shop_id, order_time in orders:
    order_time_utc = order_time.astimezone(timezone.utc)
    keys_utc.append(f"{shop_id} {order_time_utc.isoformat()}")   # 兩個字串相同，Counter 數到 2
```

#### dict 收集錯誤、`.items()`、`join`（`errors_by_row` 第 51–58 行）

同一列的錯誤先收在同一個 list，最後每列接成一句，因為 quarantine 一列只存一筆。語法細節（`errors_of_row` 為什麼一開始是 `{}` 還要判斷、`.items()` 拿到什麼、`join` 的分號放哪）見第 2 節 12/17 那則。

核對依據：`src/extract/quarantine.py`（12/17 15:11:15 存檔）、`src/extract/weather.py`（12/16 20:08:57）。範例行為已用 `/usr/bin/python3` 實跑核對：兩個同一刻、不同時區的 datetime `==` 與 hash 相同、`isoformat()` 不同、轉 UTC 後相同。三關的程式還沒跑測試（留到「幫我檢查」）。本筆記不增加驗收完成數。

### 2026-12-17：`partition_rows` 的 `rows` 是什麼；`rows[1]` 是第幾站；dict 的 `not in` 查 key

問題（Andrew 12/17）：`partition_rows` 裡面的 `rows` 是？`rows[1]` 就是第一站嗎？會吐出第一站的 JSON body？`for row_index in range(len(rows)): if row_index not in invalid: valid_index.append(row_index)` 是什麼意思？為什麼可以在 dict 用 `not in`？（12-17 補）`valid_index` 和 `valid_rows` 不能放在同一個 dict 嗎？`validate` 是啥？它回傳的東西是哪裡定義的？所以 `models` 是 `YoubikeStations` 還是 `Weather_Stations`？`models` 就是定義好的 model 物件的集合？`if len(valid_rows) == 0: models = []` 為什麼要這樣寫？給 `models = []` 時 for 會跳過，那 zip 呢？`zip(valid_index, models, keys)` 在幹嘛？zip 的用途就是把指定欄位 1-1 對應、拋出類似 dict 的東西？

位置：`src/extract/quarantine.py` 的 `partition_rows`（第 61–104 行，12/17 15:11 存檔）。

#### `rows`：還沒驗的原始資料，一站一個 dict

`rows` 是一個 list，每個元素是一站的 dict，就是官方 JSON 解開後的樣子，還沒驗。兩個呼叫端給的來源不同：

| 呼叫端 | `rows` 從哪來 | 每個元素 |
|---|---|---|
| `src/extract/youbike.py` 第 27、34 行 | `rows = loads(body)`：把 raw_bytes 的 body（JSON 文字）解開 | 一個 YouBike 站點的 dict（`sno`、`sna`…） |
| `src/extract/weather.py` 第 32、35 行 | `rows = r.stations`：外層 `Weather_Response` 只驗外殼，`stations` 型別是 `List[Any]`（`weather_model.py` 第 37 行） | 一個氣象站的 dict |

在 `partition_rows` 裡 `rows` 有兩個用途：

- 拿去驗：第 68 行 `validate(rows)` 把整個 list 交給 TypeAdapter，驗過的結果是 `models`。`rows[i]` 是原始 dict（例如數字可能還是字串），`models[i]` 是驗過、轉好型別的 model。
- 壞列存原文：第 76、98 行 `rows[row_index]` 照位置取回那一列的原始 dict，放進 `bad`，所以 quarantine 存的是官方原本給的內容，不是 model。

#### `rows[1]` 是第二站，拿到的是 dict 不是 JSON 文字

- list 從 0 數：`rows[0]` 是第一站，`rows[1]` 是第二站。
- 三個東西不要混：`body` 是整份回應的 JSON 文字（所有站都在裡面，存在 raw_bytes）；`rows` 是 `loads(body)` 解開後的 list；`rows[1]` 是 list 的第二個元素，一個 dict，可以直接 `rows[1]["sna"]` 取欄位。
- 存進 quarantine 時才再把這個 dict 轉回 JSON 文字。

```python
from json import loads

body = '[{"sno": "500101001", "sna": "捷運科技大樓站"}, {"sno": "500101002", "sna": "復興南路二段273號前"}]'

rows = loads(body)      # 文字解開成 list，每站一個 dict
first = rows[0]         # 第一站的 dict
second = rows[1]        # 第二站的 dict
name = rows[1]["sna"]   # dict 直接用欄位名取值；body 是文字，不能這樣取
```

#### `valid_index` 那段迴圈（第 78–81 行）：挑出好列的位置

```python
for row_index in range(len(rows)):     # 5 列的話 row_index 依序是 0,1,2,3,4
    if row_index not in invalid:       # 這個位置不是壞列
        valid_index.append(row_index)  # 記成好列
```

- `invalid` 是 `errors_by_row(error)` 回傳的 dict（第 74 行）：key 是壞列的位置，value 是那一列的錯誤訊息，例如 `{1: "price: ...", 3: "sna: Field required"}`。
- 對 dict 用 `in`／`not in` 查的是 key，不看 value。`row_index not in invalid` 就是「這個位置不是 `invalid` 的 key」＝這一列沒出錯。
- 5 列、第 1 和第 3 列壞掉時，跑完 `valid_index` 是 `[0, 2, 4]`；接著第 84–86 行照這些位置取出好列，再驗一次拿 model（整份驗失敗時拿不到任何結果）。

```python
missing = {1: "沒寫名字", 3: "沒交"}   # key 是座號，value 是原因

has_1 = 1 in missing                    # True：1 是 key
has_2 = 2 in missing                    # False：2 不是 key
by_value = "沒交" in missing             # False：in 不看 value
in_values = "沒交" in missing.values()   # True：要查 value 得寫 .values()

passed = []
for seat in range(5):
    if seat not in missing:
        passed.append(seat)             # 跑完是 [0, 2, 4]
```

#### `valid_index` 和 `valid_rows` 能不能放進同一個 dict（12-17 補）

可以，寫成 `{位置: 原始列}`，兩種都能跑。現在拆成兩個 list，是因為後面要的形狀不一樣：

- `validate` 只收 list（TypeAdapter 宣告的是 `List[...]`，第 89 行 `validate(valid_rows)`）：放進 dict 也要先 `list(valid.values())` 拆出來。
- 第二關第 100 行 `zip(valid_index, models, keys)` 靠「第 i 個位置對第 i 個 model」：dict 會保留放進去的順序（Python 3.7 起），改成 `zip(valid.keys(), ...)` 也對得上。
- 全部通過那條路（第 69 行）現在只寫 `valid_index = list(range(len(rows)))`，直接拿 `rows` 驗、不組 `valid_rows`；改成 dict 的話這條路也得把每列放進 dict，多複製一份。

所以合成 dict 只是把兩個 list 包在一起，用的時候還是要拆，行數不會少。在意的是「跑兩次迴圈」的話，比較省事的是合成一個迴圈、同時 append 兩個 list：

```python
# 對應第 78–86 行：一個迴圈同時記位置和原始列
valid_index = []
valid_rows = []
for row_index in range(len(rows)):
    if row_index not in invalid:
        valid_index.append(row_index)       # 好列的位置，第二關 zip 用
        valid_rows.append(rows[row_index])  # 好列的原文，拿去再驗一次
```

```python
# 一個 dict 的寫法：key 是位置、value 是原始列
valid = {}
for row_index in range(len(rows)):
    if row_index not in invalid:
        valid[row_index] = rows[row_index]

models = validate(list(valid.values()))              # validate 要 list，先拆出 value
for row_index, model in zip(valid.keys(), models):   # 第二關用 key 對 model
    ...
```

12/17 只是問答，`quarantine.py` 沒有改；要改會動到第 69、78–91、100 行。

#### `validate` 是參數：呼叫端把「驗證函式本身」傳進來（12-17 補）

`def partition_rows(rows, validate, key):`（第 61 行）的 `validate` 是參數，兩個呼叫端傳不同的函式：

| 呼叫端 | 傳進來的 `validate` |
|---|---|
| `youbike.py` 第 34 行 | `YoubikeStations.validate_python` |
| `weather.py` 第 35 行 | `Weather_Stations.validate_python` |

- YouBike 呼叫時，第 68 行 `validate(rows)` 就等於 `YoubikeStations.validate_python(rows)`：驗過回傳 model 的 list，有列不合格丟 `ValidationError`。
- 傳的時候沒加 `()`：交出去的是「函式本身」，還沒執行；`partition_rows` 裡寫 `validate(rows)` 加上括號才執行。
- 這樣 `quarantine.py` 不用知道是哪個來源，YouBike 和天氣共用同一段。`key` 參數是同一招（`station_key`、`observation_key`）。

```python
def check_age(people):
    for person in people:
        if person["age"] < 0:
            raise ValueError("age < 0")
    return people

def check_name(people):
    for person in people:
        if person["name"] == "":
            raise ValueError("empty name")
    return people

def run(rows, validate):                # validate 是參數，不知道會收到哪個函式
    return validate(rows)               # 加 () 才執行；對應 quarantine.py 第 68 行

people = [{"name": "A", "age": 3}]
run(people, check_age)                  # 傳函式本身、沒加 ()；對應 youbike.py 第 34 行
run(people, check_name)                 # 換一個函式，run 不用改；對應 weather.py 第 35 行
```

#### `validate` 回傳的東西在哪裡定義（12-17 補）

`validate_python` 是 pydantic 內建的方法，不是專案寫的；它的規則是「TypeAdapter 括號裡寫什麼型別，驗過就回傳那個型別」。所以回傳的形狀分兩層定義：

| | YouBike | 天氣 | 決定什麼 |
|---|---|---|---|
| 外層 | `youbike_model.py` 第 34 行 `TypeAdapter(Annotated[List[YoubikeStation], ...])` | `weather_model.py` 第 32 行 `TypeAdapter(Annotated[List[Weather_Station], ...])` | 回傳一個 list，每個元素是那個 model，至少 1 個 |
| 內層 | `youbike_model.py` 第 20 行 `class YoubikeStation(BaseModel)` | `weather_model.py` 第 12 行 `class Weather_Station(BaseModel)` | 每個元素有哪些欄位、型別 |

所以 `partition_rows` 裡的 `models[i]` 是一個 `YoubikeStation`（或 `Weather_Station`），用 `.欄位` 取值，例如 `youbike.py` 第 30 行 `station_key` 的 `station.station_id`。TypeAdapter 的其他細節見第 6 節。

`models` 是什麼（12-17 補）：

- `models` 是驗完的結果：一個 list，裝的是已經驗過、轉好型別的 model 物件（YouBike 是 `YoubikeStation`，天氣是 `Weather_Station`）。
- 它不是 `YoubikeStations`／`Weather_Stations`。名字差一個 s：複數的是驗證器（TypeAdapter，`youbike_model.py` 第 34 行），單數的是 model 類別（第 20 行），`models` 是用驗證器驗出來的單數物件組成的 list。
- 只裝驗過的列：全部通過時是所有列（第 68 行）；有壞列時是剔掉壞列後再驗一次的結果（第 89 行）。所以 `models[i]` 不一定對到 `rows[i]`，要用 `valid_index[i]` 才知道它原本是第幾列，這就是第 100 行要把 `valid_index` 和 `models` 一起 zip 的原因。
- 這裡的「集合」是 list，不是 Python 的 `set`：有順序，可以用 `models[0]` 取第一個。

| 名字 | 是什麼 |
|---|---|
| `YoubikeStations`（複數） | 驗證器（TypeAdapter），驗一整批 |
| `YoubikeStation`（單數） | model 類別，規定一站有哪些欄位 |
| `models` | `validate(rows)` 回傳的 list，每個元素是一個 `YoubikeStation` 物件 |

```python
from typing import List
from pydantic import BaseModel, TypeAdapter

class Book(BaseModel):            # 內層：每個元素有哪些欄位；對應 youbike_model.py 第 20 行
    title: str
    price: int

Books = TypeAdapter(List[Book])   # 外層：回傳「Book 的 list」；對應 youbike_model.py 第 34 行
OneBook = TypeAdapter(Book)       # 括號換成單一 Book，回傳就是一個 Book，不是 list

books = Books.validate_python([{"title": "A", "price": "100"}])
first = books[0]                  # Book 物件，不是 dict
price = first.price               # 用 .欄位 取值，已轉成 int
```

#### `if len(valid_rows) == 0: models = []`：全部壞掉時不呼叫驗證器（12-17 補）

- TypeAdapter 宣告時加了 `Field(min_length=1)`（`youbike_model.py` 第 34 行、`weather_model.py` 第 32 行），空 list 會丟 `ValidationError`（`too_short`）。
- 每一列都壞時 `valid_rows` 是空的；不擋的話第 89 行 `validate([])` 直接丟錯，`partition_rows` 在這裡中斷，後面的 `check_bad_ratio` 沒機會跑。
- 整批一樣會失敗，差別在寫進 `run_status.error_code` 的訊息：沒擋是 `List should have at least 1 item`，看起來像空批次、看不出哪列壞；有擋的話第二關跑空迴圈，`good=[]`、`bad` 是全部壞列，接著 `check_bad_ratio`（第 26 行）丟出 `5/5 rows bad, over 1%; row 0: ...; row 1: ...`，看得出哪幾列、壞在哪。
- 所以這兩行是讓「全部壞掉」照一般壞列的流程走，最後由 `check_bad_ratio` 用講得清楚的訊息擋下整批。

```python
from typing import List
from typing_extensions import Annotated
from pydantic import BaseModel, Field, TypeAdapter

class Book(BaseModel):
    title: str

Books = TypeAdapter(Annotated[List[Book], Field(min_length=1)])   # 至少 1 本；對應 youbike_model.py 第 34 行

valid_rows = []                          # 每一列都壞，挑完剩空的
if len(valid_rows) == 0:
    models = []                          # 不呼叫驗證器，直接給空 list，讓後面照常跑
else:
    models = Books.validate_python(valid_rows)

# 拿掉上面的 if，直接 Books.validate_python([]) 會丟 ValidationError（too_short）
```

#### `zip(valid_index, models, keys)`：三個 list 照位置配成一組（12-17 補）

第 100 行每一圈拿出同一列的三樣東西：

| 第 i 圈拿到的 | 是什麼 | 迴圈裡拿來做什麼 |
|---|---|---|
| `row_index` | 這列在原始 `rows` 的位置 | 重複時用 `rows[row_index]` 取回原文放進 `bad`；沒重複時連同 model 放進 `good` |
| `model` | 這列驗過的 model 物件 | 沒重複就放進 `good` |
| `model_key` | 這列的鍵（站號，或站號＋觀測時間） | 查 `key_count`，超過 1 次就算重複 |

- 三個 list 的第 i 個講的是同一列：`models` 照 `valid_index` 的順序驗出來（第 84–89 行），`keys` 照 `models` 的順序算（第 95–96 行），所以 zip 一配剛好對齊，不用自己寫 `models[i]`、`keys[i]`、`valid_index[i]`。
- zip 照最短的那個 list 停：只要有一個是空的就 0 圈。全部壞掉時 `valid_index`、`models`、`keys` 都是 `[]`，迴圈本體一次都不跑，`good` 還是 `[]`，`bad` 是第一關放進去的全部壞列。
- zip 吐出來的是 tuple，不是 dict：每圈是 `(0, "站A", "S1")` 這樣一組，靠位置不靠 key；`for row_index, model, model_key in ...` 是把 tuple 拆成三個變數。要 dict 可以 `dict(zip(a, b))`，但只適用兩個 list（第一個當 key、第二個當 value），第 100 行有三個，所以用 tuple 拆。

```python
from collections import Counter

valid_index = [0, 2, 4]               # 原始位置
models = ["站A", "站B", "站A2"]       # 驗過的 model（這裡用字串代替）
keys = ["S1", "S2", "S1"]             # 第 0 列和第 4 列都是 S1
key_count = Counter(keys)             # {"S1": 2, "S2": 1}

good = []
bad = []
for row_index, model, model_key in zip(valid_index, models, keys):
    # 第 1 圈 (0, "站A", "S1")；第 2 圈 (2, "站B", "S2")；第 3 圈 (4, "站A2", "S1")
    if key_count[model_key] > 1:
        bad.append((row_index, f"duplicate key: {model_key}"))   # 第 0、4 列
    else:
        good.append((row_index, model))                          # 第 2 列

# 不用 zip 的寫法，效果一樣，只是要自己用 i 去三個 list 取
for i in range(len(models)):
    row_index = valid_index[i]
    model = models[i]
    model_key = keys[i]

# zip 照最短的停、吐 tuple；兩個 list 才能直接變 dict
nothing = list(zip([0, 2, 4], [], []))          # 有一個空的就 0 組
shorter = list(zip([0, 2, 4], ["a", "b"]))      # 只配到 (0, "a")、(2, "b")
lookup = dict(zip(valid_index, keys))           # {0: "S1", 2: "S2", 4: "S1"}
```

核對依據：`src/extract/quarantine.py`（12/17 15:11:15 存檔）、`src/extract/youbike.py`（20:02:49）、`src/extract/weather.py`（20:08:57）、`src/extract/weather_model.py` 第 37 行。範例行為已用 `/usr/bin/python3` 實跑核對：`body` 是 str、`loads(body)` 是 list、`rows[1]` 是 dict；`1 in {1: …, 3: …}` 是 True、`2 in` 是 False、`"a" in d` 查 value 是 False、`in d.values()` 是 True；迴圈結果 `[0, 2, 4]`。12-17 補的小節：`youbike_model.py` 第 20、34 行、`weather_model.py` 第 12、32 行（12/17 讀取）；範例已用 Youbike/.venv 的 Python 實跑核對：`List[Book]` 的 TypeAdapter 回傳 list、元素是 `Book`、`price` 由 `"100"` 轉成 int 100；`TypeAdapter(Book)` 回傳 `Book`；dict 照放進去的順序，`keys()` 是 `[0, 2, 4]`；函式不加 `()` 可以當參數傳、在裡面加 `()` 執行；`Field(min_length=1)` 的 TypeAdapter 驗 `[]` 報 `too_short`；`zip([0, 2, 4], [], [])` 是 0 組、`zip([0, 2, 4], ["a", "b"])` 是 2 組、`dict(zip([0, 2, 4], ["S1", "S2", "S1"]))` 是 `{0: 'S1', 2: 'S2', 4: 'S1'}`。`check_bad_ratio` 訊息格式依 `quarantine.py` 第 26 行（12/17 讀取）。本筆記不增加驗收完成數。

### 2026-12-18：`insert_response` 怎麼被呼叫：巢狀函式、函式當參數傳、`parse_station` 先跑；`validate` 回傳的實際資料

問題（Andrew 12/18）：我呼叫 `insert_response()`，`load_youbike` 底下是直接進到 `insert_response` 嗎？第 61 行放入 `insert_response`，在 `insert_each` 裡它就是 `insert_one`，那使用 `insert_one` 的時候是直接進入 `insert_response`？`models = validate(valid_rows)` 丟出來的是檢查過的 model 欄位、被包成 dict 嗎？（想看實際資料）`insert_response` 的參數要先經過 `parse_station` 才能展開，單獨使用 `insert_response` 不會有問題嗎？從外部直接呼叫 `insert_response` 呢？`station_detail` 丟進去的如果是 model 會怎樣？

位置：`src/extract/youbike.py` 的 `load_youbike`（第 18–63 行，12/16 20:02 存檔）、`src/extract/quarantine.py` 的 `insert_each`（第 149–161 行，12/17 16:43 存檔）、`src/extract/youbike_model.py`（第 20–34 行，12/16 20:06 存檔）。

#### 執行順序：第 51 行只是「定義」，真正執行在 `insert_each` 裡

| 步驟 | 位置 | 發生什麼 |
|---|---|---|
| 1 | `youbike.py` 第 34 行 | `partition_rows` 驗完，`good` 是 `[(row_index, YoubikeStation 物件), ...]` |
| 2 | 第 38–39 行 | for 每一站，先 `station_detail = parse_station(station)`：物件轉成 10 個值的 tuple |
| 3 | 第 40–49 行 | DB 已經有這站（重播）：內容、batch 都相同就跳過，不同就整批丟錯 |
| 4 | 第 50 行 | `to_insert.append((i, station_detail))`：放進去的是轉好的 tuple |
| 5 | 第 51–59 行 | `def insert_response(station_detail):` 只建出函式，INSERT 一行都沒跑 |
| 6 | 第 61 行 | `insert_each(conn, to_insert, insert_response, rows, bad)`：`insert_response` 沒加 `()`，把函式本身交出去 |
| 7 | `quarantine.py` 第 152 行 | `for row_index, model in good:`：這裡的 `good` 就是 `to_insert`，`model` 是第 4 步的 tuple |
| 8 | 第 154–155 行 | 每站一個 `with conn.transaction()`（savepoint），裡面 `insert_one(model)`：這時才真的跑第 52–59 行的 INSERT，每站一次 |
| 9 | 第 156–159 行 | DB 擋下（`DB_ROW_ERRORS`）的只回滾那一列，加進 `bad`；其餘 `inserted += 1` |

#### `insert_one` 就是 `insert_response`：同一個函式，兩個名字

- 第 61 行傳進去之後，`insert_each` 的參數 `insert_one` 和 `insert_response` 指向同一個函式物件，沒有複製、也沒有包一層。
- 所以 `quarantine.py` 第 155 行 `insert_one(model)` 會直接跑進 `insert_response` 的內容，效果等於 `insert_response(model)`。
- 值的對應：`insert_each` 的 `model` → `insert_response` 的參數 `station_detail`。`batch_id`、`slot_time`、`conn` 不是參數，是借用 `load_youbike` 當下的值（巢狀函式看得到外層的變數）。
- 這和 12/17 那則「`validate` 是參數」是同一招：`quarantine.py` 不知道是哪個來源，呼叫端把「怎麼寫一列」的函式交給它。

```python
def shout(word):            # 對到 insert_response
    print(word.upper())

say = shout                 # 對到第 61 行把函式交給 insert_one：只是多一個名字
same = say is shout         # True：同一個函式物件
say("hello")                # 對到 quarantine.py 第 155 行：直接跑 shout 的內容
```

#### `parse_station` 在哪裡先跑：`insert_each` 裡叫 `model`，裝的卻是 tuple

- `insert_response` 從來沒有被「單獨」使用：它唯一的呼叫點是 `insert_each` 第 155 行，傳進去的是 `to_insert` 的第二項。`to_insert` 在第 50 行組的時候，第 39 行的 `parse_station` 已經跑完。
- `insert_each` 的變數名叫 `model`，是因為 `quarantine.py` 共用給 YouBike 和天氣，它不管裡面是什麼，只是原樣交給 `insert_one`。YouBike 傳的實際上是 `parse_station` 的 tuple，不是 pydantic model。要傳什麼，由呼叫端（第 50 行）決定。
- 第 59 行的 `*station_detail` 把 tuple 展開成 10 個值，前面接 `batch_id`、後面接 `slot_time`，剛好 12 個，對上 12 個 `%s`。

#### 從外面直接呼叫 `insert_response`：拿不到

- `insert_response` 寫在 `load_youbike` 裡面（第 51 行），是 `load_youbike` 的區域變數：每次跑到第 51 行才建出來，`load_youbike` 結束就不見。
- `from src.extract.youbike import insert_response` → `ImportError`（模組最外層沒有這個名字）；在 `youbike.py` 裡、`load_youbike` 外面寫 `insert_response(...)` → `NameError`。
- 就算拿得到也不能用：它要的 `conn`、`batch_id`、`slot_time` 都借自 `load_youbike`，離開就沒有。
- 想在外面單獨呼叫（例如測試直接測它），要搬到最外層、把 `conn`、`batch_id`、`slot_time` 改成參數，第 61 行交給 `insert_each` 的方式也要跟著改（例如再包一層只收一個參數的函式）。要不要這樣改由 Andrew 決定；12/18 只是問答，程式沒有改。

```python
def outer():                 # 對到 load_youbike
    tag = "X"
    def inner(n):            # 對到 insert_response：只存在 outer 裡
        print(tag, n)        # 借用 outer 的 tag，像 insert_response 借用 batch_id、slot_time
    inner(1)                 # 在 outer 裡可以呼叫

outer()
inner(1)                     # 在外面：NameError: name 'inner' is not defined
```

#### 如果 `station_detail` 收到的是沒經過 `parse_station` 的 model：不會當場報錯，最後整批失敗

假設 `to_insert` 放的是 `YoubikeStation` 物件而不是 tuple（現行程式不會這樣），12/18 實跑（session 臨時表 `LIKE response INCLUDING ALL`，跑完 rollback）的結果是一連串：

1. pydantic 物件用 `*` 展開，拿到的是 10 個「(欄位名, 值)」pair，例如 `('station_id', '1')`，不是 10 個值。
2. 數量剛好對上：`batch_id` ＋ 10 個 pair ＋ `slot_time` ＝ 12 個，配 12 個 `%s`，不會因為「數量不對」先擋下。
3. psycopg 把每個 pair 當成 PostgreSQL 的 record 送出。文字欄位不報錯，`station_id` 會變成 `"(station_id,1)"` 這種字串。
4. 到第一個數字欄位 `latitude` 才出錯：`InvalidTextRepresentation: invalid input syntax for type double precision: "(latitude,1.0)"`。
5. `InvalidTextRepresentation` 是 `DataError` 的子類別，`quarantine.py` 第 10 行 `DB_ROW_ERRORS` 包含 `DataError`，所以第 156 行接住，這一列被當成壞列加進 `bad`，`continue`。
6. 每一站都一樣失敗，壞列 100%，超過 `BAD_RATIO_LIMIT = 0.01`（第 7 行），第 62 行 `finish_quarantine` 裡的 `check_bad_ratio` 丟錯，外層交易還沒 commit，整批回滾。

重點：傳錯東西看起來會像「每一站資料都壞了」的資料品質問題，不像程式寫錯。真的遇到時，從 `bad` 的錯誤訊息裡出現 `"(latitude,1.0)"` 這種「欄位名包在值裡」的字樣認出來。

#### `validate(valid_rows)` 回傳的實際資料：list 裡是 `YoubikeStation` 物件，不是 dict

`validate` 是 `youbike.py` 第 34 行傳進來的 `YoubikeStations.validate_python`（`youbike_model.py` 第 34 行，`TypeAdapter(List[YoubikeStation])`），所以 `quarantine.py` 第 69、91 行的 `models` 是 list，每個元素是一個 `YoubikeStation` 物件。

12/18 從 DB 最新一批 raw（slot_time 2026-12-18 13:00 台北）取前 2 站實跑，第 1 站前後對照：

驗證前（`valid_rows[0]`，dict，官網原樣，18 個欄位）：

```
{'sno': '500101001', 'sna': 'YouBike2.0_捷運科技大樓站', 'sarea': '大安區', 'mday': '2026-12-18 12:58:02',
 'ar': '復興南路二段235號前', 'sareaen': 'Daan Dist.', 'snaen': 'YouBike2.0_MRT Technology Bldg. Sta.',
 'aren': 'No.235， Sec. 2， Fuxing S. Rd.', 'act': '1', 'srcUpdateTime': '2026-12-18 12:58:52',
 'updateTime': '2026-12-18 12:58:52', 'infoTime': '2026-12-18 12:58:02', 'infoDate': '2026-12-18',
 'Quantity': 28, 'available_rent_bikes': 16, 'latitude': 25.02605, 'longitude': 121.5436, 'available_return_bikes': 11}
```

驗證後（`models[0]`，`YoubikeStation` 物件，10 個欄位）：

```
YoubikeStation(station_id='500101001', station_name='YouBike2.0_捷運科技大樓站', station_area='大安區',
               latitude=25.02605, longitude=121.5436, quantity=28, available_rent_bikes=16,
               available_return_bikes=11, station_active='1',
               source_update_time=datetime.datetime(2026, 12, 18, 4, 58, 52, tzinfo=datetime.timezone.utc))
```

| | 驗證前 `valid_rows[i]` | 驗證後 `models[i]` |
|---|---|---|
| 型別 | dict | `YoubikeStation` 物件（印出來是 `YoubikeStation(...)`，不是 `{...}`） |
| 欄位數 | 18 | 10：`mday`、`ar`、`sareaen`、`snaen`、`aren`、`updateTime`、`infoTime`、`infoDate` 沒寫在 model 裡，丟掉 |
| 欄位名 | 來源名：`sno`、`sna`、`Quantity`、`act`、`srcUpdateTime` | model 名（`youbike_model.py` 第 22–31 行的 alias）：`station_id`、`station_name`、`quantity`、`station_active`、`source_update_time` |
| 時間 | 台北時間字串 `'2026-12-18 12:58:52'` | UTC 的 `datetime(2026, 12, 18, 4, 58, 52)`（第 31 行 `taipei_to_utc`，12:58 減 8 小時） |
| 取值 | `row["sno"]` | `model.station_id`；寫 `model["station_id"]` 會 `TypeError` |
| 要 dict | 本來就是 | `model.model_dump()`（鍵是 model 名，時間仍是 datetime）；現行程式沒用到 |

所以後面一律用「點」取值：`station_key` 的 `station.station_id`（第 31 行）、`parse_station` 的 `station.station_name`（第 15 行）。`parse_station` 再把這 10 個屬性照 INSERT 欄位順序排成 tuple，才交給 `insert_response`。

#### `validate_python(body)` 出來的是一個 list、每個包含所有欄位？三處要修正（12-18 補）

問題（Andrew 12/18）：所以我 `validate_python(body)` 出來的會是一個 list，每個 list 包含所有欄位資訊對嗎？

大方向對（出來是 list、一站一個），但三處要修正：

| 說法 | 實際 | 依據 |
|---|---|---|
| 傳 `body` | 傳的是 `rows`。`body` 是整份 JSON 文字，要先 `rows = loads(body)` 解開成 list of dict，再交給驗證 | `youbike.py` 第 27 行 `loads`、第 34 行 `partition_rows(rows, YoubikeStations.validate_python, ...)` |
| 直接 `validate_python(body)` | 文字不是 list，丟 `ValidationError`（`list_type`）；想直接吃文字要用 `validate_json(body)`，結果和先 `loads` 再 `validate_python` 一樣，現行程式沒用 | TypeAdapter 宣告的是 `List[...]`（`youbike_model.py` 第 34 行） |
| 「每個 list」 | 外層只有一個 list，每個元素是一站的 `YoubikeStation` 物件 | 同上 |
| 「包含所有欄位」 | 只留 model 寫的 10 個欄位，官網 18 個裡另外 8 個丟掉；欄位改成 model 名（`sno` → `station_id`），時間轉 UTC | `youbike_model.py` 第 22–31 行；上一小節的實際資料 |

```python
from json import loads
from typing import List
from pydantic import BaseModel, Field, TypeAdapter

class Book(BaseModel):                       # 對到 YoubikeStation：只寫 1 個欄位
    book_id: str = Field(alias="bid")

Books = TypeAdapter(List[Book])              # 對到 YoubikeStations

body = '[{"bid": "A1", "note": "x"}, {"bid": "A2", "note": "y"}]'   # 對到 raw_bytes 的 body：文字

rows = loads(body)                           # 第 27 行：先解開成 list of dict
models = Books.validate_python(rows)         # 第 34 行：一個 list，2 個 Book，各只剩 book_id
same = Books.validate_json(body)             # 直接吃文字要用 validate_json
# Books.validate_python(body)                # 把文字當 list 驗：ValidationError（list_type）
```

核對依據：`src/extract/youbike.py`（12/16 20:02:49 存檔）、`src/extract/quarantine.py`（12/17 16:43:46）、`src/extract/youbike_model.py`（12/16 20:06:34），12/18 讀取。實跑（Youbike/.venv 的 Python，scratchpad 一次性腳本）：唯讀連線讀正式庫最新 raw_bytes 一批，取前 2 站驗證，印出上面兩段資料；`*YoubikeStation 物件` 展開成 12 個值、前兩個是 `('station_id', '1')`；用 session 臨時表 `LIKE response INCLUDING ALL` 模擬傳錯的 INSERT，錯誤是 `InvalidTextRepresentation`（`(latitude,1.0)`），跑完 rollback，正式 response 表沒有寫入；`issubclass(InvalidTextRepresentation, DataError)` 是 True；`BAD_RATIO_LIMIT = 0.01`。12-18 補的小節：用專案的 `YoubikeStations` 和一筆合成 JSON（含多一個 `mday` 欄位）實跑：`validate_python(loads(body))` 回傳 list、元素是 `YoubikeStation`、`model_dump()` 10 個欄位；`validate_json(body)` 結果相同；`validate_python(body)` 丟 `ValidationError`，type 是 `list_type`。`ImportError`／`NameError` 與「同一個函式物件」為 Python 作用範圍的一般行為，範例沒有另外實跑。程式沒有改、沒跑測試（留到「幫我檢查」）。本筆記不增加驗收完成數。

### 2026-12-18：`row_index` 怎麼找回壞站：位置在分開前就定好、raw 一份只有一列、表的列順序 vs 值裡面的順序

問題（Andrew 12/18）：`row_index` 來自 error 的排序，怎能肯定它和 DB 一致？拿 `row_index` 去 DB 找，不見得找得到 bad row？error 是遞增還是遞減排序？`row_index` 是 3，找到來源和 id，但「第三筆」的前提是知道排序方式？JSON 沒有排序，DB 有？1831 站放在一起，是不是代表 good／bad 沒解決問題？分開之後 `row_index` 為什麼還找得到資料？DB 沒有 `row_index` 欄位，只能靠順序找？

位置：`src/extract/quarantine.py`（12/18 14:06 存檔，`write_quarantine` 已合進 `finish_quarantine`）的 `errors_by_row`（第 30–59 行）、`partition_rows`（第 61–105 行）、`insert_each`（第 138–149 行）、`finish_quarantine`（第 151 行起）；`src/extract/youbike.py` 第 27、34、62 行。

#### 整理後的理解（Andrew 12/18 的說法，加兩處修正）

1. 解析後一份 JSON 變成一大堆站：`rows = loads(body)`，12/18 最新一批 1831 站。
2. 以前一站壞掉會讓好站一起被拒；現在第一、二關把壞站挑出去、第三關每站一個 savepoint，好站照常寫進 `response`，壞站進 `ops.quarantine_records`。只有壞站超過 1%（`BAD_RATIO_LIMIT`，1831 站約 18 站）才整批擋，那是當初定的取捨（判斷是來源整個出問題）。
3. 修正：想知道壞站的資訊，先看 `ops.quarantine_records`，它已經存了那一站的原文（`source_row`）和原因（`error_message`），不一定要回 raw。只有要對照官網最原始的內容時才回 `raw_bytes.body`：`source_row` 經過 `clean_json`，`\u0000`、NaN 會被換掉。
4. 修正：JSON 陣列的 index 在「同一份 raw」裡是固定的。官網每次抓的順序可能不同，所以 `row_index` 一定和 `artifact_id` 成對用，只在那一份 `body` 裡找。

#### 兩層：raw 一份一列，解析後一站一列

| 層 | 存什麼 | 一份 JSON 變成幾列 | 會不會被壞站拖累 |
|---|---|---|---|
| raw（`raw_bytes`） | 官網回傳的整份原文，`body` 是 `bytea`，原封不動 | 1 列（12/18 實例 `id = 4271`，`body` 裡 1831 站） | 不會：驗證之前就獨立 commit，裡面有壞站也照存 |
| 解析後（`response`） | 一站一列 | 1831 列（`id = 4271` 那批實數 1831） | 不會：這一層才分 good／bad |

raw 故意存一整份，是為了保留「官網當時到底給了什麼」，重播、查證都從這裡來；`row_index` 找得回壞站，也是因為整份原文都還在。

#### `row_index` 是哪裡的第幾個：分開之前就定好，之後只是跟著走

- 不是「錯誤的排序」：每筆 pydantic 錯誤自己帶著位置 `loc`，例如 `(3, 'Quantity')` 是第 3 列的 `Quantity`。`errors_by_row` 第 41 行拿 `loc[0]` 這個「值」當 dict 的 key，錯誤遞增、遞減、亂序都一樣分到對的列。pydantic 實際上照 list 順序驗，錯誤通常是遞增，但程式不依賴它。
- 唯一在意順序的是 `check_bad_ratio` 第 20 行 `sorted(bad, ...)`：自己照 `row_index` 由小到大排，只為了錯誤訊息列出最前面幾筆，不改 `rows`。
- 第一關驗的是「沒分開的整份 `rows`」（第 69 行），所以錯誤位置就是原文陣列的位置。

用 6 站追一遍（第 1、3 站欄位壞，第 2、4 站站號重複）：

| 步驟 | 位置 | 手上的東西 | `row_index` 從哪來 |
|---|---|---|---|
| 0 | `youbike.py` 第 27 行 | `rows = loads(body)`，位置 0～5 | 這時就定了：原文陣列的位置 |
| 1 | `quarantine.py` 第 69、72、77 行 | 第一關驗整份 `rows`，錯誤 `loc[0]` 是 1、3 | 驗的是沒分開的 `rows` → `bad` 收 `(1, …)`、`(3, …)` |
| 2 | 第 79–82 行 | `valid_index = [0, 2, 4, 5]` | 記住剩下的好站原本是第幾個 |
| 3 | 第 85–91 行 | `valid_rows` 只剩 4 站，重新從 0 數 | 這裡的位置被打亂，程式不拿它當 `row_index`；第 91 行的第二次驗證不在 try 裡，萬一出錯直接整批丟出，不會寫錯位置 |
| 4 | 第 100–104 行 | 第二關 `zip(valid_index, models, keys)` | 取 `valid_index` 的 2、4（原文位置），不是 `valid_rows` 裡的 1、2 → `bad` 收 `(2, …)`、`(4, …)`；`good` 收 `(0, model)`、`(5, model)` |
| 5 | `insert_each` 第 141、146 行 | 第三關 DB 擋下 | 用 `good` 裡帶著的 `row_index` |
| 6 | `finish_quarantine` | 寫進 quarantine | 上面帶過來的值，加上 `artifact_id` |

分開只發生在程式執行時的 list 裡；`row_index` 一路以 `(row_index, …)` 和那一站綁在同一組，沒有重算；raw 原文從頭到尾沒被拆開或刪掉。

```python
rows = ["A", "B壞", "C", "D壞", "E"]           # 原文，位置 0～4
invalid = {1: "壞", 3: "壞"}                    # 第一關：位置來自整份 rows

valid_index = []
valid_rows = []
for row_index in range(len(rows)):
    if row_index not in invalid:
        valid_index.append(row_index)           # 記原文位置：[0, 2, 4]
        valid_rows.append(rows[row_index])      # 重新編號：["A", "C", "E"]，"E" 在這裡是第 2 個

for row_index, value in zip(valid_index, valid_rows):
    original = rows[row_index]                  # "E" 拿到的 row_index 是 4，回原文取還是 "E"
```

```python
errors = [                                    # 故意遞減：第 3 列的錯排在第 1 列前面
    {"loc": (3, "Quantity"), "msg": "should be >= 0"},
    {"loc": (1, "sno"), "msg": "Field required"},
]

errors_of_row = {}
for e in errors:
    row_index = e["loc"][0]                   # 位置從錯誤自己身上拿，不看它排第幾；對到第 41 行
    if row_index not in errors_of_row:
        errors_of_row[row_index] = []
    errors_of_row[row_index].append(e["msg"])
```

#### DB 沒有「第幾列」欄位，怎麼靠順序找：表的列順序 vs 值裡面的順序

- `row_index` 存在 `ops.quarantine_records`（欄位：`source, artifact_id, row_index, source_row, error_message, run_id, ingestion_time`）；`raw_bytes` 和 `response` 都沒有這個欄位，也不需要。
- 找的時候分兩步：

```
ops.quarantine_records         artifact_id = 4271, row_index = 3
        │ 第一步：用 id 找，不靠順序
        ▼
raw_bytes WHERE id = 4271      只有 1 列，body 是 bytea：
                               '[{站0}, {站1}, {站2}, {站3}, {站4}, ... 共 1831 個]'
        │ 第二步：靠順序找，但這是 body「裡面」的順序
        ▼
body 陣列的第 3 個              {站3}
```

- 「DB 的順序不穩定」說的是表裡「多列之間」：`SELECT` 沒加 `ORDER BY` 時列的先後不保證。如果 1831 站存成 1831 列又沒有位置欄位，確實找不回來。
- 但這 1831 站是「一列裡的一個值」（`bytea`，一串 bytes）。DB 存一個值就是原封不動存那串 bytes，不會調換裡面的內容；`src`、`dags` 裡也沒有任何 `UPDATE raw_bytes` 或 `DELETE`。
- JSON：陣列 `[...]` 有順序，沒順序的是物件 `{...}` 的 key。`row_index` 用的是陣列位置；`loads` 照文字先後解開，同一份 `body` 每次解開第 3 個都是同一站。
- `row_index` 從 0 數：3 是文字裡第 4 個 `{...}`。
- `response` 也沒有 `row_index`：壞站本來就沒寫進去；好站在 `response` 要用站號＋`slot_time` 找，不是用位置。
- 天氣的 `row_index` 是 `weather.body` 裡 `cwaopendata.dataset.Station` 這個陣列的位置（`weather_model.py` 第 37 行、`weather.py` 第 32 行），不是最外層。

```sql
SELECT convert_from(body, 'UTF8')::jsonb -> 3      -- -> 3：陣列的第 3 個（從 0 數），照 JSON 文字順序
FROM raw_bytes
WHERE id = 4271;                                    -- artifact_id：主鍵，只找到一列，不用排序
```

```python
from json import loads

def find_bad_row(conn, artifact_id, row_index):
    raw = conn.execute("SELECT body FROM raw_bytes WHERE id = %s", (artifact_id,)).fetchone()
    rows = loads(raw[0])          # 和 youbike.py 第 27 行同一個解法，順序一樣
    return rows[row_index]        # 原始 JSON 陣列的第 row_index 個（從 0 數）
```

核對依據：`src/extract/quarantine.py`（12/18 14:06:54 存檔）、`src/extract/youbike.py`（12/16 20:02:49）、`src/extract/weather.py`（12/16 20:08:57）、`src/extract/weather_model.py`（12/17 14:08:28），12/18 讀取。實跑（Youbike/.venv 的 Python，scratchpad 一次性腳本，正式庫唯讀連線）：`ops.quarantine_records` 目前 0 筆，沒有真實壞站可以對；用專案的 `partition_rows`＋`YoubikeStations` 跑 6 站合成資料（第 1、3 站 `Quantity` 壞，第 2、4 站站號重複），`bad` 的 `row_index` 是 1、3、2、4，拿去重新 `loads(body)` 取都和原文相同，`good` 是 0、5；`raw_bytes.body` 型別是 `bytea`；`id = 4271` 的 `body` 陣列長度 1831，它的 batch 在 `response` 有 1831 列；同一份 raw 用 SQL `::jsonb -> 3` 和 Python `loads(body)[3]` 取到的都是站號 `500101004`、內容相同；`src`、`dags` 搜不到 `UPDATE raw_bytes`、`DELETE FROM raw`。錯誤倒序的範例為讀碼推論，沒有另外實跑。程式沒有改、沒跑測試（留到「幫我檢查」）。本筆記不增加驗收完成數。

## 12. 串流與 Kafka 觀念

### 2026-12-24 Kafka 是什麼：用 raw_bytes 和重播來對照

專案沒有用 Kafka，這則只整理觀念，沒有實作過。

#### 主題重點

- 批次：時間到了才去抓一整份。專案每 30 分鐘抓一次，就是批次。
- 串流：資料一直來，一筆一筆送進 Kafka，處理的程式也一直在讀。
- Kafka 可以想成一本只能往後加的紀錄簿：送資料的人（producer）往後寫，讀資料的人（consumer）照順序讀，讀過不會把那一筆刪掉。

#### 名詞對照

| Kafka | 專案裡最像的東西 | 差在哪裡 |
|---|---|---|
| topic：同一類訊息放在一起 | `raw_bytes` 表 | topic 通常設保存期限，過期就刪，不管有沒有人讀過；`raw_bytes` 沒有設期限 |
| offset：訊息在紀錄簿裡的位置 | 用 `slot_time` 判斷哪一格做過 | offset 是每個 partition 各自往上數的編號；讀到哪裡由 consumer 自己提交（commit） |
| 從舊的 offset 重讀 | 用已存的 raw 重播 | 觀念一樣；但 Kafka 只能重讀還沒過期的訊息 |
| 同一則訊息可能處理兩次 | 重播時跳過寫過的站，`UNIQUE` 當最後一道 | 觀念一樣：重複處理的結果要和處理一次相同 |

#### 專案裡沒有、要新學的兩個

- **partition**：一個 topic 可以切成好幾份，讓多個程式分工。只保證「同一份裡面」照順序，不保證整個 topic 照順序。要讓同一站照順序，就用站號當 key，同一個 key 會進同一份（partition 數量不變時）。
- **consumer group**：同一組的 consumer 分著讀，一份 partition 同時只給組裡的一個。partition 有 6 份，開 8 個 consumer，會有 2 個沒事做。

#### 處理到一半當掉：先提交位置還是先處理

| 順序 | 當掉時會怎樣 | 名稱 |
|---|---|---|
| 先提交位置，再處理 | 位置已經往後，那幾筆沒處理到：會漏 | at-most-once（最多一次） |
| 先處理，再提交位置 | 接手的人從舊位置重讀：會重複 | at-least-once（至少一次） |

要不漏也不重複，常用的做法是「先處理再提交」，加上寫入時防重複。下面用咖啡店訂單示範防重複的寫法：

```python
def handle(conn, message):
    # order_id 是主鍵：同一則訊息第二次進來，DB 會跳過，不會多一筆
    conn.execute(
        "INSERT INTO coffee_orders (order_id, cups) VALUES (%s, %s) ON CONFLICT (order_id) DO NOTHING",
        (message["order_id"], message["cups"]))
    conn.commit()             # 先確定資料寫進 DB


def run(consumer, conn):
    for message in consumer:
        handle(conn, message)
        consumer.commit()     # 再告訴 Kafka「讀到這裡了」；這行之前當掉，下次會重讀同一則
```

#### 專案為什麼不用 Kafka

- 官方是一個網址，去抓才有資料，不會主動送過來；專案每 30 分鐘抓一份，一份約 1,800 站。
- Airflow 排程加 raw 重播已經夠用。多一套 Kafka 要多顧一個服務，卻不會讓資料更新得更快。
- 什麼情況才值得換：來源會主動一直送（例如每站每秒回報一次），而且好幾個程式要同時讀同一份資料。

#### 自己練的四題

1. 專案為什麼不用 Kafka？
2. 改成每站每秒回報一次，資料流怎麼改？partition 的 key 用什麼？
3. 處理到一半當掉，怎麼不漏也不重複？
4. 資料晚到 10 分鐘，那一小時的統計怎麼辦？（提示：用觀測時間分小時，不用收到的時間；再決定要等多久、晚到的要不要重算）

核對依據：Kafka 官方設計文件的 Message Delivery Semantics（預設至少一次、兩種提交順序的差別）與保存期限的原始碼說明，12/24 查。partition、key 與 consumer 數量的說明是一般觀念，這次沒有逐條對官方文件。專案的部分：`src/extract/youbike.py`、`sql/practice/raw_response.sql` 的 `UNIQUE`，12/24 讀取。範例沒有實跑，`consumer` 是示意，沒有指定套件。程式沒有改。本筆記不增加驗收完成數。

## 13. 事故檢討（postmortem）

公司出過事故之後會寫一份檢討：發生什麼、影響多大、怎麼發現、根本原因、之後怎麼避免。重點是找出流程或系統的缺口，不怪人（blameless）。

### 2026-12-24 內建碟滿，Airflow 的 dag-processor 掛掉

**摘要**：電腦的內建碟幾乎被系統的 swap 檔吃滿，Airflow（當時用 standalone 模式跑）的 dag-processor 寫 log 時遇到 `No space left on device`（Errno 28）就停了。排程照跑，但這段時間新存的 DAG 不會生效。

**時間線**
| 時間 | 事件 |
|---|---|
| 12-24 白天 | macOS 的 fseventsd 漏記憶體，約 42 GB 被換到 swap，swap 長到 43 GB 左右；內建碟只剩約 3 GB |
| 13:29 | dag-processor 寫 log 失敗、程序變成 defunct；scheduler 照舊跑已載入的 DAG |
| 18:36 | 開發時才發現（約 5 小時後），不是監控通知的 |
| 18:45 | 定下規則：內建碟低於 10 GB 就暫停測試、建映像、派 agents 這類工作 |
| 19:29 | 重開機：swap 歸零，內建碟回到約 60 GB，Airflow 重新起來，之後的排程照常 |

**影響**
- 資料：擷取與 dbt 照常跑，沒有掉資料（raw 先 commit 的設計沒受影響）。
- 開發：約 6 小時內存進 dags/ 的改動不會被載入；當天的測試與演練被迫暫停。

**根本原因**
1. 直接原因：內建碟空間不夠，寫 log 失敗。
2. 為什麼會滿：swap 檔跟著記憶體洩漏一直長，Finder 跟 `du` 都看不到它佔的空間，只有重開機收得回來。
3. 為什麼 5 小時才發現：standalone 模式把 api-server、scheduler、dag-processor 塞在同一個程序裡，其中一個掛掉，其他照常，也沒有任何東西檢查它還活著。

**做得好的地方**：raw 先 commit、擷取跟轉換分開，所以 dag-processor 掛掉沒有掉資料。

**之後的改善**
| 項目 | 狀態 |
|---|---|
| 開工前先看內建碟，低於 10 GB 就暫停 | 已做（12-24） |
| Phase 8 的 Docker 版把 Airflow 拆成 api-server、scheduler、dag-processor 三個容器，各有 healthcheck 和自動重啟 | Docker 版已做；正式環境仍是本機 standalone，還沒換過去 |
| Docker 的映像、資料卷放外接碟，不佔內建碟 | 已做（12-25） |
| 正式環境的 dag-processor 還活著嗎、內建碟剩多少，要有通知 | 還沒做 |

**學到的**：服務「有在跑」不等於「每個元件都健康」；沒有健康檢查的元件，掛掉就只能靠人碰巧發現。

面試可能問：「說一次你遇到的線上事故，你怎麼處理、之後怎麼避免？」可以照上面的時間線、根本原因（問三層為什麼）、改善項目回答。
