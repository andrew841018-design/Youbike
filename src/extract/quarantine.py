import math
from collections import Counter
from psycopg.types.json import Jsonb
from pydantic import ValidationError
from psycopg.errors import CheckViolation, DataError

BAD_RATIO_LIMIT = 0.01  # 壞列「超過」1% 就整批擋
SUMMARY_ROWS = 3        # 整批擋的錯誤訊息只列前幾筆
# 寫 DB 時單列被擋的錯：CHECK、型別或值、\u0000；孤立 surrogate 在送出前編碼就會失敗
DB_ROW_ERRORS = (CheckViolation, DataError, UnicodeEncodeError)

def check_bad_ratio(bad, total_count):
    """ 壞列比例「超過」門檻就丟錯，整批擋。
        錯誤訊息會被寫進 run_status.error_code：壞列數，再附前幾筆壞列的位置和原因 """
    bad_ratio = len(bad) / total_count
    if bad_ratio <= BAD_RATIO_LIMIT:
        return

    # 照 row_index 排序，挑最前面幾筆放進訊息
    bad_sorted = sorted(bad, key=lambda bad_row: bad_row[0])
    details = []
    for row_index, _, message in bad_sorted[:SUMMARY_ROWS]:
        details.append(f"row {row_index}: {message}")

    detail_text = "; ".join(details)
    summary = f"{len(bad)}/{total_count} rows bad, over {BAD_RATIO_LIMIT:.0%}; {detail_text}"
    cleaned_summary = clean_text(summary)
    raise ValueError(cleaned_summary)

def errors_by_row(error):
    """ 整份驗證的錯誤，照「第幾列」分組成 {row_index: 訊息}。
        有任何錯誤不在某一列裡（例如整份不是陣列、陣列是空的）→ 回傳 None，整批擋 """
    errors_of_row = {}
    for e in error.errors():
        loc = e["loc"]  # 錯誤位置，例如 (5, 'ObsTime', 'DateTime') 是第 5 列的 ObsTime.DateTime

        # 位置是空的：錯在整份資料本身（例如不是陣列）
        if len(loc) == 0 or not isinstance(loc[0], int):
            return None

        row_index = loc[0]
        cols = loc[1:]
        if len(cols) == 0:
            path = "row"  # 整列本身就錯（例如這列是 null），沒有欄位名稱
        else:
            field_path = []
            for col in cols:
                field_path.append(str(col)) # 例如 ObsTime.DateTime
            path = ".".join(field_path)  # 例如 ObsTime.DateTime

        # 同一列可能有好幾個錯（例如站號和時間都壞），先收在同一個 list
        if row_index not in errors_of_row:
            errors_of_row[row_index] = []
        errors_of_row[row_index].append(f"{path}: {e['msg']}")

    # quarantine 一列只存一筆：同一列的錯誤接成一句，同一個 dict 的值從 list 換成字串
    for row_index, messages in errors_of_row.items():
        errors_of_row[row_index] = "; ".join(messages)
    return errors_of_row

def partition_rows(rows, validate, key):
    """ 第一關：整份驗；有錯就照錯誤的位置把壞列分出去，剩下的再驗一次拿結果
        第二關：驗過的列裡，key 出現超過一次的那幾列全部分出去（不知道哪一列才對）
        回傳 good = [(row_index, model)]、bad = [(row_index, 原始row, 訊息)] """
    bad = []

    # 第一關：整份驗
    try:
        models = validate(rows)
        valid_index = list(range(len(rows)))  # 全部通過
    except ValidationError as error:
        invalid = errors_by_row(error)
        if invalid is None:
            raise  # 不是某幾列壞，是整份格式壞了，整批擋

        for row_index, message in invalid.items():
            bad.append((row_index, rows[row_index], message))

        valid_index = []
        for row_index in range(len(rows)):
            if row_index not in invalid:
                valid_index.append(row_index)

        # 整份驗失敗時拿不到任何結果，剩下的好列要再驗一次
        valid_rows = []
        for row_index in valid_index:
            valid_rows.append(rows[row_index])
        if len(valid_rows) == 0:
            models = []
        else:
            models = validate(valid_rows)

    # 第二關：先算出每列的 key（只算一次），再數每個 key 出現幾次
    keys = []
    for model in models:
        keys.append(key(model))
    key_count = Counter(keys)  # {key: 出現次數}

    good = []
    for row_index, model, model_key in zip(valid_index, models, keys):
        if key_count[model_key] > 1:
            bad.append((row_index, rows[row_index], f"duplicate key: {model_key}"))
        else:
            good.append((row_index, model))
    return good, bad

def clean_text(text):
    """ PostgreSQL 的 text／jsonb 存不了 \\u0000 和孤立 surrogate，換成看得到的跳脫文字 """
    text = text.replace("\x00", "\\u0000")
    # 孤立 surrogate 編不成 UTF-8：backslashreplace 會把它換成 \ud800 這種文字
    utf8_bytes = text.encode("utf-8", "backslashreplace")
    return utf8_bytes.decode("utf-8")

def clean_json(value):
    """ 遞迴清理原文，讓它存得進 jsonb：字串照 clean_text；NaN／Infinity 換成字串 """
    if isinstance(value, str):
        return clean_text(value)

    if isinstance(value, float):
        if math.isfinite(value):
            return value
        return str(value)  # NaN、Infinity

    if isinstance(value, dict):
        cleaned = {}
        for k, v in value.items():
            cleaned[clean_text(k)] = clean_json(v)
        return cleaned

    if isinstance(value, list):
        cleaned = []
        for v in value:
            cleaned.append(clean_json(v))
        return cleaned

    return value  # 整數、布林、null

def write_quarantine(conn, source, artifact_id, row_index, source_row, error_message, run_id=None):
    cleaned_row = clean_json(source_row)
    row_json = Jsonb(cleaned_row)  # 告訴 psycopg 這個值要存成 jsonb
    cleaned_message = clean_text(error_message)
    conn.execute(
        """
        INSERT INTO ops.quarantine_records (source, artifact_id, row_index, source_row, error_message, run_id)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (source, artifact_id, row_index) DO NOTHING
        """, (source, artifact_id, row_index, row_json, cleaned_message, run_id))

def insert_each(conn, good, insert_one, rows, bad):
    """ 第三關：每列一個 savepoint 呼叫 insert_one(model)；DB 擋下的只回滾那一列、加進 bad。回傳寫入幾列 """
    inserted = 0
    for row_index, model in good:
        try:
            with conn.transaction():
                insert_one(model)
        except DB_ROW_ERRORS as error:
            original_row = rows[row_index]
            bad.append((row_index, original_row, str(error)))
            continue
        inserted += 1
    return inserted

def finish_quarantine(conn, source, artifact_id, rows, bad, run_id=None):
    """ 寫完再檢查一次門檻（超過就丟錯，還沒 commit，這批一起回滾）；沒超過就把壞列寫進 quarantine """
    check_bad_ratio(bad, len(rows))
    for row_index, row, message in bad:
        write_quarantine(conn, source, artifact_id, row_index, row, message, run_id)
