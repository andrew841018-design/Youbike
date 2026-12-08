from datetime import date
from typing import Annotated,List,Literal,Optional
from pydantic import BaseModel,ConfigDict,Field,BeforeValidator,model_validator

def parse_yyyymmdd(value):
    # 官方的西元日期是 8 位數字，例："20261010"；格式不對、或不是真的日期（例："20260230"）就拒絕
    if not (isinstance(value, str) and len(value) == 8 and value.isdigit()):
        raise ValueError(f"西元日期要是 8 位數字 YYYYMMDD：{value!r}")
    return date(int(value[:4]), int(value[4:6]), int(value[6:]))

def parse_day_off(value):
    # 是否放假只有兩種值："2" 放假、"0" 上班；其他值整份拒絕
    if value == "2":
        return True
    if value == "0":
        return False
    raise ValueError(f"是否放假只能是 0 或 2：{value!r}")

def blank_to_none(value):
    # 備註是空的，代表那天沒有備註
    if value is None:
        return None
    value = value.strip()
    return value or None

# isoweekday() 的 1～7 對到官方檔案的星期寫法
WEEKDAY_TEXT = {1: "一", 2: "二", 3: "三", 4: "四", 5: "五", 6: "六", 7: "日"}

class Office_Calendar_Day(BaseModel):
    """ 官方 CSV 的一列：西元日期、星期、是否放假、備註 """
    model_config = ConfigDict()
    local_date: Annotated[date, BeforeValidator(parse_yyyymmdd)] = Field(alias="西元日期", description="台北當地日期")
    weekday: Literal["一","二","三","四","五","六","日"] = Field(alias="星期", description="只拿來核對，不存進表")
    is_day_off: Annotated[bool, BeforeValidator(parse_day_off)] = Field(alias="是否放假", description="政府行政機關放假（2）")
    note: Annotated[Optional[str], BeforeValidator(blank_to_none)] = Field(default=None, alias="備註", description="官方備註，例：國慶日、補假")

    @model_validator(mode="after")
    def weekday_matches_date(self):
        # 檔案寫的星期要跟日期算出來的一樣
        real = WEEKDAY_TEXT[self.local_date.isoweekday()]
        if self.weekday != real:
            raise ValueError(f"{self.local_date} 是星期{real}，檔案寫星期{self.weekday}")
        return self

class Office_Calendar(BaseModel):
    """ 一個年份的日曆檔：建立時把要的年份一起傳進去，例：Office_Calendar(year=2026, days=每一列的 dict)；不要求整年，少的日子由下游對帳檢查 """
    year: int
    days: List[Office_Calendar_Day] = Field(min_length=1)

    @model_validator(mode="after")
    def whole_year(self):
        # 1. 每一列都在要的那一年
        for day in self.days:
            if day.local_date.year != self.year:
                raise ValueError(f"{day.local_date} 不在 {self.year} 年")
        # 2. 日期不重複
        dates = [day.local_date for day in self.days]
        if len(set(dates)) != len(dates):
            raise ValueError("同一個日期出現兩次")
        return self
