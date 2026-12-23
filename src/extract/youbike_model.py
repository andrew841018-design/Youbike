from typing import Annotated,List
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from pydantic import BaseModel,ConfigDict,Field,TypeAdapter,BeforeValidator

def taipei_to_utc(value):
    """ 來源是台北時間字串 "2026-12-16 15:00:00"，轉成 UTC；不是字串就原樣交給 strict 檢查擋 """
    if not isinstance(value, str):
        return value

    # 格式不對（斜線、多了字元）strptime 會丟 ValueError，pydantic 會把它變成這一列的驗證錯誤
    local_time = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    taipei_time = local_time.replace(tzinfo=ZoneInfo("Asia/Taipei"))
    try:
        return taipei_time.astimezone(timezone.utc)
    except OverflowError as error:
        # 例如 0001-01-01 換成 UTC 會超出範圍；pydantic 只把 ValueError 變成驗證錯誤，所以轉一次
        raise ValueError(str(error)) from error

class YoubikeStation(BaseModel):
    model_config = ConfigDict(strict=True)
    station_id: str = Field(alias="sno", pattern=r"\S", description="Station number")# non-empty string
    station_name: str = Field(alias="sna", pattern=r"\S", description="Station name")# non-empty string
    station_area: str = Field(alias="sarea", pattern=r"\S", description="Station area")
    latitude: float
    longitude: float
    quantity: int = Field(alias="Quantity", ge=0, description="Total quantity of bikes at the station")
    available_rent_bikes: int = Field(ge=0, description="Number of bikes available for rent")
    available_return_bikes: int = Field(ge=0, description="Number of bikes available for return")
    station_active: str = Field(alias="act", pattern=r"\S", description="Station active status")# non-empty string
    source_update_time: Annotated[datetime, BeforeValidator(taipei_to_utc)] = Field(alias="srcUpdateTime", description="Source update time, converted to UTC")

""" check every station at same time, each station is on the list"""
YoubikeStations = TypeAdapter(Annotated[List[YoubikeStation], Field(min_length=1)])
