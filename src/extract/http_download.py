import requests
from time import monotonic

def download(url:str, budget_second:int=30, size_limit:int=5*1024*1024, timeout=(5,30))->bytes:
    if url is None or url == "":
        raise ValueError("URL is None or empty")
    start_time = monotonic()
    buffer = bytearray()
    with requests.get(url,stream=True,timeout=timeout) as response:#timeout=(連線逾時, 讀取逾時)，由呼叫的來源決定
        if response.status_code != 200:
            raise requests.HTTPError(f"Request failed with status code: {response.status_code}", response=response)
        for chunk in response.iter_content(chunk_size=1024*64):
            if len(buffer)+len(chunk)>size_limit:
                raise ValueError("Response size limit exceeded")
            if monotonic()-start_time>=budget_second:
                raise TimeoutError("Time limit exceeded")
            buffer.extend(chunk)
    return bytes(buffer)
