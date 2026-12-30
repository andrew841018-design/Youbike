# 呼叫 Metabase 的 API。位址和帳密由 docker-compose.yml 的 dashboard-init 給
import os

import requests

URL = "http://metabase:3000/api"


def call(method, path, token=None, body=None):
    headers = {}
    if token is not None:
        headers["X-Metabase-Session"] = token
    response = requests.request(method, URL + path, json=body, headers=headers, timeout=300)
    if not response.ok:
        raise RuntimeError(f"Metabase {method} {path} 回 {response.status_code}：{response.text[:500]}")
    return response.json()


def login():
    account = {
        "username": os.environ["METABASE_ADMIN_EMAIL"],
        "password": os.environ["METABASE_ADMIN_PASSWORD"],
    }
    session = call("POST", "/session", body=account)
    return session["id"]
