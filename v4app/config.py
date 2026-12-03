import os
from pathlib import Path
from urllib.parse import urlsplit
from dotenv import dotenv_values

from . import ROOT

STATE = Path(os.environ.get("V4_STATE_ROOT", ROOT / ".runtime")).resolve()
SOURCE_ROOT = Path(os.environ.get("V4_SOURCE_ROOT", STATE / "official-data"))
MODEL_ENV = Path(os.environ.get("V4_MODEL_ENV", ROOT / ".env"))
HOST, PORT = "127.0.0.1", int(os.environ.get("V4_PORT", "8844"))
IMAGE = os.environ.get("V4_FACTOR_IMAGE", "finance-factor-python:1")
LIMITATIONS = [
    "事後探索／流程驗收資料，不代表嚴格歷史時點可得。",
    "產業分類來自歷史月份報表；未證明同月每日當時已發布。",
    "盤後行情重建的股票池未證明歷史母體完整，仍可能有選擇或存活者偏誤。",
    "價格、身分或公司行動缺口保留缺值；研究報酬不保證開盤可成交，未扣交易成本。",
]


def model_settings():
    # Keep credentials local; never copy them into state, logs or browser.
    values = dotenv_values(MODEL_ENV, interpolate=False) if MODEL_ENV.is_file() else {}
    base = values.get("EASYCLI_BASE_URL") or "http://127.0.0.1:8317/v1"
    model, key = values.get("EASYCLI_MODEL"), values.get("EASYCLI_API_KEY")
    parsed = urlsplit(base)
    import ipaddress
    try:
        valid = parsed.scheme == "http" and ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        valid = False
    if not valid or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path.rstrip("/") != "/v1":
        raise ValueError("EasyCLI 端點必須是本機 loopback /v1。")
    if not model or not key:
        raise ValueError("找不到已授權的 EasyCLI 模型／憑證設定。")
    return {"base_url": base, "model": model, "api_key": key}


def model_status():
    try:
        c = model_settings()
        return {"configured": True, "model": c["model"], "endpoint": c["base_url"]}
    except Exception as e:
        return {"configured": False, "error": str(e)}
