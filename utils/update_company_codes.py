"""從證交所（TWSE）與櫃買中心（TPEx）官方頁面更新 company_codes.csv（含官方產業別）。"""

import logging
import re
import sys
from pathlib import Path
from typing import Dict, List

import pandas as pd
import requests
from bs4 import BeautifulSoup

project_root = Path(__file__).resolve().parent.parent
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from config import Config

logger = logging.getLogger("StockNewsCrawler")

ISIN_ENDPOINTS = [
    ("https://isin.twse.com.tw/isin/C_public.jsp?strMode=2", "上市"),
    ("https://isin.twse.com.tw/isin/C_public.jsp?strMode=4", "上櫃"),
]


def fetch_official_company_codes() -> pd.DataFrame:
    """抓取上市與上櫃普通股（4碼代號）之公司名稱、股票代號與官方產業別。"""
    records: List[Dict[str, str]] = []
    seen_codes = set()

    for url, market in ISIN_ENDPOINTS:
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        resp.encoding = "big5-hkscs"
        soup = BeautifulSoup(resp.text, "html.parser")

        in_stock_section = False
        for tr in soup.find_all("tr"):
            tds = tr.find_all("td")
            if len(tds) == 1:
                section_text = tds[0].get_text(strip=True)
                in_stock_section = "股票" in section_text and "特別股" not in section_text
                continue
            if not in_stock_section or len(tds) < 5:
                continue

            code_name = tds[0].get_text(strip=True)
            match = re.match(r"^(\d{4})\s+(.+)$", code_name)
            if not match:
                continue

            stock_code = match.group(1).strip()
            company_name = match.group(2).strip()
            industry = tds[4].get_text(strip=True)

            if not industry or stock_code in seen_codes:
                continue

            seen_codes.add(stock_code)
            records.append(
                {
                    "company_name": company_name,
                    "stock_code": stock_code,
                    "industry": industry,
                    "market": market,
                }
            )

    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values("stock_code").reset_index(drop=True)
    return df


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    df = fetch_official_company_codes()
    if df.empty:
        raise RuntimeError("無法從 TWSE/TPEx 抓取公司代號清單")

    output_path = Path(Config.COMPANY_CODES_PATH)
    df.to_csv(output_path, index=False, encoding="utf-8-sig")
    print(f"已更新 {output_path}，共 {len(df)} 家上市櫃公司。")
    print("\n各產業家數統計：")
    print(df["industry"].value_counts().to_string())


if __name__ == "__main__":
    main()
