import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from html import unescape
from typing import Iterable, Tuple

import pandas as pd
import requests

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

logger = logging.getLogger("StockNewsCrawler")


class CNYESCrawler:
    def __init__(
        self,
        start_time: datetime,
        end_time: datetime,
        output_path: str,
        max_page: int = 5,
        categories: Iterable[str] = ("tw_stock", "tech"),
    ):
        """
        :param start_time: 開始時間 (datetime)
        :param end_time: 結束時間 (datetime)
        :param output_path: 輸出檔案路徑 (str)
        :param max_page: 每個分類要抓取的最大頁數 (int, 預設 5 頁)
        :param categories: 要抓取的鉅亨網分類列表，預設包含台股與科技
        """
        self.tz = timezone(timedelta(hours=8))  # 台灣時區

        start_time = start_time.astimezone(self.tz)
        end_time = end_time.astimezone(self.tz)

        self.start_time_dt = start_time
        self.end_time_dt = end_time

        self.start_time = int(start_time.timestamp())
        self.end_time = int(end_time.timestamp())
        self.output_path = output_path
        self.max_page = max_page
        self.categories: Tuple[str, ...] = tuple(categories)
        self.data = []

    def _fetch_page(self, category: str, page: int = 1, limit: int = 30, isCategoryHeadline: int = 0):
        """抓取單頁新聞"""
        url = f"https://api.cnyes.com/media/api/v1/newslist/category/{category}"
        params = {
            "page": page,
            "limit": limit,
            "isCategoryHeadline": isCategoryHeadline,
            "startAt": self.start_time,
            "endAt": self.end_time,
        }
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        return resp.json()["items"]

    @staticmethod
    def _clean_html_content(text: str) -> str:
        """清理 HTML 標籤和亂碼"""
        if not text:
            return ""
        return re.sub(r"<[^>]+>|&[a-z0-9]+;|\s+", " ", unescape(text)).strip()

    def crawl(self):
        """執行爬蟲，將多分類去重結果存入 self.data"""
        logger.info(f"執行鉅亨網新聞爬蟲 (分類: {', '.join(self.categories)})...")
        seen_ids = set()

        for category in self.categories:
            for page in range(1, self.max_page + 1):
                try:
                    items = self._fetch_page(category=category, page=page, limit=30)
                except Exception as exc:
                    logger.warning(f"鉅亨網 [{category}] 第 {page} 頁抓取失敗: {exc}")
                    break

                data_list = items.get("data") or []
                logger.info(
                    f"鉅亨網 [{category}] 總新聞數: {items.get('total', 0)} 筆  當前頁: {items.get('current_page', page)} 頁"
                )

                for news in data_list:
                    news_id = news.get("newsId")
                    if news_id is not None:
                        if news_id in seen_ids:
                            continue
                        seen_ids.add(news_id)

                    published = datetime.fromtimestamp(news["publishAt"], tz=self.tz)
                    content = self._clean_html_content(news.get("content", ""))

                    self.data.append(
                        {
                            "time": published,
                            "title": news.get("title", "").strip(),
                            "content": content,
                        }
                    )

                last_page = items.get("last_page", page)
                if not data_list or page >= last_page:
                    break

    def save(self):
        """儲存爬取結果到 CSV (並過濾時間區間)"""
        if not self.data:
            logger.warning("⚠️ 鉅亨網無可儲存的新聞資料。")
            return

        df = pd.DataFrame(self.data)
        mask = (df["time"] >= self.start_time_dt) & (df["time"] <= self.end_time_dt)
        filtered_df = df.loc[mask].drop_duplicates(subset=["title"]).copy()
        filtered_df["time"] = filtered_df["time"].dt.strftime("%Y-%m-%d %H:%M:%S")

        output_dir = os.path.dirname(self.output_path)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)

        filtered_df.to_csv(self.output_path, index=False, encoding="utf-8-sig")
        logger.info(f"鉅亨網資料儲存至 {self.output_path} ({len(filtered_df)} 筆)")

    def run(self):
        """完整流程：爬蟲 → 存檔"""
        self.crawl()
        self.save()


if __name__ == "__main__":
    now = datetime.now()
    yesterday_14 = (now - timedelta(days=2)).replace(hour=14, minute=0, second=0, microsecond=0)
    crawler = CNYESCrawler(
        start_time=yesterday_14,
        end_time=now,
        output_path="./news/cnyes_news.csv",
    )
    crawler.run()
