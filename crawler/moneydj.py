import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Iterable, List, Optional, Tuple
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

logger = logging.getLogger("StockNewsCrawler")

BASE_URL = "https://www.moneydj.com"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.moneydj.com/kmdj/news/newsreallist.aspx?a=mb06",
}

# mb06: 台股即時新聞, mb070100: 產業情報（科技／半導體供應鏈）
DEFAULT_CATEGORIES = ("mb06", "mb070100")


class MoneyDJCrawler:
    """MoneyDJ 理財網新聞爬蟲（台股＋科技產業情報）"""

    def __init__(
        self,
        start_time: datetime,
        end_time: datetime,
        output_path: str,
        categories: Iterable[str] = DEFAULT_CATEGORIES,
        max_pages: int = 3,
        sleep: float = 0.25,
    ):
        self.tz = timezone(timedelta(hours=8))
        self.start_time_dt = start_time.astimezone(self.tz)
        self.end_time_dt = end_time.astimezone(self.tz)
        self.output_path = output_path
        self.categories: Tuple[str, ...] = tuple(categories)
        self.max_pages = max_pages
        self.sleep = sleep
        self.data: List[dict] = []

    def _parse_list_time(self, raw: str) -> Optional[datetime]:
        """解析 MoneyDJ 列表時間格式 'MM/DD HH:MM'，自動處理跨年邊界"""
        match = re.match(r"^(\d{1,2})/(\d{1,2})\s+(\d{1,2}):(\d{2})$", raw.strip())
        if not match:
            return None
        month, day, hour, minute = map(int, match.groups())
        year = self.end_time_dt.year
        # 處理跨年（例如 end_time 是 1 月初，新聞是 12 月底）
        if month == 12 and self.end_time_dt.month == 1:
            year -= 1
        try:
            return datetime(year, month, day, hour, minute, tzinfo=self.tz)
        except ValueError:
            return None

    def _fetch_article_content(self, url: str) -> str:
        resp = requests.get(url, headers=HEADERS, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")

        article = soup.select_one("#MainContent_Contents_mainArticle") or soup.select_one("article")
        if not article:
            return ""
        text = article.get_text(" ", strip=True)
        return re.sub(r"\s+", " ", text).strip()

    def crawl(self):
        logger.info(f"執行 MoneyDJ 新聞爬蟲 (分類: {', '.join(self.categories)})...")
        seen_links = set()

        for category in self.categories:
            for page in range(1, self.max_pages + 1):
                list_url = f"{BASE_URL}/kmdj/news/newsreallist.aspx?a={category}&index1={page}"
                try:
                    resp = requests.get(list_url, headers=HEADERS, timeout=15)
                    resp.raise_for_status()
                except Exception as exc:
                    logger.warning(f"MoneyDJ [{category}] 第 {page} 頁讀取失敗: {exc}")
                    break

                soup = BeautifulSoup(resp.text, "html.parser")
                rows = soup.select("table.forumgrid tr")
                reached_older = False

                for tr in rows:
                    tds = tr.find_all("td")
                    if len(tds) < 2:
                        continue

                    published = self._parse_list_time(tds[0].get_text(strip=True))
                    if published is None:
                        continue

                    if published < self.start_time_dt:
                        reached_older = True
                        continue
                    if published > self.end_time_dt:
                        continue

                    a_tag = tds[1].find("a")
                    if not a_tag or not a_tag.get("href"):
                        continue

                    title = a_tag.get_text(strip=True)
                    link = urljoin(BASE_URL, a_tag["href"])
                    if link in seen_links:
                        continue
                    seen_links.add(link)

                    try:
                        content = self._fetch_article_content(link)
                    except Exception as exc:
                        logger.warning(f"MoneyDJ 內文抓取失敗 ({title[:25]}): {exc}")
                        continue

                    if content:
                        self.data.append(
                            {
                                "time": published,
                                "title": title,
                                "content": content,
                            }
                        )
                    if self.sleep:
                        time.sleep(self.sleep)

                if reached_older:
                    break

        logger.info(f"MoneyDJ 共抓取 {len(self.data)} 筆新聞")

    def save(self):
        output_dir = os.path.dirname(self.output_path)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)

        if not self.data:
            pd.DataFrame(columns=["time", "title", "content"]).to_csv(
                self.output_path, index=False, encoding="utf-8-sig"
            )
            logger.warning("⚠️ MoneyDJ 時間區間內無新聞資料。")
            return

        df = pd.DataFrame(self.data).drop_duplicates(subset=["title"]).copy()
        df["time"] = df["time"].dt.strftime("%Y-%m-%d %H:%M:%S")
        df.to_csv(self.output_path, index=False, encoding="utf-8-sig")
        logger.info(f"MoneyDJ 資料儲存至 {self.output_path} ({len(df)} 筆)")

    def run(self):
        self.crawl()
        self.save()
