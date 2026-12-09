import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Iterable, List, Tuple

import pandas as pd
import requests
from bs4 import BeautifulSoup

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

logger = logging.getLogger("StockNewsCrawler")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    ),
}

DEFAULT_FEEDS = (
    "https://technews.tw/feed/",
    "https://finance.technews.tw/feed/",
)


class TechNewsCrawler:
    """TechNews 科技新報爬蟲（透過官方 RSS + 內文抓取，純度高且免開瀏覽器）"""

    def __init__(
        self,
        start_time: datetime,
        end_time: datetime,
        output_path: str,
        feeds: Iterable[str] = DEFAULT_FEEDS,
        sleep: float = 0.25,
    ):
        self.tz = timezone(timedelta(hours=8))
        self.start_time_dt = start_time.astimezone(self.tz)
        self.end_time_dt = end_time.astimezone(self.tz)
        self.output_path = output_path
        self.feeds: Tuple[str, ...] = tuple(feeds)
        self.sleep = sleep
        self.data: List[dict] = []

    def _fetch_article_content(self, url: str) -> str:
        resp = requests.get(url, headers=HEADERS, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")

        container = soup.select_one("div.indent") or soup.select_one("article")
        if not container:
            return ""

        paragraphs = [p.get_text(" ", strip=True) for p in container.find_all("p")]
        text = " ".join(p for p in paragraphs if p)
        if not text:
            text = container.get_text(" ", strip=True)
        return re.sub(r"\s+", " ", text).strip()

    def crawl(self):
        logger.info("執行 TechNews 科技新報爬蟲...")
        seen_links = set()

        for feed_url in self.feeds:
            try:
                resp = requests.get(feed_url, headers=HEADERS, timeout=15)
                resp.raise_for_status()
                root = ET.fromstring(resp.text)
            except Exception as exc:
                logger.warning(f"TechNews RSS 讀取失敗 ({feed_url}): {exc}")
                continue

            for item in root.findall(".//item"):
                link = (item.findtext("link") or "").strip()
                title = (item.findtext("title") or "").strip()
                pub_raw = (item.findtext("pubDate") or "").strip()

                if not link or not title or link in seen_links:
                    continue
                seen_links.add(link)

                try:
                    published = parsedate_to_datetime(pub_raw).astimezone(self.tz)
                except Exception:
                    continue

                if not (self.start_time_dt <= published <= self.end_time_dt):
                    continue

                try:
                    content = self._fetch_article_content(link)
                except Exception as exc:
                    logger.warning(f"TechNews 內文抓取失敗 ({title[:25]}): {exc}")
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

        logger.info(f"TechNews 共抓取 {len(self.data)} 筆新聞")

    def save(self):
        output_dir = os.path.dirname(self.output_path)
        if output_dir and not os.path.exists(output_dir):
            os.makedirs(output_dir)

        if not self.data:
            pd.DataFrame(columns=["time", "title", "content"]).to_csv(
                self.output_path, index=False, encoding="utf-8-sig"
            )
            logger.warning("⚠️ TechNews 時間區間內無新聞資料。")
            return

        df = pd.DataFrame(self.data).drop_duplicates(subset=["title"]).copy()
        df["time"] = df["time"].dt.strftime("%Y-%m-%d %H:%M:%S")
        df.to_csv(self.output_path, index=False, encoding="utf-8-sig")
        logger.info(f"TechNews 資料儲存至 {self.output_path} ({len(df)} 筆)")

    def run(self):
        self.crawl()
        self.save()
