import asyncio
import logging
import os
import sys
from typing import List, Optional

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

from config import Config
from crawler.cnyes import CNYESCrawler
from crawler.ctee import CTEECrawler
from crawler.eco import ECOCrawler
from crawler.moneydj import MoneyDJCrawler
from crawler.technews import TechNewsCrawler
from utils.date_utils import get_taipei_time_window

logger = logging.getLogger("StockNewsCrawler")


class MultiCrawlerManager:
    def __init__(self, output_dir: Optional[str] = None):
        self.output_dir = output_dir or Config.NEWS_OUTPUT_DIR
        os.makedirs(self.output_dir, exist_ok=True)

        self.start_time, self.end_time = get_taipei_time_window()

        self.cnyes = CNYESCrawler(
            self.start_time,
            self.end_time,
            os.path.join(self.output_dir, "cnyes_news.csv"),
            max_page=5,
            categories=("tw_stock", "tech"),
        )
        self.eco = ECOCrawler(
            self.start_time,
            self.end_time,
            os.path.join(self.output_dir, "eco_news.csv"),
        )
        self.ctee = CTEECrawler(
            self.start_time,
            self.end_time,
            os.path.join(self.output_dir, "ctee_news.csv"),
            max_loads=2,
        )
        self.technews = TechNewsCrawler(
            self.start_time,
            self.end_time,
            os.path.join(self.output_dir, "technews_news.csv"),
        )
        self.moneydj = MoneyDJCrawler(
            self.start_time,
            self.end_time,
            os.path.join(self.output_dir, "moneydj_news.csv"),
        )

    async def run_all(self) -> List[str]:
        """平行執行所有新聞爬蟲，單一來源失敗不中斷整體流程。"""
        logger.info("=== Starting Multi-Crawler Execution ===")
        logger.info(f"時間範圍: {self.start_time} ~ {self.end_time}")

        async def run_sync_crawler(crawler):
            await asyncio.to_thread(crawler.run)

        crawler_tasks = [
            ("CNYES", run_sync_crawler(self.cnyes)),
            ("ECO", run_sync_crawler(self.eco)),
            ("CTEE", self.ctee.run()),
            ("TechNews", run_sync_crawler(self.technews)),
            ("MoneyDJ", run_sync_crawler(self.moneydj)),
        ]

        results = await asyncio.gather(
            *(task for _, task in crawler_tasks),
            return_exceptions=True,
        )
        for (name, _), res in zip(crawler_tasks, results):
            if isinstance(res, Exception):
                logger.error(f"爬蟲 [{name}] 執行失敗，已略過: {res}")

        logger.info("=== All Crawlers Finished ===")
        self.check_output_files()

        paths = [
            self.cnyes.output_path,
            self.eco.output_path,
            self.ctee.output_path,
            self.technews.output_path,
            self.moneydj.output_path,
        ]
        return [p for p in paths if os.path.exists(p)]

    def check_output_files(self):
        """Check if output files exist and log their status."""
        logger.info("=== Checking Output Files ===")
        crawlers = [self.cnyes, self.eco, self.ctee, self.technews, self.moneydj]
        for crawler in crawlers:
            file_path = crawler.output_path
            if os.path.exists(file_path):
                size = os.path.getsize(file_path)
                logger.info(
                    f"資料路徑大小:{os.path.basename(file_path)} exists ({round(size / 1024, 2)} KB)"
                )
            else:
                logger.warning(f"{os.path.basename(file_path)} NOT found")


if __name__ == "__main__":
    from utils.logger import setup_logger

    setup_logger()
    manager = MultiCrawlerManager()
    asyncio.run(manager.run_all())
