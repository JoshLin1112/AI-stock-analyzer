import concurrent.futures
import logging
from typing import Dict, List, Optional

import pandas as pd

from config import Config
from prompts import Prompts
from summarize.sentiment import SentimentAnalyzer
from summarize.validator import SummaryValidator
from utils.llm_client import chat_json

logger = logging.getLogger("StockNewsCrawler")


class CompanyAnalyzer:
    """公司新聞展開、相關度加權情緒統計與結構化總結器"""

    def __init__(self):
        self.llm_model = Config.LLM_MODEL
        self.validator = SummaryValidator()

    def expand_news_by_company(
        self,
        df: pd.DataFrame,
        include_passing: bool = Config.INCLUDE_PASSING_MENTIONS,
    ) -> pd.DataFrame:
        """從結構化 companies 欄位展開新聞數據，每個相關公司一行並計算個股情緒分數"""
        logger.info("正在展開結構化公司新聞數據...")

        if df.empty or "companies" not in df.columns:
            return pd.DataFrame()

        allowed_relevance = {"primary", "secondary"}
        if include_passing:
            allowed_relevance.add("passing")

        expanded_rows: List[Dict] = []
        skipped_passing = 0

        for _, row in df.iterrows():
            if not row.get("is_valid_news", True):
                continue

            companies = row.get("companies") or []
            for item in companies:
                relevance = item.get("relevance", "passing")
                if relevance not in allowed_relevance:
                    skipped_passing += 1
                    continue

                sentiment = item.get("sentiment", "neu")
                confidence = float(item.get("confidence", 0.5))
                score = SentimentAnalyzer.calculate_score(sentiment, confidence)
                rel_weight = Config.RELEVANCE_WEIGHTS.get(relevance, 0.6)

                expanded_rows.append(
                    {
                        "title": row.get("title", ""),
                        "summary": row.get("summary", ""),
                        "company": item["company"],
                        "stock_code": item["stock_code"],
                        "company_name": item["company_name"],
                        "relevance": relevance,
                        "relevance_weight": rel_weight,
                        "sentiment": sentiment,
                        "confidence": confidence,
                        "final_score": score,
                        "company_takeaway": item.get("company_takeaway") or row.get("summary", ""),
                    }
                )

        expanded_df = pd.DataFrame(expanded_rows)
        if not expanded_df.empty:
            expanded_df = expanded_df.drop_duplicates(subset=["title", "company"]).reset_index(drop=True)

        logger.info(
            f"展開後有效個股新聞筆數: {len(expanded_df)} 筆"
            + (f"（已排除 {skipped_passing} 筆順帶提及 passing）" if skipped_passing else "")
        )
        return expanded_df

    def calculate_company_sentiment_stats(self, expanded_df: pd.DataFrame) -> pd.DataFrame:
        """計算每家公司的文章數與相關度加權平均情緒分數"""
        logger.info("正在計算公司情緒統計...")

        if expanded_df.empty:
            return pd.DataFrame()

        valid_df = expanded_df[expanded_df["company"].notna()].copy()
        if valid_df.empty:
            return pd.DataFrame()

        rows = []
        for company, group in valid_df.groupby("company", sort=False):
            weights = group["relevance_weight"].astype(float)
            scores = group["final_score"].astype(float)
            total_weight = weights.sum()
            weighted_avg = float((scores * weights).sum() / total_weight) if total_weight > 0 else float(scores.mean())

            takeaways = group["company_takeaway"].tolist()
            whole_content = self._combine_takeaways(takeaways)

            rows.append(
                {
                    "company": company,
                    "total_articles": len(group),
                    "avg_weighted_score": round(weighted_avg, 2),
                    "whole_news_content": whole_content,
                    "_single_takeaway": takeaways[0].strip() if len(takeaways) == 1 else None,
                }
            )

        company_stats = pd.DataFrame(rows)
        company_stats = company_stats.sort_values(
            ["total_articles", "avg_weighted_score"], ascending=[False, False]
        ).reset_index(drop=True)

        logger.info(f"共統計 {len(company_stats)} 家公司")
        return company_stats

    @staticmethod
    def _combine_takeaways(takeaways: List[str]) -> str:
        """將同一家公司的多則個股重點整合成乾淨文字"""
        return "\n".join(
            f"第{i}則：{text.strip()}" for i, text in enumerate(takeaways, 1) if text and text.strip()
        )

    def add_company_summary(self, company_stats: pd.DataFrame) -> pd.DataFrame:
        """為每家公司生成綜合總結：單篇直接沿用 company_takeaway，多篇才平行呼叫 LLM"""
        if company_stats.empty:
            return company_stats

        results: Dict[int, Optional[str]] = {}
        multi_article_indices: List[int] = []

        for idx, row in company_stats.iterrows():
            single = row.get("_single_takeaway")
            if row["total_articles"] == 1 and isinstance(single, str) and self.validator.validate(single, row["company"]):
                results[idx] = single
            else:
                multi_article_indices.append(idx)

        logger.info(
            f"公司總結：{len(results)} 家單篇新聞直接沿用重點，"
            f"{len(multi_article_indices)} 家多篇新聞將平行生成綜合總結..."
        )

        if multi_article_indices:
            completed = 0
            total = len(multi_article_indices)
            with concurrent.futures.ThreadPoolExecutor(max_workers=Config.MAX_WORKERS) as executor:
                future_to_idx = {
                    executor.submit(
                        self._generate_single_company_summary,
                        company_stats.at[idx, "company"],
                        company_stats.at[idx, "whole_news_content"],
                    ): idx
                    for idx in multi_article_indices
                }

                for future in concurrent.futures.as_completed(future_to_idx):
                    idx = future_to_idx[future]
                    try:
                        results[idx] = future.result()
                    except Exception as exc:
                        logger.error(f"公司 {company_stats.at[idx, 'company']} 總結生成失敗: {exc}")
                        results[idx] = None

                    completed += 1
                    if completed % 5 == 0 or completed == total:
                        logger.info(f"多篇公司總結進度: [{completed}/{total}]")

        company_stats = company_stats.copy()
        company_stats["company_summary"] = company_stats.index.map(lambda x: results.get(x))
        if "_single_takeaway" in company_stats.columns:
            company_stats = company_stats.drop(columns=["_single_takeaway"])

        original_count = len(company_stats)
        company_stats = company_stats.dropna(subset=["company_summary"]).reset_index(drop=True)
        filtered_count = len(company_stats)

        if original_count != filtered_count:
            logger.info(f"已排除 {original_count - filtered_count} 筆無效的公司總結")

        logger.info("公司總結完成")
        return company_stats

    def _generate_single_company_summary(self, company_name: str, whole_content: str) -> Optional[str]:
        """使用嚴格 JSON Schema 生成多篇新聞的綜合公司總結"""
        user_prompt = Prompts.COMPANY_SUMMARY_USER.format(
            company_name=company_name,
            whole_content=whole_content,
        )

        try:
            data = chat_json(
                model=self.llm_model,
                messages=[
                    {"role": "system", "content": Prompts.COMPANY_SUMMARY_SYSTEM},
                    {"role": "user", "content": user_prompt},
                ],
                schema_name="company_summary",
                schema=Prompts.COMPANY_SUMMARY_SCHEMA,
                temperature=0.2,
                max_tokens=512,
            )
            company_summary = str(data.get("company_summary", "")).strip()
            if not self.validator.validate(company_summary, company_name):
                return None
            return company_summary
        except Exception as exc:
            logger.error(f"生成公司總結失敗 ({company_name}): {exc}")
            return None
