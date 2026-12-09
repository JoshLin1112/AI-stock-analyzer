import concurrent.futures
import logging
import re
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from config import Config
from prompts import Prompts
from utils.llm_client import chat_json

logger = logging.getLogger("StockNewsCrawler")

YEAR_CODES = {str(y) for y in range(2020, 2036)}
RELEVANCE_RANK = {"primary": 3, "secondary": 2, "passing": 1}


class CompanyCandidateMatcher:
    """使用 company_codes.csv 進行本地候選台股公司預篩（高召回、零代號幻覺、支援產業白名單）"""

    def __init__(
        self,
        company_codes_path: str = Config.COMPANY_CODES_PATH,
        allowed_industries: Optional[set] = None,
    ):
        self.name2code: Dict[str, str] = {}
        self.code2name: Dict[str, str] = {}
        self.alias2code: Dict[str, str] = {}
        self.allowed_industries = (
            Config.ALLOWED_INDUSTRIES if allowed_industries is None else allowed_industries
        )
        self._name_pattern: Optional[re.Pattern] = None
        self._code_pattern = re.compile(r"(?<!\d)(\d{4})(?:-\s*TW)?(?!\d)")
        self._load(company_codes_path)

    def _load(self, path: str) -> None:
        try:
            df = pd.read_csv(path, dtype=str)
        except FileNotFoundError:
            logger.error(f"找不到 {path}，無法建立候選公司索引。")
            return
        except Exception as exc:
            logger.error(f"讀取公司代號表失敗: {exc}")
            return

        total_rows = len(df)
        if self.allowed_industries and "industry" in df.columns:
            df = df[df["industry"].isin(self.allowed_industries)].copy()
            logger.info(
                f"已啟用科技產業白名單（{len(self.allowed_industries)} 類）："
                f"從 {total_rows} 家公司篩選出 {len(df)} 家目標公司"
            )
        elif self.allowed_industries:
            logger.warning(
                "company_codes.csv 缺少 industry 欄位，無法套用產業白名單；請先執行 utils/update_company_codes.py"
            )

        ambiguous_aliases = set()
        for _, row in df.iterrows():
            name = str(row["company_name"]).strip()
            code = str(row["stock_code"]).strip()
            if not name or not code:
                continue
            self.name2code[name] = code
            self.code2name[code] = name
            self.alias2code[name] = code

            # 去除常見尾綴 (-KY, -DR, *, 創) 建立別名，避免「世芯」比不到「世芯-KY」
            stripped = re.sub(r"(-KY|-DR|\*|創)$", "", name).strip()
            if stripped and stripped != name and len(stripped) >= 2:
                if stripped in self.alias2code and self.alias2code[stripped] != code:
                    ambiguous_aliases.add(stripped)
                else:
                    self.alias2code[stripped] = code

        for alias in ambiguous_aliases:
            self.alias2code.pop(alias, None)

        sorted_names = sorted(
            (n for n in self.alias2code if len(n) >= 2),
            key=len,
            reverse=True,
        )
        if sorted_names:
            self._name_pattern = re.compile("|".join(re.escape(n) for n in sorted_names))

    def find_candidates(self, title: str, content: str) -> List[Dict[str, str]]:
        """從標題與內文找出所有可能出現的候選台股公司"""
        if not self.code2name:
            return []

        text = f"{title}\n{content}"
        found: Dict[str, str] = {}

        if self._name_pattern is not None:
            for match in self._name_pattern.finditer(text):
                code = self.alias2code[match.group(0)]
                found[code] = self.code2name[code]

        for match in self._code_pattern.finditer(text):
            code = match.group(1)
            if code in self.code2name:
                if code in YEAR_CODES and self.code2name[code] not in text:
                    continue
                found[code] = self.code2name[code]

        return [{"stock_code": code, "company_name": name} for code, name in found.items()]


class NewsSummarizer:
    """單次結構化新聞分析器（摘要 + 候選消歧分類 + 個股級情緒）"""

    def __init__(self):
        self.llm_model = Config.LLM_MODEL
        self.matcher = CompanyCandidateMatcher(Config.COMPANY_CODES_PATH)

    def load_news_data(self, file_paths: List[str]) -> pd.DataFrame:
        """載入新聞數據並進行基礎清理與去重"""
        logger.info("正在載入新聞數據...")
        frames = []

        for file_path in file_paths:
            try:
                df = pd.read_csv(file_path, usecols=["title", "content"])
                frames.append(df)
            except FileNotFoundError:
                logger.warning(f"找不到檔案: {file_path}，跳過。")
            except Exception as exc:
                logger.error(f"讀取檔案 {file_path} 失敗: {exc}")

        if not frames:
            logger.info("總共載入 0 篇新聞")
            return pd.DataFrame(columns=["title", "content"])

        all_news_df = pd.concat(frames, ignore_index=True)
        raw_count = len(all_news_df)

        all_news_df["title"] = all_news_df["title"].fillna("").astype(str).str.strip()
        all_news_df["content"] = all_news_df["content"].fillna("").astype(str).str.strip()

        # 過濾空內文／付費牆短文與完全重複標題
        all_news_df = all_news_df[all_news_df["content"].str.len() >= Config.MIN_CONTENT_LENGTH]
        all_news_df = all_news_df.drop_duplicates(subset=["title"]).reset_index(drop=True)

        logger.info(
            f"總共載入 {raw_count} 篇新聞，過濾空內文與重複標題後剩餘 {len(all_news_df)} 篇"
        )
        return all_news_df

    def analyze_article(self, title: str, content: str) -> Dict[str, Any]:
        """對單篇新聞執行「候選預篩 + 單次 Structured Output」分析"""
        if not content or len(content.strip()) < Config.MIN_CONTENT_LENGTH:
            return {"is_valid_news": False, "article_summary": "", "companies": []}

        candidates = self.matcher.find_candidates(title, content)
        if not candidates:
            # 標題與內文未命中任何目標產業公司，直接 0ms 跳過 LLM 呼叫
            return {"is_valid_news": False, "article_summary": "", "companies": []}

        cand_str = "、".join(f"{c['company_name']}({c['stock_code']})" for c in candidates)

        user_prompt = Prompts.NEWS_ANALYSIS_USER.format(
            title=title,
            candidates=cand_str,
            content=content,
        )

        try:
            data = chat_json(
                model=self.llm_model,
                messages=[
                    {"role": "system", "content": Prompts.NEWS_ANALYSIS_SYSTEM},
                    {"role": "user", "content": user_prompt},
                ],
                schema_name="news_analysis",
                schema=Prompts.NEWS_ANALYSIS_SCHEMA,
                temperature=0.1,
                max_tokens=1536,
            )
            return self._post_validate(data)
        except Exception as exc:
            logger.error(f"結構化分析新聞失敗 ({title[:30]}): {exc}")
            return {"is_valid_news": False, "article_summary": "", "companies": []}

    def _post_validate(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """確定性後驗：嚴格核對 stock_code、標準化公司名稱、限制 confidence 範圍並去重"""
        if not isinstance(data, dict) or not data.get("is_valid_news", False):
            return {"is_valid_news": False, "article_summary": "", "companies": []}

        summary = str(data.get("article_summary", "")).strip()
        deduped: Dict[str, Dict[str, Any]] = {}

        for item in data.get("companies", []):
            code = str(item.get("stock_code", "")).strip()
            if code not in self.matcher.code2name:
                continue

            relevance = item.get("relevance", "passing")
            if relevance not in RELEVANCE_RANK:
                relevance = "passing"

            sentiment = str(item.get("sentiment", "neu")).lower()
            if sentiment not in {"pos", "neu", "neg"}:
                sentiment = "neu"

            try:
                confidence = float(item.get("confidence", 0.5))
            except (TypeError, ValueError):
                confidence = 0.5
            confidence = max(0.33, min(1.0, confidence))

            takeaway = str(item.get("company_takeaway", "")).strip() or summary

            normalized = {
                "stock_code": code,
                "company_name": self.matcher.code2name[code],
                "company": f"{self.matcher.code2name[code]}({code})",
                "relevance": relevance,
                "sentiment": sentiment,
                "confidence": round(confidence, 4),
                "company_takeaway": takeaway,
            }

            existing = deduped.get(code)
            if existing is None or RELEVANCE_RANK[relevance] > RELEVANCE_RANK[existing["relevance"]]:
                deduped[code] = normalized

        return {
            "is_valid_news": bool(summary),
            "article_summary": summary,
            "companies": list(deduped.values()),
        }

    def _process_single_row(self, idx: int, row: pd.Series) -> Tuple[int, Dict[str, Any]]:
        result = self.analyze_article(row["title"], row["content"])
        return idx, result

    def process_summaries(self, df: pd.DataFrame) -> pd.DataFrame:
        """批量平行執行單次結構化分析"""
        if df.empty:
            return df

        logger.info(f"正在平行執行結構化新聞分析 (共 {len(df)} 篇)...")
        results: Dict[int, Dict[str, Any]] = {}
        total = len(df)
        completed = 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=Config.MAX_WORKERS) as executor:
            future_to_idx = {
                executor.submit(self._process_single_row, idx, row): idx
                for idx, row in df.iterrows()
            }

            for future in concurrent.futures.as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    _, result = future.result()
                    results[idx] = result
                except Exception as exc:
                    logger.error(f"Row {idx} 分析失敗: {exc}")
                    results[idx] = {"is_valid_news": False, "article_summary": "", "companies": []}

                completed += 1
                if completed % 10 == 0 or completed == total:
                    logger.info(f"新聞分析進度: [{completed}/{total}]")

        df = df.copy()
        df["is_valid_news"] = [results[idx]["is_valid_news"] for idx in df.index]
        df["summary"] = [results[idx]["article_summary"] for idx in df.index]
        df["companies"] = [results[idx]["companies"] for idx in df.index]

        valid_count = int(df["is_valid_news"].sum())
        logger.info(f"結構化分析完成: 有效新聞 {valid_count}/{total} 篇")
        return df
