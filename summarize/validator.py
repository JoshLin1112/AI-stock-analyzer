import logging
import re

logger = logging.getLogger("StockNewsCrawler")

# 舊式對話開場白或系統拒絕特徵（搭配 JSON Schema 作為雙重防護）
INVALID_PREFIXES = (
    "好的，",
    "好的,",
    "當然，",
    "根據您提供",
    "以下是",
    "這是有關",
    "抱歉",
    "很抱歉",
    "無法處理",
    "請提供",
)


class SummaryValidator:
    """確定性摘要驗證器（搭配 JSON Schema 結構化輸出，不再額外呼叫 LLM）"""

    MIN_LENGTH = 10

    def validate(self, summary: str, company_name: str = "") -> bool:
        """
        以規則檢查摘要品質：
        1. 非空且達最低長度
        2. 不含對話開場白或系統錯誤／拒絕語句
        """
        if not isinstance(summary, str):
            return False

        cleaned = summary.strip()
        if len(cleaned) < self.MIN_LENGTH:
            logger.warning(f"摘要過短未通過驗證 ({company_name}): {cleaned!r}")
            return False

        if any(cleaned.startswith(prefix) for prefix in INVALID_PREFIXES):
            logger.warning(f"摘要含系統對話前綴 ({company_name}): {cleaned[:40]}...")
            return False

        # 避免整段只有符號或空白
        if not re.search(r"[\u4e00-\u9fffA-Za-z0-9]", cleaned):
            logger.warning(f"摘要無有效文字 ({company_name})")
            return False

        return True
