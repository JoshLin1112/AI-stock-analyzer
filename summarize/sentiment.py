import logging

logger = logging.getLogger("StockNewsCrawler")


class SentimentAnalyzer:
    """個股級情緒分數換算器（維持與 sentiment_history.csv 相容的 0.0~1.0 分數區間）"""

    @staticmethod
    def normalize_label(label: str) -> str:
        map_label = {
            "positive": "pos",
            "pos": "pos",
            "neutral": "neu",
            "neu": "neu",
            "negative": "neg",
            "neg": "neg",
            "正面": "pos",
            "中性": "neu",
            "負面": "neg",
        }
        return map_label.get(str(label).lower().strip(), "neu")

    @staticmethod
    def calculate_score(label: str, confidence: float) -> float:
        """
        將 (label, confidence) 映射至 [0.0, 1.0]：
        - neu -> 0.50
        - pos -> (0.50, 1.00]
        - neg -> [0.00, 0.50)
        """
        norm = SentimentAnalyzer.normalize_label(label)
        conf = max(0.33, min(1.0, float(confidence)))
        term = (conf / 0.67 - 33 / 67) / 2

        if norm == "pos":
            return round(min(1.0, 0.5 + term), 4)
        if norm == "neg":
            return round(max(0.0, 0.5 - term), 4)
        return 0.5
