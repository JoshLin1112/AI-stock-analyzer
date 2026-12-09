import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config:
    # --- Remote model settings ---
    LLM_BASE_URL = os.getenv("LLM_BASE_URL", "").rstrip("/")
    LLM_API_KEY_FILE = os.getenv("LLM_API_KEY_FILE", "")
    LLM_MODEL = os.getenv("LLM_MODEL", "")
    
    # --- Email Settings ---
    EMAIL_SENDER = os.getenv("EMAIL_SENDER")
    EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD")
    # Receivers can be a comma-separated string in .env
    EMAIL_RECEIVERS_STR = os.getenv("EMAIL_RECEIVERS", "")
    EMAIL_RECEIVERS = [email.strip() for email in EMAIL_RECEIVERS_STR.split(",") if email.strip()]

    # --- Paths ---
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    NEWS_OUTPUT_DIR = os.path.join(BASE_DIR, "news")
    STATS_OUTPUT_PATH = os.path.join(BASE_DIR, "company_sentiment_stats.csv")
    SENTIMENT_HISTORY_PATH = os.path.join(BASE_DIR, "sentiment_history.csv")
    COMPANY_CODES_PATH = os.path.join(BASE_DIR, "summarize", "company_codes.csv")

    # --- Processing Settings ---
    MAX_WORKERS = 5  # Thread pool size for parallel processing
    MIN_CONTENT_LENGTH = 30  # Skip empty/paywalled articles shorter than this
    INCLUDE_PASSING_MENTIONS = False  # Exclude passing mentions from company stats

    # --- Industry Filter (官方電子 8 大類 + 數位雲端 + 電機機械；設為空集合則不過濾) ---
    ALLOWED_INDUSTRIES = {
        "半導體業",
        "電腦及週邊設備業",
        "光電業",
        "通信網路業",
        "電子零組件業",
        "電子通路業",
        "資訊服務業",
        "其他電子業",
        "數位雲端",
        "電機機械",
    }

    # --- Relevance Weights for Company Scoring ---
    RELEVANCE_WEIGHTS = {
        "primary": 1.0,
        "secondary": 0.6,
        "passing": 0.2,
    }

    # Validate critical config
    @classmethod
    def validate(cls):
        missing_llm = [name for name, value in (
            ("LLM_BASE_URL", cls.LLM_BASE_URL),
            ("LLM_API_KEY_FILE", cls.LLM_API_KEY_FILE),
            ("LLM_MODEL", cls.LLM_MODEL),
        ) if not value]
        if missing_llm:
            raise ValueError(f"Missing remote model settings: {', '.join(missing_llm)}")

        missing = []
        if not cls.EMAIL_SENDER: missing.append("EMAIL_SENDER")
        if not cls.EMAIL_PASSWORD: missing.append("EMAIL_PASSWORD")
        if not cls.EMAIL_RECEIVERS: missing.append("EMAIL_RECEIVERS")
        
        if missing:
            print(f"Warning: Missing environment variables: {', '.join(missing)}. Email functionality may not work.")
