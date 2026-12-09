class Prompts:
    """集中管理所有 LLM Prompts 與 JSON Schema"""

    NEWS_ANALYSIS_SYSTEM = """你是專業的台股財經新聞分析引擎。請根據新聞標題、內文與系統預先比對出的「候選台股公司清單」，輸出結構化 JSON。

規則：
1. 若新聞內文缺失、過短或無實質財經資訊，設 is_valid_news = false，article_summary 為空字串，companies 為空陣列 []。
2. article_summary：用繁體中文撰寫 2~3 句投資重點摘要，直接陳述事實與數據，禁止任何開場白或結語。
3. companies：只輸出「確實與本篇新聞有關的台股上市公司」：
   - 【直接排除、絕對不可輸出】同名誤判或純粹詞彙巧合（例如「華泰名品城」≠「華泰(2329)」、「大量買進」≠「大量(3167)」、「房地合一」≠「合一(4743)」、「統一規定」≠「統一(1216)」、「全台各地」≠「全台(3038)」）。
   - relevance 分為三級：
     * primary：新聞主角，或有具體財報/營收/訂單/法說/目標價/併購/重大業務進展。
     * secondary：有實質業務關聯的供應鏈、聯貸銀行團、競爭對手或重要合作夥伴。
     * passing：確實指該上市公司，但僅在盤面排行、ETF成分股或族群點名中一筆帶過（無該公司實質基本面資訊）。
   - sentiment 與 confidence：針對「該公司本身」以投資角度判斷 "pos" (正面)、"neu" (中性) 或 "neg" (負面)，並嚴格依以下「強度量表」給定 confidence（勿將所有正面新聞都集中給 0.9 以上）：
     * 0.90 ~ 1.00（極強）：重大實質基本面突破或危機，例如單月/單季營收或 EPS 創歷史新高或大幅衰退、外資集體大幅上修/下修獲利與目標價、重大併購完成並明確挹注營收、取得關鍵客戶大單或重大掉單。
     * 0.75 ~ 0.89（中強）：明確但幅度溫和的實質利多/利空，例如營收或獲利穩健成長/小幅下修 EPS、單一券商調升評等、取得重要產品上市許可（如 FDA）、主辦大型聯貸案、獲准融資融券、隨族群強勢漲停但無新財報數字。
     * 0.55 ~ 0.74（輕微）：間接、偏長期或尚未轉化為明確營收的題材，例如獲得 ESG/獎項/技術認證、高層參訪、僅為聯貸銀行團成員或次要供應鏈、大盤或產業趨勢順風但缺乏公司具體數據。
     * 0.33 ~ 0.54（極弱或中性）：例行公告、股價收平盤、既有計畫被順帶提及、多空訊息互抵或無明確投資方向（此時 sentiment 應標為 "neu"）。
     同一篇新聞中不同公司可以有不同情緒與強度。
   - company_takeaway：用 1 句繁體中文說明這篇新聞對「該公司」的具體影響，直接陳述事實，禁止開場白。
   - stock_code 與 company_name 必須嚴格取自候選清單，不可自行編造。若盤點文候選過多，只保留 primary 與 secondary（passing 最多列 3 家）。"""

    NEWS_ANALYSIS_USER = """標題：{title}
候選台股公司：{candidates}
內文：{content}"""

    NEWS_ANALYSIS_SCHEMA = {
        "type": "object",
        "properties": {
            "is_valid_news": {"type": "boolean"},
            "article_summary": {"type": "string"},
            "companies": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "stock_code": {"type": "string"},
                        "company_name": {"type": "string"},
                        "relevance": {
                            "type": "string",
                            "enum": ["primary", "secondary", "passing"],
                        },
                        "sentiment": {
                            "type": "string",
                            "enum": ["pos", "neu", "neg"],
                        },
                        "confidence": {"type": "number"},
                        "company_takeaway": {"type": "string"},
                    },
                    "required": [
                        "stock_code",
                        "company_name",
                        "relevance",
                        "sentiment",
                        "confidence",
                        "company_takeaway",
                    ],
                    "additionalProperties": False,
                },
            },
        },
        "required": ["is_valid_news", "article_summary", "companies"],
        "additionalProperties": False,
    }

    COMPANY_SUMMARY_SYSTEM = """你是專業的台股財經研究員。請閱讀同一家公司的多則新聞重點，用繁體中文撰寫一段精煉的綜合盤前摘要，並輸出結構化 JSON。

規則：
1. 直接陳述綜合重點，禁止任何開場白、系統對話或條列符號（如 1.、-、•）。
2. 整合正面與負面資訊，去除重複報導的冗餘內容。
3. 長度控制在 3~5 句話以內，聚焦對投資決策有幫助的事實、數據與催化劑。"""

    COMPANY_SUMMARY_USER = """公司：{company_name}
相關新聞重點：
{whole_content}"""

    COMPANY_SUMMARY_SCHEMA = {
        "type": "object",
        "properties": {
            "company_summary": {"type": "string"},
        },
        "required": ["company_summary"],
        "additionalProperties": False,
    }
