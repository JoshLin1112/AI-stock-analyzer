import html
import logging
import os
import re
import smtplib
from datetime import datetime
from email import encoders
from email.header import Header
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import List, Optional, Tuple, Union

import pandas as pd

logger = logging.getLogger("StockNewsCrawler")


def _score_badge(score: float) -> Tuple[str, str, str, str]:
    """
    依台股慣例（紅多綠空）回傳 (標籤文字, 文字色, 背景色, 進度條色)
    分數區間為 [0.0, 1.0]，0.50 為中性。
    """
    if score >= 0.85:
        return ("強多", "#b91c1c", "#fee2e2", "#dc2626")
    if score >= 0.60:
        return ("偏多", "#c2410c", "#ffedd5", "#ea580c")
    if score > 0.40:
        return ("中性", "#475569", "#f1f5f9", "#94a3b8")
    if score > 0.15:
        return ("偏空", "#15803d", "#dcfce7", "#16a34a")
    return ("強空", "#047857", "#d1fae5", "#059669")


def _split_company_label(company: str) -> Tuple[str, str]:
    """將 '台積電(2330)' 拆為 ('台積電', '2330') 方便排版顯示"""
    match = re.match(r"^(.+?)\((\d+)\)$", str(company).strip())
    if match:
        return match.group(1), match.group(2)
    return str(company).strip(), ""


def _render_highlight_item(row: pd.Series) -> str:
    name, code = _split_company_label(row["company"])
    score = float(row["avg_weighted_score"])
    articles = int(row["total_articles"])
    label, text_color, bg_color, _ = _score_badge(score)
    summary_short = html.escape(str(row["company_summary"])[:68])
    if len(str(row["company_summary"])) > 68:
        summary_short += "…"
    code_html = f'<span style="color:#64748b;font-size:12px;font-weight:500;margin-left:4px;">{html.escape(code)}</span>' if code else ""
    return f"""
    <tr>
        <td style="padding:8px 0;border-bottom:1px solid #f1f5f9;">
            <div style="margin-bottom:3px;">
                <span style="font-weight:700;color:#0f172a;font-size:14px;">{html.escape(name)}</span>{code_html}
                <span style="display:inline-block;margin-left:8px;padding:1px 7px;border-radius:999px;background-color:{bg_color};color:{text_color};font-size:11px;font-weight:700;">{label} {score:.2f}</span>
                <span style="color:#94a3b8;font-size:11px;margin-left:6px;">{articles} 篇</span>
            </div>
            <div style="color:#475569;font-size:12.5px;line-height:1.5;">{summary_short}</div>
        </td>
    </tr>
    """


def build_email_html(
    df: pd.DataFrame,
    subject: str,
    body: str,
    date_str: Optional[str] = None,
) -> str:
    """產出兼容主流 Email 客戶端（Gmail / Outlook / Apple Mail）的現代化盤前報告 HTML"""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    work_df = df.copy()
    if "whole_news_content" in work_df.columns:
        work_df = work_df.drop(columns="whole_news_content")

    work_df["avg_weighted_score"] = pd.to_numeric(work_df["avg_weighted_score"], errors="coerce").fillna(0.5)
    work_df["total_articles"] = pd.to_numeric(work_df["total_articles"], errors="coerce").fillna(1).astype(int)
    work_df["company_summary"] = work_df["company_summary"].fillna("").astype(str)
    work_df = work_df.sort_values(
        ["avg_weighted_score", "total_articles"], ascending=[False, False]
    ).reset_index(drop=True)

    # --- 1. 統計摘要 ---
    total_companies = len(work_df)
    bullish_count = int((work_df["avg_weighted_score"] >= 0.60).sum())
    neutral_count = int(((work_df["avg_weighted_score"] > 0.40) & (work_df["avg_weighted_score"] < 0.60)).sum())
    bearish_count = int((work_df["avg_weighted_score"] <= 0.40).sum())
    avg_market_score = float(work_df["avg_weighted_score"].mean()) if total_companies else 0.50
    mkt_label, mkt_text_color, mkt_bg_color, _ = _score_badge(avg_market_score)

    # --- 2. 焦點快覽（偏多 Top 5 & 偏空警示 Top 5） ---
    top_bullish = work_df[work_df["avg_weighted_score"] >= 0.60].head(5)
    top_bearish = (
        work_df[work_df["avg_weighted_score"] <= 0.45]
        .sort_values(["avg_weighted_score", "total_articles"], ascending=[True, False])
        .head(5)
    )

    bullish_rows = "".join(_render_highlight_item(r) for _, r in top_bullish.iterrows()) or (
        '<tr><td style="padding:10px 0;color:#94a3b8;font-size:13px;">今日無顯著偏多焦點</td></tr>'
    )
    bearish_rows = "".join(_render_highlight_item(r) for _, r in top_bearish.iterrows()) or (
        '<tr><td style="padding:10px 0;color:#94a3b8;font-size:13px;">今日無顯著利空警示</td></tr>'
    )

    # --- 3. 主表格列 ---
    table_rows = []
    for idx, row in work_df.iterrows():
        name, code = _split_company_label(row["company"])
        score = float(row["avg_weighted_score"])
        articles = int(row["total_articles"])
        summary_html = html.escape(row["company_summary"])
        label, text_color, bg_color, bar_color = _score_badge(score)

        row_bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
        bar_width = max(4, min(100, int(round(score * 100))))
        art_bg = "#dbeafe" if articles >= 2 else "#f1f5f9"
        art_color = "#1d4ed8" if articles >= 2 else "#64748b"
        code_badge = (
            f'<div style="color:#64748b;font-size:11.5px;margin-top:2px;">{html.escape(code)}</div>'
            if code
            else ""
        )

        table_rows.append(
            f"""
            <tr style="background-color:{row_bg};border-bottom:1px solid #e2e8f0;">
                <td style="padding:14px 12px;vertical-align:top;width:110px;white-space:nowrap;">
                    <div style="font-weight:700;color:#0f172a;font-size:14px;">{html.escape(name)}</div>
                    {code_badge}
                </td>
                <td style="padding:14px 8px;vertical-align:top;text-align:center;width:54px;">
                    <span style="display:inline-block;padding:2px 8px;border-radius:999px;background-color:{art_bg};color:{art_color};font-size:12px;font-weight:700;">{articles}</span>
                </td>
                <td style="padding:14px 10px;vertical-align:top;width:105px;">
                    <div style="margin-bottom:5px;">
                        <span style="display:inline-block;padding:2px 8px;border-radius:999px;background-color:{bg_color};color:{text_color};font-size:12px;font-weight:700;">{label} {score:.2f}</span>
                    </div>
                    <div style="width:84px;height:5px;background-color:#e2e8f0;border-radius:999px;overflow:hidden;">
                        <div style="width:{bar_width}%;height:5px;background-color:{bar_color};border-radius:999px;"></div>
                    </div>
                </td>
                <td style="padding:14px 12px;vertical-align:top;color:#334155;font-size:13.5px;line-height:1.65;">
                    {summary_html}
                </td>
            </tr>
            """
        )

    table_rows_html = "".join(table_rows)

    return f"""<!DOCTYPE html>
<html lang="zh-Hant">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin:0;padding:0;background-color:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI','Microsoft JhengHei',Roboto,Helvetica,Arial,sans-serif;color:#0f172a;">
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="background-color:#f1f5f9;padding:24px 12px;">
        <tr>
            <td align="center">
                <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="max-width:860px;background-color:#ffffff;border-radius:14px;overflow:hidden;border:1px solid #e2e8f0;">
                    <!-- Header -->
                    <tr>
                        <td style="background-color:#0f172a;padding:28px 32px;">
                            <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
                                <tr>
                                    <td>
                                        <div style="color:#94a3b8;font-size:12px;letter-spacing:1.2px;text-transform:uppercase;margin-bottom:6px;">TAIWAN EQUITY SENTIMENT BRIEF</div>
                                        <h1 style="margin:0;color:#ffffff;font-size:22px;font-weight:700;letter-spacing:0.5px;">{html.escape(subject)}</h1>
                                        <div style="margin-top:8px;color:#cbd5e1;font-size:13px;">{html.escape(body)}</div>
                                    </td>
                                    <td align="right" valign="top" style="white-space:nowrap;">
                                        <div style="display:inline-block;padding:6px 12px;border-radius:8px;background-color:#1e293b;color:#e2e8f0;font-size:13px;font-weight:600;">{html.escape(date_str)}</div>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <!-- KPI Summary Strip -->
                    <tr>
                        <td style="padding:20px 28px 12px 28px;background-color:#f8fafc;border-bottom:1px solid #e2e8f0;">
                            <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
                                <tr>
                                    <td width="25%" style="padding:8px;text-align:center;">
                                        <div style="font-size:11.5px;color:#64748b;margin-bottom:4px;">涵蓋公司</div>
                                        <div style="font-size:22px;font-weight:700;color:#0f172a;">{total_companies}</div>
                                    </td>
                                    <td width="25%" style="padding:8px;text-align:center;border-left:1px solid #e2e8f0;">
                                        <div style="font-size:11.5px;color:#64748b;margin-bottom:4px;">偏多（≥ 0.60）</div>
                                        <div style="font-size:22px;font-weight:700;color:#dc2626;">{bullish_count}</div>
                                    </td>
                                    <td width="25%" style="padding:8px;text-align:center;border-left:1px solid #e2e8f0;">
                                        <div style="font-size:11.5px;color:#64748b;margin-bottom:4px;">偏空（≤ 0.40）</div>
                                        <div style="font-size:22px;font-weight:700;color:#16a34a;">{bearish_count}</div>
                                    </td>
                                    <td width="25%" style="padding:8px;text-align:center;border-left:1px solid #e2e8f0;">
                                        <div style="font-size:11.5px;color:#64748b;margin-bottom:4px;">市場均分（中性 {neutral_count}）</div>
                                        <div style="margin-top:4px;">
                                            <span style="display:inline-block;padding:3px 10px;border-radius:999px;background-color:{mkt_bg_color};color:{mkt_text_color};font-size:14px;font-weight:700;">{mkt_label} {avg_market_score:.2f}</span>
                                        </div>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <!-- Highlights: Top Bullish & Bearish -->
                    <tr>
                        <td style="padding:24px 28px 8px 28px;">
                            <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
                                <tr>
                                    <td width="48%" valign="top" style="padding:14px 16px;background-color:#fffafa;border:1px solid #fecaca;border-radius:10px;">
                                        <div style="font-size:14px;font-weight:700;color:#991b1b;margin-bottom:8px;">▲ 今日偏多焦點（Top 5）</div>
                                        <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
                                            {bullish_rows}
                                        </table>
                                    </td>
                                    <td width="4%">&nbsp;</td>
                                    <td width="48%" valign="top" style="padding:14px 16px;background-color:#f7fef9;border:1px solid #bbf7d0;border-radius:10px;">
                                        <div style="font-size:14px;font-weight:700;color:#166534;margin-bottom:8px;">▼ 今日利空警示（≤ 0.45）</div>
                                        <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
                                            {bearish_rows}
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <!-- Full Table -->
                    <tr>
                        <td style="padding:20px 28px 28px 28px;">
                            <div style="font-size:15px;font-weight:700;color:#0f172a;margin-bottom:12px;">
                                完整個股情緒清單
                                <span style="font-size:12px;font-weight:400;color:#64748b;margin-left:8px;">分數區間 0.00 ~ 1.00（0.50 為中性；紅多綠空）</span>
                            </div>
                            <table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0" style="border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;">
                                <thead>
                                    <tr style="background-color:#f1f5f9;border-bottom:2px solid #cbd5e1;">
                                        <th style="padding:11px 12px;text-align:left;color:#475569;font-size:12px;font-weight:700;">公司</th>
                                        <th style="padding:11px 8px;text-align:center;color:#475569;font-size:12px;font-weight:700;">篇數</th>
                                        <th style="padding:11px 10px;text-align:left;color:#475569;font-size:12px;font-weight:700;">情緒分數</th>
                                        <th style="padding:11px 12px;text-align:left;color:#475569;font-size:12px;font-weight:700;">盤前重點摘要</th>
                                    </tr>
                                </thead>
                                <tbody>
                                    {table_rows_html}
                                </tbody>
                            </table>
                        </td>
                    </tr>

                    <!-- Footer -->
                    <tr>
                        <td style="padding:18px 28px;text-align:center;background-color:#f8fafc;border-top:1px solid #e2e8f0;color:#94a3b8;font-size:12px;line-height:1.6;">
                            完整原始數據已隨信附檔（CSV）。此郵件為系統自動發送，僅供資訊整理參考，不構成投資建議。<br>
                            © {datetime.now().year} AI Stock News Analyzer
                        </td>
                    </tr>
                </table>
            </td>
        </tr>
    </table>
</body>
</html>"""


def send_email(
    attachments: List[str],
    subject: str,
    body: str,
    sender_email: Optional[str] = None,
    receiver_email: Optional[Union[str, List[str]]] = None,
    smtp_server: str = "smtp.gmail.com",
    smtp_port: int = 587,
    password: Optional[str] = None,
) -> bool:
    if not sender_email:
        raise ValueError("sender_email 不能為空")
    if not receiver_email:
        raise ValueError("receiver_email 不能為空")

    if isinstance(receiver_email, str):
        receiver_email = [receiver_email]

    df = pd.read_csv(attachments[0], encoding="utf-8-sig")
    date_str = datetime.now().strftime("%Y-%m-%d")
    html_content = build_email_html(df, subject=subject, body=body, date_str=date_str)

    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = ", ".join(receiver_email)
    msg["Subject"] = Header(subject, "utf-8").encode()
    msg.attach(MIMEText(html_content, "html", "utf-8"))

    for file_path in attachments:
        if os.path.exists(file_path):
            with open(file_path, "rb") as f:
                part = MIMEBase("application", "octet-stream")
                part.set_payload(f.read())
                encoders.encode_base64(part)
                part.add_header(
                    "Content-Disposition",
                    f'attachment; filename="sentiment_report_{date_str}.csv"',
                )
                msg.attach(part)

    try:
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(sender_email, password)
            server.send_message(msg)
        logger.info(f"成功發送報告至 {', '.join(receiver_email)} !")
        return True
    except Exception as exc:
        logger.error(f"發送 Email 失敗: {exc}")
        return False


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    sender = os.getenv("EMAIL_SENDER")
    pwd = os.getenv("EMAIL_PASSWORD")
    receivers_raw = os.getenv("EMAIL_RECEIVERS", "")
    receivers = [r.strip() for r in receivers_raw.split(",") if r.strip()]

    if sender and pwd and receivers:
        send_email(
            attachments=["company_sentiment_stats.csv"],
            subject="每日財經新聞情緒統計",
            body="附件與下表為今日新聞情緒統計。",
            sender_email=sender,
            receiver_email=receivers,
            password=pwd,
        )
    else:
        print("未設定環境變數，跳過測試發信。")
