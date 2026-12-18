#!/usr/bin/env python3
"""
每日新聞自動更新腳本（GitHub Actions 雲端執行，零外部套件依賴）
- 直接抓取 RSS / Atom（不經過 CORS Proxy，不怕 429 限流）
- 自動分類：頭條、台灣、美中俄日韓、其他國家、美食旅遊（台灣/日本/韓國/歐美東南亞）
- 寫出 latest.json 與 history.json（保留過去期數不遺失）
- 若有設定環境變數 NTFY_TOPIC，自動發送手機鎖屏推播通知（ntfy）
"""

import datetime
import email.utils
import html
import json
import os
import re
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Taipei")
SITE_URL = "https://luwei-game.github.io/news-radar/"
USER_AGENT = "Mozilla/5.0 (compatible; DailyNewsRadar/1.0; +https://luwei-game.github.io/news-radar/)"

FEEDS = [
    # 台灣
    {"key": "pts", "source": "公視新聞網", "kind": "tw", "url": "https://news.pts.org.tw/xml/newsfeed.xml"},
    {"key": "cna_pol", "source": "中央社", "kind": "tw", "url": "https://feeds.feedburner.com/rsscna/politics"},
    {"key": "cna_fin", "source": "中央社財經", "kind": "tw", "url": "https://feeds.feedburner.com/rsscna/finance"},
    {"key": "technews", "source": "科技新報", "kind": "tw", "url": "https://technews.tw/feed/"},
    {"key": "tnl_tw", "source": "關鍵評論網", "kind": "tw", "url": "https://feeds.feedburner.com/TheNewsLens"},
    # 國際中文權威媒體
    {"key": "bbc_trad", "source": "BBC 中文", "kind": "intl", "url": "https://feeds.bbci.co.uk/zhongwen/trad/rss.xml"},
    {"key": "nyt_zh", "source": "紐約時報", "kind": "intl", "url": "https://cn.nytimes.com/rss/zh-hant.xml"},
    {"key": "rfi_zh", "source": "法廣 RFI 中文", "kind": "intl", "url": "https://www.rfi.fr/tw/rss"},
    {"key": "dw_zh", "source": "德國之聲", "kind": "intl", "url": "https://news.google.com/rss/search?q=site:dw.com+when:72h&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "cna_intl", "source": "中央社國際", "kind": "intl", "url": "https://feeds.feedburner.com/rsscna/intworld"},
    {"key": "zaobao_zh", "source": "聯合早報", "kind": "intl", "url": "https://news.google.com/rss/search?q=site:zaobao.com.sg+when:48h&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "nhk_zh", "source": "NHK", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("NHK OR site:nhk.or.jp/nhkworld/zt when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    # 國際權威媒體官方直連 RSS（抓回英文／日文後於雲端自動翻成繁體中文）
    {"key": "bbc_world", "source": "BBC News", "kind": "intl", "url": "https://feeds.bbci.co.uk/news/world/rss.xml"},
    {"key": "guardian_world", "source": "英國衛報", "kind": "intl", "url": "https://www.theguardian.com/world/rss"},
    {"key": "aljazeera_rss", "source": "半島電視台", "kind": "intl", "url": "https://www.aljazeera.com/xml/rss/all.xml"},
    {"key": "npr_world", "source": "NPR", "kind": "intl", "url": "https://feeds.npr.org/1004/rss.xml"},
    {"key": "france24_rss", "source": "France 24", "kind": "intl", "url": "https://www.france24.com/en/rss"},
    {"key": "cnbc_world", "source": "CNBC", "kind": "intl", "url": "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100727362"},
    {"key": "cna_asia_rss", "source": "CNA 亞洲新聞台", "kind": "intl", "url": "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml&category=6511"},
    {"key": "scmp_world", "source": "南華早報 SCMP", "kind": "intl", "url": "https://www.scmp.com/rss/91/feed"},
    {"key": "nhk_rss", "source": "NHK", "kind": "intl", "url": "https://www3.nhk.or.jp/rss/news/cat0.xml"},
    # 台灣與深度中文媒體（補齊全部指定來源）
    {"key": "focustw", "source": "Focus Taiwan", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:focustaiwan.tw when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "taiwanplus", "source": "TaiwanPlus", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:taiwanplus.com OR TaiwanPlus when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "taipeitimes", "source": "Taipei Times", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:taipeitimes.com when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "reporter", "source": "報導者", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:twreporter.org when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "cw", "source": "天下雜誌", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:cw.com.tw when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "bw", "source": "商業周刊", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:businessweekly.com.tw when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "bnext", "source": "數位時代", "kind": "tw", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:bnext.com.tw when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "udn_global", "source": "轉角國際", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:global.udn.com when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "initium", "source": "端傳媒", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:theinitium.com when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "aseanplus_zh", "source": "南洋誌", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:aseanplus.tw OR 南洋誌 when:14d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "dq_zh", "source": "地球圖輯隊", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:dq.yam.com when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "mindi_zh", "source": "敏迪選讀", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("site:mindiworldnews.com OR 敏迪選讀 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    # 國際與財經科技權威（繁體中文索引查詢）
    {"key": "reuters_zh", "source": "路透社 Reuters", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("路透社 OR Reuters when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "afp_zh", "source": "法新社 AFP", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("法新社 OR AFP when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "ap_zh", "source": "美聯社 AP", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("美聯社 OR AP News when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "bloomberg_zh", "source": "彭博 Bloomberg", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("彭博 OR Bloomberg when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "ft_zh", "source": "金融時報 FT", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("金融時報 OR Financial Times when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "wsj_zh", "source": "華爾街日報 WSJ", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("華爾街日報 OR WSJ when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "economist_zh", "source": "經濟學人", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("經濟學人 OR The Economist when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "cnbc_zh", "source": "CNBC", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("CNBC when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "mit_zh", "source": "MIT Technology Review", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("MIT Technology Review OR 麻省理工科技評論 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "wired_zh", "source": "Wired", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("Wired 科技 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "scinews_zh", "source": "Science News", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("Science News 科學 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "guardian_zh", "source": "英國衛報", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("英國衛報 OR 衛報 The Guardian when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "aljazeera_zh", "source": "半島電視台", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("半島電視台 OR Al Jazeera when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "nikkei_zh", "source": "日經亞洲", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("日經亞洲 OR 日經新聞 when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "asahi_zh", "source": "朝日新聞", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("朝日新聞 when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "yomiuri_zh", "source": "讀賣新聞", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("讀賣新聞 when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "npr_zh", "source": "NPR", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("NPR 美國公共廣播 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "conv_zh", "source": "The Conversation", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("The Conversation 報導 when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "france24_zh", "source": "France 24", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("法蘭西24 OR France 24 when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "euronews_zh", "source": "Euronews", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("歐洲新聞台 OR Euronews when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "channelnewsasia_zh", "source": "CNA 亞洲新聞台", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("亞洲新聞台 OR CNA 新加坡 when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "scmp_zh", "source": "南華早報 SCMP", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("南華早報 OR SCMP when:72h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "foreignaffairs_zh", "source": "外交事務", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("外交事務 OR Foreign Affairs when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "diplomat_zh", "source": "外交家", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("外交家雜誌 OR The Diplomat when:7d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "cnn_intl", "source": "CNN", "kind": "intl", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("CNN 報導 when:48h") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    # 美食（台灣 / 日本 / 韓國 / 歐美東南亞）
    {"key": "foodnext_tw", "source": "食力 foodNEXT", "kind": "food", "url": "https://www.foodnext.net/rss"},
    {"key": "food_tw", "source": "台灣美食", "kind": "food", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("台灣美食 OR 米其林 OR 必比登 OR 夜市美食 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "food_jp", "source": "日本美食", "kind": "food", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("日本美食 OR 東京美食 OR 大阪美食 OR 京都美食 OR 日本拉麵 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "food_kr", "source": "韓國美食", "kind": "food", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("韓國美食 OR 首爾美食 OR 釜山美食 OR 韓國烤肉 OR 韓式料理 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "food_global", "source": "世界美食", "kind": "food", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("曼谷美食 OR 泰國美食 OR 巴黎美食 OR 紐約美食 OR 世界最佳餐廳 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    # 旅遊（台灣 / 日本 / 韓國 / 歐美東南亞）
    {"key": "udn_travel", "source": "聯合報旅遊", "kind": "travel", "url": "https://udn.com/rssfeed/news/2/6645?ch=news"},
    {"key": "travel_tw", "source": "台灣旅遊", "kind": "travel", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("台灣旅遊 OR 國旅 OR 自由行 OR 溫泉 OR 住宿 OR 景點 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "travel_jp", "source": "日本旅遊", "kind": "travel", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("日本旅遊 OR 東京 OR 大阪 OR 京都 OR 北海道 OR 沖繩 旅遊 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "travel_kr", "source": "韓國旅遊", "kind": "travel", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("韓國旅遊 OR 首爾 OR 釜山 OR 濟州島 旅遊 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
    {"key": "travel_global", "source": "世界旅遊", "kind": "travel", "url": "https://news.google.com/rss/search?q=" + urllib.parse.quote("歐洲旅遊 OR 泰國旅遊 OR 曼谷 OR 越南 OR 新加坡 OR 瑞士 旅遊 when:30d") + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"},
]

GENERIC_SOURCES = {"台灣美食", "日本美食", "韓國美食", "世界美食", "台灣旅遊", "日本旅遊", "韓國旅遊", "世界旅遊"}
FT_NOISE_RE = re.compile(r"火警|火災|車禍|墜落|逮捕|起訴|判決|通緝|命案|凶殺|搶劫|詐騙|酒駕|股價|財報|營收|法說會|選舉|政黨|總統|軍演|戰爭|關稅|制裁|核武|停火|逝世|病逝|食物中毒|秘境之眼|央視網|停車費|停車場")

def strip_html(raw: str) -> str:
    s = html.unescape(raw or "")
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r"^(撰文|記者|文)[＝=：:\s]+[^\s]{2,8}\s*", "", s).strip()
    return s

def normalize_key(text: str) -> str:
    return re.sub(r"[\W_]+", "", str(text or "").lower())

def clean_truncated(text: str) -> str:
    s = str(text or "").strip()
    if re.search(r"(?:…+|\.{2,}|\[…\]|\[\.{3}\])$", s):
        s = re.sub(r"\s*(?:…+|\.{2,}|\[…\]|\[\.{3}\])$", "", s).strip()
        last_end = max(s.rfind("。"), s.rfind("！"), s.rfind("？"), s.rfind("；"))
        if last_end >= int(len(s) * 0.45):
            s = s[: last_end + 1]
        else:
            last_comma = s.rfind("，")
            if last_comma >= int(len(s) * 0.6):
                s = s[:last_comma] + "。"
    return s.strip()

def needs_translation(text: str) -> bool:
    s = str(text or "").strip()
    if not s:
        return False
    if re.search(r"[\u3040-\u30ff\uac00-\ud7af]", s):
        return True
    cjk = len(re.findall(r"[\u4e00-\u9fff]", s))
    stripped = re.sub(r"\b(AI|GPT|NVIDIA|AMD|TSMC|CPU|GPU|API|ETF|GDP|CPI|G20|NATO|EU|US|UK|UN|WHO|WTO|IMF|CEO|CFO|iPhone|iOS|Android|Google|Apple|Meta|Tesla|SpaceX|SKT|Kakao|KT|BBC|CNN|NHK|CNA|UDN|RSS)\b", "", s, flags=re.I)
    lat = len(re.findall(r"[A-Za-z]", stripped))
    return (lat >= 6 and cjk < 3) or (lat >= 6 and lat > cjk * 1.2)

def parse_pub_time(pub_str: str):
    ts = 0
    label = ""
    try:
        dt = email.utils.parsedate_to_datetime(pub_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        dt_tw = dt.astimezone(TZ)
        ts = int(dt_tw.timestamp() * 1000)
        label = dt_tw.strftime("%m/%d %H:%M")
    except Exception:
        pass
    return ts, label

def fetch_feed(feed: dict) -> list:
    req = urllib.request.Request(feed["url"], headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=6) as resp:
            xml_bytes = resp.read()
    except Exception as e:
        print(f"[WARN] Failed {feed['key']}: {e}")
        return []
    items = []
    try:
        root = ET.fromstring(xml_bytes)
        nodes = root.findall(".//item") or root.findall(".//{http://www.w3.org/2005/Atom}entry")
        for n in nodes[:15]:
            title_el = n.find("title")
            if title_el is None:
                title_el = n.find("{http://www.w3.org/2005/Atom}title")
            link_el = n.find("link")
            if link_el is None:
                link_el = n.find("{http://www.w3.org/2005/Atom}link")
            desc_el = n.find("description")
            if desc_el is None:
                desc_el = n.find("{http://www.w3.org/2005/Atom}summary")
            pub_el = n.find("pubDate")
            if pub_el is None:
                pub_el = n.find("{http://www.w3.org/2005/Atom}updated")

            title = strip_html(title_el.text if title_el is not None else "")
            link = ""
            if link_el is not None:
                link = (link_el.text or link_el.attrib.get("href") or "").strip()
            desc = strip_html(desc_el.text if desc_el is not None else "")
            pub_raw = (pub_el.text if pub_el is not None else "").strip()

            if not title or not link.startswith("http"):
                continue

            src_el = n.find("source")
            xml_src = (src_el.text or "").strip() if src_el is not None else ""
            real_src = feed["source"]
            is_gnews_search = ("news.google.com/rss/search" in feed["url"])
            is_site_pinned = ("site:" in feed["url"])
            m = re.match(r"^(.{6,}?)\s[-–|｜]\s([^\-–|｜]{2,24})$", title)
            if m:
                title = m.group(1).strip()
                extracted_src = m.group(2).strip()
                if feed["source"] in GENERIC_SOURCES or (is_gnews_search and not is_site_pinned):
                    real_src = xml_src or extracted_src
            elif is_gnews_search and not is_site_pinned and xml_src:
                real_src = xml_src
            # Clean redundant suffix like ' - 中央社 CNA' -> '中央社'
            real_src = re.sub(r"\s*(電子報|新聞雲|新聞網|財經網)$", "", real_src).strip() or feed["source"]

            # Keep English/Japanese global articles — translated in cloud after selection

            ts, pub_label = parse_pub_time(pub_raw)
            items.append({
                "title": title,
                "link": link,
                "desc": desc,
                "source": real_src,
                "feedSource": feed["source"],
                "kind": feed["kind"],
                "ts": ts,
                "pubLabel": pub_label,
            })
    except Exception as e:
        print(f"[WARN] Parse error {feed['key']}: {e}")
    return items

def detect_ft_region(txt: str, src: str, feed_src: str):
    s = f"{txt} {src} {feed_src}"
    if re.search(r"日本|東京|大阪|京都|北海道|沖繩|福岡|名古屋|富士山|橫濱|札幌|神戶|奈良|廣島|輕井澤|箱根|日本美食|日本旅遊", s):
        return "japan", "🇯🇵 日本"
    if re.search(r"韓國|首爾|釜山|濟州|大邱|仁川|慶州|聖水洞|明洞|弘大|韓式|韓國美食|韓國旅遊", s):
        return "korea", "🇰🇷 韓國"
    if re.search(r"泰國|曼谷|清邁|普吉|越南|河內|胡志明|富國島|新加坡|馬來西亞|吉隆坡|印尼|峇里島|歐洲|歐美|法國|巴黎|英國|倫敦|德國|瑞士|義大利|羅馬|米蘭|西班牙|北歐|冰島|挪威|美國|紐約|洛杉磯|澳洲|雪梨|墨爾本|世界美食|世界旅遊", s):
        return "global", "🌍 歐美東南亞"
    if re.search(r"台灣|台北|新北|桃園|台中|台南|高雄|花蓮|宜蘭|台東|屏東|南投|日月潭|清境|溪頭|基隆|新竹|苗栗|彰化|鹿港|雲林|嘉義|阿里山|墾丁|恆春|澎湖|金門|馬祖|小琉球|綠島|蘭嶼|九份|淡水|北投|陽明山|太魯閣|礁溪|羅東|台灣美食|台灣旅遊|ETtoday旅遊雲|聯合報旅遊|食力|中央社|自由時報|公視", s):
        return "taiwan", "🇹🇼 台灣"
    return "global", "🌍 歐美東南亞"

def build_entry(it: dict, entry_id: str, extra: dict = None) -> dict:
    raw_desc = it["desc"] or ""
    short_sum = raw_desc[:128].rstrip("，、；： ") + "…" if len(raw_desc) > 130 else raw_desc
    full_point = clean_truncated(raw_desc[:420]) if raw_desc and raw_desc != it["title"] else f"此則為「{it['source']}」即時報導，可點「閱讀原文」看完整內容。"
    obj = {
        "id": entry_id,
        "tag": it["source"],
        "source": it["source"],
        "pubLabel": it["pubLabel"],
        "_ts": it["ts"],
        "title": it["title"],
        "summary": "" if short_sum == it["title"] else short_sum,
        "point": full_point,
        "cause": f"本則為 {it['source']} 即時報導，可點下方「閱讀原文」查看完整背景。",
        "impact": "可點頂部「問 Gemini」按鈕隨時針對這則新聞提問。",
        "link": it["link"],
        "links": [{"label": it["source"], "url": it["link"]}],
    }
    if extra:
        obj.update(extra)
    return obj

def title_bigrams(text: str) -> set:
    s = re.sub(r"[\W_]+", "", str(text or "").lower())
    # Strip common media prefixes/boilerplate that cause false matches
    s = re.sub(r"(快訊|即時|最新|獨家|報導|綜合報導|新聞|中央社|路透社|法新社|美聯社|彭博|金融時報|華爾街日報|經濟學人|bbc|cnn|nhk|reuters|afp|ap)", "", s)
    if len(s) < 2:
        return set()
    return {s[i:i+2] for i in range(len(s) - 1)}

def is_near_dup(key: str, seen: set) -> bool:
    if not key or key in seen:
        return True
    bg_new = title_bigrams(key)
    short = key[:8]
    for k in seen:
        if len(k) >= 8 and len(key) >= 8 and k[:8] == short:
            return True
        bg_old = title_bigrams(k)
        if not bg_new or not bg_old:
            continue
        inter = len(bg_new & bg_old)
        min_len = min(len(bg_new), len(bg_old))
        # Same event rewritten by another outlet: >= 4 shared bigrams or >= 38% overlap
        if inter >= 3 or (min_len >= 5 and (inter / min_len) >= 0.33):
            return True
    return False

def get_slot_info():
    now = datetime.datetime.now(TZ)
    weekdays = ["週一", "週二", "週三", "週四", "週五", "週六", "週日"]
    is_pm = now.hour >= 12
    base_date = now.strftime("%Y-%m-%d")
    return {
        "dateKey": f"{base_date}-pm" if is_pm else base_date,
        "shortDate": now.strftime("%m/%d"),
        "dateLabel": f"{now.year}年{now.month}月{now.day}日 {weekdays[now.weekday()]}",
        "edition": "12:00 午報" if is_pm else "00:00 早報",
        "slotTag": "PM" if is_pm else "AM",
        "fetchedAt": int(now.timestamp() * 1000),
    }

def send_ntfy(topic: str, title: str, message: str):
    if not topic:
        return
    try:
        url = f"https://ntfy.sh/{urllib.parse.quote(topic.strip())}"
        headers = {
            "Title": title.encode("utf-8"),
            "Click": SITE_URL,
            "Tags": "newspaper",
        }
        req = urllib.request.Request(url, data=message.encode("utf-8"), headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            print(f"[INFO] Sent ntfy notification: HTTP {resp.status}")
    except Exception as e:
        print(f"[WARN] ntfy push failed: {e}")

def _google_translate_batch(texts: list) -> list:
    if not texts:
        return texts
    joined = "\n".join(t.replace("\n", " ").strip() for t in texts)
    url = (
        "https://translate.googleapis.com/translate_a/single?client=gtx&sl=auto&tl=zh-TW&dt=t&q="
        + urllib.parse.quote(joined)
    )
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        translated = "".join(seg[0] for seg in (data[0] or []) if seg and seg[0])
        parts = translated.split("\n")
        if len(parts) == len(texts):
            return [p.strip() or orig for p, orig in zip(parts, texts)]
    except Exception as e:
        print(f"[WARN] Translation batch skipped: {e}")
    return texts

def translate_entries_to_zh_tw(entries: list):
    targets = []
    for entry in entries:
        if not entry:
            continue
        for field in ("title", "summary", "point"):
            val = str(entry.get(field) or "").strip()
            if val and needs_translation(val):
                targets.append((entry, field, val))
    if not targets:
        return
    print(f"[INFO] Translating {len(targets)} foreign fields to zh-TW...")
    batch_size = 10
    for i in range(0, len(targets), batch_size):
        chunk = targets[i : i + batch_size]
        translated = _google_translate_batch([x[2] for x in chunk])
        for (entry, field, _), zh in zip(chunk, translated):
            entry[field] = zh

def main():
    all_items = []
    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(fetch_feed, f) for f in FEEDS]
        for fut in as_completed(futures):
            try:
                all_items.extend(fut.result())
            except Exception:
                pass
    all_items.sort(key=lambda x: x["ts"], reverse=True)
    print(f"[INFO] Total fetched items (ZH + Global official RSS): {len(all_items)}")

    slot = get_slot_info()
    tw_raw = [x for x in all_items if x["kind"] == "tw"]
    intl_raw = [x for x in all_items if x["kind"] == "intl"]
    ft_raw = [x for x in all_items if x["kind"] in ("food", "travel") and not FT_NOISE_RE.search(f"{x['title']} {x['desc']}")]

    def pick_diverse(candidates, limit, blocked_keys=None, blocked_urls=None, max_per_source=1):
        # Pass 1: newest-first while capping each source to max_per_source
        # Pass 2: relax cap if still below limit so sections never look empty
        seen_k = set(blocked_keys or ())
        seen_u = set(blocked_urls or ())
        src_counts = {}
        picked = []
        for cap in (max_per_source, max_per_source + 1, 999):
            for it in candidates:
                if len(picked) >= limit:
                    break
                link_u = (it.get("link") or "").split("?")[0].strip()
                if link_u and link_u in seen_u:
                    continue
                k = normalize_key(it["title"])
                if is_near_dup(k, seen_k):
                    continue
                src_name = re.sub(r"(財經|國際)$", "", (it.get("source") or "").strip())
                if src_counts.get(src_name, 0) >= cap:
                    continue
                seen_k.add(k)
                if link_u:
                    seen_u.add(link_u)
                src_counts[src_name] = src_counts.get(src_name, 0) + 1
                picked.append(it)
            if len(picked) >= limit:
                break
        picked.sort(key=lambda x: x["ts"], reverse=True)
        return picked

    # Deduplicate raw items by URL first
    dedup_urls = set()
    unique_all = []
    for it in all_items:
        u = (it.get("link") or "").split("?")[0].strip()
        if u and u in dedup_urls:
            continue
        if u:
            dedup_urls.add(u)
        unique_all.append(it)
    tw_raw = [x for x in unique_all if x["kind"] == "tw"]
    intl_raw = [x for x in unique_all if x["kind"] == "intl"]

    used_global_keys = set()
    used_global_urls = set()

    # Taiwan (diverse sources, then sorted strictly newest -> oldest)
    taiwan_items = pick_diverse(tw_raw, 7, blocked_keys=used_global_keys, blocked_urls=used_global_urls, max_per_source=1)
    for it in taiwan_items:
        used_global_keys.add(normalize_key(it["title"]))
        used_global_urls.add((it.get("link") or "").split("?")[0].strip())
    taiwan = [build_entry(it, f"tw-cloud-{idx+1}") for idx, it in enumerate(taiwan_items)]

    # Major Powers (strictly no duplicate event across US/CN/RU/JP/KR!)
    power_defs = [
        ("us", "美國", "🇺🇸", "bg-blue-50 border-b border-blue-100", r"美國|川普|白宮|華府|聯準會|美股|輝達|NVIDIA|矽谷|\b(U\.?S\.?|United States|Trump|White House|Washington|Fed|Wall Street|Pentagon)\b"),
        ("cn", "中國", "🇨🇳", "bg-red-50 border-b border-red-100", r"中國|北京|習近平|中共|人民幣|香港|上海|\b(China|Chinese|Beijing|Xi Jinping|Hong Kong|Shanghai)\b"),
        ("ru", "俄羅斯", "🇷🇺", "bg-indigo-50 border-b border-indigo-100", r"俄羅斯|俄國|普京|普丁|莫斯科|烏克蘭|俄烏|\b(Russia|Russian|Putin|Moscow|Kremlin|Ukraine|Ukrainian)\b"),
        ("jp", "日本", "🇯🇵", "bg-pink-50 border-b border-pink-100", r"日本|東京|日圓|日銀|首相|石破|高市|日經|朝日|讀賣|\b(Japan|Japanese|Tokyo|Yen|BOJ|NHK)\b"),
        ("kr", "韓國", "🇰🇷", "bg-violet-50 border-b border-violet-100", r"韓國|南韓|首爾|三星|SK海力士|韓元|朝鮮|北韓|\b(Korea|Korean|Seoul|Samsung|Pyongyang)\b"),
    ]
    powers = []
    for pid, name, flag, header_bg, pat in power_defs:
        rx = re.compile(pat, re.I)
        matched = [it for it in intl_raw if rx.search(f"{it['title']} {it['desc']}")]
        picked_p = pick_diverse(matched, 5, blocked_keys=used_global_keys, blocked_urls=used_global_urls, max_per_source=1)
        for it in picked_p:
            used_global_keys.add(normalize_key(it["title"]))
            used_global_urls.add((it.get("link") or "").split("?")[0].strip())
        arts = [build_entry(it, f"pw-{pid}-{idx+1}") for idx, it in enumerate(picked_p)]
        powers.append({"id": pid, "name": name, "flag": flag, "headerBg": header_bg, "articles": arts})

    # Others (diverse international sources, never repeating Taiwan/Powers stories)
    picked_oth = pick_diverse(intl_raw, 10, blocked_keys=used_global_keys, blocked_urls=used_global_urls, max_per_source=1)
    others = [build_entry(it, f"oth-cloud-{idx+1}", {"flag": "🌍", "region": "國際"}) for idx, it in enumerate(picked_oth)]

    # Food & Travel (all 4 regions guaranteed balanced)
    seen_ft = set()
    food_travel = []
    for cat, cat_label in [("food", "🍽️ 美食"), ("travel", "✈️ 旅遊")]:
        by_reg = {"taiwan": [], "japan": [], "korea": [], "global": []}
        for it in ft_raw:
            if it["kind"] != cat:
                continue
            k = normalize_key(it["title"])
            if is_near_dup(k, seen_ft):
                continue
            rid, rlabel = detect_ft_region(f"{it['title']} {it['desc']}", it["source"], it["feedSource"])
            if len(by_reg[rid]) >= 5:
                continue
            seen_ft.add(k)
            entry = build_entry(it, f"ft-{cat}-{rid}-{len(by_reg[rid])+1}", {
                "category": cat,
                "categoryLabel": cat_label,
                "region": rid,
                "regionLabel": rlabel,
            })
            entry["point"] = f"【{'美食亮點' if cat == 'food' else '旅遊重點'}】{entry['point']}"
            by_reg[rid].append(entry)
        for i in range(5):
            for rid in ("taiwan", "japan", "korea", "global"):
                if i < len(by_reg[rid]):
                    food_travel.append(by_reg[rid][i])

    # Translate selected foreign global articles to Traditional Chinese in the cloud
    selected_for_tr = taiwan + others + food_travel
    for p in powers:
        selected_for_tr.extend(p.get("articles", []))
    translate_entries_to_zh_tw(selected_for_tr)

    headline = dict(others[0] if others else (taiwan[0] if taiwan else {}), id="main")
    edition_obj = {
        **slot,
        "isLive": True,
        "headline": headline,
        "takeaway": f"由雲端自動更新 {slot['dateLabel']} {slot['edition']}（台灣 {len(taiwan)} 則、國際 {len(others)} 則、美食旅遊 {len(food_travel)} 則），點任一卡片可看重點與原文。",
        "taiwan": taiwan,
        "powers": powers,
        "others": others,
        "foodTravel": food_travel,
        "radar": [
            {"label": "台灣焦點", "emoji": "💾", "badgeBg": "bg-sky-50 text-sky-700 border-sky-200", "text": taiwan[0]["title"] if taiwan else "持續追蹤台灣最新產業與民生動態。"},
            {"label": "國際局勢", "emoji": "🕊️", "badgeBg": "bg-rose-50 text-rose-700 border-rose-200", "text": others[0]["title"] if others else "持續關注區域外交與安全消息。"},
            {"label": "美食旅遊", "emoji": "✈️", "badgeBg": "bg-emerald-50 text-emerald-700 border-emerald-200", "text": f"本期收錄 {len(food_travel)} 則台日韓與歐美東南亞美食旅遊情報。"},
        ],
    }

    # Preserve history (keep last 10 editions so Wednesday noon never disappears!)
    history = {}
    if os.path.exists("latest.json"):
        try:
            with open("latest.json", "r", encoding="utf-8") as f:
                prev = json.load(f)
            if isinstance(prev, dict):
                if isinstance(prev.get("editions"), dict):
                    history.update(prev["editions"])
                elif prev.get("dateKey"):
                    history[prev["dateKey"]] = prev
        except Exception:
            pass
    history[slot["dateKey"]] = edition_obj
    # Keep newest 10 editions
    sorted_keys = sorted(history.keys(), reverse=True)[:10]
    trimmed_history = {k: history[k] for k in sorted_keys}

    payload = {
        "updatedAt": slot["fetchedAt"],
        "latestKey": slot["dateKey"],
        "editions": trimmed_history,
    }
    with open("latest.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[INFO] Wrote latest.json ({len(trimmed_history)} editions, {len(food_travel)} foodTravel)")

    ntfy_topic = os.environ.get("NTFY_TOPIC", "").strip()
    if ntfy_topic:
        top_title = headline.get("title", "點開查看最新新聞")
        send_ntfy(ntfy_topic, f"每日新聞 {slot['edition']}已更新", f"頭條：{top_title}")

if __name__ == "__main__":
    main()