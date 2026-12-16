"""
코스닥(KOSDAQ) · 코스피(KOSPI) Zero-Base 전 종목 자동 스캔 기반
7대 섹터(반도체, 반도체 기판, 로봇, K-뷰티, K-엔터, 조선, 바이오) 기관·외국인 수급 추적 및 자동 리포트 발송기.

- 고정 종목 리스트/딕셔너리 및 이전 data.json 참조 없이, 실행 시점마다 백지상태(Zero-Base)에서 새로 스캔합니다.
- Step 1 (전 종목 시총 로드): pykrx.stock.get_market_cap(latest_date, market='KOSDAQ'/'KOSPI') 우선 로드 (불가 시 네이버 전 종목 시총 API 폴백)
- Step 2 (1차 필터): 시가총액 2,000억 원 미만, 스팩(SPAC), 리츠, 우선주, ETF/ETN, 거래정지 종목 제외
- Step 3 (2차 필터): 섹터 제한 없이 남은 전 종목의 최근 5거래일 기관 순매수량(>0) 및 외국인 순매수량(>0) 연속 충족 종목 전수 추출
- Step 4 (7대 섹터 자동 분류): 네이버 금융 업종·테마 + 기업개요(WiseReport) + Open DART 기업개황으로 7대 섹터 매칭 (기타 업종 제외)
- Step 5 (순위 정렬 및 TOP 10):
  · 기관 기준: 시장·섹터별 (-inst_net_buy_amount, -market_cap) 정렬 TOP 1~10 + 기관 보유금액(250거래일 추정) TOP 1~10
  · 외국인 기준: 시장·섹터별 (-frgn_net_buy_amount, -market_cap) 정렬 TOP 1~10 + 외국인 보유평가금액 TOP 1~10
  결과를 data.json / data.js에 완전 덮어쓰기 후 Gmail 발송
"""

from __future__ import annotations

import argparse
import datetime
import io
import json
import logging
import os
import re
import smtplib
import sys
import threading
import warnings
import zipfile
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError, as_completed
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

warnings.filterwarnings("ignore", category=UserWarning)

BASE_DIR = Path(__file__).resolve().parent
DATA_JSON_PATH = BASE_DIR / "data.json"
DATA_JS_PATH = BASE_DIR / "data.js"
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "tracker.log"

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("kosdaq-tracker")
logger.setLevel(logging.INFO)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://m.stock.naver.com/",
}

SECTOR_ORDER: list[str] = [
    "반도체",
    "반도체 기판",
    "로봇",
    "K-뷰티",
    "K-엔터",
    "조선",
    "바이오",
]

# 7대 섹터 자동 분류 규칙 (하드코딩 종목 리스트 없이 네이버 공식 업종·테마 + 기업개요/DART 사업내용 키워드 매칭)
SECTOR_RULES: dict[str, dict[str, list[str]]] = {
    "반도체": {
        "ind_kw": ["반도체와반도체장비"],
        "thm_kw": [
            "반도체 대표주",
            "HBM",
            "반도체 장비",
            "반도체 재료/부품",
            "시스템반도체",
            "전력반도체",
            "CXL",
            "뉴로모픽 반도체",
            "반도체 후공정",
        ],
        "thm_excl": ["기판", "PCB"],
        "desc_kw": [
            "반도체 제조",
            "반도체 장비",
            "반도체 공정",
            "반도체 소재",
            "반도체 검사",
            "반도체 테스트",
            "웨이퍼",
            "파운드리",
            "팹리스",
            "HBM",
            "전공정",
            "후공정",
            "포토레지스트",
            "식각",
            "증착장비",
        ],
        "dart_induty_prefix": ["261", "2621"],
    },
    "반도체 기판": {
        "ind_kw": [],
        "thm_kw": [
            "반도체 기판",
            "유리 기판",
            "PCB(FPCB 등)",
            "FC-BGA",
            "MLB",
        ],
        "thm_excl": [],
        "desc_kw": [
            "반도체 기판",
            "패키지기판",
            "패키지 기판",
            "FC-BGA",
            "FC-CSP",
            "유리기판",
            "유리 기판",
            "TGV",
            "인쇄회로기판",
            "FPCB",
            "다층인쇄회로기판",
            "동박적층판",
        ],
        "dart_induty_prefix": ["26221"],
    },
    "로봇": {
        "ind_kw": [],
        "thm_kw": [
            "로봇(산업용/협동로봇 등)",
            "피지컬 AI/휴머노이드 로봇",
        ],
        "thm_excl": [],
        "desc_kw": [
            "협동로봇",
            "휴머노이드",
            "산업용 로봇",
            "제조용 로봇",
            "물류로봇",
            "자율주행로봇",
            "서비스로봇",
            "로봇 액추에이터",
            "로봇 감속기",
            "로봇용 감속기",
            "수술로봇",
            "웨어러블 로봇",
            "보행로봇",
        ],
        "dart_induty_prefix": [],
    },
    "K-뷰티": {
        "ind_kw": ["화장품"],
        "thm_kw": [
            "화장품",
            "미용기기",
            "보톡스",
        ],
        "thm_excl": [],
        "desc_kw": [
            "화장품",
            "스킨케어",
            "색조화장품",
            "기초화장품",
            "미용의료기기",
            "미용기기",
            "피부미용",
            "에스테틱",
            "보툴리눔",
            "더마코스메틱",
            "화장품 용기",
            "화장품 ODM",
            "화장품 OEM",
        ],
        "dart_induty_prefix": ["20423"],
    },
    "K-엔터": {
        "ind_kw": ["방송과엔터테인먼트"],
        "thm_kw": [
            "엔터테인먼트",
            "음원/음반",
            "영상콘텐츠",
            "미디어(방송/신문)",
            "영화",
            "드라마",
        ],
        "thm_excl": [],
        "desc_kw": [
            "엔터테인먼트",
            "연예 매니지먼트",
            "아티스트 매니지먼트",
            "음반 기획",
            "음원 유통",
            "드라마 제작",
            "영화 제작",
            "영화 배급",
            "방송 프로그램 제작",
            "영상콘텐츠 제작",
            "팬덤 플랫폼",
        ],
        "dart_induty_prefix": ["591", "592", "601", "602"],
    },
    "조선": {
        "ind_kw": ["조선"],
        "thm_kw": [
            "조선",
            "조선기자재",
        ],
        "thm_excl": ["해운"],
        "desc_kw": [
            "선박 건조",
            "조선업",
            "조선기자재",
            "조선 기자재",
            "LNG선",
            "LNG운반선",
            "초저온 보냉재",
            "선박용 엔진",
            "선박엔진",
            "해양플랜트",
            "특수선 건조",
            "친환경 선박",
            "선박 블록",
        ],
        "dart_induty_prefix": ["311"],
    },
    "바이오": {
        "ind_kw": ["생물공학", "제약"],
        "thm_kw": [
            "제약업체",
            "바이오시밀러",
            "비만치료제",
            "면역항암제",
            "유전자 치료제",
            "줄기세포",
            "치매",
            "mRNA",
            "항암",
            "ADC",
            "신약",
        ],
        "thm_excl": [
            "바이오인식",
            "생체인식",
            "바이오디젤",
            "바이오매스",
            "바이오연료",
            "바이오가스",
        ],
        "desc_kw": [
            "바이오의약품",
            "바이오시밀러",
            "신약 개발",
            "신약개발",
            "항암제",
            "항체치료제",
            "이중항체",
            "세포치료제",
            "유전자치료제",
            "전문의약품",
            "완제의약품",
            "원료의약품",
            "제약사",
            "비만치료제",
            "GLP-1",
            "CDMO",
        ],
        "dart_induty_prefix": ["211", "212", "213"],
    },
}

MARKETS: dict[str, dict[str, Any]] = {
    "KOSDAQ": {
        "key": "KOSDAQ",
        "name": "코스닥",
        "label": "코스닥 (KOSDAQ)",
        "short_label": "KOSDAQ",
        "sosok": "1",
        "yf_suffix": ".KQ",
    },
    "KOSPI": {
        "key": "KOSPI",
        "name": "코스피",
        "label": "코스피 (KOSPI)",
        "short_label": "KOSPI",
        "sosok": "0",
        "yf_suffix": ".KS",
    },
}
MARKET_ORDER: list[str] = ["KOSDAQ", "KOSPI"]

MIN_CONSECUTIVE_DAYS = 5
MAX_CONSECUTIVE_TOP_N = 10
MIN_MARKET_CAP_KRW = 200_000_000_000  # 시가총액 2,000억 원 이상 1차 사전 필터
MIN_MARKET_CAP_EOK = 2000.0
TREND_DAYS = 7
AVG_PRICE_DAYS = 20
INST_HOLDING_DAYS = 250
NAVER_TREND_MAX_PAGE_SIZE = 60  # 네이버 금융 모바일 trend/price API 1회 최대 pageSize 제한
KST = datetime.timezone(datetime.timedelta(hours=9))
DEFAULT_DASHBOARD_URL = "https://cotton-ops.github.io/kosdaq-tracker/"
DEFAULT_GMAIL_ADDRESS = "cottonksh@gmail.com"

_THREAD_LOCAL = threading.local()


def _get_session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        _THREAD_LOCAL.session = sess
    return sess


def parse_number(raw: Any) -> int | None:
    if raw is None:
        return None
    s = str(raw).strip().replace(",", "").replace("+", "")
    if not s or s == "-":
        return None
    try:
        return int(round(float(s)))
    except ValueError:
        return None


def parse_float(raw: Any) -> float | None:
    if raw is None:
        return None
    s = str(raw).strip().replace(",", "").replace("+", "").replace("%", "")
    if not s or s == "-":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_korean_eok(raw: Any) -> float | None:
    """네이버 금융 시가총액 문자열(예: '4조 1,231억', '3,324억', '1조')을 억 원 단위 실수로 변환."""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s == "-":
        return None
    jo_match = re.search(r"([\d,]+(?:\.\d+)?)\s*조", s)
    eok_match = re.search(r"([\d,]+(?:\.\d+)?)\s*억", s)
    if jo_match or eok_match:
        total_eok = 0.0
        if jo_match:
            total_eok += float(jo_match.group(1).replace(",", "")) * 10000.0
        if eok_match:
            total_eok += float(eok_match.group(1).replace(",", ""))
        return round(total_eok, 1)
    val = parse_float(s)
    return round(val, 1) if val is not None else None


def calc_20d_avg_price(
    flow_records: list[dict[str, Any]],
    vol_key: str,
    val_key: str,
    current_price: int,
    window: int = AVG_PRICE_DAYS,
) -> tuple[int | None, float | None, int]:
    """최근 20거래일 중 순매수 거래일의 '순매수 거래대금 총합 ÷ 순매수 거래량 총합'으로 추정 평단가 및 평단가 대비 수익률(괴리율, %) 계산."""
    recent = flow_records[:window]
    buy_days = [r for r in recent if (r.get(vol_key) or 0) > 0 and (r.get(val_key) or 0) > 0]
    if not buy_days:
        return None, None, 0
    total_vol = sum(int(r[vol_key]) for r in buy_days)
    total_val = sum(int(r[val_key]) for r in buy_days)
    if total_vol <= 0 or total_val <= 0:
        return None, None, 0
    avg_price = int(round(total_val / total_vol))
    gap_pct = (
        round(((current_price - avg_price) / avg_price) * 100.0, 2)
        if current_price and current_price > 0 and avg_price > 0
        else None
    )
    return avg_price, gap_pct, len(buy_days)


EXCLUDED_NAME_TOKENS: tuple[str, ...] = (
    "스팩",
    "SPAC",
    "리츠",
    "REIT",
    "인프라",
    "ETF",
    "ETN",
    "KODEX",
    "TIGER",
    "KBSTAR",
    "RISE",
    "ACE",
    "SOL",
    "HANARO",
    "ARIRANG",
    "PLUS",
    "KOSEF",
    "KIWOOM",
    "TIMEFOLIO",
    "WOORI",
    "KOACT",
    "FOCUS",
    "TREX",
    "마이티",
    "마이다스",
    "우B",
    "우C",
    "(우)",
    "우선주",
)


def is_excluded_name_or_code(code: str, name: str) -> bool:
    """스팩(SPAC)·리츠·우선주·ETF/ETN 등 비보통주 제외 판별."""
    if len(code) != 6 or not code.isdigit() or not name:
        return True
    # 한국 거래소 보통주 코드는 끝자리 '0' (5/7/8/9/K/L 등은 우선주·신주인수권 등)
    if code[-1] != "0":
        return True
    upper_name = name.upper()
    if any(tok.upper() in upper_name for tok in EXCLUDED_NAME_TOKENS):
        return True
    return False


def is_ordinary_listed_stock(item: dict[str, Any]) -> bool:
    """ETF/ETN/스팩/리츠/우선주/거래정지 종목을 제외하고 활성 상장 보통주만 선별합니다."""
    if item.get("stockEndType") != "stock":
        return False
    stop_code = str((item.get("tradeStopType") or {}).get("code", "1"))
    if stop_code != "1":
        return False
    code = str(item.get("itemCode", "")).strip()
    name = str(item.get("stockName", "")).strip()
    return not is_excluded_name_or_code(code, name)


def _try_pykrx_zero_base_load(
    today_date: datetime.date,
) -> dict[str, Any]:
    """
    Step 1 & 2 (pykrx 우선): 하드코딩 종목 없이 pykrx.stock.get_market_cap(latest_date, market='KOSDAQ'/'KOSPI')로
    당일 상장 전체 종목을 로드한 뒤 시총 2,000억 원 이상 활성 보통주만 1차 필터링합니다.
    (KRX 네트워크 지연/차단 대비 daemon 스레드 12초 타임아웃 보호)
    """
    result: dict[str, Any] = {
        "done": False,
        "ok": False,
        "by_market": None,
        "raw_counts": {m: 0 for m in MARKET_ORDER},
        "use_flow": False,
        "use_cap": False,
        "last_dt": None,
        "error": None,
    }

    def _worker() -> None:
        try:
            from pykrx import stock

            # 최근 영업일 탐색 (주말·공휴일 자동 보정, 하드코딩 종목 미사용)
            latest_ymd: str | None = None
            dfs_by_market: dict[str, Any] = {}
            for offset in range(0, 8):
                cand_ymd = (today_date - datetime.timedelta(days=offset)).strftime("%Y%m%d")
                try:
                    df_kq = stock.get_market_cap(cand_ymd, market="KOSDAQ")
                    if df_kq is None or df_kq.empty or "시가총액" not in df_kq.columns:
                        continue
                    if float(df_kq["시가총액"].sum()) <= 0:
                        continue
                    df_ks = stock.get_market_cap(cand_ymd, market="KOSPI")
                    if df_ks is None or df_ks.empty or "시가총액" not in df_ks.columns:
                        continue
                    latest_ymd = cand_ymd
                    dfs_by_market = {"KOSDAQ": df_kq, "KOSPI": df_ks}
                    break
                except Exception as exc:
                    result["error"] = str(exc)
                    break

            if not latest_ymd or not dfs_by_market:
                return

            by_market: dict[str, list[dict[str, Any]]] = {m: [] for m in MARKET_ORDER}
            raw_counts: dict[str, int] = {m: 0 for m in MARKET_ORDER}

            for mkt in MARKET_ORDER:
                df = dfs_by_market[mkt]
                raw_counts[mkt] = int(len(df))
                df_filtered = df[df["시가총액"] >= MIN_MARKET_CAP_KRW]
                for ticker, row in df_filtered.iterrows():
                    code = str(ticker).strip()
                    if len(code) != 6 or not code.isdigit() or code[-1] != "0":
                        continue
                    name = str(stock.get_market_ticker_name(code) or code).strip()
                    if is_excluded_name_or_code(code, name):
                        continue
                    mcap_eok = round(float(row["시가총액"]) / 1e8, 1)
                    cp = int(round(float(row["종가"]))) if "종가" in df.columns and row["종가"] else None
                    by_market[mkt].append(
                        {
                            "market": mkt,
                            "code": code,
                            "name": name,
                            "current_price": cp,
                            "change_pct": None,
                            "market_cap_eok": mcap_eok,
                        }
                    )

            if not (by_market["KOSDAQ"] or by_market["KOSPI"]):
                return

            # pykrx 수급·외국인 엔드포인트 가용성 동적 점검 (추출된 첫 번째 종목 코드 사용 — 하드코딩 없음)
            sample_code = (by_market["KOSDAQ"] or by_market["KOSPI"])[0]["code"]
            start_ymd = (
                datetime.datetime.strptime(latest_ymd, "%Y%m%d").date() - datetime.timedelta(days=14)
            ).strftime("%Y%m%d")
            use_flow = False
            try:
                df_val = stock.get_market_trading_value_by_date(start_ymd, latest_ymd, sample_code)
                if df_val is not None and not df_val.empty and "기관합계" in df_val.columns:
                    use_flow = True
            except Exception:
                use_flow = False

            result["ok"] = True
            result["by_market"] = by_market
            result["raw_counts"] = raw_counts
            result["use_flow"] = use_flow
            result["use_cap"] = True
            result["last_dt"] = latest_ymd
        except Exception as exc:
            result["error"] = str(exc)
        finally:
            result["done"] = True

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    t.join(timeout=12)

    if not result["done"]:
        logger.info("Step 1 pykrx 전 종목 시총 조회 타임아웃(12초) -> 네이버 전 종목 시총 API로 Zero-Base 폴백합니다.")
    elif not result["ok"]:
        logger.info(
            "Step 1 pykrx 전 종목 시총 조회 불가(%s) -> 네이버 전 종목 시총 API로 Zero-Base 폴백합니다.",
            result.get("error") or "KRX 응답 없음",
        )
    return result


def step1_and_step2_zero_base_scan(
    today_date: datetime.date,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, int], str, bool, bool, str | None]:
    """
    Step 1 (전 종목 시총 로드) + Step 2 (1차 필터: 시총 2,000억 미만·스팩·리츠·우선주·ETF/ETN 제외).
    pykrx.stock.get_market_cap()을 최우선 시도하고, KRX 차단 시 네이버 금융 전 종목 시총 API로 백지상태 스캔합니다.
    """
    krx = _try_pykrx_zero_base_load(today_date)
    if krx["ok"] and krx["by_market"] is not None:
        by_market = krx["by_market"]
        raw_counts = krx["raw_counts"]
        logger.info(
            "[Step 1] pykrx 전 종목 로드 완료: 총 %d종목 (코스닥 %d · 코스피 %d) [기준일 %s]",
            sum(raw_counts.values()),
            raw_counts["KOSDAQ"],
            raw_counts["KOSPI"],
            krx["last_dt"],
        )
        logger.info(
            "[Step 2] 1차 필터 완료 (시총 %.0f억+ 보통주, 스팩/리츠/우선주/ETF·ETN 제외): 총 %d종목 (코스닥 %d · 코스피 %d)",
            MIN_MARKET_CAP_EOK,
            sum(len(v) for v in by_market.values()),
            len(by_market["KOSDAQ"]),
            len(by_market["KOSPI"]),
        )
        return by_market, raw_counts, "pykrx", bool(krx["use_flow"]), bool(krx["use_cap"]), krx["last_dt"]

    # 폴백: 네이버 금융 전 종목 시총 API (전체 상장 종목 수 totalCount 집계 + 시총 2,000억+ 필터)
    by_market: dict[str, list[dict[str, Any]]] = {m: [] for m in MARKET_ORDER}
    raw_counts: dict[str, int] = {m: 0 for m in MARKET_ORDER}
    sess = requests.Session()
    try:
        for mkt in MARKET_ORDER:
            seen_codes: set[str] = set()
            page = 1
            while True:
                url = f"https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={page}&pageSize=100"
                resp = sess.get(url, headers=HEADERS, timeout=12)
                if resp.status_code != 200 or not resp.text.strip():
                    break
                payload = resp.json()
                if page == 1:
                    tc = parse_number(payload.get("totalCount"))
                    if tc is not None and tc > 0:
                        raw_counts[mkt] = tc
                batch = payload.get("stocks") or []
                if not batch:
                    break
                if raw_counts[mkt] == 0:
                    raw_counts[mkt] += len(batch)
                reached_below_threshold = False
                for s in batch:
                    mcap_raw = parse_number(s.get("marketValueRaw"))
                    mcap_eok = (
                        round(mcap_raw / 1e8, 1)
                        if mcap_raw is not None
                        else parse_korean_eok(s.get("marketValueHangeul"))
                    )
                    if mcap_eok is not None and mcap_eok < MIN_MARKET_CAP_EOK:
                        reached_below_threshold = True
                        continue
                    if not is_ordinary_listed_stock(s):
                        continue
                    if mcap_eok is None or mcap_eok < MIN_MARKET_CAP_EOK:
                        continue
                    code = str(s["itemCode"]).strip()
                    if code in seen_codes:
                        continue
                    seen_codes.add(code)
                    cp = parse_number(s.get("closePriceRaw"))
                    if cp is None:
                        cp = parse_number(s.get("closePrice"))
                    chg = parse_float(s.get("fluctuationsRatio"))
                    cmp_info = s.get("compareToPreviousPrice") or {}
                    cmp_code = str(cmp_info.get("code", ""))
                    if chg is not None:
                        if cmp_code in ("4", "5") and chg > 0:
                            chg = -chg
                        elif cmp_code == "3":
                            chg = 0.0
                        chg = round(chg, 2)
                    by_market[mkt].append(
                        {
                            "market": mkt,
                            "code": code,
                            "name": str(s.get("stockName", code)).strip(),
                            "current_price": cp,
                            "change_pct": chg,
                            "market_cap_eok": mcap_eok,
                        }
                    )
                if len(batch) < 100 or reached_below_threshold:
                    break
                page += 1
    finally:
        sess.close()

    logger.info(
        "[Step 1] 네이버 전 종목 시총 로드 완료: 총 %d종목 (코스닥 %d · 코스피 %d)",
        sum(raw_counts.values()),
        raw_counts["KOSDAQ"],
        raw_counts["KOSPI"],
    )
    logger.info(
        "[Step 2] 1차 필터 완료 (시총 %.0f억+ 보통주, 스팩/리츠/우선주/ETF·ETN 제외): 총 %d종목 (코스닥 %d · 코스피 %d)",
        MIN_MARKET_CAP_EOK,
        sum(len(v) for v in by_market.values()),
        len(by_market["KOSDAQ"]),
        len(by_market["KOSPI"]),
    )
    return by_market, raw_counts, "naver", False, False, None


def scan_5d_consecutive_investors(
    all_stocks: list[dict[str, Any]],
    today_ymd: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """전 상장 보통주를 병렬 스캔하여 '기관 5거래일+ 연속 순매수' 및 '외국인 5거래일+ 연속 순매수' 종목을 동시 추출합니다."""

    def _check_one(stock_meta: dict[str, Any]) -> tuple[bool, bool, dict[str, Any]]:
        code = stock_meta["code"]
        sess = _get_session()
        try:
            url = f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=6&bizdate={today_ymd}"
            resp = sess.get(url, headers=HEADERS, timeout=8)
            if resp.status_code != 200 or not resp.text.strip():
                return False, False, stock_meta
            arr = resp.json()
            if not isinstance(arr, list) or len(arr) < MIN_CONSECUTIVE_DAYS:
                return False, False, stock_meta
            inst_consec = 0
            for row in arr[:MIN_CONSECUTIVE_DAYS]:
                inst_vol = parse_number(row.get("organPureBuyQuant"))
                if inst_vol is not None and inst_vol > 0:
                    inst_consec += 1
                else:
                    break
            frgn_consec = 0
            for row in arr[:MIN_CONSECUTIVE_DAYS]:
                frgn_vol = parse_number(row.get("foreignerPureBuyQuant"))
                if frgn_vol is not None and frgn_vol > 0:
                    frgn_consec += 1
                else:
                    break
            return (
                inst_consec >= MIN_CONSECUTIVE_DAYS,
                frgn_consec >= MIN_CONSECUTIVE_DAYS,
                stock_meta,
            )
        except Exception:
            return False, False, stock_meta

    passed_inst: list[dict[str, Any]] = []
    passed_frgn: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=24) as executor:
        for ok_inst, ok_frgn, meta in executor.map(_check_one, all_stocks):
            if ok_inst:
                passed_inst.append(meta)
            if ok_frgn:
                passed_frgn.append(meta)

    logger.info(
        "1차 전수 스캔 완료 (기관 %d거래일+ 연속 순매수): 총 %d종목 통과 (코스닥 %d종목 · 코스피 %d종목)",
        MIN_CONSECUTIVE_DAYS,
        len(passed_inst),
        sum(1 for x in passed_inst if x["market"] == "KOSDAQ"),
        sum(1 for x in passed_inst if x["market"] == "KOSPI"),
    )
    logger.info(
        "1차 전수 스캔 완료 (외국인 %d거래일+ 연속 순매수): 총 %d종목 통과 (코스닥 %d종목 · 코스피 %d종목)",
        MIN_CONSECUTIVE_DAYS,
        len(passed_frgn),
        sum(1 for x in passed_frgn if x["market"] == "KOSDAQ"),
        sum(1 for x in passed_frgn if x["market"] == "KOSPI"),
    )
    return passed_inst, passed_frgn


def build_dynamic_sector_catalog() -> tuple[dict[str, dict[str, list[str]]], dict[str, str]]:
    """네이버 금융 공식 업종·테마 API에서 7대 섹터 소속 종목과 업종/테마 태그 맵을 동적 구축합니다."""
    sess = requests.Session()
    industries: list[dict[str, Any]] = []
    themes: list[dict[str, Any]] = []
    try:
        r_ind = sess.get("https://m.stock.naver.com/api/stocks/industry?page=1&pageSize=100", headers=HEADERS, timeout=10)
        if r_ind.status_code == 200 and r_ind.text.strip():
            industries = r_ind.json().get("groups") or []

        for page in range(1, 10):
            r_thm = sess.get(
                f"https://m.stock.naver.com/api/stocks/theme?page={page}&pageSize=100",
                headers=HEADERS,
                timeout=10,
            )
            if r_thm.status_code != 200 or not r_thm.text.strip():
                break
            gs = r_thm.json().get("groups") or []
            if not gs:
                break
            themes.extend(gs)
            if len(gs) < 100:
                break
    finally:
        sess.close()

    jobs: list[tuple[str, int, str, str]] = []
    for sector, rule in SECTOR_RULES.items():
        for g in industries:
            nm = str(g.get("name", ""))
            if any(kw in nm for kw in rule["ind_kw"]):
                jobs.append(("industry", int(g["no"]), nm, sector))
        for g in themes:
            nm = str(g.get("name", ""))
            if any(ex in nm for ex in rule["thm_excl"]):
                continue
            if any(kw in nm for kw in rule["thm_kw"]):
                jobs.append(("theme", int(g["no"]), nm, sector))

    def _fetch_group(job: tuple[str, int, str, str]) -> tuple[str, str, str, list[str]]:
        kind, no, name, sector = job
        s = _get_session()
        codes: list[str] = []
        page = 1
        while True:
            try:
                r = s.get(
                    f"https://m.stock.naver.com/api/stocks/{kind}/{no}?page={page}&pageSize=100",
                    headers=HEADERS,
                    timeout=10,
                )
                if r.status_code != 200 or not r.text.strip():
                    break
                arr = r.json().get("stocks") or []
                if not arr:
                    break
                for item in arr:
                    if item.get("stockEndType") == "stock":
                        codes.append(str(item.get("itemCode", "")).strip())
                if len(arr) < 100:
                    break
                page += 1
            except Exception:
                break
        return kind, sector, name, codes

    code_sector_tags: dict[str, dict[str, list[str]]] = {}
    code_industry_name: dict[str, str] = {}

    with ThreadPoolExecutor(max_workers=16) as executor:
        for kind, sector, gname, codes in executor.map(_fetch_group, jobs):
            for c in codes:
                if not c:
                    continue
                if kind == "industry" and c not in code_industry_name:
                    code_industry_name[c] = gname
                tag_list = code_sector_tags.setdefault(c, {}).setdefault(sector, [])
                if gname not in tag_list:
                    tag_list.append(gname)

    logger.info(
        "네이버 업종(%d개)·테마(%d개) 기반 7대 섹터 동적 매핑 완료: 고유 %d종목 태깅",
        len(industries),
        len(themes),
        len(code_sector_tags),
    )
    return code_sector_tags, code_industry_name


def fetch_wisereport_summary(code: str) -> str:
    """네이버 금융 기업개요(WiseReport) 사업내용 텍스트를 조회합니다."""
    sess = _get_session()
    try:
        r = sess.get(
            f"https://navercomp.wisereport.co.kr/v2/company/c1010001.aspx?cmp_cd={code}",
            headers=HEADERS,
            timeout=8,
        )
        if r.status_code != 200 or not r.text:
            return ""
        soup = BeautifulSoup(r.text, "lxml")
        parts = [li.get_text(" ", strip=True) for li in soup.select(".cmp_comment li")]
        return " ".join(parts)
    except Exception:
        return ""


def load_opendart_corp_map(api_key: str) -> dict[str, str]:
    """OPENDART_API_KEY가 설정된 경우 종목코드 -> corp_code 매핑을 1회 로드합니다."""
    if not api_key:
        return {}
    try:
        r = requests.get(
            "https://opendart.fss.or.kr/api/corpCode.xml",
            params={"crtfc_key": api_key},
            timeout=15,
        )
        if r.status_code != 200:
            return {}
        with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
            xml_name = zf.namelist()[0]
            root = ET.fromstring(zf.read(xml_name))
        mapping: dict[str, str] = {}
        for el in root.findall("list"):
            stock_code = (el.findtext("stock_code") or "").strip()
            corp_code = (el.findtext("corp_code") or "").strip()
            if len(stock_code) == 6 and corp_code:
                mapping[stock_code] = corp_code
        logger.info("Open DART 고유번호 매핑 로드 완료: %d종목", len(mapping))
        return mapping
    except Exception as exc:
        logger.info("Open DART 고유번호 로드 생략(%s) -> 네이버 업종·테마·기업개요 중심으로 분류합니다.", exc)
        return {}


def fetch_opendart_induty_code(api_key: str, corp_code: str) -> str:
    """Open DART 기업개황 API(company.json)에서 표준산업분류코드(induty_code)를 조회합니다."""
    if not api_key or not corp_code:
        return ""
    sess = _get_session()
    try:
        r = sess.get(
            "https://opendart.fss.or.kr/api/company.json",
            params={"crtfc_key": api_key, "corp_code": corp_code},
            timeout=8,
        )
        if r.status_code != 200:
            return ""
        data = r.json()
        if str(data.get("status", "")) == "000":
            return str(data.get("induty_code", "")).strip()
    except Exception:
        pass
    return ""


def format_auto_specialty(tags: list[str], ind_name: str | None = None) -> str:
    """자동 분류된 업종/테마 태그를 대시보드용 한 줄 주력 분야 태그로 정제합니다."""
    cleaned: list[str] = []
    for raw in tags:
        # 괄호 안 장문 설명 축약
        short = re.sub(r"\([^)]*\)", "", raw).strip() or raw
        if short and short not in cleaned:
            cleaned.append(short)
    if not cleaned and ind_name:
        cleaned.append(ind_name)
    return " · ".join(cleaned[:2])


def classify_stocks_to_7_sectors(
    target_stocks: list[dict[str, Any]],
    code_sector_tags: dict[str, dict[str, list[str]]],
    code_industry_name: dict[str, str],
    dart_api_key: str,
    dart_corp_map: dict[str, str],
    enrich_cache: dict[str, dict[str, list[str]]],
    stage_label: str = "Step 4",
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """
    대상 종목들을 네이버 금융 업종·테마 + 기업개요(WiseReport) + Open DART 기업개황으로
    7대 섹터에 자동 분류합니다 (7대 섹터 외 기타 업종 자동 제외).
    """
    used_dart = bool(dart_api_key and dart_corp_map)
    unmapped = [
        s for s in target_stocks if s["code"] not in code_sector_tags and s["code"] not in enrich_cache
    ]

    def _enrich_unmapped(stock_meta: dict[str, Any]) -> tuple[str, dict[str, list[str]]]:
        code = stock_meta["code"]
        summary_txt = fetch_wisereport_summary(code)
        dart_induty = ""
        if used_dart and code in dart_corp_map:
            dart_induty = fetch_opendart_induty_code(dart_api_key, dart_corp_map[code])

        matched: dict[str, list[str]] = {}
        for sector, rule in SECTOR_RULES.items():
            hits: list[str] = []
            if summary_txt:
                for kw in rule["desc_kw"]:
                    if kw in summary_txt:
                        hits.append(kw)
                        if len(hits) >= 2:
                            break
            if dart_induty and any(dart_induty.startswith(pfx) for pfx in rule["dart_induty_prefix"]):
                if f"DART업종({dart_induty})" not in hits:
                    hits.append(f"DART업종({dart_induty})")
            if hits:
                matched[sector] = hits
        return code, matched

    if unmapped:
        newly_mapped = 0
        with ThreadPoolExecutor(max_workers=20) as executor:
            for code, m_sec in executor.map(_enrich_unmapped, unmapped):
                enrich_cache[code] = m_sec
                if m_sec:
                    newly_mapped += 1
        logger.info(
            "[%s] 기업개요(WiseReport)·Open DART 보완 분류 완료: 미분류 %d종목 중 %d종목 추가 매핑",
            stage_label,
            len(unmapped),
            newly_mapped,
        )

    classified: dict[str, dict[str, list[dict[str, Any]]]] = {
        m: {s: [] for s in SECTOR_ORDER} for m in MARKET_ORDER
    }

    for s_meta in target_stocks:
        code = s_meta["code"]
        mkt = s_meta["market"]
        sec_map = code_sector_tags.get(code) or enrich_cache.get(code)
        if not sec_map:
            continue
        ind_name = code_industry_name.get(code)
        for sector, tags in sec_map.items():
            if sector not in classified[mkt]:
                continue
            specialty = format_auto_specialty(tags, ind_name)
            classified[mkt][sector].append(
                {
                    **s_meta,
                    "sector": sector,
                    "specialty": specialty,
                }
            )

    return classified


def fetch_pykrx_market_cap_and_foreign(code: str, end_ymd: str) -> dict[str, Any]:
    """pykrx로 최신 거래일 시가총액(억 원), 상장주식수, 외국인 보유수량/지분율(%) 조회."""
    from pykrx import stock

    end_dt = datetime.datetime.strptime(end_ymd, "%Y%m%d").date()
    start_ymd = (end_dt - datetime.timedelta(days=14)).strftime("%Y%m%d")
    out: dict[str, Any] = {}

    logging.disable(logging.CRITICAL)
    try:
        try:
            df_cap = stock.get_market_cap_by_date(start_ymd, end_ymd, code)
            if df_cap is not None and not df_cap.empty:
                latest_cap = df_cap.iloc[-1]
                if "시가총액" in df_cap.columns and latest_cap["시가총액"] is not None:
                    out["market_cap_eok"] = round(float(latest_cap["시가총액"]) / 1e8, 1)
                if "상장주식수" in df_cap.columns and latest_cap["상장주식수"] is not None:
                    out["listed_shares"] = int(latest_cap["상장주식수"])
        except Exception:
            pass

        try:
            df_frgn = stock.get_exhaustion_rates_of_foreign_investment_by_date(start_ymd, end_ymd, code)
            if df_frgn is not None and not df_frgn.empty:
                latest_frgn = df_frgn.iloc[-1]
                if "보유수량" in df_frgn.columns and latest_frgn["보유수량"] is not None:
                    out["frgn_holding_shares"] = int(latest_frgn["보유수량"])
                if "지분율" in df_frgn.columns and latest_frgn["지분율"] is not None:
                    out["frgn_holding_ratio"] = round(float(latest_frgn["지분율"]), 2)
                if "상장주식수" in df_frgn.columns and latest_frgn["상장주식수"] is not None and "listed_shares" not in out:
                    out["listed_shares"] = int(latest_frgn["상장주식수"])
        except Exception:
            pass
    finally:
        logging.disable(logging.NOTSET)

    return out


def fetch_pykrx_investor_daily(code: str, end_ymd: str) -> list[dict[str, Any]]:
    """pykrx로 최근 250거래일(약 1년) 종가·등락률 및 기관·외국인 순매수 금액/수량 조회 (최신일 우선 정렬)."""
    from pykrx import stock

    end_dt = datetime.datetime.strptime(end_ymd, "%Y%m%d").date()
    lookback_cal_days = max(110, int(INST_HOLDING_DAYS * 1.65) + 20)
    start_ymd = (end_dt - datetime.timedelta(days=lookback_cal_days)).strftime("%Y%m%d")

    df_val = stock.get_market_trading_value_by_date(start_ymd, end_ymd, code)
    df_vol = stock.get_market_trading_volume_by_date(start_ymd, end_ymd, code)
    if df_val is None or df_val.empty or df_vol is None or df_vol.empty:
        return []
    if "기관합계" not in df_val.columns or "기관합계" not in df_vol.columns:
        return []

    df_ohlcv = None
    try:
        df_ohlcv = stock.get_market_ohlcv_by_date(start_ymd, end_ymd, code)
    except Exception:
        df_ohlcv = None

    has_frgn_val = "외국인합계" in df_val.columns
    has_frgn_vol = "외국인합계" in df_vol.columns
    has_close = df_ohlcv is not None and not df_ohlcv.empty and "종가" in df_ohlcv.columns
    has_chg = df_ohlcv is not None and not df_ohlcv.empty and "등락률" in df_ohlcv.columns

    records: list[dict[str, Any]] = []
    for dt_idx in sorted(df_val.index, reverse=True)[:INST_HOLDING_DAYS]:
        ymd = dt_idx.strftime("%Y-%m-%d")
        inst_val_krw = int(df_val.loc[dt_idx, "기관합계"])
        inst_vol = int(df_vol.loc[dt_idx, "기관합계"]) if dt_idx in df_vol.index else 0
        frgn_val_krw = int(df_val.loc[dt_idx, "외국인합계"]) if has_frgn_val else 0
        frgn_vol = (
            int(df_vol.loc[dt_idx, "외국인합계"])
            if (has_frgn_vol and dt_idx in df_vol.index)
            else 0
        )
        cp = (
            int(round(float(df_ohlcv.loc[dt_idx, "종가"])))
            if (has_close and dt_idx in df_ohlcv.index)
            else None
        )
        chg = (
            round(float(df_ohlcv.loc[dt_idx, "등락률"]), 2)
            if (has_chg and dt_idx in df_ohlcv.index)
            else None
        )
        records.append(
            {
                "date": ymd,
                "inst_vol": inst_vol,
                "inst_val_krw": inst_val_krw,
                "frgn_vol": frgn_vol,
                "frgn_val_krw": frgn_val_krw,
                "close_price": cp,
                "change_pct": chg,
                "frgn_hold_ratio": None,
            }
        )
    return records


def fetch_naver_trend_raw(
    session: requests.Session,
    code: str,
    bizdate: str,
    target_days: int = INST_HOLDING_DAYS,
) -> list[dict[str, Any]]:
    """네이버 금융 모바일 trend API를 60거래일 단위로 커서 페이지네이션해 최대 target_days 거래일 조회."""
    collected: list[dict[str, Any]] = []
    seen_dates: set[str] = set()
    cursor_bizdate = bizdate

    while len(collected) < target_days:
        need = min(NAVER_TREND_MAX_PAGE_SIZE, target_days - len(collected))
        trend_url = (
            f"https://m.stock.naver.com/api/stock/{code}/trend"
            f"?pageSize={need}&bizdate={cursor_bizdate}"
        )
        r_trend = session.get(trend_url, headers=HEADERS, timeout=10)
        if r_trend.status_code != 200 or not r_trend.text.strip():
            break
        chunk = r_trend.json()
        if not isinstance(chunk, list) or not chunk:
            break

        added = 0
        for item in chunk:
            bd = str(item.get("bizdate", "")).strip()
            if len(bd) != 8 or bd in seen_dates:
                continue
            seen_dates.add(bd)
            collected.append(item)
            added += 1

        next_cursor = str(chunk[-1].get("bizdate", "")).strip()
        if not next_cursor or next_cursor == cursor_bizdate or added == 0 or len(chunk) < need:
            break
        cursor_bizdate = next_cursor

    return collected


def fetch_naver_investor_daily(session: requests.Session, code: str, bizdate: str) -> list[dict[str, Any]]:
    """네이버 금융 모바일 JSON API(trend + price)로 최근 250거래일(약 1년) 종가·등락률 및 기관·외국인 순매수 조회."""
    trend_list = fetch_naver_trend_raw(session, code, bizdate, target_days=INST_HOLDING_DAYS)
    if not trend_list:
        return []

    price_page_size = min(INST_HOLDING_DAYS, NAVER_TREND_MAX_PAGE_SIZE)
    price_url = f"https://m.stock.naver.com/api/stock/{code}/price?pageSize={price_page_size}&page=1"

    price_map: dict[str, int] = {}
    change_map: dict[str, float] = {}
    r_price = session.get(price_url, headers=HEADERS, timeout=10)
    if r_price.status_code == 200 and r_price.text.strip():
        for row in r_price.json():
            dt_raw = str(row.get("localTradedAt", "")).replace("-", "")
            cp = parse_number(row.get("closePrice"))
            if dt_raw and cp is not None:
                price_map[dt_raw] = cp
            chg = parse_float(row.get("fluctuationsRatio"))
            if dt_raw and chg is not None:
                cmp_info = row.get("compareToPreviousPrice") or {}
                cmp_code = str(cmp_info.get("code", ""))
                if cmp_code in ("4", "5") and chg > 0:
                    chg = -chg
                elif cmp_code == "3":
                    chg = 0.0
                change_map[dt_raw] = round(chg, 2)

    records: list[dict[str, Any]] = []
    for item in trend_list:
        ymd_compact = str(item.get("bizdate", "")).strip()
        if len(ymd_compact) != 8:
            continue
        inst_vol = parse_number(item.get("organPureBuyQuant"))
        if inst_vol is None:
            continue
        frgn_vol = parse_number(item.get("foreignerPureBuyQuant")) or 0
        frgn_hold_ratio = parse_float(item.get("foreignerHoldRatio"))
        cp = parse_number(item.get("closePrice"))
        if cp is None:
            cp = price_map.get(ymd_compact)
        chg = change_map.get(ymd_compact)
        inst_val_krw = inst_vol * cp if cp is not None else 0
        frgn_val_krw = frgn_vol * cp if cp is not None else 0
        formatted_date = f"{ymd_compact[:4]}-{ymd_compact[4:6]}-{ymd_compact[6:8]}"
        records.append(
            {
                "date": formatted_date,
                "inst_vol": inst_vol,
                "inst_val_krw": inst_val_krw,
                "frgn_vol": frgn_vol,
                "frgn_val_krw": frgn_val_krw,
                "close_price": cp,
                "change_pct": chg,
                "frgn_hold_ratio": round(frgn_hold_ratio, 2) if frgn_hold_ratio is not None else None,
            }
        )
    return records


def fetch_yfinance_target_price(code: str, yf_suffix: str = ".KQ") -> int | None:
    """네이버 컨센서스가 없을 때 Yahoo Finance({code}.KQ / .KS) 목표주가를 보조 조회합니다."""
    try:
        import yfinance as yf

        info = yf.Ticker(f"{code}{yf_suffix}").info
        target = info.get("targetMeanPrice")
        if target and float(target) > 0:
            return int(round(float(target)))
    except Exception:
        pass
    return None


def analyze_stock_detail(
    stock_meta: dict[str, Any],
    use_pykrx_flow: bool,
    use_pykrx_cap: bool,
    pykrx_end_ymd: str | None,
    today_ymd: str,
) -> dict[str, Any] | None:
    """선별된 종목(코드 기준)의 250거래일(약 1년) 수급, 시총, 보유현황, 20일 평단가, 목표주가, 7일 추세를 정밀 수집합니다."""
    market = stock_meta["market"]
    code = stock_meta["code"]
    yf_suffix = MARKETS[market]["yf_suffix"]
    session = _get_session()

    try:
        name = stock_meta.get("name") or code
        current_price = stock_meta.get("current_price")
        change_pct = stock_meta.get("change_pct")
        seed_mcap_eok = stock_meta.get("market_cap_eok")

        if current_price is None:
            r_basic = session.get(
                f"https://m.stock.naver.com/api/stock/{code}/basic",
                headers=HEADERS,
                timeout=10,
            )
            if r_basic.status_code != 200:
                return None
            basic = r_basic.json()
            name = str(basic.get("stockName", code)).strip()
            current_price = parse_number(basic.get("closePrice"))
            change_pct = parse_float(basic.get("fluctuationsRatio"))
            if current_price is None:
                return None

        # 1. 증권사 목표주가 컨센서스 + 시가총액·외국인 지분율 보조 수집 (네이버 금융 integration)
        target_price: int | None = None
        target_source: str | None = None
        naver_market_cap_eok: float | None = seed_mcap_eok
        naver_frgn_ratio: float | None = None
        r_integ = session.get(
            f"https://m.stock.naver.com/api/stock/{code}/integration",
            headers=HEADERS,
            timeout=10,
        )
        if r_integ.status_code == 200 and r_integ.text.strip():
            integ = r_integ.json()
            c_info = integ.get("consensusInfo") or {}
            t_val = parse_number(c_info.get("priceTargetMean"))
            if t_val and t_val > 0:
                target_price = t_val
                target_source = "naver"

            for info_item in integ.get("totalInfos") or []:
                info_code = info_item.get("code")
                if info_code == "marketValue" and naver_market_cap_eok is None:
                    naver_market_cap_eok = parse_korean_eok(info_item.get("value"))
                elif info_code == "foreignRate":
                    fr = parse_float(info_item.get("value"))
                    if fr is not None:
                        naver_frgn_ratio = round(fr, 2)

        if target_price is None:
            yf_target = fetch_yfinance_target_price(code, yf_suffix=yf_suffix)
            if yf_target:
                target_price = yf_target
                target_source = "yahoo"

        upside_pct: float | None = None
        if target_price and current_price > 0:
            upside_pct = round(((target_price - current_price) / current_price) * 100.0, 2)

        # 2. 최근 250거래일(약 1년) 기관·외국인 수급 내역 (pykrx 우선, 불가 시 네이버 금융 API)
        flow_records: list[dict[str, Any]] = []
        flow_source = "naver"
        if use_pykrx_flow and pykrx_end_ymd:
            try:
                flow_records = fetch_pykrx_investor_daily(code, pykrx_end_ymd)
                if flow_records:
                    flow_source = "pykrx"
            except Exception:
                flow_records = []

        if not flow_records:
            flow_records = fetch_naver_investor_daily(session, code, today_ymd)
            flow_source = "naver"

        if not flow_records:
            return None

        # 3. 시가총액 & 외국인 보유현황 (pykrx 우선, 불가 시 네이버 금융 API 폴백)
        market_cap_eok: float | None = None
        market_cap_source: str | None = None
        listed_shares: int | None = None
        frgn_holding_shares: int | None = None
        frgn_holding_ratio: float | None = None
        frgn_holding_eok: float | None = None
        frgn_holding_source: str | None = None

        if use_pykrx_cap and pykrx_end_ymd:
            krx_info = fetch_pykrx_market_cap_and_foreign(code, pykrx_end_ymd)
            if krx_info.get("market_cap_eok") is not None:
                market_cap_eok = krx_info["market_cap_eok"]
                market_cap_source = "pykrx"
            if krx_info.get("listed_shares") is not None:
                listed_shares = krx_info["listed_shares"]
            if krx_info.get("frgn_holding_shares") is not None:
                frgn_holding_shares = krx_info["frgn_holding_shares"]
                frgn_holding_source = "pykrx"
            if krx_info.get("frgn_holding_ratio") is not None:
                frgn_holding_ratio = krx_info["frgn_holding_ratio"]

        if market_cap_eok is None and naver_market_cap_eok is not None:
            market_cap_eok = naver_market_cap_eok
            market_cap_source = "naver"

        if listed_shares is None and market_cap_eok is not None and current_price > 0:
            listed_shares = int(round((market_cap_eok * 1e8) / current_price))

        if frgn_holding_ratio is None:
            if naver_frgn_ratio is not None:
                frgn_holding_ratio = naver_frgn_ratio
            elif flow_records and flow_records[0].get("frgn_hold_ratio") is not None:
                frgn_holding_ratio = flow_records[0]["frgn_hold_ratio"]

        if frgn_holding_shares is None and listed_shares is not None and frgn_holding_ratio is not None:
            frgn_holding_shares = int(round(listed_shares * (frgn_holding_ratio / 100.0)))
            frgn_holding_source = frgn_holding_source or "naver"

        if frgn_holding_shares is not None and current_price > 0:
            frgn_holding_eok = round((frgn_holding_shares * current_price) / 1e8, 1)
        elif market_cap_eok is not None and frgn_holding_ratio is not None:
            frgn_holding_eok = round(market_cap_eok * (frgn_holding_ratio / 100.0), 1)
            frgn_holding_source = frgn_holding_source or "naver"

        # 4. 기관 보유현황 (최근 250거래일 기관 누적 순매수 잔고 추정치 · 현재가 평가)
        recent_holding = flow_records[:INST_HOLDING_DAYS]
        inst_holding_days = len(recent_holding)
        inst_holding_net_vol = sum(int(r["inst_vol"]) for r in recent_holding)
        inst_holding_eok: float | None = (
            round((inst_holding_net_vol * current_price) / 1e8, 1) if current_price > 0 else None
        )
        inst_holding_ratio: float | None = None
        if inst_holding_eok is not None and market_cap_eok and market_cap_eok > 0:
            inst_holding_ratio = round((inst_holding_eok / market_cap_eok) * 100.0, 2)
        inst_holding_basis = f"최근 {inst_holding_days}거래일 누적 기준 기관 순매수 추정(현재가 평가)"

        # 5. 기관·외국인 추정 평단가 (최근 20거래일 순매수 거래일 가중평균) 및 현재가 대비 괴리율(%)
        inst_avg_price_20d, inst_avg_gap_pct, inst_buy_days_20d = calc_20d_avg_price(
            flow_records, "inst_vol", "inst_val_krw", current_price, AVG_PRICE_DAYS
        )
        frgn_avg_price_20d, frgn_avg_gap_pct, frgn_buy_days_20d = calc_20d_avg_price(
            flow_records, "frgn_vol", "frgn_val_krw", current_price, AVG_PRICE_DAYS
        )

        # 6. 기관 연속 순매수(+)/순매도(-) 일수 및 기관 연속기간 기관·외국인 누적 순매수 계산
        consecutive_days = 0
        streak_vol = 0
        streak_val_krw = 0
        frgn_streak_vol = 0
        frgn_streak_val_krw = 0
        for rec in flow_records:
            if rec["inst_vol"] > 0:
                consecutive_days += 1
                streak_vol += rec["inst_vol"]
                streak_val_krw += rec["inst_val_krw"]
                frgn_streak_vol += rec["frgn_vol"]
                frgn_streak_val_krw += rec["frgn_val_krw"]
            else:
                break

        inst_consecutive_days = consecutive_days
        if inst_consecutive_days == 0 and flow_records[0]["inst_vol"] < 0:
            for rec in flow_records:
                if rec["inst_vol"] < 0:
                    inst_consecutive_days -= 1
                else:
                    break

        # 7. 외국인 연속 순매수(+)/순매도(-) 일수 및 외국인 연속기간 외국인·기관 누적 순매수 계산
        frgn_buy_consecutive_days = 0
        frgn_own_streak_vol = 0
        frgn_own_streak_val_krw = 0
        inst_during_frgn_streak_vol = 0
        inst_during_frgn_streak_val_krw = 0
        for rec in flow_records:
            if rec["frgn_vol"] > 0:
                frgn_buy_consecutive_days += 1
                frgn_own_streak_vol += rec["frgn_vol"]
                frgn_own_streak_val_krw += rec["frgn_val_krw"]
                inst_during_frgn_streak_vol += rec["inst_vol"]
                inst_during_frgn_streak_val_krw += rec["inst_val_krw"]
            else:
                break

        frgn_consecutive_days = frgn_buy_consecutive_days
        if frgn_consecutive_days == 0 and flow_records[0]["frgn_vol"] < 0:
            for rec in flow_records:
                if rec["frgn_vol"] < 0:
                    frgn_consecutive_days -= 1
                else:
                    break

        if consecutive_days < MIN_CONSECUTIVE_DAYS and frgn_buy_consecutive_days < MIN_CONSECUTIVE_DAYS:
            return None

        # 8. 최근 5거래일 기관·외국인 누적 순매수 계산
        recent_5 = flow_records[:5]
        recent_5d_vol = sum(r["inst_vol"] for r in recent_5)
        recent_5d_val_krw = sum(r["inst_val_krw"] for r in recent_5)
        frgn_recent_5d_vol = sum(r["frgn_vol"] for r in recent_5)
        frgn_recent_5d_val_krw = sum(r["frgn_val_krw"] for r in recent_5)

        # 9. 쌍끌이 매수 플래그 (기관 기준 / 외국인 기준 각각 판정)
        is_double_buy_streak = bool(consecutive_days >= MIN_CONSECUTIVE_DAYS and frgn_streak_vol > 0)
        is_frgn_double_buy_streak = bool(
            frgn_buy_consecutive_days >= MIN_CONSECUTIVE_DAYS and inst_during_frgn_streak_vol > 0
        )
        is_double_buy_5d = bool(recent_5d_vol > 0 and frgn_recent_5d_vol > 0)
        supply_status_streak = "기관+외국인 쌍끌이" if is_double_buy_streak else "기관 단독"
        frgn_supply_status_streak = "기관+외국인 쌍끌이" if is_frgn_double_buy_streak else "외국인 단독"
        supply_status_5d = (
            "기관+외국인 쌍끌이"
            if is_double_buy_5d
            else ("기관 단독" if recent_5d_vol > 0 else "혼조/매도")
        )

        # 10. 최근 7거래일 일별 주가·수급 추세(daily_trend: 과거 -> 최신순)
        for idx_r, rec in enumerate(flow_records):
            if rec.get("change_pct") is None:
                cp_cur = rec.get("close_price")
                cp_prev = (
                    flow_records[idx_r + 1].get("close_price")
                    if idx_r + 1 < len(flow_records)
                    else None
                )
                if cp_cur is not None and cp_prev is not None and cp_prev > 0:
                    rec["change_pct"] = round(((cp_cur - cp_prev) / cp_prev) * 100.0, 2)
                elif idx_r == 0 and change_pct is not None:
                    rec["change_pct"] = change_pct

        recent_7_chronological = list(reversed(flow_records[:TREND_DAYS]))
        daily_trend: list[dict[str, Any]] = []
        for r in recent_7_chronological:
            full_dt = str(r["date"])
            mmdd = f"{full_dt[5:7]}/{full_dt[8:10]}" if len(full_dt) >= 10 else full_dt
            daily_trend.append(
                {
                    "date": mmdd,
                    "full_date": full_dt,
                    "close_price": r.get("close_price"),
                    "change_pct": r.get("change_pct"),
                    "inst_net_buy_eok": round(r["inst_val_krw"] / 1e8, 2),
                    "frgn_net_buy_eok": round(r["frgn_val_krw"] / 1e8, 2),
                    "inst_vol": r["inst_vol"],
                    "frgn_vol": r["frgn_vol"],
                }
            )

        trend_closes = [d["close_price"] for d in daily_trend if d.get("close_price") is not None]
        price_change_7d_pct: float | None = None
        if len(trend_closes) >= 2 and trend_closes[0] and trend_closes[0] > 0:
            price_change_7d_pct = round(
                ((trend_closes[-1] - trend_closes[0]) / trend_closes[0]) * 100.0, 2
            )

        latest_trade_date = flow_records[0]["date"]

        return {
            "market": market,
            "code": code,
            "name": name,
            "current_price": current_price,
            "change_pct": change_pct,
            "market_cap_eok": market_cap_eok,
            "market_cap_source": market_cap_source,
            "listed_shares": listed_shares,
            "inst_holding_eok": inst_holding_eok,
            "inst_holding_ratio": inst_holding_ratio,
            "inst_holding_shares": inst_holding_net_vol,
            "inst_holding_days": inst_holding_days,
            "inst_holding_basis": inst_holding_basis,
            "inst_avg_price_20d": inst_avg_price_20d,
            "inst_avg_gap_pct": inst_avg_gap_pct,
            "inst_buy_days_20d": inst_buy_days_20d,
            "frgn_holding_shares": frgn_holding_shares,
            "frgn_holding_eok": frgn_holding_eok,
            "frgn_holding_ratio": frgn_holding_ratio,
            "frgn_holding_source": frgn_holding_source,
            "frgn_avg_price_20d": frgn_avg_price_20d,
            "frgn_avg_gap_pct": frgn_avg_gap_pct,
            "frgn_buy_days_20d": frgn_buy_days_20d,
            "price_change_7d_pct": price_change_7d_pct,
            "target_price": target_price,
            "upside_pct": upside_pct,
            "target_source": target_source,
            "consecutive_days": consecutive_days,
            "inst_consecutive_days": inst_consecutive_days,
            "streak_net_buy_eok": round(streak_val_krw / 1e8, 2),
            "streak_net_buy_vol": streak_vol,
            "recent_5d_net_buy_eok": round(recent_5d_val_krw / 1e8, 2),
            "recent_5d_net_buy_vol": recent_5d_vol,
            "frgn_consecutive_days": frgn_consecutive_days,
            "frgn_buy_consecutive_days": frgn_buy_consecutive_days,
            "frgn_streak_net_buy_eok": round(frgn_streak_val_krw / 1e8, 2),
            "frgn_streak_net_buy_vol": frgn_streak_vol,
            "frgn_own_streak_net_buy_eok": round(frgn_own_streak_val_krw / 1e8, 2),
            "frgn_own_streak_net_buy_vol": frgn_own_streak_vol,
            "inst_during_frgn_streak_net_buy_eok": round(inst_during_frgn_streak_val_krw / 1e8, 2),
            "inst_during_frgn_streak_net_buy_vol": inst_during_frgn_streak_vol,
            "frgn_recent_5d_net_buy_eok": round(frgn_recent_5d_val_krw / 1e8, 2),
            "frgn_recent_5d_net_buy_vol": frgn_recent_5d_vol,
            "is_double_buy": is_double_buy_streak,
            "is_double_buy_streak": is_double_buy_streak,
            "is_frgn_double_buy_streak": is_frgn_double_buy_streak,
            "is_double_buy_5d": is_double_buy_5d,
            "supply_status_streak": supply_status_streak,
            "frgn_supply_status_streak": frgn_supply_status_streak,
            "supply_status_5d": supply_status_5d,
            "latest_trade_date": latest_trade_date,
            "flow_source": flow_source,
            "daily_trend": daily_trend,
            "recent_5d_daily": [
                {
                    "date": r["date"],
                    "vol": r["inst_vol"],
                    "val_eok": round(r["inst_val_krw"] / 1e8, 2),
                    "frgn_vol": r["frgn_vol"],
                    "frgn_val_eok": round(r["frgn_val_krw"] / 1e8, 2),
                }
                for r in recent_5
            ],
        }
    except Exception as exc:
        logger.warning("[%s] %s 정밀 분석 중 오류: %s", market, code, exc)
        return None


def analyze_stock_holding_fast(
    stock_meta: dict[str, Any],
    use_pykrx_flow: bool,
    use_pykrx_cap: bool,
    pykrx_end_ymd: str | None,
    today_ymd: str,
) -> dict[str, Any] | None:
    """기관·외국인 보유금액 TOP 10 집계용 경량 250거래일(약 1년) 수급·평단가·외국인 지분율/보유금액 조회."""
    market = stock_meta["market"]
    code = stock_meta["code"]
    name = stock_meta.get("name") or code
    current_price = stock_meta.get("current_price")
    change_pct = stock_meta.get("change_pct")
    market_cap_eok = stock_meta.get("market_cap_eok")
    if current_price is None or current_price <= 0 or market_cap_eok is None or market_cap_eok < MIN_MARKET_CAP_EOK:
        return None

    session = _get_session()
    try:
        flow_records: list[dict[str, Any]] = []
        if use_pykrx_flow and pykrx_end_ymd:
            try:
                flow_records = fetch_pykrx_investor_daily(code, pykrx_end_ymd)
            except Exception:
                flow_records = []

        if not flow_records:
            trend_list = fetch_naver_trend_raw(
                session, code, today_ymd, target_days=INST_HOLDING_DAYS
            )
            if not trend_list:
                return None
            for item in trend_list:
                ymd_compact = str(item.get("bizdate", "")).strip()
                if len(ymd_compact) != 8:
                    continue
                inst_vol = parse_number(item.get("organPureBuyQuant"))
                if inst_vol is None:
                    continue
                frgn_vol = parse_number(item.get("foreignerPureBuyQuant")) or 0
                cp = parse_number(item.get("closePrice")) or current_price
                frgn_hold_ratio = parse_float(item.get("foreignerHoldRatio"))
                flow_records.append(
                    {
                        "date": f"{ymd_compact[:4]}-{ymd_compact[4:6]}-{ymd_compact[6:8]}",
                        "inst_vol": inst_vol,
                        "inst_val_krw": inst_vol * cp,
                        "frgn_vol": frgn_vol,
                        "frgn_val_krw": frgn_vol * cp,
                        "close_price": cp,
                        "frgn_hold_ratio": round(frgn_hold_ratio, 2) if frgn_hold_ratio is not None else None,
                    }
                )

        if not flow_records:
            return None

        recent_holding = flow_records[:INST_HOLDING_DAYS]
        inst_holding_days = len(recent_holding)
        inst_holding_net_vol = sum(int(r["inst_vol"]) for r in recent_holding)
        inst_holding_eok = round((inst_holding_net_vol * current_price) / 1e8, 1)
        inst_holding_ratio = (
            round((inst_holding_eok / market_cap_eok) * 100.0, 2)
            if market_cap_eok > 0
            else None
        )
        inst_avg_price_20d, inst_avg_gap_pct, inst_buy_days_20d = calc_20d_avg_price(
            flow_records, "inst_vol", "inst_val_krw", current_price, AVG_PRICE_DAYS
        )
        frgn_avg_price_20d, frgn_avg_gap_pct, frgn_buy_days_20d = calc_20d_avg_price(
            flow_records, "frgn_vol", "frgn_val_krw", current_price, AVG_PRICE_DAYS
        )

        frgn_holding_ratio = flow_records[0].get("frgn_hold_ratio")
        frgn_holding_shares: int | None = None
        frgn_holding_source: str | None = "naver" if frgn_holding_ratio is not None else None

        if frgn_holding_ratio is None and use_pykrx_cap and pykrx_end_ymd:
            krx_info = fetch_pykrx_market_cap_and_foreign(code, pykrx_end_ymd)
            if krx_info.get("frgn_holding_ratio") is not None:
                frgn_holding_ratio = krx_info["frgn_holding_ratio"]
                frgn_holding_source = "pykrx"
            if krx_info.get("frgn_holding_shares") is not None:
                frgn_holding_shares = krx_info["frgn_holding_shares"]
                frgn_holding_source = "pykrx"

        if frgn_holding_ratio is None:
            latest_trend = fetch_naver_trend_raw(session, code, today_ymd, target_days=1)
            if latest_trend:
                fr = parse_float(latest_trend[0].get("foreignerHoldRatio"))
                if fr is not None:
                    frgn_holding_ratio = round(fr, 2)
                    frgn_holding_source = "naver"

        frgn_holding_eok: float | None = None
        if frgn_holding_shares is not None and current_price > 0:
            frgn_holding_eok = round((frgn_holding_shares * current_price) / 1e8, 1)
        elif frgn_holding_ratio is not None and market_cap_eok > 0:
            frgn_holding_eok = round(market_cap_eok * (frgn_holding_ratio / 100.0), 1)
            if current_price > 0:
                frgn_holding_shares = int(round((frgn_holding_eok * 1e8) / current_price))

        return {
            "market": market,
            "code": code,
            "name": name,
            "current_price": current_price,
            "change_pct": change_pct,
            "market_cap_eok": market_cap_eok,
            "inst_holding_eok": inst_holding_eok,
            "inst_holding_ratio": inst_holding_ratio,
            "inst_holding_shares": inst_holding_net_vol,
            "inst_holding_days": inst_holding_days,
            "inst_holding_basis": f"최근 {inst_holding_days}거래일 누적 기준 기관 순매수 추정(현재가 평가)",
            "inst_avg_price_20d": inst_avg_price_20d,
            "inst_avg_gap_pct": inst_avg_gap_pct,
            "inst_buy_days_20d": inst_buy_days_20d,
            "frgn_holding_eok": frgn_holding_eok,
            "frgn_holding_shares": frgn_holding_shares,
            "frgn_holding_ratio": frgn_holding_ratio,
            "frgn_holding_source": frgn_holding_source,
            "frgn_avg_price_20d": frgn_avg_price_20d,
            "frgn_avg_gap_pct": frgn_avg_gap_pct,
            "frgn_buy_days_20d": frgn_buy_days_20d,
        }
    except Exception:
        return None


def print_pipeline_verification_report(
    payload: dict[str, Any],
    raw_listed_counts: dict[str, int],
    listed_by_market: dict[str, list[dict[str, Any]]],
    passed_inst_stocks: list[dict[str, Any]],
    passed_frgn_stocks: list[dict[str, Any]],
    prefilter_source: str,
) -> None:
    """터미널 및 GitHub Actions 로그에서 단계별 Zero-Base 스캔 결과(기관·외국인)를 한눈에 검증할 수 있도록 출력합니다."""
    total_raw = sum(raw_listed_counts.values())
    total_step2 = sum(len(v) for v in listed_by_market.values())
    total_step3_inst = len(passed_inst_stocks)
    step3_inst_kq = sum(1 for x in passed_inst_stocks if x["market"] == "KOSDAQ")
    step3_inst_ks = sum(1 for x in passed_inst_stocks if x["market"] == "KOSPI")
    total_step3_frgn = len(passed_frgn_stocks)
    step3_frgn_kq = sum(1 for x in passed_frgn_stocks if x["market"] == "KOSDAQ")
    step3_frgn_ks = sum(1 for x in passed_frgn_stocks if x["market"] == "KOSPI")
    summary = payload["summary"]

    lines: list[str] = [
        "",
        "=" * 96,
        f"[Zero-Base 전 종목 스캔 파이프라인 검증 요약] 기준 거래일: {payload['latest_trade_date']} | 소스: {prefilter_source}",
        "-" * 96,
        f"  Step 1. 전체 상장 종목 로드          : {total_raw:,}종목 (코스닥 {raw_listed_counts.get('KOSDAQ', 0):,} · 코스피 {raw_listed_counts.get('KOSPI', 0):,})",
        f"  Step 2. 1차 필터 (시총 2,000억+)     : {total_step2:,}종목 (코스닥 {len(listed_by_market.get('KOSDAQ', [])):,} · 코스피 {len(listed_by_market.get('KOSPI', [])):,})  [스팩·리츠·우선주·ETF/ETN 제외]",
        f"  Step 3-A. 기관 5일 연속 순매수       : {total_step3_inst:,}종목 (코스닥 {step3_inst_kq:,} · 코스피 {step3_inst_ks:,})  [섹터 제한 없이 전수 추출]",
        f"  Step 3-B. 외국인 5일 연속 순매수     : {total_step3_frgn:,}종목 (코스닥 {step3_frgn_kq:,} · 코스피 {step3_frgn_ks:,})  [섹터 제한 없이 전수 추출]",
        f"  Step 4~5-A. 기관 7대 섹터 TOP 10     : 고유 {summary['total_consecutive_5d']:,}종목 (쌍끌이 🔥 {summary['total_double_buy']:,}종목)",
        f"  Step 4~5-B. 외국인 7대 섹터 TOP 10   : 고유 {summary['frgn_total_consecutive_5d']:,}종목 (쌍끌이 🔥 {summary['frgn_total_double_buy']:,}종목)",
        "-" * 96,
        "[PART 1. 7개 섹터별 기관 5일+ 연속 최종 매칭 종목 (기관 순매수 금액순 TOP 10)]",
    ]

    for mkt in MARKET_ORDER:
        m_data = payload["markets"][mkt]
        lines.append(f"\n  ▶ {m_data['label']} [기관 기준] (TOP 10 고유 {m_data['summary']['total_consecutive_5d']}종목)")
        for sector in SECTOR_ORDER:
            sec = m_data["sectors"][sector]
            stocks = sec["consecutive_stocks"]
            total_m = sec["consecutive_total_count"]
            if not stocks:
                lines.append(f"    - [{sector}] 매칭 0종목")
                continue
            item_summaries = [
                f"{it['rank']}위 {it['name']}({it['code']}, {it['consecutive_days']}일, 기관 {it['streak_net_buy_eok']:+.1f}억, 시총 {it['market_cap_eok']:,.0f}억)"
                for it in stocks
            ]
            lines.append(f"    - [{sector}] 매칭 {total_m}종목 → TOP {len(stocks)}:")
            lines.append("        " + " / ".join(item_summaries))

    lines.append("\n" + "-" * 96)
    lines.append("[PART 2. 7개 섹터별 외국인 5일+ 연속 최종 매칭 종목 (외국인 순매수 금액순 TOP 10)]")
    for mkt in MARKET_ORDER:
        m_data = payload["markets"][mkt]
        lines.append(f"\n  ▶ {m_data['label']} [외국인 기준] (TOP 10 고유 {m_data['summary']['frgn_total_consecutive_5d']}종목)")
        for sector in SECTOR_ORDER:
            sec = m_data["sectors"][sector]
            stocks = sec["frgn_consecutive_stocks"]
            total_m = sec["frgn_consecutive_total_count"]
            if not stocks:
                lines.append(f"    - [{sector}] 매칭 0종목")
                continue
            item_summaries = [
                f"{it['rank']}위 {it['name']}({it['code']}, {it['frgn_buy_consecutive_days']}일, 외인 {it['frgn_own_streak_net_buy_eok']:+.1f}억, 시총 {it['market_cap_eok']:,.0f}억)"
                for it in stocks
            ]
            lines.append(f"    - [{sector}] 매칭 {total_m}종목 → TOP {len(stocks)}:")
            lines.append("        " + " / ".join(item_summaries))

    lines.append("\n" + "-" * 96)
    lines.append(f"[추가 A: 7개 섹터별 기관 보유금액 상위 TOP 1~10 (Step 2 전 종목 기반, {INST_HOLDING_DAYS}거래일 추정)]")
    for mkt in MARKET_ORDER:
        m_data = payload["markets"][mkt]
        lines.append(f"\n  ▶ {m_data['label']}")
        for sector in SECTOR_ORDER:
            sec = m_data["sectors"][sector]
            h_list = sec["inst_holding_top10"]
            if not h_list:
                lines.append(f"    - [{sector}] 보유 양수 종목 없음")
                continue
            top_preview = ", ".join(
                f"{it['rank']}위 {it['name']}({it['inst_holding_eok']:,.0f}억)"
                for it in h_list[:5]
            )
            lines.append(f"    - [{sector}] 총 {sec['inst_holding_total_count']}종목 중 TOP {len(h_list)}: {top_preview} ...")

    lines.append("\n" + "-" * 96)
    lines.append("[추가 B: 7개 섹터별 외국인 보유금액 상위 TOP 1~10 (Step 2 전 종목 기반, 보유평가금액 기준)]")
    for mkt in MARKET_ORDER:
        m_data = payload["markets"][mkt]
        lines.append(f"\n  ▶ {m_data['label']}")
        for sector in SECTOR_ORDER:
            sec = m_data["sectors"][sector]
            h_list = sec["frgn_holding_top10"]
            if not h_list:
                lines.append(f"    - [{sector}] 외국인 보유 종목 없음")
                continue
            top_preview = ", ".join(
                f"{it['rank']}위 {it['name']}({it['frgn_holding_eok']:,.0f}억)"
                for it in h_list[:5]
            )
            lines.append(f"    - [{sector}] 총 {sec['frgn_holding_total_count']}종목 중 TOP {len(h_list)}: {top_preview} ...")

    lines.append("=" * 96 + "\n")
    print("\n".join(lines), flush=True)


def collect_all_sectors() -> dict[str, Any]:
    now = datetime.datetime.now(KST)
    today_ymd = now.strftime("%Y%m%d")

    # Step 1 (전 종목 시총 로드) + Step 2 (1차 필터: 시총 2,000억+ 보통주, 스팩/리츠/우선주/ETF·ETN 제외)
    (
        listed_by_market,
        raw_listed_counts,
        prefilter_source,
        use_pykrx_flow,
        use_pykrx_cap,
        pykrx_end_ymd,
    ) = step1_and_step2_zero_base_scan(now.date())
    all_stocks = listed_by_market["KOSDAQ"] + listed_by_market["KOSPI"]

    # Step 3 (2차 필터 - 핵심): 섹터 제한 없이 Step 2 전 종목에서 기관·외국인 5거래일 연속 순매수(>0) 동시 전수 추출
    passed_inst_stocks, passed_frgn_stocks = scan_5d_consecutive_investors(all_stocks, today_ymd)

    # Step 4 (7개 섹터 자동 분류): 네이버 금융 업종·테마 동적 카탈로그 + 기업개요(WiseReport) + Open DART 기업개황
    load_dotenv(BASE_DIR / ".env", override=False)
    dart_api_key = os.getenv("OPENDART_API_KEY", "").strip()
    dart_corp_map = load_opendart_corp_map(dart_api_key) if dart_api_key else {}
    used_dart = bool(dart_corp_map)

    code_sector_tags, code_industry_name = build_dynamic_sector_catalog()
    enrich_cache: dict[str, dict[str, list[str]]] = {}

    classified_inst = classify_stocks_to_7_sectors(
        passed_inst_stocks,
        code_sector_tags,
        code_industry_name,
        dart_api_key=dart_api_key,
        dart_corp_map=dart_corp_map,
        enrich_cache=enrich_cache,
        stage_label="Step 4-기관5일연속",
    )
    classified_frgn = classify_stocks_to_7_sectors(
        passed_frgn_stocks,
        code_sector_tags,
        code_industry_name,
        dart_api_key=dart_api_key,
        dart_corp_map=dart_corp_map,
        enrich_cache=enrich_cache,
        stage_label="Step 4-외국인5일연속",
    )

    # Step 5-1: 7대 섹터에 분류된 모든 기관/외국인 5일 연속 통과 종목 중복 제거 후 정밀 데이터 수집
    unique_target_metas: dict[str, dict[str, Any]] = {}

    for classified_map in (classified_inst, classified_frgn):
        for mkt in MARKET_ORDER:
            for sector in SECTOR_ORDER:
                for item in classified_map[mkt][sector]:
                    if item["code"] not in unique_target_metas:
                        unique_target_metas[item["code"]] = item

    logger.info(
        "[Step 5] 7대 섹터 매칭 %d개 고유 종목 정밀 수집 시작 (기관·외국인 누적 순매수·보유현황·평단가)...",
        len(unique_target_metas),
    )

    detail_by_code: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=14) as executor:
        future_map = {
            executor.submit(
                analyze_stock_detail,
                meta,
                use_pykrx_flow,
                use_pykrx_cap,
                pykrx_end_ymd,
                today_ymd,
            ): code
            for code, meta in unique_target_metas.items()
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if res is not None:
                # 최종 시총 2,000억 원 이상 재검증
                if (res.get("market_cap_eok") or 0.0) >= MIN_MARKET_CAP_EOK:
                    detail_by_code[res["code"]] = res

    latest_trade_dates: list[str] = [
        d["latest_trade_date"] for d in detail_by_code.values() if d.get("latest_trade_date")
    ]

    # Step 5-2 (추가): Step 2를 통과한 전 종목(시총 2,000억+ 보통주)을 7대 섹터로 신규 분류 후
    #                 섹터별 '기관 보유금액 TOP 1~10' 및 '외국인 보유금액 TOP 1~10'을 Zero-Base로 산출
    holding_sector_cands = classify_stocks_to_7_sectors(
        all_stocks,
        code_sector_tags,
        code_industry_name,
        dart_api_key=dart_api_key,
        dart_corp_map=dart_corp_map,
        enrich_cache=enrich_cache,
        stage_label="Step 5-보유차트",
    )

    # 이미 정밀 수집된 종목은 재사용하고, 나머지 섹터 소속 종목만 경량 250거래일 보유현황 병렬 수집
    holding_metrics_by_code: dict[str, dict[str, Any]] = {}
    for code, det in detail_by_code.items():
        holding_metrics_by_code[code] = {
            "market": det["market"],
            "code": det["code"],
            "name": det["name"],
            "current_price": det["current_price"],
            "change_pct": det["change_pct"],
            "market_cap_eok": det["market_cap_eok"],
            "inst_holding_eok": det["inst_holding_eok"],
            "inst_holding_ratio": det["inst_holding_ratio"],
            "inst_holding_shares": det["inst_holding_shares"],
            "inst_holding_days": det["inst_holding_days"],
            "inst_holding_basis": det["inst_holding_basis"],
            "inst_avg_price_20d": det["inst_avg_price_20d"],
            "inst_avg_gap_pct": det["inst_avg_gap_pct"],
            "inst_buy_days_20d": det["inst_buy_days_20d"],
            "frgn_holding_eok": det["frgn_holding_eok"],
            "frgn_holding_shares": det["frgn_holding_shares"],
            "frgn_holding_ratio": det["frgn_holding_ratio"],
            "frgn_holding_source": det["frgn_holding_source"],
            "frgn_avg_price_20d": det["frgn_avg_price_20d"],
            "frgn_avg_gap_pct": det["frgn_avg_gap_pct"],
            "frgn_buy_days_20d": det["frgn_buy_days_20d"],
        }

    missing_holding_metas: dict[str, dict[str, Any]] = {}
    for mkt in MARKET_ORDER:
        for sector in SECTOR_ORDER:
            for item in holding_sector_cands[mkt][sector]:
                c = item["code"]
                if c not in holding_metrics_by_code and c not in missing_holding_metas:
                    missing_holding_metas[c] = item

    if missing_holding_metas:
        logger.info(
            "[Step 5] 섹터별 기관·외국인 보유금액 TOP 10 집계용 추가 %d개 종목 %d거래일 보유현황 수집 시작...",
            len(missing_holding_metas),
            INST_HOLDING_DAYS,
        )
        with ThreadPoolExecutor(max_workers=20) as executor:
            fmap = {
                executor.submit(
                    analyze_stock_holding_fast,
                    meta,
                    use_pykrx_flow,
                    use_pykrx_cap,
                    pykrx_end_ymd,
                    today_ymd,
                ): code
                for code, meta in missing_holding_metas.items()
            }
            for fut in as_completed(fmap):
                res = fut.result()
                if res is not None:
                    holding_metrics_by_code[res["code"]] = res

    markets_payload: dict[str, Any] = {}
    all_unique_streak: set[str] = set()
    all_unique_double: set[str] = set()
    all_unique_frgn_streak: set[str] = set()
    all_unique_frgn_double: set[str] = set()

    for mkt in MARKET_ORDER:
        m_cfg = MARKETS[mkt]
        sectors_payload: dict[str, Any] = {}
        m_unique_streak: set[str] = set()
        m_unique_double: set[str] = set()
        m_unique_frgn_streak: set[str] = set()
        m_unique_frgn_double: set[str] = set()

        for sector in SECTOR_ORDER:
            # 1) 기관 5거래일+ 연속 순매수 TOP 10
            enriched_inst_items: list[dict[str, Any]] = []
            for cand in classified_inst[mkt][sector]:
                det = detail_by_code.get(cand["code"])
                if det is None or (det.get("consecutive_days") or 0) < MIN_CONSECUTIVE_DAYS:
                    continue
                enriched_inst_items.append(
                    {
                        **det,
                        "sector": sector,
                        "specialty": cand.get("specialty") or "",
                    }
                )

            enriched_inst_items.sort(
                key=lambda x: (
                    -(x.get("streak_net_buy_eok") or 0.0),
                    -(x.get("market_cap_eok") or 0.0),
                    -(x.get("consecutive_days") or 0),
                )
            )
            top10_inst_stocks = [
                {**it, "rank": idx}
                for idx, it in enumerate(enriched_inst_items[:MAX_CONSECUTIVE_TOP_N], start=1)
            ]

            # 2) 외국인 5거래일+ 연속 순매수 TOP 10
            enriched_frgn_items: list[dict[str, Any]] = []
            for cand in classified_frgn[mkt][sector]:
                det = detail_by_code.get(cand["code"])
                if det is None or (det.get("frgn_buy_consecutive_days") or 0) < MIN_CONSECUTIVE_DAYS:
                    continue
                enriched_frgn_items.append(
                    {
                        **det,
                        "sector": sector,
                        "specialty": cand.get("specialty") or "",
                    }
                )

            enriched_frgn_items.sort(
                key=lambda x: (
                    -(x.get("frgn_own_streak_net_buy_eok") or 0.0),
                    -(x.get("market_cap_eok") or 0.0),
                    -(x.get("frgn_buy_consecutive_days") or 0),
                )
            )
            top10_frgn_stocks = [
                {**it, "rank": idx}
                for idx, it in enumerate(enriched_frgn_items[:MAX_CONSECUTIVE_TOP_N], start=1)
            ]

            # 3) 섹터 내 Step 2 전체 종목 중 기관 보유평가금액(억 원) 내림차순 상위 1~10위
            inst_holding_candidates: list[dict[str, Any]] = []
            frgn_holding_candidates: list[dict[str, Any]] = []
            for cand in holding_sector_cands[mkt][sector]:
                hm = holding_metrics_by_code.get(cand["code"])
                if hm is None:
                    continue
                base_entry = {
                    **hm,
                    "sector": sector,
                    "specialty": cand.get("specialty") or "",
                }
                inst_hold_eok = hm.get("inst_holding_eok")
                if inst_hold_eok is not None and inst_hold_eok > 0:
                    inst_holding_candidates.append(base_entry)
                frgn_hold_eok = hm.get("frgn_holding_eok")
                if frgn_hold_eok is not None and frgn_hold_eok > 0:
                    frgn_holding_candidates.append(base_entry)

            inst_holding_candidates.sort(
                key=lambda x: (
                    -(x.get("inst_holding_eok") or 0.0),
                    -(x.get("market_cap_eok") or 0.0),
                )
            )
            inst_holding_top10 = [
                {**it, "rank": idx}
                for idx, it in enumerate(inst_holding_candidates[:MAX_CONSECUTIVE_TOP_N], start=1)
            ]

            frgn_holding_candidates.sort(
                key=lambda x: (
                    -(x.get("frgn_holding_eok") or 0.0),
                    -(x.get("market_cap_eok") or 0.0),
                )
            )
            frgn_holding_top10 = [
                {**it, "rank": idx}
                for idx, it in enumerate(frgn_holding_candidates[:MAX_CONSECUTIVE_TOP_N], start=1)
            ]

            double_buy_cnt = sum(1 for it in top10_inst_stocks if it["is_double_buy_streak"])
            for it in top10_inst_stocks:
                m_unique_streak.add(it["code"])
                all_unique_streak.add(it["code"])
                if it["is_double_buy_streak"]:
                    m_unique_double.add(it["code"])
                    all_unique_double.add(it["code"])

            frgn_double_buy_cnt = sum(1 for it in top10_frgn_stocks if it["is_frgn_double_buy_streak"])
            for it in top10_frgn_stocks:
                m_unique_frgn_streak.add(it["code"])
                all_unique_frgn_streak.add(it["code"])
                if it["is_frgn_double_buy_streak"]:
                    m_unique_frgn_double.add(it["code"])
                    all_unique_frgn_double.add(it["code"])

            total_inst_matched = len(enriched_inst_items)
            total_frgn_matched = len(enriched_frgn_items)
            sectors_payload[sector] = {
                "total_tracked": len(listed_by_market[mkt]),
                "consecutive_count": len(top10_inst_stocks),
                "consecutive_total_count": total_inst_matched,
                "max_display_rank": MAX_CONSECUTIVE_TOP_N,
                "double_buy_count": double_buy_cnt,
                "consecutive_stocks": top10_inst_stocks,
                "top_5d_stocks": top10_inst_stocks,
                "inst_holding_total_count": len(inst_holding_candidates),
                "inst_holding_top10": inst_holding_top10,
                "frgn_consecutive_count": len(top10_frgn_stocks),
                "frgn_consecutive_total_count": total_frgn_matched,
                "frgn_double_buy_count": frgn_double_buy_cnt,
                "frgn_consecutive_stocks": top10_frgn_stocks,
                "frgn_holding_total_count": len(frgn_holding_candidates),
                "frgn_holding_top10": frgn_holding_top10,
            }
            logger.info(
                "[%s] 섹터 [%s]: 기관5일+ TOP %d(전체 %d, 🔥%d) | 외인5일+ TOP %d(전체 %d, 🔥%d) | 보유TOP10 기관 %d / 외인 %d",
                mkt,
                sector,
                len(top10_inst_stocks),
                total_inst_matched,
                double_buy_cnt,
                len(top10_frgn_stocks),
                total_frgn_matched,
                frgn_double_buy_cnt,
                len(inst_holding_top10),
                len(frgn_holding_top10),
            )

        m_passed_inst_total = sum(1 for x in passed_inst_stocks if x["market"] == mkt)
        m_passed_frgn_total = sum(1 for x in passed_frgn_stocks if x["market"] == mkt)
        markets_payload[mkt] = {
            "key": mkt,
            "name": m_cfg["name"],
            "label": m_cfg["label"],
            "short_label": m_cfg["short_label"],
            "summary": {
                "total_sectors": len(SECTOR_ORDER),
                "total_listed": raw_listed_counts.get(mkt, 0),
                "total_scanned": len(listed_by_market[mkt]),
                "total_tracked": len(listed_by_market[mkt]),
                "total_passed_5d_all": m_passed_inst_total,
                "total_consecutive_5d": len(m_unique_streak),
                "total_double_buy": len(m_unique_double),
                "frgn_total_passed_5d_all": m_passed_frgn_total,
                "frgn_total_consecutive_5d": len(m_unique_frgn_streak),
                "frgn_total_double_buy": len(m_unique_frgn_double),
            },
            "sector_order": list(SECTOR_ORDER),
            "sectors": sectors_payload,
        }

    latest_trade_date = max(latest_trade_dates) if latest_trade_dates else now.strftime("%Y-%m-%d")
    kosdaq_payload = markets_payload["KOSDAQ"]
    classification_src = (
        "네이버 금융 업종·테마 + 기업개요(WiseReport) + Open DART 기업개황"
        if used_dart
        else "네이버 금융 업종·테마 + 기업개요(WiseReport) 키워드 자동 분류"
    )

    payload = {
        "updated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "latest_trade_date": latest_trade_date,
        "min_consecutive_days": MIN_CONSECUTIVE_DAYS,
        "min_market_cap_eok": int(MIN_MARKET_CAP_EOK),
        "max_display_rank": MAX_CONSECUTIVE_TOP_N,
        "inst_holding_days": INST_HOLDING_DAYS,
        "rank_basis": "기관·외국인 각각 순매수 금액순 (동률 시 시총순) TOP 10",
        "filter_summary": "시총 2,000억 원 이상 · 기관/외국인 5거래일 연속 순매수 · 순매수 금액순 (동률 시 시총순) TOP 10",
        "scan_mode": f"Zero-Base 전 종목 스캔 → 시총 2,000억+ 보통주 ({prefilter_source})",
        "market_order": list(MARKET_ORDER),
        "data_sources": {
            "flow": "pykrx (KRX)" if use_pykrx_flow else "네이버 금융 투자자별 매매동향 API (추정금액=순매수량×종가)",
            "consensus": "네이버 금융 컨센서스 + Yahoo Finance(.KQ/.KS)",
            "market_cap_foreign": (
                "pykrx (KRX 시가총액·외국인 소진율)"
                if use_pykrx_cap
                else "네이버 금융 (시총·외국인 지분율, pykrx 폴백)"
            ),
            "classification": classification_src,
            "inst_holding": f"최근 {INST_HOLDING_DAYS}거래일 누적 기준 기관 순매수 잔고 추정치(현재가 평가 · KRX 기관 총보유잔고 비공개 보완)",
            "frgn_holding": "최신 거래일 외국인 보유수량 × 현재가 평가금액(KRX 소진율 / 네이버 지분율 기준)",
            "avg_price": f"최근 {AVG_PRICE_DAYS}거래일 순매수 거래일 가중평균 단가(순매수대금합÷순매수량합)",
        },
        "summary": {
            "total_markets": len(MARKET_ORDER),
            "total_sectors": len(SECTOR_ORDER),
            "total_listed": sum(raw_listed_counts.values()),
            "total_scanned": len(all_stocks),
            "total_tracked": len(all_stocks),
            "total_passed_5d_all": len(passed_inst_stocks),
            "total_consecutive_5d": len(all_unique_streak),
            "total_double_buy": len(all_unique_double),
            "frgn_total_passed_5d_all": len(passed_frgn_stocks),
            "frgn_total_consecutive_5d": len(all_unique_frgn_streak),
            "frgn_total_double_buy": len(all_unique_frgn_double),
        },
        "markets": markets_payload,
        # 기존 KOSDAQ 호환 필드 유지
        "sector_order": kosdaq_payload["sector_order"],
        "sectors": kosdaq_payload["sectors"],
    }

    print_pipeline_verification_report(
        payload=payload,
        raw_listed_counts=raw_listed_counts,
        listed_by_market=listed_by_market,
        passed_inst_stocks=passed_inst_stocks,
        passed_frgn_stocks=passed_frgn_stocks,
        prefilter_source=prefilter_source,
    )
    return payload


def save_outputs(payload: dict[str, Any]) -> None:
    json_text = json.dumps(payload, ensure_ascii=False, indent=2)
    DATA_JSON_PATH.write_text(json_text, encoding="utf-8")
    DATA_JS_PATH.write_text(
        f"window.KOSDAQ_TRACKER_DATA = {json_text};\n",
        encoding="utf-8",
    )
    logger.info("데이터 저장 완료: %s, %s", DATA_JSON_PATH, DATA_JS_PATH)


def fmt_price(val: int | None) -> str:
    return f"{val:,}원" if val is not None else "-"


def fmt_target(target: int | None, upside: float | None) -> str:
    if target is None:
        return "컨센서스 없음"
    if upside is None:
        return f"{target:,}원"
    sign = "+" if upside > 0 else ""
    color = "#dc2626" if upside > 0 else "#2563eb"
    return f'{target:,}원 <span style="color:{color};font-weight:600;">({sign}{upside:.1f}%)</span>'


def fmt_eok(val: float) -> str:
    sign = "+" if val > 0 else ""
    return f"{sign}{val:,.1f}억 원"


def fmt_vol(val: int) -> str:
    sign = "+" if val > 0 else ""
    return f"{sign}{val:,}주"


def fmt_market_cap(val: float | None) -> str:
    if val is None:
        return "-"
    if abs(val) >= 100:
        return f"{val:,.0f}억"
    return f"{val:,.1f}억"


def fmt_holding_stack_html(
    amt_eok: float | None,
    ratio_pct: float | None,
    avg_price: int | None,
    avg_gap_pct: float | None,
    signed_amt: bool = False,
) -> str:
    """이메일용 보유현황 2줄 스택(상단: 금액·비율 / 하단: 20일 추정 평단가 및 현재가 대비 괴리율)."""
    if amt_eok is None and ratio_pct is None:
        top_html = '<div style="color:#64748b;">-</div>'
    else:
        if amt_eok is None:
            amt_str = "-"
            amt_color = "#475569"
        elif signed_amt:
            sign = "+" if amt_eok > 0 else ""
            amt_str = f"{sign}{amt_eok:,.1f}억" if abs(amt_eok) < 1000 else f"{sign}{amt_eok:,.0f}억"
            amt_color = "#dc2626" if amt_eok > 0 else ("#2563eb" if amt_eok < 0 else "#64748b")
        else:
            amt_str = f"{amt_eok:,.1f}억" if abs(amt_eok) < 1000 else f"{amt_eok:,.0f}억"
            amt_color = "#0f172a"

        if ratio_pct is None:
            ratio_html = ""
        else:
            r_sign = "+" if (signed_amt and ratio_pct > 0) else ""
            ratio_html = f' <span style="font-size:10.5px;color:#475569;font-weight:600;">({r_sign}{ratio_pct:.2f}%)</span>'

        top_html = f'<div style="font-weight:700;color:{amt_color};line-height:1.25;">{amt_str}{ratio_html}</div>'

    if avg_price is None:
        bottom_html = '<div style="font-size:10.5px;color:#94a3b8;margin-top:2px;">평단 -</div>'
    else:
        if avg_gap_pct is not None:
            g_sign = "+" if avg_gap_pct > 0 else ""
            g_color = "#dc2626" if avg_gap_pct > 0 else ("#2563eb" if avg_gap_pct < 0 else "#64748b")
            gap_html = f' <span style="color:{g_color};font-weight:600;">({g_sign}{avg_gap_pct:.1f}%)</span>'
        else:
            gap_html = ""
        bottom_html = (
            f'<div style="font-size:10.5px;color:#64748b;margin-top:2px;line-height:1.2;">'
            f"평단 {avg_price:,}원{gap_html}</div>"
        )

    return f"<div>{top_html}{bottom_html}</div>"


def fmt_rank_html(rank: int) -> str:
    if rank == 1:
        return (
            '<span style="display:inline-block;padding:3px 8px;border-radius:999px;'
            'font-size:11px;font-weight:800;background:#fef08a;color:#854d0e;'
            'border:1px solid #facc15;">1위</span>'
        )
    if rank == 2:
        return (
            '<span style="display:inline-block;padding:3px 8px;border-radius:999px;'
            'font-size:11px;font-weight:800;background:#e2e8f0;color:#334155;'
            'border:1px solid #cbd5e1;">2위</span>'
        )
    if rank == 3:
        return (
            '<span style="display:inline-block;padding:3px 8px;border-radius:999px;'
            'font-size:11px;font-weight:800;background:#fed7aa;color:#9a3412;'
            'border:1px solid #fdba74;">3위</span>'
        )
    return f'<span style="font-weight:600;color:#475569;">{rank}위</span>'


def fmt_frgn_days_html(days: int) -> str:
    if days > 0:
        return f'<strong style="color:#dc2626;">+{days}일 순매수</strong>'
    if days < 0:
        return f'<strong style="color:#2563eb;">{abs(days)}일 순매도</strong>'
    return '<span style="color:#64748b;">보합(0일)</span>'


def fmt_supply_badge_html(is_double: bool, label: str) -> str:
    if is_double:
        return (
            '<span style="display:inline-block;padding:3px 8px;border-radius:999px;'
            'font-size:11px;font-weight:700;background:#fee2e2;color:#b91c1c;'
            'border:1px solid #fca5a5;">🔥 쌍끌이</span>'
        )
    return (
        '<span style="display:inline-block;padding:3px 8px;border-radius:999px;'
        'font-size:11px;font-weight:600;background:#f1f5f9;color:#475569;'
        f'border:1px solid #cbd5e1;">{label}</span>'
    )


def fmt_7d_trend_html(
    daily_trend: list[dict[str, Any]],
    price_change_7d_pct: float | None,
    investor: str = "inst",
) -> str:
    """이메일용 최근 7거래일 주가 변동률(%) + 기관 또는 외국인 수급 HTML 컬러 블록([■ ■ ■ ■ ■ ■ ■])."""
    if price_change_7d_pct is None:
        pct_html = '<span style="color:#64748b;font-size:11px;font-weight:600;">7일 주가 -</span>'
    else:
        sign = "+" if price_change_7d_pct > 0 else ""
        pct_color = "#dc2626" if price_change_7d_pct > 0 else ("#2563eb" if price_change_7d_pct < 0 else "#64748b")
        pct_html = (
            f'<span style="color:{pct_color};font-size:11.5px;font-weight:700;">'
            f"7일 {sign}{price_change_7d_pct:.1f}%</span>"
        )

    is_frgn = investor == "frgn"
    lbl = "외국인" if is_frgn else "기관"
    blocks: list[str] = []
    for d in daily_trend or []:
        eok = float(d.get("frgn_net_buy_eok" if is_frgn else "inst_net_buy_eok") or 0.0)
        vol = int(d.get("frgn_vol" if is_frgn else "inst_vol") or 0)
        if vol > 0 or (vol == 0 and eok > 0):
            color = "#dc2626"
        elif vol < 0 or (vol == 0 and eok < 0):
            color = "#2563eb"
        else:
            color = "#94a3b8"
        tip = f"{d.get('date', '')} {lbl} {eok:+.1f}억"
        blocks.append(f'<span title="{tip}" style="color:{color};font-size:12px;line-height:1;">■</span>')

    blocks_html = (
        '<div style="margin-top:3px;font-family:monospace;letter-spacing:1px;">'
        f'<span style="color:#94a3b8;font-size:11px;">[</span>'
        f'{" ".join(blocks)}'
        f'<span style="color:#94a3b8;font-size:11px;">]</span>'
        "</div>"
        if blocks
        else ""
    )
    return f'<div style="line-height:1.25;">{pct_html}{blocks_html}</div>'


def _build_investor_market_sections_html(
    markets_map: dict[str, Any],
    market_order: list[str],
    investor: str,
) -> list[str]:
    """기관('inst') 또는 외국인('frgn') 기준 7대 섹터 5일+ 연속 순매수 TOP 10 이메일 섹션 생성."""
    is_frgn = investor == "frgn"
    inv_name = "외국인" if is_frgn else "기관"
    opp_name = "기관" if is_frgn else "외국인"

    market_theme = {
        "KOSDAQ": {
            "banner_bg": (
                "linear-gradient(135deg,#4c1d95,#7c3aed)"
                if is_frgn
                else "linear-gradient(135deg,#1e3a8a,#2563eb)"
            ),
            "accent_border": "#8b5cf6" if is_frgn else "#3b82f6",
            "tag_bg": "#ede9fe" if is_frgn else "#dbeafe",
            "tag_fg": "#5b21b6" if is_frgn else "#1e40af",
            "table_head": "#3b0764" if is_frgn else "#1e293b",
            "section_no": "SECTION 3" if is_frgn else "SECTION 1",
        },
        "KOSPI": {
            "banner_bg": (
                "linear-gradient(135deg,#7c2d12,#c2410c)"
                if is_frgn
                else "linear-gradient(135deg,#064e3b,#0f766e)"
            ),
            "accent_border": "#f97316" if is_frgn else "#14b8a6",
            "tag_bg": "#ffedd5" if is_frgn else "#ccfbf1",
            "tag_fg": "#9a3412" if is_frgn else "#115e59",
            "table_head": "#431407" if is_frgn else "#134e4a",
            "section_no": "SECTION 4" if is_frgn else "SECTION 2",
        },
    }

    sections: list[str] = []
    for m_key in market_order:
        m_data = markets_map[m_key]
        m_label = m_data.get("label", m_key)
        m_sum = m_data.get("summary") or {}
        m_scanned = m_sum.get("total_scanned", m_sum.get("total_tracked", 0))
        m_consec_cnt = m_sum.get("frgn_total_consecutive_5d" if is_frgn else "total_consecutive_5d", 0)
        m_double_cnt = m_sum.get("frgn_total_double_buy" if is_frgn else "total_double_buy", 0)
        theme = market_theme.get(m_key, market_theme["KOSDAQ"])

        sector_blocks: list[str] = []
        for sector in m_data["sector_order"]:
            sec = m_data["sectors"][sector]
            consec = (
                sec.get("frgn_consecutive_stocks" if is_frgn else "consecutive_stocks") or []
            )[:MAX_CONSECUTIVE_TOP_N]
            db_cnt = sec.get("frgn_double_buy_count" if is_frgn else "double_buy_count", 0)
            total_consec = sec.get(
                "frgn_consecutive_total_count" if is_frgn else "consecutive_total_count",
                len(consec),
            )

            if consec:
                badge_bg = "#f3e8ff" if is_frgn else "#dcfce7"
                badge_fg = "#6b21a8" if is_frgn else "#166534"
                if total_consec > len(consec):
                    badge_txt = f"{inv_name} 순매수 금액순 TOP {len(consec)} / 전체 {total_consec}종목 (쌍끌이 {db_cnt}종목)"
                else:
                    badge_txt = f"{inv_name} 순매수 금액순 1~{len(consec)}위 (쌍끌이 {db_cnt}종목)"

                rows_html: list[str] = []
                for idx, row in enumerate(consec):
                    rank_num = int(row.get("rank") or (idx + 1))
                    is_double = bool(
                        row.get("is_frgn_double_buy_streak" if is_frgn else "is_double_buy_streak")
                    )
                    status_lbl = (
                        row.get("frgn_supply_status_streak" if is_frgn else "supply_status_streak")
                        or f"{inv_name} 단독"
                    )
                    bg = "#fff7f7" if is_double else ("#ffffff" if idx % 2 == 0 else "#f8fafc")

                    if is_frgn:
                        pri_days = int(row.get("frgn_buy_consecutive_days") or max(0, int(row.get("frgn_consecutive_days") or 0)))
                        pri_amt = row.get("frgn_own_streak_net_buy_eok", 0.0)
                        pri_vol = row.get("frgn_own_streak_net_buy_vol", 0)
                        opp_days = int(row.get("inst_consecutive_days", row.get("consecutive_days", 0)))
                        opp_amt = row.get("inst_during_frgn_streak_net_buy_eok", 0.0)
                        opp_vol = row.get("inst_during_frgn_streak_net_buy_vol", 0)
                    else:
                        pri_days = int(row.get("consecutive_days") or 0)
                        pri_amt = row.get("streak_net_buy_eok", 0.0)
                        pri_vol = row.get("streak_net_buy_vol", 0)
                        opp_days = int(row.get("frgn_consecutive_days") or 0)
                        opp_amt = row.get("frgn_streak_net_buy_eok", 0.0)
                        opp_vol = row.get("frgn_streak_net_buy_vol", 0)

                    pri_days_txt = f'<strong style="color:#dc2626;">{pri_days}일 연속</strong>'
                    pri_color = "#dc2626" if pri_amt > 0 else ("#2563eb" if pri_amt < 0 else "#64748b")
                    opp_color = "#dc2626" if opp_amt > 0 else ("#2563eb" if opp_amt < 0 else "#64748b")

                    naver_url = f"https://finance.naver.com/item/main.naver?code={row['code']}"
                    specialty_txt = row.get("specialty") or ""
                    specialty_html = (
                        f'<div style="font-size:10.5px;color:#64748b;font-weight:400;margin-top:2px;">{specialty_txt}</div>'
                        if specialty_txt
                        else ""
                    )

                    inst_holding_html = fmt_holding_stack_html(
                        row.get("inst_holding_eok"),
                        row.get("inst_holding_ratio"),
                        row.get("inst_avg_price_20d"),
                        row.get("inst_avg_gap_pct"),
                        signed_amt=True,
                    )
                    frgn_holding_html = fmt_holding_stack_html(
                        row.get("frgn_holding_eok"),
                        row.get("frgn_holding_ratio"),
                        row.get("frgn_avg_price_20d"),
                        row.get("frgn_avg_gap_pct"),
                        signed_amt=False,
                    )
                    pri_holding_html = frgn_holding_html if is_frgn else inst_holding_html
                    opp_holding_html = inst_holding_html if is_frgn else frgn_holding_html

                    rows_html.append(
                        f"""
                        <tr style="background:{bg};">
                          <td style="padding:8px 6px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_rank_html(rank_num)}</td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;white-space:nowrap;">
                            <div>
                              <a href="{naver_url}" style="color:#0f172a;text-decoration:none;">{row['name']}</a>
                              <span style="color:#64748b;font-weight:400;font-size:10.5px;">({row['code']})</span>
                            </div>
                            {specialty_html}
                          </td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;font-weight:600;">{fmt_price(row['current_price'])}</td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;color:#334155;font-weight:600;">{fmt_market_cap(row.get('market_cap_eok'))}</td>
                          <td style="padding:8px 6px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_7d_trend_html(row.get('daily_trend', []), row.get('price_change_7d_pct'), investor=investor)}</td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_target(row['target_price'], row['upside_pct'])}</td>
                          <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{pri_days_txt}</td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;background:rgba(220,38,38,0.04);">
                            <div style="font-weight:800;color:{pri_color};">{fmt_eok(pri_amt)}</div>
                            <div style="font-size:10.5px;color:#64748b;">{fmt_vol(pri_vol)}</div>
                          </td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{pri_holding_html}</td>
                          <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_frgn_days_html(opp_days)}</td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">
                            <div style="font-weight:700;color:{opp_color};">{fmt_eok(opp_amt)}</div>
                            <div style="font-size:10.5px;color:#64748b;">{fmt_vol(opp_vol)}</div>
                          </td>
                          <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{opp_holding_html}</td>
                          <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_supply_badge_html(is_double, status_lbl)}</td>
                        </tr>
                        """
                    )

                pri_hold_sub = "금액·비율·20일평단" if is_frgn else f"{INST_HOLDING_DAYS}일추정·20일평단"
                opp_hold_sub = f"{INST_HOLDING_DAYS}일추정·20일평단" if is_frgn else "금액·비율·20일평단"

                table_body_html = f"""
                  <div style="overflow-x:auto;">
                    <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #cbd5e1;font-size:11.5px;">
                      <thead>
                        <tr style="background:{theme['table_head']};color:#f8fafc;">
                          <th style="padding:9px 6px;text-align:center;white-space:nowrap;">순위</th>
                          <th style="padding:9px 8px;text-align:left;white-space:nowrap;">종목명(코드)</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">현재가</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">시총</th>
                          <th style="padding:9px 6px;text-align:center;white-space:nowrap;">최근 7일 추세({inv_name})</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">목표주가(괴리율)</th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">{inv_name} 연속</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;color:#fde047;">{inv_name} 누적(연속기간) ▼</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">{inv_name} 보유<br><span style="font-weight:400;font-size:10px;color:#cbd5e1;">{pri_hold_sub}</span></th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">{opp_name} 연속</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">{opp_name} 누적(연속기간)</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">{opp_name} 보유<br><span style="font-weight:400;font-size:10px;color:#cbd5e1;">{opp_hold_sub}</span></th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">수급 상태</th>
                        </tr>
                      </thead>
                      <tbody>
                        {''.join(rows_html)}
                      </tbody>
                    </table>
                  </div>
                """
            else:
                badge_bg = "#f1f5f9"
                badge_fg = "#475569"
                badge_txt = f"시총 2,000억+ · {inv_name} 5일+ 연속 종목 없음"
                table_body_html = (
                    '<div style="padding:14px 16px;border:1px solid #e2e8f0;border-radius:8px;'
                    'background:#f8fafc;color:#64748b;font-size:12px;">'
                    f"해당 섹터에서 기준 거래일 현재 시가총액 2,000억 원 이상 · {inv_name} 5거래일 이상 연속 순매수 조건을 충족한 종목이 없습니다.</div>"
                )

            sector_blocks.append(
                f"""
                <div style="margin-bottom:24px;">
                  <div style="margin-bottom:8px;">
                    <span style="display:inline-block;padding:2px 8px;border-radius:6px;font-size:11px;font-weight:700;background:{theme['tag_bg']};color:{theme['tag_fg']};margin-right:6px;">{m_data['name']}</span>
                    <span style="font-size:16px;font-weight:700;color:#0f172a;">■ {sector}</span>
                    <span style="display:inline-block;margin-left:8px;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;background:{badge_bg};color:{badge_fg};">{badge_txt}</span>
                  </div>
                  {table_body_html}
                </div>
                """
            )

        sections.append(
            f"""
            <div style="margin-bottom:34px;border:1px solid #cbd5e1;border-top:4px solid {theme['accent_border']};border-radius:10px;overflow:hidden;">
              <div style="background:{theme['banner_bg']};padding:14px 18px;color:#ffffff;">
                <div style="font-size:11px;font-weight:700;letter-spacing:0.08em;color:#cbd5e1;">{theme['section_no']} · {m_key} · 시총 2,000억+ · {inv_name} 순매수 금액순 TOP 10</div>
                <div style="font-size:19px;font-weight:800;margin-top:2px;">{m_label} 7대 섹터 {inv_name} 5일+ 연속 순매수 ({inv_name} 순매수 금액순 TOP 10)</div>
                <div style="font-size:12.5px;color:#e2e8f0;margin-top:4px;">
                  시총 2,000억 원 이상 {m_scanned:,}종목 스캔 &nbsp;|&nbsp;
                  7대 섹터 TOP10 선정: <strong style="color:#fde047;">{m_consec_cnt}종목</strong> &nbsp;|&nbsp;
                  기관+외국인 쌍끌이: <strong style="color:#fca5a5;">🔥 {m_double_cnt}종목</strong>
                </div>
              </div>
              <div style="padding:18px 18px 4px;background:#ffffff;">
                {''.join(sector_blocks)}
              </div>
            </div>
            """
        )

    return sections


def _build_holding_overview_html(
    markets_map: dict[str, Any],
    market_order: list[str],
    investor: str,
    section_no: int,
) -> str:
    """기관('inst') 또는 외국인('frgn') 보유금액 TOP 1~10 가로 막대 바 섹션 생성."""
    is_frgn = investor == "frgn"
    inv_name = "외국인" if is_frgn else "기관"
    eng_title = "FOREIGN HOLDING AMOUNT TOP 10 CHART" if is_frgn else "INSTITUTIONAL HOLDING AMOUNT TOP 10 CHART"
    top_border = "#8b5cf6" if is_frgn else "#6366f1"
    banner_bg = (
        "linear-gradient(135deg,#3b0764,#6d28d9)"
        if is_frgn
        else "linear-gradient(135deg,#1e1b4b,#4338ca)"
    )
    subtitle_desc = (
        "시총 2,000억 원 이상 섹터 전체 종목 대상 (5일 연속 여부 무관) · 최신 거래일 외국인 보유수량 × 현재가 평가금액(지분율 기준)"
        if is_frgn
        else f"시총 2,000억 원 이상 섹터 전체 종목 대상 (5일 연속 여부 무관) · 기준 거래일 최근 {INST_HOLDING_DAYS}거래일 누적 기준 기관 순매수 추정 평가금액"
    )
    bar_col_head = (
        "외국인 보유평가금액 분포 (최신 지분율 기준)"
        if is_frgn
        else f"기관 보유금액 분포 (최근 {INST_HOLDING_DAYS}거래일 누적 기준)"
    )
    ratio_col_head = "보유금액 / 지분율" if is_frgn else "보유금액 / 시총비율"
    opp_col_head = f"기관 {INST_HOLDING_DAYS}일비율" if is_frgn else "외인 지분율"

    market_theme = {
        "KOSDAQ": {
            "accent_border": "#8b5cf6" if is_frgn else "#3b82f6",
            "tag_bg": "#ede9fe" if is_frgn else "#dbeafe",
            "tag_fg": "#5b21b6" if is_frgn else "#1e40af",
            "bar_primary": "#7c3aed" if is_frgn else "#2563eb",
            "bar_top3": "#db2777" if is_frgn else "#dc2626",
        },
        "KOSPI": {
            "accent_border": "#f97316" if is_frgn else "#14b8a6",
            "tag_bg": "#ffedd5" if is_frgn else "#ccfbf1",
            "tag_fg": "#9a3412" if is_frgn else "#115e59",
            "bar_primary": "#ea580c" if is_frgn else "#0d9488",
            "bar_top3": "#c2410c" if is_frgn else "#0f766e",
        },
    }

    holding_market_sections: list[str] = []
    for m_key in market_order:
        m_data = markets_map[m_key]
        m_label = m_data.get("label", m_key)
        theme = market_theme.get(m_key, market_theme["KOSDAQ"])
        holding_sector_blocks: list[str] = []

        for sector in m_data["sector_order"]:
            sec = m_data["sectors"][sector]
            h_list = (
                sec.get("frgn_holding_top10" if is_frgn else "inst_holding_top10") or []
            )[:MAX_CONSECUTIVE_TOP_N]
            if not h_list:
                continue
            hold_key = "frgn_holding_eok" if is_frgn else "inst_holding_eok"
            ratio_key = "frgn_holding_ratio" if is_frgn else "inst_holding_ratio"
            avg_key = "frgn_avg_price_20d" if is_frgn else "inst_avg_price_20d"
            gap_key = "frgn_avg_gap_pct" if is_frgn else "inst_avg_gap_pct"
            opp_ratio_key = "inst_holding_ratio" if is_frgn else "frgn_holding_ratio"

            max_hold = max(float(it.get(hold_key) or 0.0) for it in h_list) or 1.0
            h_rows_html: list[str] = []
            for idx, item in enumerate(h_list):
                rk = int(item.get("rank") or (idx + 1))
                hold_eok = float(item.get(hold_key) or 0.0)
                hold_ratio = item.get(ratio_key)
                ratio_str = f"{hold_ratio:.2f}%" if hold_ratio is not None else "-"
                bar_pct = max(4.0, min(100.0, (hold_eok / max_hold) * 100.0))
                bar_col = theme["bar_top3"] if rk <= 3 else theme["bar_primary"]
                avg_p = item.get(avg_key)
                avg_g = item.get(gap_key)
                if avg_p is not None:
                    if avg_g is not None:
                        g_sign = "+" if avg_g > 0 else ""
                        g_col = "#dc2626" if avg_g > 0 else ("#2563eb" if avg_g < 0 else "#64748b")
                        avg_html = f'{avg_p:,}원 <span style="color:{g_col};font-weight:700;">({g_sign}{avg_g:.1f}%)</span>'
                    else:
                        avg_html = f"{avg_p:,}원"
                else:
                    avg_html = '<span style="color:#94a3b8;">-</span>'
                opp_r = item.get(opp_ratio_key)
                if opp_r is not None:
                    opp_sign = "+" if (is_frgn and opp_r > 0) else ""
                    opp_str = f"{opp_sign}{opp_r:.2f}%"
                else:
                    opp_str = "-"
                naver_url = f"https://finance.naver.com/item/main.naver?code={item['code']}"
                row_bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
                hold_str = f"{hold_eok:,.0f}억" if hold_eok >= 1000 else f"{hold_eok:,.1f}억"

                h_rows_html.append(
                    f"""
                    <tr style="background:{row_bg};">
                      <td style="padding:6px 6px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_rank_html(rk)}</td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;white-space:nowrap;font-weight:600;">
                        <a href="{naver_url}" style="color:#0f172a;text-decoration:none;">{item['name']}</a>
                        <span style="color:#64748b;font-weight:400;font-size:10px;">({item['code']})</span>
                      </td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;width:32%;min-width:140px;">
                        <div style="background:#e2e8f0;border-radius:4px;height:11px;width:100%;overflow:hidden;">
                          <div style="background:{bar_col};height:11px;width:{bar_pct:.1f}%;border-radius:4px;"></div>
                        </div>
                      </td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;font-weight:700;color:#0f172a;">
                        {hold_str} <span style="color:#475569;font-weight:600;font-size:10.5px;">/ {ratio_str}</span>
                      </td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;color:#334155;">{fmt_market_cap(item.get('market_cap_eok'))}</td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{avg_html}</td>
                      <td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;color:#475569;">{opp_str}</td>
                    </tr>
                    """
                )

            holding_sector_blocks.append(
                f"""
                <div style="margin-bottom:20px;">
                  <div style="margin-bottom:6px;">
                    <span style="display:inline-block;padding:2px 8px;border-radius:6px;font-size:11px;font-weight:700;background:{theme['tag_bg']};color:{theme['tag_fg']};margin-right:6px;">{m_data['name']}</span>
                    <span style="font-size:14.5px;font-weight:700;color:#0f172a;">📊 {sector} · {inv_name} 보유금액 상위 1~{len(h_list)}위</span>
                  </div>
                  <div style="overflow-x:auto;">
                    <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #cbd5e1;font-size:11px;">
                      <thead>
                        <tr style="background:#334155;color:#f8fafc;">
                          <th style="padding:7px 6px;text-align:center;width:48px;">순위</th>
                          <th style="padding:7px 8px;text-align:left;">종목명(코드)</th>
                          <th style="padding:7px 8px;text-align:left;">{bar_col_head}</th>
                          <th style="padding:7px 8px;text-align:right;">{ratio_col_head}</th>
                          <th style="padding:7px 8px;text-align:right;">시총</th>
                          <th style="padding:7px 8px;text-align:right;">20일 평단가(수익률)</th>
                          <th style="padding:7px 8px;text-align:right;">{opp_col_head}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {''.join(h_rows_html)}
                      </tbody>
                    </table>
                  </div>
                </div>
                """
            )

        if holding_sector_blocks:
            holding_market_sections.append(
                f"""
                <div style="margin-bottom:24px;">
                  <div style="font-size:15.5px;font-weight:800;color:#0f172a;padding:8px 12px;background:#f1f5f9;border-left:4px solid {theme['accent_border']};border-radius:4px;margin-bottom:14px;">
                    {m_label} 7대 섹터 {inv_name} 보유금액 TOP 10
                  </div>
                  {''.join(holding_sector_blocks)}
                </div>
                """
            )

    if not holding_market_sections:
        return ""

    return f"""
        <div style="margin-bottom:30px;border:1px solid #cbd5e1;border-top:4px solid {top_border};border-radius:10px;overflow:hidden;">
          <div style="background:{banner_bg};padding:14px 18px;color:#ffffff;">
            <div style="font-size:11px;font-weight:700;letter-spacing:0.08em;color:#e9d5ff;">SECTION {section_no} · {eng_title}</div>
            <div style="font-size:19px;font-weight:800;margin-top:2px;">코스닥 · 코스피 7대 섹터별 {inv_name} 보유금액 상위 1~10위</div>
            <div style="font-size:12px;color:#e0e7ff;margin-top:4px;">{subtitle_desc}</div>
          </div>
          <div style="padding:18px 18px 6px;background:#ffffff;">
            {''.join(holding_market_sections)}
          </div>
        </div>
    """


def build_email_html(payload: dict[str, Any], dashboard_url: str) -> str:
    updated_at = payload["updated_at"]
    trade_date = payload["latest_trade_date"]
    total_scanned = payload["summary"].get("total_scanned", payload["summary"].get("total_tracked", 0))
    total_passed_inst = payload["summary"].get("total_passed_5d_all", 0)
    total_cnt_inst = payload["summary"].get("total_consecutive_5d", 0)
    total_double_inst = payload["summary"].get("total_double_buy", 0)
    total_passed_frgn = payload["summary"].get("frgn_total_passed_5d_all", 0)
    total_cnt_frgn = payload["summary"].get("frgn_total_consecutive_5d", 0)
    total_double_frgn = payload["summary"].get("frgn_total_double_buy", 0)

    markets_map = payload.get("markets") or {
        "KOSDAQ": {
            "key": "KOSDAQ",
            "name": "코스닥",
            "label": "코스닥 (KOSDAQ)",
            "summary": payload["summary"],
            "sector_order": payload["sector_order"],
            "sectors": payload["sectors"],
        }
    }
    market_order = payload.get("market_order") or list(markets_map.keys())

    market_summary_chips: list[str] = []
    for m_key in market_order:
        m_data = markets_map[m_key]
        m_label = m_data.get("label", m_key)
        m_sum = m_data.get("summary") or {}
        m_scanned = m_sum.get("total_scanned", m_sum.get("total_tracked", 0))
        m_inst_cnt = m_sum.get("total_consecutive_5d", 0)
        m_inst_db = m_sum.get("total_double_buy", 0)
        m_frgn_cnt = m_sum.get("frgn_total_consecutive_5d", 0)
        m_frgn_db = m_sum.get("frgn_total_double_buy", 0)

        market_summary_chips.append(
            f'<span style="display:inline-block;margin-right:10px;margin-top:4px;padding:4px 10px;'
            f'border-radius:999px;background:rgba(255,255,255,0.12);font-size:12px;color:#f8fafc;">'
            f'<strong>{m_label}</strong>({m_scanned:,}종목): '
            f'🏛️기관 <strong style="color:#fde047;">{m_inst_cnt}</strong>(🔥{m_inst_db}) · '
            f'🌐외국인 <strong style="color:#c4b5fd;">{m_frgn_cnt}</strong>(🔥{m_frgn_db})</span>'
        )

    inst_market_sections = _build_investor_market_sections_html(markets_map, market_order, "inst")
    frgn_market_sections = _build_investor_market_sections_html(markets_map, market_order, "frgn")
    inst_holding_overview_html = _build_holding_overview_html(markets_map, market_order, "inst", section_no=5)
    frgn_holding_overview_html = _build_holding_overview_html(markets_map, market_order, "frgn", section_no=6)

    return f"""<!DOCTYPE html>
<html lang="ko">
<head><meta charset="utf-8"></head>
<body style="margin:0;padding:20px;background:#f1f5f9;font-family:'Malgun Gothic','Apple SD Gothic Neo',sans-serif;color:#0f172a;">
  <div style="max-width:1380px;margin:0 auto;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #e2e8f0;">
    <div style="background:linear-gradient(135deg,#0f172a,#1e3a8a);padding:24px 28px;color:#ffffff;">
      <div style="font-size:12px;letter-spacing:0.06em;color:#93c5fd;font-weight:600;">KOSDAQ &amp; KOSPI FULL-MARKET SCAN · INSTITUTIONAL &amp; FOREIGN FLOW TOP 10 REPORT</div>
      <h1 style="margin:6px 0 8px;font-size:22px;line-height:1.3;">코스닥 · 코스피 7대 섹터 기관·외국인 수급 리포트</h1>
      <div style="font-size:12.5px;color:#fde047;font-weight:700;margin-bottom:6px;">[시총 2,000억 원 이상 · 기관 &amp; 외국인 각각 5거래일 연속 순매수 · 순매수 금액순 (동률 시 시총순) TOP 10]</div>
      <div style="font-size:13px;color:#cbd5e1;line-height:1.6;">
        기준 거래일: <strong>{trade_date}</strong> &nbsp;|&nbsp;
        시총 2,000억+ 스캔: <strong>{total_scanned:,}종목</strong> &nbsp;|&nbsp;
        갱신: {updated_at} KST<br>
        🏛️ <strong>기관 기준</strong>: 5일+ 연속 {total_passed_inst}종목 → 7섹터 TOP10 <strong style="color:#fde047;">{total_cnt_inst}종목</strong> (🔥 {total_double_inst}종목) &nbsp;|&nbsp;
        🌐 <strong>외국인 기준</strong>: 5일+ 연속 {total_passed_frgn}종목 → 7섹터 TOP10 <strong style="color:#c4b5fd;">{total_cnt_frgn}종목</strong> (🔥 {total_double_frgn}종목)
      </div>
      <div style="margin-top:8px;">
        {''.join(market_summary_chips)}
      </div>
    </div>

    <div style="padding:22px 24px;">
      <div style="background:#eff6ff;border:1px solid #bfdbfe;border-radius:8px;padding:14px 16px;margin-bottom:24px;font-size:13px;color:#1e3a8a;">
        <strong>📊 고정 대시보드 바로가기 (기관 기준 / 외국인 기준 원클릭 전환 지원):</strong><br>
        <a href="{dashboard_url}" style="color:#1d4ed8;font-weight:700;word-break:break-all;">{dashboard_url}</a>
        <div style="margin-top:8px;">
          <a href="{dashboard_url}" style="display:inline-block;background:#1d4ed8;color:#ffffff;text-decoration:none;font-weight:700;font-size:12px;padding:8px 14px;border-radius:6px;margin-right:8px;">🏛️ 기관 기준 대시보드 →</a>
          <a href="{dashboard_url}#foreign" style="display:inline-block;background:#6d28d9;color:#ffffff;text-decoration:none;font-weight:700;font-size:12px;padding:8px 14px;border-radius:6px;margin-right:8px;">🌐 외국인 기준 대시보드 →</a>
          <a href="{dashboard_url}recommend.html" style="display:inline-block;background:#059669;color:#ffffff;text-decoration:none;font-weight:700;font-size:12px;padding:8px 14px;border-radius:6px;">🧭 오늘의 추천 전략 →</a>
        </div>
      </div>

      <div style="margin:0 0 14px;padding:10px 14px;background:#eff6ff;border-left:4px solid #2563eb;border-radius:6px;font-size:15px;font-weight:800;color:#1e3a8a;">
        PART 1. 🏛️ 기관 5거래일+ 연속 순매수 TOP 10 (기관 순매수 금액순)
      </div>
      {''.join(inst_market_sections)}

      <div style="margin:10px 0 14px;padding:10px 14px;background:#f5f3ff;border-left:4px solid #7c3aed;border-radius:6px;font-size:15px;font-weight:800;color:#4c1d95;">
        PART 2. 🌐 외국인 5거래일+ 연속 순매수 TOP 10 (외국인 순매수 금액순)
      </div>
      {''.join(frgn_market_sections)}

      {inst_holding_overview_html}

      {frgn_holding_overview_html}

      <div style="margin-top:20px;padding-top:14px;border-top:1px solid #e2e8f0;font-size:11.5px;color:#64748b;line-height:1.65;">
        • <strong>필터 및 순위 기준</strong>: 코스닥·코스피 상장 보통주 중 <strong>시가총액 2,000억 원 이상</strong> 종목을 1차 사전 필터링(스팩·리츠·우선주 제외)한 뒤, <strong>기관 5거래일 이상 연속 순매수</strong> 및 <strong>외국인 5거래일 이상 연속 순매수</strong> 종목을 각각 7대 섹터로 자동 분류해 <strong>각 주체 누적 순매수 금액순(동률 시 시가총액순) 상위 1~10위</strong>를 출력합니다.<br>
        • 수급 표기 기준: <span style="color:#dc2626;font-weight:600;">빨간색 = 순매수</span> / <span style="color:#2563eb;font-weight:600;">파란색 = 순매도</span> · 🔥 쌍끌이 = 동일 연속 기간 기관과 외국인이 모두 순매수<br>
        • 기관 보유({INST_HOLDING_DAYS}일추정): KRX는 기관 총보유잔고를 비공개하므로 <strong>최근 {INST_HOLDING_DAYS}거래일 누적 기준 기관 순매수 수량 × 현재가</strong> 추정 잔고(시총 대비 %)를 표기합니다. 음수(-)는 {INST_HOLDING_DAYS}거래일 누적 순매도 우위를 의미합니다.<br>
        • 외국인 보유: 최신 거래일 외국인 보유수량 × 현재가 평가금액(억 원) 및 외국인 지분율(%) 기준입니다.<br>
        • 20일 추정 평단가: 최근 {AVG_PRICE_DAYS}거래일 중 순매수 거래일의 <strong>순매수 거래대금 총합 ÷ 순매수 거래량 총합</strong>이며, 괄호(%)는 평단가 대비 수익률((현재가−평단가)÷평단가×100, 수익 시 빨간색 / 손실 시 파란색)입니다.<br>
        • 최근 7일 추세: 7거래일 주가 변동률(%) 및 과거→최신 7거래일 해당 주체(기관/외국인) 수급 블록(<span style="color:#dc2626;">■</span> 순매수 / <span style="color:#2563eb;">■</span> 순매도)<br>
        • 데이터 출처: {payload['data_sources']['flow']} / {payload['data_sources']['market_cap_foreign']} / {payload['data_sources']['classification']} / {payload['data_sources']['consensus']}<br>
        • 본 리포트는 투자 참고용 자동 집계 자료이며, 최종 투자 판단의 책임은 본인에게 있습니다.
      </div>
    </div>
  </div>
</body>
</html>"""


def send_gmail_report(payload: dict[str, Any]) -> None:
    load_dotenv(BASE_DIR / ".env", override=False)
    sender = os.getenv("GMAIL_SENDER", "").strip() or DEFAULT_GMAIL_ADDRESS
    recipient = os.getenv("GMAIL_RECIPIENT", "").strip() or sender
    app_password = os.getenv("GMAIL_APP_PASSWORD", "").replace(" ", "").strip()
    dashboard_url = os.getenv("DASHBOARD_URL", "").strip() or DEFAULT_DASHBOARD_URL

    if not app_password:
        raise RuntimeError(
            "GMAIL_APP_PASSWORD 환경변수(GitHub Secrets 또는 로컬 .env)가 설정되어 있지 않습니다."
        )

    trade_date = payload["latest_trade_date"]
    markets_map = payload.get("markets") or {}
    kq_sum = (markets_map.get("KOSDAQ") or {}).get("summary") or payload["summary"]
    ks_sum = (markets_map.get("KOSPI") or {}).get("summary") or {}
    kq_cnt = kq_sum.get("total_consecutive_5d", 0)
    kq_db = kq_sum.get("total_double_buy", 0)
    ks_cnt = ks_sum.get("total_consecutive_5d", 0)
    ks_db = ks_sum.get("total_double_buy", 0)
    kq_f_cnt = kq_sum.get("frgn_total_consecutive_5d", 0)
    kq_f_db = kq_sum.get("frgn_total_double_buy", 0)
    ks_f_cnt = ks_sum.get("frgn_total_consecutive_5d", 0)
    ks_f_db = ks_sum.get("frgn_total_double_buy", 0)

    subject = (
        f"[코스닥·코스피 기관·외국인 수급 TOP10] {trade_date} | "
        f"기관(닥{kq_cnt}·피{ks_cnt}) · 외인(닥{kq_f_cnt}·피{ks_f_cnt})"
    )

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = recipient

    plain_text = (
        f"코스닥·코스피 7대 섹터 기관·외국인 수급 리포트 ({trade_date})\n"
        f"[시총 2,000억 원 이상 · 기관/외국인 각각 5거래일 연속 순매수 · 순매수 금액순 (동률 시 시총순) TOP 10]\n"
        f"- 시총 2,000억+ 스캔: {payload['summary'].get('total_scanned', 0):,}종목\n"
        f"- [기관 기준] 5일+ 연속 {payload['summary'].get('total_passed_5d_all', 0)}종목 | "
        f"코스닥 {kq_cnt}종목(🔥{kq_db}) · 코스피 {ks_cnt}종목(🔥{ks_db})\n"
        f"- [외국인 기준] 5일+ 연속 {payload['summary'].get('frgn_total_passed_5d_all', 0)}종목 | "
        f"코스닥 {kq_f_cnt}종목(🔥{kq_f_db}) · 코스피 {ks_f_cnt}종목(🔥{ks_f_db})\n"
        f"기관 기준 대시보드: {dashboard_url}\n"
        f"외국인 기준 대시보드: {dashboard_url}#foreign\n"
        f"오늘의 추천 전략 페이지: {dashboard_url}recommend.html\n"
        f"업데이트: {payload['updated_at']} KST\n"
    )
    html_body = build_email_html(payload, dashboard_url)

    msg.attach(MIMEText(plain_text, "plain", "utf-8"))
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    logger.info("Gmail SMTP 발송 시작 (%s -> %s)...", sender, recipient)
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        server.login(sender, app_password)
        server.sendmail(sender, [recipient], msg.as_string())
    logger.info("Gmail 리포트 발송 완료! 제목: %s", subject)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="코스닥·코스피 Zero-Base 전 종목 스캔 → 시총 2,000억+ · 기관/외국인 5일 연속 순매수 → 7대 섹터 TOP 10 추적 및 이메일 발송"
    )
    parser.add_argument("--no-mail", action="store_true", help="이메일 발송 생략 (데이터 갱신만 수행)")
    args = parser.parse_args()

    try:
        payload = collect_all_sectors()
        save_outputs(payload)
        if not args.no_mail:
            send_gmail_report(payload)
        else:
            logger.info("--no-mail 옵션으로 이메일 발송을 건너뛰었습니다.")
        return 0
    except Exception as exc:
        logger.exception("실행 중 오류가 발생했습니다: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
