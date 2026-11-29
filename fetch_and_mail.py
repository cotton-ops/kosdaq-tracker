"""
KOSDAQ 7대 섹터(반도체, 반도체 기판, 로봇, K-뷰티, K-엔터, 조선, 바이오) 기관·외국인 수급 추적 및 자동 리포트 발송기.

- pykrx(우선 시도) + 네이버 금융 JSON API + Yahoo Finance(컨센서스 보완)를 활용하여
  현재가, 증권사 목표주가(컨센서스), 기관·외국인 연속 순매수 일수, 누적 순매수 금액(억 원) 및 수량(주)을 수집합니다.
- 수집 결과를 data.json 및 data.js(file:// 로컬 대시보드 호환용)에 저장합니다.
- 완료 직후 Gmail(SMTP 587)로 7개 섹터 요약 HTML 리포트를 발송합니다.
"""

from __future__ import annotations

import argparse
import datetime
import json
import logging
import os
import smtplib
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

warnings.filterwarnings("ignore", category=UserWarning)

BASE_DIR = Path(__file__).resolve().parent
DATA_JSON_PATH = BASE_DIR / "data.json"
DATA_JS_PATH = BASE_DIR / "data.js"
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "tracker.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger("kosdaq-tracker")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://m.stock.naver.com/",
}

# 코스닥 7개 핵심 섹터 대표 종목 유니버스 (종목코드 -> 주력 분야 한 줄 요약 태그, 활성 코스닥 상장 검증 완료)
SECTORS: dict[str, list[tuple[str, str]]] = {
    "반도체": [
        ("058470", "테스트 소켓·리노핀"),
        ("403870", "고압 수소 어닐링 장비"),
        ("039030", "레이저 마커·어닐링 장비"),
        ("240810", "전공정 증착(CVD/ALD) 장비"),
        ("036930", "ALD 증착 전공정 장비"),
        ("005290", "포토레지스트·반도체 소재"),
        ("357780", "식각액·전해액 핵심 소재"),
        ("067310", "반도체 패키징·테스트(OSAT)"),
        ("089030", "HBM 큐브 프로버·핸들러"),
        ("084370", "LPCVD·플라즈마 전공정 장비"),
        ("140860", "원자현미경(AFM) 계측장비"),
        ("031980", "후공정 디스컴·리플로우 장비"),
        ("064760", "SiC 링 식각 공정 부품"),
        ("080220", "저전력 메모리 팹리스"),
        ("095340", "실리콘 러버 테스트 소켓"),
        ("074600", "쿼츠웨어·세라믹 부품"),
        ("039440", "CCSS·HBM 리플로우 장비"),
        ("399720", "AI ASIC 디자인하우스"),
        ("094360", "비디오·AI NPU IP 설계"),
        ("110990", "레이저 어닐링·AOI 검사장비"),
        ("319660", "PR 스트립 전공정 장비"),
        ("089980", "반도체 웨이퍼 캐리어·소재"),
        ("232140", "HBM 고속 메모리 테스터"),
        ("166090", "실리콘·SiC 식각 공정 부품"),
        ("036830", "반도체 화학소재 지주"),
    ],
    "반도체 기판": [
        ("222800", "메모리·FC-CSP 패키지기판"),
        ("356860", "DDR5·CXL 메모리 모듈 PCB"),
        ("051370", "FPCB·디지타이저 기판"),
        ("066900", "모바일·전장 HDI PCB"),
        ("323280", "PCB 습식·유리기판 식각장비"),
        ("161580", "유리기판 TGV 레이저 장비"),
        ("112290", "유리기판 핵심 소재·PR"),
        ("089010", "유리기판 TGV 식각·전장"),
        ("204270", "유리기판 TGV·강화유리"),
        ("078150", "유리기판 검사·리페어 장비"),
        ("171010", "유리기판 식각액·반도체 화학"),
        ("420770", "FC-BGA 기판 광학검사·수리"),
        ("036710", "반도체 패키지기판 지주"),
        ("085670", "메탈·FPCB·XR 기판"),
        ("085910", "PCB 마이크로비트·드릴"),
        ("033160", "본딩와이어·솔더볼 패키징"),
        ("077360", "반도체 패키징 솔더볼"),
    ],
    "로봇": [
        ("277810", "협동·휴머노이드 로봇"),
        ("108490", "로봇 액추에이터·자율주행"),
        ("058610", "정밀 감속기·로봇 구동부품"),
        ("160190", "로봇용 서보모터·액추에이터"),
        ("348340", "협동로봇·자동화 플랫폼"),
        ("388720", "산업용 다관절·협동로봇"),
        ("056080", "자율주행 물류로봇(AMR)"),
        ("117730", "진공로봇·자율주행 물류로봇"),
        ("389500", "하모닉 감속기·로봇 베어링"),
        ("140670", "로봇 모션제어·스마트팩토리"),
        ("466100", "지능형 로봇 SW·관제 솔루션"),
        ("090360", "산업용 제조로봇·자동화"),
        ("090710", "직교좌표·제조용 로봇"),
        ("455900", "웨어러블 재활·보행 로봇"),
        ("098460", "3D 검사장비·뇌수술 로봇"),
        ("437730", "스마트 액추에이터·모터"),
        ("270660", "가정용 서비스·물걸레 로봇"),
        ("391710", "스마트팩토리·로봇 자동화"),
    ],
    "K-뷰티": [
        ("214150", "슈링크·볼뉴머 미용의료기기"),
        ("257720", "글로벌 K-뷰티 유통 플랫폼"),
        ("214450", "리쥬란(PDRN) 재생의학 뷰티"),
        ("145020", "보툴리눔 톡신·필러 에스테틱"),
        ("018290", "리들샷 스킨케어 브랜드"),
        ("439090", "클린뷰티·클렌징 화장품"),
        ("352480", "글로벌 색조 화장품 ODM"),
        ("251970", "화장품 용기·프리미엄 패키징"),
        ("114840", "롬앤(rom&nd) 색조 브랜드"),
        ("027050", "기초·기능성 화장품 제조"),
        ("237880", "클리오·페리페라 색조 브랜드"),
        ("336570", "올리지오 피부미용 의료기기"),
        ("200670", "히알루론산 필러·에스테틱"),
        ("950140", "북미향 기초·선케어 ODM"),
        ("086710", "자외선차단·화장품 원료"),
        ("451250", "삐아·어바웃톤 색조 화장품"),
        ("241710", "글로벌 화장품 ODM·OEM"),
        ("092730", "아토팜·리얼베리어 더마뷰티"),
        ("123330", "하이드로겔 마스크팩 ODM"),
        ("460870", "친환경 화장품 유리용기"),
    ],
    "K-엔터": [
        ("035900", "글로벌 K-POP 음반·매니지먼트"),
        ("041510", "K-POP 아티스트·IP 매니지먼트"),
        ("122870", "글로벌 K-POP 아티스트·공연"),
        ("376300", "글로벌 팬덤 플랫폼(버블)"),
        ("253450", "K-드라마 콘텐츠 제작 스튜디오"),
        ("035760", "방송·OTT·글로벌 콘텐츠"),
        ("182360", "K-POP 아티스트 매니지먼트"),
        ("173940", "K-POP 밴드·연기자 엔터"),
        ("361570", "음원 IP·아티스트 매니지먼트"),
        ("473980", "글로벌 아티스트 IP·팬덤 커머스"),
        ("032800", "매니지먼트·드라마 콘텐츠 제작"),
        ("206560", "VFX·콘텐츠 후반작업 스튜디오"),
        ("086980", "영화 투자·배급·콘텐츠 IP"),
        ("160550", "영화·드라마 콘텐츠 제작·배급"),
        ("241840", "글로벌 OTT 드라마 제작"),
        ("068050", "드라마·OST 콘텐츠 제작"),
        ("054780", "드라마 제작·배우 매니지먼트"),
        ("321820", "콘텐츠 제작·매니지먼트"),
    ],
    "조선": [
        ("014620", "LNG선 피팅·관 이음쇠"),
        ("023160", "산업·조선용 피팅·관 이음쇠"),
        ("013030", "계장용 피팅·밸브"),
        ("033500", "LNG선 초저온 보냉재"),
        ("086670", "초저온 밸브·계장용 피팅"),
        ("101930", "선박엔진 부품·제관"),
        ("073010", "선박엔진 밸브·형단조"),
        ("092460", "선박용 계측·모니터링"),
        ("014940", "선박 상부구조물·크레인"),
        ("0008Z0", "선박 배전반·친환경 기자재"),
        ("108380", "선박용 조명·배전반·방산"),
        ("333430", "LNG 재기화·선박 환경장비"),
        ("103230", "선박엔진 부품·밸브"),
        ("054540", "선박엔진 구조재·MBS"),
        ("101000", "선박 크레인·LNG 연료탱크"),
        ("460930", "선박 블록·독립형 LNG 탱크"),
        ("382900", "잠수함·선박용 연료전지"),
        ("136150", "LNG 고압연소식 기화기"),
    ],
    "바이오": [
        ("196170", "피하주사(SC) 제형변경"),
        ("141080", "ADC 항암 플랫폼"),
        ("028300", "간암 표적항암 신약"),
        ("000250", "아일리아 시밀러·경구 GLP-1"),
        ("087010", "장기지속형 펩타이드·비만"),
        ("298380", "이중항체·BBB 셔틀 플랫폼"),
        ("310210", "정밀 표적항암 키나아제"),
        ("237690", "올리고핵산·mRNA CDMO"),
        ("145020", "보툴리눔 톡신·필러 바이오"),
        ("214450", "리쥬란(PDRN) 재생의학"),
        ("214370", "펩타이드 필러·기능성 바이오"),
        ("068760", "바이오시밀러·의약품 제조"),
        ("039200", "렉라자 원개발·면역항암"),
        ("195940", "케이캡 신약·전문 의약품"),
        ("347850", "경구용 GLP-1 비만·MASH"),
        ("082270", "알츠하이머·PSP 펩타이드"),
        ("086900", "보툴리눔 톡신·필러 바이오"),
        ("358570", "이중융합 면역항암·알레르기"),
        ("950160", "골관절염 세포유전자치료제"),
    ],
}

MIN_CONSECUTIVE_DAYS = 5
TREND_DAYS = 7
FALLBACK_TOP_N = 5
KST = datetime.timezone(datetime.timedelta(hours=9))
DEFAULT_DASHBOARD_URL = "https://cotton-ops.github.io/kosdaq-tracker/"
DEFAULT_GMAIL_ADDRESS = "cottonksh@gmail.com"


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


def check_pykrx_available() -> tuple[bool, str | None]:
    """pykrx KRX 엔드포인트 응답 여부를 사전 점검합니다."""
    try:
        from pykrx import stock

        today = datetime.datetime.now(KST).date()
        end_str = today.strftime("%Y%m%d")
        start_str = (today - datetime.timedelta(days=14)).strftime("%Y%m%d")
        # pykrx 내부 로깅 버그(logging.info(args, kwargs)) 노이즈 방지
        logging.disable(logging.CRITICAL)
        try:
            df = stock.get_market_trading_value_by_date(start_str, end_str, "058470")
        finally:
            logging.disable(logging.NOTSET)
        if df is not None and not df.empty and "기관합계" in df.columns:
            last_dt = df.index[-1].strftime("%Y%m%d")
            logger.info("pykrx KRX 데이터 정상 연결 확인 (최근 거래일: %s)", last_dt)
            return True, last_dt
    except Exception as exc:
        logger.info("pykrx KRX 조회 불가(%s) -> 네이버 금융 API 모드로 전환합니다.", exc)
    logger.info("pykrx KRX 응답 없음 -> 네이버 금융 투자자별 매매동향 API 모드로 수집합니다.")
    return False, None


def fetch_pykrx_investor_daily(code: str, end_ymd: str) -> list[dict[str, Any]]:
    """pykrx로 최근 약 25거래일 종가·등락률 및 기관·외국인 순매수 금액/수량 조회 (최신일 우선 정렬)."""
    from pykrx import stock

    end_dt = datetime.datetime.strptime(end_ymd, "%Y%m%d").date()
    start_ymd = (end_dt - datetime.timedelta(days=45)).strftime("%Y%m%d")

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
    for dt_idx in sorted(df_val.index, reverse=True)[:25]:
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
            }
        )
    return records


def fetch_naver_investor_daily(session: requests.Session, code: str, bizdate: str) -> list[dict[str, Any]]:
    """네이버 금융 모바일 JSON API(trend + price)로 최근 25거래일 종가·등락률 및 기관·외국인 순매수 조회."""
    trend_url = f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=25&bizdate={bizdate}"
    price_url = f"https://m.stock.naver.com/api/stock/{code}/price?pageSize=25&page=1"

    r_trend = session.get(trend_url, headers=HEADERS, timeout=10)
    if r_trend.status_code != 200:
        return []
    trend_list = r_trend.json()
    if not isinstance(trend_list, list) or not trend_list:
        return []

    price_map: dict[str, int] = {}
    change_map: dict[str, float] = {}
    r_price = session.get(price_url, headers=HEADERS, timeout=10)
    if r_price.status_code == 200:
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
            }
        )
    return records


def fetch_yfinance_target_price(code: str) -> int | None:
    """네이버 컨센서스가 없을 때 Yahoo Finance({code}.KQ) 목표주가를 보조 조회합니다."""
    try:
        import yfinance as yf

        info = yf.Ticker(f"{code}.KQ").info
        target = info.get("targetMeanPrice")
        if target and float(target) > 0:
            return int(round(float(target)))
    except Exception:
        pass
    return None


def analyze_stock(
    code: str,
    sector: str,
    specialty: str,
    use_pykrx: bool,
    pykrx_end_ymd: str | None,
    today_ymd: str,
) -> dict[str, Any] | None:
    session = requests.Session()
    try:
        # 1. 기본 시세 (네이버 금융 API)
        r_basic = session.get(
            f"https://m.stock.naver.com/api/stock/{code}/basic",
            headers=HEADERS,
            timeout=10,
        )
        if r_basic.status_code != 200:
            logger.warning("[%s] %s 기본 정보 조회 실패 (HTTP %s)", sector, code, r_basic.status_code)
            return None
        basic = r_basic.json()
        # 코스닥 종목(sosok == "1") 확인
        if str(basic.get("sosok", "")) != "1":
            logger.info("[%s] %s (%s)는 코스닥 종목이 아니므로 제외합니다.", sector, code, basic.get("stockName"))
            return None

        name = str(basic.get("stockName", code)).strip()
        current_price = parse_number(basic.get("closePrice"))
        change_pct = parse_float(basic.get("fluctuationsRatio"))
        if current_price is None:
            return None

        # 2. 증권사 목표주가 컨센서스 (네이버 금융 integration -> 없으면 Yahoo Finance 보조)
        target_price: int | None = None
        target_source: str | None = None
        r_integ = session.get(
            f"https://m.stock.naver.com/api/stock/{code}/integration",
            headers=HEADERS,
            timeout=10,
        )
        if r_integ.status_code == 200:
            integ = r_integ.json()
            c_info = integ.get("consensusInfo") or {}
            t_val = parse_number(c_info.get("priceTargetMean"))
            if t_val and t_val > 0:
                target_price = t_val
                target_source = "naver"

        if target_price is None:
            yf_target = fetch_yfinance_target_price(code)
            if yf_target:
                target_price = yf_target
                target_source = "yahoo"

        upside_pct: float | None = None
        if target_price and current_price > 0:
            upside_pct = round(((target_price - current_price) / current_price) * 100.0, 2)

        # 3. 기관·외국인 일별 순매수 내역 (pykrx 우선, 불가 시 네이버 금융 API)
        flow_records: list[dict[str, Any]] = []
        flow_source = "naver"
        if use_pykrx and pykrx_end_ymd:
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
            logger.warning("[%s] %s(%s) 기관·외국인 수급 데이터 없음", sector, name, code)
            return None

        # 4. 기관 연속 순매수 일수 및 해당 기간 기관·외국인 누적 순매수 계산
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

        # 5. 외국인 연속 순매수(+) / 순매도(-) 일수 계산
        frgn_consecutive_days = 0
        first_frgn = flow_records[0]["frgn_vol"]
        if first_frgn > 0:
            for rec in flow_records:
                if rec["frgn_vol"] > 0:
                    frgn_consecutive_days += 1
                else:
                    break
        elif first_frgn < 0:
            for rec in flow_records:
                if rec["frgn_vol"] < 0:
                    frgn_consecutive_days -= 1
                else:
                    break

        # 6. 최근 5거래일 기관·외국인 누적 순매수 계산 (대체/상위 종목 뷰용)
        recent_5 = flow_records[:5]
        recent_5d_vol = sum(r["inst_vol"] for r in recent_5)
        recent_5d_val_krw = sum(r["inst_val_krw"] for r in recent_5)
        frgn_recent_5d_vol = sum(r["frgn_vol"] for r in recent_5)
        frgn_recent_5d_val_krw = sum(r["frgn_val_krw"] for r in recent_5)

        # 7. 쌍끌이 매수 플래그 (기관과 외국인이 동일 기간 동시 순매수)
        is_double_buy_streak = bool(
            consecutive_days >= MIN_CONSECUTIVE_DAYS and frgn_streak_vol > 0
        )
        is_double_buy_5d = bool(recent_5d_vol > 0 and frgn_recent_5d_vol > 0)
        supply_status_streak = "기관+외국인 쌍끌이" if is_double_buy_streak else "기관 단독"
        supply_status_5d = (
            "기관+외국인 쌍끌이"
            if is_double_buy_5d
            else ("기관 단독" if recent_5d_vol > 0 else "혼조/매도")
        )

        # 8. 최근 7거래일 일별 주가·수급 추세(daily_trend: 과거 -> 최신순) 구성
        # 전일 종가 대비 등락률이 비어 있는 경우 일별 종가 배열로 자동 보완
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
            "sector": sector,
            "code": code,
            "name": name,
            "specialty": specialty,
            "current_price": current_price,
            "change_pct": change_pct,
            "price_change_7d_pct": price_change_7d_pct,
            "target_price": target_price,
            "upside_pct": upside_pct,
            "target_source": target_source,
            "consecutive_days": consecutive_days,
            "streak_net_buy_eok": round(streak_val_krw / 1e8, 2),
            "streak_net_buy_vol": streak_vol,
            "recent_5d_net_buy_eok": round(recent_5d_val_krw / 1e8, 2),
            "recent_5d_net_buy_vol": recent_5d_vol,
            "frgn_consecutive_days": frgn_consecutive_days,
            "frgn_streak_net_buy_eok": round(frgn_streak_val_krw / 1e8, 2),
            "frgn_streak_net_buy_vol": frgn_streak_vol,
            "frgn_recent_5d_net_buy_eok": round(frgn_recent_5d_val_krw / 1e8, 2),
            "frgn_recent_5d_net_buy_vol": frgn_recent_5d_vol,
            "is_double_buy": is_double_buy_streak,
            "is_double_buy_streak": is_double_buy_streak,
            "is_double_buy_5d": is_double_buy_5d,
            "supply_status_streak": supply_status_streak,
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
        logger.warning("[%s] %s 처리 중 오류: %s", sector, code, exc)
        return None
    finally:
        session.close()


def collect_all_sectors() -> dict[str, Any]:
    now = datetime.datetime.now(KST)
    today_ymd = now.strftime("%Y%m%d")
    use_pykrx, pykrx_end_ymd = check_pykrx_available()

    tasks: list[tuple[str, str, str]] = [
        (sector, code, specialty)
        for sector, entries in SECTORS.items()
        for code, specialty in entries
    ]
    logger.info("총 %d개 섹터 %d개 코스닥 종목 데이터 수집 시작...", len(SECTORS), len(tasks))

    by_sector: dict[str, list[dict[str, Any]]] = {s: [] for s in SECTORS}
    with ThreadPoolExecutor(max_workers=10) as executor:
        future_map = {
            executor.submit(
                analyze_stock, code, sector, specialty, use_pykrx, pykrx_end_ymd, today_ymd
            ): (sector, code)
            for sector, code, specialty in tasks
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if res is not None:
                by_sector[res["sector"]].append(res)

    latest_trade_dates: list[str] = []
    sectors_payload: dict[str, Any] = {}
    unique_tracked_codes: set[str] = set()
    unique_streak_codes: set[str] = set()
    unique_double_codes: set[str] = set()

    for sector_name, items in by_sector.items():
        for it in items:
            unique_tracked_codes.add(it["code"])
            if it.get("latest_trade_date"):
                latest_trade_dates.append(it["latest_trade_date"])

        consecutive_5d_raw = [
            it for it in items if it["consecutive_days"] >= MIN_CONSECUTIVE_DAYS
        ]
        consecutive_5d_raw.sort(
            key=lambda x: (x["streak_net_buy_eok"], x["consecutive_days"], x["streak_net_buy_vol"]),
            reverse=True,
        )
        consecutive_5d = [
            {**it, "rank": idx} for idx, it in enumerate(consecutive_5d_raw, start=1)
        ]

        # 최근 5거래일 누적 순매수 상위 종목 (연속 순매수 종목이 없거나 참고용)
        positive_5d = [it for it in items if it["recent_5d_net_buy_eok"] > 0]
        positive_5d.sort(
            key=lambda x: (x["recent_5d_net_buy_eok"], x["recent_5d_net_buy_vol"]),
            reverse=True,
        )
        top_5d_raw = positive_5d[:FALLBACK_TOP_N]
        if not top_5d_raw:
            top_5d_raw = sorted(
                items,
                key=lambda x: (x["recent_5d_net_buy_eok"], x["recent_5d_net_buy_vol"]),
                reverse=True,
            )[:FALLBACK_TOP_N]
        top_5d = [
            {**it, "rank": idx} for idx, it in enumerate(top_5d_raw, start=1)
        ]

        double_buy_cnt = sum(1 for it in consecutive_5d if it["is_double_buy_streak"])
        for it in consecutive_5d:
            unique_streak_codes.add(it["code"])
            if it["is_double_buy_streak"]:
                unique_double_codes.add(it["code"])

        sectors_payload[sector_name] = {
            "total_tracked": len(items),
            "consecutive_count": len(consecutive_5d),
            "double_buy_count": double_buy_cnt,
            "consecutive_stocks": consecutive_5d,
            "top_5d_stocks": top_5d,
        }
        logger.info(
            "섹터 [%s]: 추적 %d종목 | 5일+ 연속순매수 %d종목 (쌍끌이 %d종목) | 5일 누적 상위 %d종목",
            sector_name,
            len(items),
            len(consecutive_5d),
            double_buy_cnt,
            len(top_5d),
        )

    latest_trade_date = max(latest_trade_dates) if latest_trade_dates else now.strftime("%Y-%m-%d")

    return {
        "updated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "latest_trade_date": latest_trade_date,
        "min_consecutive_days": MIN_CONSECUTIVE_DAYS,
        "data_sources": {
            "flow": "pykrx (KRX)" if use_pykrx else "네이버 금융 투자자별 매매동향 API (추정금액=순매수량×종가)",
            "consensus": "네이버 금융 컨센서스 + Yahoo Finance(.KQ)",
        },
        "summary": {
            "total_sectors": len(SECTORS),
            "total_tracked": len(unique_tracked_codes),
            "total_consecutive_5d": len(unique_streak_codes),
            "total_double_buy": len(unique_double_codes),
        },
        "sector_order": list(SECTORS.keys()),
        "sectors": sectors_payload,
    }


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


def fmt_7d_trend_html(daily_trend: list[dict[str, Any]], price_change_7d_pct: float | None) -> str:
    """이메일용 최근 7거래일 주가 변동률(%) + 기관 수급 HTML 컬러 블록([■ ■ ■ ■ ■ ■ ■])."""
    if price_change_7d_pct is None:
        pct_html = '<span style="color:#64748b;font-size:11px;font-weight:600;">7일 주가 -</span>'
    else:
        sign = "+" if price_change_7d_pct > 0 else ""
        pct_color = "#dc2626" if price_change_7d_pct > 0 else ("#2563eb" if price_change_7d_pct < 0 else "#64748b")
        pct_html = (
            f'<span style="color:{pct_color};font-size:11.5px;font-weight:700;">'
            f"7일 {sign}{price_change_7d_pct:.1f}%</span>"
        )

    blocks: list[str] = []
    for d in daily_trend or []:
        inst_eok = float(d.get("inst_net_buy_eok") or 0.0)
        inst_vol = int(d.get("inst_vol") or 0)
        if inst_vol > 0 or (inst_vol == 0 and inst_eok > 0):
            color = "#dc2626"
        elif inst_vol < 0 or (inst_vol == 0 and inst_eok < 0):
            color = "#2563eb"
        else:
            color = "#94a3b8"
        tip = f"{d.get('date', '')} 기관 {inst_eok:+.1f}억"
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


def build_email_html(payload: dict[str, Any], dashboard_url: str) -> str:
    updated_at = payload["updated_at"]
    trade_date = payload["latest_trade_date"]
    total_cnt = payload["summary"]["total_consecutive_5d"]
    total_double = payload["summary"].get("total_double_buy", 0)

    sector_blocks: list[str] = []
    for sector in payload["sector_order"]:
        sec = payload["sectors"][sector]
        consec = sec["consecutive_stocks"]
        top5 = sec["top_5d_stocks"]
        db_cnt = sec.get("double_buy_count", 0)

        if consec:
            badge_bg = "#dcfce7"
            badge_fg = "#166534"
            badge_txt = f"5거래일+ 연속 순매수 {len(consec)}종목 (쌍끌이 {db_cnt}종목)"
            display_rows = consec
            is_fallback = False
        else:
            badge_bg = "#fef3c7"
            badge_fg = "#92400e"
            badge_txt = "5거래일+ 연속 순매수 없음 · 최근 5일 누적 상위"
            display_rows = top5
            is_fallback = True

        rows_html: list[str] = []
        for idx, row in enumerate(display_rows):
            rank_num = int(row.get("rank") or (idx + 1))
            is_double = row["is_double_buy_5d"] if is_fallback else row["is_double_buy_streak"]
            status_lbl = row["supply_status_5d"] if is_fallback else row["supply_status_streak"]
            bg = "#fff7f7" if is_double else ("#ffffff" if idx % 2 == 0 else "#f8fafc")

            days_txt = (
                f'<strong style="color:#dc2626;">{row["consecutive_days"]}일 연속</strong>'
                if row["consecutive_days"] >= 5
                else f'{row["consecutive_days"]}일'
            )
            inst_amt = row["recent_5d_net_buy_eok"] if is_fallback else row["streak_net_buy_eok"]
            inst_vol = row["recent_5d_net_buy_vol"] if is_fallback else row["streak_net_buy_vol"]
            inst_color = "#dc2626" if inst_amt > 0 else ("#2563eb" if inst_amt < 0 else "#64748b")

            frgn_amt = (
                row["frgn_recent_5d_net_buy_eok"] if is_fallback else row["frgn_streak_net_buy_eok"]
            )
            frgn_vol = (
                row["frgn_recent_5d_net_buy_vol"] if is_fallback else row["frgn_streak_net_buy_vol"]
            )
            frgn_color = "#dc2626" if frgn_amt > 0 else ("#2563eb" if frgn_amt < 0 else "#64748b")

            naver_url = f"https://finance.naver.com/item/main.naver?code={row['code']}"
            specialty_txt = row.get("specialty") or ""
            specialty_html = (
                f'<div style="font-size:11px;color:#64748b;font-weight:400;margin-top:2px;">{specialty_txt}</div>'
                if specialty_txt
                else ""
            )

            rows_html.append(
                f"""
                <tr style="background:{bg};">
                  <td style="padding:10px 8px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_rank_html(rank_num)}</td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;white-space:nowrap;">
                    <div>
                      <a href="{naver_url}" style="color:#0f172a;text-decoration:none;">{row['name']}</a>
                      <span style="color:#64748b;font-weight:400;font-size:11px;">({row['code']})</span>
                    </div>
                    {specialty_html}
                  </td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_price(row['current_price'])}</td>
                  <td style="padding:10px 8px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_7d_trend_html(row.get('daily_trend', []), row.get('price_change_7d_pct'))}</td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_target(row['target_price'], row['upside_pct'])}</td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{days_txt}</td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">
                    <div style="font-weight:700;color:{inst_color};">{fmt_eok(inst_amt)}</div>
                    <div style="font-size:11px;color:#64748b;">{fmt_vol(inst_vol)}</div>
                  </td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_frgn_days_html(row['frgn_consecutive_days'])}</td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">
                    <div style="font-weight:700;color:{frgn_color};">{fmt_eok(frgn_amt)}</div>
                    <div style="font-size:11px;color:#64748b;">{fmt_vol(frgn_vol)}</div>
                  </td>
                  <td style="padding:10px 10px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_supply_badge_html(is_double, status_lbl)}</td>
                </tr>
                """
            )

        period_tag = "최근 5일" if is_fallback else "연속기간"
        fallback_note = (
            '<p style="margin:6px 0 10px;font-size:12px;color:#92400e;">'
            "※ 현재 5거래일 이상 연속 순매수 종목이 없어 최근 5거래일 기관 누적 순매수 상위 종목을 함께 안내합니다.</p>"
            if is_fallback
            else ""
        )

        sector_blocks.append(
            f"""
            <div style="margin-bottom:26px;">
              <div style="margin-bottom:8px;">
                <span style="font-size:17px;font-weight:700;color:#0f172a;">■ {sector}</span>
                <span style="display:inline-block;margin-left:8px;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;background:{badge_bg};color:{badge_fg};">{badge_txt}</span>
              </div>
              {fallback_note}
              <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #cbd5e1;font-size:12.5px;">
                <thead>
                  <tr style="background:#1e293b;color:#f8fafc;">
                    <th style="padding:10px 8px;text-align:center;">순위</th>
                    <th style="padding:10px 10px;text-align:left;">종목명(코드)</th>
                    <th style="padding:10px 10px;text-align:right;">현재가</th>
                    <th style="padding:10px 8px;text-align:center;">최근 7일 추세</th>
                    <th style="padding:10px 10px;text-align:right;">목표주가(괴리율%)</th>
                    <th style="padding:10px 10px;text-align:center;">기관 연속</th>
                    <th style="padding:10px 10px;text-align:right;">기관 누적({period_tag})</th>
                    <th style="padding:10px 10px;text-align:center;">외국인 연속</th>
                    <th style="padding:10px 10px;text-align:right;">외국인 누적({period_tag})</th>
                    <th style="padding:10px 10px;text-align:center;">수급 상태</th>
                  </tr>
                </thead>
                <tbody>
                  {''.join(rows_html)}
                </tbody>
              </table>
            </div>
            """
        )

    return f"""<!DOCTYPE html>
<html lang="ko">
<head><meta charset="utf-8"></head>
<body style="margin:0;padding:24px;background:#f1f5f9;font-family:'Malgun Gothic','Apple SD Gothic Neo',sans-serif;color:#0f172a;">
  <div style="max-width:1140px;margin:0 auto;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #e2e8f0;">
    <div style="background:linear-gradient(135deg,#0f172a,#1e3a8a);padding:24px 28px;color:#ffffff;">
      <div style="font-size:12px;letter-spacing:0.06em;color:#93c5fd;font-weight:600;">KOSDAQ INSTITUTIONAL &amp; FOREIGN FLOW REPORT</div>
      <h1 style="margin:6px 0 8px;font-size:22px;line-height:1.3;">코스닥 7대 섹터 기관·외국인 수급 리포트</h1>
      <div style="font-size:12px;color:#93c5fd;margin-bottom:6px;">반도체 · 반도체 기판 · 로봇 · K-뷰티 · K-엔터 · 조선 · 바이오</div>
      <div style="font-size:13px;color:#cbd5e1;">
        기준 거래일: <strong>{trade_date}</strong> &nbsp;|&nbsp;
        기관 5일+ 연속: <strong style="color:#fde047;">총 {total_cnt}종목</strong> &nbsp;|&nbsp;
        기관+외국인 쌍끌이: <strong style="color:#fca5a5;">🔥 {total_double}종목</strong> &nbsp;|&nbsp;
        갱신 시각: {updated_at} KST
      </div>
    </div>

    <div style="padding:24px 28px;">
      <div style="background:#eff6ff;border:1px solid #bfdbfe;border-radius:8px;padding:14px 16px;margin-bottom:24px;font-size:13px;color:#1e3a8a;">
        <strong>📊 고정 대시보드 바로가기 (GitHub Pages):</strong><br>
        <a href="{dashboard_url}" style="color:#1d4ed8;font-weight:700;word-break:break-all;">{dashboard_url}</a>
        <div style="margin-top:8px;">
          <a href="{dashboard_url}" style="display:inline-block;background:#1d4ed8;color:#ffffff;text-decoration:none;font-weight:700;font-size:12px;padding:8px 14px;border-radius:6px;">웹 대시보드 열기 →</a>
        </div>
      </div>

      {''.join(sector_blocks)}

      <div style="margin-top:20px;padding-top:14px;border-top:1px solid #e2e8f0;font-size:12px;color:#64748b;line-height:1.6;">
        • 수급 표기 기준: <span style="color:#dc2626;font-weight:600;">빨간색 = 순매수</span> / <span style="color:#2563eb;font-weight:600;">파란색 = 순매도</span> · 🔥 쌍끌이 = 동일 기간 기관과 외국인이 모두 순매수<br>
        • 최근 7일 추세: 7거래일 주가 변동률(%) 및 과거→최신 7거래일 기관 수급 블록(<span style="color:#dc2626;">■</span> 순매수 / <span style="color:#2563eb;">■</span> 순매도)<br>
        • 데이터 출처: {payload['data_sources']['flow']} / {payload['data_sources']['consensus']}<br>
        • 본 리포트는 투자 참고용 자동 집계 자료이며, 최종 투자 판단의 책임은 본인에게 있습니다.
      </div>
    </div>
  </div>
</body>
</html>"""


def send_gmail_report(payload: dict[str, Any]) -> None:
    # 로컬 실행 시 .env 로드 (GitHub Actions 환경에서는 Secrets로 주입된 환경변수를 우선 사용)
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
    total_cnt = payload["summary"]["total_consecutive_5d"]
    total_double = payload["summary"].get("total_double_buy", 0)
    subject = (
        f"[코스닥 기관·외국인 수급 리포트] {trade_date} | "
        f"5일+ 연속 {total_cnt}종목 (쌍끌이 {total_double}종목)"
    )

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = recipient

    plain_text = (
        f"코스닥 7대 섹터(반도체, 반도체 기판, 로봇, K-뷰티, K-엔터, 조선, 바이오) 기관·외국인 수급 리포트 ({trade_date})\n"
        f"기관 5거래일+ 연속 순매수: 총 {total_cnt}종목 (기관+외국인 쌍끌이 {total_double}종목)\n"
        f"대시보드: {dashboard_url}\n"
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
    parser = argparse.ArgumentParser(description="KOSDAQ 7대 섹터 기관·외국인 수급 추적 및 이메일 발송")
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
