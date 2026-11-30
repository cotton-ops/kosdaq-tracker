"""
코스닥(KOSDAQ) · 코스피(KOSPI) 7대 섹터(반도체, 반도체 기판, 로봇, K-뷰티, K-엔터, 조선, 바이오)
기관·외국인 수급 추적 및 자동 리포트 발송기.

- pykrx(우선 시도) + 네이버 금융 JSON API + Yahoo Finance(.KQ/.KS 컨센서스 보완)를 활용하여
  현재가, 시가총액, 증권사 목표주가(컨센서스), 기관·외국인 연속 순매수 일수, 누적 순매수 금액/수량,
  기관(60거래일 추정)·외국인 보유현황 및 최근 20거래일 추정 평단가·괴리율을 수집합니다.
- 수집 결과를 data.json 및 data.js(file:// 로컬 대시보드 호환용)에 저장합니다.
- 완료 직후 Gmail(SMTP 587)로 코스닥·코스피 7개 섹터 요약 HTML 리포트를 발송합니다.
"""

from __future__ import annotations

import argparse
import datetime
import json
import logging
import os
import re
import smtplib
import sys
import warnings
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError, as_completed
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

# 코스피(KOSPI) 7개 핵심 섹터 대표 종목 유니버스 (종목코드 -> 주력 분야 한 줄 요약 태그, 활성 코스피 상장 검증 완료)
KOSPI_SECTORS: dict[str, list[tuple[str, str]]] = {
    "반도체": [
        ("005930", "메모리·HBM·파운드리 종합반도체"),
        ("000660", "HBM·DDR5 메모리 반도체"),
        ("042700", "HBM TC본더 후공정 장비"),
        ("000990", "8인치 시스템반도체 파운드리"),
        ("195870", "리드프레임·반도체 패키지기판"),
        ("003160", "HBM 번인테스터 검사장비"),
        ("025560", "반도체 테스트 핸들러 장비"),
        ("014680", "반도체 과산화수소·전구체 소재"),
        ("281820", "CMP 슬러리·세정 전공정 장비"),
        ("029460", "반도체 가스공급장치·소재 지주"),
        ("092220", "전력반도체·SiC 소자"),
        ("011930", "반도체 클린룸·FFU 설비"),
        ("489790", "HBM TC본더·AI 비전 솔루션"),
        ("402340", "SK하이닉스 최대주주·반도체 투자"),
        ("002840", "반도체 포토레지스트 핵심원료"),
    ],
    "반도체 기판": [
        ("009150", "FC-BGA 패키지기판·MLCC"),
        ("011070", "FC-BGA·모바일 반도체기판"),
        ("353200", "AI·메모리용 FC-BGA/MLB 기판"),
        ("007810", "FC-BGA·메모리 모듈 PCB"),
        ("007660", "AI 가속기 초고다층 MLB 기판"),
        ("000150", "AI 서버용 동박적층판·전자BG"),
        ("011790", "유리기판 앱솔릭스·동박 소재"),
        ("008060", "대덕전자 지주·반도체 패키지기판"),
        ("336370", "AI 가속기용 하이엔드 동박"),
        ("178920", "FPCB·반도체용 폴리이미드 필름"),
        ("020150", "AI 기판용 초극박 동박"),
    ],
    "로봇": [
        ("454910", "글로벌 협동로봇·로봇 솔루션"),
        ("267250", "HD현대로보틱스 모회사·산업로봇"),
        ("011210", "협동로봇·자율주행 물류로봇 AMR"),
        ("005380", "보스턴다이내믹스·휴머노이드 로봇"),
        ("012330", "로봇 액추에이터·모빌리티 구동부품"),
        ("307950", "스마트팩토리·로봇 관제 SW"),
        ("066570", "클로이·베어로보틱스 서비스로봇"),
        ("204320", "자율주행·주차로봇·액추에이터"),
        ("000490", "자율주행 농업·운반 로봇"),
        ("064350", "다족보행·무인차량·웨어러블 로봇"),
        ("012450", "무인지상로봇·항공우주 구동"),
        ("017370", "로봇 자동화 차체 설비"),
        ("010120", "스마트팩토리·로봇 자동화 제어"),
    ],
    "K-뷰티": [
        ("090430", "글로벌 K-뷰티 럭셔리 브랜드"),
        ("051900", "화장품·생활용품 글로벌 브랜드"),
        ("278470", "메디큐브·홈 뷰티디바이스 글로벌 1위"),
        ("192820", "글로벌 화장품 ODM 1위"),
        ("161890", "선케어·기초 화장품 글로벌 ODM"),
        ("483650", "비건 스킨케어·글로벌 프리미엄 뷰티"),
        ("002790", "아모레퍼시픽 그룹 지주"),
        ("024720", "한국콜마 그룹 지주·뷰티"),
        ("044820", "코스맥스 그룹 지주·건기식"),
        ("018250", "에이지투웨니스·글로벌 뷰티 브랜드"),
        ("003350", "기초·기능성 화장품 OEM/ODM"),
        ("123690", "더샘·화장품 브랜드 유통"),
        ("214420", "글로벌 K-뷰티 색조·기초 브랜드"),
        ("226320", "스킨케어·글로벌 화장품 제조"),
        ("078520", "미샤·어퓨 글로벌 K-뷰티"),
    ],
    "K-엔터": [
        ("352820", "글로벌 K-POP·위버스 팬덤 플랫폼"),
        ("037270", "음반·MD 유통·음악 IP 플랫폼"),
        ("036420", "SLL 드라마 제작·메가박스"),
        ("034120", "지상파 방송·글로벌 OTT 콘텐츠"),
        ("079160", "멀티플렉스·4DX·스크린X"),
        ("012170", "영화·드라마 콘텐츠 제작·투자"),
        ("030000", "글로벌 광고·디지털 콘텐츠"),
        ("214320", "글로벌 마케팅·미디어 콘텐츠"),
        ("053210", "위성방송·ENA 오리지널 콘텐츠"),
        ("035420", "웹툰·치지직·글로벌 콘텐츠 IP"),
        ("035720", "카카오엔터·SM엔터 모회사"),
        ("259960", "글로벌 게임·엔터테인먼트 IP"),
        ("251270", "글로벌 게임·콘텐츠 IP"),
        ("036570", "글로벌 게임·디지털 엔터 IP"),
    ],
    "조선": [
        ("009540", "글로벌 1위 조선 중간지주"),
        ("329180", "친환경 대형선박·특수선·엔진"),
        ("042660", "LNG선·잠수함·해양플랜트·MRO"),
        ("010140", "FLNG·LNG선·친환경 선박"),
        ("071970", "선박용 저속엔진·부품"),
        ("443060", "친환경 선박 개조·AM 솔루션"),
        ("082740", "친환경 선박용 대형엔진"),
        ("077970", "선박·방산용 디젤엔진·전자통신"),
        ("097230", "특수선·함정·친환경 중형선박"),
        ("075580", "선박 데크하우스·LPG 탱크"),
        ("017960", "LNG선 초저온 보냉재 핵심소재"),
        ("085310", "선박용 평형수처리·고압가스용기"),
        ("439260", "중대형 탱커·친환경 선박 건조"),
    ],
    "바이오": [
        ("207940", "글로벌 1위 바이오의약품 CDMO"),
        ("0126Z0", "바이오시밀러·신약개발 지주"),
        ("068270", "항체 바이오시밀러·신약 개발"),
        ("000100", "렉라자 글로벌 폐암신약·제약"),
        ("128940", "비만·MASH GLP-1 혁신신약"),
        ("326030", "뇌전증 신약 세노바메이트·RPT"),
        ("006280", "혈액제제 알리글로·백신 바이오"),
        ("069620", "나보타 톡신·펙수클루 신약"),
        ("185750", "신약 기술수출·전문 의약품"),
        ("302440", "글로벌 백신·CDMO 플랫폼"),
        ("009420", "자가면역 항체신약·안구건조증"),
        ("001060", "표적항암·탈모 신약·수액제"),
        ("003850", "항암제·고혈압 신약 카나브"),
        ("170900", "비만·MASH·면역항암 신약"),
        ("137310", "글로벌 체외진단 의료기기"),
        ("249420", "경구용 GLP-1 비만신약 개발"),
        ("008930", "한미약품 그룹 지주·헬스케어"),
        ("005690", "AI 기판용 레진·mRNA 원료·줄기세포"),
    ],
}

MARKETS: dict[str, dict[str, Any]] = {
    "KOSDAQ": {
        "key": "KOSDAQ",
        "name": "코스닥",
        "label": "코스닥 (KOSDAQ)",
        "short_label": "KOSDAQ",
        "sosok": "1",
        "yf_suffix": ".KQ",
        "sectors": SECTORS,
    },
    "KOSPI": {
        "key": "KOSPI",
        "name": "코스피",
        "label": "코스피 (KOSPI)",
        "short_label": "KOSPI",
        "sosok": "0",
        "yf_suffix": ".KS",
        "sectors": KOSPI_SECTORS,
    },
}
MARKET_ORDER: list[str] = ["KOSDAQ", "KOSPI"]

MIN_CONSECUTIVE_DAYS = 5
MAX_CONSECUTIVE_TOP_N = 10
TREND_DAYS = 7
AVG_PRICE_DAYS = 20
INST_HOLDING_DAYS = 60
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
    """최근 20거래일 중 순매수 거래일의 '순매수 거래대금 총합 ÷ 순매수 거래량 총합'으로 추정 평단가 및 현재가 대비 괴리율(%) 계산."""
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
        round(((avg_price - current_price) / current_price) * 100.0, 2)
        if current_price and current_price > 0
        else None
    )
    return avg_price, gap_pct, len(buy_days)


def check_pykrx_available() -> tuple[bool, bool, str | None]:
    """pykrx KRX 엔드포인트(수급·시총·외국인소진율) 응답 여부를 타임아웃 보호 하에 사전 점검합니다."""

    def _probe() -> tuple[bool, bool, str | None]:
        from pykrx import stock

        today = datetime.datetime.now(KST).date()
        end_str = today.strftime("%Y%m%d")
        start_str = (today - datetime.timedelta(days=14)).strftime("%Y%m%d")
        use_flow = False
        use_cap = False
        last_dt: str | None = None

        # pykrx 내부 로깅 버그(logging.info(args, kwargs)) 노이즈 방지
        logging.disable(logging.CRITICAL)
        try:
            try:
                df_cap = stock.get_market_cap_by_date(start_str, end_str, "058470")
                df_frgn = stock.get_exhaustion_rates_of_foreign_investment_by_date(start_str, end_str, "058470")
                if (
                    df_cap is not None
                    and not df_cap.empty
                    and "시가총액" in df_cap.columns
                    and df_frgn is not None
                    and not df_frgn.empty
                    and "보유수량" in df_frgn.columns
                ):
                    use_cap = True
                    last_dt = df_cap.index[-1].strftime("%Y%m%d")
            except Exception:
                use_cap = False

            try:
                df_val = stock.get_market_trading_value_by_date(start_str, end_str, "058470")
                if df_val is not None and not df_val.empty and "기관합계" in df_val.columns:
                    use_flow = True
                    last_dt = df_val.index[-1].strftime("%Y%m%d")
            except Exception:
                use_flow = False
        finally:
            logging.disable(logging.NOTSET)

        return use_flow, use_cap, last_dt

    executor = ThreadPoolExecutor(max_workers=1)
    fut = executor.submit(_probe)
    try:
        use_flow, use_cap, last_dt = fut.result(timeout=12)
        if use_flow or use_cap:
            logger.info(
                "pykrx KRX 연결 점검 완료 (수급=%s, 시총/외국인=%s, 최근 거래일=%s)",
                use_flow,
                use_cap,
                last_dt,
            )
            return use_flow, use_cap, last_dt
    except FuturesTimeoutError:
        logger.info("pykrx KRX 사전 점검 타임아웃(12초) -> 네이버 금융 API 모드로 전환합니다.")
    except Exception as exc:
        logger.info("pykrx KRX 조회 불가(%s) -> 네이버 금융 API 모드로 전환합니다.", exc)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)

    logger.info("pykrx KRX 응답 없음 -> 네이버 금융 API 모드로 수집합니다.")
    return False, False, None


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
    """pykrx로 최근 60거래일 종가·등락률 및 기관·외국인 순매수 금액/수량 조회 (최신일 우선 정렬)."""
    from pykrx import stock

    end_dt = datetime.datetime.strptime(end_ymd, "%Y%m%d").date()
    start_ymd = (end_dt - datetime.timedelta(days=110)).strftime("%Y%m%d")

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


def fetch_naver_investor_daily(session: requests.Session, code: str, bizdate: str) -> list[dict[str, Any]]:
    """네이버 금융 모바일 JSON API(trend + price)로 최근 60거래일 종가·등락률 및 기관·외국인 순매수 조회."""
    trend_url = f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize={INST_HOLDING_DAYS}&bizdate={bizdate}"
    price_url = f"https://m.stock.naver.com/api/stock/{code}/price?pageSize={INST_HOLDING_DAYS}&page=1"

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


def analyze_stock(
    market: str,
    code: str,
    sector: str,
    specialty: str,
    use_pykrx_flow: bool,
    use_pykrx_cap: bool,
    pykrx_end_ymd: str | None,
    today_ymd: str,
) -> dict[str, Any] | None:
    market_cfg = MARKETS[market]
    expected_sosok = market_cfg["sosok"]
    market_name = market_cfg["name"]
    yf_suffix = market_cfg["yf_suffix"]
    session = requests.Session()
    try:
        # 1. 기본 시세 (네이버 금융 API)
        r_basic = session.get(
            f"https://m.stock.naver.com/api/stock/{code}/basic",
            headers=HEADERS,
            timeout=10,
        )
        if r_basic.status_code != 200:
            logger.warning("[%s/%s] %s 기본 정보 조회 실패 (HTTP %s)", market, sector, code, r_basic.status_code)
            return None
        basic = r_basic.json()
        # 시장 소속 확인 (코스닥: sosok == "1", 코스피: sosok == "0")
        if str(basic.get("sosok", "")) != expected_sosok:
            logger.info(
                "[%s/%s] %s (%s)는 %s 종목이 아니므로 제외합니다.",
                market,
                sector,
                code,
                basic.get("stockName"),
                market_name,
            )
            return None

        name = str(basic.get("stockName", code)).strip()
        current_price = parse_number(basic.get("closePrice"))
        change_pct = parse_float(basic.get("fluctuationsRatio"))
        if current_price is None:
            return None

        # 2. 증권사 목표주가 컨센서스 + 시가총액·외국인 지분율 보조 수집 (네이버 금융 integration)
        target_price: int | None = None
        target_source: str | None = None
        naver_market_cap_eok: float | None = None
        naver_frgn_ratio: float | None = None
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

            for info_item in integ.get("totalInfos") or []:
                info_code = info_item.get("code")
                if info_code == "marketValue":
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

        # 3. 기관·외국인 일별 순매수 내역 (최근 60거래일, pykrx 우선 / 불가 시 네이버 금융 API)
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
            logger.warning("[%s] %s(%s) 기관·외국인 수급 데이터 없음", sector, name, code)
            return None

        # 3-1. 시가총액 & 외국인 보유현황 (pykrx 우선, 불가 시 네이버 금융 API 폴백)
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

        # 3-2. 기관 보유현황 (최근 60거래일 기관 누적 순매수 잔고 추정치 · 현재가 평가)
        recent_60 = flow_records[:INST_HOLDING_DAYS]
        inst_holding_days = len(recent_60)
        inst_60d_net_vol = sum(int(r["inst_vol"]) for r in recent_60)
        inst_holding_eok: float | None = (
            round((inst_60d_net_vol * current_price) / 1e8, 1) if current_price > 0 else None
        )
        inst_holding_ratio: float | None = None
        if inst_holding_eok is not None and market_cap_eok and market_cap_eok > 0:
            inst_holding_ratio = round((inst_holding_eok / market_cap_eok) * 100.0, 2)
        inst_holding_basis = f"최근 {inst_holding_days}거래일 기관 누적 순매수 추정(현재가 평가)"

        # 3-3. 기관·외국인 추정 평단가 (최근 20거래일 순매수 거래일 가중평균) 및 현재가 대비 괴리율(%)
        inst_avg_price_20d, inst_avg_gap_pct, inst_buy_days_20d = calc_20d_avg_price(
            flow_records, "inst_vol", "inst_val_krw", current_price, AVG_PRICE_DAYS
        )
        frgn_avg_price_20d, frgn_avg_gap_pct, frgn_buy_days_20d = calc_20d_avg_price(
            flow_records, "frgn_vol", "frgn_val_krw", current_price, AVG_PRICE_DAYS
        )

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
            "market": market,
            "sector": sector,
            "code": code,
            "name": name,
            "specialty": specialty,
            "current_price": current_price,
            "change_pct": change_pct,
            "market_cap_eok": market_cap_eok,
            "market_cap_source": market_cap_source,
            "listed_shares": listed_shares,
            "inst_holding_eok": inst_holding_eok,
            "inst_holding_ratio": inst_holding_ratio,
            "inst_holding_shares": inst_60d_net_vol,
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
        logger.warning("[%s/%s] %s 처리 중 오류: %s", market, sector, code, exc)
        return None
    finally:
        session.close()


def collect_all_sectors() -> dict[str, Any]:
    now = datetime.datetime.now(KST)
    today_ymd = now.strftime("%Y%m%d")
    use_pykrx_flow, use_pykrx_cap, pykrx_end_ymd = check_pykrx_available()

    tasks: list[tuple[str, str, str, str]] = [
        (market_key, sector, code, specialty)
        for market_key in MARKET_ORDER
        for sector, entries in MARKETS[market_key]["sectors"].items()
        for code, specialty in entries
    ]
    logger.info(
        "총 %d개 시장(KOSDAQ/KOSPI) %d개 종목 매핑 데이터 수집 시작...",
        len(MARKET_ORDER),
        len(tasks),
    )

    by_market_sector: dict[str, dict[str, list[dict[str, Any]]]] = {
        m: {s: [] for s in MARKETS[m]["sectors"]} for m in MARKET_ORDER
    }
    with ThreadPoolExecutor(max_workers=14) as executor:
        future_map = {
            executor.submit(
                analyze_stock,
                market_key,
                code,
                sector,
                specialty,
                use_pykrx_flow,
                use_pykrx_cap,
                pykrx_end_ymd,
                today_ymd,
            ): (market_key, sector, code)
            for market_key, sector, code, specialty in tasks
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if res is not None:
                by_market_sector[res["market"]][res["sector"]].append(res)

    latest_trade_dates: list[str] = []
    markets_payload: dict[str, Any] = {}
    all_unique_tracked: set[str] = set()
    all_unique_streak: set[str] = set()
    all_unique_double: set[str] = set()

    for market_key in MARKET_ORDER:
        m_cfg = MARKETS[market_key]
        sectors_payload: dict[str, Any] = {}
        m_unique_tracked: set[str] = set()
        m_unique_streak: set[str] = set()
        m_unique_double: set[str] = set()

        for sector_name, items in by_market_sector[market_key].items():
            for it in items:
                m_unique_tracked.add(it["code"])
                all_unique_tracked.add(it["code"])
                if it.get("latest_trade_date"):
                    latest_trade_dates.append(it["latest_trade_date"])

            consecutive_5d_raw = [
                it for it in items if it["consecutive_days"] >= MIN_CONSECUTIVE_DAYS
            ]
            consecutive_5d_raw.sort(
                key=lambda x: (x["streak_net_buy_eok"], x["consecutive_days"], x["streak_net_buy_vol"]),
                reverse=True,
            )
            consecutive_5d_total = len(consecutive_5d_raw)
            consecutive_5d = [
                {**it, "rank": idx}
                for idx, it in enumerate(consecutive_5d_raw[:MAX_CONSECUTIVE_TOP_N], start=1)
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
                m_unique_streak.add(it["code"])
                all_unique_streak.add(it["code"])
                if it["is_double_buy_streak"]:
                    m_unique_double.add(it["code"])
                    all_unique_double.add(it["code"])

            sectors_payload[sector_name] = {
                "total_tracked": len(items),
                "consecutive_count": len(consecutive_5d),
                "consecutive_total_count": consecutive_5d_total,
                "max_display_rank": MAX_CONSECUTIVE_TOP_N,
                "double_buy_count": double_buy_cnt,
                "consecutive_stocks": consecutive_5d,
                "top_5d_stocks": top_5d,
            }
            logger.info(
                "[%s] 섹터 [%s]: 추적 %d종목 | 5일+ 연속순매수 상위 %d종목 (전체 %d종목, 쌍끌이 %d종목) | 5일 누적 상위 %d종목",
                market_key,
                sector_name,
                len(items),
                len(consecutive_5d),
                consecutive_5d_total,
                double_buy_cnt,
                len(top_5d),
            )

        markets_payload[market_key] = {
            "key": market_key,
            "name": m_cfg["name"],
            "label": m_cfg["label"],
            "short_label": m_cfg["short_label"],
            "summary": {
                "total_sectors": len(m_cfg["sectors"]),
                "total_tracked": len(m_unique_tracked),
                "total_consecutive_5d": len(m_unique_streak),
                "total_double_buy": len(m_unique_double),
            },
            "sector_order": list(m_cfg["sectors"].keys()),
            "sectors": sectors_payload,
        }

    latest_trade_date = max(latest_trade_dates) if latest_trade_dates else now.strftime("%Y-%m-%d")
    kosdaq_payload = markets_payload["KOSDAQ"]

    return {
        "updated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "latest_trade_date": latest_trade_date,
        "min_consecutive_days": MIN_CONSECUTIVE_DAYS,
        "max_display_rank": MAX_CONSECUTIVE_TOP_N,
        "market_order": list(MARKET_ORDER),
        "data_sources": {
            "flow": "pykrx (KRX)" if use_pykrx_flow else "네이버 금융 투자자별 매매동향 API (추정금액=순매수량×종가)",
            "consensus": "네이버 금융 컨센서스 + Yahoo Finance(.KQ/.KS)",
            "market_cap_foreign": (
                "pykrx (KRX 시가총액·외국인 소진율)"
                if use_pykrx_cap
                else "네이버 금융 (시총·외국인 지분율, pykrx 폴백)"
            ),
            "inst_holding": f"최근 {INST_HOLDING_DAYS}거래일 기관 누적 순매수 잔고 추정치(현재가 평가 · KRX 기관 총보유잔고 비공개 보완)",
            "avg_price": f"최근 {AVG_PRICE_DAYS}거래일 순매수 거래일 가중평균 단가(순매수대금합÷순매수량합)",
        },
        "summary": {
            "total_markets": len(MARKET_ORDER),
            "total_sectors": len(SECTORS),
            "total_tracked": len(all_unique_tracked),
            "total_consecutive_5d": len(all_unique_streak),
            "total_double_buy": len(all_unique_double),
        },
        "markets": markets_payload,
        # 기존 KOSDAQ 전용 호환 필드 유지
        "sector_order": kosdaq_payload["sector_order"],
        "sectors": kosdaq_payload["sectors"],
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

    market_theme = {
        "KOSDAQ": {
            "banner_bg": "linear-gradient(135deg,#1e3a8a,#2563eb)",
            "accent_border": "#3b82f6",
            "tag_bg": "#dbeafe",
            "tag_fg": "#1e40af",
            "table_head": "#1e293b",
            "section_no": "SECTION 1",
        },
        "KOSPI": {
            "banner_bg": "linear-gradient(135deg,#064e3b,#0f766e)",
            "accent_border": "#14b8a6",
            "tag_bg": "#ccfbf1",
            "tag_fg": "#115e59",
            "table_head": "#134e4a",
            "section_no": "SECTION 2",
        },
    }

    market_summary_chips: list[str] = []
    market_sections: list[str] = []

    for m_key in market_order:
        m_data = markets_map[m_key]
        m_label = m_data.get("label", m_key)
        m_sum = m_data.get("summary") or {}
        m_consec_cnt = m_sum.get("total_consecutive_5d", 0)
        m_double_cnt = m_sum.get("total_double_buy", 0)
        m_tracked = m_sum.get("total_tracked", 0)
        theme = market_theme.get(m_key, market_theme["KOSDAQ"])

        market_summary_chips.append(
            f'<span style="display:inline-block;margin-right:10px;margin-top:4px;padding:4px 10px;'
            f'border-radius:999px;background:rgba(255,255,255,0.12);font-size:12px;color:#f8fafc;">'
            f'<strong>{m_label}</strong>: 5일+ <strong style="color:#fde047;">{m_consec_cnt}종목</strong> '
            f'· 🔥 <strong style="color:#fca5a5;">{m_double_cnt}종목</strong></span>'
        )

        sector_blocks: list[str] = []
        for sector in m_data["sector_order"]:
            sec = m_data["sectors"][sector]
            consec = (sec["consecutive_stocks"] or [])[:MAX_CONSECUTIVE_TOP_N]
            top5 = (sec["top_5d_stocks"] or [])[:MAX_CONSECUTIVE_TOP_N]
            db_cnt = sec.get("double_buy_count", 0)
            total_consec = sec.get("consecutive_total_count", len(consec))

            if consec:
                badge_bg = "#dcfce7"
                badge_fg = "#166534"
                if total_consec > len(consec):
                    badge_txt = f"5거래일+ 연속 상위 {len(consec)}위 / 전체 {total_consec}종목 (쌍끌이 {db_cnt}종목)"
                else:
                    badge_txt = f"5거래일+ 연속 순매수 {len(consec)}종목 · TOP {MAX_CONSECUTIVE_TOP_N} (쌍끌이 {db_cnt}종목)"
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
                      <td style="padding:8px 6px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_7d_trend_html(row.get('daily_trend', []), row.get('price_change_7d_pct'))}</td>
                      <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_target(row['target_price'], row['upside_pct'])}</td>
                      <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{days_txt}</td>
                      <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">
                        <div style="font-weight:700;color:{inst_color};">{fmt_eok(inst_amt)}</div>
                        <div style="font-size:10.5px;color:#64748b;">{fmt_vol(inst_vol)}</div>
                      </td>
                      <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{inst_holding_html}</td>
                      <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_frgn_days_html(row['frgn_consecutive_days'])}</td>
                      <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">
                        <div style="font-weight:700;color:{frgn_color};">{fmt_eok(frgn_amt)}</div>
                        <div style="font-size:10.5px;color:#64748b;">{fmt_vol(frgn_vol)}</div>
                      </td>
                      <td style="padding:8px 8px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{frgn_holding_html}</td>
                      <td style="padding:8px 7px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{fmt_supply_badge_html(is_double, status_lbl)}</td>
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
                <div style="margin-bottom:24px;">
                  <div style="margin-bottom:8px;">
                    <span style="display:inline-block;padding:2px 8px;border-radius:6px;font-size:11px;font-weight:700;background:{theme['tag_bg']};color:{theme['tag_fg']};margin-right:6px;">{m_data['name']}</span>
                    <span style="font-size:16px;font-weight:700;color:#0f172a;">■ {sector}</span>
                    <span style="display:inline-block;margin-left:8px;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;background:{badge_bg};color:{badge_fg};">{badge_txt}</span>
                  </div>
                  {fallback_note}
                  <div style="overflow-x:auto;">
                    <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #cbd5e1;font-size:11.5px;">
                      <thead>
                        <tr style="background:{theme['table_head']};color:#f8fafc;">
                          <th style="padding:9px 6px;text-align:center;white-space:nowrap;">순위</th>
                          <th style="padding:9px 8px;text-align:left;white-space:nowrap;">종목명(코드)</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">현재가</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">시총</th>
                          <th style="padding:9px 6px;text-align:center;white-space:nowrap;">최근 7일 추세</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">목표주가(괴리율)</th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">기관 연속</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">기관 누적({period_tag})</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">기관 보유<br><span style="font-weight:400;font-size:10px;color:#cbd5e1;">60일추정·20일평단</span></th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">외국인 연속</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">외국인 누적({period_tag})</th>
                          <th style="padding:9px 8px;text-align:right;white-space:nowrap;">외국인 보유<br><span style="font-weight:400;font-size:10px;color:#cbd5e1;">금액·비율·20일평단</span></th>
                          <th style="padding:9px 7px;text-align:center;white-space:nowrap;">수급 상태</th>
                        </tr>
                      </thead>
                      <tbody>
                        {''.join(rows_html)}
                      </tbody>
                    </table>
                  </div>
                </div>
                """
            )

        market_sections.append(
            f"""
            <div style="margin-bottom:34px;border:1px solid #cbd5e1;border-top:4px solid {theme['accent_border']};border-radius:10px;overflow:hidden;">
              <div style="background:{theme['banner_bg']};padding:14px 18px;color:#ffffff;">
                <div style="font-size:11px;font-weight:700;letter-spacing:0.08em;color:#cbd5e1;">{theme['section_no']} · {m_key}</div>
                <div style="font-size:19px;font-weight:800;margin-top:2px;">{m_label} 7대 섹터 기관·외국인 수급 순위표</div>
                <div style="font-size:12.5px;color:#e2e8f0;margin-top:4px;">
                  추적 {m_tracked}종목 &nbsp;|&nbsp;
                  기관 5일+ 연속: <strong style="color:#fde047;">{m_consec_cnt}종목</strong> &nbsp;|&nbsp;
                  기관+외국인 쌍끌이: <strong style="color:#fca5a5;">🔥 {m_double_cnt}종목</strong>
                </div>
              </div>
              <div style="padding:18px 18px 4px;background:#ffffff;">
                {''.join(sector_blocks)}
              </div>
            </div>
            """
        )

    return f"""<!DOCTYPE html>
<html lang="ko">
<head><meta charset="utf-8"></head>
<body style="margin:0;padding:20px;background:#f1f5f9;font-family:'Malgun Gothic','Apple SD Gothic Neo',sans-serif;color:#0f172a;">
  <div style="max-width:1380px;margin:0 auto;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #e2e8f0;">
    <div style="background:linear-gradient(135deg,#0f172a,#1e3a8a);padding:24px 28px;color:#ffffff;">
      <div style="font-size:12px;letter-spacing:0.06em;color:#93c5fd;font-weight:600;">KOSDAQ &amp; KOSPI INSTITUTIONAL &amp; FOREIGN FLOW REPORT</div>
      <h1 style="margin:6px 0 8px;font-size:22px;line-height:1.3;">코스닥 · 코스피 7대 섹터 기관·외국인 수급 리포트</h1>
      <div style="font-size:12px;color:#93c5fd;margin-bottom:8px;">반도체 · 반도체 기판 · 로봇 · K-뷰티 · K-엔터 · 조선 · 바이오</div>
      <div style="font-size:13px;color:#cbd5e1;">
        기준 거래일: <strong>{trade_date}</strong> &nbsp;|&nbsp;
        전체 기관 5일+ 연속: <strong style="color:#fde047;">총 {total_cnt}종목</strong> &nbsp;|&nbsp;
        전체 쌍끌이: <strong style="color:#fca5a5;">🔥 {total_double}종목</strong> &nbsp;|&nbsp;
        갱신 시각: {updated_at} KST
      </div>
      <div style="margin-top:8px;">
        {''.join(market_summary_chips)}
      </div>
    </div>

    <div style="padding:22px 24px;">
      <div style="background:#eff6ff;border:1px solid #bfdbfe;border-radius:8px;padding:14px 16px;margin-bottom:24px;font-size:13px;color:#1e3a8a;">
        <strong>📊 고정 대시보드 바로가기 (코스닥 · 코스피 전환 탭 지원):</strong><br>
        <a href="{dashboard_url}" style="color:#1d4ed8;font-weight:700;word-break:break-all;">{dashboard_url}</a>
        <div style="margin-top:8px;">
          <a href="{dashboard_url}" style="display:inline-block;background:#1d4ed8;color:#ffffff;text-decoration:none;font-weight:700;font-size:12px;padding:8px 14px;border-radius:6px;">웹 대시보드 열기 →</a>
        </div>
      </div>

      {''.join(market_sections)}

      <div style="margin-top:20px;padding-top:14px;border-top:1px solid #e2e8f0;font-size:11.5px;color:#64748b;line-height:1.65;">
        • 수급 표기 기준: <span style="color:#dc2626;font-weight:600;">빨간색 = 순매수</span> / <span style="color:#2563eb;font-weight:600;">파란색 = 순매도</span> · 🔥 쌍끌이 = 동일 기간 기관과 외국인이 모두 순매수<br>
        • 기관 보유(60일추정): KRX는 기관 총보유잔고를 비공개하므로 <strong>최근 {INST_HOLDING_DAYS}거래일 기관 누적 순매수 수량 × 현재가</strong> 추정 잔고(시총 대비 %)를 표기합니다. 음수(-)는 60거래일 누적 순매도 우위를 의미합니다.<br>
        • 외국인 보유: 최신 거래일 외국인 보유수량 × 현재가 평가금액(억 원) 및 외국인 지분율(%) 기준입니다.<br>
        • 20일 추정 평단가: 최근 {AVG_PRICE_DAYS}거래일 중 순매수 거래일의 <strong>순매수 거래대금 총합 ÷ 순매수 거래량 총합</strong>이며, 괄호(%)는 현재가 대비 괴리율((평단가−현재가)÷현재가×100)입니다.<br>
        • 최근 7일 추세: 7거래일 주가 변동률(%) 및 과거→최신 7거래일 기관 수급 블록(<span style="color:#dc2626;">■</span> 순매수 / <span style="color:#2563eb;">■</span> 순매도)<br>
        • 데이터 출처: {payload['data_sources']['flow']} / {payload['data_sources']['market_cap_foreign']} / {payload['data_sources']['consensus']}<br>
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
    markets_map = payload.get("markets") or {}
    kq_sum = (markets_map.get("KOSDAQ") or {}).get("summary") or payload["summary"]
    ks_sum = (markets_map.get("KOSPI") or {}).get("summary") or {}
    kq_cnt = kq_sum.get("total_consecutive_5d", 0)
    kq_db = kq_sum.get("total_double_buy", 0)
    ks_cnt = ks_sum.get("total_consecutive_5d", 0)
    ks_db = ks_sum.get("total_double_buy", 0)

    subject = (
        f"[코스닥·코스피 수급 리포트] {trade_date} | "
        f"코스닥 {kq_cnt}종목(🔥{kq_db}) · 코스피 {ks_cnt}종목(🔥{ks_db})"
    )

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = recipient

    plain_text = (
        f"코스닥·코스피 7대 섹터(반도체, 반도체 기판, 로봇, K-뷰티, K-엔터, 조선, 바이오) 기관·외국인 수급 리포트 ({trade_date})\n"
        f"- 코스닥(KOSDAQ): 기관 5거래일+ 연속 {kq_cnt}종목 (쌍끌이 {kq_db}종목)\n"
        f"- 코스피(KOSPI): 기관 5거래일+ 연속 {ks_cnt}종목 (쌍끌이 {ks_db}종목)\n"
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
    parser = argparse.ArgumentParser(description="코스닥·코스피 7대 섹터 기관·외국인 수급 추적 및 이메일 발송")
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
