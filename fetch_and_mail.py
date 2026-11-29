"""
KOSDAQ 4대 섹터(반도체, 로봇, K-뷰티, K-엔터) 기관 연속 순매수 추적 및 자동 리포트 발송기.

- pykrx(우선 시도) + 네이버 금융 JSON API + Yahoo Finance(컨센서스 보완)를 활용하여
  현재가, 증권사 목표주가(컨센서스), 기관 연속 순매수 일수, 누적 순매수 금액(억 원) 및 수량(주)을 수집합니다.
- 수집 결과를 data.json 및 data.js(file:// 로컬 대시보드 호환용)에 저장합니다.
- 완료 직후 Gmail(SMTP 587)로 4개 섹터 요약 HTML 리포트를 발송합니다.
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

# 코스닥 4개 핵심 섹터 대표 종목 유니버스 (활성 코스닥 상장 검증 완료)
SECTORS: dict[str, list[str]] = {
    "반도체": [
        "058470",  # 리노공업
        "403870",  # HPSP
        "039030",  # 이오테크닉스
        "240810",  # 원익IPS
        "036930",  # 주성엔지니어링
        "005290",  # 동진쎄미켐
        "357780",  # 솔브레인
        "067310",  # 하나마이크론
        "089030",  # 테크윙
        "084370",  # 유진테크
        "140860",  # 파크시스템스
        "031980",  # 피에스케이홀딩스
        "064760",  # 티씨케이
        "080220",  # 제주반도체
        "095340",  # ISC
        "074600",  # 원익QnC
        "039440",  # 에스티아이
        "399720",  # 가온칩스
        "094360",  # 칩스앤미디어
        "110990",  # 디아이티
        "319660",  # 피에스케이
        "089980",  # 상아프론테크
        "232140",  # 와이씨
        "166090",  # 하나머티리얼즈
        "036830",  # 솔브레인홀딩스
    ],
    "로봇": [
        "277810",  # 레인보우로보틱스
        "108490",  # 로보티즈
        "058610",  # 에스피지
        "160190",  # 하이젠알앤엠
        "348340",  # 뉴로메카
        "388720",  # 유일로보틱스
        "056080",  # 유진로봇
        "117730",  # 티로보틱스
        "389500",  # 에스비비테크
        "140670",  # 알에스오토메이션
        "466100",  # 클로봇
        "090360",  # 로보스타
        "090710",  # 휴림로봇
        "455900",  # 엔젤로보틱스
        "098460",  # 고영
        "437730",  # 삼현
        "270660",  # 에브리봇
        "391710",  # 코닉오토메이션
    ],
    "K-뷰티": [
        "214150",  # 클래시스
        "257720",  # 실리콘투
        "214450",  # 파마리서치
        "145020",  # 휴젤
        "018290",  # 브이티
        "439090",  # 마녀공장
        "352480",  # 씨앤씨인터내셔널
        "251970",  # 펌텍코리아
        "114840",  # 아이패밀리에스씨
        "027050",  # 코리아나
        "237880",  # 클리오
        "336570",  # 원텍
        "200670",  # 휴메딕스
        "950140",  # 잉글우드랩
        "086710",  # 선진뷰티사이언스
        "451250",  # 삐아
        "241710",  # 코스메카코리아
        "092730",  # 네오팜
        "123330",  # 제닉
        "460870",  # 에스엠씨지
    ],
    "K-엔터": [
        "035900",  # JYP Ent.
        "041510",  # 에스엠
        "122870",  # 와이지엔터테인먼트
        "376300",  # 디어유
        "253450",  # 스튜디오드래곤
        "035760",  # CJ ENM
        "182360",  # 큐브엔터
        "173940",  # 에프엔씨엔터
        "361570",  # 알비더블유
        "473980",  # 노머스
        "032800",  # 판타지오
        "206560",  # 덱스터
        "086980",  # 쇼박스
        "160550",  # NEW
        "241840",  # 에이스토리
        "068050",  # 팬엔터테인먼트
        "054780",  # 키이스트
        "321820",  # 아티스트컴퍼니
    ],
}

MIN_CONSECUTIVE_DAYS = 5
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


def fetch_pykrx_inst_daily(code: str, end_ymd: str) -> list[dict[str, Any]]:
    """pykrx로 최근 약 20거래일 기관 순매수 금액/수량 조회 (최신일 우선 정렬)."""
    from pykrx import stock

    end_dt = datetime.datetime.strptime(end_ymd, "%Y%m%d").date()
    start_ymd = (end_dt - datetime.timedelta(days=45)).strftime("%Y%m%d")

    df_val = stock.get_market_trading_value_by_date(start_ymd, end_ymd, code)
    df_vol = stock.get_market_trading_volume_by_date(start_ymd, end_ymd, code)
    if df_val is None or df_val.empty or df_vol is None or df_vol.empty:
        return []
    if "기관합계" not in df_val.columns or "기관합계" not in df_vol.columns:
        return []

    records: list[dict[str, Any]] = []
    for dt_idx in sorted(df_val.index, reverse=True)[:25]:
        ymd = dt_idx.strftime("%Y-%m-%d")
        val_krw = int(df_val.loc[dt_idx, "기관합계"])
        vol = int(df_vol.loc[dt_idx, "기관합계"]) if dt_idx in df_vol.index else 0
        records.append(
            {
                "date": ymd,
                "inst_vol": vol,
                "inst_val_krw": val_krw,
            }
        )
    return records


def fetch_naver_inst_daily(session: requests.Session, code: str, bizdate: str) -> list[dict[str, Any]]:
    """네이버 금융 모바일 JSON API(trend + price)로 최근 25거래일 기관 순매수 수량·추정금액 조회."""
    trend_url = f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=25&bizdate={bizdate}"
    price_url = f"https://m.stock.naver.com/api/stock/{code}/price?pageSize=25&page=1"

    r_trend = session.get(trend_url, headers=HEADERS, timeout=10)
    if r_trend.status_code != 200:
        return []
    trend_list = r_trend.json()
    if not isinstance(trend_list, list) or not trend_list:
        return []

    price_map: dict[str, int] = {}
    r_price = session.get(price_url, headers=HEADERS, timeout=10)
    if r_price.status_code == 200:
        for row in r_price.json():
            dt_raw = str(row.get("localTradedAt", "")).replace("-", "")
            cp = parse_number(row.get("closePrice"))
            if dt_raw and cp is not None:
                price_map[dt_raw] = cp

    records: list[dict[str, Any]] = []
    for item in trend_list:
        ymd_compact = str(item.get("bizdate", "")).strip()
        if len(ymd_compact) != 8:
            continue
        inst_vol = parse_number(item.get("organPureBuyQuant"))
        if inst_vol is None:
            continue
        cp = parse_number(item.get("closePrice"))
        if cp is None:
            cp = price_map.get(ymd_compact)
        val_krw = inst_vol * cp if cp is not None else 0
        formatted_date = f"{ymd_compact[:4]}-{ymd_compact[4:6]}-{ymd_compact[6:8]}"
        records.append(
            {
                "date": formatted_date,
                "inst_vol": inst_vol,
                "inst_val_krw": val_krw,
                "close_price": cp,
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

        # 3. 기관 일별 순매수 내역 (pykrx 우선, 불가 시 네이버 금융 API)
        inst_records: list[dict[str, Any]] = []
        flow_source = "naver"
        if use_pykrx and pykrx_end_ymd:
            try:
                inst_records = fetch_pykrx_inst_daily(code, pykrx_end_ymd)
                if inst_records:
                    flow_source = "pykrx"
            except Exception:
                inst_records = []

        if not inst_records:
            inst_records = fetch_naver_inst_daily(session, code, today_ymd)
            flow_source = "naver"

        if not inst_records:
            logger.warning("[%s] %s(%s) 기관 수급 데이터 없음", sector, name, code)
            return None

        # 4. 기관 연속 순매수 일수 및 해당 기간 누적 순매수 계산
        consecutive_days = 0
        streak_vol = 0
        streak_val_krw = 0
        for rec in inst_records:
            if rec["inst_vol"] > 0:
                consecutive_days += 1
                streak_vol += rec["inst_vol"]
                streak_val_krw += rec["inst_val_krw"]
            else:
                break

        # 5. 최근 5거래일 누적 순매수 계산 (대체/상위 종목 뷰용)
        recent_5 = inst_records[:5]
        recent_5d_vol = sum(r["inst_vol"] for r in recent_5)
        recent_5d_val_krw = sum(r["inst_val_krw"] for r in recent_5)

        latest_trade_date = inst_records[0]["date"]

        return {
            "sector": sector,
            "code": code,
            "name": name,
            "current_price": current_price,
            "change_pct": change_pct,
            "target_price": target_price,
            "upside_pct": upside_pct,
            "target_source": target_source,
            "consecutive_days": consecutive_days,
            "streak_net_buy_eok": round(streak_val_krw / 1e8, 2),
            "streak_net_buy_vol": streak_vol,
            "recent_5d_net_buy_eok": round(recent_5d_val_krw / 1e8, 2),
            "recent_5d_net_buy_vol": recent_5d_vol,
            "latest_trade_date": latest_trade_date,
            "flow_source": flow_source,
            "recent_5d_daily": [
                {
                    "date": r["date"],
                    "vol": r["inst_vol"],
                    "val_eok": round(r["inst_val_krw"] / 1e8, 2),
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

    tasks: list[tuple[str, str]] = [
        (sector, code) for sector, codes in SECTORS.items() for code in codes
    ]
    logger.info("총 %d개 코스닥 종목 데이터 수집 시작...", len(tasks))

    by_sector: dict[str, list[dict[str, Any]]] = {s: [] for s in SECTORS}
    with ThreadPoolExecutor(max_workers=8) as executor:
        future_map = {
            executor.submit(analyze_stock, code, sector, use_pykrx, pykrx_end_ymd, today_ymd): (
                sector,
                code,
            )
            for sector, code in tasks
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if res is not None:
                by_sector[res["sector"]].append(res)

    latest_trade_dates: list[str] = []
    sectors_payload: dict[str, Any] = {}
    total_streak_count = 0

    for sector_name, items in by_sector.items():
        for it in items:
            if it.get("latest_trade_date"):
                latest_trade_dates.append(it["latest_trade_date"])

        consecutive_5d = [
            it for it in items if it["consecutive_days"] >= MIN_CONSECUTIVE_DAYS
        ]
        consecutive_5d.sort(
            key=lambda x: (x["consecutive_days"], x["streak_net_buy_eok"]),
            reverse=True,
        )

        # 최근 5거래일 누적 순매수 상위 종목 (연속 순매수 종목이 없거나 참고용)
        positive_5d = [it for it in items if it["recent_5d_net_buy_eok"] > 0]
        positive_5d.sort(key=lambda x: x["recent_5d_net_buy_eok"], reverse=True)
        top_5d = positive_5d[:FALLBACK_TOP_N]
        if not top_5d:
            top_5d = sorted(items, key=lambda x: x["recent_5d_net_buy_eok"], reverse=True)[
                :FALLBACK_TOP_N
            ]

        total_streak_count += len(consecutive_5d)
        sectors_payload[sector_name] = {
            "total_tracked": len(items),
            "consecutive_count": len(consecutive_5d),
            "consecutive_stocks": consecutive_5d,
            "top_5d_stocks": top_5d,
        }
        logger.info(
            "섹터 [%s]: 추적 %d종목 | 5일+ 연속순매수 %d종목 | 5일 누적 상위 %d종목",
            sector_name,
            len(items),
            len(consecutive_5d),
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
            "total_tracked": sum(v["total_tracked"] for v in sectors_payload.values()),
            "total_consecutive_5d": total_streak_count,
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


def build_email_html(payload: dict[str, Any], dashboard_url: str) -> str:
    updated_at = payload["updated_at"]
    trade_date = payload["latest_trade_date"]
    total_cnt = payload["summary"]["total_consecutive_5d"]

    sector_blocks: list[str] = []
    for sector in payload["sector_order"]:
        sec = payload["sectors"][sector]
        consec = sec["consecutive_stocks"]
        top5 = sec["top_5d_stocks"]

        if consec:
            badge_bg = "#dcfce7"
            badge_fg = "#166534"
            badge_txt = f"5거래일+ 연속 순매수 {len(consec)}종목"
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
            bg = "#ffffff" if idx % 2 == 0 else "#f8fafc"
            days_txt = (
                f'<strong style="color:#dc2626;">{row["consecutive_days"]}일 연속</strong>'
                if row["consecutive_days"] >= 5
                else f'{row["consecutive_days"]}일'
            )
            amt = row["recent_5d_net_buy_eok"] if is_fallback else row["streak_net_buy_eok"]
            vol = row["recent_5d_net_buy_vol"] if is_fallback else row["streak_net_buy_vol"]
            amt_color = "#dc2626" if amt > 0 else "#2563eb"
            naver_url = f"https://finance.naver.com/item/main.naver?code={row['code']}"

            rows_html.append(
                f"""
                <tr style="background:{bg};">
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;font-weight:600;color:#0f172a;">
                    <a href="{naver_url}" style="color:#0f172a;text-decoration:none;">{row['name']}</a>
                    <span style="color:#64748b;font-weight:400;font-size:12px;">({row['code']})</span>
                  </td>
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_price(row['current_price'])}</td>
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:right;white-space:nowrap;">{fmt_target(row['target_price'], row['upside_pct'])}</td>
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:center;white-space:nowrap;">{days_txt}</td>
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:600;color:{amt_color};white-space:nowrap;">{fmt_eok(amt)}</td>
                  <td style="padding:10px 12px;border-bottom:1px solid #e2e8f0;text-align:right;color:#334155;white-space:nowrap;">{fmt_vol(vol)}</td>
                </tr>
                """
            )

        period_col_label = "최근 5일 누적 순매수 금액" if is_fallback else "연속기간 누적 순매수 금액"
        vol_col_label = "최근 5일 누적 수량" if is_fallback else "연속기간 누적 수량"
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
              <table width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #cbd5e1;font-size:13px;">
                <thead>
                  <tr style="background:#1e293b;color:#f8fafc;">
                    <th style="padding:10px 12px;text-align:left;">종목명(코드)</th>
                    <th style="padding:10px 12px;text-align:right;">현재가</th>
                    <th style="padding:10px 12px;text-align:right;">목표주가(괴리율%)</th>
                    <th style="padding:10px 12px;text-align:center;">기관 연속 매수</th>
                    <th style="padding:10px 12px;text-align:right;">{period_col_label}</th>
                    <th style="padding:10px 12px;text-align:right;">{vol_col_label}</th>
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
  <div style="max-width:860px;margin:0 auto;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #e2e8f0;">
    <div style="background:linear-gradient(135deg,#0f172a,#1e3a8a);padding:24px 28px;color:#ffffff;">
      <div style="font-size:12px;letter-spacing:0.06em;color:#93c5fd;font-weight:600;">KOSDAQ INSTITUTIONAL FLOW REPORT</div>
      <h1 style="margin:6px 0 8px;font-size:22px;line-height:1.3;">코스닥 4대 섹터 기관 연속 순매수 리포트</h1>
      <div style="font-size:13px;color:#cbd5e1;">
        기준 거래일: <strong>{trade_date}</strong> &nbsp;|&nbsp;
        5거래일+ 연속 순매수: <strong style="color:#fde047;">총 {total_cnt}종목</strong> &nbsp;|&nbsp;
        갱신 시각: {updated_at}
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
    subject = f"[코스닥 기관 수급 리포트] {trade_date} | 5일+ 연속순매수 {total_cnt}종목"

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = recipient

    plain_text = (
        f"코스닥 4대 섹터(반도체, 로봇, K-뷰티, K-엔터) 기관 연속 순매수 리포트 ({trade_date})\n"
        f"5거래일+ 연속 순매수 종목 수: 총 {total_cnt}종목\n"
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
    parser = argparse.ArgumentParser(description="KOSDAQ 4대 섹터 기관 연속 순매수 추적 및 이메일 발송")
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
