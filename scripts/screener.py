"""
Stock Screener – SMI Tygodniowy
Jeden przebieg generuje dwa raporty:

  results/screener.html   – Screener główny (Strong BUY + Turning Up)
                            Filtry: Cap>200M | Vol>300K | EPS>0 | QR≥1.0 | Discount≥30%
                                    ROIC>15% | Debt/Equity<1 | Gross Margin>30%

  results/index_all.html  – Full Scan (Strong BUY + BUY + Turning Up)
                            Filtry: tylko Cap>200M | Vol>300K

Dane pobierane są raz – ticker list + tygodniowe OHLC + fundamenty.
SMI(10,3,3) – port Pine Script "SMI Signal Strategy"

CHANGELOG:
  FIX 1 – _w_find_spring: okno ar_pos+61 zamiast sc_pos+61 (sc < ar zawsze)
  FIX 2 – filter_main: None przepuszcza, tylko zła wartość odrzuca (oryginalna logika)
  FIX 3 – RS 12M: wzór (1+sr)/(1+ir) zamiast sr/(1+ir)
  FIX 4 – calc_tech_score: ważona punktacja SCORE_WEIGHTS, kara wyk_dist=-3
  FIX 5 – cache fundamentów 24h (katalog .cache/fundamentals/)
  FIX 6 – filtr EPS: eps <= 0 zamiast eps < 0 (break-even nie liczy się jako zysk)
  OPT 1 – pobieranie list tickerów równolegle (4 wątki HTTP jednocześnie)
  OPT 2 – market_direction i phase1_weekly_signals nakładają się w czasie
  OPT 3 – bulk_download: batche 200 (było 100) + równoległe batche (4 wątki)
  OPT 4 – Wyckoff liczony tylko dla spółek z sygnałem SMI (~12% universum)
  OPT 5 – fundamenty 30 wątków (było 20), zapis JSON/CSV/HTML/TV równolegle
  D1 LEAD – pomiar wyprzedzenia SMI dziennego vs tygodniowego + sekcja Early Signal
  MTF SCORE – Multi-TimeFrame Score 0-5 łączący D1+W1+Monthly (tylko finalna lista)
  MONTHLY RISK – ostrzeżenie gdy SMI miesięczny przeczy sygnałowi W1 (Faza 3)
  TV LIST #2   – MTF score i Monthly Risk w komentarzu każdej linii watchlisty
  SORT #4      – sortowanie main_results po Fazie 3: tech_score*2 + mtf_score
  EPS GROWTH #6– calc_tech_score: +1 za EPS QoQ >= +15% (akceleracja zysku)
  OPT 6        – prefiltr płynności na danych W1 przed D1/fundamentami (mniej zapytań do Yahoo)
  NEG CACHE    – odrzucenia Cap/Vol zapamiętywane w cache (bez 4 retry co run)
  SORT RAW     – sortowanie po surowym tech_score (bez klipu 12 = mniej remisów)
  STOP LOSS    – sugerowany SL z ATR(14) W1 / dołka 4 tyg. + ryzyko % (karty, JSON/CSV, TV)
  CLOSED BAR   – opcja USE_CLOSED_WEEKLY_BAR (sygnał tylko z zamkniętej świecy W1)
  TV FIX       – OMXSTO zamiast OM, klasy akcji (VOLV_B, BT.A, BRK.B)
  EU LIST      – usunięte martwe tickery i duplikaty, log tickerów EU bez danych
  HTML         – escaping nazw spółek i sektorów; licznik błędów w Fazie 1
  EARLY D1 FIX – Early liczony dla spółek BEZ sygnału W1 (SMI W1 tuż pod EMA + świeży cross D1);
                 osobna lista results_early.* i tv_early.txt
  RS LOCAL     – RS 12M względem indeksu kraju w walucie lokalnej, okno dat wyrównane (asof)
  PRICE W1     – cena i 52W High/Discount z dzisiejszych danych W1 zamiast 24h cache
  EARNINGS     – data najbliższych wyników + ostrzeżenie <= 14 dni (karty, JSON, TV)
  VOL PRORATA  – vol_confirm rzutowany na pełny tydzień, gdy świeca W1 niezamknięta
  CLOSED BAR   – USE_CLOSED_WEEKLY_BAR = False (domyślnie jak dotąd; True = sygnał tylko z zamkniętej świecy)
  SEC EDGAR    – fundamenty spółek z USA z oficjalnego API SEC (XBRL) zamiast Yahoo; nazwa/sektor/kraj
                 z SEC submissions (SIC -> sektory jak w Yahoo); kapitalizacja = akcje z SEC x cena W1.
                 Automatyczny powrót do Yahoo per spółka (brak CIK, IFRS, brak danych) i bezpiecznik
                 wyłączający SEC przy awarii. Osobny cache (.cache/fundamentals_sec, .cache/sec_profile).
                 Nowe pole fund_source ("SEC"/"Yahoo") na końcu rekordu. USE_SEC_EDGAR=False = jak dotąd.
                 Wymaga env SEC_USER_AGENT z e-mailem (bez niego SEC odpowie 403 -> całość z Yahoo).
  SEC ADR      – spółki zagraniczne (20-F/40-F): taksonomia ifrs-full i us-gaap w walucie innej niż USD
                 (ARS, IDR, CNY...). EPS TTM = ostatni rok obrotowy, EPS YoY rok do roku; kapitalizacja
                 z Yahoo fast_info (ADR != akcja zwykła). Nowe pola fin_currency, fin_report na końcu
                 rekordu; meta.fund_sec_foreign. Wpisy cache "brak w SEC" ze starszego parsera ponawiane raz.
                 Wyniki dla spółek krajowych (10-K/10-Q w USD) bez zmian.
  FUND ?       – badge na kartach/w tabeli i "| FUND?" w liście TV, gdy spółka nie ma ŻADNYCH danych
                 fundamentalnych (przeszła tylko na warunkach technicznych). Lista główna bez zmian.
"""

import yfinance as yf
import pandas as pd
import numpy as np
import requests
import json
import math
import re
import html as _html
import os
import random
import time
from datetime import datetime
from pathlib import Path
from io import StringIO
from concurrent.futures import ThreadPoolExecutor, as_completed

# ══════════════════════════════════════════════════════════════
#  KONFIGURACJA
# ══════════════════════════════════════════════════════════════
MIN_MARKET_CAP   = 200_000_000
MIN_VOLUME       = 300_000

MIN_QUICK        = 1.0
MIN_DISCOUNT_52W = 0.30
MIN_ROIC         = 0.15
MAX_DEBT_EQUITY  = 1.0
MIN_GROSS_MARGIN = 0.30

MAX_PRICE        = 150.0
VOL_CONFIRM_MULT = 1.4
RS_MIN_OUTPERFORM= 1.10
MARKET_DIRECTION_USA = "SPY"
MARKET_DIRECTION_EU  = "VGK"
MARKET_SMA_WEEKS     = 50

FUNDAMENTALS_WORKERS = 20   # 30 powodowało HTTP 429 z IP runnerów GitHuba, 12 wydłużało run do ~19 min
DOWNLOAD_BATCH_SIZE  = 200   # OPT 3: większe batche = mniej round-tripów HTTP
DOWNLOAD_WORKERS     = 2     # było 4 – mniej równoległych zapytań do Yahoo

# Retry z rosnącym odstępem (5s, 10s, 20s + losowy jitter) przy limitach Yahoo (HTTP 429)
RETRY_ATTEMPTS       = 4
RETRY_BASE_SLEEP_S   = 5
OUTPUT_DIR           = "results"
SMI_LEN_K, SMI_LEN_D, SMI_LEN_EMA = 10, 3, 3

# FIX 5 – cache fundamentów
CACHE_DIR      = Path(".cache/fundamentals")
CACHE_TTL_H    = 96   # godziny ważności cache fundamentów (pt->pn = 72h; cache przechodzi między runami przez actions/cache)
EARNINGS_TTL_H = 48   # data wyników zmienia się częściej niż fundamenty
# RETRY PASS – po głównym przebiegu fundamentów tickery z błędem/niekompletnymi danymi (Yahoo 401 "Invalid Crumb"
# przy dużej współbieżności) pobieramy ponownie małą liczbą wątków. Test 2026-11-17: 36/36 odzyskanych przy 1-3 wątkach.
FUNDAMENTALS_RETRY_WORKERS = 3
# FAIL FAST – w głównym przebiegu (20 wątków) Yahoo odrzuca `info` błędem 401, a ponawianie z backoffem 5/10/20s
# przy takiej współbieżności nic nie daje (test 2026-11-17: ~16 min zmarnowane). Główny przebieg robi 1 próbę `info`,
# a RETRY PASS (3 wątki) ponawia pełnym backoffem. Ustaw False, żeby wrócić do ponawiania w głównym przebiegu.
FUNDAMENTALS_FAIL_FAST = True
# RETRY PASS: spółki, którym Yahoo odmawia `info` także przy 3 wątkach (test 2026-11-17: 0/25 odzyskanych, 6 min na pełnym
# backoffie), dostają tylko 2 próby – po dłuższym oczekiwaniu i tak nie odpowiadają.
FUNDAMENTALS_RETRY_INFO_ATTEMPTS = 2
FUNDAMENTALS_RETRY_PAUSE_S = 10
# BEZPIECZNIK RETRY PASS: gdy Yahoo blokuje wszystko (HTTP 429 przy pobieraniu crumb, 401 dla każdego tickera), retry pass
# odzyskuje 0 rekordów, a trwa długo (19.11.2026: 0/292 w 11,5 min). Jeśli po tylu przetworzonych tickerach nie odzyskano
# ani jednego, pozostałe pomijamy. Zdrowy dzień: odzyskiwane jest ~80% (17.11: 136/168), więc 0 z 20 praktycznie się nie zdarza.
# 0 = bezpiecznik wyłączony.
FUNDAMENTALS_RETRY_BREAKER_MIN = 20

# OPT 6 – wstępny filtr płynności na danych W1 (przed Wyckoffem, D1 i fundamentami).
# Średni wolumen tygodniowy / 5 ≈ średni wolumen dzienny. Margines 0.7 zostawia zapas,
# bo fast_info liczy średnią 3M, a my 13 tygodni – ostateczny próg i tak sprawdza Faza 2.
PREFILTER_VOL_WEEKS  = 13
PREFILTER_VOL_MARGIN = 0.7

# NEG CACHE – spółki odrzucone przez Cap/Vol też trafiają do cache (nie pytamy Yahoo co run)
CACHE_REJECTED = True

# CLOSED BAR – True = ignoruj niezamkniętą świecę tygodniową (brak "repaintingu"
# sygnału przy uruchomieniu w środku tygodnia). False = zachowanie jak dotychczas.
USE_CLOSED_WEEKLY_BAR = False  # decyzja 2026-11-18: zostajemy przy dotychczasowym liczeniu świecy W1; True włączymy osobno

# STOP LOSS – sugerowany SL z ATR tygodniowego
ATR_LEN        = 14
ATR_STOP_MULT  = 2.0

# EARLY D1 – prawdziwy wczesny sygnał: SMI W1 jeszcze POD EMA (brak sygnału W1),
# luka maleje i jest <= EARLY_MAX_GAP, a SMI D1 przeciął EMA w górę w ciągu
# ostatnich EARLY_D1_MAX_DAYS sesji i nadal jest nad nią.
ENABLE_EARLY_D1    = True
EARLY_MAX_GAP      = 8.0    # pkt SMI między EMA a SMI na W1
EARLY_MAX_SMI      = 20.0   # nie szukamy "early" w strefie wykupienia
EARLY_D1_MAX_DAYS  = 5
EARLY_SIGNAL_LABEL = "Early D1"

# RS LOCAL – RS 12M liczony względem indeksu w walucie notowań spółki.
# Gdy indeks kraju nie zostanie pobrany: ^STOXX (EUR), potem VGK.
RS_BENCHMARKS_EU = {
    ".L":"^FTSE", ".DE":"^GDAXI", ".PA":"^FCHI", ".AS":"^AEX", ".MC":"^IBEX",
    ".SW":"^SSMI", ".MI":"FTSEMIB.MI", ".ST":"^OMX", ".OL":"OBX.OL",
    ".BR":"^BFX", ".WA":"WIG20.WA",
}
RS_FALLBACK_EU = ["^STOXX", MARKET_DIRECTION_EU]

# COMPAT – pola dodane w tej wersji; w JSON/CSV zawsze na końcu wiersza,
# żeby stare kolumny zachowały pozycje.
NEW_OUTPUT_FIELDS = [
    "tech_score_raw", "atr_w", "stop_loss", "risk_pct", "stop_breached",
    "vol_projected", "rs_benchmark", "earnings_date", "days_to_earnings",
    "earnings_warning", "data_incomplete", "fund_source",
    "fin_currency", "fin_report",
]

# EARNINGS – ostrzeżenie o zbliżającej się publikacji wyników (Faza 3, lista finalna)
ENABLE_EARNINGS      = True
EARNINGS_WARN_DAYS   = 14
EARNINGS_CACHE_DIR   = Path(".cache/earnings")
EARNINGS_WORKERS     = 8

# FIX 4 – ważone składniki scoringu technicznego
# Suma maksimum przy wszystkich spełnionych: 4+3+3+2+2+2+1+1+1+1+2 = 22
# Klip do 12 zachowany dla wstecznej kompatybilności wyświetlania.
SCORE_WEIGHTS = {
    "strong_buy":       4,   # sygnał podstawowy – najważniejszy
    "buy":              2,
    "oversold":         3,   # strefa ma realny wpływ predykcyjny
    "bearish":          1,
    "divergence":       3,   # rzadkie, wartościowe potwierdzenie
    "vol_confirm":      2,   # potwierdzenie wolumenu
    "roic":             2,   # jakość biznesu
    "eps_positive":     1,
    "eps_growth_strong":1,   # EPS QoQ >= +15% – wzrost nie przez cięcia
    "qr_ok":            1,
    "rs_outperform":    1,
    "wyckoff_high":     2,   # Spring/SOS – silny sygnał akumulacji
    "wyckoff_dist":    -3,   # dystrybucja – mocna kara
}

# MTF (Multi-TimeFrame) Score – punkty 3/4: skala 0-5
# Liczony tylko dla finalnej listy (po filter_main), bo wymaga danych Monthly.
MTF_SCORE_MAX = 5

# FUZZY – dodatkowy filtr oparty o logikę rozmytą (fuzzy logic).
# Zamiast twardych progów AND (wszystko-albo-nic jak w filter_main), każda
# metryka dostaje stopień przynależności 0-1 do "dobra", a fuzzy_score to
# ich ważona suma (0-100). Gdy spółka nie spełnia dokładnie JEDNEGO z pięciu
# twardych progów jakościowych (Quick Ratio, Discount 52W, ROIC, Debt/Equity,
# Gross Margin), ale fuzzy_score >= MIN_FUZZY_SCORE, i tak trafia do screenera
# głównego – bo pojedyncze, niewielkie niedociągnięcie jest z nawiązką
# rekompensowane siłą pozostałych metryk. Ustaw ENABLE_FUZZY_FILTER = False,
# żeby wrócić do czysto binarnego filter_main.
ENABLE_FUZZY_FILTER = True
MIN_FUZZY_SCORE      = 65     # próg 0-100 dla łącznej oceny rozmytej
# Sama wysoka łączna ocena to za mało – gdyby jeden wskaźnik był katastrofalnie
# zły (np. ROIC=2%), pozostałe idealne metryki i tak podciągnęłyby fuzzy_score
# powyżej progu. Dlatego rescue wymaga DODATKOWO, żeby stopień przynależności
# SAMEJ zawodzącej metryki był >= MIN_FUZZY_METRIC_DEGREE – to odróżnia
# "prawie spełnia" (degree ~0.5) od "bardzo daleko od progu" (degree ~0).
MIN_FUZZY_METRIC_DEGREE = 0.30

# Wagi składników fuzzy_score – muszą sumować się do 1.0.
# Pięć pierwszych odpowiada dokładnie pięciu twardym progom filter_main
# (stąd wyższe wagi), RS 12M i EPS QoQ to mniejszy bonus/kara za momentum.
FUZZY_WEIGHTS = {
    "discount_52w": 0.20,
    "roic":         0.20,
    "debt_equity":  0.15,
    "gross_margin": 0.20,
    "quick_ratio":  0.15,
    "rs_12m":       0.05,
    "eps_qoq":      0.05,
}

# ══════════════════════════════════════════════════════════════
#  FIX 5 – CACHE FUNDAMENTÓW
# ══════════════════════════════════════════════════════════════

def _cache_path(symbol: str) -> Path:
    """Zwraca ścieżkę pliku cache dla danego symbolu."""
    # Zastępujemy znaki niedozwolone w nazwach plików
    safe = symbol.replace("/", "_").replace("\\", "_").replace(":", "_")
    return CACHE_DIR / f"{safe}.json"

def _load_cache(symbol: str) -> dict | None:
    """
    Wczytuje dane fundamentalne z cache jeśli istnieją i nie wygasły.
    Zwraca dict lub None gdy brak / wygasły.
    Dict z kluczem "_rejected" oznacza spółkę odrzuconą przez Cap/Vol (NEG CACHE).
    """
    p = _cache_path(symbol)
    if not p.exists():
        return None
    try:
        age_h = (datetime.now().timestamp() - p.stat().st_mtime) / 3600
        if age_h > CACHE_TTL_H:
            return None
        data = json.loads(p.read_text(encoding="utf-8"))
        # Odświeżamy pole scanned_at żeby pokazywało kiedy dane były cache'owane
        data["_from_cache"] = True
        return data
    except Exception:
        return None

def _save_cache(symbol: str, data: dict) -> None:
    """Zapisuje dane fundamentalne do cache."""
    try:
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        p = _cache_path(symbol)
        # Nie zapisujemy pola _from_cache do pliku
        to_save = {k: v for k, v in data.items() if k not in ("_from_cache", "_incomplete")}
        p.write_text(json.dumps(to_save, ensure_ascii=False, default=str),
                     encoding="utf-8")
    except Exception:
        pass   # cache nieobowiązkowy – nie przerywamy działania

# ══════════════════════════════════════════════════════════════
#  WYCKOFF – DETEKCJA AKUMULACJI I DYSTRYBUCJI
# ══════════════════════════════════════════════════════════════

def _w_rolling_vol(df, window=20):
    return df["Volume"].rolling(window).mean()

def _w_find_sc(df, vol_avg, lookback=80):
    recent = df.iloc[-lookback:].copy()
    recent["vol_avg"]    = vol_avg.iloc[-lookback:].values
    recent["range"]      = recent["High"] - recent["Low"]
    recent["lower_wick"] = recent[["Open", "Close"]].min(axis=1) - recent["Low"]
    cand = recent[
        (recent["Volume"]      > 2.0 * recent["vol_avg"]) &
        (recent["Close"]       < recent["Open"]) &
        (recent["lower_wick"]  > 0.25 * recent["range"])
    ]
    if cand.empty:
        return None
    idx = cand["Close"].idxmin()
    row = df.loc[idx]
    return {"idx": idx, "price": float(row["Low"]), "close": float(row["Close"]),
            "vol_ratio": float(row["Volume"] / vol_avg.loc[idx])}

def _w_find_ar(df, sc, max_bars=8):
    pos = df.index.get_loc(sc["idx"])
    win = df.iloc[pos+1 : pos+1+max_bars]
    if win.empty:
        return None
    idx   = win["High"].idxmax()
    price = float(df.loc[idx, "High"])
    return {"idx": idx, "price": price} if price >= sc["close"] * 1.05 else None

def _w_find_tr(df, sc, ar, min_bars=6):
    pos = df.index.get_loc(ar["idx"])
    win = df.iloc[pos+1 : pos+1+40]
    if len(win) < min_bars:
        return None
    sup, res = sc["close"], ar["price"]
    rng = res - sup
    if rng <= 0:
        return None
    in_r = win[(win["Close"] >= sup - 0.12*rng) & (win["Close"] <= res + 0.12*rng)]
    if len(in_r) < min_bars:
        return None
    return {"support": sup, "resistance": res,
            "range_pct": rng/sup*100, "bars_in_range": len(in_r)}

def _w_find_spring(df, sc, ar, vol_avg):
    # FIX 1 – SC zawsze poprzedza AR (sc_pos < ar_pos), więc
    # min(sc_pos+61, len(df)) dawało okno KRÓTSZE niż ar_pos+1 → pusty search.
    # Poprawka: okno zaczyna się za AR i sięga 60 świec do przodu.
    ar_pos = df.index.get_loc(ar["idx"])
    search = df.iloc[ar_pos+1 : min(ar_pos+61, len(df))]
    sup    = sc["close"]
    for idx, row in search.iterrows():
        if row["Low"] < sup*0.992 and row["Close"] > sup*0.994:
            vv  = vol_avg.loc[idx]
            vr  = row["Volume"] / vv if vv > 0 else 1.0
            return {"idx": idx, "low": float(row["Low"]),
                    "close": float(row["Close"]),
                    "vol_ratio": float(vr),
                    "type": "strong" if vr > 1.5 else "weak"}
    return None

def _w_find_sos(df, ar, spring, vol_avg):
    ref = spring["idx"] if spring else ar["idx"]
    pos = df.index.get_loc(ref)
    for idx, row in df.iloc[pos+1 : pos+41].iterrows():
        if row["Close"] > ar["price"]*1.008:
            vv = vol_avg.loc[idx]
            vr = row["Volume"]/vv if vv > 0 else 1.0
            if vr > 1.4:
                return {"idx": idx, "price": float(row["Close"]), "vol_ratio": float(vr)}
    return None

def _w_check_dist(df, vol_avg, lookback=60):
    recent = df.iloc[-lookback:].copy()
    rv     = vol_avg.iloc[-lookback:]
    recent["vr"]  = recent["Volume"] / rv.values
    recent["uw"]  = recent["High"] - recent[["Open","Close"]].max(axis=1)
    recent["rng"] = recent["High"] - recent["Low"]
    count, signals = 0, []

    # Sygnał 1: Buying Climax
    rh   = recent["High"].rolling(20).max()
    cand = recent[
        (recent["Close"] > recent["Open"]) &
        (recent["vr"]    > 2.0) &
        (recent["uw"]    > 0.2 * recent["rng"]) &
        (recent["High"]  >= rh * 0.97)
    ]
    if not cand.empty:
        r = cand.iloc[-1]
        count += 1
        signals.append(f"BC przy {r['Close']:.2f} (vol {r['vr']:.1f}x)")

    # Sygnał 2: Upthrust
    rres = recent["High"].shift(1).rolling(20).max()
    cand = recent[
        (recent["High"]  > rres * 1.005) &
        (recent["Close"] < rres) &
        (recent["vr"]    > 1.3)
    ]
    if not cand.empty:
        r = cand.iloc[-1]
        count += 1
        signals.append(f"UT High={r['High']:.2f} Close={r['Close']:.2f} (vol {r['vr']:.1f}x)")

    # Sygnał 3: Wolumen przy spadkach > wzrostach
    last20 = recent.iloc[-20:]
    dn = last20[last20["Close"] < last20["Open"]]
    up = last20[last20["Close"] > last20["Open"]]
    if len(dn) >= 3 and len(up) >= 3:
        avg_dn, avg_up = dn["Volume"].mean(), up["Volume"].mean()
        if avg_dn > avg_up * 1.3:
            count += 1
            signals.append(f"SOW: vol spadkowy {avg_dn/avg_up:.1f}x > wzrostowy")

    return {"count": count, "warning": count >= 2, "signals": signals}

def wyckoff_score(df):
    """
    Oblicza scoring akumulacji Wyckoffa (0–5) i flagę dystrybucji.
    Przyjmuje DataFrame W1 z kolumnami Open/High/Low/Close/Volume.
    Zwraca dict: score, phase, dist_warning, dist_signals.
    """
    out = {"score": 0, "phase": "–",
           "dist_warning": False, "dist_signals": []}

    req = {"Open","High","Low","Close","Volume"}
    if len(df) < 30 or not req.issubset(df.columns):
        return out

    vol_avg = _w_rolling_vol(df)

    # Dystrybucja (zawsze)
    dist = _w_check_dist(df, vol_avg)
    out["dist_warning"] = dist["warning"]
    out["dist_signals"] = dist["signals"]

    # Akumulacja
    sc = _w_find_sc(df, vol_avg)
    if not sc:
        return out
    out["score"] += 1; out["phase"] = "A"

    ar = _w_find_ar(df, sc)
    if not ar:
        return out
    out["score"] += 1

    tr = _w_find_tr(df, sc, ar)
    if not tr:
        return out
    out["score"] += 1; out["phase"] = "B"

    spring = _w_find_spring(df, sc, ar, vol_avg)
    if spring:
        out["score"] += 1; out["phase"] = "C"

    sos = _w_find_sos(df, ar, spring, vol_avg)
    if sos:
        out["score"] += 1; out["phase"] = "D"

    return out

def _wyckoff_cell(score, dist_warning):
    """Zwraca (etykieta, kolor_tła) do komórki HTML."""
    if dist_warning:
        return "⚠ Dist", "#3d0a0a"
    labels = {0:"–", 1:"SC", 2:"A+AR", 3:"Faza B", 4:"Spring", 5:"SOS"}
    colors = {0:"", 1:"#2a2200", 2:"#2a2200", 3:"#0a2200", 4:"#0a2e10", 5:"#0a2e10"}
    return labels.get(score,"–"), colors.get(score,"")

# ══════════════════════════════════════════════════════════════
#  O'NEIL – KIERUNEK RYNKU
# ══════════════════════════════════════════════════════════════

def _close_series(df):
    """Kolumna Close jako Series. Nowsze yfinance zwraca dla jednego tickera kolumny
    MultiIndex, więc df["Close"] to DataFrame i float(...) na nim rzuca wyjątek."""
    close = df["Close"]
    if isinstance(close, pd.DataFrame):
        close = close.iloc[:, 0]
    return close.dropna()


def check_market_direction() -> dict:
    result = {"USA": True, "EU": True,
              "usa_price": None, "usa_sma50w": None,
              "eu_price":  None, "eu_sma50w":  None}
    for key, ticker in [("USA", MARKET_DIRECTION_USA), ("EU", MARKET_DIRECTION_EU)]:
        try:
            df = yf.download(ticker, period="3y", interval="1wk",
                             auto_adjust=True, progress=False)
            if df is None or df.empty or len(df) < MARKET_SMA_WEEKS + 5:
                continue
            close  = _close_series(df)
            price  = float(close.iloc[-1])
            sma50w = float(close.rolling(MARKET_SMA_WEEKS).mean().iloc[-1])
            above  = price > sma50w
            result[key] = above
            pk = key.lower()
            result[f"{pk}_price"]  = round(price,  2)
            result[f"{pk}_sma50w"] = round(sma50w, 2)
            status = "✓ ABOVE" if above else "✗ BELOW"
            print(f"  [Market Direction] {ticker}: {price:.2f} vs SMA50W {sma50w:.2f}  {status}")
        except Exception as e:
            print(f"  [Market Direction] {ticker}: blad ({e})")
    return result

# ══════════════════════════════════════════════════════════════
#  TICKERY
# ══════════════════════════════════════════════════════════════

def get_sp500():
    try:
        url = ("https://raw.githubusercontent.com/datasets/"
               "s-and-p-500-companies/main/data/constituents.csv")
        r  = requests.get(url, timeout=20, headers={"User-Agent": "Mozilla/5.0"})
        df = pd.read_csv(StringIO(r.text))
        tickers = (df["Symbol"].dropna().str.strip()
                   .str.replace(".", "-", regex=False).tolist())
        print(f"  S&P 500: {len(tickers)}"); return tickers
    except Exception as e:
        print(f"  S&P 500 blad: {e}"); return []

# ── FUNDS: metadane spółek USA (nazwa/sektor/kraj) + wykluczanie funduszy ──
# Pełne listy giełd (rreichel3/US-Stock-Symbols *_full_tickers.json) mają nazwę, sektor, branżę i kraj.
# Służą do: (1) odrzucenia funduszy zamkniętych/ETF/ETN przed pobieraniem danych,
# (2) awaryjnego sektora/kraju/nazwy, gdy Yahoo i SEC ich nie dały (np. ADR-y przy HTTP 429).
# BDC (np. OTF, PSEC) odrzucane osobno w ścieżce SEC – raportują NAV na akcję (spółka inwestycyjna).
EXCLUDE_FUNDS = True
_FUND_NAME_RE = re.compile(r"\b(Fund|ETF|ETN|Municipal|Closed[- ]End)\b", re.I)
_FUND_INDUSTRIES = {"Trusts Except Educational Religious and Charitable",
                    "Finance/Investors Services", "Investment Managers", "Finance Companies",
                    "Investment Bankers/Brokers/Service"}
_NASDAQ_TO_YAHOO_SECTOR = {
    "Finance": "Financial Services", "Health Care": "Healthcare", "Technology": "Technology",
    "Consumer Discretionary": "Consumer Cyclical", "Consumer Staples": "Consumer Defensive",
    "Telecommunications": "Communication Services", "Energy": "Energy", "Industrials": "Industrials",
    "Basic Materials": "Basic Materials", "Real Estate": "Real Estate", "Utilities": "Utilities",
}
_US_META = {}            # ticker -> {"name","sector","country","fund"}


def _is_fund(name, industry, sector):
    name = name or ""
    if _FUND_NAME_RE.search(name):
        return True
    # "Trust" w branży funduszowej = fundusz zamknięty (BlackRock/Gabelli ... Trust); REIT-y pomijamy
    return bool(re.search(r"\bTrust\b", name)) and industry in _FUND_INDUSTRIES \
        and sector != "Real Estate" and "REIT" not in name


_NAME_SUFFIX_RE = re.compile(r"\s+(Common Stock|Common Shares|Ordinary Shares|American Depositary|"
                             r"Class [A-Z] |Shares of Beneficial|ADS\b|Sponsored ADR).*$", re.I)

def _clean_listing_name(name):
    name = (name or "").strip()
    return (_NAME_SUFFIX_RE.sub("", name).strip() or name) or None


def _get_exchange_tickers(exchange):
    """Tickery giełdy USA; z pełnej listy (z metadanymi), a przy błędzie – z prostej listy (jak dotąd)."""
    base = "https://raw.githubusercontent.com/rreichel3/US-Stock-Symbols/main"
    try:
        r = requests.get(f"{base}/{exchange}/{exchange}_full_tickers.json", timeout=30,
                         headers={"User-Agent": "Mozilla/5.0"})
        out = []
        for row in r.json():
            t = (row.get("symbol") or "").strip()
            if not re.match(r'^[A-Z]{1,5}$', t):
                continue
            sec = (row.get("sector") or "").strip()
            _US_META[t] = {
                "name": _clean_listing_name(row.get("name")),
                "sector": _NASDAQ_TO_YAHOO_SECTOR.get(sec),
                "country": (row.get("country") or "").strip() or None,
                "fund": _is_fund(row.get("name"), (row.get("industry") or "").strip(), sec),
            }
            out.append(t)
        if out:
            return out
    except Exception as e:
        print(f"  {exchange.upper()} pelna lista blad: {e} -- prosta lista")
    r = requests.get(f"{base}/{exchange}/{exchange}_tickers.json", timeout=20,
                     headers={"User-Agent": "Mozilla/5.0"})
    return [t.strip() for t in r.json() if re.match(r'^[A-Z]{1,5}$', t.strip())]


def get_nasdaq():
    try:
        tickers = _get_exchange_tickers("nasdaq")
        print(f"  NASDAQ: {len(tickers)}"); return tickers
    except Exception as e:
        print(f"  NASDAQ blad: {e}"); return []

def get_nyse_amex():
    tickers = []
    for exchange in ("nyse", "amex"):
        try:
            part = _get_exchange_tickers(exchange)
            tickers.extend(part)
            print(f"  {exchange.upper()}: {len(part)}")
        except Exception as e:
            print(f"  {exchange.upper()} blad: {e}")
    return tickers


def _drop_funds(tickers):
    if not EXCLUDE_FUNDS:
        return tickers
    funds = sorted(t for t in tickers if _US_META.get(t, {}).get("fund"))
    if funds:
        print(f"  Fundusze (CEF/ETF/ETN) wykluczone: {len(funds)}  np. {', '.join(funds[:8])}")
    fs = set(funds)
    return [t for t in tickers if t not in fs]


def _us_meta_fill(rec):
    """Uzupełnia sektor/kraj/nazwę z listy giełdy, gdy Yahoo/SEC ich nie dały ('--' / ticker)."""
    m = _US_META.get(rec.get("ticker"))
    if not m:
        return rec
    if rec.get("sector") in (None, "--") and m.get("sector"):
        rec["sector"] = m["sector"]
    if rec.get("country") in (None, "--") and m.get("country"):
        rec["country"] = m["country"]
    if (not rec.get("name") or rec.get("name") == rec.get("ticker")) and m.get("name"):
        rec["name"] = m["name"]
    return rec

def get_european_indices():
    dax = [
        "ADS.DE","AIR.DE","ALV.DE","BAS.DE","BAYN.DE","BEI.DE","BMW.DE","BNR.DE",
        "CON.DE","1COV.DE","DHER.DE","DB1.DE","DBK.DE","DHL.DE","DTE.DE","EOAN.DE",
        "FRE.DE","FME.DE","HEI.DE","HEN3.DE","IFX.DE","LIN.DE","MBG.DE","MRK.DE",
        "MTX.DE","MUV2.DE","PAH3.DE","POWR.DE","QGEN.DE","RHM.DE","RWE.DE","SAP.DE",
        "SHL.DE","SIE.DE","SY1.DE","VNA.DE","VOW3.DE","ZAL.DE","PUM.DE","ENR.DE",
    ]
    cac = [
        "AC.PA","ACA.PA","AI.PA","AIR.PA","ALO.PA","ATO.PA","CS.PA","BNP.PA",
        "EN.PA","CAP.PA","CA.PA","AXA.PA","DSY.PA","EDEN.PA","EL.PA","ERF.PA",
        "ENGI.PA","TTE.PA","KER.PA","LR.PA","LHN.PA","MC.PA","ML.PA","ORA.PA","RI.PA",
        "PUB.PA","RNO.PA","SAF.PA","SGO.PA","SAN.PA","SU.PA","GLE.PA","STLAP.PA",
        "STM.PA","TEP.PA","HO.PA","URW.PA","VIE.PA","DG.PA","VIV.PA","WLN.PA",
    ]
    ftse = [
        "AAF.L","AAL.L","ABF.L","ADM.L","AHT.L","ANTO.L","AZN.L","AUTO.L","AV.L",
        "BAB.L","BA.L","BARC.L","BATS.L","BHKLY.L","BP.L","BDEV.L","BKG.L","BLND.L",
        "BT-A.L","CCH.L","CNA.L","CPG.L","CRDA.L","DCC.L","DGE.L","EXPN.L","FERG.L",
        "FLTR.L","FRES.L","GSK.L","GLEN.L","HLMA.L","HL.L","HSBA.L","IMB.L","INF.L",
        "IHG.L","III.L","ITRK.L","JD.L","JMAT.L","KGF.L","LAND.L","LGEN.L","LLOY.L",
        "LMP.L","MKS.L","MNDI.L","MNG.L","MRO.L","NG.L","NXT.L","OCDO.L","PHNX.L",
        "PRU.L","PSH.L","PSN.L","PSON.L","REL.L","RIO.L","RKT.L","RMV.L","RR.L",
        "RS1.L","SBRY.L","SDR.L","SGE.L","SHEL.L","SKG.L","SKY.L","ABDN.L",
        "SMIN.L","SMT.L","SN.L","SPX.L","SSE.L","STAN.L","SVT.L","TSCO.L","TW.L",
        "ULVR.L","UTG.L","UU.L","VOD.L","WEIR.L","WPP.L","WTB.L",
    ]
    aex = [
        "ABN.AS","ADYEN.AS","AGN.AS","AH.AS","AKZA.AS","MT.AS","ASML.AS","ASR.AS",
        "BESI.AS","DSMF.AS","EXOR.AS","HEIA.AS","IMCD.AS","INGA.AS","JUST.AS",
        "KPN.AS","NN.AS","PHIA.AS","PRX.AS","RAND.AS","REN.AS","SBM.AS",
        "VPK.AS","WKL.AS",
    ]
    ibex = [
        "ACS.MC","ACX.MC","AMS.MC","ANA.MC","BBVA.MC","BKT.MC","CABK.MC","CLNX.MC",
        "COL.MC","ELE.MC","ENG.MC","FDR.MC","FER.MC","GRF.MC","IAG.MC","IBE.MC",
        "IDR.MC","ITX.MC","LOG.MC","MAP.MC","MEL.MC","MRL.MC","MTS.MC","NTGY.MC",
        "RED.MC","REE.MC","REP.MC","ROVI.MC","SAB.MC","SAN.MC","SOL.MC",
        "TEF.MC","UNI.MC","VIS.MC",
    ]
    smi_idx = [
        "ABBN.SW","ADEN.SW","ALC.SW","GEBN.SW","GIVN.SW","CFR.SW",
        "HOLN.SW","LONN.SW","NESN.SW","NOVN.SW","ROG.SW","SANN.SW","SCMN.SW",
        "SGSN.SW","SLHN.SW","SRENH.SW","UBSG.SW","ZURN.SW",
    ]
    mib = [
        "A2A.MI","AMP.MI","AZM.MI","BMED.MI","BMPS.MI","BZU.MI","CPR.MI",
        "DIA.MI","ENEL.MI","ENI.MI","FBK.MI","G.MI","HER.MI",
        "ISP.MI","IVG.MI","LDO.MI","MB.MI","MONC.MI","PIRC.MI","PRY.MI","PST.MI",
        "REC.MI","SRG.MI","TEN.MI","TIT.MI","TRN.MI","UCG.MI","UNI.MI",
    ]
    omx = [
        "ALFA.ST","ASSA-B.ST","ATCO-A.ST","BOL.ST","ERIC-B.ST",
        "ESSITY-B.ST","EVO.ST","GETI-B.ST","HEXA-B.ST","HM-B.ST","HUFV-A.ST",
        "INVE-B.ST","KINV-B.ST","NDA-SE.ST","SAND.ST","SCA-B.ST","SEB-A.ST",
        "SECU-B.ST","SKA-B.ST","SKF-B.ST","SSAB-A.ST","SHB-A.ST","SWED-A.ST",
        "TEL2-B.ST","TELIA.ST","VOLV-B.ST","VOLCAR-B.ST",
    ]
    obx = [
        "AKERBP.OL","AKSO.OL","AKER.OL","AMSC.OL","AUTO.OL","BAKKA.OL","DNB.OL",
        "EQNR.OL","FRO.OL","GOGL.OL","MOWI.OL","NEL.OL","NHY.OL","NSKOG.OL",
        "ORK.OL","REC.OL","SALM.OL","SCHA.OL","SDRL.OL","SNOG.OL",
        "STB.OL","SUBC.OL","TEL.OL","TOM.OL","TGS.OL","VAR.OL","WILS.OL","YAR.OL",
    ]
    bel = [
        "ABI.BR","ACKB.BR","AGS.BR","APAM.BR","ARGX.BR","COLR.BR","D5MT.BR",
        "EKTA-B.BR","GBL.BR","GLPG.BR","KBC.BR","MELE.BR","ONTEX.BR","PROX.BR",
        "SOLB.BR","TNET.BR","UCB.BR","UMI.BR","WDP.BR",
    ]
    wig = [
        "ALE.WA","CCC.WA","CDR.WA","CPS.WA","DNP.WA","JSW.WA","KGH.WA","KRU.WA",
        "LPP.WA","MBK.WA","OPL.WA","PCO.WA","PEO.WA","PGE.WA","PKN.WA","PKO.WA",
        "PZU.WA","SPL.WA","TPE.WA","XTB.WA",
    ]
    # Usunięte w tej wersji: martwe (CSGN, EDF, SGRE, ATL, SWMA, SMDS, PGS, FCA),
    # zmiany tickerów (FP→TTE, SLA→ABDN, STLAM.PA→STLAP.PA) oraz duplikaty tej samej
    # spółki z innej giełdy (MT.PA, STM.MI, URW.AS, AZN.ST, ABB.ST, SHELL.AS, UNA.AS, EXOR.MI).
    # Tickery bez danych z Yahoo są wypisywane w logu Fazy 1 – łatwo wyłapać kolejne.
    all_eu = list(set(dax+cac+ftse+aex+ibex+smi_idx+mib+omx+obx+bel+wig))
    print(f"  EU: {len(all_eu)} tickerow")
    return all_eu

# ══════════════════════════════════════════════════════════════
#  SMI
# ══════════════════════════════════════════════════════════════

def _drop_incomplete_week(df):
    """
    CLOSED BAR: Yahoo indeksuje świecę W1 datą poniedziałku. Jeśli od tej daty
    minęło < 5 dni, tydzień nie jest zamknięty (piątkowa sesja się nie skończyła)
    – usuwamy ostatnią świecę, żeby sygnał nie "przemalowywał się" w trakcie tygodnia.
    """
    if df is None or df.empty:
        return df
    try:
        last = pd.Timestamp(df.index[-1]).tz_localize(None)
        if (pd.Timestamp.now() - last).days < 5:
            return df.iloc[:-1]
    except Exception:
        pass
    return df


def calc_atr_stop(df, length=ATR_LEN, mult=ATR_STOP_MULT):
    """
    Sugerowany stop loss dla wejścia na zamknięciu ostatniej świecy W1:
      SL = max(Close - mult*ATR, najniższy Low z 4 ostatnich tygodni * 0.99)
    Bierzemy wyższy (ciaśniejszy) z dwóch poziomów – ATR chroni przed zbyt
    szerokim stopem, a dołek z 4 tygodni to naturalne wsparcie.
    Zwraca dict: atr_w, stop_loss, risk_pct (None gdy za mało danych).
    """
    out = {"atr_w": None, "stop_loss": None, "risk_pct": None}
    try:
        if len(df) < length + 2:
            return out
        h, l, c = df["High"], df["Low"], df["Close"]
        tr = pd.concat([h - l, (h - c.shift(1)).abs(), (l - c.shift(1)).abs()],
                       axis=1).max(axis=1)
        atr = float(tr.ewm(alpha=1/length, adjust=False).mean().iloc[-1])   # Wilder
        close = float(c.iloc[-1])
        if not np.isfinite(atr) or close <= 0:
            return out
        sl_atr   = close - mult * atr
        sl_swing = float(l.iloc[-4:].min()) * 0.99
        sl = max(sl_atr, sl_swing)
        if sl >= close:          # dołek tuż pod ceną – zostaje stop z ATR
            sl = sl_atr
        if sl <= 0:
            return out
        out["atr_w"]     = round(atr, 2)
        out["stop_loss"] = round(sl, 2)
        out["risk_pct"]  = round((close - sl) / close * 100, 1)
    except Exception:
        pass
    return out


def ema(series, length):
    return series.ewm(span=length, adjust=False).mean()

def ema_ema(series, length):
    return ema(ema(series, length), length)

def calc_smi(high, low, close, lk=10, ld=3, le=3):
    hh    = high.rolling(lk).max()
    ll    = low.rolling(lk).min()
    hlr   = hh - ll
    rr    = close - (hh + ll) / 2
    denom = ema_ema(hlr, ld).replace(0, np.nan)
    smi     = 200 * (ema_ema(rr, ld) / denom)
    smi_ema = ema(smi, le)
    return smi, smi_ema

def detect_bullish_divergence(close, smi, lookback=14):
    if len(close) < lookback + 5 or len(smi) < lookback + 5:
        return False, ""
    c = close.values[-lookback:]
    s = smi.values[-lookback:]
    price_lows = []
    for i in range(2, len(c) - 2):
        if c[i] < c[i-1] and c[i] < c[i+1] and c[i] < c[i-2] and c[i] < c[i+2]:
            price_lows.append((i, float(c[i]), float(s[i])))
    if len(price_lows) < 2:
        return False, ""
    _, p1_price, p1_smi = price_lows[-2]
    _, p2_price, p2_smi = price_lows[-1]
    if p2_price < p1_price and p2_smi > p1_smi:
        dp = round((p2_price - p1_price) / p1_price * 100, 1)
        ds = round(p2_smi - p1_smi, 1)
        return True, f"div_bull (cena {dp}%, SMI +{ds})"
    return False, ""

def smi_weekly_signal(smi, smi_ema):
    if len(smi) < 4:
        return None, None, None, "--"
    s0=float(smi.iloc[-1]); s1=float(smi.iloc[-2])
    s2=float(smi.iloc[-3]); e0=float(smi_ema.iloc[-1]); e1=float(smi_ema.iloc[-2])
    if any(np.isnan(v) for v in [s0,s1,s2,e0,e1]):
        return None, None, None, "--"
    if   s0 >= 40:  zone = "OVERBOUGHT"
    elif s0 <= -40: zone = "OVERSOLD"
    elif s0 > 0:    zone = "Bullish"
    else:           zone = "Bearish"
    cross_up = (s1 < e1) and (s0 >= e0)
    exit_os  = (s1 < -40) and (s0 >= -40)
    if cross_up or exit_os:
        strong = (s1 <= -40) or (s0 <= -40)
        return ("Strong BUY" if strong else "BUY"), round(s0,2), round(e0,2), zone
    if (s2 >= s1) and (s0 > s1) and (s0 < e0):
        return "Turning Up", round(s0,2), round(e0,2), zone
    return None, round(s0,2), round(e0,2), zone


def _smi_cross_mask(smi, smi_ema):
    """
    Zwraca boolowską maskę (pandas Series) wskazującą bary, w których
    nastąpił crossover SMI w górę (cross_up lub exit_os) – ten sam
    warunek co w smi_weekly_signal, ale liczony dla całej serii naraz.
    Używane do przeszukiwania historii D1 wstecz w poszukiwaniu daty sygnału.
    """
    s  = smi
    e  = smi_ema
    s_prev = s.shift(1)
    e_prev = e.shift(1)
    cross_up = (s_prev < e_prev) & (s >= e)
    exit_os  = (s_prev < -40) & (s >= -40)
    return (cross_up | exit_os).fillna(False)


def calc_d1_lead(df_daily, lookback_days=60):
    """
    Liczy SMI(10,3,3) na danych dziennych i szuka najnowszego crossovera
    w oknie `lookback_days` wstecz.

    Zwraca:
      d1_signal_now          – crossover D1 w *ostatniej* sesji
      d1_zone_now            – aktualna strefa SMI na D1
      d1_last_cross_days_ago – ile sesji temu był ostatni crossover (None gdy brak w oknie)
      d1_above_ema           – SMI D1 >= EMA teraz (crossover się utrzymuje)
    O tym, czy to "Early Signal", decyduje phase1 (tylko spółki BEZ sygnału W1).
    """
    out = {
        "d1_signal_now": False,
        "d1_zone_now": "--",
        "d1_last_cross_days_ago": None,
        "d1_above_ema": False,
    }
    req = {"High", "Low", "Close"}
    if df_daily is None or len(df_daily) < SMI_LEN_K + 10 or not req.issubset(df_daily.columns):
        return out

    try:
        smi_d, smi_d_ema = calc_smi(df_daily["High"], df_daily["Low"], df_daily["Close"],
                                     SMI_LEN_K, SMI_LEN_D, SMI_LEN_EMA)
        if len(smi_d) < 4:
            return out

        s0 = float(smi_d.iloc[-1])
        e0 = float(smi_d_ema.iloc[-1])
        if not np.isnan(s0):
            if   s0 >= 40:  out["d1_zone_now"] = "OVERBOUGHT"
            elif s0 <= -40: out["d1_zone_now"] = "OVERSOLD"
            elif s0 > 0:    out["d1_zone_now"] = "Bullish"
            else:           out["d1_zone_now"] = "Bearish"
            out["d1_above_ema"] = (not np.isnan(e0)) and s0 >= e0

        mask = _smi_cross_mask(smi_d, smi_d_ema)
        recent = mask.iloc[-lookback_days:] if len(mask) > lookback_days else mask
        out["d1_signal_now"] = bool(recent.iloc[-1]) if len(recent) else False

        true_idx = recent[recent].index
        if len(true_idx) > 0:
            last_cross_pos_in_recent = recent.index.get_loc(true_idx[-1])
            out["d1_last_cross_days_ago"] = int(len(recent) - 1 - last_cross_pos_in_recent)
    except Exception:
        pass

    return out


def calc_monthly_zone(df_monthly):
    """
    Liczy SMI(10,3,3) na danych miesięcznych i zwraca strefę + czy trend
    jest zgodny z kierunkiem byczym (SMI >= EMA, czyli momentum rosnące).
    Monthly służy jako filtr głównego trendu – nie blokuje sygnałów,
    tylko ostrzega gdy W1 sugeruje wejście wbrew trendowi nadrzędnemu.

    Zwraca dict:
      m_zone        – strefa SMI miesięcznego ("--" gdy brak danych)
      m_bullish     – bool, SMI >= EMA na Monthly (momentum rosnące)
      m_risk_warning– bool, Monthly wyraźnie Bearish mimo sygnału W1
    """
    out = {"m_zone": "--", "m_bullish": False, "m_risk_warning": False}
    req = {"High", "Low", "Close"}
    if df_monthly is None or len(df_monthly) < SMI_LEN_K + 4 or not req.issubset(df_monthly.columns):
        return out
    try:
        smi_m, smi_m_ema = calc_smi(df_monthly["High"], df_monthly["Low"], df_monthly["Close"],
                                     SMI_LEN_K, SMI_LEN_D, SMI_LEN_EMA)
        if len(smi_m) < 2:
            return out
        s0 = float(smi_m.iloc[-1])
        e0 = float(smi_m_ema.iloc[-1])
        if np.isnan(s0) or np.isnan(e0):
            return out
        if   s0 >= 40:  out["m_zone"] = "OVERBOUGHT"
        elif s0 <= -40: out["m_zone"] = "OVERSOLD"
        elif s0 > 0:    out["m_zone"] = "Bullish"
        else:           out["m_zone"] = "Bearish"
        out["m_bullish"] = s0 >= e0
        # Ryzyko: Monthly wyraźnie Bearish (SMI poniżej EMA i w strefie ujemnej)
        out["m_risk_warning"] = (not out["m_bullish"]) and out["m_zone"] in ("Bearish", "OVERSOLD") and s0 < -10
    except Exception:
        pass
    return out


def calc_mtf_score(r):
    """
    Multi-TimeFrame Score (0-5) – łączy zgodność trendu D1, W1, Monthly
    w jedną liczbę. Wymaga, by w `r` znajdowały się już pola:
      smi, smi_ema (W1), d1_zone_now, d1_signal_now, m_zone, m_bullish.

    Punktacja:
      +1  SMI(D1) w strefie Bullish/OVERSOLD-wychodzącej (momentum dzienne rosnące)
      +1  SMI(W1) >= EMA(W1)  (tydzień potwierdza kierunek)
      +1  SMI(Monthly) >= EMA(Monthly)  (miesiąc potwierdza kierunek)
      +1  bonus: strefa W1 == OVERSOLD (wejście z dyskontem, nie pościg)
      +1  bonus: D1 i Monthly zgodne kierunkowo (oba bycze lub oba w OVERSOLD wychodzącym)
    """
    score = 0

    d1_zone = r.get("d1_zone_now", "--")
    d1_ok   = d1_zone in ("Bullish", "OVERSOLD")
    if d1_ok:
        score += 1

    w1_smi  = r.get("smi")
    w1_ema  = r.get("smi_ema")
    w1_ok   = (w1_smi is not None and w1_ema is not None and w1_smi >= w1_ema)
    if w1_ok:
        score += 1

    m_bullish = r.get("m_bullish", False)
    if m_bullish:
        score += 1

    if r.get("zone") == "OVERSOLD":
        score += 1

    m_zone = r.get("m_zone", "--")
    if d1_ok and m_zone in ("Bullish", "OVERSOLD"):
        score += 1

    return min(score, MTF_SCORE_MAX)



def _backoff(attempt):
    """Odczekaj 5s, 10s, 20s... (+ jitter), żeby wątki nie ponawiały w tej samej chwili."""
    time.sleep(RETRY_BASE_SLEEP_S * (2 ** attempt) + random.uniform(0, 2))


def _download_batch_once(batch, period, interval):
    """Jedna próba pobrania paczki tickerów (bez ponawiania)."""
    try:
        if len(batch) == 1:
            raw = yf.download(batch[0], period=period, interval=interval,
                              auto_adjust=True, progress=False)
            if raw is not None and not raw.empty:
                if isinstance(raw.columns, pd.MultiIndex):
                    raw.columns = raw.columns.get_level_values(0)
                return {batch[0]: raw}
            return {}
        raw = yf.download(batch, period=period, interval=interval,
                          group_by="ticker", auto_adjust=True,
                          progress=False, threads=True)
        if raw is None or raw.empty:
            return {}
        out = {}
        for ticker in batch:
            try:
                df = raw[ticker].dropna(how="all")
                if not df.empty and len(df) >= SMI_LEN_K + 5:
                    out[ticker] = df
            except Exception:
                pass
        return out
    except Exception:
        return {}


def _download_batch(batch, period, interval, min_coverage):
    """Pobiera paczkę tickerów; ponawia, gdy wróciło za mało danych (limit Yahoo, HTTP 429)."""
    needed = max(1, int(min_coverage * len(batch)))
    best = {}
    for attempt in range(RETRY_ATTEMPTS):
        out = _download_batch_once(batch, period, interval)
        if len(out) > len(best):
            best = out
        if len(best) >= needed:
            return best
        if attempt < RETRY_ATTEMPTS - 1:
            print(f"      [retry] {interval}: {len(best)}/{len(batch)} tickerow "
                  f"(wymagane >= {needed}) -- proba {attempt + 2}/{RETRY_ATTEMPTS}")
            _backoff(attempt)
    return best


def bulk_download(tickers, period, interval, min_coverage=0.3):
    """min_coverage: minimalny ułamek paczki z danymi, poniżej którego paczka jest ponawiana.
    Etap tygodniowy ma luźny próg (ok. 30% tickerów legalnie nie ma danych: warranty,
    wycofane spółki); etap dzienny działa na wyselekcjonowanych tickerach, więc ścisły."""
    result  = {}
    batches = [tickers[i:i+DOWNLOAD_BATCH_SIZE]
               for i in range(0, len(tickers), DOWNLOAD_BATCH_SIZE)]
    # OPT 3: batche pobierane równolegle (DOWNLOAD_WORKERS połączeń do YF jednocześnie)
    with ThreadPoolExecutor(max_workers=DOWNLOAD_WORKERS) as pool:
        futures = {pool.submit(_download_batch, b, period, interval, min_coverage): b
                   for b in batches if b}
        for future in as_completed(futures):
            result.update(future.result())
    if interval == "1wk":
        _fix_open_week_close(result)
    return result


def _fix_open_week_close(data):
    """
    Yahoo potrafi zwrócić świecę trwającego tygodnia z samym wolumenem (puste OHLC, 28.12.2026:
    giełdy EU). Taka świeca psuje SMI i gubi sygnały. Ceny uzupełniamy z danych dziennych
    tego tygodnia; gdy ich nie ma, świecę usuwamy (zostaje ostatni pełny tydzień).
    """
    broken = [t for t, df in data.items() if pd.isna(df["Close"].iloc[-1])]
    if not broken:
        return
    daily = bulk_download(broken, period="3mo", interval="1d", min_coverage=0.8)
    filled = 0
    for t in broken:
        df = data[t].copy()
        bar = df.index[-1]
        days = daily.get(t)
        if days is not None:
            week_start = pd.Timestamp(bar).tz_localize(None)
            days = days[days.index.tz_localize(None) >= week_start].dropna(subset=["Close"])
        if days is None or days.empty:
            data[t] = df.iloc[:-1]
            continue
        df.loc[bar, ["Open", "High", "Low", "Close"]] = [
            float(days["Open"].iloc[0]), float(days["High"].max()),
            float(days["Low"].min()), float(days["Close"].iloc[-1])]
        data[t] = df
        filled += 1
    print(f"      Swieca W1 bez zamkniecia: {len(broken)} tickerow "
          f"(uzupelniono z D1: {filled}, usunieto swiece: {len(broken) - filled})")

# ══════════════════════════════════════════════════════════════
#  FAZA 1 – Tygodniowe sygnały SMI + Wyckoff
# ══════════════════════════════════════════════════════════════

def _rs_benchmark(ticker, market):
    """RS LOCAL: indeks w walucie notowań spółki (USA -> SPY, EU -> indeks kraju)."""
    if market == "USA":
        return MARKET_DIRECTION_USA
    for suffix, idx in RS_BENCHMARKS_EU.items():
        if ticker.endswith(suffix):
            return idx
    return RS_FALLBACK_EU[0]


def _load_benchmarks():
    """Pobiera tygodniowe serie Close wszystkich benchmarków RS jednym zapytaniem."""
    wanted = sorted({MARKET_DIRECTION_USA, *RS_BENCHMARKS_EU.values(), *RS_FALLBACK_EU})
    raw = bulk_download(wanted, period="2y", interval="1wk", min_coverage=0.5)
    out = {}
    for t, df in raw.items():
        try:
            if USE_CLOSED_WEEKLY_BAR:
                df = _drop_incomplete_week(df)
            c = _close_series(df)
            if len(c) >= 53:
                c.index = pd.DatetimeIndex(c.index).tz_localize(None)
                out[t] = c
        except Exception:
            pass
    missing = [t for t in wanted if t not in out]
    print(f"      Benchmarki RS: {len(out)}/{len(wanted)}"
          + (f" (brak: {', '.join(missing)} -> fallback)" if missing else ""))
    return out


def _calc_rs_12m(cl, ticker, market, benchmarks):
    """
    RS 12M = (1 + zwrot spółki) / (1 + zwrot benchmarku) w TYM SAMYM oknie dat
    (asof), więc przesunięcie świąt między giełdami nie psuje porównania.
    """
    if len(cl) < 53:
        return None
    candidates = [_rs_benchmark(ticker, market)]
    if market == "EU":
        candidates += RS_FALLBACK_EU
    d_end   = pd.Timestamp(cl.index[-1]).tz_localize(None)
    d_start = pd.Timestamp(cl.index[-53]).tz_localize(None)
    for b in candidates:
        bc = benchmarks.get(b)
        if bc is None:
            continue
        b_end, b_start = bc.asof(d_end), bc.asof(d_start)
        if pd.isna(b_end) or pd.isna(b_start) or b_start <= 0:
            continue
        sr = float(cl.iloc[-1]) / float(cl.iloc[-53]) - 1
        ir = float(b_end) / float(b_start) - 1
        if ir == -1:
            continue
        return round((1 + sr) / (1 + ir), 4)
    return None


def _projected_last_volume(df_raw):
    """
    VOL PRORATA: wolumen ostatniej świecy W1. Gdy tydzień jest niezamknięty,
    rzutujemy go na pełny tydzień: vol * 5 / liczba zakończonych sesji.
    Zwraca (wolumen, czy_rzutowany) albo (None, False) gdy nie da się ocenić
    (poniedziałek przed pierwszą zamkniętą sesją).
    """
    vs = df_raw["Volume"].dropna()
    if vs.empty:
        return None, False
    last_bar = pd.Timestamp(vs.index[-1]).tz_localize(None).normalize()
    today    = pd.Timestamp.now().normalize()
    done = int(np.busday_count(last_bar.date(), today.date()))   # sesje przed dziś
    if done >= 5:
        return float(vs.iloc[-1]), False
    if done <= 0:
        return None, False
    return float(vs.iloc[-1]) * 5 / done, True


def _w1_near_cross(smi, smi_ema):
    """
    EARLY: SMI W1 jeszcze POD swoją EMA (brak sygnału), ale luka się zwęża
    i jest mała (<= EARLY_MAX_GAP pkt), poza strefą wykupienia.
    To kandydaci, u których D1 może wyprzedzić tygodniowy crossover.
    """
    if len(smi) < 3:
        return False
    s0, s1 = float(smi.iloc[-1]), float(smi.iloc[-2])
    e0, e1 = float(smi_ema.iloc[-1]), float(smi_ema.iloc[-2])
    if any(np.isnan(v) for v in (s0, s1, e0, e1)):
        return False
    gap0, gap1 = e0 - s0, e1 - s1
    return 0 < gap0 <= EARLY_MAX_GAP and gap0 < gap1 and s0 < EARLY_MAX_SMI


def phase1_weekly_signals(ticker_market_list):
    tickers    = [t for t, _ in ticker_market_list]
    market_map = {t: m for t, m in ticker_market_list}
    print(f"\n[1/2] Dane tygodniowe -- {len(tickers)} tickerow...")
    data = bulk_download(tickers, period="2y", interval="1wk")
    print(f"      Pobrano: {len(data)}")

    benchmarks = _load_benchmarks()

    # Diagnostyka: tickery EU bez danych (martwe/zmienione symbole do poprawy na liście)
    eu_missing = sorted(t for t in tickers if market_map[t] == "EU" and t not in data)
    if eu_missing:
        print(f"      EU bez danych ({len(eu_missing)}): {', '.join(eu_missing)}")

    signals, early_cands = {}, {}
    n_errors, n_illiquid = 0, 0
    min_weekly_vol = MIN_VOLUME * 5 * PREFILTER_VOL_MARGIN
    for ticker, df_raw in data.items():
        try:
            df = _drop_incomplete_week(df_raw) if USE_CLOSED_WEEKLY_BAR else df_raw
            smi, smi_e = calc_smi(df["High"], df["Low"], df["Close"],
                                  SMI_LEN_K, SMI_LEN_D, SMI_LEN_EMA)
            sig, s_val, e_val, zone = smi_weekly_signal(smi, smi_e)
            near = sig is None and ENABLE_EARLY_D1 and _w1_near_cross(smi, smi_e)
            if sig is None and not near:
                continue   # OPT 4: dalsze obliczenia tylko dla sygnałów / kandydatów Early

            # OPT 6: wstępny filtr płynności – odcina spółki, które i tak odpadłyby
            # na MIN_VOLUME w Fazie 2, zanim pobierzemy dla nich D1 i fundamenty.
            if "Volume" in df.columns:
                wv = df["Volume"].dropna().iloc[-PREFILTER_VOL_WEEKS:]
                if len(wv) >= 4 and float(wv.mean()) < min_weekly_vol:
                    n_illiquid += 1
                    continue

            # PRICE W1: bieżąca cena i 52W High z danych tygodniowych (zawsze z
            # niezamkniętą świecą – to najświeższa cena), zamiast 24h cache.
            w_price   = float(df_raw["Close"].dropna().iloc[-1])
            w_high52  = float(df_raw["High"].dropna().iloc[-52:].max())

            if near:
                _, s0, e0, z0 = smi_weekly_signal(smi, smi_e)
                early_cands[ticker] = {"market": market_map[ticker], "smi": s0,
                                       "smi_ema": e0, "zone": z0, "df": df,
                                       "w_price": w_price, "w_high_52w": w_high52}
                continue

            signals[ticker] = _w1_details(ticker, df, df_raw, smi, s_val, e_val,
                                          zone, sig, market_map[ticker], benchmarks,
                                          w_price, w_high52)
        except Exception:
            n_errors += 1

    if n_illiquid:
        print(f"      Prefiltr plynnosci: odrzucono {n_illiquid} tickerow (avg vol W1 < "
              f"{int(min_weekly_vol):,})")
    if n_errors:
        print(f"      [uwaga] bledy obliczen W1: {n_errors} tickerow")

    s  = sum(1 for v in signals.values() if v["signal"] == "Strong BUY")
    b  = sum(1 for v in signals.values() if v["signal"] == "BUY")
    tu = sum(1 for v in signals.values() if v["signal"] == "Turning Up")
    vc = sum(1 for v in signals.values() if v.get("vol_confirm"))
    w4 = sum(1 for v in signals.values() if v.get("wyckoff_score",0) >= 4)
    wd = sum(1 for v in signals.values() if v.get("wyckoff_dist"))
    print(f"      Sygnaly: {len(signals)} (Strong:{s} BUY:{b} Turn:{tu} "
          f"VolOK:{vc} Wyckoff>=4:{w4} Dist!:{wd}) | Kandydaci Early W1: {len(early_cands)}")

    # ── D1: (a) wyprzedzenie dla sygnałów W1, (b) EARLY – crossover D1 u kandydatów,
    #        którzy NIE mają jeszcze sygnału W1 ──
    d1_tickers = list(signals.keys()) + list(early_cands.keys())
    if d1_tickers:
        print(f"\n[1b/2] SMI dzienny (D1) -- {len(signals)} sygnalow W1 + "
              f"{len(early_cands)} kandydatow Early...")
        d1_data = bulk_download(d1_tickers, period="6mo", interval="1d", min_coverage=0.8)
        print(f"      Pobrano D1: {len(d1_data)}")

        lead_days_sum, lead_days_n = 0, 0
        for ticker, sig_data in signals.items():
            lead = calc_d1_lead(d1_data.get(ticker))
            sig_data.update({k: lead[k] for k in
                             ("d1_signal_now", "d1_zone_now", "d1_last_cross_days_ago")})
            sig_data["early_signal"] = False      # W1 już potwierdził – to nie jest "early"
            if lead["d1_last_cross_days_ago"] is not None:
                lead_days_sum += lead["d1_last_cross_days_ago"]
                lead_days_n   += 1

        early_count = 0
        for ticker, cand in early_cands.items():
            lead = calc_d1_lead(d1_data.get(ticker))
            days = lead["d1_last_cross_days_ago"]
            if days is None or days > EARLY_D1_MAX_DAYS or not lead["d1_above_ema"]:
                continue
            try:
                df = cand["df"]
                smi, _ = calc_smi(df["High"], df["Low"], df["Close"],
                                  SMI_LEN_K, SMI_LEN_D, SMI_LEN_EMA)
                det = _w1_details(ticker, df, data[ticker], smi, cand["smi"],
                                  cand["smi_ema"], cand["zone"], EARLY_SIGNAL_LABEL,
                                  cand["market"], benchmarks,
                                  cand["w_price"], cand["w_high_52w"])
            except Exception:
                continue
            det.update({k: lead[k] for k in
                        ("d1_signal_now", "d1_zone_now", "d1_last_cross_days_ago")})
            det["early_signal"] = True
            signals[ticker] = det
            early_count += 1

        avg_lead = round(lead_days_sum / lead_days_n, 1) if lead_days_n else None
        print(f"      Early D1 (D1 cross <= {EARLY_D1_MAX_DAYS} sesji, W1 jeszcze bez sygnalu): "
              f"{early_count} spolek | Srednio D1 cross {avg_lead if avg_lead is not None else '--'} "
              f"sesji przed dzis (sygnaly W1)")

    return signals


def _w1_avg_daily_volume(df_raw, weeks=13):
    """SEC: średni wolumen dzienny ≈ średni wolumen tygodniowy / 5 (ostatnie pełne tygodnie)."""
    try:
        vs = df_raw["Volume"].dropna()
        if len(vs) < 3:
            return None
        v = float(vs.iloc[-(weeks + 1):-1].mean()) / 5
        return v if np.isfinite(v) and v > 0 else None
    except Exception:
        return None


def _w1_details(ticker, df, df_raw, smi, s_val, e_val, zone, sig, market,
                benchmarks, w_price, w_high52):
    """Komplet metryk W1 (dywergencja, wolumen, RS, Wyckoff, SL) dla jednego tickera."""
    div_bull, div_desc = detect_bullish_divergence(df["Close"], smi)

    vol_confirm, vol_projected = False, False
    try:
        if "Volume" in df.columns:
            vs = df["Volume"].dropna()
            if len(vs) >= 52:
                if USE_CLOSED_WEEKLY_BAR:
                    cur, avg50 = float(vs.iloc[-1]), float(vs.iloc[-51:-1].mean())
                else:
                    cur, vol_projected = _projected_last_volume(df_raw)
                    avg50 = float(vs.iloc[-51:-1].mean())
                    if cur is None:   # brak zakończonej sesji w tym tygodniu
                        cur, avg50 = float(vs.iloc[-2]), float(vs.iloc[-52:-2].mean())
                vol_confirm = avg50 > 0 and cur >= avg50 * VOL_CONFIRM_MULT
    except Exception:
        pass

    rs_12m = None
    try:
        rs_12m = _calc_rs_12m(df["Close"].dropna(), ticker, market, benchmarks)
    except Exception:
        pass

    wyk  = wyckoff_score(df)
    stop = calc_atr_stop(df)
    return {
        "market":          market,
        "smi": s_val,      "smi_ema": e_val,
        "zone": zone,      "signal": sig,
        "divergence_bull": div_bull,
        "divergence_desc": div_desc,
        "vol_confirm":     vol_confirm,
        "vol_projected":   vol_projected,
        "rs_12m":          rs_12m,
        "rs_benchmark":    _rs_benchmark(ticker, market),
        "wyckoff_score":   wyk["score"],
        "wyckoff_phase":   wyk["phase"],
        "wyckoff_dist":    wyk["dist_warning"],
        "wyckoff_dsig":    wyk["dist_signals"],
        "atr_w":           stop["atr_w"],
        "stop_loss":       stop["stop_loss"],
        "w_price":         round(w_price, 2),
        "w_avg_vol":       _w1_avg_daily_volume(df_raw),
        "w_high_52w":      round(w_high52, 2),
        "d1_signal_now":   False, "d1_zone_now": "--",
        "d1_last_cross_days_ago": None, "early_signal": False,
    }

# ══════════════════════════════════════════════════════════════
#  FAZA 2 – Dane meta + fundamenty  (z cache FIX 5)
# ══════════════════════════════════════════════════════════════

def _calc_roic(tkr):
    try:
        fin = tkr.financials; bs = tkr.balance_sheet
        if fin is None or bs is None or fin.empty or bs.empty: return None
        ebit = None
        for label in ["Operating Income","EBIT","Earnings Before Interest And Taxes"]:
            if label in fin.index:
                v = fin.loc[label].dropna()
                if len(v) >= 1: ebit = float(v.iloc[0])
                break
        if ebit is None: return None
        tax_rate = 0.21
        try:
            tp, pt = None, None
            for l in ["Tax Provision","Income Tax Expense"]:
                if l in fin.index:
                    v = fin.loc[l].dropna()
                    if len(v) >= 1: tp = float(v.iloc[0]); break
            for l in ["Pretax Income","Income Before Tax"]:
                if l in fin.index:
                    v = fin.loc[l].dropna()
                    if len(v) >= 1: pt = float(v.iloc[0]); break
            if tp and pt and pt != 0:
                tax_rate = max(0.0, min(0.5, tp/pt))
        except Exception: pass
        nopat = ebit * (1 - tax_rate)
        ta, cl, cash = None, 0.0, 0.0
        for l in ["Total Assets"]:
            if l in bs.index:
                v = bs.loc[l].dropna()
                if len(v) >= 1: ta = float(v.iloc[0]); break
        for l in ["Current Liabilities","Total Current Liabilities"]:
            if l in bs.index:
                v = bs.loc[l].dropna()
                if len(v) >= 1: cl = float(v.iloc[0]); break
        for l in ["Cash And Cash Equivalents","Cash","Cash Cash Equivalents And Short Term Investments"]:
            if l in bs.index:
                v = bs.loc[l].dropna()
                if len(v) >= 1: cash = float(v.iloc[0]); break
        if ta is None or ta == 0: return None
        ic = ta - cl - cash
        return round(nopat/ic, 4) if ic > 0 else None
    except Exception: return None

def _calc_debt_equity(tkr):
    try:
        bs = tkr.balance_sheet
        if bs is None or bs.empty: return None
        debt, equity = None, None
        for l in ["Total Debt","Long Term Debt"]:
            if l in bs.index:
                v = bs.loc[l].dropna()
                if len(v) >= 1: debt = float(v.iloc[0]); break
        if debt is None:
            ltd, std = 0.0, 0.0
            for l in ["Long Term Debt","Long Term Debt And Capital Lease Obligation"]:
                if l in bs.index:
                    v = bs.loc[l].dropna()
                    if len(v) >= 1: ltd = float(v.iloc[0]); break
            for l in ["Current Debt","Short Term Debt","Short Long Term Debt"]:
                if l in bs.index:
                    v = bs.loc[l].dropna()
                    if len(v) >= 1: std = float(v.iloc[0]); break
            debt = ltd + std
        for l in ["Stockholders Equity","Total Stockholders Equity",
                  "Common Stock Equity","Total Equity Gross Minority Interest"]:
            if l in bs.index:
                v = bs.loc[l].dropna()
                if len(v) >= 1: equity = float(v.iloc[0]); break
        if equity is None or equity <= 0 or debt is None: return None
        return round(debt/equity, 3)
    except Exception: return None

def _calc_eps_growth(tkr):
    """
    Oblicza dynamikę EPS z danych kwartalnych Yahoo Finance.
    Zwraca dict z kluczami:
      eps_q0      – EPS ostatniego kwartału
      eps_q1      – EPS poprzedniego kwartału  (QoQ)
      eps_q4      – EPS tego samego kwartału rok temu (YoY)
      eps_qoq     – wzrost QoQ w % (None jeśli niemożliwy do obliczenia)
      eps_yoy     – wzrost YoY w % (None jeśli niemożliwy do obliczenia)
    Wszystkie wartości None gdy dane niedostępne.
    """
    empty = {"eps_q0": None, "eps_q1": None, "eps_q4": None,
             "eps_qoq": None, "eps_yoy": None}
    try:
        qfin = tkr.quarterly_financials
        if qfin is None or qfin.empty:
            return empty

        # Szukamy wiersza z EPS (diluted lub basic)
        eps_row = None
        for label in ["Diluted EPS", "Basic EPS",
                      "Diluted Normalized EPS", "Basic Normalized EPS"]:
            if label in qfin.index:
                eps_row = qfin.loc[label].dropna()
                break

        # Fallback: Net Income / Diluted Average Shares
        if eps_row is None or len(eps_row) < 2:
            ni_row  = None
            shr_row = None
            for l in ["Net Income", "Net Income Common Stockholders"]:
                if l in qfin.index:
                    ni_row = qfin.loc[l].dropna(); break
            for l in ["Diluted Average Shares", "Average Dilution Earnings"]:
                if l in qfin.index:
                    shr_row = qfin.loc[l].dropna(); break
            if ni_row is not None and shr_row is not None and len(ni_row) >= 2:
                common = ni_row.index.intersection(shr_row.index)
                if len(common) >= 2:
                    ni  = ni_row[common]
                    shr = shr_row[common].replace(0, float("nan"))
                    eps_row = (ni / shr).dropna()

        if eps_row is None or len(eps_row) < 2:
            return empty

        # Kolumny są posortowane od najnowszego do najstarszego
        eps_row = eps_row.sort_index(ascending=False)
        vals    = [float(v) for v in eps_row.values]

        q0 = vals[0] if len(vals) > 0 else None   # ostatni kwartał
        q1 = vals[1] if len(vals) > 1 else None   # poprzedni kwartał
        q4 = vals[4] if len(vals) > 4 else None   # ten sam kwartał rok temu

        def _pct(new, old):
            if new is None or old is None: return None
            if old == 0:
                return None   # dzielenie przez 0 – brak sensu
            return round((new - old) / abs(old) * 100, 1)

        return {
            "eps_q0":  round(q0, 4) if q0 is not None else None,
            "eps_q1":  round(q1, 4) if q1 is not None else None,
            "eps_q4":  round(q4, 4) if q4 is not None else None,
            "eps_qoq": _pct(q0, q1),
            "eps_yoy": _pct(q0, q4),
        }
    except Exception:
        return empty


def _calc_gross_margin(tkr):
    try:
        fin = tkr.financials
        if fin is None or fin.empty: return None
        gp, rev = None, None
        if "Gross Profit" in fin.index:
            v = fin.loc["Gross Profit"].dropna()
            if len(v) >= 1: gp = float(v.iloc[0])
        for l in ["Total Revenue","Operating Revenue"]:
            if l in fin.index:
                v = fin.loc[l].dropna()
                if len(v) >= 1: rev = float(v.iloc[0]); break
        if gp is None or rev is None or rev == 0: return None
        return round(gp/rev, 4)
    except Exception: return None

def _read_fast_info(tkr):
    """Zwraca (price, cap, vol, currency, high_52w) albo None, gdy Yahoo rzuci wyjątek."""
    try:
        fi = tkr.fast_info
        return (getattr(fi, "last_price", None),
                getattr(fi, "market_cap", None),
                getattr(fi, "three_month_average_volume", None) or getattr(fi, "last_volume", None),
                getattr(fi, "currency", "USD"),
                getattr(fi, "year_high", None))
    except Exception:
        return None

def _fetch_fundamentals(symbol: str, info_attempts: int = RETRY_ATTEMPTS) -> dict | None:
    """
    Pobiera surowe dane fundamentalne z Yahoo Finance dla jednego symbolu.
    Zwraca dict gotowy do złożenia z danymi tygodniowymi lub None przy błędzie.
    Nie zawiera pól z weekly_data – te są dokładane w _collect_one.
    """
    try:
        tkr = yf.Ticker(symbol)
        # Brak market_cap oznacza zwykle limit Yahoo (429), a nie spółkę poniżej progu – ponawiamy.
        fast = None
        for attempt in range(RETRY_ATTEMPTS):
            fast = _read_fast_info(tkr)
            if fast and fast[1]:
                break
            if attempt < RETRY_ATTEMPTS - 1:
                _backoff(attempt)
        if not fast: return None
        price, cap, vol, currency, high_52w = fast
        if not cap: return None   # brak danych / limit – NIE cache'ujemy, spróbujemy przy kolejnym runie
        # NEG CACHE: jawnie za mała spółka – zapamiętujemy odrzucenie
        if cap < MIN_MARKET_CAP:        return {"_rejected": "cap"}
        if not vol or vol < MIN_VOLUME: return {"_rejected": "vol"}
        discount_pct = None
        if high_52w and price and high_52w > 0:
            discount_pct = round((high_52w - price) / high_52w * 100, 1)
        name=symbol; sector="--"; country="--"; eps_ttm=None; sales=None; qr=None
        info_ok = False
        try:
            info = None
            for attempt in range(info_attempts):
                try:
                    info = tkr.info
                except Exception:
                    info = None
                if info and len(info) > 5:
                    break
                if attempt < info_attempts - 1:
                    _backoff(attempt)
            if info and len(info) > 5:
                info_ok = True
                name    = info.get("shortName") or symbol
                sector  = info.get("sector")    or "--"
                country = info.get("country")   or "--"
                eps     = info.get("trailingEps")
                if eps is not None: eps_ttm = round(float(eps), 2)
        except Exception: pass
        try:
            fin = tkr.financials; bs = tkr.balance_sheet
        except Exception:
            fin, bs = None, None
        try:
            if fin is not None and not fin.empty:
                for l in ["Total Revenue","Operating Revenue"]:
                    if l in fin.index:
                        rv = fin.loc[l].dropna()
                        if len(rv) >= 1: sales = round(float(rv.iloc[0])/1e6,1); break
        except Exception: pass
        try:
            if bs is not None and not bs.empty:
                ca, inv, cl = None, 0.0, None
                for l in ["Current Assets","Total Current Assets"]:
                    if l in bs.index:
                        v = bs.loc[l].dropna()
                        if len(v) >= 1: ca = float(v.iloc[0]); break
                for l in ["Inventory","Inventories"]:
                    if l in bs.index:
                        v = bs.loc[l].dropna()
                        if len(v) >= 1: inv = float(v.iloc[0]); break
                for l in ["Current Liabilities","Total Current Liabilities"]:
                    if l in bs.index:
                        v = bs.loc[l].dropna()
                        if len(v) >= 1: cl = float(v.iloc[0]); break
                if ca is not None and cl is not None and cl > 0:
                    qr = round((ca-inv)/cl, 2)
        except Exception: pass
        fin_ok = fin is not None and not getattr(fin, "empty", True)
        roic        = _calc_roic(tkr)
        debt_equity = _calc_debt_equity(tkr)
        gross_margin= _calc_gross_margin(tkr)
        eps_growth  = _calc_eps_growth(tkr)
        return {
            "ticker": symbol,
            "name": name, "country": country, "sector": sector,
            "price": round(price,2) if price else None, "currency": currency,
            "high_52w": round(high_52w,2) if high_52w else None,
            "discount_52w": discount_pct,
            "market_cap_mln": round(cap/1e6,1),
            "volume_k": round(vol/1000,1),
            "eps_ttm": eps_ttm, "sales_ttm_mln": sales, "quick_ratio": qr,
            "roic": roic, "debt_equity": debt_equity, "gross_margin": gross_margin,
            "eps_q0":  eps_growth["eps_q0"],
            "eps_q1":  eps_growth["eps_q1"],
            "eps_q4":  eps_growth["eps_q4"],
            "eps_qoq": eps_growth["eps_qoq"],
            "eps_yoy": eps_growth["eps_yoy"],
            "scanned_at": datetime.now().isoformat(),
            # INCOMPLETE: brak info (nazwa/sektor/EPS) albo financials = Yahoo odmówił (401) – NIE cache'ujemy,
            # żeby uszkodzony rekord nie przetrwał w cache między runami; trafia do RETRY PASS.
            "_incomplete": not (info_ok and fin_ok),
        }
    except Exception:
        return None

# ══════════════════════════════════════════════════════════════
#  SEC EDGAR – fundamenty spółek z USA (zamiast Yahoo)
# ══════════════════════════════════════════════════════════════
#
# Dla spółek z rynku USA fundamenty (EPS, przychody, marża, ROIC, D/E, QR,
# liczba akcji -> kapitalizacja) pochodzą z oficjalnego API SEC (XBRL companyfacts),
# nazwa/sektor/kraj z SEC submissions. Zero zapytań do Yahoo dla tych spółek
# (poza datą wyników w Fazie 3). Cena, 52W High i wolumen – z danych W1.
#
# BEZPIECZEŃSTWO: każdy problem (brak CIK, raport IFRS/20-F, brak kluczowych pozycji,
# stare dane, HTTP 403/429/5xx) -> automatyczny powrót do dotychczasowej ścieżki Yahoo.
# Gdy SEC odrzuca wszystko (np. brak User-Agent z e-mailem) – bezpiecznik wyłącza SEC
# na resztę przebiegu. USE_SEC_EDGAR = False -> zachowanie identyczne jak bez SEC.
#
# Cache SEC jest w osobnym katalogu (.cache/fundamentals_sec, .cache/sec_profile),
# więc powrót do poprzedniej wersji screener.py korzysta z nietkniętego cache Yahoo.

import threading as _threading

USE_SEC_EDGAR      = True
# SEC wymaga nagłówka User-Agent z nazwą i adresem e-mail (inaczej HTTP 403).
# Ustaw w workflow: env SEC_USER_AGENT: "Imie Nazwisko twoj@email.pl"
# `or`: pusty sekret w GitHub Actions daje env = "" (nie brak zmiennej) -> też wartość domyślna.
# Wartość domyślna nie ma e-maila, więc SEC odpowie 403 i sec_init() przełączy wszystko na Yahoo.
SEC_USER_AGENT     = (os.environ.get("SEC_USER_AGENT") or "").strip() or \
                     "Heki-PM stock-screener https://github.com/Heki-PM/stock-screener"
SEC_MAX_RPS        = 8        # limit SEC to 10 zapytań/s na IP – zostawiamy zapas
SEC_TIMEOUT_S      = 30
SEC_CACHE_DIR      = Path(".cache/fundamentals_sec")
SEC_CACHE_TTL_H    = 72       # sprawozdania wychodzą raz na kwartał
SEC_PROFILE_DIR    = Path(".cache/sec_profile")     # nazwa/SIC/kraj – praktycznie niezmienne
SEC_PROFILE_TTL_H  = 24 * 30
SEC_TICKERS_FILE   = Path(".cache/sec_company_tickers.json")
SEC_TICKERS_TTL_H  = 24 * 7
SEC_MAX_STALE_DAYS = 400      # najnowszy bilans starszy niż to -> dane nieaktualne -> Yahoo
# Bezpiecznik: tyle błędów HTTP Z RZĘDU (403/429/5xx/timeout) -> SEC wyłączony do końca runu
SEC_BREAKER_FAILS  = 15
# ROIC liczony tylko, gdy kapitał zainwestowany >= tyle aktywów (inaczej mianownik ~0 -> absurd)
SEC_MIN_IC_SHARE   = 0.05
# Przepływ (przychody, zysk…) kończący się tyle dni przed bilansem = stara nazwa pozycji -> brak danych.
# Rok obrotowy może kończyć się do ~9 mies. przed ostatnim bilansem kwartalnym.
SEC_MAX_FLOW_LAG_DAYS = 300
# TTM liczony jako rok + bieżące miesiące - te same miesiące rok temu (_sec_ttm_rolled) musi kończyć się blisko bilansu
SEC_MAX_ROLLED_LAG_DAYS = 100

_sec_lock        = _threading.Lock()
_sec_last_call   = [0.0]
_sec_state       = {"enabled": None, "ok": 0, "fails_in_row": 0, "http_fail": 0,
                    "used": 0, "fallback": 0, "reasons": {}}
_sec_cik_map     = {}
_sec_tls         = _threading.local()     # status ostatniego zapytania w danym wątku


def _sec_note(reason):
    with _sec_lock:
        _sec_state["reasons"][reason] = _sec_state["reasons"].get(reason, 0) + 1


def _sec_get_json(url):
    """GET z globalnym limitem zapytań/s i bezpiecznikiem. Zwraca dict albo None."""
    _sec_tls.status = None
    if _sec_state["enabled"] is False:
        return None
    for attempt in range(3):
        with _sec_lock:
            wait = _sec_last_call[0] + 1.0 / SEC_MAX_RPS - time.time()
            if wait > 0:
                time.sleep(wait)
            _sec_last_call[0] = time.time()
        try:
            r = requests.get(url, timeout=SEC_TIMEOUT_S,
                             headers={"User-Agent": SEC_USER_AGENT,
                                      "Accept-Encoding": "gzip, deflate"})
            _sec_tls.status = r.status_code
            if r.status_code == 200:
                with _sec_lock:
                    _sec_state["ok"] += 1
                    _sec_state["fails_in_row"] = 0
                return r.json()
            if r.status_code == 404:          # spółka bez danych XBRL – to nie awaria SEC
                return None
            if r.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(2 * (attempt + 1))
                continue
        except Exception:
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
                continue
        break
    with _sec_lock:
        _sec_state["http_fail"] += 1
        _sec_state["fails_in_row"] += 1
        if _sec_state["fails_in_row"] >= SEC_BREAKER_FAILS and _sec_state["enabled"]:
            _sec_state["enabled"] = False
            print(f"      [SEC] BEZPIECZNIK: {SEC_BREAKER_FAILS} bledow HTTP z rzedu -- "
                  f"SEC wylaczony do konca przebiegu, fundamenty USA z Yahoo. "
                  f"Sprawdz SEC_USER_AGENT (wymagany e-mail).")
    return None


def _sec_read_cache(path, ttl_h):
    try:
        if path.exists() and (time.time() - path.stat().st_mtime) / 3600 <= ttl_h:
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return None


def _sec_write_cache(path, data):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, ensure_ascii=False, default=str), encoding="utf-8")
    except Exception:
        pass


def sec_init():
    """Ładuje mapę ticker -> CIK (cache 7 dni). Bez niej SEC jest wyłączony na ten przebieg."""
    if not USE_SEC_EDGAR:
        _sec_state["enabled"] = False
        return False
    _sec_state["enabled"] = True
    data = _sec_read_cache(SEC_TICKERS_FILE, SEC_TICKERS_TTL_H)
    if data is None:
        data = _sec_get_json("https://www.sec.gov/files/company_tickers.json")
        if data:
            _sec_write_cache(SEC_TICKERS_FILE, data)
        else:
            # ostatnia deska ratunku: przeterminowany plik z cache
            try:
                data = json.loads(SEC_TICKERS_FILE.read_text(encoding="utf-8"))
            except Exception:
                data = None
    if not data:
        _sec_state["enabled"] = False
        hint = "" if "@" in SEC_USER_AGENT else " Brak e-maila w SEC_USER_AGENT (ustaw sekret w repo)."
        print("  [SEC] Nie udalo sie pobrac listy CIK -- fundamenty USA z Yahoo (jak dotad)." + hint)
        return False
    for row in data.values():
        try:
            t = str(row["ticker"]).upper().replace(".", "-")
            _sec_cik_map.setdefault(t, int(row["cik_str"]))
        except Exception:
            pass
    print(f"  [SEC] EDGAR aktywny: {len(_sec_cik_map)} tickerow z CIK "
          f"(limit {SEC_MAX_RPS} zapytan/s, cache {SEC_CACHE_TTL_H}h)")
    return True


# ── Parsowanie XBRL companyfacts ──────────────────────────────

def _sec_facts(facts, concept, unit="USD", taxonomy="us-gaap"):
    """Lista faktów (dict: val,start,end,filed,form) danej pozycji, bez duplikatów okresu."""
    try:
        rows = facts["facts"][taxonomy][concept]["units"][unit]
    except Exception:
        return []
    best = {}
    for f in rows:
        if f.get("val") is None or not f.get("end"):
            continue
        if f.get("form") not in ("10-K", "10-Q", "10-K/A", "10-Q/A", "20-F", "40-F",
                                 "20-F/A", "40-F/A", "8-K"):
            continue
        key = (f.get("start"), f["end"])
        # przy wielu wersjach tego samego okresu bierzemy najpóźniej złożoną (korekty)
        if key not in best or (f.get("filed") or "") > (best[key].get("filed") or ""):
            best[key] = f
    return list(best.values())


def _days(a, b):
    return (pd.Timestamp(b) - pd.Timestamp(a)).days


def _sec_duration_series(facts, concepts, unit="USD", taxonomy="us-gaap"):
    """
    Dla pozycji przepływowych (przychody, zysk, EPS) zwraca:
      quarters: [(end, val)] kwartały (~3 mies.), malejąco po dacie, z dopełnionym Q4
                (Q4 = rok obrotowy - Q1 - Q2 - Q3, bo 10-K zwykle nie raportuje Q4 osobno)
      annual:   (end, val) najnowszy pełny rok obrotowy albo None
    Spośród kilku nazw pozycji (spółki zmieniają tagi w czasie) wybiera tę z najświeższym TTM – nie z najświeższym
    dowolnym wierszem, bo ten bywa pojedynczym kwartałem, a TTM cofa się wtedy o lata (ALLE: przychody z 2017).
    """
    best = None
    for c in concepts:
        quarters, annual = _sec_split_periods(_sec_facts(facts, c, unit, taxonomy))
        if not quarters and not annual:
            continue
        key = (_sec_ttm(quarters, annual)[1] or "", quarters[0][0] if quarters else "")
        if best is None or key > best[0]:
            best = (key, quarters, annual)
    return (best[1], best[2]) if best else ([], None)


def _sec_split_periods(rows):
    """Fakty jednej pozycji -> (kwartały z dopełnionym Q4, najnowszy rok obrotowy)."""
    q, a = {}, {}
    for r in rows:
        if not r.get("start"):
            continue
        d = _days(r["start"], r["end"])
        if 80 <= d <= 100:
            q[r["end"]] = (r["start"], float(r["val"]))
        elif 350 <= d <= 380:
            a[r["end"]] = (r["start"], float(r["val"]))
    # Dopełnienie brakujących Q4 z roku obrotowego
    for a_end, (a_start, a_val) in a.items():
        if a_end in q:
            continue
        inside = [(e, v) for e, (s, v) in q.items() if s >= a_start and e < a_end]
        if len(inside) == 3:
            last_q_end = max(e for e, _ in inside)
            q[a_end] = (last_q_end, a_val - sum(v for _, v in inside))
    quarters = sorted(((e, v) for e, (_, v) in q.items()), reverse=True)
    annual = None
    if a:
        e = max(a)
        annual = (e, a[e][1])
    return quarters, annual


def _sec_ttm(quarters, annual):
    """Suma 4 ostatnich ciągłych kwartałów (TTM); gdy się nie da – ostatni rok obrotowy."""
    if len(quarters) >= 4:
        last4 = quarters[:4]
        span = _days(last4[3][0], last4[0][0])
        if 250 <= span <= 300:        # 4 kolejne końce kwartałów są ~9 mies. od siebie
            return sum(v for _, v in last4), last4[0][0]
    if annual:
        return annual[1], annual[0]
    return None, None


def _sec_ttm_rolled(facts, concepts, unit, taxonomy, after, bs_end, non_negative=False):
    """
    TTM = ostatni rok obrotowy + bieżące miesiące narastająco - te same miesiące rok temu. Zwraca (val, end) albo None.
    Dla spółek, u których nie da się złożyć 4 kwartałów: luka w danych (ALNY, CAVA) albo zmiana nazwy pozycji w trakcie
    roku (MDRR: rok 2025 pod starą nazwą, 2026 pod nową -> przychody 10,4 mln zamiast 7,5 mln).
    Rok i bieżący okres mogą mieć różne nazwy tylko wtedy, gdy obie podają te same kwoty (±0,5%) w co najmniej
    2 wspólnych okresach z ostatnich ~2 lat i w żadnym się nie różnią.
    after: szukamy tylko okresów późniejszych niż ta data. non_negative: dla przychodów i kosztów część okresu nie może
    być większa niż całość – inaczej kwoty mają różny zakres (GDC; OPTT: rok 0,7 mln, a samo półrocze 1,6 mln).
    """
    by_name = {}
    for c in concepts:
        rows = {(r["start"], r["end"]): float(r["val"])
                for r in _sec_facts(facts, c, unit, taxonomy) if r.get("start")}
        if rows:
            by_name[c] = rows

    def _same_item(new, old):
        common = [k for k in new if k in old and _days(k[1], bs_end) <= 800]
        return len(common) >= 2 and all(
            abs(new[k] - old[k]) <= 0.005 * max(abs(new[k]), abs(old[k])) for k in common)

    def _whole(rows, start, end, total):
        """Żaden krótszy okres zawarty w (start, end) nie przekracza sumy za cały ten okres."""
        return all(v <= total * 1.005 for (s, e), v in rows.items() if s >= start and e <= end)

    best = None
    for c, new in by_name.items():
        current = [(s, e, v) for (s, e), v in new.items()
                   if e > after and 0 <= _days(e, bs_end) <= SEC_MAX_ROLLED_LAG_DAYS and 80 <= _days(s, e) <= 290]
        if not current:
            continue
        for d, old in by_name.items():
            if d != c and not _same_item(new, old):
                continue
            for (ys, ye), year in old.items():
                if not 350 <= _days(ys, ye) <= 380:
                    continue
                for s, e, v in current:
                    if not 0 <= _days(ye, s) <= 4 or (best and e <= best[1]):
                        continue                # bieżący okres ma zaczynać się zaraz po roku obrotowym
                    for (ps, pe), prev in new.items():
                        if abs(_days(ps, ys)) <= 4 and abs(_days(pe, e) - 365) <= 8:
                            if not non_negative or (year >= prev and _whole(old, ys, ye, year) and
                                                    _whole(new, ps, pe, prev) and _whole(new, s, e, v)):
                                best = (year + v - prev, e)
                            break
    return best


def _sec_instant(facts, concepts, unit="USD", taxonomy="us-gaap"):
    """Najnowsza wartość pozycji bilansowej (stan na dzień). Zwraca (val, end) albo (None, None)."""
    best = None
    for c in concepts:
        for r in _sec_facts(facts, c, unit, taxonomy):
            if r.get("start"):        # pozycje bilansowe nie mają daty początku
                continue
            if best is None or r["end"] > best[1]:
                best = (float(r["val"]), r["end"])
    return best if best else (None, None)


def _sec_instant_at(facts, concepts, end, unit="USD", taxonomy="us-gaap"):
    """Wartość pozycji bilansowej dokładnie na dany dzień bilansowy (spójność wskaźników)."""
    for c in concepts:
        for r in _sec_facts(facts, c, unit, taxonomy):
            if not r.get("start") and r["end"] == end:
                return float(r["val"])
    return None


_SEC_REVENUE = ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax",
                "RevenueFromContractWithCustomerIncludingAssessedTax", "SalesRevenueNet",
                "SalesRevenueGoodsNet", "SalesRevenueServicesNet", "RevenuesNetOfInterestExpense"]
_SEC_COGS    = ["CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold",
                "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization"]
_SEC_EPS     = ["EarningsPerShareDiluted", "EarningsPerShareBasicAndDiluted", "EarningsPerShareBasic"]
_SEC_PRETAX  = ["IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
                "IncomeLossFromContinuingOperationsBeforeIncomeTaxesDomestic"]
_SEC_EQUITY  = ["StockholdersEquity",
                "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"]
# (pozycja długoterminowa, bieżąca) – składniki długu, gdy brak pozycji zbiorczej
_SEC_DEBT_PARTS = [
    ("ConvertibleDebtNoncurrent",      "ConvertibleDebtCurrent"),
    ("ConvertibleNotesPayable",        "ConvertibleNotesPayableCurrent"),
    ("SeniorLongTermNotes",            "SeniorNotesCurrent"),
    ("LongTermNotesPayable",           "NotesPayableCurrent"),
    ("LongTermLineOfCredit",           "LineOfCredit"),
    ("OtherLongTermDebtNoncurrent",    "OtherLongTermDebtCurrent"),
    ("SecuredLongTermDebt",            "SecuredDebtCurrent"),
    ("UnsecuredLongTermDebt",          "UnsecuredDebtCurrent"),
    ("NotesPayable",                   None),      # łączna pozycja weksli/obligacji (np. ubezpieczyciele)
    ("SecuredDebt",                    None),
]
# Finansowanie krótkoterminowe instytucji finansowych (mREIT-y, banki) – Yahoo wlicza je do Total Debt.
# Bez tego REIT finansowany repo (np. ARR: 19 mld USD repo) dostawał D/E = 0.
_SEC_FUNDING = ["SecuritiesSoldUnderAgreementsToRepurchase", "FederalHomeLoanBankAdvances",
                "OtherShortTermBorrowings"]
_SEC_CASH    = ["CashAndCashEquivalentsAtCarryingValue", "Cash",
                "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"]

# ── Spółki zagraniczne (ADR, raporty 20-F/40-F) ──────────────
# Dotąd raport bez taksonomii us-gaap albo w walucie innej niż USD -> "ifrs_lub_brak_usgaap" -> Yahoo,
# a Yahoo .info dla ADR-ów często pada (429) -> spółka na liście bez sektora i fundamentów.
# Teraz: taksonomia ifrs-full + waluta sprawozdania wykrywana automatycznie (ARS, IDR, CNY, ...).
# 20-F/40-F to raporty ROCZNE -> EPS TTM = ostatni rok obrotowy, EPS YoY = rok do roku,
# EPS QoQ zwykle brak (SEC nie zbiera XBRL z kwartalnych 6-K).
# Wskaźniki (QR, D/E, marża, ROIC) są niezależne od waluty. EPS i przychody zostają w walucie
# sprawozdania (pole fin_currency) i dotyczą akcji ZWYKŁEJ, nie ADR -> kapitalizacja z Yahoo fast_info.
SEC_FOREIGN_FORMS          = ("20-F", "40-F", "20-F/A", "40-F/A")
SEC_PARSER_VERSION         = 5     # zmiana -> rekordy i odmowy policzone starszym parserem pobieramy ponownie
SEC_MAX_STALE_DAYS_FOREIGN = 500   # raport roczny publikowany do 4 mies. po końcu roku obrotowego

_SEC_CONCEPTS = {
    "us-gaap": {
        "revenue": _SEC_REVENUE, "cogs": _SEC_COGS, "eps": _SEC_EPS, "gp": ["GrossProfit"],
        "op": ["OperatingIncomeLoss"], "tax": ["IncomeTaxExpenseBenefit"], "pretax": _SEC_PRETAX,
        "ni": ["NetIncomeLossAvailableToCommonStockholdersBasic", "NetIncomeLoss", "ProfitLoss"],
        "assets": ["Assets"], "cl": ["LiabilitiesCurrent"], "ca": ["AssetsCurrent"],
        "inv": ["InventoryNet", "InventoryGross"], "cash": _SEC_CASH, "equity": _SEC_EQUITY,
        "liabilities": "Liabilities",
    },
    "ifrs-full": {
        "revenue": ["Revenue", "RevenueFromContractsWithCustomers", "RevenueFromSaleOfGoods"],
        "cogs": ["CostOfSales"],
        "eps": ["DilutedEarningsLossPerShare", "BasicEarningsLossPerShare",
                "BasicAndDilutedEarningsLossPerShare"],
        "gp": ["GrossProfit"], "op": ["ProfitLossFromOperatingActivities"],
        "tax": ["IncomeTaxExpenseContinuingOperations"], "pretax": ["ProfitLossBeforeTax"],
        "ni": ["ProfitLossAttributableToOwnersOfParent", "ProfitLoss"],
        "assets": ["Assets"], "cl": ["CurrentLiabilities"], "ca": ["CurrentAssets"],
        "inv": ["Inventories"], "cash": ["CashAndCashEquivalents"],
        "equity": ["EquityAttributableToOwnersOfParent", "Equity"],
        "liabilities": "Liabilities",
    },
}
# Dług IFRS: (pozycja zbiorcza, [składniki do zsumowania, gdy brak zbiorczej])
_IFRS_DEBT_NONCURRENT = ("NoncurrentPortionOfNoncurrentBorrowings", ["LongtermBorrowings"])
_IFRS_DEBT_CURRENT    = ("CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings",
                         ["ShorttermBorrowings", "CurrentPortionOfLongtermBorrowings"])
_IFRS_LEASES          = ("LeaseLiabilities", ["NoncurrentLeaseLiabilities", "CurrentLeaseLiabilities"])


def _sec_pick_taxonomy(facts):
    """
    (taksonomia, waluta sprawozdania, czy_raport_zagraniczny) albo (None, None, False).
    us-gaap ma pierwszeństwo (jak dotąd). Waluta = jednostka pozycji Assets z najświeższym bilansem.
    """
    for tx in ("us-gaap", "ifrs-full"):
        units = (facts["facts"].get(tx) or {}).get("Assets", {}).get("units") or {}
        best = None
        for cur, rows in units.items():
            if not rows or "/" in cur:
                continue
            latest = max(rows, key=lambda r: r.get("end") or "")
            if best is None or (latest.get("end") or "") > best[1]:
                best = (cur, latest.get("end") or "", latest.get("form") or "")
        if best:
            cur, _end, form = best
            foreign = tx == "ifrs-full" or cur != "USD" or form in SEC_FOREIGN_FORMS
            return tx, cur, foreign
    return None, None, False


def _sec_annual_pair(facts, concepts, unit, taxonomy):
    """Dwa ostatnie pełne lata obrotowe [(end, val), ...] malejąco – do EPS YoY z raportów rocznych."""
    for c in concepts:
        rows = [r for r in _sec_facts(facts, c, unit, taxonomy)
                if r.get("start") and 350 <= _days(r["start"], r["end"]) <= 380]
        if rows:
            rows.sort(key=lambda r: r["end"], reverse=True)
            return [(r["end"], float(r["val"])) for r in rows[:2]]
    return []


def _ifrs_sum(facts, group, end, cur):
    """Pozycja zbiorcza IFRS albo suma jej składników na dany dzień bilansowy (None = brak danych)."""
    total_c, parts = group
    v = _sec_instant_at(facts, [total_c], end, cur, "ifrs-full")
    if v is not None:
        return v
    vals = [_sec_instant_at(facts, [p], end, cur, "ifrs-full") for p in parts]
    vals = [x for x in vals if x is not None]
    return sum(vals) if vals else None


def _usgaap_debt(facts, bs_end, cur, eq, cl):
    """Dług jak "Total Debt" w Yahoo (us-gaap): kredyty i obligacje + leasing finansowy + repo."""
    ltd_total = _sec_instant_at(facts, ["LongTermDebt", "DebtLongtermAndShorttermCombinedAmount"], bs_end, cur)
    if ltd_total is None:
        ltd_nc = _sec_instant_at(facts, ["LongTermDebtNoncurrent",
                                         "LongTermDebtAndCapitalLeaseObligations"], bs_end, cur)
        ltd_c  = _sec_instant_at(facts, ["LongTermDebtCurrent", "DebtCurrent",
                                         "LongTermDebtAndCapitalLeaseObligationsCurrent"], bs_end, cur)
        ltd_total = None if ltd_nc is None and ltd_c is None else (ltd_nc or 0.0) + (ltd_c or 0.0)
    if ltd_total is None:
        # Brak pozycji zbiorczej -> suma składników (każdy typ długu liczony raz)
        parts = []
        for nc, c in _SEC_DEBT_PARTS:
            for concept in (nc, c):
                if concept is None:
                    continue
                v = _sec_instant_at(facts, [concept], bs_end, cur)
                if v:
                    parts.append(v)
        ltd_total = sum(parts) if parts else None
    std = sum(v for v in (_sec_instant_at(facts, ["ShortTermBorrowings"], bs_end, cur),
                          _sec_instant_at(facts, ["CommercialPaper"], bs_end, cur)) if v)
    fin_lease = sum(v for v in (_sec_instant_at(facts, ["FinanceLeaseLiabilityNoncurrent"], bs_end, cur),
                                _sec_instant_at(facts, ["FinanceLeaseLiabilityCurrent"], bs_end, cur)) if v)
    funding = sum(v for v in (_sec_instant_at(facts, [c], bs_end, cur) for c in _SEC_FUNDING) if v)
    debt = None
    if ltd_total is not None or std or fin_lease or funding:
        debt = (ltd_total or 0.0) + std + fin_lease + funding
    elif eq is not None and cl is not None and _sec_facts(facts, "Liabilities", cur):
        # Bilans z podziałem na bieżące/długoterminowe i brak pozycji dłużnych = brak długu odsetkowego.
        # Bilans BEZ podziału (banki, ubezpieczyciele, REIT-y) -> D/E nieznane (None), a nie fałszywe 0.
        debt = 0.0
    return debt


def _ifrs_debt(facts, bs_end, cur, eq, cl):
    """Dług IFRS: kredyty i pożyczki (długo- + krótkoterminowe) + zobowiązania leasingowe (IFRS 16)."""
    tx = "ifrs-full"
    loans_total = _sec_instant_at(facts, ["Borrowings"], bs_end, cur, tx)
    if loans_total is not None:
        parts = [loans_total]
    else:
        parts = [_ifrs_sum(facts, _IFRS_DEBT_NONCURRENT, bs_end, cur),
                 _ifrs_sum(facts, _IFRS_DEBT_CURRENT, bs_end, cur)]
    parts.append(_ifrs_sum(facts, _IFRS_LEASES, bs_end, cur))
    parts = [v for v in parts if v is not None]
    if parts:
        return sum(parts)
    if eq is not None and cl is not None and _sec_facts(facts, "Liabilities", cur, tx):
        return 0.0          # bilans z podziałem i brak pozycji dłużnych = brak długu odsetkowego
    return None             # bilans bez podziału (banki, ubezpieczyciele) -> D/E nieznane


def _sec_fix_share_scale(avg, others, facts, C, cur, eps_unit, tx):
    """Średnia liczba akcji zgłoszona w złej skali (TBLA, RPAY: 1000x za duża; TEM, VPG: 1000x za mała).
    Zostaje bez zmian, gdy potwierdza ją inna świeża liczba akcji (others). Wzorzec: mediana zysk netto / EPS
    z ostatnich 8 kwartałów (pojedynczy błędny EPS jej nie zmienia). Korygujemy tylko różnicę rzędu 1000x."""
    if any(1 / 3 <= avg / o <= 3 for o in others):
        return avg
    ni  = dict(_sec_duration_series(facts, C["ni"], cur, tx)[0])
    eps = dict(_sec_duration_series(facts, C["eps"], eps_unit, tx)[0])
    implied = [abs(ni[e] / eps[e]) for e in sorted(set(ni) & set(eps), reverse=True)[:8] if ni[e] and abs(eps[e]) >= 0.01]
    if len(implied) < 2:
        return avg
    ratio = avg / float(np.median(implied))
    if 300 <= ratio <= 3000:
        return avg / 1000
    if 1 / 3000 <= ratio <= 1 / 300:
        return avg * 1000
    return avg


def _sec_is_investment_co(facts, tx, cur, bs_end):
    """BDC / fundusz: raportuje NAV na akcję (us-gaap NetAssetValuePerShare) w ostatnim bilansie."""
    if tx != "us-gaap":
        return False
    for r in _sec_facts(facts, "NetAssetValuePerShare", f"{cur}/shares", tx):
        if not r.get("start") and abs(_days(r["end"], bs_end)) <= 120:
            return True
    return False


def sec_parse_companyfacts(facts):
    """
    Liczy pola w TYM SAMYM formacie co ścieżka Yahoo (_fetch_fundamentals).
    Zwraca dict z metrykami albo None + powód, gdy dane się nie nadają.
    """
    if not facts or "facts" not in facts:
        return None, "brak_facts"
    tx, cur, foreign = _sec_pick_taxonomy(facts)
    if tx is None:
        return None, "ifrs_lub_brak_usgaap"     # brak bilansu w us-gaap i ifrs-full -> Yahoo
    C = _SEC_CONCEPTS[tx]
    eps_unit = f"{cur}/shares"

    rev_q, rev_a = _sec_duration_series(facts, C["revenue"], cur, tx)
    eps_q, eps_a = _sec_duration_series(facts, C["eps"], eps_unit, tx)
    gp_q,  gp_a  = _sec_duration_series(facts, C["gp"], cur, tx)
    cogs_q, cogs_a = _sec_duration_series(facts, C["cogs"], cur, tx)
    op_q,  op_a  = _sec_duration_series(facts, C["op"], cur, tx)
    tax_q, tax_a = _sec_duration_series(facts, C["tax"], cur, tx)
    pt_q,  pt_a  = _sec_duration_series(facts, C["pretax"], cur, tx)

    # Bilans: najnowszy dzień bilansowy wg aktywów; reszta pozycji z tego samego dnia
    assets, bs_end = _sec_instant(facts, C["assets"], cur, tx)
    if bs_end is None:
        return None, "brak_bilansu"
    max_stale = SEC_MAX_STALE_DAYS_FOREIGN if foreign else SEC_MAX_STALE_DAYS
    if _days(bs_end, pd.Timestamp.now()) > max_stale:
        return None, "dane_nieaktualne"

    def _ttm(quarters, annual):
        """TTM tylko z okresu bliskiego bilansowi; starsze = brak danych (AMZN: zysk brutto z 2009)."""
        v, e = _sec_ttm(quarters, annual)
        return (None, None) if e and _days(e, bs_end) > SEC_MAX_FLOW_LAG_DAYS else (v, e)

    def _ttm_fresh(key, quarters, annual):
        """Jak _ttm, ale gdy wynik jest starszy niż bilans, próbuje policzyć świeższy (_sec_ttm_rolled).
        EPS i zysk netto celowo tędy nie idą: split zmieniłby liczbę akcji między rokiem a bieżącymi miesiącami."""
        v, e = _ttm(quarters, annual)
        if e and e >= bs_end:
            return v, e
        return _sec_ttm_rolled(facts, C[key], cur, tx, e or "", bs_end,
                               non_negative=key in ("revenue", "cogs")) or (v, e)

    sales, sales_end = _ttm_fresh("revenue", rev_q, rev_a)
    eps_ttm, _ = _ttm(eps_q, eps_a)
    if sales is None and eps_ttm is None:
        return None, "brak_przychodow_i_eps"

    cl   = _sec_instant_at(facts, C["cl"], bs_end, cur, tx)
    ca   = _sec_instant_at(facts, C["ca"], bs_end, cur, tx)
    inv  = _sec_instant_at(facts, C["inv"], bs_end, cur, tx) or 0.0
    cash = _sec_instant_at(facts, C["cash"], bs_end, cur, tx) or 0.0
    eq   = _sec_instant_at(facts, C["equity"], bs_end, cur, tx)

    # Dług jak "Total Debt" w Yahoo (us-gaap albo IFRS)
    debt = (_ifrs_debt if tx == "ifrs-full" else _usgaap_debt)(facts, bs_end, cur, eq, cl)

    # Quick Ratio
    qr = round((ca - inv) / cl, 2) if ca is not None and cl and cl > 0 else None

    # Debt/Equity
    de = round(debt / eq, 3) if debt is not None and eq and eq > 0 else None

    # Marża brutto (TTM, a gdy brak – rok obrotowy); licznik i mianownik z tego samego okresu
    def _gross_margin(rev, gross, cost):
        (r, r_end), (g, g_end) = rev, gross
        if g is None or g_end != r_end:
            k, k_end = cost
            g = r - k if k is not None and r and k_end == r_end else None
        return round(g / r, 4) if g is not None and r else None

    gm = _gross_margin((sales, sales_end), _ttm_fresh("gp", gp_q, gp_a), _ttm_fresh("cogs", cogs_q, cogs_a))
    # Przychody świeższe niż koszty (AEHL) albo zysk brutto większy od przychodów (HCTI: rok zgłoszony w złej skali)
    # -> marża z ostatniego wspólnego okresu, jak bez uzupełniania
    if gm is None or gm > 1:
        gm = _gross_margin(_ttm(rev_q, rev_a), _ttm(gp_q, gp_a), _ttm(cogs_q, cogs_a))

    # ROIC = EBIT*(1-t) / (aktywa - zob. bieżące - gotówka) – ten sam wzór co _calc_roic
    roic = None
    ebit, _ = _ttm_fresh("op", op_q, op_a)
    if ebit is not None:
        tax_rate = 0.21
        (tp, tp_end), (pt, pt_end) = _ttm_fresh("tax", tax_q, tax_a), _ttm_fresh("pretax", pt_q, pt_a)
        if tp_end != pt_end:        # podatek i zysk z różnych okresów -> stawka jak bez uzupełniania
            (tp, _), (pt, _) = _ttm(tax_q, tax_a), _ttm(pt_q, pt_a)
        if tp and pt and pt != 0:
            tax_rate = max(0.0, min(0.5, tp / pt))
        ic = assets - (cl or 0.0) - cash
        # ic < 5% aktywów (gotówka ~ aktywa - zob. bieżące) -> ROIC bez sensu (POWL: 11 500%) -> None
        if ic > 0 and assets and ic >= SEC_MIN_IC_SHARE * assets:
            roic = round(ebit * (1 - tax_rate) / ic, 4)

    # EPS kwartalny: q0 ostatni, q1 poprzedni (~3 mies. wcześniej), q4 rok wcześniej (dopasowanie po dacie)
    def _near(end, days_back):
        target = pd.Timestamp(end) - pd.Timedelta(days=days_back)
        for e, v in eps_q:
            if abs((pd.Timestamp(e) - target).days) <= 20:
                return v
        return None
    q0 = eps_q[0][1] if eps_q else None
    q1 = _near(eps_q[0][0], 91) if eps_q else None
    q4 = _near(eps_q[0][0], 365) if eps_q else None

    def _pct(new, old):
        if new is None or old is None or old == 0:
            return None
        return round((new - old) / abs(old) * 100, 1)

    eps_yoy = _pct(q0, q4)
    if foreign and eps_yoy is None:
        # 20-F/40-F: brak kwartałów -> EPS YoY = ostatni rok obrotowy vs poprzedni
        ap = _sec_annual_pair(facts, C["eps"], eps_unit, tx)
        if len(ap) == 2 and 330 <= _days(ap[1][0], ap[0][0]) <= 400:
            eps_yoy = _pct(ap[0][1], ap[1][1])

    # Liczba akcji -> kapitalizacja (cena z W1). Spółki wieloklasowe (np. Class A/B) raportują
    # `dei` per klasa albo przestają go podawać (Mastercard: ostatni wpis z 2010), więc bierzemy
    # NAJWIĘKSZĄ ze ŚWIEŻYCH (<= 200 dni od bilansu) wartości: dei, CommonStockSharesOutstanding,
    # średnia rozwodniona liczba akcji z ostatniego kwartału (obejmuje wszystkie klasy).
    cands = []
    v, e = _sec_instant(facts, ["EntityCommonStockSharesOutstanding"], unit="shares", taxonomy="dei")
    if v and _days(e, bs_end) <= 200:
        cands.append(v)
    v, e = _sec_instant(facts, ["CommonStockSharesOutstanding"], unit="shares")
    if v and _days(e, bs_end) <= 200:
        cands.append(v)
    sq, _sa = _sec_duration_series(facts, ["WeightedAverageNumberOfDilutedSharesOutstanding",
                                           "WeightedAverageNumberOfSharesOutstandingBasic"], unit="shares")
    if sq and _days(sq[0][0], bs_end) <= 200 and sq[0][1] > 0:
        cands.append(_sec_fix_share_scale(sq[0][1], cands, facts, C, cur, eps_unit, tx))
    shares = max(cands) if cands else None

    # EPS po splicie: Q4 = rok - Q1..Q3 miesza liczby akcji sprzed i po splicie (EPS dodatni przy stracie; BKNG 168
    # zamiast ~9,5). Gdy EPS ma inny znak niż zysk netto TTM albo różni się od zysku na akcję ponad 3x, bierzemy
    # zysk netto / liczba akcji (bez liczby akcji, np. 20-F, tylko znak: ±0,01). Zmiany kwartalne EPS wtedy pomijamy,
    # bo porównywałyby różne liczby akcji.
    ni, _ = _ttm(*_sec_duration_series(facts, C["ni"], cur, tx))
    if eps_ttm is not None and ni:
        per_share = ni / shares if shares else math.copysign(0.01, ni)
        if eps_ttm * per_share < 0 or (shares and (abs(per_share) >= 0.05 or abs(eps_ttm) >= 1) and
                                       not 1 / 3 <= abs(eps_ttm / per_share) <= 3):
            eps_ttm = per_share
            if abs(eps_ttm) < 0.01:                   # po zaokrągleniu do 2 miejsc ma zostać znak
                eps_ttm = math.copysign(0.01, eps_ttm)
            q0 = q1 = q4 = eps_yoy = None

    return {
        "eps_ttm":       round(eps_ttm, 2) if eps_ttm is not None else None,
        "sales_ttm_mln": round(sales / 1e6, 1) if sales is not None else None,
        "quick_ratio":   qr,
        "roic":          roic,
        "debt_equity":   de,
        "gross_margin":  gm,
        "eps_q0":  round(q0, 4) if q0 is not None else None,
        "eps_q1":  round(q1, 4) if q1 is not None else None,
        "eps_q4":  round(q4, 4) if q4 is not None else None,
        "eps_qoq": _pct(q0, q1),
        "eps_yoy": eps_yoy,
        "_shares": shares,
        "_entity": facts.get("entityName"),
        "_bs_end": bs_end,
        "_foreign": foreign,
        "_currency": cur,
        "_investment_co": _sec_is_investment_co(facts, tx, cur, bs_end),
    }, "ok"


# ── Profil spółki: nazwa, sektor (SIC -> sektory jak w Yahoo), kraj ──

def _sic_to_sector(sic):
    """Kod SIC (SEC) -> nazwa sektora w konwencji Yahoo (spójnie ze spółkami EU)."""
    try:
        s = int(sic)
    except Exception:
        return "--"
    if 6798 == s or 6500 <= s <= 6553:                      return "Real Estate"
    if 6000 <= s <= 6799:                                   return "Financial Services"
    if 4900 <= s <= 4991:                                   return "Utilities"
    if 4800 <= s <= 4899 or 2710 <= s <= 2799 or 7810 <= s <= 7841: return "Communication Services"
    if 7370 <= s <= 7379 or 3570 <= s <= 3579 or 3660 <= s <= 3679 or 3820 <= s <= 3829 \
            or s == 3695:                                   return "Technology"
    if 2830 <= s <= 2836 or 3840 <= s <= 3851 or 8000 <= s <= 8099 or 8731 == s \
            or 5122 == s:                                   return "Healthcare"
    if 1300 <= s <= 1389 or 2900 <= s <= 2999 or 1200 <= s <= 1241 \
            or 4610 <= s <= 4619 or 5170 <= s <= 5172:      return "Energy"
    if 2840 <= s <= 2844:                                   return "Consumer Defensive"
    if 1000 <= s <= 1099 or 1400 <= s <= 1499 or 2600 <= s <= 2699 or 2800 <= s <= 2829 \
            or 2845 <= s <= 2899 or 3300 <= s <= 3399 or 2400 <= s <= 2499 \
            or 3220 <= s <= 3299:                           return "Basic Materials"
    if 100 <= s <= 999 or 2000 <= s <= 2199 or 5400 <= s <= 5499 or 5140 <= s <= 5149 \
            or 5180 <= s <= 5199 or s in (5912, 2844):      return "Consumer Defensive"
    if 2200 <= s <= 2399 or 2500 <= s <= 2599 or 3710 <= s <= 3716 or 3750 <= s <= 3751 \
            or 3940 <= s <= 3949 or 5000 <= s <= 5099 and s in (5013, 5020, 5090) \
            or 5200 <= s <= 5399 or 5500 <= s <= 5999 or 7000 <= s <= 7099 or 7900 <= s <= 7999 \
            or 3630 <= s <= 3639 or 3650 <= s <= 3652 or 1520 <= s <= 1531 or 8200 <= s <= 8299:
        return "Consumer Cyclical"
    if 1500 <= s <= 1799 or 3400 <= s <= 3569 or 3580 <= s <= 3599 or 3700 <= s <= 3799 \
            or 3800 <= s <= 3819 or 3830 <= s <= 3839 or 4000 <= s <= 4799 or 5000 <= s <= 5099 \
            or 7300 <= s <= 7369 or 7380 <= s <= 7389 or 8700 <= s <= 8748 \
            or 3000 <= s <= 3219 or 3600 <= s <= 3629:      return "Industrials"
    return "--"


def _sec_profile(cik):
    """Nazwa, sektor, kraj z SEC submissions (cache 30 dni)."""
    p = SEC_PROFILE_DIR / f"{cik}.json"
    prof = _sec_read_cache(p, SEC_PROFILE_TTL_H)
    if prof is not None:
        return prof
    sub = _sec_get_json(f"https://data.sec.gov/submissions/CIK{cik:010d}.json")
    if not sub:
        return None
    biz = (sub.get("addresses") or {}).get("business") or {}
    foreign = biz.get("isForeignLocation") in (1, "1", True)
    country = (biz.get("stateOrCountryDescription") or "--") if foreign else "United States"
    prof = {"name": sub.get("name"), "sic": sub.get("sic"),
            "sic_desc": sub.get("sicDescription"),
            "sector": _sic_to_sector(sub.get("sic")), "country": country}
    _sec_write_cache(p, prof)
    return prof


def _fetch_fundamentals_sec(symbol, weekly_data):
    """
    Fundamenty z SEC w formacie identycznym jak _fetch_fundamentals (Yahoo).
    Zwraca dict, {"_rejected": ...} albo None (= użyj Yahoo).
    Wynik (także odrzucenie i "brak w SEC") trafia do osobnego cache SEC.
    """
    if not _sec_state.get("enabled"):
        return None
    cpath = SEC_CACHE_DIR / f"{symbol.replace('/', '_')}.json"
    cached = _sec_read_cache(cpath, SEC_CACHE_TTL_H)
    if cached is not None:
        if "_sec_unavailable" in cached:
            # Wpisy sprzed obsługi IFRS/walut (bez "_v") dla powodów, które nowa wersja
            # potrafi obsłużyć -> ignorujemy i pobieramy ponownie (jednorazowo).
            if cached.get("_v") != SEC_PARSER_VERSION and \
                    cached["_sec_unavailable"] not in ("brak_cik", "brak_companyfacts"):
                cached = None
            else:
                return None
        elif "_rejected" not in cached and cached.pop("_v", None) != SEC_PARSER_VERSION:
            cached = None                    # liczby ze starszego parsera (cache żyje 72 h)
    if cached is not None:
        if "_rejected" not in cached:
            cached["_from_cache"] = True     # jak rekordy z cache Yahoo (ten sam kształt wiersza)
        return cached

    cik = _sec_cik_map.get(symbol.upper().replace(".", "-"))
    if cik is None:
        _sec_note("brak_cik")
        _sec_write_cache(cpath, {"_sec_unavailable": "brak_cik"})
        return None

    facts = _sec_get_json(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json")
    if facts is None:
        if getattr(_sec_tls, "status", None) == 404:   # spółka bez danych XBRL – zapamiętujemy
            _sec_note("brak_companyfacts")
            _sec_write_cache(cpath, {"_sec_unavailable": "brak_companyfacts"})
        else:                                          # awaria HTTP – bez cache, spróbujemy jutro
            _sec_note("blad_http")
        return None
    m, reason = sec_parse_companyfacts(facts)
    if m is None:
        _sec_note(reason)
        _sec_write_cache(cpath, {"_sec_unavailable": reason, "_v": SEC_PARSER_VERSION})
        return None

    price  = weekly_data.get("w_price")
    vol    = weekly_data.get("w_avg_vol")
    shares = m.pop("_shares")
    foreign  = m.pop("_foreign", False)
    fin_cur  = m.pop("_currency", "USD")
    if m.pop("_investment_co", False) and EXCLUDE_FUNDS:
        _sec_note("bdc_fundusz")
        rej = {"_rejected": "fund"}
        _sec_write_cache(cpath, rej)
        return rej
    if foreign:
        # ADR: liczba akcji ZWYKŁYCH z SEC x cena ADR != kapitalizacja (ADR = 2, 10, 100 akcji...)
        # -> kapitalizacja z Yahoo fast_info (lekkie zapytanie, zwykle przechodzi, gdy .info dostaje 429)
        if not price or not vol:
            _sec_note("brak_ceny_akcji_lub_wolumenu")
            return None
        cap = _foreign_market_cap(symbol)
        if not cap:
            _sec_note("zagr_brak_kapitalizacji")
            return None                     # bez cache -> dotychczasowa ścieżka Yahoo
        _sec_note("zagr_20F_ok")
    elif not price or not shares or not vol:
        _sec_note("brak_ceny_akcji_lub_wolumenu")
        return None                         # bez cache – może jutro W1 będzie kompletne
    else:
        cap = shares * price
    if cap < MIN_MARKET_CAP:
        rej = {"_rejected": "cap"}
        if CACHE_REJECTED:
            _sec_write_cache(cpath, rej)
        return rej
    if vol < MIN_VOLUME:
        rej = {"_rejected": "vol"}
        if CACHE_REJECTED:
            _sec_write_cache(cpath, rej)
        return rej

    prof = _sec_profile(cik) or {}
    # Spójność z dotychczasowymi raportami: nazwa/sektor/kraj z (nawet przeterminowanego)
    # cache Yahoo tej spółki, jeśli jest – SIC to tylko przybliżenie sektorów Yahoo.
    y = _yahoo_profile_from_cache(symbol)
    if y:
        prof = {**prof, **y}
    high52 = weekly_data.get("w_high_52w")
    rec = {
        "ticker": symbol,
        "name": prof.get("name") or m.pop("_entity", None) or symbol,
        "country": prof.get("country") or "--",
        "sector": prof.get("sector") or "--",
        "price": round(price, 2), "currency": "USD",
        "high_52w": round(high52, 2) if high52 else None,
        "discount_52w": (round((high52 - price) / high52 * 100, 1) if high52 else None),
        "market_cap_mln": round(cap / 1e6, 1),
        "volume_k": round(vol / 1000, 1),
        "eps_ttm": m["eps_ttm"], "sales_ttm_mln": m["sales_ttm_mln"],
        "quick_ratio": m["quick_ratio"],
        "roic": m["roic"], "debt_equity": m["debt_equity"], "gross_margin": m["gross_margin"],
        "eps_q0": m["eps_q0"], "eps_q1": m["eps_q1"], "eps_q4": m["eps_q4"],
        "eps_qoq": m["eps_qoq"], "eps_yoy": m["eps_yoy"],
        "scanned_at": datetime.now().isoformat(),
        # Waluta EPS/przychodów ze sprawozdania. Dla raportów 20-F/40-F EPS dotyczy akcji zwykłej,
        # nie ADR – liczy się znak (>0) i dynamika, nie porównanie z ceną ADR.
        "fin_currency": fin_cur,
        "fin_report": "20-F" if foreign else "10-K/Q",
    }
    _sec_write_cache(cpath, {**rec, "_v": SEC_PARSER_VERSION})
    return rec


def _foreign_market_cap(symbol):
    """Kapitalizacja z Yahoo fast_info (USD) dla ADR-ów; None przy błędzie/limicie."""
    tkr = yf.Ticker(symbol)
    for attempt in range(2):
        fast = _read_fast_info(tkr)
        if fast and fast[1]:
            return float(fast[1])
        if attempt == 0:
            _backoff(attempt)
    return None


def _yahoo_profile_from_cache(symbol):
    """Nazwa/sektor/kraj z pliku cache Yahoo (bez sprawdzania wieku – te dane się nie starzeją)."""
    try:
        d = json.loads(_cache_path(symbol).read_text(encoding="utf-8"))
        out = {}
        if d.get("sector") not in (None, "--"):
            out["sector"] = d["sector"]
        if d.get("name") and d.get("name") != symbol:
            out["name"] = d["name"]
        if d.get("country") not in (None, "--"):
            out["country"] = d["country"]
        return out
    except Exception:
        return {}


def _sec_rejected_cached(symbol):
    """True, gdy cache SEC pamięta odrzucenie Cap/Vol (retry pass ma tego tickera pominąć)."""
    c = _sec_read_cache(SEC_CACHE_DIR / f"{symbol.replace('/', '_')}.json", SEC_CACHE_TTL_H)
    return bool(c and "_rejected" in c)


def sec_summary():
    s = _sec_state
    if not USE_SEC_EDGAR:
        return "SEC wylaczony (USE_SEC_EDGAR=False)"
    if not s.get("enabled") and s["used"] == 0:
        return "SEC nieaktywny w tym przebiegu -- wszystko z Yahoo"
    reasons = ", ".join(f"{k}:{v}" for k, v in sorted(s["reasons"].items(), key=lambda x: -x[1]))
    return (f"SEC: {s['used']} spolek z SEC, {s['fallback']} USA przez Yahoo"
            + (f" (powody: {reasons})" if reasons else "")
            + (f" | bledy HTTP: {s['http_fail']}" if s["http_fail"] else ""))


def _collect_one(symbol: str, weekly_data: dict, info_attempts: int = RETRY_ATTEMPTS) -> dict | None:
    """
    Łączy dane fundamentalne (z cache lub świeżo pobrane) z danymi tygodniowymi.
    FIX 5: fundamenty trafiają do cache na 24h – kolejne uruchomienia w tym oknie
    pomijają wywołania do Yahoo Finance dla spółek bez zmiany sygnału.
    """
    # SEC EDGAR dla spółek z USA; None = brak/awaria SEC -> dotychczasowa ścieżka Yahoo
    fund, source = None, "Yahoo"
    if USE_SEC_EDGAR and weekly_data.get("market") == "USA" and _sec_state.get("enabled"):
        fund = _fetch_fundamentals_sec(symbol, weekly_data)
        with _sec_lock:
            if fund is not None:
                _sec_state["used"] += "_rejected" not in fund
            else:
                _sec_state["fallback"] += 1
        if fund is not None:
            source = "SEC"
    # Próba odczytu z cache
    cached = None if fund is not None else _load_cache(symbol)
    if fund is not None:
        pass
    elif cached is not None:
        fund = cached
    else:
        fund = _fetch_fundamentals(symbol, info_attempts=info_attempts)
        if fund is None:
            return None
        if not fund.get("_incomplete") and ("_rejected" not in fund or CACHE_REJECTED):
            _save_cache(symbol, fund)
    if "_rejected" in fund:
        return None
    incomplete = bool(fund.get("_incomplete"))
    fund = {k: v for k, v in fund.items() if k != "_incomplete"}

    # PRICE W1: cena i 52W High z dzisiejszych danych tygodniowych zamiast 24h cache
    price, high52 = weekly_data.get("w_price"), weekly_data.get("w_high_52w")
    if price:
        fund = dict(fund)
        fund["price"] = price
        if high52 and high52 > 0:
            fund["high_52w"]     = high52
            fund["discount_52w"] = round(max(0.0, (high52 - price) / high52 * 100), 1)

    # Ryzyko liczone od bieżącej ceny (SL pochodzi z zamkniętej świecy W1)
    sl = weekly_data.get("stop_loss")
    cur = fund.get("price")
    risk_pct, stop_breached = None, False
    if sl is not None and cur:
        if cur > sl:
            risk_pct = round((cur - sl) / cur * 100, 1)
        else:
            stop_breached = True

    if weekly_data.get("market") == "USA":
        fund = _us_meta_fill(dict(fund))

    # Scalamy fundamenty z danymi tygodniowymi (sygnał SMI + Wyckoff)
    return {
        **fund,
        "market":        weekly_data["market"],
        "smi":           weekly_data["smi"],
        "smi_ema":       weekly_data["smi_ema"],
        "zone":          weekly_data["zone"],
        "signal":        weekly_data["signal"],
        "divergence_bull": weekly_data.get("divergence_bull", False),
        "divergence_desc": weekly_data.get("divergence_desc", ""),
        "vol_confirm":   weekly_data.get("vol_confirm", False),
        "rs_12m":        weekly_data.get("rs_12m", None),
        "wyckoff_score": weekly_data.get("wyckoff_score", 0),
        "wyckoff_phase": weekly_data.get("wyckoff_phase", "–"),
        "wyckoff_dist":  weekly_data.get("wyckoff_dist",  False),
        "wyckoff_dsig":  weekly_data.get("wyckoff_dsig",  []),
        "d1_signal_now":          weekly_data.get("d1_signal_now", False),
        "d1_zone_now":            weekly_data.get("d1_zone_now", "--"),
        "d1_last_cross_days_ago": weekly_data.get("d1_last_cross_days_ago", None),
        "early_signal":           weekly_data.get("early_signal", False),
        "atr_w":         weekly_data.get("atr_w"),
        "stop_loss":     sl,
        "risk_pct":      risk_pct,
        "stop_breached": stop_breached,
        "vol_projected": weekly_data.get("vol_projected", False),
        "rs_benchmark":  weekly_data.get("rs_benchmark"),
        "data_incomplete": incomplete,
        "fund_source":   source,
    }

def phase2_collect(weekly_signals):
    if not weekly_signals: return []
    candidates = list(weekly_signals.keys())
    print(f"\n[2/2] Meta + fundamenty -- {len(candidates)} tickerow "
          f"({FUNDAMENTALS_WORKERS} watkow)...")

    # Statystyki cache
    cached_all = [_load_cache(s) for s in candidates]
    cache_hits = sum(1 for c in cached_all if c is not None)
    cache_rej  = sum(1 for c in cached_all if c is not None and "_rejected" in c)
    print(f"      Cache: {cache_hits} trafien / {len(candidates)} tickerow "
          f"(w tym {cache_rej} zapamietanych odrzucen Cap/Vol)")

    results = []
    with ThreadPoolExecutor(max_workers=FUNDAMENTALS_WORKERS) as pool:
        main_attempts = 1 if FUNDAMENTALS_FAIL_FAST else RETRY_ATTEMPTS
        futures = {pool.submit(_collect_one, sym, weekly_signals[sym], main_attempts): sym
                   for sym in candidates}
        for future in as_completed(futures):
            r = future.result()
            if r: results.append(r)
    print(f"      Zebrano danych: {len(results)}")

    # RETRY PASS: (a) rekordy niekompletne, (b) tickery bez wyniku i bez wpisu w cache (błąd pobrania;
    # odrzucone Cap/Vol mają wpis w cache i są pomijane).
    got = {r["ticker"] for r in results}
    retry = sorted({r["ticker"] for r in results if r.get("data_incomplete")} |
                   {s for s in candidates if s not in got and _load_cache(s) is None
                    and not _sec_rejected_cached(s)})
    if retry:
        print(f"      Retry pass: {len(retry)} tickerow ({FUNDAMENTALS_RETRY_WORKERS} watki, "
              f"pauza {FUNDAMENTALS_RETRY_PAUSE_S}s)...")
        time.sleep(FUNDAMENTALS_RETRY_PAUSE_S)
        fixed = {}
        done_n = 0
        with ThreadPoolExecutor(max_workers=FUNDAMENTALS_RETRY_WORKERS) as pool:
            futs = {pool.submit(_collect_one, s, weekly_signals[s],
                                FUNDAMENTALS_RETRY_INFO_ATTEMPTS): s for s in retry}
            for f in as_completed(futs):
                done_n += 1
                r2 = f.result()
                if r2 and not r2.get("data_incomplete"):
                    fixed[futs[f]] = r2
                if (FUNDAMENTALS_RETRY_BREAKER_MIN and not fixed
                        and done_n >= FUNDAMENTALS_RETRY_BREAKER_MIN and done_n < len(retry)):
                    pool.shutdown(wait=False, cancel_futures=True)
                    skipped = sum(1 for g in futs if g.cancelled())
                    print(f"      Retry pass: PRZERWANY -- 0 odzyskanych po {done_n} probach "
                          f"(Yahoo blokuje), pominieto {skipped} tickerow")
                    break
        added = [t for t in fixed if t not in got]
        results = [fixed.get(r["ticker"], r) for r in results] + [fixed[t] for t in added]
        print(f"      Retry pass: odzyskano {len(fixed)}/{len(retry)} (w tym {len(added)} nowych rekordow)")
    n_inc = sum(1 for r in results if r.get("data_incomplete"))
    if n_inc:
        print(f"      [uwaga] rekordy z niekompletnymi danymi po retry: {n_inc}/{len(results)}")
    for r in results:
        r["tech_score_raw"] = _tech_score_raw(r)
        r["tech_score"]   = max(0, min(r["tech_score_raw"], 12))
        r["fuzzy_score"]  = calc_fuzzy_score(r)
        r["fuzzy_rescue"] = _fuzzy_rescue_check(r) if ENABLE_FUZZY_FILTER else False
    results.sort(key=lambda x: x.get("tech_score_raw",0), reverse=True)

    fuzzy_vals = [r["fuzzy_score"] for r in results if r.get("fuzzy_score") is not None]
    rescued    = sum(1 for r in results if r.get("fuzzy_rescue"))
    if fuzzy_vals:
        print(f"      Fuzzy Score: srednia {sum(fuzzy_vals)/len(fuzzy_vals):.1f} | "
              f"zakres {min(fuzzy_vals):.1f}-{max(fuzzy_vals):.1f} | "
              f"rescue >= {MIN_FUZZY_SCORE}: {rescued} spolek")
    return results

# ══════════════════════════════════════════════════════════════
#  FILTRY  (FIX 2 + FIX 6)
# ══════════════════════════════════════════════════════════════

def filter_main(r):
    """
    Filtr screener głównego.
    Zasada: brak danych (None) = przepuszczamy, tylko jawnie zła wartość = odrzucamy.
    FIX 6: eps <= 0 odrzucany (break-even nie liczy się jako zysk).
    FUZZY: gdy klasyczna ścieżka (wszystkie 5 progów jakościowych spełnione)
    zawodzi na dokładnie jednym progu, dopuszczamy spółkę przez fuzzy rescue
    (patrz sekcja LOGIKA ROZMYTA) zamiast twardego odrzutu. Wymaga wcześniej
    policzonego r["fuzzy_rescue"] w phase2_collect.
    """
    if r["signal"] not in ("Strong BUY", "Turning Up"):
        return False

    # Cena – opcjonalna górna granica
    price = r.get("price")
    if price is not None and price > MAX_PRICE:
        return False

    # FIX 6 – EPS: jeśli dostępne, musi być dodatnie (>0, nie >=0)
    # EPS nie wchodzi do fuzzy rescue – brak zysku jest twardym dyskwalifikatorem.
    eps = r.get("eps_ttm")
    if eps is not None and eps <= 0:
        return False

    # Pięć progów jakościowych (Quick Ratio, Discount, ROIC, Debt/Equity,
    # Gross Margin) – klasyczna ścieżka wymaga spełnienia wszystkich naraz.
    if all(_hard_quality_checks(r).values()):
        return True

    # FUZZY RESCUE: dokładnie jeden z powyższych progów zawiódł, ale łączna
    # ocena rozmyta (fuzzy_score) jest mimo to wysoka -> wpuszczamy spółkę.
    return bool(r.get("fuzzy_rescue"))

# ══════════════════════════════════════════════════════════════
#  SCORING TECHNICZNY  (FIX 4 – ważony)
# ══════════════════════════════════════════════════════════════

def calc_tech_score(sig: dict) -> int:
    """Scoring do wyświetlania (klip 0-12). Do sortowania używaj _tech_score_raw."""
    return max(0, min(_tech_score_raw(sig), 12))


def _tech_score_raw(sig: dict) -> int:
    """
    SORT RAW: surowa suma bez klipu (max 22) – przy klipie do 12 wiele spółek
    dostawało ten sam wynik i ranking tracił rozdzielczość.
    Ważony scoring techniczny oparty na SCORE_WEIGHTS.
    FIX 4:
      – Każdy składnik ma wagę proporcjonalną do wartości predykcyjnej.
      – Kara wyckoff_dist podniesiona z -1 do -3 (dystrybucja = silny negatyw).
      – Max nadal klipowany do 12 dla wstecznej kompatybilności wyświetlania.
    EPS Growth (propozycja 6):
      – +1 za EPS QoQ >= +15% (wzrost zysku, nie tylko jego obecność).
      – Próg 15% celowo wyższy niż sam EPS>0, żeby nagradzać rzeczywistą akcelerację.
    """
    score = 0
    W = SCORE_WEIGHTS

    # Sygnał bazowy
    sig_type = sig.get("signal", "")
    if sig_type == "Strong BUY":
        score += W["strong_buy"]
    elif sig_type == "BUY":
        score += W["buy"]

    # Strefa SMI
    zone = sig.get("zone", "")
    if zone == "OVERSOLD":
        score += W["oversold"]
    elif zone == "Bearish":
        score += W["bearish"]

    # Potwierdzenia jakościowe
    if sig.get("divergence_bull"):
        score += W["divergence"]
    if sig.get("vol_confirm"):
        score += W["vol_confirm"]

    # Fundamenty
    if (sig.get("eps_ttm") or 0) > 0:
        score += W["eps_positive"]
    # EPS Growth: nagradzamy silną akcelerację zysku (QoQ >= +15%)
    eps_qoq = sig.get("eps_qoq")
    if eps_qoq is not None and eps_qoq >= 15:
        score += W["eps_growth_strong"]
    if (sig.get("quick_ratio") or 0) >= MIN_QUICK:
        score += W["qr_ok"]
    roic = sig.get("roic")
    if roic is not None and roic >= MIN_ROIC:
        score += W["roic"]

    # O'Neil RS
    rs = sig.get("rs_12m")
    if rs is not None and rs >= RS_MIN_OUTPERFORM:
        score += W["rs_outperform"]

    # Wyckoff
    wyk = sig.get("wyckoff_score", 0)
    if wyk >= 4 and not sig.get("wyckoff_dist"):
        score += W["wyckoff_high"]
    if sig.get("wyckoff_dist"):
        score += W["wyckoff_dist"]   # wartość ujemna (-3)

    return score

# ══════════════════════════════════════════════════════════════
#  LOGIKA ROZMYTA (FUZZY) – dodatkowy filtr
# ══════════════════════════════════════════════════════════════
#
# filter_main() ocenia jakość fundamentalną pięcioma twardymi progami AND:
# spółka ze wskaźnikiem 0.1 punktu procentowego pod progiem (np. ROIC=14.9%
# zamiast wymaganych 15%) jest odrzucana identycznie jak spółka z ROIC=2%.
# Fuzzy nie zastępuje tej logiki – dokłada do niej ścieżkę ratunkową: gdy
# zawodzi dokładnie JEDEN z pięciu progów, liczymy ciągłą ocenę jakości
# (fuzzy_score, 0-100) opartą na stopniach przynależności zamiast 0/1,
# i wpuszczamy spółkę mimo to, jeśli fuzzy_score >= MIN_FUZZY_SCORE.

def _fuzzy_high(x, low, high):
    """
    Rosnąca funkcja przynależności (shoulder): 0 dla x<=low, 1 dla x>=high,
    liniowo pomiędzy. Używana tam, gdzie "wyżej = lepiej" (ROIC, Gross
    Margin, Discount, Quick Ratio, RS 12M, EPS QoQ). Zwraca None -> 0.0.
    """
    if x is None:
        return 0.0
    if x <= low:
        return 0.0
    if x >= high:
        return 1.0
    return (x - low) / (high - low)

def _fuzzy_low(x, low, high):
    """
    Malejąca funkcja przynależności (shoulder): 1 dla x<=low, 0 dla x>=high,
    liniowo pomiędzy. Używana tam, gdzie "niżej = lepiej" (Debt/Equity).
    """
    if x is None:
        return 0.0
    if x <= low:
        return 1.0
    if x >= high:
        return 0.0
    return (high - x) / (high - low)

# Zakresy (kierunek, low, high) dla każdej metryki wchodzącej do fuzzy_score.
# "high" = rosnąca funkcja przynależności (wyżej = lepiej), "low" = malejąca
# (niżej = lepiej, tylko Debt/Equity). Progi rozstawione WOKÓŁ twardego progu
# z filter_main (np. ROIC: twardy próg 15%, fuzzy rośnie od 5% do 25%) –
# spółka dokładnie na progu dostaje ok. 0.5 przynależności, a nie 0 albo 1.
_FUZZY_RANGES = {
    "discount_52w": ("high", 15,   45),
    "roic":         ("high", 0.05, 0.25),
    "debt_equity":  ("low",  0.3,  1.8),
    "gross_margin": ("high", 0.15, 0.50),
    "quick_ratio":  ("high", 0.5,  1.5),
    "rs_12m":       ("high", 0.9,  1.3),
    "eps_qoq":      ("high", -10,  25),
}

def _fuzzy_degree(key: str, value) -> float:
    """Stopień przynależności [0,1] jednej metryki wg jej wpisu w _FUZZY_RANGES."""
    direction, low, high = _FUZZY_RANGES[key]
    fn = _fuzzy_high if direction == "high" else _fuzzy_low
    return fn(value, low, high)

def calc_fuzzy_score(r: dict) -> float | None:
    """
    Rozmyta (fuzzy logic) ocena jakości fundamentalnej spółki, skala 0-100.
    Każda metryka ma stopień przynależności w [0,1] do "dobra"; wynik to
    ważona suma tych stopni (wagi: FUZZY_WEIGHTS), znormalizowana po
    metrykach faktycznie dostępnych (brak danych = pomijamy, nie karzemy –
    spójnie z filozofią filter_main).
    Zwraca None, gdy nie ma żadnych danych do oceny.
    """
    total_w, total_score = 0.0, 0.0
    for key, w in FUZZY_WEIGHTS.items():
        raw = r.get(key)
        if raw is None:
            continue
        total_w     += w
        total_score += w * _fuzzy_degree(key, raw)
    if total_w == 0:
        return None
    return round((total_score / total_w) * 100, 1)

def _hard_quality_checks(r: dict) -> dict:
    """
    Te same pięć twardych progów co w filter_main, w formie dict
    {nazwa: czy_spelnia}. Brak danych (None) = warunek spełniony (spójne
    z resztą filter_main: przepuszczamy, nie karzemy za brak danych).
    Używane zarówno przez filter_main, jak i przez _fuzzy_rescue_check.
    """
    return {
        "quick_ratio":  r.get("quick_ratio")  is None or r.get("quick_ratio")  >= MIN_QUICK,
        "discount_52w": r.get("discount_52w") is None or r.get("discount_52w") >= MIN_DISCOUNT_52W * 100,
        "roic":         r.get("roic")         is None or r.get("roic")         >= MIN_ROIC,
        "debt_equity":  r.get("debt_equity")  is None or r.get("debt_equity")  <= MAX_DEBT_EQUITY,
        "gross_margin": r.get("gross_margin") is None or r.get("gross_margin") >= MIN_GROSS_MARGIN,
    }

def _fuzzy_rescue_check(r: dict) -> bool:
    """
    FUZZY RESCUE – dwa warunki muszą być spełnione naraz:
      1. Dokładnie JEDEN z pięciu twardych progów jakościowych zawodzi
         (zero lub 2+ zawodzących progów -> brak ratunku; fuzzy ma łagodzić
         pojedyncze niedociągnięcie, a nie zastępować filtr jako całość).
      2. Ta konkretna zawodząca metryka jest sama w sobie "blisko" progu
         (stopień przynależności >= MIN_FUZZY_METRIC_DEGREE), ORAZ łączna
         ocena rozmyta całej spółki (fuzzy_score) >= MIN_FUZZY_SCORE.
    Warunek 2 zapobiega sytuacji, w której jedna katastrofalnie zła metryka
    (np. ROIC=2% zamiast wymaganych 15%) zostaje "ukryta" przez resztę
    idealnych wskaźników i i tak przechodzi próg łącznej oceny.
    Wymaga, by r["fuzzy_score"] było już policzone (patrz phase2_collect).
    """
    failed = [k for k, ok in _hard_quality_checks(r).items() if not ok]
    if len(failed) != 1:
        return False

    failing_key = failed[0]
    metric_degree = _fuzzy_degree(failing_key, r.get(failing_key))
    if metric_degree < MIN_FUZZY_METRIC_DEGREE:
        return False   # zawodząca metryka jest daleko od progu – to nie "near miss"

    fuzzy = r.get("fuzzy_score")
    return fuzzy is not None and fuzzy >= MIN_FUZZY_SCORE

# ══════════════════════════════════════════════════════════════
#  FORMATOWANIE
# ══════════════════════════════════════════════════════════════

def fmt_cap(mln):
    if mln is None: return "--"
    return f"{mln/1000:.1f} B" if mln >= 1000 else f"{mln:.0f} M"

def fmt_vol(k):
    if k is None: return "--"
    return f"{k/1000:.1f}M" if k >= 1000 else f"{k:.0f}K"

def fmt_pct(v):
    return f"{v*100:.1f}%" if v is not None else "--"

def na(v, suffix=""):
    return f"{v}{suffix}" if v is not None else "--"

# ══════════════════════════════════════════════════════════════
#  WSPÓLNE ELEMENTY HTML
# ══════════════════════════════════════════════════════════════

COMMON_CSS = """
  :root {
    --bg:#0b0d1a; --bg2:#11142a; --bg3:#181c35; --border:#252840;
    --text:#d0d4e8; --muted:#555d7a; --accent:#7c9ef0;
    --green:#3ecf8e; --red:#ff4560; --orange:#ff6b00; --yellow:#ffb800;
    --purple:#c471ed;
  }
  *,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
  body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
       background:var(--bg);color:var(--text);min-height:100vh}
  .page{max-width:1600px;margin:0 auto;padding:2rem}
  h1{font-size:1.5rem;font-weight:700;color:#fff;letter-spacing:-.3px}
  h2{font-size:1.05rem;font-weight:600;color:#fff;margin-bottom:1rem}
  .subtitle{font-size:.8rem;color:var(--muted);margin-top:.3rem}
  .report-nav{display:flex;gap:.6rem;margin-bottom:1.75rem;flex-wrap:wrap}
  .nav-link{background:var(--bg2);border:1px solid var(--border);border-radius:8px;
            padding:.45rem 1.1rem;font-size:.83rem;color:var(--muted);text-decoration:none;
            transition:color .15s,border-color .15s,background .15s}
  .nav-link:hover{color:#fff;border-color:var(--accent)}
  .nav-link-active{color:#fff;border-color:var(--accent);background:var(--bg3);pointer-events:none}
  .stats-bar{display:flex;flex-wrap:wrap;gap:.75rem;margin:1.5rem 0}
  .stat{background:var(--bg2);border:1px solid var(--border);border-radius:8px;
        padding:.6rem 1.1rem;min-width:110px}
  .stat-val{font-size:1.4rem;font-weight:700;color:#fff}
  .stat-val.green{color:var(--green)} .stat-val.orange{color:var(--orange)}
  .stat-val.blue{color:var(--accent)} .stat-val.purple{color:var(--purple)}
  .stat-label{font-size:.72rem;color:var(--muted);margin-top:.1rem}
  .section{background:var(--bg2);border:1px solid var(--border);border-radius:12px;
           padding:1.5rem;margin-bottom:1.5rem}
  .section-strong {border-color:#ff6b00;box-shadow:0 0 20px rgba(255,107,0,.08)}
  .section-buy    {border-color:#3ecf8e;box-shadow:0 0 20px rgba(62,207,142,.06)}
  .section-turning{border-color:#7b2ff7;box-shadow:0 0 20px rgba(196,113,237,.08)}
  .section-header{display:flex;align-items:center;gap:.6rem;margin-bottom:1.2rem}
  .section-icon{font-size:1.2rem}
  .cards-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:1rem}
  .signal-card{background:var(--bg3);border:1px solid var(--border);border-radius:10px;
               padding:1.2rem;position:relative;overflow:hidden}
  .sc-ticker{font-size:1.1rem;font-weight:700;color:#fff;letter-spacing:-.3px}
  .sc-name{font-size:.75rem;color:var(--muted);margin-top:.1rem;
           white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:200px}
  .sc-price{font-size:1.3rem;font-weight:700;color:var(--accent);margin:.7rem 0}
  .sc-row{display:flex;justify-content:space-between;font-size:.78rem;
          padding:.25rem 0;border-bottom:1px solid var(--border)}
  .sc-row span:first-child{color:var(--muted)}
  .sc-divider{height:1px;background:var(--border);margin:.5rem 0}
  .sc-stoch{display:flex;gap:.5rem;margin-top:.7rem}
  .sc-stoch-item{flex:1;background:var(--bg2);border-radius:6px;padding:.4rem .6rem;text-align:center}
  .sc-stoch-label{font-size:.65rem;color:var(--muted)}
  .sc-stoch-val{font-size:.95rem;font-weight:600;color:var(--text)}
  .sc-stoch-val.green{color:var(--green)}
  .empty{color:var(--muted);text-align:center;padding:2rem;font-size:.9rem}
  .table-wrap{overflow-x:auto}
  table{width:100%;border-collapse:collapse;font-size:.8rem}
  th{background:var(--bg3);color:var(--muted);font-weight:600;text-align:left;
     padding:.6rem 1rem;border-bottom:1px solid var(--border);white-space:nowrap}
  td{padding:.55rem 1rem;border-bottom:1px solid rgba(37,40,64,.6);vertical-align:middle}
  tr:hover td{background:rgba(255,255,255,.02)}
  .num{text-align:right;font-variant-numeric:tabular-nums}
  .name-col{max-width:160px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .smi-col{color:var(--green)}
  .ticker{font-weight:600;color:#fff;margin-right:.3rem}
  .badge-strong {background:#3d1500;color:var(--orange);font-size:.68rem;font-weight:700;
                 padding:.15rem .45rem;border-radius:3px;margin-left:.2rem}
  .badge-buy    {background:#0b2318;color:var(--green);font-size:.68rem;font-weight:700;
                 padding:.15rem .45rem;border-radius:3px;margin-left:.2rem}
  .badge-turning{background:#1a0a2e;color:var(--purple);font-size:.68rem;font-weight:700;
                 padding:.15rem .45rem;border-radius:3px;margin-left:.2rem}
  .badge-usa{background:#0d1a2e;color:var(--accent);font-size:.72rem;
             padding:.15rem .5rem;border-radius:4px;border:1px solid var(--border)}
  .badge-eu {background:#1a1a0d;color:var(--yellow);font-size:.72rem;
             padding:.15rem .5rem;border-radius:4px;border:1px solid var(--border)}
  .zone-badge{font-size:.72rem;padding:.15rem .5rem;border-radius:4px;font-weight:500}
  .zone-ob  {background:#3d0010;color:#ff4560}
  .zone-os  {background:#0b2318;color:var(--green)}
  .zone-bull{background:#0d1a2e;color:var(--accent)}
  .zone-bear{background:#1a1505;color:#ffa040}
  .badge-score-high {background:#0b2318;color:#3ecf8e;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-score-mid  {background:#0d1a2e;color:#7c9ef0;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-score-low  {background:#1a1505;color:#ffa040;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-div        {background:#1a0a2e;color:#c471ed;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-wyk-good   {background:#0a2e10;color:#3ecf8e;font-size:.65rem;font-weight:700;
                     padding:.12rem .4rem;border-radius:3px;margin-left:.3rem}
  .badge-wyk-dist   {background:#3d0a0a;color:#ff6b6b;font-size:.65rem;font-weight:700;
                     padding:.12rem .4rem;border-radius:3px;margin-left:.3rem}
  .badge-wyk-mid    {background:#0d1a2e;color:#7c9ef0;font-size:.65rem;font-weight:700;
                     padding:.12rem .4rem;border-radius:3px;margin-left:.3rem}
  .badge-d1-lead    {background:#1a2e0a;color:#9be564;font-size:.65rem;font-weight:700;
                     padding:.12rem .4rem;border-radius:3px;margin-left:.3rem}
  .badge-early      {background:#2e1a00;color:#ffb800;font-size:.68rem;font-weight:700;
                     padding:.15rem .5rem;border-radius:4px}
  .badge-mtf-high   {background:#0a2e10;color:#3ecf8e;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-mtf-mid    {background:#0d1a2e;color:#7c9ef0;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-mtf-low    {background:#1a1505;color:#ffa040;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-m-risk     {background:#3d0010;color:#ff4560;font-size:.7rem;font-weight:700;
                     padding:.18rem .55rem;border-radius:4px;border:1px solid #ff456066}
  .badge-fuzzy-high {background:#0a2e10;color:#3ecf8e;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-fuzzy-mid  {background:#0d1a2e;color:#7c9ef0;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-fuzzy-low  {background:#1a1505;color:#ffa040;font-size:.68rem;font-weight:700;
                     padding:.15rem .45rem;border-radius:3px;margin-left:.3rem}
  .badge-fuzzy-rescue{background:#2e0a2e;color:#e29bff;font-size:.68rem;font-weight:700;
                     padding:.15rem .5rem;border-radius:4px;border:1px solid #c471ed66;margin-left:.3rem}
  .badge-earn       {background:#2e2400;color:#ffd24d;font-size:.7rem;font-weight:700;
                     padding:.18rem .55rem;border-radius:4px;border:1px solid #ffd24d55;margin-right:.3rem}
  .badge-nofund     {background:#2a1a2e;color:#e08cff;font-size:.62rem;font-weight:700;
                     padding:.1rem .4rem;border-radius:3px;border:1px solid #e08cff55;margin-left:.3rem;
                     vertical-align:middle;cursor:help}
  @media(max-width:900px){.page{padding:1rem} th,td{padding:.45rem .6rem}}
"""

def _signal_cfg(sig):
    if sig == "Strong BUY":
        return "linear-gradient(90deg,#ff6b00,#ffb800)", "STRONG BUY", "#ffb800"
    if sig == "BUY":
        return "linear-gradient(90deg,#1a9e5c,#3ecf8e)", "BUY", "#3ecf8e"
    if sig == EARLY_SIGNAL_LABEL:
        return "linear-gradient(90deg,#ffb800,#9be564)", "EARLY D1", "#ffb800"
    return "linear-gradient(90deg,#7b2ff7,#c471ed)", "TURNING UP", "#c471ed"

def _zone_color(z):
    return {"OVERBOUGHT":"#ff4560","OVERSOLD":"#00e599",
            "Bullish":"#4da6ff","Bearish":"#ffa040"}.get(z,"#888")

def _zone_badge(zone):
    cls = {"OVERBOUGHT":"zone-ob","OVERSOLD":"zone-os",
           "Bullish":"zone-bull","Bearish":"zone-bear"}.get(zone,"")
    return f'<span class="zone-badge {cls}">{zone}</span>'

def _score_badge(score):
    if score is None: return ""
    cls = "badge-score-high" if score >= 7 else "badge-score-mid" if score >= 4 else "badge-score-low"
    return f'<span class="{cls}" title="Scoring techniczny">&#9733;{score}</span>'

def _div_badge(has_div, desc=""):
    if not has_div: return ""
    return f'<span class="badge-div" title="{desc or "Dywergencja bycza"}">DIV</span>'

def _wyk_badge(score, dist):
    if dist:
        return '<span class="badge-wyk-dist" title="Sygnał dystrybucji Wyckoffa">W:⚠Dist</span>'
    if score >= 4:
        labels = {4:"Spring", 5:"SOS"}
        return f'<span class="badge-wyk-good" title="Wyckoff faza C/D">W:{labels.get(score,score)}</span>'
    if score >= 2:
        labels = {2:"A+AR", 3:"FazaB"}
        return f'<span class="badge-wyk-mid" title="Wyckoff faza A/B">W:{labels.get(score,score)}</span>'
    return ""

def _d1_badge(days_ago, early):
    """
    Badge pokazujący wyprzedzenie SMI dziennego względem tygodniowego.
    `days_ago` to liczba sesji D1 od ostatniego crossovera D1.
    `early` oznacza że D1 sygnalizuje teraz, a W1 jeszcze nie potwierdził.
    """
    if days_ago is None:
        return ""
    if early:
        when = "dzis" if days_ago == 0 else f"{days_ago}d temu"
        return (f'<span class="badge-early" title="SMI D1 przecial EMA, W1 jeszcze bez sygnalu">'
                f'⚡ D1 cross {when}</span>')
    if days_ago > 0:
        return f'<span class="badge-d1-lead" title="Dni od crossover na D1">D1: -{days_ago}d</span>'
    return ""

def _mtf_badge(score):
    """Badge MTF Score (0-5) – zgodność trendu D1/W1/Monthly."""
    if score is None:
        return ""
    cls = "badge-mtf-high" if score >= 4 else "badge-mtf-mid" if score >= 2 else "badge-mtf-low"
    return f'<span class="{cls}" title="Multi-TimeFrame Score (D1+W1+Monthly)">MTF&#9670;{score}</span>'

def _monthly_risk_badge(risk_warning, m_zone):
    """
    Ostrzeżenie wizualne gdy Monthly jest wyraźnie Bearish mimo sygnału W1.
    Zwraca pusty string gdy brak ryzyka (żeby nie zaśmiecać kart bez powodu).
    """
    if not risk_warning:
        return ""
    return (f'<span class="badge-m-risk" title="SMI miesieczny w trendzie spadkowym - '
            f'sygnal W1 moze byc przedwczesny">&#9888; Monthly {m_zone}</span>')

def _fuzzy_badge(score, rescued=False):
    """
    Badge wyniku logiki rozmytej (Fuzzy Score, 0-100).
    Gdy `rescued`=True, spółka trafiła do screenera głównego mimo
    niespełnienia jednego twardego progu jakościowego – właśnie dzięki
    wystarczająco wysokiej ocenie rozmytej (patrz filter_main).
    """
    if score is None:
        return ""
    if rescued:
        title = "Fuzzy rescue: 1 twardy prog niespelniony, ale wysoka jakosc laczna"
        return f'<span class="badge-fuzzy-rescue" title="{title}">&#128302; Fuzzy {score}</span>'
    cls = "badge-fuzzy-high" if score >= 70 else "badge-fuzzy-mid" if score >= 45 else "badge-fuzzy-low"
    return f'<span class="{cls}" title="Fuzzy Score - ciagla ocena jakosci fundamentalnej">Fuzzy {score}</span>'

_FUND_KEYS = ("eps_ttm", "quick_ratio", "roic", "debt_equity", "gross_margin")

def _fund_missing(r):
    """Brak WSZYSTKICH danych fundamentalnych -> spółka przeszła wyłącznie na warunkach technicznych."""
    return all(r.get(k) is None for k in _FUND_KEYS)

def _nofund_badge(r):
    if not _fund_missing(r):
        return ""
    return ('<span class="badge-nofund" title="Brak danych fundamentalnych (Yahoo/SEC) - spolka przeszla '
            'tylko na warunkach technicznych. Sprawdz fundamenty w TradingView.">FUND ?</span>')

def _fin_cur_suffix(r):
    """Waluta sprawozdania, gdy EPS/przychody nie są w USD albo pochodzą z 20-F (akcja zwykła, nie ADR)."""
    cur = r.get("fin_currency")
    if r.get("fin_report") == "20-F" or (cur and cur != "USD"):
        tip = "z raportu rocznego 20-F/40-F, na akcje zwykla (nie ADR)" if r.get("fin_report") == "20-F" else ""
        return f' <span style="color:#555d7a;font-size:.65rem" title="{tip}">{_html.escape(str(cur or ""))}</span>'
    return ""

def _stop_row(r):
    """Wiersz karty z sugerowanym SL (ATR W1 / dołek 4 tyg.) i ryzykiem w %."""
    sl, risk = r.get("stop_loss"), r.get("risk_pct")
    if sl is None:
        return ""
    if r.get("stop_breached"):
        return (f'<div class="sc-row"><span>Stop Loss</span>'
                f'<span style="color:#ff4560;font-weight:600">{sl} &#9888; cena pod SL</span></div>')
    if risk is None:
        return ""
    rc = "#3ecf8e" if risk <= 8 else "#ffb800" if risk <= 15 else "#ff4560"
    return (f'<div class="sc-row"><span title="max(Close - {ATR_STOP_MULT}xATR{ATR_LEN} W1, '
            f'dolek 4 tyg.)">Stop Loss</span>'
            f'<span>{sl} <span style="color:{rc};font-weight:600">(-{risk}%)</span></span></div>')

def _earnings_badge(r):
    """Ostrzeżenie: publikacja wyników w ciągu EARNINGS_WARN_DAYS dni (ryzyko luki)."""
    if not r.get("earnings_warning"):
        return ""
    d = r.get("days_to_earnings")
    when = "dzis" if d == 0 else f"za {d}d"
    return (f'<span class="badge-earn" title="Publikacja wynikow {r.get("earnings_date")} - '
            f'ryzyko luki cenowej">&#128197; Wyniki {when}</span>')

def _color_ok(val, ok):
    if val is None: return "#888"
    return "#3ecf8e" if ok else "#ff4560"

def _eps_growth_rows(r):
    """
    Generuje 1–2 wiersze sc-row z dynamiką EPS do kart HTML.
    Wyświetla QoQ i YoY z kolorowaniem: zielony ≥0%, czerwony <0%.
    """
    qoq = r.get("eps_qoq")
    yoy = r.get("eps_yoy")
    if qoq is None and yoy is None:
        return ""

    def _fmt(val):
        if val is None:
            return '<span style="color:#555d7a">--</span>'
        color = "#3ecf8e" if val >= 0 else "#ff4560"
        sign  = "+" if val > 0 else ""
        return f'<span style="color:{color};font-weight:600">{sign}{val}%</span>'

    rows = ""
    if qoq is not None:
        rows += (f'<div class="sc-row"><span>EPS QoQ</span>{_fmt(qoq)}</div>')
    if yoy is not None:
        rows += (f'<div class="sc-row"><span>EPS YoY</span>{_fmt(yoy)}</div>')
    return rows


def _eps_growth_cells(r):
    """
    Generuje dwie komórki <td> z dynamiką EPS do tabeli HTML.
    """
    qoq = r.get("eps_qoq")
    yoy = r.get("eps_yoy")

    def _td(val):
        if val is None:
            return '<td class="num" style="color:#555d7a">--</td>'
        color = "#3ecf8e" if val >= 0 else "#ff4560"
        sign  = "+" if val > 0 else ""
        return f'<td class="num" style="color:{color};font-weight:600">{sign}{val}%</td>'

    return _td(qoq) + _td(yoy)


def render_cards(data, show_quality=False):
    if not data:
        return "<div class='empty'>Brak sygnalow</div>"
    cards = ""
    for r in sorted(data, key=lambda x: (
        {"Strong BUY":0,"BUY":1,"Turning Up":2}.get(x["signal"],9),
        -(x.get("tech_score_raw") or 0),
        -(x.get("fuzzy_score") or 0),
    )):
        sig = r.get("signal","Strong BUY")
        tc, sl, sc = _signal_cfg(sig)
        mc  = "usa" if r["market"] == "USA" else "eu"
        z   = r.get("zone","--")
        zc  = _zone_color(z)
        wyk_s = r.get("wyckoff_score",0)
        wyk_d = r.get("wyckoff_dist", False)

        disc = r.get("discount_52w")
        disc_row = ""
        if disc is not None:
            dc = "#00e599" if disc>=50 else "#ffb800" if disc>=30 else "#888"
            disc_row = (f'<div class="sc-row"><span>Discount 52W</span>'
                        f'<span style="color:{dc};font-weight:600">-{disc}%</span></div>')

        eps=r.get("eps_ttm"); qr=r.get("quick_ratio")
        roic=r.get("roic"); de=r.get("debt_equity"); gm=r.get("gross_margin")
        vc=r.get("vol_confirm",False); rs12=r.get("rs_12m")

        quality_rows = ""
        if show_quality:
            roic_c=_color_ok(roic,roic is not None and roic>=MIN_ROIC)
            de_c  =_color_ok(de,  de   is not None and de  < MAX_DEBT_EQUITY)
            gm_c  =_color_ok(gm,  gm   is not None and gm  >=MIN_GROSS_MARGIN)
            vc_c  ="#3ecf8e" if vc else "#555d7a"
            rs12_c=_color_ok(rs12,rs12 is not None and rs12>=RS_MIN_OUTPERFORM)
            rs12_s=f"{rs12:.2f}×" if rs12 is not None else "--"
            rs12_s += f' <span style="color:#555d7a;font-size:.65rem">vs {r.get("rs_benchmark") or "--"}</span>'
            wyk_label, wyk_bg = _wyckoff_cell(wyk_s, wyk_d)
            wyk_row = (f'<div class="sc-row"><span>Wyckoff W1</span>'
                       f'<span style="background:{wyk_bg};color:{"#ff6b6b" if wyk_d else "#3ecf8e" if wyk_s>=4 else "#7c9ef0"};'
                       f'font-weight:600;font-size:.72rem;padding:.1rem .35rem;border-radius:3px">'
                       f'{wyk_label}</span></div>')
            quality_rows = (
                f'<div class="sc-divider"></div>'
                f'<div class="sc-row"><span>ROIC</span>'
                f'<span style="color:{roic_c};font-weight:600">{fmt_pct(roic)}</span></div>'
                f'<div class="sc-row"><span>Debt/Equity</span>'
                f'<span style="color:{de_c};font-weight:600">{na(de)}</span></div>'
                f'<div class="sc-row"><span>Gross Margin</span>'
                f'<span style="color:{gm_c};font-weight:600">{fmt_pct(gm)}</span></div>'
                f'<div class="sc-divider"></div>'
                f'<div class="sc-row"><span>Vol W1</span>'
                f'<span style="color:{vc_c};font-weight:600;font-size:.72rem">{"✓ potw." if vc else "brak potw."}'
                f'{" (proj.)" if r.get("vol_projected") else ""}</span></div>'
                f'<div class="sc-row"><span>RS 12M</span>'
                f'<span style="color:{rs12_c};font-weight:600">{rs12_s}</span></div>'
                f'{wyk_row}'
            )

        monthly_risk_html = ""
        if r.get("m_risk_warning") or r.get("earnings_warning"):
            monthly_risk_html = (
                '<div style="margin:.5rem 0">'
                + _earnings_badge(r)
                + _monthly_risk_badge(r.get("m_risk_warning", False), r.get("m_zone", "--"))
                + '</div>'
            )

        cards += (
            f'<div class="signal-card">'
            f'<div style="position:absolute;top:0;left:0;right:0;height:3px;background:{tc}"></div>'
            f'<div style="display:flex;justify-content:space-between;align-items:flex-start">'
            f'<div><div class="sc-ticker">{r["ticker"]}'
            f'{_score_badge(r.get("tech_score"))}'
            f'{_div_badge(r.get("divergence_bull"),r.get("divergence_desc",""))}'
            f'{_wyk_badge(wyk_s, wyk_d)}'
            f'{_d1_badge(r.get("d1_last_cross_days_ago"), r.get("early_signal", False))}'
            f'{_mtf_badge(r.get("mtf_score"))}'
            f'{_fuzzy_badge(r.get("fuzzy_score"), r.get("fuzzy_rescue", False))}'
            f'{_nofund_badge(r)}'
            f'</div>'
            f'<div class="sc-name">{_html.escape(str(r["name"]))}</div></div>'
            f'<span class="badge-{mc}">{r["market"]}</span></div>'
            f'{monthly_risk_html}'
            f'<div class="sc-price">{na(r["price"])} {r["currency"]}</div>'
            f'<div class="sc-row"><span>Sygnal</span>'
            f'<span style="color:{sc};font-weight:600">{sl}</span></div>'
            f'{disc_row}'
            f'<div class="sc-row"><span>Strefa SMI</span>'
            f'<span style="color:{zc}">{z}</span></div>'
            f'<div class="sc-row"><span>Sektor</span><span>{_html.escape(str(r["sector"]))}</span></div>'
            f'<div class="sc-row"><span>Market Cap</span>'
            f'<span style="color:var(--accent)">{fmt_cap(r.get("market_cap_mln"))}</span></div>'
            f'<div class="sc-row"><span>Vol avg</span>'
            f'<span>{fmt_vol(r.get("volume_k"))}</span></div>'
            f'<div class="sc-divider"></div>'
            f'<div class="sc-row"><span>EPS TTM</span>'
            f'<span style="color:{_color_ok(r.get("eps_ttm"), (r.get("eps_ttm") or 0) > 0)}">'
            f'{na(r.get("eps_ttm"))}{_fin_cur_suffix(r)}</span></div>'
            f'{_eps_growth_rows(r)}'
            f'{_stop_row(r)}'
            f'<div class="sc-row"><span>Sales TTM</span>'
            f'<span>{na(r.get("sales_ttm_mln"))} M{_fin_cur_suffix(r)}</span></div>'
            f'<div class="sc-row"><span>Quick Ratio</span>'
            f'<span style="color:{_color_ok(r.get("quick_ratio"), (r.get("quick_ratio") or 0) >= 1)}">'
            f'{na(r.get("quick_ratio"))}</span></div>'
            f'{quality_rows}'
            f'<div class="sc-stoch">'
            f'<div class="sc-stoch-item"><div class="sc-stoch-label">SMI tydz.</div>'
            f'<div class="sc-stoch-val green">{r["smi"]}</div></div>'
            f'<div class="sc-stoch-item"><div class="sc-stoch-label">SMI EMA</div>'
            f'<div class="sc-stoch-val">{r["smi_ema"]}</div></div>'
            f'</div></div>'
        )
    return f'<div class="cards-grid">{cards}</div>'

def render_table_rows(data, show_quality=False):
    if not data:
        return "<tr><td colspan='20' style='text-align:center;color:#888;padding:2rem'>Brak wynikow</td></tr>"
    data = sorted(data, key=lambda x: (
        {"Strong BUY":0,"BUY":1,"Turning Up":2}.get(x["signal"],9),
        -(x.get("tech_score_raw") or 0)
    ))
    html = ""
    for r in data:
        disc = r.get("discount_52w")
        disc_str   = f"-{disc}%" if disc is not None else "--"
        disc_color = "#00e599" if (disc or 0)>=50 else "#ffb800" if (disc or 0)>=30 else "#888"
        sig   = r["signal"]
        badge = ('<span class="badge-strong">STRONG</span>' if sig=="Strong BUY"
                 else '<span class="badge-buy">BUY</span>' if sig=="BUY"
                 else '<span class="badge-early">EARLY</span>' if sig==EARLY_SIGNAL_LABEL
                 else '<span class="badge-turning">TURN</span>')
        eps=r.get("eps_ttm"); qr=r.get("quick_ratio")
        roic=r.get("roic"); de=r.get("debt_equity"); gm=r.get("gross_margin")
        vc=r.get("vol_confirm",False); rs12=r.get("rs_12m")
        wyk_s=r.get("wyckoff_score",0); wyk_d=r.get("wyckoff_dist",False)

        eps_c  = "#3ecf8e" if eps  and eps >0    else ("#ff4560" if eps  is not None else "inherit")
        qr_c   = "#3ecf8e" if qr   and qr  >=1.0 else ("#ff4560" if qr   is not None else "inherit")
        wyk_label, wyk_bg = _wyckoff_cell(wyk_s, wyk_d)
        wyk_fc = "#ff6b6b" if wyk_d else "#3ecf8e" if wyk_s>=4 else "#7c9ef0" if wyk_s>=2 else "#555d7a"

        quality_cols = ""
        if show_quality:
            roic_c=_color_ok(roic,roic is not None and roic>=MIN_ROIC)
            de_c  =_color_ok(de,  de   is not None and de < MAX_DEBT_EQUITY)
            gm_c  =_color_ok(gm,  gm   is not None and gm >=MIN_GROSS_MARGIN)
            vc_c  ="#3ecf8e" if vc else "#555d7a"
            rs12_c=_color_ok(rs12,rs12 is not None and rs12>=RS_MIN_OUTPERFORM)
            rs12_s=f"{rs12:.2f}×" if rs12 is not None else "--"
            m_zone = r.get("m_zone", "--")
            m_risk = r.get("m_risk_warning", False)
            m_c    = "#ff4560" if m_risk else "#3ecf8e" if r.get("m_bullish") else "#7c9ef0"
            quality_cols = (
                f'<td class="num" style="color:{roic_c}">{fmt_pct(roic)}</td>'
                f'<td class="num" style="color:{de_c}">{na(de)}</td>'
                f'<td class="num" style="color:{gm_c}">{fmt_pct(gm)}</td>'
                f'<td class="num" style="color:{vc_c}">{"✓" if vc else "–"}</td>'
                f'<td class="num" style="color:{rs12_c}">{rs12_s}</td>'
                f'<td class="num" style="color:{m_c};font-weight:600">{m_zone}{" ⚠" if m_risk else ""}</td>'
            )

        html += f"""<tr>
          <td><span class="ticker">{r['ticker']}</span>{badge}{_score_badge(r.get('tech_score'))}{_div_badge(r.get('divergence_bull'),r.get('divergence_desc',''))}{_d1_badge(r.get('d1_last_cross_days_ago'), r.get('early_signal', False))}{_mtf_badge(r.get('mtf_score'))}{_fuzzy_badge(r.get('fuzzy_score'), r.get('fuzzy_rescue', False))}{_nofund_badge(r)}</td>
          <td class="name-col">{_html.escape(str(r['name']))}</td>
          <td><span class="badge-{'usa' if r['market']=='USA' else 'eu'}">{r['market']}</span></td>
          <td>{_html.escape(str(r['sector']))}</td>
          <td class="num">{na(r['price'])} {r['currency']}</td>
          <td class="num" style="color:{disc_color};font-weight:600">{disc_str}</td>
          <td class="num">{fmt_cap(r.get('market_cap_mln'))}</td>
          <td class="num">{fmt_vol(r.get('volume_k'))}</td>
          <td class="num smi-col">{r['smi']}</td>
          <td class="num">{r['smi_ema']}</td>
          <td>{_zone_badge(r['zone'])}</td>
          <td class="num" style="color:{eps_c}">{na(eps)}{_fin_cur_suffix(r)}</td>
          {_eps_growth_cells(r)}
          <td class="num">{na(r.get('sales_ttm_mln'))} M{_fin_cur_suffix(r)}</td>
          <td class="num" style="color:{qr_c}">{na(qr)}</td>
          <td class="num" style="background:{wyk_bg};color:{wyk_fc};font-weight:600;text-align:center">{wyk_label}</td>
          {quality_cols}
        </tr>"""
    return html

# ══════════════════════════════════════════════════════════════
#  HTML – SCREENER GŁÓWNY
# ══════════════════════════════════════════════════════════════

def generate_html_main(meta, results, early_results=()):
    dt = datetime.fromisoformat(meta["generated_at"]).strftime("%d.%m.%Y %H:%M")
    strong_res  = [r for r in results if r["signal"] == "Strong BUY"]
    turning_res = [r for r in results if r["signal"] == "Turning Up"]
    early_res   = list(early_results)
    bar_note    = ("zamkni&#281;ta &#347;wieca W1" if meta.get("closed_weekly_bar")
                   else "bie&#380;&#261;ca (niezamkni&#281;ta) &#347;wieca W1")
    html = f"""<!DOCTYPE html>
<html lang="pl"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Stock Screener SMI – {dt}</title>
<style>{COMMON_CSS}
  .strategy-box{{background:var(--bg2);border:1px solid #ff6b00;border-radius:10px;
                padding:1rem 1.4rem;font-size:.82rem;line-height:1.7}}
  .strategy-box strong{{color:var(--orange)}}
  .strategy-box ul{{margin:.4rem 0 0 1.2rem;columns:2;gap:2rem}}
  @media(max-width:600px){{.strategy-box ul{{columns:1}}}}
  .section-early{{border-color:#ffb800;box-shadow:0 0 20px rgba(255,184,0,.1)}}
  .early-note{{font-size:.78rem;color:var(--muted);margin-bottom:1rem;line-height:1.6}}
</style></head><body>
<div class="page">
  <nav class="report-nav">
    <a href="index.html"     class="nav-link">&#127968; Start</a>
    <a href="screener.html"  class="nav-link nav-link-active">&#9889; Screener g&#322;&#243;wny</a>
    <a href="index_all.html" class="nav-link">&#128270; Full Scan</a>
  </nav>
  <h1>Screener g&#322;&#243;wny &mdash; SMI Tygodniowy</h1>
  <p class="subtitle">Wygenerowano: {dt} &nbsp;|&nbsp; Czas: {meta['elapsed_min']} min &nbsp;|&nbsp; SMI({SMI_LEN_K},{SMI_LEN_D},{SMI_LEN_EMA}) &nbsp;|&nbsp; Sygna&#322;: {bar_note}</p>
  <div class="strategy-box" style="margin:1.5rem 0">
    <strong>&#9881; Aktywna strategia:</strong>
    <ul>
      <li>Sygnal: <strong>Strong BUY</strong> lub <strong>Turning Up</strong></li>
      <li>Discount &ge; <strong>{int(MIN_DISCOUNT_52W*100)}%</strong> vs 52W High</li>
      <li>EPS TTM &gt; <strong>0</strong> (wymagane)</li>
      <li>Quick Ratio &ge; <strong>{MIN_QUICK}</strong> (wymagane)</li>
      <li>ROIC &gt; <strong>{int(MIN_ROIC*100)}%</strong> (wymagane)</li>
      <li>Debt/Equity &lt; <strong>{MAX_DEBT_EQUITY}</strong> (wymagane)</li>
      <li>Gross Margin &gt; <strong>{int(MIN_GROSS_MARGIN*100)}%</strong> (wymagane)</li>
      <li>Cap &gt; <strong>{MIN_MARKET_CAP//1_000_000}M</strong> | Vol &gt; <strong>{MIN_VOLUME:,}</strong></li>
      <li>Wyckoff W1: informacyjnie (badge W:Spring/SOS/&#9888;Dist)</li>
      <li>D1 Lead: informacyjnie (badge D1:-Xd = ile sesji temu by&#322; crossover D1)</li>
      <li>Early D1: osobna sekcja &mdash; SMI D1 przeci&#261;&#322; EMA, W1 jeszcze bez sygna&#322;u</li>
      <li>RS 12M: wzgl&#281;dem indeksu kraju w walucie lokalnej (USA: SPY)</li>
      <li>Stop Loss: max(Close &minus; {ATR_STOP_MULT}&times;ATR{ATR_LEN} W1, do&#322;ek 4 tyg.)</li>
      <li>&#128197; Wyniki: ostrze&#380;enie gdy publikacja w ci&#261;gu {EARNINGS_WARN_DAYS} dni</li>
      <li>MTF Score: informacyjnie 0-5 (badge MTF&#9670;X, zgodnosc D1+W1+Monthly)</li>
      <li>Monthly Risk: ostrzezenie gdy trend miesieczny przeczy sygnalowi W1</li>
      <li>Fuzzy: dodatkowa &#347;cie&#380;ka rozmyta &mdash; ratuje sp&oacute;&#322;k&#281; z 1 niespe&#322;nionym
          twardym progiem, gdy &#322;&#261;czna jako&#347;&#263; (Fuzzy Score) &#8805; {MIN_FUZZY_SCORE}/100</li>
    </ul>
  </div>
  <div class="stats-bar">
    <div class="stat"><div class="stat-val">{meta['total_scanned']}</div><div class="stat-label">Przeskanowano</div></div>
    <div class="stat"><div class="stat-val">{meta['weekly_signals']}</div><div class="stat-label">Sygnalow SMI</div></div>
    <div class="stat"><div class="stat-val green">{meta['main_total']}</div><div class="stat-label">Po filtrach</div></div>
    <div class="stat"><div class="stat-val orange">{len(strong_res)}</div><div class="stat-label">Strong BUY</div></div>
    <div class="stat"><div class="stat-val purple">{len(turning_res)}</div><div class="stat-label">Turning Up</div></div>
    <div class="stat"><div class="stat-val" style="color:#ffb800">{len(early_res)}</div><div class="stat-label">Early Signal D1</div></div>
    <div class="stat"><div class="stat-val green">{meta.get('mtf_high_count', 0)}</div><div class="stat-label">MTF Score&ge;4</div></div>
    <div class="stat"><div class="stat-val" style="color:#ff4560">{meta.get('monthly_risk_count', 0)}</div><div class="stat-label">Monthly Risk</div></div>
    <div class="stat"><div class="stat-val" style="color:#e29bff">{meta.get('fuzzy_rescue_count', 0)}</div><div class="stat-label">Fuzzy Rescue</div></div>
    <div class="stat"><div class="stat-val" style="color:#ffd24d">{meta.get('earnings_warn_count', 0)}</div><div class="stat-label">Wyniki &le;{EARNINGS_WARN_DAYS}d</div></div>
  </div>
  <div class="section section-early">
    <div class="section-header"><span class="section-icon">&#9889;</span>
      <h2>Early Signal D1 &mdash; {len(early_res)} sygnalow</h2></div>
    <p class="early-note">Sp&oacute;&#322;ki <strong>bez</strong> sygna&#322;u W1, u kt&oacute;rych SMI tygodniowy
      jest tu&#380; pod swoj&#261; EMA (luka &le; {EARLY_MAX_GAP:g} pkt i maleje), a SMI dzienny
      przeci&#261;&#322; EMA w g&oacute;r&#281; w ci&#261;gu ostatnich {EARLY_D1_MAX_DAYS} sesji i nadal jest nad ni&#261;.
      Je&#347;li ruch si&#281; utrzyma, crossover W1 mo&#380;e pojawi&#263; si&#281; w najbli&#380;szych tygodniach.
      Tylko filtry Cap/Vol &mdash; bez filtr&oacute;w fundamentalnych./p>
    {render_cards(early_res, show_quality=True)}
  </div>
  <div class="section section-strong">
    <div class="section-header"><span class="section-icon">&#9889;</span>
      <h2>Strong BUY &mdash; {len(strong_res)} sygnalow</h2></div>
    {render_cards(strong_res, show_quality=True)}
  </div>
  <div class="section section-turning">
    <div class="section-header"><span class="section-icon">&#128260;</span>
      <h2>Turning Up &mdash; {len(turning_res)} sygnalow</h2></div>
    {render_cards(turning_res, show_quality=True)}
  </div>
  <div class="section">
    <div class="section-header"><span class="section-icon">&#128203;</span>
      <h2>Wszystkie wyniki &mdash; {len(results)}</h2></div>
    <div class="table-wrap"><table>
      <thead><tr>
        <th>Ticker</th><th>Nazwa</th><th>Rynek</th><th>Sektor</th>
        <th class="num">Cena</th><th class="num">Discount</th>
        <th class="num">Cap</th><th class="num">Vol</th>
        <th class="num">SMI W</th><th class="num">EMA W</th><th>Strefa</th>
        <th class="num">EPS</th><th class="num">QoQ</th><th class="num">YoY</th><th class="num">Sales</th><th class="num">QR</th>
        <th class="num">Wyckoff</th>
        <th class="num">ROIC</th><th class="num">D/E</th><th class="num">GM</th>
        <th class="num">Vol.W</th><th class="num">RS 12M</th><th class="num">Monthly</th>
      </tr></thead>
      <tbody>{render_table_rows(results, show_quality=True)}</tbody>
    </table></div>
  </div>
</div></body></html>"""
    path = f"{OUTPUT_DIR}/screener.html"
    with open(path,"w",encoding="utf-8") as f: f.write(html)
    print(f"  Raport glowny: {path}")

# ══════════════════════════════════════════════════════════════
#  HTML – FULL SCAN
# ══════════════════════════════════════════════════════════════

def generate_html_full(meta, results):
    dt = datetime.fromisoformat(meta["generated_at"]).strftime("%d.%m.%Y %H:%M")
    strong_res  = [r for r in results if r["signal"] == "Strong BUY"]
    buy_res     = [r for r in results if r["signal"] == "BUY"]
    turning_res = [r for r in results if r["signal"] == "Turning Up"]
    html = f"""<!DOCTYPE html>
<html lang="pl"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Full Scan SMI – {dt}</title>
<style>{COMMON_CSS}
  .info-box{{background:var(--bg2);border:1px solid #3ecf8e44;border-radius:10px;
             padding:.9rem 1.4rem;font-size:.82rem;line-height:1.7;margin-bottom:1.5rem}}
  .info-box strong{{color:var(--green)}}
</style></head><body>
<div class="page">
  <nav class="report-nav">
    <a href="index.html"     class="nav-link">&#127968; Start</a>
    <a href="screener.html"  class="nav-link">&#9889; Screener g&#322;&#243;wny</a>
    <a href="index_all.html" class="nav-link nav-link-active">&#128270; Full Scan</a>
  </nav>
  <h1>Full Scan &mdash; SMI Tygodniowy</h1>
  <p class="subtitle">Wygenerowano: {dt} &nbsp;|&nbsp; Czas: {meta['elapsed_min']} min</p>
  <div class="info-box">
    <strong>&#128270; Wszystkie sygnaly SMI</strong> bez filtrow fundamentalnych.
    Filtr: Cap &gt; {MIN_MARKET_CAP//1_000_000}M | Vol &gt; {MIN_VOLUME:,}.
    Kolumna <strong>Wyckoff</strong> informacyjna — Spring/SOS = faza akumulacji, &#9888;Dist = ostrzezenie.
  </div>
  <div class="stats-bar">
    <div class="stat"><div class="stat-val">{meta['total_scanned']}</div><div class="stat-label">Przeskanowano</div></div>
    <div class="stat"><div class="stat-val">{meta['weekly_signals']}</div><div class="stat-label">Sygnalow SMI</div></div>
    <div class="stat"><div class="stat-val green">{meta['full_total']}</div><div class="stat-label">Zebrano</div></div>
    <div class="stat"><div class="stat-val orange">{len(strong_res)}</div><div class="stat-label">Strong BUY</div></div>
    <div class="stat"><div class="stat-val blue">{len(buy_res)}</div><div class="stat-label">BUY</div></div>
    <div class="stat"><div class="stat-val purple">{len(turning_res)}</div><div class="stat-label">Turning Up</div></div>
  </div>
  <div class="section section-strong">
    <div class="section-header"><span class="section-icon">&#9889;</span>
      <h2>Strong BUY &mdash; {len(strong_res)}</h2></div>
    {render_cards(strong_res, show_quality=False)}
  </div>
  <div class="section section-buy">
    <div class="section-header"><span class="section-icon">&#9989;</span>
      <h2>BUY &mdash; {len(buy_res)}</h2></div>
    {render_cards(buy_res, show_quality=False)}
  </div>
  <div class="section section-turning">
    <div class="section-header"><span class="section-icon">&#128260;</span>
      <h2>Turning Up &mdash; {len(turning_res)}</h2></div>
    {render_cards(turning_res, show_quality=False)}
  </div>
  <div class="section">
    <div class="section-header"><span class="section-icon">&#128203;</span>
      <h2>Wszystkie wyniki &mdash; {len(results)}</h2></div>
    <div class="table-wrap"><table>
      <thead><tr>
        <th>Ticker</th><th>Nazwa</th><th>Rynek</th><th>Sektor</th>
        <th class="num">Cena</th><th class="num">Discount</th>
        <th class="num">Cap</th><th class="num">Vol</th>
        <th class="num">SMI W</th><th class="num">EMA W</th><th>Strefa</th>
        <th class="num">EPS*</th><th class="num">QoQ*</th><th class="num">YoY*</th><th class="num">Sales</th><th class="num">QR*</th>
        <th class="num">Wyckoff</th>
      </tr></thead>
      <tbody>{render_table_rows(results, show_quality=False)}</tbody>
    </table></div>
    <p style="font-size:.72rem;color:var(--muted);margin-top:.7rem">* dane informacyjne</p>
  </div>
</div></body></html>"""
    path = f"{OUTPUT_DIR}/index_all.html"
    with open(path,"w",encoding="utf-8") as f: f.write(html)
    print(f"  Raport full scan: {path}")

# ══════════════════════════════════════════════════════════════
#  HTML – STRONA STARTOWA
# ══════════════════════════════════════════════════════════════

def generate_html_index(meta):
    dt         = datetime.fromisoformat(meta["generated_at"]).strftime("%d.%m.%Y %H:%M")
    main_count = meta.get("main_total",0)
    full_count = meta.get("full_total",0)
    md         = meta.get("market_direction",{})
    usa_above  = md.get("usa_above_sma50w", True)
    eu_above   = md.get("eu_above_sma50w",  True)
    usa_price  = md.get("usa_price"); usa_sma = md.get("usa_sma50w")
    eu_price   = md.get("eu_price");  eu_sma  = md.get("eu_sma50w")

    def _trend_badge(above, price, sma, ticker):
        color = "#3ecf8e" if above else "#ff4560"
        arrow = "↑" if above else "↓"
        label = "TREND UP" if above else "TREND DOWN"
        detail = f"{price:.0f} vs SMA50W {sma:.0f}" if price and sma else ""
        return (f'<div style="display:flex;align-items:center;gap:.7rem;'
                f'background:rgba(255,255,255,.03);border:1px solid {color}33;'
                f'border-radius:8px;padding:.5rem 1rem;font-size:.78rem">'
                f'<span style="font-family:monospace;color:{color};font-weight:700;font-size:1rem">{arrow}</span>'
                f'<div><div style="color:#fff;font-weight:600">{ticker}</div>'
                f'<div style="color:{color};font-size:.7rem">{label}</div>'
                f'<div style="color:#555d7a;font-size:.67rem">{detail}</div></div></div>')

    html = f"""<!DOCTYPE html>
<html lang="pl"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Stock Screener SMI</title>
<style>
  @import url('https://fonts.googleapis.com/css2?family=Space+Mono:wght@400;700&family=Syne:wght@400;700;800&display=swap');
  :root{{--bg:#080a14;--bg2:#0e1020;--border:#1c2040;--text:#c8cde8;--muted:#454a6a;
        --accent:#7c9ef0;--green:#3ecf8e;--orange:#ff6b00;--yellow:#ffb800;--purple:#c471ed}}
  *,*::before,*::after{{box-sizing:border-box;margin:0;padding:0}}
  body{{font-family:'Syne',sans-serif;background:var(--bg);color:var(--text);
       min-height:100vh;display:flex;flex-direction:column;align-items:center;
       justify-content:center;padding:2rem;overflow-x:hidden}}
  body::before{{content:'';position:fixed;inset:0;
    background-image:linear-gradient(rgba(124,158,240,.04) 1px,transparent 1px),
                     linear-gradient(90deg,rgba(124,158,240,.04) 1px,transparent 1px);
    background-size:40px 40px;pointer-events:none;z-index:0}}
  .blob{{position:fixed;border-radius:50%;filter:blur(80px);pointer-events:none;z-index:0;animation:drift 12s ease-in-out infinite alternate}}
  .blob-1{{width:380px;height:380px;background:rgba(255,107,0,.08);top:-80px;right:-60px}}
  .blob-2{{width:300px;height:300px;background:rgba(62,207,142,.06);bottom:-60px;left:-40px;animation-delay:-5s}}
  .blob-3{{width:200px;height:200px;background:rgba(124,158,240,.07);top:50%;left:50%;transform:translate(-50%,-50%);animation-delay:-9s}}
  @keyframes drift{{from{{transform:translate(0,0) scale(1)}}to{{transform:translate(20px,15px) scale(1.08)}}}}
  .wrapper{{position:relative;z-index:1;text-align:center;max-width:700px;width:100%}}
  .badge{{display:inline-flex;align-items:center;gap:.45rem;background:rgba(124,158,240,.08);
          border:1px solid rgba(124,158,240,.2);border-radius:20px;padding:.3rem .9rem;
          font-family:'Space Mono',monospace;font-size:.72rem;color:var(--accent);
          letter-spacing:.04em;margin-bottom:1.6rem;animation:fadein .6s ease both}}
  .badge-dot{{width:6px;height:6px;background:var(--green);border-radius:50%;
              box-shadow:0 0 6px var(--green);animation:pulse 2s ease-in-out infinite}}
  @keyframes pulse{{0%,100%{{opacity:1}}50%{{opacity:.3}}}}
  h1{{font-size:clamp(2.2rem,6vw,3.4rem);font-weight:800;line-height:1.05;
      letter-spacing:-.03em;color:#fff;margin-bottom:.6rem;animation:fadein .6s .1s ease both}}
  h1 span{{background:linear-gradient(90deg,var(--orange),var(--yellow));
           -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text}}
  .sub{{font-size:.95rem;color:var(--muted);margin-bottom:3rem;line-height:1.6;animation:fadein .6s .2s ease both}}
  .sub code{{font-family:'Space Mono',monospace;font-size:.82rem;color:var(--accent);
             background:rgba(124,158,240,.08);padding:.1rem .4rem;border-radius:4px}}
  .cards{{display:grid;grid-template-columns:1fr 1fr;gap:1.2rem;margin-bottom:2.5rem;animation:fadein .6s .3s ease both}}
  .card{{position:relative;background:var(--bg2);border:1px solid var(--border);
         border-radius:16px;padding:1.8rem 1.5rem 1.6rem;text-decoration:none;
         color:var(--text);overflow:hidden;transition:transform .2s,border-color .2s,box-shadow .2s;text-align:left}}
  .card::before{{content:'';position:absolute;inset:0;opacity:0;transition:opacity .25s;border-radius:16px}}
  .card:hover{{transform:translateY(-4px)}}
  .card-main::before{{background:radial-gradient(circle at 30% 20%,rgba(255,107,0,.18),transparent 65%)}}
  .card-full::before{{background:radial-gradient(circle at 30% 20%,rgba(62,207,142,.12),transparent 65%)}}
  .card:hover::before{{opacity:1}}
  .card-main{{border-color:rgba(255,107,0,.25)}} .card-full{{border-color:rgba(62,207,142,.2)}}
  .card-main:hover{{border-color:var(--orange);box-shadow:0 8px 32px rgba(255,107,0,.12)}}
  .card-full:hover{{border-color:var(--green);box-shadow:0 8px 32px rgba(62,207,142,.1)}}
  .card-bar{{position:absolute;top:0;left:0;right:0;height:3px;border-radius:16px 16px 0 0}}
  .card-main .card-bar{{background:linear-gradient(90deg,var(--orange),var(--yellow))}}
  .card-full .card-bar{{background:linear-gradient(90deg,var(--green),var(--accent))}}
  .card-icon{{font-size:1.8rem;margin-bottom:.9rem;display:block}}
  .card-title{{font-size:1.15rem;font-weight:700;color:#fff;margin-bottom:.35rem}}
  .card-desc{{font-size:.8rem;color:var(--muted);line-height:1.55;margin-bottom:.8rem}}
  .card-count{{font-family:'Space Mono',monospace;font-size:.78rem;font-weight:700;margin-bottom:.9rem}}
  .card-main .card-count{{color:var(--orange)}} .card-full .card-count{{color:var(--green)}}
  .card-tags{{display:flex;flex-wrap:wrap;gap:.4rem}}
  .tag{{font-family:'Space Mono',monospace;font-size:.65rem;padding:.2rem .55rem;border-radius:4px;font-weight:700;letter-spacing:.03em}}
  .tag-orange{{background:rgba(255,107,0,.12);color:var(--orange)}}
  .tag-green {{background:rgba(62,207,142,.1);color:var(--green)}}
  .tag-blue  {{background:rgba(124,158,240,.1);color:var(--accent)}}
  .tag-purple{{background:rgba(196,113,237,.1);color:var(--purple)}}
  .card-arrow{{position:absolute;bottom:1.4rem;right:1.4rem;font-size:1rem;color:var(--muted);transition:color .2s,transform .2s}}
  .card:hover .card-arrow{{color:#fff;transform:translate(3px,-3px)}}
  .info-bar{{display:flex;justify-content:center;gap:2rem;flex-wrap:wrap;animation:fadein .6s .45s ease both}}
  .info-item{{display:flex;align-items:center;gap:.5rem;font-family:'Space Mono',monospace;font-size:.72rem;color:var(--muted)}}
  .info-item span:first-child{{color:var(--accent)}}
  @keyframes fadein{{from{{opacity:0;transform:translateY(14px)}}to{{opacity:1;transform:translateY(0)}}}}
  @media(max-width:560px){{.cards{{grid-template-columns:1fr}}h1{{font-size:2rem}}}}
</style></head><body>
<div class="blob blob-1"></div><div class="blob blob-2"></div><div class="blob blob-3"></div>
<div class="wrapper">
  <div class="badge"><div class="badge-dot"></div>SMI(10,3,3) &nbsp;&middot;&nbsp; Interwal tygodniowy</div>
  <h1>Stock<br><span>Screener</span></h1>
  <p class="sub">Skanuje rynki USA i EU w poszukiwaniu sygnalow<br>
     wskaznika <code>Stochastic Momentum Index</code><br>
     <span style="font-size:.8rem">Ostatni skan: {dt}</span></p>
  <div style="display:flex;gap:.8rem;justify-content:center;margin-bottom:2rem;flex-wrap:wrap;animation:fadein .6s .25s ease both">
    {_trend_badge(usa_above,usa_price,usa_sma,"SPY (USA)")}
    {_trend_badge(eu_above, eu_price, eu_sma, "VGK (EU)")}
  </div>
  <div class="cards">
    <a href="screener.html" class="card card-main">
      <div class="card-bar"></div><span class="card-icon">&#9889;</span>
      <div class="card-title">Screener glowny</div>
      <div class="card-desc">Strong BUY i Turning Up z pelnym zestawem filtrow fundamentalnych.</div>
      <div class="card-count">&#9662; {main_count} wynikow</div>
      <div class="card-tags">
        <span class="tag tag-orange">Strong BUY</span><span class="tag tag-purple">Turning Up</span>
        <span class="tag tag-blue">ROIC&gt;15%</span><span class="tag tag-blue">D/E&lt;1</span>
        <span class="tag tag-green">Wyckoff W1</span>
      </div><div class="card-arrow">&#8599;</div>
    </a>
    <a href="index_all.html" class="card card-full">
      <div class="card-bar"></div><span class="card-icon">&#128270;</span>
      <div class="card-title">Full Scan</div>
      <div class="card-desc">Wszystkie sygnaly SMI bez filtrow. Wyckoff jako kolumna informacyjna.</div>
      <div class="card-count">&#9662; {full_count} wynikow</div>
      <div class="card-tags">
        <span class="tag tag-orange">Strong BUY</span><span class="tag tag-green">BUY</span>
        <span class="tag tag-purple">Turning Up</span><span class="tag tag-blue">Cap&gt;200M</span>
        <span class="tag tag-green">Wyckoff W1</span>
      </div><div class="card-arrow">&#8599;</div>
    </a>
  </div>
  <div class="info-bar">
    <div class="info-item"><span>&#9670;</span> S&amp;P 500 + NASDAQ + NYSE + AMEX</div>
    <div class="info-item"><span>&#9670;</span> DAX &middot; CAC &middot; FTSE &middot; AEX &middot; WIG + inne</div>
    <div class="info-item"><span>&#9670;</span> Aktualizacja: GitHub Actions</div>
  </div>
</div></body></html>"""
    path = f"{OUTPUT_DIR}/index.html"
    with open(path,"w",encoding="utf-8") as f: f.write(html)
    print(f"  Strona startowa: {path}")

# ══════════════════════════════════════════════════════════════
#  LISTY TRADINGVIEW
# ══════════════════════════════════════════════════════════════

_TV_SUFFIX_MAP = {
    ".DE":"XETR",".PA":"EURONEXT",".L":"LSE",".AS":"EURONEXT",".MC":"BME",
    ".SW":"SIX",".MI":"MIL",".ST":"OMXSTO",".OL":"OSL",".BR":"EURONEXT",".WA":"GPW",
}

def _to_tv_ticker(yahoo_ticker):
    """
    TV FIX: Sztokholm w TradingView to OMXSTO (nie OM), a klasy akcji Yahoo
    zapisuje z myślnikiem: VOLV-B.ST -> OMXSTO:VOLV_B, BT-A.L -> LSE:BT.A,
    BRK-B (USA) -> BRK.B.
    """
    for suffix, exchange in _TV_SUFFIX_MAP.items():
        if yahoo_ticker.endswith(suffix):
            base = yahoo_ticker[:-len(suffix)]
            base = base.replace("-", "_" if exchange == "OMXSTO" else ".")
            return f"{exchange}:{base}"
    return yahoo_ticker.replace("-", ".")

def generate_tradingview_lists(main_results, full_results, early_results=()):
    dt_str = datetime.now().strftime("%Y-%m-%d %H:%M UTC")
    for label, data, filename in [
        ("Screener główny", main_results, "tv_main.txt"),
        ("Full Scan",       full_results, "tv_all.txt"),
        ("Early D1",        list(early_results), "tv_early.txt"),
    ]:
        sorted_data = sorted(data, key=lambda x: (
            {"Strong BUY":0,"BUY":1,"Turning Up":2,EARLY_SIGNAL_LABEL:3}.get(x["signal"],9),
            -(x.get("discount_52w") or 0),
        ))
        lines = [
            f"### TradingView Watchlist – {label}",
            f"### Wygenerowano: {dt_str}",
            f"### Liczba tickerow: {len(sorted_data)}",
            "###",
        ]
        for sig_type in ("Strong BUY","BUY","Turning Up",EARLY_SIGNAL_LABEL):
            group = [r for r in sorted_data if r["signal"] == sig_type]
            if not group: continue
            lines.append(f"### ── {sig_type} ({len(group)}) ──")
            for r in group:
                tv    = _to_tv_ticker(r["ticker"])
                disc  = f"-{r['discount_52w']}%" if r.get("discount_52w") is not None else "--"
                wyk_s = r.get("wyckoff_score", 0)
                wyk_d = r.get("wyckoff_dist", False)
                wyk_l, _ = _wyckoff_cell(wyk_s, wyk_d)
                mtf   = r.get("mtf_score")
                mtf_s = f"MTF:{mtf}/5" if mtf is not None else "MTF:--"
                mrisk = " M:RISK" if r.get("m_risk_warning") else ""
                fuzzy = r.get("fuzzy_score")
                fuzzy_s = f"Fuzzy:{fuzzy}" if fuzzy is not None else "Fuzzy:--"
                fuzzy_s += "*" if r.get("fuzzy_rescue") else ""
                # COMPAT: nowe pola (SL, ER) dopisywane NA KOŃCU, po sektorze –
                # pozycje dotychczasowych pól rozdzielonych "|" się nie zmieniają.
                extra = ""
                if r.get("stop_breached"):
                    extra = f" | SL:{r['stop_loss']} PRZEBITY"
                elif r.get("stop_loss") is not None and r.get("risk_pct") is not None:
                    extra = f" | SL:{r['stop_loss']} (-{r['risk_pct']}%)"
                if r.get("earnings_warning"):
                    extra += f" | ER:{r['days_to_earnings']}d"
                if _fund_missing(r):
                    extra += " | FUND?"
                lines.append(
                    f"{tv}  ### {r['signal']} | {disc} | W:{wyk_l} | {mtf_s}{mrisk} | {fuzzy_s} | {r.get('sector','--')}{extra}"
                )
        path = f"{OUTPUT_DIR}/{filename}"
        with open(path,"w",encoding="utf-8") as f: f.write("\n".join(lines)+"\n")
        clean_path = path.replace(".txt","_clean.txt")
        with open(clean_path,"w",encoding="utf-8") as f:
            f.write("\n".join(_to_tv_ticker(r["ticker"]) for r in sorted_data)+"\n")
        print(f"  TradingView {label}: {path}  ({len(sorted_data)} tickerow)")

# ══════════════════════════════════════════════════════════════
#  EARNINGS – data najbliższej publikacji wyników (Faza 3)
# ══════════════════════════════════════════════════════════════

def _parse_earnings_date(cal):
    """yfinance zwraca calendar jako dict (nowsze) albo DataFrame (starsze)."""
    try:
        if cal is None:
            return None
        if isinstance(cal, dict):
            v = cal.get("Earnings Date")
        else:
            if cal.empty:
                return None
            v = cal.loc["Earnings Date"].tolist() if "Earnings Date" in cal.index else None
        if v is None:
            return None
        vals = v if isinstance(v, (list, tuple)) else [v]
        dates = sorted(pd.Timestamp(x).tz_localize(None).normalize()
                       for x in vals if x is not None and not pd.isna(x))
        return dates[0] if dates else None
    except Exception:
        return None


def _get_earnings_date(symbol):
    """Data wyników z cache (24h) albo z Yahoo. Zwraca ISO 'YYYY-MM-DD' lub None."""
    safe = symbol.replace("/", "_").replace("\\", "_").replace(":", "_")
    p = EARNINGS_CACHE_DIR / f"{safe}.json"
    try:
        if p.exists() and (time.time() - p.stat().st_mtime) / 3600 <= EARNINGS_TTL_H:
            return json.loads(p.read_text(encoding="utf-8")).get("date")
    except Exception:
        pass
    d = None
    for attempt in range(2):
        try:
            d = _parse_earnings_date(yf.Ticker(symbol).calendar)
            break
        except Exception:
            if attempt == 0:
                _backoff(0)
    iso = d.strftime("%Y-%m-%d") if d is not None else None
    try:
        EARNINGS_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"date": iso}), encoding="utf-8")
    except Exception:
        pass
    return iso


def add_earnings_info(rows):
    """Dokłada earnings_date / days_to_earnings / earnings_warning do każdego wiersza."""
    if not rows:
        return 0
    syms = list({r["ticker"] for r in rows})
    dates = {}
    with ThreadPoolExecutor(max_workers=EARNINGS_WORKERS) as pool:
        futs = {pool.submit(_get_earnings_date, s): s for s in syms}
        for f in as_completed(futs):
            try:
                dates[futs[f]] = f.result()
            except Exception:
                dates[futs[f]] = None
    today = pd.Timestamp.now().normalize()
    warn = 0
    for r in rows:
        iso = dates.get(r["ticker"])
        days = int((pd.Timestamp(iso) - today).days) if iso else None
        r["earnings_date"]    = iso
        r["days_to_earnings"] = days
        r["earnings_warning"] = days is not None and 0 <= days <= EARNINGS_WARN_DAYS
        warn += r["earnings_warning"]
    return warn

# ══════════════════════════════════════════════════════════════
#  GŁÓWNA PĘTLA
# ══════════════════════════════════════════════════════════════

# JAKOŚĆ DANYCH – flaga dla odbiorców wyników (n8n, generator raportu): czy lista główna ma dane fundamentalne.
# Gdy Yahoo blokuje pobieranie (HTTP 401/429), rekordy bez sektora i EPS przechodzą przez filtry ("brak danych = przepuszczamy"),
# a raport wygląda normalnie. Poziomy wg odsetka pozycji listy głównej bez sektora: ok <= 30%, degraded 30-50%, poor > 50%.
DATA_QUALITY_DEGRADED_PCT = 30
DATA_QUALITY_POOR_PCT     = 50

def compute_data_quality(main_results: list, full_results: list) -> dict:
    n = len(main_results)
    nf = len(full_results)
    no_sector = sum(1 for r in main_results if r.get("sector") in (None, "--"))
    no_eps    = sum(1 for r in main_results if r.get("eps_ttm") is None)
    incompl   = sum(1 for r in main_results if r.get("data_incomplete"))
    full_inc  = sum(1 for r in full_results if r.get("data_incomplete"))
    pct = round(100 * no_sector / n, 1) if n else 0.0
    if not n:
        level = "n/a"
    elif pct > DATA_QUALITY_POOR_PCT:
        level = "poor"
    elif pct > DATA_QUALITY_DEGRADED_PCT:
        level = "degraded"
    else:
        level = "ok"
    return {
        "level":               level,
        "main_total":          n,
        "main_no_sector":      no_sector,
        "main_no_sector_pct":  pct,
        "main_no_eps":         no_eps,
        "main_incomplete":     incompl,
        "full_total":          nf,
        "full_incomplete_pct": round(100 * full_inc / nf, 1) if nf else 0.0,
    }

def run_screener():
    t0 = datetime.now()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    print("="*60)
    print(f"SCREENER START: {t0.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"SMI({SMI_LEN_K},{SMI_LEN_D},{SMI_LEN_EMA}) | Wyckoff W1 (akumulacja + dystrybucja)")
    print(f"Cache fundamentow: {CACHE_DIR}  (TTL {CACHE_TTL_H}h)")
    print("="*60)

    print("\n[Tickery] Pobieranie list spolek (rownolegly)...")
    with ThreadPoolExecutor(max_workers=4) as pool:
        f_sp500  = pool.submit(get_sp500)
        f_nasdaq = pool.submit(get_nasdaq)
        f_nyse   = pool.submit(get_nyse_amex)
        f_eu     = pool.submit(get_european_indices)
        usa = list(set(f_sp500.result() + f_nasdaq.result() + f_nyse.result()))
        usa = _drop_funds(usa)
        eu  = list(set(f_eu.result()))
    ticker_market = [(t,"USA") for t in usa] + [(t,"EU") for t in eu]
    print(f"\nLacznie: {len(ticker_market)} ({len(usa)} USA, {len(eu)} EU)")

    print("\n[Market Direction + Dane W1] Start rownolegly...")
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_mdir   = pool.submit(check_market_direction)
        f_weekly = pool.submit(phase1_weekly_signals, ticker_market)
        market_dir     = f_mdir.result()
        weekly_signals = f_weekly.result()
    if not market_dir["USA"] and not market_dir["EU"]:
        print("  Oba rynki ponizej SMA50W — sygnaly SMI maja nizsza wiarygodnosc!")
    sec_init()
    all_data       = phase2_collect(weekly_signals)
    print(f"      {sec_summary()}")

    # EARLY D1 to osobna lista – nie trafia do Full Scan ani do screenera głównego
    early_results = [r for r in all_data if r.get("signal") == EARLY_SIGNAL_LABEL]
    signal_data   = [r for r in all_data if r.get("signal") != EARLY_SIGNAL_LABEL]
    main_results = [r for r in signal_data if filter_main(r)]
    full_results = signal_data
    fuzzy_rescue_count = sum(1 for r in main_results if r.get("fuzzy_rescue"))
    if fuzzy_rescue_count:
        print(f"  Fuzzy rescue: {fuzzy_rescue_count} spolek w screenerze glownym dzieki "
              f"logice rozmytej (1 niespelniony twardy prog, fuzzy_score >= {MIN_FUZZY_SCORE})")

    # ── FAZA 3: Monthly SMI + MTF Score (tylko dla finalnej listy main_results) ──
    mtf_high_count = 0
    monthly_risk_count = 0
    if main_results:
        print(f"\n[3/3] SMI miesieczny (Monthly) + MTF Score -- "
              f"{len(main_results)} tickerow (finalna lista)...")
        m_tickers = [r["ticker"] for r in main_results]
        monthly_data = bulk_download(m_tickers, period="10y", interval="1mo")
        print(f"      Pobrano Monthly: {len(monthly_data)}")

        for r in main_results:
            df_m = monthly_data.get(r["ticker"])
            m_info = calc_monthly_zone(df_m)
            r["m_zone"]         = m_info["m_zone"]
            r["m_bullish"]      = m_info["m_bullish"]
            r["m_risk_warning"] = m_info["m_risk_warning"]
            r["mtf_score"]      = calc_mtf_score(r)
            if r["mtf_score"] >= 4:
                mtf_high_count += 1
            if r["m_risk_warning"]:
                monthly_risk_count += 1

        main_results.sort(
            key=lambda x: (
                {"Strong BUY": 0, "Turning Up": 1}.get(x.get("signal", ""), 2),
                -(x.get("tech_score_raw", 0) * 2 + (x.get("mtf_score") or 0)),
            )
        )
        print(f"      MTF Score>=4: {mtf_high_count} spolek | "
              f"Monthly Risk Warning: {monthly_risk_count} spolek | "
              f"Posortowano po tech_score*2 + mtf_score")
    # EARNINGS: tylko lista finalna + Early (1 zapytanie na spółkę, cache 24h)
    earnings_warn_count = 0
    if ENABLE_EARNINGS and (main_results or early_results):
        print(f"\n[3b/3] Daty wynikow -- {len(main_results) + len(early_results)} tickerow...")
        earnings_warn_count = add_earnings_info(main_results + early_results)
        print(f"      Wyniki w ciagu {EARNINGS_WARN_DAYS} dni: {earnings_warn_count} spolek")

    # full_results nie dostaje Monthly/MTF (informacyjne tylko na liście głównej)
    for r in full_results + early_results:
        r.setdefault("earnings_date", None)
        r.setdefault("days_to_earnings", None)
        r.setdefault("earnings_warning", False)
        r.setdefault("m_zone", "--")
        r.setdefault("m_bullish", False)
        r.setdefault("m_risk_warning", False)
        r.setdefault("mtf_score", None)

    elapsed = round((datetime.now()-t0).total_seconds()/60, 1)
    meta = {
        "generated_at":   datetime.now().isoformat(),
        "elapsed_min":    elapsed,
        "total_scanned":  len(ticker_market),
        "weekly_signals": sum(1 for v in weekly_signals.values()
                              if v.get("signal") != EARLY_SIGNAL_LABEL),
        "main_total":     len(main_results),
        "full_total":     len(full_results),
        "mtf_high_count":     mtf_high_count,
        "monthly_risk_count": monthly_risk_count,
        "fuzzy_rescue_count": fuzzy_rescue_count,
        "indicator":      f"SMI({SMI_LEN_K},{SMI_LEN_D},{SMI_LEN_EMA})",
        "market_direction": {
            "usa_above_sma50w": market_dir["USA"],
            "eu_above_sma50w":  market_dir["EU"],
            "usa_price":        market_dir.get("usa_price"),
            "usa_sma50w":       market_dir.get("usa_sma50w"),
            "eu_price":         market_dir.get("eu_price"),
            "eu_sma50w":        market_dir.get("eu_sma50w"),
        },
        # COMPAT: nowe pola meta na końcu
        "early_total":         len(early_results),
        "earnings_warn_count": earnings_warn_count,
        "closed_weekly_bar":   USE_CLOSED_WEEKLY_BAR,
        "fund_source_sec":     sum(1 for r in all_data if r.get("fund_source") == "SEC"),
        "fund_sec_foreign":    sum(1 for r in all_data if r.get("fin_report") == "20-F"),
        "data_quality":        compute_data_quality(main_results, full_results),
    }
    _dq = meta["data_quality"]
    print(f"      Jakosc danych: {_dq['level']} (lista glowna: {_dq['main_no_sector']}/{_dq['main_total']} bez sektora, "
          f"{_dq['main_no_eps']} bez EPS; Full Scan niekompletnych: {_dq['full_incomplete_pct']}%)")

    def _compat(rows):
        """COMPAT: dotychczasowe kolumny w dotychczasowej kolejności, nowe na końcu
        (ważne dla odbiorców CSV czytających kolumny po pozycji, np. n8n)."""
        out = []
        for r in rows:
            old = {k: v for k, v in r.items() if k not in NEW_OUTPUT_FIELDS}
            new = {k: r[k] for k in NEW_OUTPUT_FIELDS if k in r}
            out.append({**old, **new})
        return out

    def _save_outputs():
        full_c, main_c, early_c = _compat(full_results), _compat(main_results), _compat(early_results)
        for fname, d in [("results",full_c),("results_main",main_c),
                         ("results_early",early_c),("meta",meta)]:
            with open(f"{OUTPUT_DIR}/{fname}.json","w",encoding="utf-8") as f:
                json.dump(d, f, indent=2, ensure_ascii=False)
        if full_c:  pd.DataFrame(full_c).to_csv(f"{OUTPUT_DIR}/results.csv",index=False)
        if main_c:  pd.DataFrame(main_c).to_csv(f"{OUTPUT_DIR}/results_main.csv",index=False)
        if early_c: pd.DataFrame(early_c).to_csv(f"{OUTPUT_DIR}/results_early.csv",index=False)

    def _generate_html():
        print("\n[HTML] Generowanie raportow...")
        generate_html_main(meta, main_results, early_results)
        generate_html_full(meta, full_results)
        generate_html_index(meta)

    def _generate_tv():
        print("\n[TV] Listy TradingView...")
        generate_tradingview_lists(main_results, full_results, early_results)

    # OPT 5: zapis JSON/CSV, HTML i TV równolegle
    # WAŻNE: .result() na każdym future jest konieczne — bez tego wyjątki
    # rzucone w wątkach są całkowicie połykane i proces "kończy się sukcesem"
    # mimo że nic nie zostało zapisane. To był realny bug (patrz: incydent
    # z 30-sekundowym runem i pustymi wynikami).
    with ThreadPoolExecutor(max_workers=3) as pool:
        f_save = pool.submit(_save_outputs)
        f_html = pool.submit(_generate_html)
        f_tv   = pool.submit(_generate_tv)
        f_save.result()
        f_html.result()
        f_tv.result()

    print(f"\nCzas lacznie: {elapsed} min")
    print(f"Screener glowny : {len(main_results)} wynikow")
    print(f"Full Scan       : {len(full_results)} wynikow")
    print(f"Early D1        : {len(early_results)} wynikow")
    return main_results, full_results

if __name__ == "__main__":
    main_results, full_results = run_screener()
