import argparse
import asyncio
from collections import deque
import gc
import json
import os
import socket
import sqlite3
import time
import traceback
import uuid

import numpy as np
import uvloop
from telegram import Update
from telegram.ext import ApplicationBuilder, CommandHandler, ContextTypes

try:
    import psutil

    PSUTIL_DISPONIVEL = True
except Exception:
    psutil = None
    PSUTIL_DISPONIVEL = False

try:
    import ccxt.pro as ccxt

    CCXT_PRO_DISPONIVEL = True
except Exception:
    import ccxt.async_support as ccxt

    CCXT_PRO_DISPONIVEL = False

asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

# --- CONFIGURAÇÕES ---
TOKEN_TELEGRAM = os.getenv("TELEGRAM_TOKEN", "9017216769:AAFvv9kjSzsxThiN-aNEW0LjJYgd-OOMj-s").strip()
ARQUIVO_ESTADO = os.getenv("ARQUIVO_ESTADO", "estado_bot.json")
PASTA_REGISTROS = os.getenv("PASTA_REGISTROS", "dados_3d")
ARQUIVO_DB_3D = os.getenv("ARQUIVO_DB_3D", os.path.join(PASTA_REGISTROS, "inteligencia_3d.db"))
INSTANCIA_ID = os.getenv("INSTANCIA_ID") or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:4]}"

COOLDOWN_PADRAO_SEG = float(os.getenv("COOLDOWN_PADRAO_SEG", "900.0"))
COOLDOWN_RECOMPRA_SL_SEG = float(os.getenv("COOLDOWN_RECOMPRA_SL_SEG", "2700.0"))
COOLDOWN_RECOMPRA_24H_SEG = float(os.getenv("COOLDOWN_RECOMPRA_24H_SEG", "5.0"))
JANELA_RECOMPRA_24H_SEG = 86400.0
RECOMPRA_CONTINUA_24H = os.getenv("RECOMPRA_CONTINUA_24H", "1").strip().lower() in {"1", "true", "sim", "yes"}

JANELA_HISTORICO_RAM = 24
BOOK_DEPTH_WS = 10
JANELA_FLUXO_SEG = float(os.getenv("JANELA_FLUXO_SEG", "30.0"))
JANELA_VWAP_SEG = float(os.getenv("JANELA_VWAP_SEG", "1800.0"))
FLUXO_AMOSTRAS_MIN = int(os.getenv("FLUXO_AMOSTRAS_MIN", "3"))
MAX_BOOK_AGE_SEG = float(os.getenv("MAX_BOOK_AGE_SEG", "6.0"))
MAX_IND_AGE_SEG = float(os.getenv("MAX_IND_AGE_SEG", "180.0"))
CANDLE_REFRESH_SEG = float(os.getenv("CANDLE_REFRESH_SEG", "60.0"))

SLEEP_RAM_MONITOR_SEG = float(os.getenv("SLEEP_RAM_MONITOR_SEG", "5.0"))
WATCHDOG_INTERVALO_SEG = float(os.getenv("WATCHDOG_INTERVALO_SEG", "4.0"))
WATCHDOG_CONGELAMENTO_SEG = float(os.getenv("WATCHDOG_CONGELAMENTO_SEG", "20.0"))

# Indicadores (candles fechados 1m + 5m)
RSI_PERIODO = int(os.getenv("RSI_PERIODO", "14"))
ATR_PERIODO = int(os.getenv("ATR_PERIODO", "14"))
ADX_PERIODO = int(os.getenv("ADX_PERIODO", "14"))
STOCH_RSI_PERIODO = int(os.getenv("STOCH_RSI_PERIODO", "14"))
EMA_RAPIDA_PERIODO = int(os.getenv("EMA_RAPIDA_PERIODO", "9"))
EMA_LENTA_PERIODO = int(os.getenv("EMA_LENTA_PERIODO", "21"))

OB_TOP5_MIN_ENTRADA = float(os.getenv("OB_TOP5_MIN_ENTRADA", "0.16"))
OB_10N_MIN_ENTRADA = float(os.getenv("OB_10N_MIN_ENTRADA", "0.14"))
BOOK_INCERTEZA_MAX = float(os.getenv("BOOK_INCERTEZA_MAX", "0.35"))
IA_SCORE_MIN_ENTRADA = float(os.getenv("IA_SCORE_MIN_ENTRADA", "62.0"))
IA_SCORE_MIN_BYPASS = float(os.getenv("IA_SCORE_MIN_BYPASS", "78.0"))
IA_SCORE_BONUS_RECOMPRA = float(os.getenv("IA_SCORE_BONUS_RECOMPRA", "12.0"))

EMA_RAPIDA_SLOPE_MIN_PCT = float(os.getenv("EMA_RAPIDA_SLOPE_MIN_PCT", "0.00035"))
EMA21_SLOPE_MIN_PCT = float(os.getenv("EMA21_SLOPE_MIN_PCT", "0.00020"))
MAX_SPREAD_ENTRADA_PCT = float(os.getenv("MAX_SPREAD_ENTRADA_PCT", "0.0030"))

# RECOMPRA_PRESSAO_RAPIDA (critérios do print)
RECOMPRA_OB_TOP5_MIN = float(os.getenv("RECOMPRA_OB_TOP5_MIN", "0.20"))
RECOMPRA_OB_10N_MIN = float(os.getenv("RECOMPRA_OB_10N_MIN", "0.12"))
RECOMPRA_AGRESSAO_MIN = float(os.getenv("RECOMPRA_AGRESSAO_MIN", "0.56"))
RECOMPRA_SPREAD_MAX_PCT = float(os.getenv("RECOMPRA_SPREAD_MAX_PCT", "0.0030"))
RECOMPRA_PERSISTENCIA_MIN_SEG = float(os.getenv("RECOMPRA_PERSISTENCIA_MIN_SEG", "2.0"))
RECOMPRA_PERSISTENCIA_MAX_SEG = float(os.getenv("RECOMPRA_PERSISTENCIA_MAX_SEG", "3.0"))

# Detector de lateralização de curtíssimo prazo (15-30s)
JANELA_LATERAL_SEG = float(os.getenv("JANELA_LATERAL_SEG", "25.0"))
LATERAL_CURTA_AMPLITUDE_MAX_PCT = float(os.getenv("LATERAL_CURTA_AMPLITUDE_MAX_PCT", "0.0025"))
LATERAL_CURTA_VAR_MAX_PCT = float(os.getenv("LATERAL_CURTA_VAR_MAX_PCT", "0.0012"))

# Fluxo / VWAP / Slippage
IMBALANCE_MUITO_NEGATIVO = float(os.getenv("IMBALANCE_MUITO_NEGATIVO", "-0.40"))
AGRESSAO_COMPRA_MIN = float(os.getenv("AGRESSAO_COMPRA_MIN", "0.58"))
VWAP_DIST_MAX_PCT = float(os.getenv("VWAP_DIST_MAX_PCT", "0.018"))
VWAP_MIN_DIST_PCT = float(os.getenv("VWAP_MIN_DIST_PCT", "0.015"))
VWAP_BYPASS_MAX_PCT = float(os.getenv("VWAP_BYPASS_MAX_PCT", "0.022"))
VWAP_NOTIONAL_MIN_USD = float(os.getenv("VWAP_NOTIONAL_MIN_USD", "10000.0"))
SWEEP_USD_MIN = float(os.getenv("SWEEP_USD_MIN", "18000.0"))
SLIPPAGE_COMPRA_PCT = float(os.getenv("SLIPPAGE_COMPRA_PCT", "0.0008"))

# Carteiras e risco
MAX_POSICOES_SIMULTANEAS = int(os.getenv("MAX_POSICOES_SIMULTANEAS", "30"))
BANCA_INICIAL = float(os.getenv("BANCA_INICIAL", "3000.0"))
VALOR_TRADE_FIXO_USD = float(
    os.getenv("VALOR_TRADE_FIXO_USD", str(BANCA_INICIAL / max(MAX_POSICOES_SIMULTANEAS, 1)))
)
MAX_PERDA_USD_POR_TRADE = float(os.getenv("MAX_PERDA_USD_POR_TRADE", "2.50"))
MAX_EXPOSICAO_ABERTA_PCT = float(os.getenv("MAX_EXPOSICAO_ABERTA_PCT", "0.95"))
MAX_RECOMPRAS_DIA = int(os.getenv("MAX_RECOMPRAS_DIA", "2"))

# Timing e Bypass endurecido
TIMING_JANELA_MIN_SEG = float(os.getenv("TIMING_JANELA_MIN_SEG", "1.5"))
TIMING_JANELA_MAX_SEG = float(os.getenv("TIMING_JANELA_MAX_SEG", "6.0"))
TIMING_EXPIRA_SEG = float(os.getenv("TIMING_EXPIRA_SEG", "10.0"))
TIMING_RECUO_MIN_PCT = float(os.getenv("TIMING_RECUO_MIN_PCT", "0.0008"))
TIMING_RECUO_MAX_PCT = float(os.getenv("TIMING_RECUO_MAX_PCT", "0.0150"))
TIMING_BYPASS_SWEEP_MULT = float(os.getenv("TIMING_BYPASS_SWEEP_MULT", "2.2"))
TIMING_BYPASS_OB_MIN = float(os.getenv("TIMING_BYPASS_OB_MIN", "0.42"))
RECOMPRA_BYPASS_MULT = float(os.getenv("RECOMPRA_BYPASS_MULT", "1.75"))

# Stops e gestão A4
SL_PISO_ABSOLUTO_PCT = 0.002
SL_REPIQUE_PCT = float(os.getenv("SL_REPIQUE_PCT", "0.008"))
SL_PADRAO_PCT = float(os.getenv("SL_PADRAO_PCT", "0.014"))
SL_PREMIO_PCT = float(os.getenv("SL_PREMIO_PCT", "0.020"))
SL_ATR_MULT = float(os.getenv("SL_ATR_MULT", "1.6"))
SL_EXPELIR_3H_MAX_PCT = float(os.getenv("SL_EXPELIR_3H_MAX_PCT", "0.080"))
SL_EXPELIR_RATIO_3H = float(os.getenv("SL_EXPELIR_RATIO_3H", "2.2"))
SL_TEMPO_RECUO_SEG = float(os.getenv("SL_TEMPO_RECUO_SEG", "3600.0"))
SL_GATILHO_1H_PCT = float(os.getenv("SL_GATILHO_1H_PCT", "0.012"))
SL_PROXIMIDADE_1H_PCT = float(os.getenv("SL_PROXIMIDADE_1H_PCT", "0.0030"))
SL_RECUO_ALVOS_1H_PCT = float(os.getenv("SL_RECUO_ALVOS_1H_PCT", "0.0030"))
BREAK_EVEN_1H_PCT = float(os.getenv("BREAK_EVEN_1H_PCT", "0.0020"))
MAX_PERMANENCIA_SEG = float(os.getenv("MAX_PERMANENCIA_SEG", "14400.0"))
MOMENTUM_TIMEOUT_SEG = float(os.getenv("MOMENTUM_TIMEOUT_SEG", "2700.0"))
FLUXO_QUEDA_OB_MAX = float(os.getenv("FLUXO_QUEDA_OB_MAX", "-0.10"))

TAXA_BINANCE_COMPRA = float(os.getenv("TAXA_BINANCE_COMPRA", "0.00075"))
TAXA_BINANCE_VENDA = float(os.getenv("TAXA_BINANCE_VENDA", "0.00075"))
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "").strip()
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET", "").strip()

MIN_VOLUME_24H = float(os.getenv("MIN_VOLUME_24H", "500000"))
MAX_VOLUME_24H = float(os.getenv("MAX_VOLUME_24H", "8000000000"))
MIN_ALTA_24H_PCT = float(os.getenv("MIN_ALTA_24H_PCT", "0.0"))
ADX_MINIMO = float(os.getenv("ADX_MINIMO", "26.0"))
ADX_MINIMO_BYPASS = float(os.getenv("ADX_MINIMO_BYPASS", "30.0"))
ADX_BONUS_RECOMPRA = float(os.getenv("ADX_BONUS_RECOMPRA", "6.0"))
LATERAL_VAR_1H_MIN = float(os.getenv("LATERAL_VAR_1H_MIN", "0.007"))
LATERAL_VAR_3H_MIN = float(os.getenv("LATERAL_VAR_3H_MIN", "0.014"))
DI_SPREAD_MIN_NORMAL = float(os.getenv("DI_SPREAD_MIN_NORMAL", "1.5"))

BOOK_PESO_TOP5 = 0.75
BOOK_PESO_6_A_10 = 0.25
PESOS_NIVEIS_BOOK_10 = [
    0.24, 0.18, 0.14, 0.11, 0.08,
    0.06, 0.055, 0.05, 0.045, 0.04,
]
TRAILING_ATIVACAO_FIXA = 0.0040
TRAILING_RECUO_BASE = 0.0005

PERDA_GLOBAL_MAX_PCT = float(os.getenv("PERDA_GLOBAL_MAX_PCT", "0.04"))
PAUSA_GLOBAL_24H_SEG = 86400.0
MAX_WATCHERS = max(int(os.getenv("MAX_WATCHERS", "60")), MAX_POSICOES_SIMULTANEAS)
SLEEP_SUPERVISOR_SEG = 0.50
SLEEP_INDICADORES_SEG = 1.0
SLEEP_PAINEL_SEG = 3.0

stats = {
    "banca": BANCA_INICIAL,
    "pico_global_referencia": BANCA_INICIAL,
    "patrimonio_atual": BANCA_INICIAL,
    "patrimonio_risco_pct": 0.0,
    "pnl_nao_realizado": 0.0,
    "taxas_pagas_total": 0.0,
    "perdas_por_motivo": {},
    "drawdown_atual_pct": 0.0,
    "trava_ativa": False,
    "pausa_compras_24h": False,
    "pausa_ate_ts": 0.0,
    "lucro_liq": 0.0,
    "win": 0,
    "loss": 0,
    "compras_total": 0,
    "recompras_24h_total": 0,
    "volume_comprado_usd": 0.0,
    "ultima_compra": "Nenhuma ainda",
    "ts_ultima_compra": 0.0,
    "ultima_venda": "Nenhuma ainda",
    "ts_ultima_venda": 0.0,
    "ultimo_bloqueio_compra": "Nenhum",
    "ciclos_supervisor": 0,
    "ts_ultimo_ciclo": 0.0,
    "ts_ultimo_painel": 0.0,
    "ts_ultimo_tickers": 0.0,
    "ts_ultimo_watchdog": 0.0,
    "ciclos_watchdog": 0,
    "reconexoes_watchdog": 0,
    "erros_db": 0,
    "moeda_propicia": "Nenhuma no momento",
    "ia_win_rate_hist": 0.5,
}

market_data, price_history, active_workers, indicators_cache = {}, {}, {}, {}
_fluxo_eventos = {}
_vwap_eventos = {}
_cvd_hist = {}
_precos_curtos_hist = {}
_microtopo_hist = {}
_recompra_pressao_inicio = {}
cooldowns = {}
_recompras_hist = {}
ws_tickers_cache = {}
positions = {}
_timing_estado = {}

_candles_1m_cache = {}
_candles_5m_cache = {}
_candles_fetch_em_andamento = set()
_db_conn = None
_ultimo_save_estado = 0.0
_venda_lock = asyncio.Lock()


class A2OrderBook:
    @staticmethod
    def calcular_pressao_10_niveis(bids, asks):
        niveis = min(len(PESOS_NIVEIS_BOOK_10), max(1, BOOK_DEPTH_WS))
        pesos = np.asarray(PESOS_NIVEIS_BOOK_10[:niveis], dtype=float)
        imb_niveis = []
        notional_bids = notional_asks = 0.0
        notional_top5_b = notional_top5_a = 0.0
        for i in range(niveis):
            pb = float(bids[i][0] or 0.0) if i < len(bids) else 0.0
            qb = float(bids[i][1] or 0.0) if i < len(bids) else 0.0
            pa = float(asks[i][0] or 0.0) if i < len(asks) else 0.0
            qa = float(asks[i][1] or 0.0) if i < len(asks) else 0.0
            nb, na = pb * qb, pa * qa
            notional_bids += nb
            notional_asks += na
            if i < 5:
                notional_top5_b += nb
                notional_top5_a += na
            total = nb + na
            imb_niveis.append(((nb - na) / total) if total > 0.0 else 0.0)
        imb_arr = np.asarray(imb_niveis, dtype=float)
        top_n = min(5, niveis)
        imb_top5 = float(np.sum(pesos[:top_n] * imb_arr[:top_n]) / max(float(np.sum(pesos[:top_n])), 1e-9))
        if niveis > 5:
            imb_6_10 = float(np.sum(pesos[5:] * imb_arr[5:]) / max(float(np.sum(pesos[5:])), 1e-9))
            pressao_10n = (BOOK_PESO_TOP5 * imb_top5) + (BOOK_PESO_6_A_10 * imb_6_10)
        else:
            pressao_10n = imb_top5
        ob_top5 = float(np.clip((notional_top5_b - notional_top5_a) / (notional_top5_b + notional_top5_a + 1e-9), -1.0, 1.0))
        return float(np.clip(pressao_10n, -1.0, 1.0)), ob_top5, notional_bids, notional_asks, niveis

    @staticmethod
    def analisar_incerteza(md, bids=None, asks=None):
        md = md or {}
        ob_top5 = float(md.get("ob_pressao_top5", 0.0))
        ob_10n = float(md.get("ob_pressao", ob_top5))
        not_b = float(md.get("ob_vol_bids", 0.0))
        not_a = float(md.get("ob_vol_asks", 0.0))
        spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
        livro_raso = ((not_b + not_a) < 25000.0) or (spread_pct > MAX_SPREAD_ENTRADA_PCT * 0.85)
        iceberg_suspeito = abs(ob_top5 - ob_10n) >= 0.40
        cvd_usd = float(md.get("cvd_usd_janela", 0.0))
        absorcao_ativa = (cvd_usd > 0.0) and (not_a > not_b * 1.8) and (ob_top5 < 0.12)

        parede_anomala = False
        if bids and asks:
            b_sub = bids[1:5]
            a_sub = asks[1:5]
            if b_sub and a_sub:
                b1_not = float(bids[0][0] or 0.0) * float(bids[0][1] or 0.0)
                a1_not = float(asks[0][0] or 0.0) * float(asks[0][1] or 0.0)
                b_rest = sum(float(x[0] or 0.0) * float(x[1] or 0.0) for x in b_sub) / len(b_sub)
                a_rest = sum(float(x[0] or 0.0) * float(x[1] or 0.0) for x in a_sub) / len(a_sub)
                if (b_rest > 0.0 and b1_not > b_rest * 4.0) or (a_rest > 0.0 and a1_not > a_rest * 4.0):
                    parede_anomala = True

        nivel = 0.0
        motivos = []
        if livro_raso:
            nivel += 0.35
            motivos.append("LIVRO_RASO")
        if iceberg_suspeito:
            nivel += 0.35
            motivos.append("ICEBERG_DIV")
        if absorcao_ativa:
            nivel += 0.35
            motivos.append("ABSORCAO")
        if parede_anomala:
            nivel += 0.25
            motivos.append("PAREDE_BOOK")
        return {"incerteza": float(np.clip(nivel, 0.0, 1.0)), "motivos": motivos}


class MarketIntelligenceIA:
    @staticmethod
    def atualizar_win_rate_db():
        try:
            conn = obter_db()
            rows = conn.execute("SELECT pnl_liquido_usd FROM pnl_ledger ORDER BY ts DESC LIMIT 80;").fetchall()
            if rows:
                wins = sum(1 for (pnl,) in rows if float(pnl or 0.0) > 0.0)
                stats["ia_win_rate_hist"] = wins / len(rows)
        except Exception:
            pass

    @staticmethod
    def calcular_score(symbol, md, ind, preco_atual, vwap_seguro):
        md, ind = md or {}, ind or {}
        rsi = float(ind.get("rsi", 50.0))
        adx = float(ind.get("adx", 0.0))
        ob_top5 = float(md.get("ob_pressao_top5", 0.0))
        ob_10n = float(md.get("ob_pressao", 0.0))
        cvd_usd = float(md.get("cvd_usd_janela", 0.0))
        ema9_ok = bool(ind.get("ema9_inclinada", False))
        ema21_ok = bool(ind.get("ema21_inclinada", False))
        incerteza = float(md.get("book_incerteza", 0.0))

        score = 0.0
        score += 18.0 if (vwap_seguro <= 0.0 or preco_atual >= vwap_seguro) else 0.0
        score += 14.0 if ema9_ok else 0.0
        score += 10.0 if ema21_ok else 0.0
        score += float(np.clip((adx / max(ADX_MINIMO, 1.0)) * 14.0, 0.0, 18.0))
        score += float(np.clip((ob_top5 + 0.15) * 24.0, 0.0, 15.0))
        score += float(np.clip((ob_10n + 0.15) * 18.0, 0.0, 10.0))
        score += 10.0 if (50.0 <= rsi <= 80.0 and cvd_usd > 0.0) else 0.0
        score += (float(stats.get("ia_win_rate_hist", 0.5)) - 0.5) * 15.0
        score -= incerteza * 25.0
        return float(np.clip(score, 0.0, 100.0))


class RiskManager:
    @staticmethod
    def exposicao_aberta_usd():
        return sum(float((p or {}).get("valor_usd", 0.0)) for p in positions.values())

    @staticmethod
    def saldo_disponivel():
        return max(0.0, float(stats.get("banca", BANCA_INICIAL) or 0.0) - RiskManager.exposicao_aberta_usd())

    @staticmethod
    def risco_aberto_estimado_usd():
        return sum(float((p or {}).get("valor_usd", 0.0)) * float((p or {}).get("sl_pct", SL_PADRAO_PCT)) for p in positions.values())

    @staticmethod
    def pode_abrir_posicao(valor_usd):
        banca = max(float(stats.get("banca", BANCA_INICIAL) or 0.0), 1e-9)
        if len(positions) >= MAX_POSICOES_SIMULTANEAS:
            return False, f"SEM_VAGA ({len(positions)}/{MAX_POSICOES_SIMULTANEAS})"
        if RiskManager.saldo_disponivel() < valor_usd:
            return False, f"SEM_SALDO_LIVRE (${RiskManager.saldo_disponivel():.2f})"
        exp_pct = (RiskManager.exposicao_aberta_usd() + valor_usd) / banca
        if exp_pct > MAX_EXPOSICAO_ABERTA_PCT:
            return False, f"EXPOSICAO_MAX ({exp_pct*100:.1f}%)"
        return True, "OK"

    @staticmethod
    def calcular_sl_atr_e_filtro_3h(symbol, preco_compra, ind, valor_usd, perfil="PADRAO"):
        entry = max(float(preco_compra or 0.0), 1e-9)
        ind = ind or {}
        atr_pct = max(float(ind.get("atr_5m_pct", 0.0) or 0.0), float(ind.get("atr_pct", 0.0) or 0.0))
        sl_perfil = SL_REPIQUE_PCT if perfil == "REPIQUE" else (SL_PREMIO_PCT if perfil == "PREMIO" else SL_PADRAO_PCT)
        sl_base = ((sl_perfil * 0.4) + (atr_pct * SL_ATR_MULT * 0.6)) if atr_pct > 0.0 else sl_perfil
        sl_pct = float(np.clip(sl_base, SL_PISO_ABSOLUTO_PCT, SL_PREMIO_PCT))

        perda_max_pct = MAX_PERDA_USD_POR_TRADE / max(float(valor_usd or 1.0), 1e-9)
        sl_pct = max(SL_PISO_ABSOLUTO_PCT, min(sl_pct, perda_max_pct))

        var_3h_pct = float(ind.get("var_3h_pct", atr_pct * 4.0) or 0.0)
        expelir_sl = bool(
            var_3h_pct >= SL_EXPELIR_3H_MAX_PCT
            or (var_3h_pct > (sl_pct * SL_EXPELIR_RATIO_3H) and var_3h_pct > SL_PREMIO_PCT)
        )
        return sl_pct, var_3h_pct, expelir_sl


class A4TradeManager:
    @staticmethod
    def recuo_trailing_adaptativo(pico_pct):
        if pico_pct <= 0.0040:
            return 0.0005
        if pico_pct <= 0.0060:
            return 0.0010
        if pico_pct <= 0.0120:
            return 0.0015
        return 0.0022

    @staticmethod
    def avaliar_posicao(symbol, bid, pos, agora_mono):
        entry = float(pos["entry"])
        var_pct = (bid - entry) / max(entry, 1e-9)
        if var_pct >= 0.0:
            pos["sempre_negativo"] = False
            pos["ts_ultimo_novo_topo_mono"] = agora_mono
            pos["ts_ultimo_topo_epoch"] = time.time()
        pico_pct = max(float(pos.get("pico_pct", 0.0)), var_pct)
        if pico_pct > float(pos.get("pico_pct", 0.0)):
            pos["ts_ultimo_novo_topo_mono"] = agora_mono
            pos["ts_ultimo_topo_epoch"] = time.time()
        pos["pico_pct"] = pico_pct
        tempo_aberta = max(0.0, agora_mono - float(pos.get("ts_compra_mono", agora_mono)))

        if pico_pct >= TRAILING_ATIVACAO_FIXA:
            pos["trailing_ativo"] = True
            recuo = A4TradeManager.recuo_trailing_adaptativo(pico_pct)
            pos["recuo_trailing_pct"] = recuo
            preco_trailing = entry * (1.0 + (pico_pct - recuo))
            if preco_trailing > float(pos.get("sl", 0.0)):
                pos["sl"] = preco_trailing

        if (not pos.get("trailing_ativo")) and tempo_aberta >= SL_TEMPO_RECUO_SEG:
            sl_atual = float(pos.get("sl", 0.0) or 0.0)
            sl_base_pct = float(pos.get("sl_base_pct", pos.get("sl_pct", SL_PREMIO_PCT)))
            dist_sl = ((bid - sl_atual) / max(bid, 1e-9)) if sl_atual > 0.0 else 999.0
            if (not pos.get("sl_recuado_1h")) and sl_base_pct > SL_GATILHO_1H_PCT and var_pct < 0.0 and dist_sl <= SL_PROXIMIDADE_1H_PCT:
                novo_sl_pct = max(SL_PISO_ABSOLUTO_PCT, sl_base_pct - SL_RECUO_ALVOS_1H_PCT)
                novo_sl_preco = entry * (1.0 - novo_sl_pct)
                pos["sl_recuado_1h"] = True
                if novo_sl_preco > sl_atual and novo_sl_preco < bid:
                    pos["sl"] = novo_sl_preco
                    pos["sl_pct"] = novo_sl_pct
            if (not pos.get("break_even_1h")) and bool(pos.get("sempre_negativo", False)) and var_pct < 0.0 and dist_sl <= SL_PROXIMIDADE_1H_PCT:
                preco_be = entry * (1.0 + BREAK_EVEN_1H_PCT)
                pos["break_even_1h"] = True
                if preco_be > sl_atual:
                    pos["sl"] = preco_be

        md = market_data.get(symbol) or {}
        ind = indicators_cache.get(symbol) or {}
        ema9 = float(ind.get("ema9", bid))
        ob_top5 = float(md.get("ob_pressao_top5", 0.0))
        cvd_usd = float(md.get("cvd_usd_janela", 0.0))
        if tempo_aberta >= 900.0 and var_pct < -0.004 and bid < ema9 * 0.996 and ob_top5 <= FLUXO_QUEDA_OB_MAX and cvd_usd < 0.0:
            return True, calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid), "PERDA_MOMENTUM"

        tempo_sem_topo = agora_mono - float(pos.get("ts_ultimo_novo_topo_mono", pos.get("ts_compra_mono", agora_mono)))
        if (not pos.get("trailing_ativo")) and tempo_aberta >= MOMENTUM_TIMEOUT_SEG and tempo_sem_topo >= MOMENTUM_TIMEOUT_SEG and var_pct < 0.002:
            return True, calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid), "SEM_EVOLUCAO_TIMEOUT"

        if tempo_aberta >= MAX_PERMANENCIA_SEG:
            return True, calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid), "MAX_PERMANENCIA"

        if bid <= float(pos.get("sl", 0.0)):
            pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
            if pos.get("trailing_ativo"):
                return True, pnl_usd, ("TRAILING" if pnl_usd > 0 else "TRAILING_TAXA")
            if pos.get("break_even_1h"):
                return True, pnl_usd, "BREAK_EVEN_1H"
            return True, pnl_usd, ("STOP_LOSS_1H" if pos.get("sl_recuado_1h") else "STOP_LOSS")

        return False, 0.0, ""


def _garantir_pasta():
    try:
        os.makedirs(PASTA_REGISTROS, exist_ok=True)
    except Exception:
        pass


def obter_db():
    global _db_conn
    if _db_conn is not None:
        return _db_conn
    _garantir_pasta()
    conn = sqlite3.connect(ARQUIVO_DB_3D, check_same_thread=False, timeout=15.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS pnl_ledger (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL, ts REAL NOT NULL, perfil TEXT NOT NULL,
            entry REAL NOT NULL, exit_price REAL NOT NULL, valor_usd REAL NOT NULL,
            pnl_bruto_usd REAL NOT NULL, taxa_usd REAL NOT NULL, pnl_liquido_usd REAL NOT NULL,
            pico_pct REAL NOT NULL, motivo_saida TEXT NOT NULL
        );
        """
    )
    conn.commit()
    _db_conn = conn
    return _db_conn


def calcular_pnl_detalhado_binance(valor_usd, entry, exit_price):
    valor = float(valor_usd or 0.0)
    ent = max(float(entry or 0.0), 1e-9)
    sai = max(float(exit_price or 0.0), 0.0)
    if valor <= 0.0 or sai <= 0.0:
        return 0.0, 0.0, 0.0
    var_pct = (sai - ent) / ent
    bruto = valor * var_pct
    taxa = valor * (TAXA_BINANCE_COMPRA + TAXA_BINANCE_VENDA * (1.0 + var_pct))
    return bruto, taxa, bruto - taxa


def calcular_pnl_liquido_binance(valor_usd, entry, exit_price):
    _, _, liq = calcular_pnl_detalhado_binance(valor_usd, entry, exit_price)
    return liq


def _podar_recompras_24h(symbol, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    corte = now - JANELA_RECOMPRA_24H_SEG
    raw = _recompras_hist.get(symbol)
    if isinstance(raw, dict):
        ts_ant = float(raw.get("ultimo_ts", 0.0) or 0.0)
        qtd_ant = int(raw.get("qtd", 0) or 0)
        evs = [ts_ant] * max(0, min(qtd_ant, 10)) if ts_ant >= corte else []
    elif isinstance(raw, list):
        evs = [float(x) for x in raw if float(x or 0.0) >= corte]
    else:
        evs = []
    _recompras_hist[symbol] = evs
    return evs


def _registrar_recompra_24h(symbol, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    evs = _podar_recompras_24h(symbol, now)
    evs.append(now)
    _recompras_hist[symbol] = evs
    total_24h = sum(len(_podar_recompras_24h(s, now)) for s in list(_recompras_hist.keys()))
    stats["recompras_24h_total"] = total_24h
    return len(evs)


def _recompras_24h(symbol, agora_ts=None):
    return len(_podar_recompras_24h(symbol, agora_ts))


def _recompras_hoje(symbol):
    return _recompras_24h(symbol, time.time())


def _registrar_preco_curto(symbol, preco, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    p = float(preco or 0.0)
    if p <= 0.0:
        return
    dq = _precos_curtos_hist.setdefault(symbol, deque(maxlen=1000))
    dq.append((now, p))
    corte = now - JANELA_LATERAL_SEG
    while dq and dq[0][0] < corte:
        dq.popleft()

    dq_topo = _microtopo_hist.setdefault(symbol, deque(maxlen=200))
    dq_topo.append((now, p))
    corte_topo = now - 90.0
    while dq_topo and dq_topo[0][0] < corte_topo:
        dq_topo.popleft()


def _detectar_lateralizacao_curta(symbol, bid, cvd_usd, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    _registrar_preco_curto(symbol, bid, now)
    dq = _precos_curtos_hist.get(symbol)
    if not dq or len(dq) < 5:
        return False, "SEM_AMOSTRA_CURTA"
    precos = np.asarray([p for _, p in dq], dtype=float)
    p_ini, p_fim = float(precos[0]), float(precos[-1])
    p_min, p_max = float(np.min(precos)), float(np.max(precos))
    amplitude_pct = (p_max - p_min) / max(p_ini, 1e-9)
    var_pct = (p_fim - p_ini) / max(p_ini, 1e-9)

    dq_cvd = _cvd_hist.get(symbol)
    aceleracao_compradora = False
    if dq_cvd and len(dq_cvd) >= 2:
        aceleracao_compradora = float(dq_cvd[-1][1]) > float(dq_cvd[0][1])

    if cvd_usd > 0.0 and amplitude_pct <= LATERAL_CURTA_AMPLITUDE_MAX_PCT and abs(var_pct) <= LATERAL_CURTA_VAR_MAX_PCT:
        return True, "LATERALIZACAO_CVD_SEM_AVANCO"
    if cvd_usd > 0.0 and aceleracao_compradora and var_pct <= 0.0002:
        return True, "ACELERACAO_SEM_PROGRESSO"
    return False, "OK"


def _rompeu_microtopo(symbol, bid, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    dq_topo = _microtopo_hist.get(symbol)
    if not dq_topo or len(dq_topo) < 4:
        return False
    anteriores = [p for ts, p in dq_topo if (now - ts) >= 2.0]
    if not anteriores:
        return False
    return float(bid) > max(anteriores)


def registrar_trade_fluxo_e_vwap(symbol, side, qtd, preco, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    p = float(preco or 0.0)
    q = float(qtd or 0.0)
    if p <= 0.0 or q <= 0.0:
        return
    notional_usd = p * q
    _fluxo_eventos.setdefault(symbol, deque(maxlen=4000)).append((now, side, notional_usd))
    _vwap_eventos.setdefault(symbol, deque(maxlen=4000)).append((now, notional_usd, q))
    podar_fluxo_e_vwap(symbol, now)


def podar_fluxo_e_vwap(symbol, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    dq_f = _fluxo_eventos.get(symbol)
    corte_f = now - JANELA_FLUXO_SEG
    while dq_f and dq_f[0][0] < corte_f:
        dq_f.popleft()
    amostras_f = len(dq_f) if dq_f else 0
    buy_usd = sum(n for _, s, n in (dq_f or ()) if s == "buy")
    sell_usd = sum(n for _, s, n in (dq_f or ()) if s == "sell")
    cvd_usd = buy_usd - sell_usd
    agressao = (buy_usd / (buy_usd + sell_usd)) if (buy_usd + sell_usd) > 0.0 else 0.5

    dq_cvd = _cvd_hist.setdefault(symbol, deque(maxlen=200))
    dq_cvd.append((now, cvd_usd))
    corte_cvd = now - 15.0
    while dq_cvd and dq_cvd[0][0] < corte_cvd:
        dq_cvd.popleft()
    cvd_crescente = len(dq_cvd) >= 2 and float(dq_cvd[-1][1]) > float(dq_cvd[0][1])

    dq_v = _vwap_eventos.get(symbol)
    corte_v = now - JANELA_VWAP_SEG
    while dq_v and dq_v[0][0] < corte_v:
        dq_v.popleft()
    pv_usd = sum(pv for _, pv, _ in (dq_v or ()))
    vol_q = sum(q for _, _, q in (dq_v or ()))
    vwap_janela = (pv_usd / vol_q) if vol_q > 0.0 else 0.0

    md = market_data.get(symbol)
    if md is not None:
        md["buy_usd"] = buy_usd
        md["sell_usd"] = sell_usd
        md["cvd_usd_janela"] = cvd_usd
        md["cvd_crescente"] = cvd_crescente
        md["sweep_usd"] = max(0.0, cvd_usd)
        md["agressao_compra"] = agressao
        md["fluxo_amostras"] = amostras_f
        md["vwap_notional_usd"] = pv_usd
        if vwap_janela > 0.0:
            md["vwap"] = vwap_janela
    return buy_usd, sell_usd, cvd_usd, agressao, vwap_janela, pv_usd


def _escrever_json_atomico(caminho, payload):
    tmp = f"{caminho}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp, caminho)


def salvar_estado(forcar=False):
    global _ultimo_save_estado
    agora = time.monotonic()
    if not forcar and (agora - _ultimo_save_estado) < 5.0:
        return
    _ultimo_save_estado = agora
    try:
        _escrever_json_atomico(
            ARQUIVO_ESTADO,
            {
                "instancia_id": INSTANCIA_ID,
                "atualizado_em": time.strftime("%Y-%m-%d %H:%M:%S"),
                "stats": stats,
                "positions": positions,
                "cooldowns": cooldowns,
                "recompras_hist": _recompras_hist,
            },
        )
    except Exception:
        pass


def carregar_estado_persistido():
    if not os.path.exists(ARQUIVO_ESTADO):
        return
    try:
        with open(ARQUIVO_ESTADO, "r", encoding="utf-8") as f:
            data = json.load(f) or {}
        if isinstance(data.get("stats"), dict):
            stats.update(data["stats"])
        now_ts, now_mono = time.time(), time.monotonic()
        if isinstance(data.get("positions"), dict):
            for sym, pos in data["positions"].items():
                if not isinstance(pos, dict):
                    continue
                idade_compra_s = max(0.0, now_ts - float(pos.get("ts_compra_epoch", now_ts)))
                idade_topo_s = max(0.0, now_ts - float(pos.get("ts_ultimo_topo_epoch", pos.get("ts_compra_epoch", now_ts))))
                pos["ts_compra_mono"] = now_mono - idade_compra_s
                pos["ts_ultimo_novo_topo_mono"] = now_mono - idade_topo_s
                pos["ultimo_tick_mono"] = now_mono
                positions[sym] = pos
        if isinstance(data.get("cooldowns"), dict):
            for sym, cd in data["cooldowns"].items():
                if isinstance(cd, dict) and float(cd.get("ate", 0.0)) > now_ts:
                    cooldowns[sym] = cd
        if isinstance(data.get("recompras_hist"), dict):
            _recompras_hist.update(data["recompras_hist"])
            for sym in list(_recompras_hist.keys()):
                _podar_recompras_24h(sym, now_ts)
    except Exception:
        pass


def wilder_smoothing(data, period):
    arr = np.asarray(data, dtype=float)
    if len(arr) < period:
        return np.array([float(np.mean(arr))] if len(arr) else [0.0])
    out = np.zeros_like(arr)
    out[period - 1] = float(np.mean(arr[:period]))
    alpha = 1.0 / period
    for i in range(period, len(arr)):
        out[i] = out[i - 1] * (1.0 - alpha) + arr[i] * alpha
    return out[period - 1 :]


def calcular_ema(data, period=9):
    arr = np.asarray(data, dtype=float)
    if len(arr) == 0:
        return 0.0
    if len(arr) < period:
        return float(np.mean(arr))
    alpha = 2.0 / (period + 1.0)
    ema = float(arr[0])
    for v in arr[1:]:
        ema = alpha * float(v) + (1.0 - alpha) * ema
    return float(ema)


def calcular_rsi_serie(closes, period=14):
    arr = np.asarray(closes, dtype=float)
    if len(arr) <= period:
        return np.array([50.0])
    deltas = np.diff(arr)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_g = wilder_smoothing(gains, period)
    avg_l = wilder_smoothing(losses, period)
    n = min(len(avg_g), len(avg_l))
    avg_g, avg_l = avg_g[-n:], avg_l[-n:]
    return 100.0 - (100.0 / (1.0 + (avg_g / (avg_l + 1e-9))))


def calcular_stoch_rsi_real(closes, rsi_period=14, stoch_period=14):
    rsi_s = calcular_rsi_serie(closes, rsi_period)
    if len(rsi_s) < 3:
        val = float(rsi_s[-1]) if len(rsi_s) else 50.0
        return val, val, val
    k_vals = []
    for i in range(len(rsi_s)):
        win = rsi_s[max(0, i - stoch_period + 1) : i + 1]
        lo, hi = float(np.min(win)), float(np.max(win))
        k_vals.append(((rsi_s[i] - lo) / (hi - lo + 1e-9)) * 100.0)
    k_arr = np.asarray(k_vals, dtype=float)
    return float(rsi_s[-1]), float(np.mean(k_arr[-2:])), float(np.mean(k_arr[-3:]))


def calcular_adx_e_atr_ohlcv(ohlcv_fechado, atr_period=14, adx_period=14):
    high = np.asarray([float(c[2] or 0.0) for c in ohlcv_fechado], dtype=float)
    low = np.asarray([float(c[3] or 0.0) for c in ohlcv_fechado], dtype=float)
    close = np.asarray([float(c[4] or 0.0) for c in ohlcv_fechado], dtype=float)
    if len(close) < max(atr_period, adx_period) + 3:
        return 0.0, 0.0, 0.0, 0.0
    tr = np.maximum(high[1:] - low[1:], np.maximum(np.abs(high[1:] - close[:-1]), np.abs(low[1:] - close[:-1])))
    plus_dm = np.where((high[1:] - high[:-1]) > (low[:-1] - low[1:]), np.maximum(high[1:] - high[:-1], 0.0), 0.0)
    minus_dm = np.where((low[:-1] - low[1:]) > (high[1:] - high[:-1]), np.maximum(low[:-1] - low[1:], 0.0), 0.0)

    atr_s = wilder_smoothing(tr, atr_period)
    p_dm_s = wilder_smoothing(plus_dm, adx_period)
    m_dm_s = wilder_smoothing(minus_dm, adx_period)
    n = min(len(atr_s), len(p_dm_s), len(m_dm_s))
    atr_s, p_dm_s, m_dm_s = atr_s[-n:], p_dm_s[-n:], m_dm_s[-n:]

    p_di_s = 100.0 * (p_dm_s / (atr_s + 1e-9))
    m_di_s = 100.0 * (m_dm_s / (atr_s + 1e-9))
    dx_s = 100.0 * np.abs(p_di_s - m_di_s) / (p_di_s + m_di_s + 1e-9)
    adx_s = wilder_smoothing(dx_s, adx_period)
    return float(adx_s[-1]), float(p_di_s[-1]), float(m_di_s[-1]), float(atr_s[-1]) / max(float(close[-1]), 1e-9)


async def atualizar_candles_symbol(exchange, symbol, agora_mono):
    if symbol in _candles_fetch_em_andamento:
        return
    c1 = _candles_1m_cache.get(symbol)
    c5 = _candles_5m_cache.get(symbol)
    precisa_1m = (c1 is None) or ((agora_mono - float(c1.get("ts_mono", 0.0))) >= CANDLE_REFRESH_SEG)
    precisa_5m = (c5 is None) or ((agora_mono - float(c5.get("ts_mono", 0.0))) >= CANDLE_REFRESH_SEG * 2.0)
    if not precisa_1m and not precisa_5m:
        return
    _candles_fetch_em_andamento.add(symbol)
    try:
        if precisa_1m:
            ohlcv1 = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="1m", limit=80), timeout=8.0)
            if ohlcv1 and len(ohlcv1) >= RSI_PERIODO + ADX_PERIODO + 5:
                _candles_1m_cache[symbol] = {"ts_mono": time.monotonic(), "ohlcv": ohlcv1[:-1]}
        if precisa_5m:
            ohlcv5 = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="5m", limit=80), timeout=8.0)
            if ohlcv5 and len(ohlcv5) >= RSI_PERIODO + ADX_PERIODO + 5:
                _candles_5m_cache[symbol] = {"ts_mono": time.monotonic(), "ohlcv": ohlcv5[:-1]}
    except Exception:
        pass
    finally:
        _candles_fetch_em_andamento.discard(symbol)


def get_indicators_from_candles(symbol, md=None, agora_mono=None):
    now_m = time.monotonic() if agora_mono is None else agora_mono
    c1 = _candles_1m_cache.get(symbol)
    c5 = _candles_5m_cache.get(symbol)
    if not c1 or not c1.get("ohlcv"):
        return None
    closes1 = [float(c[4] or 0.0) for c in c1["ohlcv"]]
    if len(closes1) < RSI_PERIODO + ADX_PERIODO + 4:
        return None

    rsi, stoch_rsi_k, stoch_rsi_d = calcular_stoch_rsi_real(closes1, RSI_PERIODO, STOCH_RSI_PERIODO)
    adx_1m, p_di, m_di, atr_1m_pct = calcular_adx_e_atr_ohlcv(c1["ohlcv"], ATR_PERIODO, ADX_PERIODO)
    ema9 = calcular_ema(closes1, EMA_RAPIDA_PERIODO)
    ema9_prev = calcular_ema(closes1[:-2], EMA_RAPIDA_PERIODO)
    ema21 = calcular_ema(closes1, EMA_LENTA_PERIODO)
    ema21_prev = calcular_ema(closes1[:-2], EMA_LENTA_PERIODO)

    atr_5m_pct, var_1h_pct, var_3h_pct = atr_1m_pct, atr_1m_pct * 3.0, atr_1m_pct * 5.0
    if c5 and c5.get("ohlcv"):
        ohlcv5 = c5["ohlcv"]
        _, _, _, atr_5m_pct = calcular_adx_e_atr_ohlcv(ohlcv5, ATR_PERIODO, ADX_PERIODO)
        highs5 = np.asarray([float(c[2] or 0.0) for c in ohlcv5], dtype=float)
        lows5 = np.asarray([float(c[3] or 0.0) for c in ohlcv5], dtype=float)
        closes5 = np.asarray([float(c[4] or 0.0) for c in ohlcv5], dtype=float)
        if len(closes5) >= 12:
            var_1h_pct = float((np.max(highs5[-12:]) - np.min(lows5[-12:])) / max(float(closes5[-12]), 1e-9))
        if len(closes5) >= 36:
            var_3h_pct = float((np.max(highs5[-36:]) - np.min(lows5[-36:])) / max(float(closes5[-36]), 1e-9))

    md_d = md or {}
    imbalance = float(np.clip(0.6 * float(md_d.get("ob_pressao", 0.0)) + 0.4 * ((float(md_d.get("agressao_compra", 0.5)) - 0.5) * 2.0), -1.0, 1.0))
    ema9_slope = (ema9 - ema9_prev) / max(abs(ema9_prev), 1e-9)
    ema21_slope = (ema21 - ema21_prev) / max(abs(ema21_prev), 1e-9)
    return {
        "ts_mono": float(c1.get("ts_mono", now_m)),
        "rsi": rsi, "stoch_rsi_k": stoch_rsi_k, "stoch_rsi_d": stoch_rsi_d,
        "adx": adx_1m, "p_di": p_di, "m_di": m_di,
        "atr_pct": atr_1m_pct, "atr_5m_pct": atr_5m_pct,
        "var_1h_pct": var_1h_pct, "var_3h_pct": var_3h_pct,
        "ema9": ema9, "ema21": ema21,
        "ema9_slope": ema9_slope, "ema21_slope": ema21_slope,
        "ema9_inclinada": ema9_slope >= EMA_RAPIDA_SLOPE_MIN_PCT,
        "ema21_inclinada": ema21_slope >= EMA21_SLOPE_MIN_PCT,
        "imbalance": imbalance,
    }


def obter_vwap_seguro_temporal(symbol, md, hist):
    _, _, _, _, vwap_janela, pv_usd = podar_fluxo_e_vwap(symbol, time.time())
    if vwap_janela > 0.0 and pv_usd >= VWAP_NOTIONAL_MIN_USD:
        return vwap_janela
    closes = (hist or {}).get("close") or []
    return float(np.mean(closes[-JANELA_HISTORICO_RAM:])) if closes else float((md or {}).get("bid", 0.0) or 0.0)


def dados_frescos_para_entrada(symbol, md, ind, agora_mono):
    if not md or not ind:
        return False, "SEM_DADOS"
    idade_book = agora_mono - float(md.get("ultimo_tick_mono", 0.0) or 0.0)
    if idade_book > MAX_BOOK_AGE_SEG:
        return False, f"BOOK_ANTIGO_{idade_book:.1f}s"
    idade_ind = agora_mono - float(ind.get("ts_mono", 0.0) or 0.0)
    if idade_ind > MAX_IND_AGE_SEG:
        return False, f"IND_ANTIGO_{idade_ind:.0f}s"
    if int(md.get("fluxo_amostras", 0) or 0) < FLUXO_AMOSTRAS_MIN:
        return False, "FLUXO_SEM_PERSISTENCIA"
    return True, "OK"


def _validar_recompra_pressao_rapida(symbol, md, preco_atual, vwap_seguro, agora_ts):
    ob_top5 = float(md.get("ob_pressao_top5", 0.0))
    ob_10n = float(md.get("ob_pressao", 0.0))
    cvd_usd = float(md.get("cvd_usd_janela", 0.0))
    cvd_crescente = bool(md.get("cvd_crescente", False))
    agressao = float(md.get("agressao_compra", 0.0))
    spread_pct = float(md.get("spread_pct", 999.0))
    rompeu_topo = _rompeu_microtopo(symbol, preco_atual, agora_ts)
    vwap_ok = (vwap_seguro <= 0.0) or (preco_atual >= vwap_seguro * 0.998)

    cond_ok = bool(
        ob_top5 >= RECOMPRA_OB_TOP5_MIN
        and ob_10n >= RECOMPRA_OB_10N_MIN
        and cvd_usd > 0.0
        and cvd_crescente
        and agressao >= RECOMPRA_AGRESSAO_MIN
        and spread_pct <= RECOMPRA_SPREAD_MAX_PCT
        and rompeu_topo
        and vwap_ok
    )
    return cond_ok, rompeu_topo


def _bypass_explosao_valido(symbol, md, ind, preco_atual, vwap_seguro, score_ia, agora_mono):
    fresco, _ = dados_frescos_para_entrada(symbol, md, ind, agora_mono)
    if not fresco or vwap_seguro <= 0.0:
        return False
    qtd_recompra = _recompras_24h(symbol, time.time())
    recompra_mult = RECOMPRA_BYPASS_MULT if qtd_recompra >= 1 else 1.0
    dist_vwap = (preco_atual - vwap_seguro) / vwap_seguro
    return bool(
        (-VWAP_MIN_DIST_PCT <= dist_vwap <= VWAP_BYPASS_MAX_PCT)
        and float(md.get("spread_pct", 999.0)) <= MAX_SPREAD_ENTRADA_PCT
        and float(md.get("book_incerteza", 1.0)) <= BOOK_INCERTEZA_MAX
        and float(md.get("sweep_usd", 0.0)) >= SWEEP_USD_MIN * TIMING_BYPASS_SWEEP_MULT * recompra_mult
        and float(md.get("ob_pressao_top5", 0.0)) >= TIMING_BYPASS_OB_MIN * (1.25 if qtd_recompra >= 1 else 1.0)
        and float(md.get("ob_pressao", 0.0)) >= OB_10N_MIN_ENTRADA * (1.20 if qtd_recompra >= 1 else 1.0)
        and float(md.get("cvd_usd_janela", 0.0)) > 0.0
        and float(md.get("agressao_compra", 0.0)) >= AGRESSAO_COMPRA_MIN + (0.05 if qtd_recompra >= 1 else 0.0)
        and score_ia >= IA_SCORE_MIN_BYPASS + (IA_SCORE_BONUS_RECOMPRA if qtd_recompra >= 1 else 0.0)
        and float(ind.get("adx", 0.0)) >= ADX_MINIMO_BYPASS + (ADX_BONUS_RECOMPRA if qtd_recompra >= 1 else 0.0)
        and float(ind.get("ema9_slope", 0.0)) >= EMA_RAPIDA_SLOPE_MIN_PCT * (1.5 if qtd_recompra >= 1 else 1.0)
        and float(ind.get("ema21_slope", 0.0)) >= EMA21_SLOPE_MIN_PCT * (1.5 if qtd_recompra >= 1 else 1.0)
        and bool(ind.get("ema9_inclinada", False))
        and bool(ind.get("ema21_inclinada", False))
        and 52.0 <= float(ind.get("rsi", 0.0)) <= 84.0
        and float(ind.get("stoch_rsi_k", 100.0)) <= 84.0
    )


def validar_sinal_entrada_completo(symbol, md, ind, preco_atual, vwap_seguro, agora_mono, ignorar_pausa_24h=False):
    fresco, motivo_frescor = dados_frescos_para_entrada(symbol, md, ind, agora_mono)
    if not fresco:
        return False, 0.0, False, motivo_frescor

    agora_ts = time.time()
    qtd_recompra_24h = _recompras_24h(symbol, agora_ts)
    eh_recompra_24h = qtd_recompra_24h >= 1

    lateral, motivo_lat = _detectar_lateralizacao_curta(symbol, preco_atual, float(md.get("cvd_usd_janela", 0.0)), agora_ts)
    if lateral:
        return False, 0.0, False, motivo_lat

    if eh_recompra_24h:
        pressao_ok, rompeu_topo = _validar_recompra_pressao_rapida(symbol, md, preco_atual, vwap_seguro, agora_ts)
        if pressao_ok:
            score_ia = MarketIntelligenceIA.calcular_score(symbol, md, ind, preco_atual, vwap_seguro)
            return True, score_ia, rompeu_topo, "RECOMPRA_PRESSAO_RAPIDA"
        if not RECOMPRA_CONTINUA_24H and qtd_recompra_24h >= MAX_RECOMPRAS_DIA:
            return False, 0.0, False, "LIMITE_RECOMPRAS_24H"

    if float(md.get("spread_pct", 999.0)) > MAX_SPREAD_ENTRADA_PCT:
        return False, 0.0, False, "SPREAD_ALTO"
    if float(md.get("book_incerteza", 1.0)) > BOOK_INCERTEZA_MAX:
        return False, 0.0, False, "BOOK_INCERTO"

    score_ia = MarketIntelligenceIA.calcular_score(symbol, md, ind, preco_atual, vwap_seguro)
    bypass_ok = _bypass_explosao_valido(symbol, md, ind, preco_atual, vwap_seguro, score_ia, agora_mono)
    if float(ind.get("imbalance", 0.0)) <= IMBALANCE_MUITO_NEGATIVO:
        return False, score_ia, False, "IMB_NEGATIVO"

    dist_vwap = ((preco_atual - vwap_seguro) / max(vwap_seguro, 1e-9)) if vwap_seguro > 0.0 else 0.0
    var_1h_req = LATERAL_VAR_1H_MIN * (1.40 if eh_recompra_24h else 1.0)
    adx_req = ADX_MINIMO if eh_recompra_24h else ADX_MINIMO
    normal_ok = bool(
        float(ind.get("var_1h_pct", 0.0)) >= var_1h_req
        and float(ind.get("var_3h_pct", 0.0)) >= LATERAL_VAR_3H_MIN
        and float(md.get("cvd_usd_janela", 0.0)) > 0.0
        and float(md.get("agressao_compra", 0.5)) >= AGRESSAO_COMPRA_MIN
        and (-VWAP_MIN_DIST_PCT <= dist_vwap <= VWAP_DIST_MAX_PCT)
        and preco_atual >= float(ind.get("ema9", preco_atual))
        and preco_atual >= float(ind.get("ema21", preco_atual))
        and bool(ind.get("ema9_inclinada", False))
        and bool(ind.get("ema21_inclinada", False))
        and float(ind.get("adx", 0.0)) >= adx_req
        and (float(ind.get("p_di", 0.0)) - float(ind.get("m_di", 0.0))) >= DI_SPREAD_MIN_NORMAL
        and float(md.get("sweep_usd", 0.0)) >= SWEEP_USD_MIN
        and 52.0 <= float(ind.get("rsi", 50.0)) <= 84.0
        and float(ind.get("stoch_rsi_k", 100.0)) < 82.0
        and float(md.get("ob_pressao_top5", 0.0)) >= OB_TOP5_MIN_ENTRADA
        and float(md.get("ob_pressao", 0.0)) >= OB_10N_MIN_ENTRADA
        and score_ia >= IA_SCORE_MIN_ENTRADA + (IA_SCORE_BONUS_RECOMPRA if eh_recompra_24h else 0.0)
    )
    if bypass_ok or normal_ok:
        return True, score_ia, bypass_ok, ("BYPASS_VALIDADO" if bypass_ok else "NORMAL_OK")
    return False, score_ia, False, "FILTROS_NAO_ATENDIDOS"


def analista_timing_entrada(symbol, bid, md, ind, bypass_validado, agora_mono, motivo_sinal=""):
    if motivo_sinal == "RECOMPRA_PRESSAO_RAPIDA":
        if bypass_validado:
            _recompra_pressao_inicio.pop(symbol, None)
            _timing_estado.pop(symbol, None)
            return True, "ROMPIMENTO_RECOMPRA_CONFIRMADO"
        inicio = _recompra_pressao_inicio.get(symbol)
        if inicio is None:
            _recompra_pressao_inicio[symbol] = agora_mono
            return False, "PERSISTENCIA_RECOMPRA_2_3S"
        decorrido = agora_mono - inicio
        if decorrido < RECOMPRA_PERSISTENCIA_MIN_SEG:
            return False, "AGUARDANDO_2S_PRESSAO"
        if decorrido <= RECOMPRA_PERSISTENCIA_MAX_SEG + 1.0:
            _recompra_pressao_inicio.pop(symbol, None)
            return True, "PERSISTENCIA_RECOMPRA_OK"
        _recompra_pressao_inicio[symbol] = agora_mono
        return False, "REINICIANDO_JANELA_RECOMPRA"

    if bypass_validado:
        _timing_estado.pop(symbol, None)
        return True, "BYPASS_VALIDADO"
    estado = _timing_estado.get(symbol)
    if estado is None:
        _timing_estado[symbol] = {"ts_pronto": agora_mono, "preco_ref": bid, "preco_min": bid, "teve_recuo": False}
        return False, "AGUARDANDO_JANELA"
    idade = agora_mono - float(estado["ts_pronto"])
    preco_min = min(float(estado["preco_min"]), bid)
    estado["preco_min"] = preco_min
    recuo = (float(estado["preco_ref"]) - preco_min) / max(float(estado["preco_ref"]), 1e-9)
    if TIMING_RECUO_MIN_PCT <= recuo <= TIMING_RECUO_MAX_PCT:
        estado["teve_recuo"] = True
    if idade > TIMING_EXPIRA_SEG:
        _timing_estado.pop(symbol, None)
        return False, "EXPIRADO"
    if idade < TIMING_JANELA_MIN_SEG:
        return False, "OBSERVANDO"
    if idade <= TIMING_JANELA_MAX_SEG:
        if float(md.get("cvd_usd_janela", 0.0)) > 0.0 and bid >= preco_min and bid >= float(ind.get("ema9", bid)):
            _timing_estado.pop(symbol, None)
            return True, "ABSORCAO_RECUO_OK" if estado["teve_recuo"] else "TIMING_OK"
        return False, "AGUARDANDO_ABSORCAO"
    return False, "FORA_JANELA"


def moeda_em_cooldown(symbol, agora=None):
    info = cooldowns.get(symbol)
    if not info:
        return False
    now = time.time() if agora is None else agora
    if now < float(info.get("ate", 0.0)):
        return True
    cooldowns.pop(symbol, None)
    return False


def encerrar_watcher(symbol):
    task = active_workers.pop(symbol, None)
    if task and not task.done():
        task.cancel()
    for d in (
        market_data, price_history, indicators_cache, _timing_estado,
        _fluxo_eventos, _vwap_eventos, _cvd_hist, _precos_curtos_hist,
        _microtopo_hist, _recompra_pressao_inicio, _candles_1m_cache, _candles_5m_cache,
    ):
        d.pop(symbol, None)


def calcular_pnl_nao_realizado():
    total = 0.0
    for sym, pos in list(positions.items()):
        closes = (price_history.get(sym) or {}).get("close") or []
        bid = float(closes[-1]) if closes else float((ws_tickers_cache.get(sym) or {}).get("bid") or pos.get("entry", 0.0))
        entry = float(pos.get("entry", 0.0) or 0.0)
        if bid > 0.0 and entry > 0.0:
            total += calcular_pnl_liquido_binance(pos.get("valor_usd", 0.0), entry, bid)
    return total


async def executar_fechamento_posicao(symbol, pos, bid, pnl_liquido_usd, taxa_usd, motivo, agora_ts):
    async with _venda_lock:
        if symbol not in positions:
            return False
        bruto, taxa_calc, liq_calc = calcular_pnl_detalhado_binance(pos["valor_usd"], pos["entry"], bid)
        taxa_final = taxa_usd if taxa_usd > 0 else taxa_calc
        liq_final = pnl_liquido_usd if pnl_liquido_usd != 0 else liq_calc

        stats["win" if liq_final > 0 else "loss"] += 1
        stats["banca"] = max(0.0, float(stats.get("banca", BANCA_INICIAL)) + liq_final)
        stats["lucro_liq"] = float(stats.get("lucro_liq", 0.0)) + liq_final
        stats["taxas_pagas_total"] = float(stats.get("taxas_pagas_total", 0.0)) + taxa_final
        if liq_final < 0:
            pm = stats.setdefault("perdas_por_motivo", {})
            pm[motivo] = float(pm.get(motivo, 0.0)) + liq_final

        _registrar_recompra_24h(symbol, agora_ts)

        if RECOMPRA_CONTINUA_24H:
            dur_cd = COOLDOWN_RECOMPRA_24H_SEG
        else:
            dur_cd = COOLDOWN_RECOMPRA_SL_SEG if liq_final < 0 else COOLDOWN_PADRAO_SEG
        cooldowns[symbol] = {"ate": agora_ts + dur_cd, "motivo": motivo}

        try:
            conn = obter_db()
            conn.execute(
                """
                INSERT INTO pnl_ledger (symbol, ts, perfil, entry, exit_price, valor_usd, pnl_bruto_usd, taxa_usd, pnl_liquido_usd, pico_pct, motivo_saida)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (symbol, agora_ts, pos.get("perfil", "PADRAO"), pos["entry"], bid, pos["valor_usd"], bruto, taxa_final, liq_final, pos.get("pico_pct", 0.0), motivo),
            )
            conn.commit()
            MarketIntelligenceIA.atualizar_win_rate_db()
        except Exception:
            stats["erros_db"] = int(stats.get("erros_db", 0)) + 1

        stats["ultima_venda"] = f"{symbol} ({motivo}) ${liq_final:+.2f}"
        stats["ts_ultima_venda"] = agora_ts
        positions.pop(symbol, None)
        encerrar_watcher(symbol)
        salvar_estado(forcar=True)
        return True


async def varrer_saidas_posicoes(agora_mono, agora_ts):
    for symbol in list(positions.keys()):
        pos = positions.get(symbol)
        if not pos:
            continue
        closes = (price_history.get(symbol) or {}).get("close") or []
        bid = float(closes[-1]) if closes else float((ws_tickers_cache.get(symbol) or {}).get("bid") or 0.0)
        if bid <= 0.0:
            continue
        fechou, pnl_liq, motivo = A4TradeManager.avaliar_posicao(symbol, bid, pos, agora_mono)
        if fechou:
            _, taxa, _ = calcular_pnl_detalhado_binance(pos["valor_usd"], pos["entry"], bid)
            await executar_fechamento_posicao(symbol, pos, bid, pnl_liq, taxa, motivo, agora_ts)


def criar_exchange():
    params = {"enableRateLimit": False, "options": {"defaultType": "spot", "watchOrderBookLimit": BOOK_DEPTH_WS}}
    if BINANCE_API_KEY:
        params["apiKey"] = BINANCE_API_KEY
    if BINANCE_API_SECRET:
        params["secret"] = BINANCE_API_SECRET
    return ccxt.binance(params)


async def worker_indicadores(exchange, symbol):
    while True:
        agora_mono = time.monotonic()
        await atualizar_candles_symbol(exchange, symbol, agora_mono)
        ind = get_indicators_from_candles(symbol, md=market_data.get(symbol), agora_mono=agora_mono)
        if ind:
            indicators_cache[symbol] = ind
        await asyncio.sleep(SLEEP_INDICADORES_SEG)


async def _stream_trades(exchange, symbol):
    if not hasattr(exchange, "watch_trades"):
        return
    while True:
        try:
            trades = await exchange.watch_trades(symbol)
            if not market_data.get(symbol) or not isinstance(trades, list):
                continue
            now_ts = time.time()
            for t in trades:
                registrar_trade_fluxo_e_vwap(
                    symbol,
                    "buy" if (t or {}).get("side") == "buy" else "sell",
                    float((t or {}).get("amount") or 0.0),
                    float((t or {}).get("price") or 0.0),
                    now_ts,
                )
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(1.5)


async def _stream_orderbook(exchange, symbol):
    if not hasattr(exchange, "watch_order_book"):
        return
    while True:
        try:
            ob = await exchange.watch_order_book(symbol, limit=BOOK_DEPTH_WS)
            bids, asks = (ob or {}).get("bids") or [], (ob or {}).get("asks") or []
            if not bids:
                continue
            bid = float(bids[0][0])
            ask = float(asks[0][0]) if asks else bid
            if bid <= 0:
                continue
            agora_mono = time.monotonic()
            now_ts = time.time()
            spread_pct = ((ask - bid) / max(bid, 1e-9)) if ask > bid else 0.0
            ob_pressao, ob_top5, not_b, not_a, niveis = A2OrderBook.calcular_pressao_10_niveis(bids, asks)
            md = market_data.get(symbol)
            if md is not None:
                md["bid"], md["ask"] = bid, ask
                md["ob_vol_bids"], md["ob_vol_asks"] = not_b, not_a
                md["ob_pressao"] = float(np.clip(0.85 * md["ob_pressao"] + 0.15 * ob_pressao, -1.0, 1.0))
                md["ob_pressao_top5"] = float(np.clip(0.85 * md["ob_pressao_top5"] + 0.15 * ob_top5, -1.0, 1.0))
                md["book_niveis"] = niveis
                md["spread_pct"] = spread_pct
                md["ultimo_tick_mono"] = agora_mono
                diag = A2OrderBook.analisar_incerteza(md, bids=bids, asks=asks)
                md["book_incerteza"], md["book_alertas"] = diag["incerteza"], diag["motivos"]
            _registrar_preco_curto(symbol, bid, now_ts)
            if symbol in positions:
                positions[symbol]["ultimo_tick_mono"] = agora_mono
            d = price_history.get(symbol)
            if d is not None:
                d["close"].append(bid)
                if len(d["close"]) > JANELA_HISTORICO_RAM:
                    d["close"].pop(0)
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(1.5)


async def start_watcher(exchange, symbol):
    market_data[symbol] = {
        "symbol": symbol, "bid": 0.0, "ask": 0.0, "vwap": 0.0, "vwap_notional_usd": 0.0,
        "buy_usd": 0.0, "sell_usd": 0.0, "cvd_usd_janela": 0.0, "cvd_crescente": False,
        "agressao_compra": 0.5, "fluxo_amostras": 0, "sweep_usd": 0.0,
        "ob_vol_bids": 0.0, "ob_vol_asks": 0.0, "ob_pressao": 0.0, "ob_pressao_top5": 0.0,
        "book_niveis": BOOK_DEPTH_WS, "book_incerteza": 1.0, "book_alertas": [],
        "spread_pct": 0.0, "ultimo_tick_mono": 0.0,
    }
    price_history[symbol] = {"close": []}
    tasks = [
        asyncio.create_task(worker_indicadores(exchange, symbol)),
        asyncio.create_task(_stream_trades(exchange, symbol)),
        asyncio.create_task(_stream_orderbook(exchange, symbol)),
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()


async def stream_tickers_ws(exchange):
    while True:
        try:
            if CCXT_PRO_DISPONIVEL and hasattr(exchange, "watch_tickers"):
                tickers = await exchange.watch_tickers()
                if isinstance(tickers, dict) and tickers:
                    ws_tickers_cache.update({s: tk for s, tk in tickers.items() if isinstance(s, str) and s.endswith("/USDT")})
                    stats["ts_ultimo_tickers"] = time.time()
                continue
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        try:
            tickers = await asyncio.wait_for(exchange.fetch_tickers(), timeout=15.0)
            if isinstance(tickers, dict) and tickers:
                ws_tickers_cache.update({s: tk for s, tk in tickers.items() if isinstance(s, str) and s.endswith("/USDT")})
                stats["ts_ultimo_tickers"] = time.time()
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        await asyncio.sleep(4.0)


def _score_forca_recente_candidato(symbol, tk):
    pct_24h = float(tk.get("percentage") or 0.0)
    md = market_data.get(symbol) or {}
    ob5 = float(md.get("ob_pressao_top5", 0.0))
    cvd_usd = float(md.get("cvd_usd_janela", 0.0))
    c1 = (_candles_1m_cache.get(symbol) or {}).get("ohlcv") or []
    imp_curto = 0.0
    if len(c1) >= 6:
        p0, p1 = float(c1[-6][4] or 0.0), float(c1[-1][4] or 0.0)
        if p0 > 0:
            imp_curto = ((p1 - p0) / p0) * 100.0
    bonus_recompra = 8.0 if (RECOMPRA_CONTINUA_24H and _recompras_24h(symbol) >= 1) else 0.0
    return (imp_curto * 2.5) + (ob5 * 10.0) + (1.0 if cvd_usd > 0 else -1.0) + (pct_24h * 0.15) + bonus_recompra


async def market_supervisor(exchange, iniciar_tickers=True):
    obter_db()
    MarketIntelligenceIA.atualizar_win_rate_db()
    if iniciar_tickers:
        asyncio.create_task(stream_tickers_ws(exchange))
    while not ws_tickers_cache:
        stats["ts_ultimo_ciclo"] = time.time()
        await asyncio.sleep(0.2)

    while True:
        agora_mono, agora_ts = time.monotonic(), time.time()
        try:
            tickers = dict(ws_tickers_cache)
            stats["ciclos_supervisor"] = int(stats.get("ciclos_supervisor", 0)) + 1
            stats["ts_ultimo_ciclo"] = agora_ts

            pnl_nr = calcular_pnl_nao_realizado()
            stats["pnl_nao_realizado"] = pnl_nr
            patrimonio = max(0.0, float(stats.get("banca", BANCA_INICIAL)) + pnl_nr)
            stats["patrimonio_atual"] = patrimonio

            pico_ref = max(float(stats.get("pico_global_referencia", BANCA_INICIAL)), patrimonio, 1e-9)
            if not stats.get("pausa_compras_24h"):
                stats["pico_global_referencia"] = pico_ref
            dd_real = max(0.0, (pico_ref - patrimonio) / pico_ref)
            patrimonio_risco = patrimonio - RiskManager.risco_aberto_estimado_usd()
            dd_risco = max(0.0, (pico_ref - patrimonio_risco) / pico_ref)
            stats["drawdown_atual_pct"] = dd_real
            stats["patrimonio_risco_pct"] = dd_risco

            if (not stats.get("pausa_compras_24h")) and (dd_real >= PERDA_GLOBAL_MAX_PCT or dd_risco >= PERDA_GLOBAL_MAX_PCT * 1.35):
                stats["pausa_compras_24h"] = True
                stats["trava_ativa"] = True
                stats["pausa_ate_ts"] = agora_ts + PAUSA_GLOBAL_24H_SEG
                salvar_estado(forcar=True)

            candidatos = [
                (s, _score_forca_recente_candidato(s, tk))
                for s, tk in tickers.items()
                if isinstance(s, str) and s.endswith("/USDT") and isinstance(tk, dict)
                and MIN_VOLUME_24H < float(tk.get("quoteVolume") or 0.0) < MAX_VOLUME_24H
                and float(tk.get("percentage") or 0.0) > MIN_ALTA_24H_PCT
                and not moeda_em_cooldown(s, agora_ts)
            ]
            candidatos.sort(key=lambda x: x[1], reverse=True)
            ordenados = [s for s, _ in candidatos]

            recompras_ativas = [s for s in list(_recompras_hist.keys()) if _recompras_24h(s, agora_ts) >= 1 and not moeda_em_cooldown(s, agora_ts)]
            vagas_w = max(0, MAX_WATCHERS - len(positions))
            alvo_w = list(dict.fromkeys(list(positions.keys()) + recompras_ativas + [s for s in ordenados if s not in positions][:vagas_w]))
            for s in list(active_workers.keys()):
                if s not in alvo_w and s not in positions:
                    encerrar_watcher(s)
            for s in alvo_w:
                if s not in active_workers and len(active_workers) < MAX_WATCHERS:
                    active_workers[s] = asyncio.create_task(start_watcher(exchange, s))

            await varrer_saidas_posicoes(agora_mono, agora_ts)

            pausa_24h = bool(stats.get("pausa_compras_24h"))
            pode_abrir, motivo_vaga = RiskManager.pode_abrir_posicao(VALOR_TRADE_FIXO_USD)
            bloqueio_ciclo = None if pode_abrir else motivo_vaga
            propicia = "Nenhuma no momento"

            for symbol in list(active_workers.keys()):
                if symbol in positions or moeda_em_cooldown(symbol, agora_ts):
                    continue
                ind, md, hist = indicators_cache.get(symbol), market_data.get(symbol), price_history.get(symbol)
                if not ind or not md or not hist or not hist.get("close"):
                    continue
                bid = float(md.get("bid") or hist["close"][-1])
                if bid <= 0.0:
                    continue

                eh_recompra_24h = _recompras_24h(symbol, agora_ts) >= 1
                if pausa_24h and not (RECOMPRA_CONTINUA_24H and eh_recompra_24h):
                    bloqueio_ciclo = bloqueio_ciclo or "PAUSA_GLOBAL_24H"
                    continue

                vwap_seguro = obter_vwap_seguro_temporal(symbol, md, hist)
                sinal_ok, score_ia, bypass_ok, motivo_sinal = validar_sinal_entrada_completo(
                    symbol, md, ind, bid, vwap_seguro, agora_mono, ignorar_pausa_24h=(pausa_24h and RECOMPRA_CONTINUA_24H and eh_recompra_24h)
                )
                if not sinal_ok:
                    _timing_estado.pop(symbol, None)
                    continue

                perfil = "RECOMPRA_24H" if motivo_sinal == "RECOMPRA_PRESSAO_RAPIDA" else (
                    "PREMIO" if (bypass_ok or score_ia >= 78.0) else ("REPIQUE" if float(ind.get("stoch_rsi_k", 50.0)) <= 30.0 else "PADRAO")
                )
                sl_pct, vol_3h_pct, expelir_sl = RiskManager.calcular_sl_atr_e_filtro_3h(symbol, bid, ind, VALOR_TRADE_FIXO_USD, perfil=perfil)
                if expelir_sl and motivo_sinal != "RECOMPRA_PRESSAO_RAPIDA":
                    bloqueio_ciclo = f"FILTRO_3H ({symbol} {vol_3h_pct*100:.2f}%)"
                    continue

                if propicia == "Nenhuma no momento":
                    propicia = f"{symbol} [IA {score_ia:.0f} | {motivo_sinal} | SL=-{sl_pct*100:.2f}%]"

                if not pode_abrir:
                    continue

                timing_ok, motivo_timing = analista_timing_entrada(symbol, bid, md, ind, bypass_ok, agora_mono, motivo_sinal=motivo_sinal)
                if not timing_ok:
                    bloqueio_ciclo = bloqueio_ciclo or f"TIMING ({symbol}:{motivo_timing})"
                    continue

                re_ok, re_score, re_bypass, _ = validar_sinal_entrada_completo(
                    symbol, md, ind, bid, vwap_seguro, agora_mono, ignorar_pausa_24h=(pausa_24h and RECOMPRA_CONTINUA_24H and eh_recompra_24h)
                )
                if not re_ok:
                    bloqueio_ciclo = f"REVALIDACAO_FALHOU ({symbol})"
                    continue

                ask = float(md.get("ask") or bid)
                entry_exec = ask * (1.0 + SLIPPAGE_COMPRA_PCT)
                sl_pct_f, _, expelir_f = RiskManager.calcular_sl_atr_e_filtro_3h(symbol, entry_exec, ind, VALOR_TRADE_FIXO_USD, perfil=perfil)
                if expelir_f and motivo_sinal != "RECOMPRA_PRESSAO_RAPIDA":
                    continue

                positions[symbol] = {
                    "perfil": perfil, "ia_score": re_score, "bypass": re_bypass,
                    "entry": entry_exec, "vwap_entrada": vwap_seguro, "valor_usd": VALOR_TRADE_FIXO_USD,
                    "amount": VALOR_TRADE_FIXO_USD / entry_exec,
                    "sl": entry_exec * (1.0 - sl_pct_f), "sl_base_pct": sl_pct_f, "sl_pct": sl_pct_f,
                    "sl_recuado_1h": False, "break_even_1h": False, "sempre_negativo": True,
                    "pico_pct": 0.0, "trailing_ativo": False, "recuo_trailing_pct": TRAILING_RECUO_BASE,
                    "ts_compra_epoch": agora_ts, "ts_ultimo_topo_epoch": agora_ts,
                    "ts_compra_mono": agora_mono, "ts_ultimo_novo_topo_mono": agora_mono,
                    "ultimo_tick_mono": agora_mono,
                }
                stats["compras_total"] = int(stats.get("compras_total", 0)) + 1
                stats["volume_comprado_usd"] = float(stats.get("volume_comprado_usd", 0.0)) + VALOR_TRADE_FIXO_USD
                stats["ts_ultima_compra"] = agora_ts
                stats["ultima_compra"] = f"#{stats['compras_total']} {symbol} [{perfil} IA {re_score:.0f}] @ {entry_exec:.6f}"
                salvar_estado(forcar=True)

            if bloqueio_ciclo:
                stats["ultimo_bloqueio_compra"] = bloqueio_ciclo
            stats["moeda_propicia"] = propicia
        except Exception as e:
            print(f"[SUPERVISOR] {type(e).__name__}: {e}", flush=True)
            traceback.print_exc()
            await asyncio.sleep(1.0)
        salvar_estado()
        await asyncio.sleep(SLEEP_SUPERVISOR_SEG)


async def watchdog_supervisor(exchange, tasks_ref):
    while True:
        await asyncio.sleep(WATCHDOG_INTERVALO_SEG)
        agora_mono, now_ts = time.monotonic(), time.time()
        stats["ciclos_watchdog"] = int(stats.get("ciclos_watchdog", 0)) + 1
        stats["ts_ultimo_watchdog"] = now_ts
        for sym in list(positions.keys()):
            if sym not in active_workers and len(active_workers) < MAX_WATCHERS:
                active_workers[sym] = asyncio.create_task(start_watcher(exchange, sym))
        atraso_sup = now_ts - float(stats.get("ts_ultimo_ciclo", now_ts))
        if tasks_ref.get("supervisor") is None or tasks_ref["supervisor"].done() or atraso_sup > WATCHDOG_CONGELAMENTO_SEG:
            await varrer_saidas_posicoes(agora_mono, now_ts)
            old = tasks_ref.get("supervisor")
            if old and not old.done():
                old.cancel()
            tasks_ref["supervisor"] = asyncio.create_task(market_supervisor(exchange, iniciar_tickers=False))
            stats["reconexoes_watchdog"] = int(stats.get("reconexoes_watchdog", 0)) + 1


async def exibir_painel():
    ciclo = 0
    while True:
        ciclo += 1
        stats["ts_ultimo_painel"] = time.time()
        print(
            f"PAINEL #{ciclo} | W:{len(active_workers)}/{MAX_WATCHERS} | C:{len(positions)}/{MAX_POSICOES_SIMULTANEAS} | "
            f"R24h:{stats.get('recompras_24h_total', 0)} | Banca:{stats['banca']:.2f} | PnL_NR:{stats['pnl_nao_realizado']:+.2f} | "
            f"Taxas:{stats['taxas_pagas_total']:.2f} | Bloq:{stats['ultimo_bloqueio_compra']} | Prop:{stats['moeda_propicia']}",
            flush=True,
        )
        await asyncio.sleep(SLEEP_PAINEL_SEG)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message:
        return
    txt = (
        f"📊 <b>STATUS</b>\n"
        f"💼 Banca: ${stats['banca']:,.2f} | Exposição: ${RiskManager.exposicao_aberta_usd():,.2f}\n"
        f"📈 Realizado: ${stats['lucro_liq']:+.2f} | Não realizado: ${stats['pnl_nao_realizado']:+.2f} | Taxas: ${stats['taxas_pagas_total']:.2f}\n"
        f"🛡️ Risco comp.: {stats['patrimonio_risco_pct']*100:.2f}% | Recompras 24h: {stats.get('recompras_24h_total', 0)}\n"
        f"📂 Carteiras: {len(positions)}/{MAX_POSICOES_SIMULTANEAS} | W/L: {stats['win']}/{stats['loss']}\n"
        f"✅ Propícia: {stats['moeda_propicia']}\n"
        f"🚧 Bloqueio: {stats['ultimo_bloqueio_compra']}"
    )
    await update.message.reply_text(txt, parse_mode="HTML")


async def monitor_ram_continuo():
    while True:
        if PSUTIL_DISPONIVEL and psutil is not None and float(psutil.virtual_memory().percent) >= 90.0:
            gc.collect()
        await asyncio.sleep(SLEEP_RAM_MONITOR_SEG)


def executar_bateria_cenarios_sinteticos():
    def _serie(base, drift, n=60):
        ohlcv, p = [], base
        for i in range(n):
            p = p * (1.0 + drift)
            ohlcv.append([i * 60000, p * 0.999, p * 1.002, p * 0.998, p, 1000.0])
        return ohlcv

    now_m = time.monotonic()
    _candles_1m_cache["FORTE/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, 0.0025)}
    _candles_5m_cache["FORTE/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, 0.0040)}
    md_forte = {
        "bid": 115.0, "ask": 115.05, "spread_pct": 0.0004, "ultimo_tick_mono": now_m,
        "ob_pressao": 0.35, "ob_pressao_top5": 0.50, "book_incerteza": 0.0,
        "cvd_usd_janela": 120000.0, "cvd_crescente": True, "sweep_usd": 120000.0,
        "agressao_compra": 0.72, "fluxo_amostras": 6,
    }
    _vwap_eventos["FORTE/USDT"] = deque([(time.time(), 50000.0, 435.0)])
    ind_forte = get_indicators_from_candles("FORTE/USDT", md=md_forte, agora_mono=now_m)
    assert ind_forte is not None and 0.0 <= ind_forte["adx"] <= 100.0
    ok_forte, _, _, _ = validar_sinal_entrada_completo("FORTE/USDT", md_forte, ind_forte, 115.0, 114.9, now_m)
    assert ok_forte, "Cenário FORTE deveria aprovar"

    _candles_1m_cache["LATERAL/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, 0.0)}
    _candles_5m_cache["LATERAL/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, 0.0)}
    ind_lat = get_indicators_from_candles("LATERAL/USDT", md=md_forte, agora_mono=now_m)
    ok_lat, _, _, _ = validar_sinal_entrada_completo("LATERAL/USDT", md_forte, ind_lat, 100.0, 100.0, now_m)
    assert not ok_lat, "Cenário LATERAL deveria bloquear"

    _candles_1m_cache["QUEDA/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, -0.003)}
    _candles_5m_cache["QUEDA/USDT"] = {"ts_mono": now_m, "ohlcv": _serie(100.0, -0.004)}
    ind_queda = get_indicators_from_candles("QUEDA/USDT", md=md_forte, agora_mono=now_m)
    ok_queda, _, _, _ = validar_sinal_entrada_completo("QUEDA/USDT", md_forte, ind_queda, 85.0, 86.0, now_m)
    assert not ok_queda, "Cenário QUEDA deveria bloquear"

    sl_pct, _, _ = RiskManager.calcular_sl_atr_e_filtro_3h("FORTE/USDT", 115.0, ind_forte, 100.0, perfil="PREMIO")
    assert 100.0 * sl_pct <= MAX_PERDA_USD_POR_TRADE + 1e-6

    pos_stale = {
        "entry": 100.0, "valor_usd": 100.0, "sl": 98.0, "sl_pct": 0.02, "pico_pct": 0.0,
        "ts_compra_mono": now_m - (MAX_PERMANENCIA_SEG + 10.0),
        "ts_ultimo_novo_topo_mono": now_m - (MAX_PERMANENCIA_SEG + 10.0),
    }
    fechou, _, motivo = A4TradeManager.avaliar_posicao("FORTE/USDT", 100.5, pos_stale, now_m)
    assert fechou and motivo == "MAX_PERMANENCIA"

    print(
        json.dumps(
            {
                "status": "OK",
                "forte_ok": ok_forte,
                "lateral_bloqueado": not ok_lat,
                "queda_bloqueada": not ok_queda,
                "adx_forte": round(ind_forte["adx"], 2),
                "sl_pct": round(sl_pct, 4),
            },
            indent=2,
        ),
        flush=True,
    )


async def main():
    if not TOKEN_TELEGRAM:
        raise RuntimeError("Defina TELEGRAM_TOKEN via variável de ambiente antes de iniciar.")
    carregar_estado_persistido()
    salvar_estado(forcar=True)
    obter_db()
    exchange = criar_exchange()
    app = ApplicationBuilder().token(TOKEN_TELEGRAM).build()
    app.add_handler(CommandHandler("status", cmd_status))
    await app.initialize()
    await app.updater.start_polling(drop_pending_updates=True)
    await app.start()

    agora_init = time.time()
    for k in ("ts_ultimo_ciclo", "ts_ultimo_painel", "ts_ultimo_tickers", "ts_ultimo_watchdog"):
        stats[k] = agora_init

    tasks_ref = {
        "tickers": asyncio.create_task(stream_tickers_ws(exchange)),
        "supervisor": asyncio.create_task(market_supervisor(exchange, iniciar_tickers=False)),
        "painel": asyncio.create_task(exibir_painel()),
        "ram": asyncio.create_task(monitor_ram_continuo()),
    }
    wd_task = asyncio.create_task(watchdog_supervisor(exchange, tasks_ref))
    try:
        await wd_task
    finally:
        wd_task.cancel()
        for t in tasks_ref.values():
            if t and not t.done():
                t.cancel()
        salvar_estado(forcar=True)
        try:
            await exchange.close()
        except Exception:
            pass
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--testar-cenarios", action="store_true")
    args = parser.parse_args()
    if args.testar_cenarios:
        executar_bateria_cenarios_sinteticos()
    else:
        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            pass
