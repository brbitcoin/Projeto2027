import asyncio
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
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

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
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_BOT_URL = os.getenv("TELEGRAM_BOT_URL", "https://t.me/Sniperv13_bot").strip()
ARQUIVO_ESTADO = os.getenv("ARQUIVO_ESTADO", "estado_bot.json")
PASTA_REGISTROS = os.getenv("PASTA_REGISTROS", "dados_3d")
ARQUIVO_DB_3D = os.getenv("ARQUIVO_DB_3D", os.path.join(PASTA_REGISTROS, "inteligencia_3d.db"))
ARQUIVO_IA_MLP = os.getenv("ARQUIVO_IA_MLP", os.path.join(PASTA_REGISTROS, "ia_nucleo_mlp.json"))
INSTANCIA_ID = os.getenv("INSTANCIA_ID") or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:4]}"

# IA MLP leve (NumPy, 3 cabeças: continuação alta, reversão, entrada ruim)
IA_MLP_HIDDEN = int(os.getenv("IA_MLP_HIDDEN", "16"))
IA_MLP_LR = float(os.getenv("IA_MLP_LR", "0.03"))
IA_MLP_L2 = float(os.getenv("IA_MLP_L2", "0.0005"))
IA_AMOSTRAS_LEITURA = int(os.getenv("IA_AMOSTRAS_LEITURA", "60"))
IA_AMOSTRAS_FORCA = int(os.getenv("IA_AMOSTRAS_FORCA", "120"))

JANELA_HISTORICO_3D_SEG = 3 * 86400.0
INTERVALO_LIMPEZA_HORA_SEG = 3600.0

JANELA_HISTORICO_RAM = 12
MAX_CACHE_OHLCV = 24
BOOK_DEPTH_WS = 10
SLEEP_RAM_MONITOR_SEG = float(os.getenv("SLEEP_RAM_MONITOR_SEG", "5.0"))
STALE_TICK_SEG = float(os.getenv("STALE_TICK_SEG", "45.0"))
WATCHDOG_INTERVALO_SEG = float(os.getenv("WATCHDOG_INTERVALO_SEG", "4.0"))
WATCHDOG_CONGELAMENTO_SEG = float(os.getenv("WATCHDOG_CONGELAMENTO_SEG", "20.0"))
WATCHDOG_PAINEL_MAX_SEG = float(os.getenv("WATCHDOG_PAINEL_MAX_SEG", "15.0"))
WATCHDOG_TICKERS_MAX_SEG = float(os.getenv("WATCHDOG_TICKERS_MAX_SEG", "25.0"))

# Filtro de inclinação da EMA 7 e EMA 21
EMA7_SLOPE_LOOKBACK = int(os.getenv("EMA7_SLOPE_LOOKBACK", "2"))
EMA7_SLOPE_MIN_PCT = float(os.getenv("EMA7_SLOPE_MIN_PCT", "0.0002"))
EMA21_SLOPE_LOOKBACK = int(os.getenv("EMA21_SLOPE_LOOKBACK", "2"))
EMA21_SLOPE_MIN_PCT = float(os.getenv("EMA21_SLOPE_MIN_PCT", "0.0001"))

MAX_SPREAD_ENTRADA_PCT = float(os.getenv("MAX_SPREAD_ENTRADA_PCT", "0.0035"))

# Imbalance + confirmação por CVD, agressão e distância do VWAP
IMBALANCE_DECAIMENTO = float(os.getenv("IMBALANCE_DECAIMENTO", "0.97"))
BOOK_BALANCE_DECAIMENTO = float(os.getenv("BOOK_BALANCE_DECAIMENTO", "0.85"))
IMBALANCE_MUITO_NEGATIVO = float(os.getenv("IMBALANCE_MUITO_NEGATIVO", "-0.45"))
IMBALANCE_FAIXA_MIN = float(os.getenv("IMBALANCE_FAIXA_MIN", "0.15"))
IMBALANCE_OURO_MIN = float(os.getenv("IMBALANCE_OURO_MIN", "0.25"))
IMBALANCE_HIST_MAX = 12
AGRESSAO_COMPRA_MIN = float(os.getenv("AGRESSAO_COMPRA_MIN", "0.53"))
VWAP_DIST_MAX_PCT = float(os.getenv("VWAP_DIST_MAX_PCT", "0.015"))
VWAP_BYPASS_MAX_PCT = float(os.getenv("VWAP_BYPASS_MAX_PCT", "0.040"))
BYPASS_DIST_MAX_6H_MIN_PCT = float(os.getenv("BYPASS_DIST_MAX_6H_MIN_PCT", "0.008"))

# Bollinger + RSI + Book uncertainty
BB_PERIODO = int(os.getenv("BB_PERIODO", "12"))
BB_DESVIO = float(os.getenv("BB_DESVIO", "2.0"))
RSI_TOPO_GRADUADOR = float(os.getenv("RSI_TOPO_GRADUADOR", "78.0"))
BOOK_RASO_VOL_MIN = float(os.getenv("BOOK_RASO_VOL_MIN", "40.0"))
BOOK_ICEBERG_DIVERGENCIA_MAX = float(os.getenv("BOOK_ICEBERG_DIVERGENCIA_MAX", "0.45"))
BOOK_ABSORCAO_ASK_RATIO_MAX = float(os.getenv("BOOK_ABSORCAO_ASK_RATIO_MAX", "1.75"))

# RSI Stoch
STOCH_RSI_PERIODO = int(os.getenv("STOCH_RSI_PERIODO", "7"))
STOCH_RSI_SMOOTH_K = int(os.getenv("STOCH_RSI_SMOOTH_K", "2"))
STOCH_RSI_SMOOTH_D = int(os.getenv("STOCH_RSI_SMOOTH_D", "2"))

# Carteiras iguais e fixas (sem tiers)
MAX_POSICOES_SIMULTANEAS = 12
VALOR_TRADE_FIXO_USD = float(os.getenv("VALOR_TRADE_FIXO_USD", "250.0"))
VALOR_TRADE_MIN_USD = VALOR_TRADE_FIXO_USD
BYPASS_FATOR_MAO = float(os.getenv("BYPASS_FATOR_MAO", "1.0"))

TIMING_JANELA_MIN_SEG = float(os.getenv("TIMING_JANELA_MIN_SEG", "1.0"))
TIMING_JANELA_MAX_SEG = float(os.getenv("TIMING_JANELA_MAX_SEG", "5.0"))
TIMING_EXPIRA_SEG = float(os.getenv("TIMING_EXPIRA_SEG", "9.0"))
TIMING_RECUO_MIN_PCT = float(os.getenv("TIMING_RECUO_MIN_PCT", "0.0008"))
TIMING_RECUO_MAX_PCT = float(os.getenv("TIMING_RECUO_MAX_PCT", "0.0120"))
TIMING_BOOK_TOP5_MIN = float(os.getenv("TIMING_BOOK_TOP5_MIN", "0.14"))
TIMING_BOOK_10N_MIN = float(os.getenv("TIMING_BOOK_10N_MIN", "0.12"))
TIMING_BYPASS_SWEEP_MULT = float(os.getenv("TIMING_BYPASS_SWEEP_MULT", "1.6"))
TIMING_BYPASS_OB_MIN = float(os.getenv("TIMING_BYPASS_OB_MIN", "0.35"))

# Bypass escalonado para perfis (REPIQUE < PADRAO < PREMIO)
BYPASS_REPIQUE_SWEEP_MULT = float(os.getenv("BYPASS_REPIQUE_SWEEP_MULT", "1.35"))
BYPASS_REPIQUE_OB_MIN = float(os.getenv("BYPASS_REPIQUE_OB_MIN", "0.25"))
BYPASS_PADRAO_SWEEP_MULT = float(os.getenv("BYPASS_PADRAO_SWEEP_MULT", "2.0"))
BYPASS_PADRAO_OB_MIN = float(os.getenv("BYPASS_PADRAO_OB_MIN", "0.42"))
BYPASS_PREMIO_SWEEP_MULT = float(os.getenv("BYPASS_PREMIO_SWEEP_MULT", "2.9"))
BYPASS_PREMIO_OB_MIN = float(os.getenv("BYPASS_PREMIO_OB_MIN", "0.55"))

# Stop Loss por ATR estritamente entre -0.8% e -3.0%, subdividido por perfil
SL_MIN_PCT = float(os.getenv("SL_MIN_PCT", "0.008"))
SL_MAX_PCT = float(os.getenv("SL_MAX_PCT", "0.030"))
SL_FOLGA_6H_DECIMAL = float(os.getenv("SL_FOLGA_6H_DECIMAL", "0.20"))
SL_ATR_MULT = float(os.getenv("SL_ATR_MULT", "1.6"))

# Subdivisão de SL por grupo/perfil (todos dentro de 0.008 .. 0.030)
SL_REPIQUE_PISO_PCT = float(os.getenv("SL_REPIQUE_PISO_PCT", "0.008"))
SL_REPIQUE_TETO_PCT = float(os.getenv("SL_REPIQUE_TETO_PCT", "0.018"))
SL_PADRAO_PISO_PCT = float(os.getenv("SL_PADRAO_PISO_PCT", "0.012"))
SL_PADRAO_TETO_PCT = float(os.getenv("SL_PADRAO_TETO_PCT", "0.024"))
SL_PREMIO_PISO_PCT = float(os.getenv("SL_PREMIO_PISO_PCT", "0.016"))
SL_PREMIO_TETO_PCT = float(os.getenv("SL_PREMIO_TETO_PCT", "0.030"))
SL_PREMIO_MARGEM_EXTRA_PCT = float(os.getenv("SL_PREMIO_MARGEM_EXTRA_PCT", "0.003"))

SL_EXPELIR_3H_MAX_PCT = float(os.getenv("SL_EXPELIR_3H_MAX_PCT", "0.065"))
SL_EXPELIR_RATIO_3H = float(os.getenv("SL_EXPELIR_RATIO_3H", "2.2"))
TP_TEMPO_MIN_SEG = float(os.getenv("TP_TEMPO_MIN_SEG", "600.0"))
TP_TEMPO_REAVALIACAO_SEG = float(os.getenv("TP_TEMPO_REAVALIACAO_SEG", "300.0"))

# Saída parcial em stops mais largos (ajustada para caber no teto de -3.0%)
PARCIAL_STOP_LARGO_GATILHO_SL_PCT = float(os.getenv("PARCIAL_STOP_LARGO_GATILHO_SL_PCT", "0.022"))
PARCIAL_GATILHOS_QUEDA = (
    (0.012, 0.35),
    (0.021, 0.35),
)

FLUXO_QUEDA_IMB_MAX = float(os.getenv("FLUXO_QUEDA_IMB_MAX", "-0.12"))
FLUXO_QUEDA_OB_MAX = float(os.getenv("FLUXO_QUEDA_OB_MAX", "-0.10"))
FLUXO_FORCA_IMB_MIN = float(os.getenv("FLUXO_FORCA_IMB_MIN", "0.10"))
FLUXO_FORCA_OB_MIN = float(os.getenv("FLUXO_FORCA_OB_MIN", "0.10"))

# Taxas Binance (0.075% compra + 0.075% venda = 0.15%)
TAXA_BINANCE_COMPRA = float(os.getenv("TAXA_BINANCE_COMPRA", "0.00075"))
TAXA_BINANCE_VENDA = float(os.getenv("TAXA_BINANCE_VENDA", "0.00075"))
TAXA_BINANCE_TOTAL = TAXA_BINANCE_COMPRA + TAXA_BINANCE_VENDA

USAR_TESTNET = False
MODO_SIMULACAO = True
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "").strip()
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET", "").strip()

MIN_VOLUME_24H = float(os.getenv("MIN_VOLUME_24H", "500000"))
MAX_VOLUME_24H = float(os.getenv("MAX_VOLUME_24H", "8000000000"))
MIN_ALTA_24H_PCT = float(os.getenv("MIN_ALTA_24H_PCT", "0.0"))
SWEEP_THRESHOLD = float(os.getenv("SWEEP_THRESHOLD", "20.0"))
SWEEP_DECAIMENTO = float(os.getenv("SWEEP_DECAIMENTO", "0.985"))
VWAP_DECAIMENTO = float(os.getenv("VWAP_DECAIMENTO", "0.995"))
ADX_MINIMO = float(os.getenv("ADX_MINIMO", "25.0"))
OB_PRESSAO_ALTA_MIN = float(os.getenv("OB_PRESSAO_ALTA_MIN", "0.25"))

LATERAL_VAR_1H_MIN = float(os.getenv("LATERAL_VAR_1H_MIN", "0.008"))
LATERAL_VAR_3H_MIN = float(os.getenv("LATERAL_VAR_3H_MIN", "0.016"))
DI_SPREAD_MIN_NORMAL = float(os.getenv("DI_SPREAD_MIN_NORMAL", "2.0"))

BOOK_PESO_TOP5 = 0.75
BOOK_PESO_6_A_10 = 0.25
PESOS_NIVEIS_BOOK_10 = [
    0.24, 0.18, 0.14, 0.11, 0.08,
    0.06, 0.055, 0.05, 0.045, 0.04,
]

TRAILING_ATIVACAO_FIXA = 0.0040
TRAILING_RECUO_BASE = float(os.getenv("TRAILING_RECUO_BASE", "0.0005"))

# Pausa Global (PR / Trava Global) em 4% (sem modo de recuperação)
PERDA_GLOBAL_MAX_PCT = float(os.getenv("PERDA_GLOBAL_MAX_PCT", "0.04"))
PAUSA_GLOBAL_24H_SEG = 86400.0
RECOMPRA_JANELA_24H_SEG = float(os.getenv("RECOMPRA_JANELA_24H_SEG", "86400.0"))
MAX_PERGUNTAS_RETORNO_DIAS = 7
PERDA_DIA_MAX_PCT = PERDA_GLOBAL_MAX_PCT

BANCA_INICIAL = float(os.getenv("BANCA_INICIAL", "3000.0"))
MULTIPLICADOR_INVESTIMENTO = float(os.getenv("MULTIPLICADOR_INVESTIMENTO", "2.0"))
MAX_WATCHERS = int(os.getenv("MAX_WATCHERS", "50"))
SLEEP_SUPERVISOR_SEG = 0.50
SLEEP_INDICADORES_SEG = 0.65
SLEEP_PAINEL_SEG = 3.0

stats = {
    "banca": BANCA_INICIAL,
    "banca_inicio_dia": BANCA_INICIAL,
    "pico_dia": BANCA_INICIAL,
    "pico_global_referencia": BANCA_INICIAL,
    "data_dia": time.strftime("%Y-%m-%d"),
    "ts_inicio_operacao": time.time(),
    "pico_patrimonio": BANCA_INICIAL,
    "patrimonio_atual": BANCA_INICIAL,
    "drawdown_atual_pct": 0.0,
    "trava_ativa": False,
    "pausa_compras_24h": False,
    "pausa_ate_ts": 0.0,
    "aguardando_confirmacao_retorno": False,
    "ultima_pergunta_retorno_ts": 0.0,
    "perguntas_retorno_enviadas": 0,
    "operacoes_finalizadas_7d": False,
    "motivo_trava": "",
    "lucro_liq": 0.0,
    "win": 0,
    "loss": 0,
    "compras_total": 0,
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
    "alerta_watchdog": "OK",
    "erros_db": 0,
    "status": "Simulador WS 12x$250 | SL -0.8%..-3.0% (Repique/Padrão/Prêmio)",
    "ultima_tier": "FIXO $250",
    "latencia": 0.0,
    "ram_pct": None,
    "top_gainers": [],
    "moeda_propicia": "Nenhuma no momento",
    "ia_modo_forcado": "AUTO",
    "ia_modo_efetivo": "SOMBRA",
    "ia_capital_liberado": False,
    "ia_prob_ultima": 0.5,
    "ia_probs_3_ultima": {"continuacao": 0.33, "reversao": 0.33, "entrada_ruim": 0.34},
}
market_data, price_history, active_workers, indicators_cache = {}, {}, {}, {}
cooldowns = {}
recompra_janelas_24h = {}
ws_tickers_cache = {}
positions = {}
_timing_estado = {}

_ultimo_minuto_registrado = {}
_ultimo_preco_periodo = {}
_ultimo_bloco_5m_dna = {}
_bloco_5m_estado = {}
_ohlcv_1h_3h_cache = {}
_ohlcv_6h_cache = {}
_ohlcv_5m_binance_cache = {}
_imbalance_hist = {}
_rsi_hist = {}
_seed_em_andamento = set()
_seed_6h_em_andamento = set()
_seed_5m_em_andamento = set()
_vwap_seed_em_andamento = set()
_ultima_limpeza_hora_ts = 0.0
_ultimo_save_estado = 0.0
_inicio_sem_posicao = time.monotonic()
_db_conn = None
_telegram_app = None
_chat_ids_conhecidos = set()
_venda_lock = asyncio.Lock()

# --- NÚCLEO MLP LEVE (3 CLASSIFICAÇÕES DO PRINT) ---
IA_FEATURE_NAMES = (
    "bias",
    "imb_book",
    "ob_top5",
    "cvd_norm",
    "agressao_norm",
    "sweep_norm",
    "adx_norm",
    "dist_vwap_norm",
    "atr_norm",
    "vol_3h_norm",
    "momentum_norm",
    "book_inc",
)
IA_NUM_IN = len(IA_FEATURE_NAMES)
IA_NUM_OUT = 3  # 0: continuacao_alta, 1: reversao, 2: entrada_ruim


def _garantir_pasta():
    try:
        os.makedirs(PASTA_REGISTROS, exist_ok=True)
    except Exception:
        pass


def _escrever_json_atomico(caminho, payload):
    tmp_path = f"{caminho}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, caminho)


def _sanitizar_finito(val, padrao=0.0, min_v=None, max_v=None):
    try:
        f = float(val)
    except Exception:
        f = float(padrao)
    if not np.isfinite(f):
        f = float(padrao)
    if min_v is not None and f < min_v:
        f = float(min_v)
    if max_v is not None and f > max_v:
        f = float(max_v)
    return f


def _softmax3(z):
    z_arr = np.nan_to_num(np.asarray(z, dtype=np.float32), nan=0.0, posinf=12.0, neginf=-12.0)
    z_shift = z_arr - np.max(z_arr)
    exp_z = np.exp(np.clip(z_shift, -12.0, 12.0))
    soma = max(float(np.sum(exp_z)), 1e-9)
    return (exp_z / soma).astype(np.float32)


def _mlp_init_pesos(n_in=IA_NUM_IN, n_h=IA_MLP_HIDDEN, n_out=IA_NUM_OUT):
    rng = np.random.default_rng(42)
    w1 = (rng.normal(0.0, np.sqrt(1.0 / max(n_in, 1)), size=(n_in, n_h)) * 0.25).astype(np.float32)
    b1 = np.zeros((n_h,), dtype=np.float32)
    w2 = (rng.normal(0.0, np.sqrt(1.0 / max(n_h, 1)), size=(n_h, n_out)) * 0.25).astype(np.float32)
    b2 = np.zeros((n_out,), dtype=np.float32)
    return {"w1": w1, "b1": b1, "w2": w2, "b2": b2}


ia_mlp = {
    "versao": "mlp_v2",
    "hidden": IA_MLP_HIDDEN,
    "pesos": _mlp_init_pesos(),
    "amostras": 0,
    "acertos": 0,
    "brier_soma": 0.0,
    "modo_auto": "SOMBRA",
    "atualizado_em": "",
}
_ia_mlp_carregada = False


def carregar_ia_mlp():
    global _ia_mlp_carregada
    if _ia_mlp_carregada:
        return ia_mlp
    _ia_mlp_carregada = True
    try:
        if os.path.exists(ARQUIVO_IA_MLP):
            with open(ARQUIVO_IA_MLP, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                versao_arq = str(data.get("versao", "") or "")
                feats_arq = tuple(data.get("features") or ())
                schema_ok = (versao_arq == ia_mlp["versao"]) and (feats_arq == IA_FEATURE_NAMES)
                p = data.get("pesos") or {}
                w1 = np.asarray(p.get("w1", []), dtype=np.float32)
                b1 = np.asarray(p.get("b1", []), dtype=np.float32)
                w2 = np.asarray(p.get("w2", []), dtype=np.float32)
                b2 = np.asarray(p.get("b2", []), dtype=np.float32)
                pesos_ok = (
                    schema_ok
                    and w1.shape == (IA_NUM_IN, IA_MLP_HIDDEN)
                    and b1.shape == (IA_MLP_HIDDEN,)
                    and w2.shape == (IA_MLP_HIDDEN, IA_NUM_OUT)
                    and b2.shape == (IA_NUM_OUT,)
                    and bool(np.all(np.isfinite(w1)))
                    and bool(np.all(np.isfinite(b1)))
                    and bool(np.all(np.isfinite(w2)))
                    and bool(np.all(np.isfinite(b2)))
                )
                if pesos_ok:
                    ia_mlp["pesos"] = {"w1": w1, "b1": b1, "w2": w2, "b2": b2}
                    ia_mlp["amostras"] = max(0, int(_sanitizar_finito(data.get("amostras", 0), 0.0)))
                    ia_mlp["acertos"] = max(0, int(_sanitizar_finito(data.get("acertos", 0), 0.0)))
                    ia_mlp["brier_soma"] = _sanitizar_finito(data.get("brier_soma", 0.0), 0.0, min_v=0.0)
                    modo = str(data.get("modo_auto", "SOMBRA") or "SOMBRA").upper()
                    if modo in ("SOMBRA", "LEITURA", "FORCA"):
                        ia_mlp["modo_auto"] = modo
    except Exception:
        pass
    return ia_mlp


def salvar_ia_mlp():
    try:
        _garantir_pasta()
        p = ia_mlp["pesos"]
        payload = {
            "versao": ia_mlp["versao"],
            "hidden": IA_MLP_HIDDEN,
            "features": list(IA_FEATURE_NAMES),
            "classes": ["continuacao_alta", "reversao", "entrada_ruim"],
            "pesos": {
                "w1": np.nan_to_num(p["w1"], nan=0.0, posinf=2.5, neginf=-2.5).tolist(),
                "b1": np.nan_to_num(p["b1"], nan=0.0, posinf=2.5, neginf=-2.5).tolist(),
                "w2": np.nan_to_num(p["w2"], nan=0.0, posinf=2.5, neginf=-2.5).tolist(),
                "b2": np.nan_to_num(p["b2"], nan=0.0, posinf=2.5, neginf=-2.5).tolist(),
            },
            "amostras": int(ia_mlp["amostras"]),
            "acertos": int(ia_mlp["acertos"]),
            "brier_soma": float(_sanitizar_finito(ia_mlp["brier_soma"], 0.0, min_v=0.0)),
            "modo_auto": ia_mlp["modo_auto"],
            "atualizado_em": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        _escrever_json_atomico(ARQUIVO_IA_MLP, payload)
    except Exception:
        pass


def ia_metricas():
    carregar_ia_mlp()
    n = int(ia_mlp.get("amostras", 0) or 0)
    acc = (float(ia_mlp.get("acertos", 0)) / n * 100.0) if n > 0 else 0.0
    brier = (float(ia_mlp.get("brier_soma", 0.0)) / n) if n > 0 else 0.250
    tot_bot = int(stats.get("win", 0)) + int(stats.get("loss", 0))
    base_acc = (int(stats.get("win", 0)) / tot_bot * 100.0) if tot_bot > 0 else 50.0
    pronta_leitura = bool(n >= IA_AMOSTRAS_LEITURA and brier <= 0.26 and acc >= (base_acc + 3.0))
    pronta_forca = bool(n >= IA_AMOSTRAS_FORCA and brier <= 0.23 and acc >= (base_acc + 6.0))
    return n, acc, brier, base_acc, pronta_leitura, pronta_forca


def ia_modo_atual():
    n, acc, brier, base_acc, pronta_leitura, pronta_forca = ia_metricas()
    modo_auto = str(ia_mlp.get("modo_auto", "SOMBRA") or "SOMBRA").upper()
    if modo_auto == "FORCA" and acc < (base_acc - 2.0):
        modo_auto = "LEITURA"
    if pronta_forca:
        modo_auto = "FORCA"
    elif pronta_leitura and modo_auto != "FORCA":
        modo_auto = "LEITURA"
    ia_mlp["modo_auto"] = modo_auto

    forcado = str(stats.get("ia_modo_forcado", "AUTO") or "AUTO").upper()
    if forcado == "FORCA":
        # Trava de segurança: não libera controle de capital sem validação mínima
        efetivo = "FORCA" if pronta_forca else ("LEITURA" if pronta_leitura else "SOMBRA")
        stats["ia_capital_liberado"] = pronta_forca
    elif forcado in ("SOMBRA", "LEITURA"):
        efetivo = forcado
        stats["ia_capital_liberado"] = False
    else:
        efetivo = modo_auto
        stats["ia_capital_liberado"] = bool(efetivo == "FORCA" and pronta_forca)

    stats["ia_modo_efetivo"] = efetivo
    return efetivo


def _mlp_extrair_features(md, ind, preco_atual=0.0, vwap_atual=0.0, vol_3h_pct=0.0):
    md, ind = md or {}, ind or {}
    buy_v = _sanitizar_finito(md.get("buy", 0.0), 0.0, min_v=0.0)
    sell_v = _sanitizar_finito(md.get("sell", 0.0), 0.0, min_v=0.0)
    tot_v = max(buy_v + sell_v, 1e-9)
    cvd_norm = _sanitizar_finito((buy_v - sell_v) / tot_v, 0.0, -1.0, 1.0)
    agressao_norm = _sanitizar_finito(((buy_v / tot_v) - 0.5) * 2.0, 0.0, -1.0, 1.0)
    imb_book = _sanitizar_finito(md.get("ob_pressao", ind.get("imbalance", 0.0)), 0.0, -1.0, 1.0)
    ob_top5 = _sanitizar_finito(md.get("ob_pressao_top5", imb_book), 0.0, -1.0, 1.0)

    # Normalização simétrica do sweep (preserva pressão vendedora negativa)
    sweep_raw = _sanitizar_finito(md.get("sweep", 0.0), 0.0)
    sweep_denom = max(SWEEP_THRESHOLD * 3.0, 1.0)
    sweep_norm = _sanitizar_finito(sweep_raw / sweep_denom, 0.0, -1.5, 1.5)

    adx_norm = _sanitizar_finito(_sanitizar_finito(ind.get("adx", 0.0), 0.0, min_v=0.0) / 60.0, 0.0, 0.0, 1.5)
    vwap_ref = _sanitizar_finito(vwap_atual or md.get("vwap", 0.0), 0.0, min_v=0.0)
    preco_ref = _sanitizar_finito(preco_atual or vwap_ref, 0.0, min_v=0.0)
    dist_vwap_norm = (
        _sanitizar_finito(((preco_ref - vwap_ref) / max(vwap_ref, 1e-9)) / 0.04, 0.0, -1.5, 1.5)
        if (preco_ref > 0.0 and vwap_ref > 0.0)
        else 0.0
    )
    atr_val = _sanitizar_finito(ind.get("atr", 0.0), 0.0, min_v=0.0)
    atr_pct = (atr_val / max(preco_ref, 1e-9)) if preco_ref > 0.0 else 0.0
    atr_norm = _sanitizar_finito(atr_pct / 0.025, 0.0, 0.0, 1.5)

    vol_3h_raw = _sanitizar_finito(vol_3h_pct, 0.0)
    vol_3h_norm = _sanitizar_finito(vol_3h_raw / 0.06, 0.0, -1.5, 1.5)

    srsi_k = _sanitizar_finito(ind.get("stoch_rsi_k", 50.0), 50.0, 0.0, 100.0)
    rsi_v = _sanitizar_finito(ind.get("rsi", 50.0), 50.0, 0.0, 100.0)
    momentum_norm = _sanitizar_finito(((0.6 * srsi_k + 0.4 * rsi_v) - 50.0) / 50.0, 0.0, -1.0, 1.0)
    book_inc = _sanitizar_finito(md.get("book_incerteza", 0.0), 0.0, 0.0, 1.0)

    feats = [
        1.0,
        imb_book,
        ob_top5,
        cvd_norm,
        agressao_norm,
        sweep_norm,
        adx_norm,
        dist_vwap_norm,
        atr_norm,
        vol_3h_norm,
        momentum_norm,
        book_inc,
    ]
    return [_sanitizar_finito(v, 0.0, -2.0, 2.0) for v in feats]


def _mlp_forward(x):
    p = ia_mlp["pesos"]
    x_arr = np.nan_to_num(np.asarray(x, dtype=np.float32), nan=0.0, posinf=2.0, neginf=-2.0)
    z1 = x_arr @ p["w1"] + p["b1"]
    h1 = np.tanh(np.clip(z1, -12.0, 12.0))
    z2 = h1 @ p["w2"] + p["b2"]
    probs = _softmax3(z2)
    return probs, h1


def _probs3_para_prob_efetiva(probs):
    p_cont, p_rev, p_ruim = float(probs[0]), float(probs[1]), float(probs[2])
    # Centrado em 0.50 quando as 3 classes estão equilibradas (~0.33 cada)
    score_direcional = (p_cont - p_ruim) - 0.35 * p_rev
    return _sanitizar_finito(0.50 + 0.50 * score_direcional, 0.50, 0.05, 0.95)


def ia_avaliar_entrada(symbol, md, ind, preco_atual=0.0, vwap_atual=0.0, vol_3h_pct=0.0):
    carregar_ia_mlp()
    feats = _mlp_extrair_features(md, ind, preco_atual=preco_atual, vwap_atual=vwap_atual, vol_3h_pct=vol_3h_pct)
    probs, _ = _mlp_forward(feats)
    p_cont, p_rev, p_ruim = float(probs[0]), float(probs[1]), float(probs[2])
    prob_efetiva = _probs3_para_prob_efetiva(probs)

    stats["ia_prob_ultima"] = prob_efetiva
    stats["ia_probs_3_ultima"] = {
        "continuacao": round(p_cont, 3),
        "reversao": round(p_rev, 3),
        "entrada_ruim": round(p_ruim, 3),
    }

    modo = ia_modo_atual()
    fator_mao = 1.0
    if modo == "FORCA" and bool(stats.get("ia_capital_liberado", False)):
        fator_mao = float(np.clip(0.90 + (prob_efetiva - 0.50) * 0.40, 0.90, 1.10))
    return prob_efetiva, probs, modo, fator_mao, feats


def ia_avaliar_trailing_e_protecao(symbol, pos, bid):
    carregar_ia_mlp()
    modo = ia_modo_atual()
    md = market_data.get(symbol) or {}
    ind = indicators_cache.get(symbol) or {}
    imb = _sanitizar_finito(ind.get("imbalance", md.get("imbalance", 0.0)), 0.0)
    ob_top5 = _sanitizar_finito(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)), 0.0)

    # Reavalia com a microestrutura atual em vez de depender só da entrada
    feats_atuais = _mlp_extrair_features(
        md,
        ind,
        preco_atual=float(bid or pos.get("entry", 0.0) or 0.0),
        vwap_atual=float(md.get("vwap", pos.get("vwap_entrada", 0.0)) or 0.0),
        vol_3h_pct=float(pos.get("vol_3h_entrada_pct", 0.0) or 0.0),
    )
    probs_atual, _ = _mlp_forward(feats_atuais)
    p_rev_atual, p_ruim_atual = float(probs_atual[1]), float(probs_atual[2])
    pos["ia_probs_3_trailing"] = [round(float(v), 3) for v in probs_atual]

    aperta_trail = bool(
        modo == "FORCA"
        and bool(stats.get("ia_capital_liberado", False))
        and (p_rev_atual + p_ruim_atual) > 0.72
        and imb < -0.15
        and ob_top5 < -0.10
    )
    return {
        "modo": modo,
        "aperta_trail": aperta_trail,
        "fator_recuo": 0.75 if aperta_trail else 1.0,
        "probs_3_atual": probs_atual,
    }


def _classificar_alvo_comportamento(pos, pnl_usd, motivo="", eh_parcial=False):
    motivo_u = str(motivo or "").upper()
    pico_pct = _sanitizar_finito(pos.get("pico_pct", 0.0), 0.0)
    trailing_ativo = bool(pos.get("trailing_ativo", False))
    pnl_f = _sanitizar_finito(pnl_usd, 0.0)

    if "STOP_LOSS" in motivo_u and pico_pct < TRAILING_ATIVACAO_FIXA:
        return 2  # entrada_ruim
    if eh_parcial or "PARCIAL" in motivo_u or "REVERSAO" in motivo_u or "TRAILING" in motivo_u:
        return 1  # reversao
    if trailing_ativo and pico_pct >= TRAILING_ATIVACAO_FIXA and pnl_f > 0.0:
        return 0  # continuacao_alta
    return 0 if pnl_f > 0.0 else 2


def ia_aprender_no_fechamento(symbol, pos, pnl_usd, motivo="", eh_parcial=False):
    carregar_ia_mlp()
    if eh_parcial:
        if pos.get("ia_aprendeu_parcial"):
            return
        pos["ia_aprendeu_parcial"] = True
    else:
        if pos.get("ia_aprendeu_fechamento"):
            return
        pos["ia_aprendeu_fechamento"] = True

    feats = pos.get("ia_features")
    if not isinstance(feats, list) or len(feats) != IA_NUM_IN or not all(np.isfinite(feats)):
        md = market_data.get(symbol) or {}
        ind = indicators_cache.get(symbol) or {}
        feats = _mlp_extrair_features(
            md,
            ind,
            preco_atual=float(pos.get("entry", 0.0) or 0.0),
            vwap_atual=float(pos.get("vwap_entrada", 0.0) or 0.0),
            vol_3h_pct=float(pos.get("vol_3h_entrada_pct", 0.0) or 0.0),
        )
    probs, h1 = _mlp_forward(feats)

    alvo_idx = _classificar_alvo_comportamento(pos, pnl_usd, motivo=motivo, eh_parcial=eh_parcial)
    y_onehot = np.zeros((IA_NUM_OUT,), dtype=np.float32)
    y_onehot[alvo_idx] = 1.0

    lr_efetivo = IA_MLP_LR * (0.5 if eh_parcial else 1.0)
    dz2 = np.clip(probs - y_onehot, -1.0, 1.0).astype(np.float32)
    p = ia_mlp["pesos"]
    dw2 = (np.outer(h1, dz2) + IA_MLP_L2 * p["w2"]).astype(np.float32)
    db2 = dz2

    dh1 = p["w2"] @ dz2
    dz1 = (dh1 * (1.0 - (h1 ** 2))).astype(np.float32)
    dw1 = (np.outer(np.asarray(feats, dtype=np.float32), dz1) + IA_MLP_L2 * p["w1"]).astype(np.float32)
    db1 = dz1

    p["w2"] = np.clip(p["w2"] - lr_efetivo * dw2, -2.5, 2.5).astype(np.float32)
    p["b2"] = np.clip(p["b2"] - lr_efetivo * db2, -2.5, 2.5).astype(np.float32)
    p["w1"] = np.clip(p["w1"] - lr_efetivo * dw1, -2.5, 2.5).astype(np.float32)
    p["b1"] = np.clip(p["b1"] - lr_efetivo * db1, -2.5, 2.5).astype(np.float32)

    if not eh_parcial:
        pnl_f = _sanitizar_finito(pnl_usd, 0.0)
        y_bin = 1.0 if pnl_f > 0.0 else 0.0
        p_bin = _probs3_para_prob_efetiva(probs)
        ia_mlp["amostras"] = int(ia_mlp.get("amostras", 0)) + 1
        if (1.0 if p_bin >= 0.5 else 0.0) == y_bin:
            ia_mlp["acertos"] = int(ia_mlp.get("acertos", 0)) + 1
        ia_mlp["brier_soma"] = float(ia_mlp.get("brier_soma", 0.0)) + ((p_bin - y_bin) ** 2)

    ia_modo_atual()
    salvar_ia_mlp()


def registrar_janela_recompra_24h(symbol, ts_venda=None):
    now = time.time() if ts_venda is None else float(ts_venda)
    anterior = recompra_janelas_24h.get(symbol) or {}
    ciclos_anteriores = int(anterior.get("ciclos_concluidos", 0) or 0)
    recompra_janelas_24h[symbol] = {
        "ts_venda": now,
        "ate": now + RECOMPRA_JANELA_24H_SEG,
        "ciclos_concluidos": ciclos_anteriores + 1,
    }


def consultar_modo_recompra_24h(symbol, agora_ts=None):
    now = time.time() if agora_ts is None else float(agora_ts)
    info = recompra_janelas_24h.get(symbol)
    if not isinstance(info, dict):
        return False, None
    ate = float(info.get("ate", 0.0) or 0.0)
    if now <= ate:
        return True, info
    recompra_janelas_24h.pop(symbol, None)
    return False, None


def podar_janelas_recompra_expiradas(agora_ts=None):
    now = time.time() if agora_ts is None else float(agora_ts)
    expiradas = [
        sym for sym, info in list(recompra_janelas_24h.items())
        if not isinstance(info, dict) or now > float(info.get("ate", 0.0) or 0.0)
    ]
    for sym in expiradas:
        recompra_janelas_24h.pop(sym, None)
    return len(expiradas)


def _registrar_chat_id(chat_id):
    if chat_id:
        _chat_ids_conhecidos.add(str(chat_id).strip())


async def enviar_alerta_telegram(texto, reply_markup=None):
    if _telegram_app is None:
        return
    destinos = set(_chat_ids_conhecidos)
    if TELEGRAM_CHAT_ID:
        destinos.add(TELEGRAM_CHAT_ID)
    for dest in destinos:
        try:
            await _telegram_app.bot.send_message(
                chat_id=dest,
                text=texto,
                parse_mode="HTML",
                reply_markup=reply_markup,
            )
        except Exception as e:
            print(f"[TG alerta {dest}] {type(e).__name__}: {e}", flush=True)


def formatar_preco(preco):
    val = float(preco or 0.0)
    if val <= 0.0:
        return "0.0000"
    if val < 0.01:
        return f"{val:.8f}"
    if val < 1.0:
        return f"{val:.6f}"
    return f"{val:.4f}"


def formatar_idade_seg(ts_evento, agora_ts=None):
    ts_e = float(ts_evento or 0.0)
    if ts_e <= 0.0:
        return "--"
    now = time.time() if agora_ts is None else float(agora_ts)
    delta = max(0.0, now - ts_e)
    if delta < 60.0:
        return f"{delta:.0f}s"
    if delta < 3600.0:
        return f"{delta/60.0:.0f}m"
    return f"{delta/3600.0:.1f}h"


def obter_ram_pct():
    if not PSUTIL_DISPONIVEL or psutil is None:
        return None
    try:
        return float(psutil.virtual_memory().percent)
    except Exception:
        return None


async def monitor_ram_continuo():
    while True:
        ram_pct = obter_ram_pct()
        if ram_pct is not None:
            stats["ram_pct"] = ram_pct
            if ram_pct >= 90.0:
                _podar_cache_ohlcv()
                gc.collect()
        await asyncio.sleep(SLEEP_RAM_MONITOR_SEG)


def calcular_pnl_liquido_binance(valor_usd, entry, exit_price):
    valor = float(valor_usd or 0.0)
    ent = max(float(entry or 0.0), 1e-9)
    sai = max(float(exit_price or 0.0), 0.0)
    if valor <= 0.0 or sai <= 0.0:
        return 0.0
    var_pct = (sai - ent) / ent
    bruto_usd = valor * var_pct
    taxas_usd = valor * (TAXA_BINANCE_COMPRA + TAXA_BINANCE_VENDA * (1.0 + var_pct))
    return bruto_usd - taxas_usd


def resumo_juros_compostos():
    banca_atual = float(stats.get("banca", BANCA_INICIAL) or 0.0)
    lucro_liq = float(stats.get("lucro_liq", 0.0) or 0.0)
    base_sem_composto = max(0.0, BANCA_INICIAL + lucro_liq)
    efeito_composto_usd = banca_atual - base_sem_composto
    fator_banca = (banca_atual / BANCA_INICIAL) if BANCA_INICIAL > 0 else 1.0
    banca_ini_dia = max(float(stats.get("banca_inicio_dia", BANCA_INICIAL) or BANCA_INICIAL), 1e-9)
    lucro_dia_pct = ((banca_atual - banca_ini_dia) / banca_ini_dia) * 100.0
    dias_ativos = max(1.0 / 24.0, (time.time() - float(stats.get("ts_inicio_operacao", time.time()) or time.time())) / 86400.0)
    taxa_diaria_composta = ((fator_banca ** (1.0 / dias_ativos)) - 1.0) if fator_banca > 0.0 else 0.0
    taxa_diaria_projetada = float(np.clip(taxa_diaria_composta, -0.02, 0.03))
    banca_projetada_1_ano = banca_atual * ((1.0 + taxa_diaria_projetada) ** 365.0)
    return {
        "banca_atual": banca_atual,
        "efeito_composto_usd": efeito_composto_usd,
        "fator_banca": fator_banca,
        "lucro_dia_pct": lucro_dia_pct,
        "previsao_1_ano_usd": banca_projetada_1_ano - banca_atual,
    }


def _garantir_colunas_trades_ia(conn):
    cols = {row[1] for row in conn.execute("PRAGMA table_info(trades_moeda);").fetchall()}
    if "ia_modo" not in cols:
        conn.execute("ALTER TABLE trades_moeda ADD COLUMN ia_modo TEXT DEFAULT 'SOMBRA';")
    if "ia_prob_entrada" not in cols:
        conn.execute("ALTER TABLE trades_moeda ADD COLUMN ia_prob_entrada REAL DEFAULT 0.5;")


def obter_db():
    global _db_conn
    if _db_conn is not None:
        return _db_conn
    _garantir_pasta()
    conn = sqlite3.connect(ARQUIVO_DB_3D, check_same_thread=False, timeout=15.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=FILE;")
    conn.execute("PRAGMA cache_size=-800;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS periodos_moeda (
            id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, ts REAL NOT NULL,
            periodo_idx INTEGER NOT NULL, estado_ciclo TEXT NOT NULL, preco REAL NOT NULL,
            var_periodo_pct REAL NOT NULL, var_1h_pct REAL NOT NULL, var_3h_pct REAL NOT NULL,
            atr_pct REAL NOT NULL, ob_top5 REAL NOT NULL, ob_10n REAL NOT NULL,
            sweep REAL NOT NULL, adx REAL NOT NULL, ema7 REAL NOT NULL, vwap REAL NOT NULL
        );
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_periodos_sym_ts ON periodos_moeda(symbol, ts);")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS dna_watchers_5m (
            id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, ts REAL NOT NULL,
            bloco_5m INTEGER NOT NULL, preco_inicio REAL NOT NULL, preco_fim REAL NOT NULL,
            var_5m_pct REAL NOT NULL, min_var_5m_pct REAL NOT NULL, max_var_5m_pct REAL NOT NULL,
            atr_pct REAL NOT NULL, atr_1h_pct REAL NOT NULL, atr_equiparado_pct REAL NOT NULL,
            var_1h_pct REAL NOT NULL, ob_top5 REAL NOT NULL, sweep REAL NOT NULL
        );
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_dna_5m_sym_ts ON dna_watchers_5m(symbol, ts);")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS trades_moeda (
            id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, ts REAL NOT NULL,
            tier TEXT NOT NULL, entry REAL NOT NULL, exit_price REAL NOT NULL,
            valor_usd REAL NOT NULL, pnl_usd REAL NOT NULL, pnl_pct REAL NOT NULL,
            pico_pct REAL NOT NULL, sl_usado_pct REAL NOT NULL, trail_ativacao_pct REAL NOT NULL,
            trail_recuo_pct REAL NOT NULL, motivo_saida TEXT NOT NULL, rapido_stop INTEGER NOT NULL,
            ia_modo TEXT DEFAULT 'SOMBRA', ia_prob_entrada REAL DEFAULT 0.5
        );
        """
    )
    _garantir_colunas_trades_ia(conn)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_trades_sym_ts ON trades_moeda(symbol, ts);")
    conn.commit()
    _db_conn = conn
    return _db_conn


def _podar_cache_ohlcv():
    for cache in (_ohlcv_1h_3h_cache, _ohlcv_6h_cache, _ohlcv_5m_binance_cache):
        if len(cache) > MAX_CACHE_OHLCV:
            ordenados = sorted(cache.items(), key=lambda kv: float((kv[1] or {}).get("ts", 0.0)))
            for sym, _ in ordenados[: max(0, len(cache) - MAX_CACHE_OHLCV)]:
                if sym not in active_workers and sym not in positions:
                    cache.pop(sym, None)
    for hist in (_imbalance_hist, _rsi_hist):
        if len(hist) > (MAX_CACHE_OHLCV * 2):
            for sym in list(hist.keys()):
                if sym not in active_workers and sym not in positions:
                    hist.pop(sym, None)
    agora_mono = time.monotonic()
    for sym in list(_timing_estado.keys()):
        if (agora_mono - float((_timing_estado.get(sym) or {}).get("ts_pronto", 0.0))) > (TIMING_EXPIRA_SEG * 3.0):
            _timing_estado.pop(sym, None)


def limpar_dados_antigos_3d(agora_ts=None, forcar_hora=False):
    global _ultima_limpeza_hora_ts
    now = time.time() if agora_ts is None else agora_ts
    hoje_str = time.strftime("%Y-%m-%d", time.localtime(now))
    if stats.get("data_dia") != hoje_str:
        stats["data_dia"] = hoje_str
        stats["banca_inicio_dia"] = float(stats.get("banca", BANCA_INICIAL) or BANCA_INICIAL)
        stats["pico_dia"] = float(stats.get("banca", BANCA_INICIAL) or BANCA_INICIAL)
    if not forcar_hora and (now - _ultima_limpeza_hora_ts) < INTERVALO_LIMPEZA_HORA_SEG:
        return
    _ultima_limpeza_hora_ts = now
    corte = now - JANELA_HISTORICO_3D_SEG
    podar_janelas_recompra_expiradas(now)
    _podar_cache_ohlcv()
    try:
        conn = obter_db()
        conn.execute("DELETE FROM periodos_moeda WHERE ts < ?", (corte,))
        conn.execute("DELETE FROM dna_watchers_5m WHERE ts < ?", (corte,))
        conn.execute("DELETE FROM trades_moeda WHERE ts < ?", (corte,))
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
    except Exception:
        stats["erros_db"] = int(stats.get("erros_db", 0)) + 1
    gc.collect()


def limpar_todos_registros_3d():
    conn = obter_db()
    c_per = conn.execute("SELECT COUNT(*) FROM periodos_moeda").fetchone()[0]
    c_dna = conn.execute("SELECT COUNT(*) FROM dna_watchers_5m").fetchone()[0]
    c_tr = conn.execute("SELECT COUNT(*) FROM trades_moeda").fetchone()[0]
    for tbl in ("periodos_moeda", "dna_watchers_5m", "trades_moeda"):
        conn.execute(f"DELETE FROM {tbl};")
    conn.commit()
    for d in (
        cooldowns,
        recompra_janelas_24h,
        _timing_estado,
        _ultimo_minuto_registrado,
        _ultimo_preco_periodo,
        _ultimo_bloco_5m_dna,
        _bloco_5m_estado,
        _ohlcv_1h_3h_cache,
        _ohlcv_6h_cache,
        _ohlcv_5m_binance_cache,
        _imbalance_hist,
        _rsi_hist,
    ):
        d.clear()
    gc.collect()
    return c_per + c_dna + c_tr


def salvar_estado(forcar=False):
    global _ultimo_save_estado
    agora = time.monotonic()
    if not forcar and (agora - _ultimo_save_estado) < 10.0:
        return
    _ultimo_save_estado = agora
    try:
        payload = {
            "instancia_id": INSTANCIA_ID,
            "ambiente": "simulacao_ws",
            "simulacao": MODO_SIMULACAO,
            "multiplicador_investimento": MULTIPLICADOR_INVESTIMENTO,
            "max_carteiras": MAX_POSICOES_SIMULTANEAS,
            "valor_trade_fixo_usd": VALOR_TRADE_FIXO_USD,
            "modo_tiers": "DESATIVADO_IGUAIS",
            "modo_recuperacao": "DESATIVADO",
            "ia_modelo": ia_mlp["versao"],
            "ia_modo_efetivo": ia_modo_atual(),
            "ia_capital_liberado": bool(stats.get("ia_capital_liberado", False)),
            "ia_arquivo": ARQUIVO_IA_MLP,
            "sl_modo": "FAIXA_08_30_PERFIS",
            "sl_atr_mult": SL_ATR_MULT,
            "sl_min_pct": SL_MIN_PCT,
            "sl_max_pct": SL_MAX_PCT,
            "sl_perfis_pct": {
                "REPIQUE": [SL_REPIQUE_PISO_PCT, SL_REPIQUE_TETO_PCT],
                "PADRAO": [SL_PADRAO_PISO_PCT, SL_PADRAO_TETO_PCT],
                "PREMIO": [SL_PREMIO_PISO_PCT, SL_PREMIO_TETO_PCT],
            },
            "sl_expelir_3h_max_pct": SL_EXPELIR_3H_MAX_PCT,
            "tp_tempo_min_seg": TP_TEMPO_MIN_SEG,
            "tp_tempo_reavaliacao_seg": TP_TEMPO_REAVALIACAO_SEG,
            "perda_global_max_pct": PERDA_GLOBAL_MAX_PCT,
            "vwap_bypass_max_pct": VWAP_BYPASS_MAX_PCT,
            "atualizado_em": time.strftime("%Y-%m-%d %H:%M:%S"),
            "stats": stats,
            "recompra_janela_24h_seg": RECOMPRA_JANELA_24H_SEG,
            "recompra_janelas_24h": recompra_janelas_24h,
            "posicoes_abertas_qtd": len(positions),
            "positions": positions,
        }
        _escrever_json_atomico(ARQUIVO_ESTADO, payload)
    except Exception:
        pass


async def semear_vwap_binance(exchange, symbol):
    if symbol in _vwap_seed_em_andamento:
        return
    _vwap_seed_em_andamento.add(symbol)
    try:
        ohlcv = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="1m", limit=30), timeout=8.0)
        md = market_data.get(symbol)
        if not ohlcv or md is None:
            return
        pv_sum = vol_sum = 0.0
        for c in ohlcv:
            high, low, close, vol = (
                float(c[2] or 0.0),
                float(c[3] or 0.0),
                float(c[4] or 0.0),
                float(c[5] or 0.0),
            )
            if close > 0.0 and vol > 0.0:
                tp = (high + low + close) / 3.0 if (high > 0.0 and low > 0.0) else close
                pv_sum += tp * vol
                vol_sum += vol
        if vol_sum > 0.0:
            fator = min(1.0, 200.0 / vol_sum) if vol_sum > 200.0 else 1.0
            md["pv_sum"] = pv_sum * fator
            md["vol_sum"] = vol_sum * fator
            md["vwap"] = pv_sum / vol_sum
            md["vwap_seeded"] = True
    except Exception:
        pass
    finally:
        _vwap_seed_em_andamento.discard(symbol)


async def buscar_historico_1h_3h_binance(exchange, symbol):
    agora = time.monotonic()
    cached = _ohlcv_1h_3h_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 900.0:
        return cached
    if symbol in _seed_em_andamento:
        return cached
    _seed_em_andamento.add(symbol)
    try:
        ohlcv = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="5m", limit=36), timeout=8.0)
        if not ohlcv or len(ohlcv) < 6:
            return cached
        highs = np.asarray([float(c[2] or 0.0) for c in ohlcv], dtype=float)
        lows = np.asarray([float(c[3] or 0.0) for c in ohlcv], dtype=float)
        closes = np.asarray([float(c[4] or 0.0) for c in ohlcv], dtype=float)
        validos = (closes > 0) & (lows > 0)
        if np.sum(validos) < 6:
            return cached
        highs, lows, closes = highs[validos], lows[validos], closes[validos]
        c_1h = closes[-12:] if len(closes) >= 12 else closes
        h_1h = highs[-12:] if len(highs) >= 12 else highs
        l_1h = lows[-12:] if len(lows) >= 12 else lows
        min_1h, max_1h = float(np.min(l_1h)), float(np.max(h_1h))
        min_3h, max_3h = float(np.min(lows)), float(np.max(highs))
        tr = np.maximum(
            highs[1:] - lows[1:],
            np.maximum(np.abs(highs[1:] - closes[:-1]), np.abs(lows[1:] - closes[:-1])),
        )
        atr_pct = float(np.mean(tr[-14:]) / max(float(closes[-1]), 1e-9)) if len(tr) >= 1 else 0.0
        info = {
            "ts": agora,
            "var_1h_pct": float((max_1h - min_1h) / max(float(c_1h[0]), 1e-9)),
            "var_3h_pct": float((max_3h - min_3h) / max(float(closes[0]), 1e-9)),
            "atr_pct": atr_pct,
            "min_1h": min_1h,
            "max_1h": max_1h,
            "min_3h": min_3h,
            "max_3h": max_3h,
        }
        _ohlcv_1h_3h_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        _seed_em_andamento.discard(symbol)


async def buscar_menor_baixa_6h_binance(exchange, symbol):
    agora = time.monotonic()
    cached = _ohlcv_6h_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 900.0:
        return cached
    if symbol in _seed_6h_em_andamento:
        return cached
    _seed_6h_em_andamento.add(symbol)
    try:
        ohlcv = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="5m", limit=72), timeout=8.0)
        if not ohlcv or len(ohlcv) < 6:
            return cached
        lows = np.asarray([float(c[3] or 0.0) for c in ohlcv], dtype=float)
        highs = np.asarray([float(c[2] or 0.0) for c in ohlcv], dtype=float)
        validos = lows > 0.0
        if not np.any(validos):
            return cached
        info = {
            "ts": agora,
            "min_6h": float(np.min(lows[validos])),
            "max_6h": float(np.max(highs[highs > 0.0])) if np.any(highs > 0.0) else float(np.min(lows[validos])),
        }
        _ohlcv_6h_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        _seed_6h_em_andamento.discard(symbol)


async def buscar_5m_binance_autorizada(exchange, symbol):
    agora = time.monotonic()
    cached = _ohlcv_5m_binance_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 120.0:
        return cached
    if symbol in _seed_5m_em_andamento:
        return cached
    _seed_5m_em_andamento.add(symbol)
    try:
        ohlcv = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="5m", limit=12), timeout=8.0)
        if not ohlcv or len(ohlcv) < 2:
            return cached
        ultimo = ohlcv[-1]
        abertura_5m, _, _, fechamento_5m = [float(ultimo[i] or 0.0) for i in (1, 2, 3, 4)]
        if abertura_5m <= 0.0 or fechamento_5m <= 0.0:
            return cached
        highs = np.asarray([float(c[2] or 0.0) for c in ohlcv], dtype=float)
        lows = np.asarray([float(c[3] or 0.0) for c in ohlcv], dtype=float)
        closes = np.asarray([float(c[4] or 0.0) for c in ohlcv], dtype=float)
        tr = np.maximum(
            highs[1:] - lows[1:],
            np.maximum(np.abs(highs[1:] - closes[:-1]), np.abs(lows[1:] - closes[:-1])),
        )
        atr_5m_pct = float(np.mean(tr[-10:]) / max(fechamento_5m, 1e-9)) if len(tr) >= 1 else 0.0
        info = {"ts": agora, "var_5m_pct": float((fechamento_5m - abertura_5m) / abertura_5m), "atr_5m_pct": atr_5m_pct}
        _ohlcv_5m_binance_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        _seed_5m_em_andamento.discard(symbol)


def estimar_volatilidade_1h_3h_e_atr(symbol, preco_atual, ind):
    preco = max(float(preco_atual), 1e-9)
    atr_pct = max(float((ind or {}).get("atr", 0.0)), 0.0) / preco
    hist = price_history.get(symbol) or {}
    closes = hist.get("close") or []
    if len(closes) >= 2:
        c_arr = np.asarray(closes[-JANELA_HISTORICO_RAM:], dtype=float)
        vol_local_pct = float((np.max(c_arr) - np.min(c_arr)) / max(float(c_arr[0]), 1e-9))
    else:
        vol_local_pct = atr_pct * 3.0
    seed = _ohlcv_1h_3h_cache.get(symbol)
    if seed:
        var_1h_pct = max(vol_local_pct, float(seed.get("var_1h_pct", 0.0)))
        var_3h_pct = max(var_1h_pct, float(seed.get("var_3h_pct", 0.0)))
        atr_pct = max(atr_pct, float(seed.get("atr_pct", 0.0)))
    else:
        var_1h_pct = vol_local_pct
        var_3h_pct = vol_local_pct * 1.5
    return float(max(0.0, var_1h_pct)), float(max(0.0, var_3h_pct)), float(max(0.0, atr_pct))


def registrar_imbalance_historico(symbol, imb_val):
    lista = _imbalance_hist.setdefault(symbol, [])
    lista.append(float(np.clip(imb_val, -1.0, 1.0)))
    if len(lista) > IMBALANCE_HIST_MAX:
        del lista[:-IMBALANCE_HIST_MAX]


def registrar_rsi_historico(symbol, rsi_val):
    lista = _rsi_hist.setdefault(symbol, [])
    lista.append(float(np.clip(rsi_val, 0.0, 100.0)))
    if len(lista) > 32:
        del lista[:-32]


def calcular_stoch_rsi_reativo(symbol, rsi_atual):
    lista = list(_rsi_hist.get(symbol) or [])
    if not lista or abs(lista[-1] - float(rsi_atual)) > 1e-6:
        lista.append(float(rsi_atual))
    if len(lista) < 3:
        return 50.0, 50.0, 0.0, "NEUTRO"
    arr = np.asarray(lista, dtype=float)
    n_win = min(len(arr), max(3, STOCH_RSI_PERIODO))
    k_series = []
    start_idx = max(0, len(arr) - (STOCH_RSI_SMOOTH_K + STOCH_RSI_SMOOTH_D + 2))
    for i in range(start_idx, len(arr)):
        janela = arr[max(0, i - n_win + 1) : i + 1]
        r_min, r_max = float(np.min(janela)), float(np.max(janela))
        denom = max(r_max - r_min, 1e-6)
        k_series.append(float(np.clip(((arr[i] - r_min) / denom) * 100.0, 0.0, 100.0)))
    k_arr = np.asarray(k_series, dtype=float)
    k_smooth = float(np.mean(k_arr[-min(len(k_arr), STOCH_RSI_SMOOTH_K) :]))
    k_prev = float(np.mean(k_arr[-min(len(k_arr), STOCH_RSI_SMOOTH_K + 1) : -1])) if len(k_arr) > 1 else k_smooth
    d_smooth = float(np.mean(k_arr[-min(len(k_arr), STOCH_RSI_SMOOTH_D) :]))
    delta_k = k_smooth - k_prev
    if k_smooth < 20.0 and delta_k > 3.0:
        diag = "REVERSAO_ALTA_REATIVA"
    elif k_smooth > 80.0 and delta_k < -3.0:
        diag = "EXAUSTAO_REATIVA"
    elif k_smooth >= d_smooth and delta_k >= 0.0:
        diag = "MOMENTUM_ALTA"
    elif k_smooth < d_smooth and delta_k < 0.0:
        diag = "PRESSAO_BAIXA"
    else:
        diag = "NEUTRO"
    return k_smooth, d_smooth, float(delta_k), diag


def calcular_bollinger(close_arr, preco_atual):
    arr = np.asarray(close_arr, dtype=float)
    if len(arr) < 5:
        return preco_atual, preco_atual * 1.02, preco_atual * 0.98, 0.04, False
    janela = arr[-min(len(arr), BB_PERIODO) :]
    media = float(np.mean(janela))
    std = float(np.std(janela))
    upper = media + BB_DESVIO * std
    lower = max(1e-9, media - BB_DESVIO * std)
    return media, upper, lower, (upper - lower) / max(media, 1e-9), bool(preco_atual >= upper)


def imbalance_bate_com_historico(symbol, imb_atual):
    lista = _imbalance_hist.get(symbol) or []
    if len(lista) < 4:
        return False
    med_hist, max_hist = float(np.mean(lista)), float(np.max(lista))
    return (imb_atual >= IMBALANCE_OURO_MIN and med_hist >= 0.15) or (
        max_hist >= 0.45 and imb_atual >= med_hist * 0.85
    )


def avaliar_bypass_perfis(md, ind=None, symbol=None, preco_atual=0.0, vwap_atual=0.0):
    md, ind = md or {}, ind or {}
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    sweep = float(md.get("sweep", 0.0))
    cvd = float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    if preco_atual <= 0.0 and symbol:
        closes = (price_history.get(symbol) or {}).get("close") or []
        if closes:
            preco_atual = float(closes[-1])
    if vwap_atual <= 0.0:
        vwap_atual = float(md.get("vwap", 0.0) or 0.0)
    dist_vwap_pct = (
        ((preco_atual - vwap_atual) / max(vwap_atual, 1e-9))
        if (preco_atual > 0.0 and vwap_atual > 0.0)
        else 0.0
    )

    base_ok = (
        cvd > 0.0
        and spread_pct <= MAX_SPREAD_ENTRADA_PCT
        and dist_vwap_pct <= VWAP_BYPASS_MAX_PCT
    )
    adx = float(ind.get("adx", 0.0))
    ema_ok = bool(ind.get("ema7_inclinada", False)) and bool(ind.get("ema21_inclinada", False))
    srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    srsi_k = float(ind.get("stoch_rsi_k", 50.0))
    srsi_delta = float(ind.get("stoch_rsi_delta", 0.0))

    bypass_premio = bool(
        base_ok
        and sweep >= SWEEP_THRESHOLD * BYPASS_PREMIO_SWEEP_MULT
        and ob_top5 >= BYPASS_PREMIO_OB_MIN
        and adx >= ADX_MINIMO
        and ema_ok
    )
    bypass_padrao = bool(
        base_ok
        and sweep >= SWEEP_THRESHOLD * BYPASS_PADRAO_SWEEP_MULT
        and ob_top5 >= BYPASS_PADRAO_OB_MIN
        and (adx >= ADX_MINIMO * 0.85 or ema_ok)
    )
    bypass_repique = bool(
        base_ok
        and (
            (sweep >= SWEEP_THRESHOLD * BYPASS_REPIQUE_SWEEP_MULT and ob_top5 >= BYPASS_REPIQUE_OB_MIN)
            or (
                (srsi_diag == "REVERSAO_ALTA_REATIVA" or (srsi_k <= 32.0 and srsi_delta > 2.0))
                and ob_top5 >= TIMING_BOOK_TOP5_MIN
            )
        )
    )
    return {
        "REPIQUE": bypass_repique,
        "PADRAO": bypass_padrao,
        "PREMIO": bypass_premio,
    }


def _bypass_explosao_ativo(md, ind=None, symbol=None, preco_atual=0.0, vwap_atual=0.0):
    bp = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=preco_atual, vwap_atual=vwap_atual)
    return bool(bp["PADRAO"] or bp["PREMIO"])


def classificar_perfil_entrada(symbol, md, ind, motivo_timing, preco_atual, vwap_atual):
    bp = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=preco_atual, vwap_atual=vwap_atual)
    if bp["PREMIO"]:
        return "PREMIO"
    if bp["PADRAO"] or motivo_timing == "BYPASS_EXPLOSAO":
        return "PADRAO"
    return "REPIQUE"


def calcular_sl_atr_e_filtro_3h(symbol, preco_compra, ind, perfil="PADRAO", bypass_ok=False):
    entry = max(float(preco_compra or 0.0), 1e-9)
    seed_3h = _ohlcv_1h_3h_cache.get(symbol) or {}
    seed_5m = _ohlcv_5m_binance_cache.get(symbol) or {}

    _, vol_3h_est, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, entry, ind)
    atr_5m_pct = float(seed_5m.get("atr_5m_pct", 0.0) or 0.0)
    atr_base_pct = max(atr_pct, atr_5m_pct)

    if atr_base_pct > 0.0:
        sl_base_pct = atr_base_pct * SL_ATR_MULT
    else:
        seed_6h = _ohlcv_6h_cache.get(symbol) or {}
        min_6h = float(seed_6h.get("min_6h", 0.0) or 0.0)
        if min_6h > 0.0 and min_6h < entry:
            sl_base_pct = ((entry - min_6h) / entry) * (1.0 + SL_FOLGA_6H_DECIMAL)
        else:
            sl_base_pct = SL_MIN_PCT

    perfil_norm = str(perfil or "PADRAO").upper()
    if perfil_norm == "PREMIO":
        piso_grupo = max(SL_MIN_PCT, SL_PREMIO_PISO_PCT)
        teto_grupo = min(SL_MAX_PCT, SL_PREMIO_TETO_PCT)
        sl_calc = max(sl_base_pct, piso_grupo)
        if bypass_ok and sl_calc < teto_grupo:
            sl_calc = min(teto_grupo, sl_calc + SL_PREMIO_MARGEM_EXTRA_PCT)
        sl_pct = float(np.clip(sl_calc, piso_grupo, teto_grupo))
    elif perfil_norm == "REPIQUE":
        piso_grupo = max(SL_MIN_PCT, SL_REPIQUE_PISO_PCT)
        teto_grupo = min(SL_MAX_PCT, SL_REPIQUE_TETO_PCT)
        sl_calc = sl_base_pct * (0.90 if bypass_ok else 0.80)
        sl_pct = float(np.clip(sl_calc, piso_grupo, teto_grupo))
    else:
        piso_grupo = max(SL_MIN_PCT, SL_PADRAO_PISO_PCT)
        teto_grupo = min(SL_MAX_PCT, SL_PADRAO_TETO_PCT)
        sl_calc = sl_base_pct * (1.05 if bypass_ok else 1.0)
        sl_pct = float(np.clip(sl_calc, piso_grupo, teto_grupo))

    sl_pct = float(np.clip(sl_pct, SL_MIN_PCT, SL_MAX_PCT))

    min_3h = float(seed_3h.get("min_3h", 0.0) or 0.0)
    if min_3h > 0.0 and min_3h < entry:
        vol_3h_pct = max(vol_3h_est, (entry - min_3h) / entry)
    else:
        vol_3h_pct = vol_3h_est

    if bypass_ok and perfil_norm in ("PADRAO", "PREMIO"):
        expelir_sl = vol_3h_pct >= max(SL_EXPELIR_3H_MAX_PCT, teto_grupo * 2.2)
    else:
        expelir_sl = (
            vol_3h_pct >= SL_EXPELIR_3H_MAX_PCT
            or (vol_3h_pct > (sl_pct * SL_EXPELIR_RATIO_3H) and vol_3h_pct > SL_MAX_PCT)
        )
    return sl_pct, float(vol_3h_pct), bool(expelir_sl)


def analisar_incerteza_book(symbol, md, bids=None, asks=None):
    md = md or {}
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ob_10n = float(md.get("ob_pressao", ob_top5))
    vol_b = float(md.get("ob_vol_bids", 0.0))
    vol_a = float(md.get("ob_vol_asks", 0.0))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)

    livro_raso = ((vol_b + vol_a) < BOOK_RASO_VOL_MIN) or (spread_pct > MAX_SPREAD_ENTRADA_PCT * 0.80)
    divergencia_niveis = abs(ob_top5 - ob_10n)
    iceberg_suspeito = divergencia_niveis >= BOOK_ICEBERG_DIVERGENCIA_MAX

    buy_v = float(md.get("buy", 0.0))
    sell_v = float(md.get("sell", 0.0))
    cvd_positivo = (buy_v - sell_v) > 0.0
    ratio_ask_bid = (vol_a / max(vol_b, 1e-9)) if vol_b > 0 else 999.0
    absorcao_ativa = cvd_positivo and (ratio_ask_bid >= BOOK_ABSORCAO_ASK_RATIO_MAX) and (ob_top5 < 0.15)

    parede_anomala = False
    if bids and asks and len(bids) >= 3 and len(asks) >= 3:
        b1 = float(bids[0][1] or 0.0)
        b_rest = sum(float(x[1] or 0.0) for x in bids[1:5]) / 4.0
        a1 = float(asks[0][1] or 0.0)
        a_rest = sum(float(x[1] or 0.0) for x in asks[1:5]) / 4.0
        if (b_rest > 0 and b1 > b_rest * 4.0) or (a_rest > 0 and a1 > a_rest * 4.0):
            parede_anomala = True

    nivel_incerteza = 0.0
    motivos = []
    if livro_raso:
        nivel_incerteza += 0.35
        motivos.append("LIVRO_RASO")
    if iceberg_suspeito:
        nivel_incerteza += 0.35
        motivos.append("ICEBERG_DIV")
    if absorcao_ativa:
        nivel_incerteza += 0.40
        motivos.append("ABSORCAO")
    if parede_anomala:
        nivel_incerteza += 0.25
        motivos.append("PAREDE_BOOK")

    return {
        "incerteza": float(np.clip(nivel_incerteza, 0.0, 1.0)),
        "motivos": motivos,
    }


def resumo_trailing_posicoes():
    ativos = []
    for sym, pos in positions.items():
        pico = float((pos or {}).get("pico_pct", 0.0)) * 100.0
        if (pos or {}).get("trailing_ativo"):
            ativos.append((pico, f"{sym} +{pico:.2f}%"))
    ativos.sort(key=lambda x: x[0], reverse=True)
    if not ativos:
        return "0 armados"
    exemplos = ", ".join(txt for _, txt in ativos[:3])
    return f"{len(ativos)} armados ({exemplos})"


def analista_timing_entrada(symbol, bid, md, ind, vwap_atual, agora_mono):
    md, ind = md or {}, ind or {}
    preco = max(float(bid or 0.0), 1e-9)
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ob_10n = float(md.get("ob_pressao", ob_top5))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    cvd = float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))
    ema7 = float(ind.get("ema7", preco))

    if _bypass_explosao_ativo(md, ind, symbol=symbol, preco_atual=preco, vwap_atual=vwap_atual):
        _timing_estado.pop(symbol, None)
        return True, "BYPASS_EXPLOSAO"

    estado = _timing_estado.get(symbol)
    if estado is None:
        _timing_estado[symbol] = {"ts_pronto": agora_mono, "preco_ref": preco, "preco_min": preco, "teve_recuo": False}
        return False, "AGUARDANDO_JANELA"

    idade = agora_mono - float(estado.get("ts_pronto", agora_mono))
    preco_ref = max(float(estado.get("preco_ref", preco)), 1e-9)
    preco_min = min(float(estado.get("preco_min", preco)), preco)
    estado["preco_min"] = preco_min
    if TIMING_RECUO_MIN_PCT <= ((preco_ref - preco_min) / preco_ref) <= TIMING_RECUO_MAX_PCT:
        estado["teve_recuo"] = True

    if idade > TIMING_EXPIRA_SEG:
        _timing_estado[symbol] = {"ts_pronto": agora_mono, "preco_ref": preco, "preco_min": preco, "teve_recuo": False}
        return False, "REANCORADO"
    if idade < TIMING_JANELA_MIN_SEG:
        return False, "OBSERVANDO"

    estrutura_ok = (vwap_atual <= 0.0 or preco >= vwap_atual * 0.998) and (preco >= ema7 * 0.997)
    book_firme = (
        (ob_top5 >= TIMING_BOOK_TOP5_MIN)
        and (ob_10n >= TIMING_BOOK_10N_MIN)
        and (spread_pct <= MAX_SPREAD_ENTRADA_PCT)
    )
    if idade <= TIMING_JANELA_MAX_SEG:
        if estrutura_ok and book_firme and cvd > 0.0 and preco >= preco_min:
            _timing_estado.pop(symbol, None)
            return True, "ABSORCAO_RECUO_OK" if estado.get("teve_recuo") else "TIMING_CURTO_OK"
        return False, "AGUARDANDO_ABSORCAO"
    if estrutura_ok and book_firme and cvd > 0.0:
        _timing_estado.pop(symbol, None)
        return True, "RETOMADA_CURTA_OK"
    return False, "AGUARDANDO_RETOMADA"


def atualizar_bloco_5m_em_tempo_real(symbol, preco, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    preco_f = float(preco or 0.0)
    if preco_f <= 0.0:
        return
    bloco_5m = int(now // 300)
    estado = _bloco_5m_estado.get(symbol)
    if estado is None or estado[0] != bloco_5m:
        _bloco_5m_estado[symbol] = [bloco_5m, preco_f, 0.0, 0.0]
        return
    _, preco_ini, min_var, max_var = estado
    var_atual = (preco_f - preco_ini) / max(preco_ini, 1e-9)
    if var_atual < min_var:
        estado[2] = var_atual
    if var_atual > max_var:
        estado[3] = var_atual


def registrar_dna_watcher_5m(symbol, preco, ind, md, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    preco_f = float(preco or 0.0)
    if preco_f <= 0.0:
        return
    atualizar_bloco_5m_em_tempo_real(symbol, preco_f, now)
    bloco_5m = int(now // 300)
    estado = _bloco_5m_estado.get(symbol)
    if not estado:
        return
    bloco_ant, preco_ini, min_var_5m, max_var_5m = estado
    if bloco_5m == bloco_ant:
        return
    _bloco_5m_estado[symbol] = [bloco_5m, preco_f, 0.0, 0.0]
    if _ultimo_bloco_5m_dna.get(symbol) == bloco_ant:
        return
    _ultimo_bloco_5m_dna[symbol] = bloco_ant
    var_5m_pct = (preco_f - preco_ini) / max(preco_ini, 1e-9)
    var_1h_pct, _, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, preco_f, ind)
    atr_1h_pct = atr_pct
    try:
        conn = obter_db()
        row = conn.execute(
            "SELECT AVG(atr_pct) FROM dna_watchers_5m WHERE symbol = ? AND ts >= ?;",
            (symbol, now - 3600.0),
        ).fetchone()
        if row and row[0] is not None and float(row[0]) > 0.0:
            atr_1h_pct = float(row[0])
        atr_equiparado_pct = max(atr_pct, atr_1h_pct)
        md_d = md or {}
        conn.execute(
            """
            INSERT INTO dna_watchers_5m (
                symbol, ts, bloco_5m, preco_inicio, preco_fim, var_5m_pct,
                min_var_5m_pct, max_var_5m_pct, atr_pct, atr_1h_pct,
                atr_equiparado_pct, var_1h_pct, ob_top5, sweep
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                symbol,
                now,
                bloco_ant,
                preco_ini,
                preco_f,
                var_5m_pct,
                min_var_5m,
                max_var_5m,
                atr_pct,
                atr_1h_pct,
                atr_equiparado_pct,
                var_1h_pct,
                float(md_d.get("ob_pressao_top5", md_d.get("ob_pressao", 0.0))),
                float(md_d.get("sweep", 0.0)),
            ),
        )
        conn.commit()
    except Exception:
        stats["erros_db"] = int(stats.get("erros_db", 0)) + 1


def registrar_periodo_moeda(symbol, preco, ind, md, agora_ts=None):
    now = time.time() if agora_ts is None else agora_ts
    preco_f = float(preco or 0.0)
    if preco_f <= 0.0:
        return
    registrar_dna_watcher_5m(symbol, preco_f, ind, md, now)
    periodo_idx = int(now // 60)
    if _ultimo_minuto_registrado.get(symbol) == periodo_idx:
        return
    _ultimo_minuto_registrado[symbol] = periodo_idx
    preco_ant = float(_ultimo_preco_periodo.get(symbol, preco_f))
    _ultimo_preco_periodo[symbol] = preco_f
    var_periodo_pct = ((preco_f - preco_ant) / max(preco_ant, 1e-9)) if preco_ant > 0 else 0.0
    estado_ciclo = "POSICAO" if symbol in positions else "WATCHER"
    var_1h_pct, var_3h_pct, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, preco_f, ind)
    md_d, ind_d = md or {}, ind or {}
    ob_10n = float(md_d.get("ob_pressao", 0.0))
    try:
        conn = obter_db()
        conn.execute(
            """
            INSERT INTO periodos_moeda (
                symbol, ts, periodo_idx, estado_ciclo, preco, var_periodo_pct,
                var_1h_pct, var_3h_pct, atr_pct, ob_top5, ob_10n, sweep, adx, ema7, vwap
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                symbol,
                now,
                periodo_idx,
                estado_ciclo,
                preco_f,
                var_periodo_pct,
                var_1h_pct,
                var_3h_pct,
                atr_pct,
                float(md_d.get("ob_pressao_top5", ob_10n)),
                ob_10n,
                float(md_d.get("sweep", 0.0)),
                float(ind_d.get("adx", 0.0)),
                float(ind_d.get("ema7", preco_f)),
                float(md_d.get("vwap", preco_f)),
            ),
        )
        conn.commit()
    except Exception:
        stats["erros_db"] = int(stats.get("erros_db", 0)) + 1


def resumo_mercado_geral():
    tk_btc = ws_tickers_cache.get("BTC/USDT") or {}
    btc_pct = float(tk_btc.get("percentage") or 0.0)
    alts = [
        float((tk or {}).get("percentage") or 0.0)
        for sym, tk in list(ws_tickers_cache.items())
        if isinstance(sym, str) and sym.endswith("/USDT") and sym != "BTC/USDT" and isinstance(tk, dict)
    ]
    media_alts = float(np.mean(alts)) if alts else 0.0
    em_queda_alts = (sum(1 for p in alts if p < 0.0) / len(alts) * 100.0) if alts else 0.0
    if btc_pct <= -2.0 or media_alts <= -1.5:
        recomendacao = "AGUARDAR / ADIAR +24h (mercado pressionado/em queda)"
    elif btc_pct >= 0.5 and media_alts >= 0.5:
        recomendacao = "FAVORÁVEL PARA RETOMAR (BTC e altcoins recuperando)"
    else:
        recomendacao = "CAUTELA / MEIO TERMO (você pode retomar ou adiar +24h)"
    return {
        "btc_pct": btc_pct,
        "media_alts": media_alts,
        "em_queda_alts": em_queda_alts,
        "recomendacao": recomendacao,
    }


def calcular_lockdown_e_expulsao_3d(symbol, pnl_usd, var_pct):
    now = time.time()
    corte_3d = now - JANELA_HISTORICO_3D_SEG
    perdas_3d = 0
    piores_perdas_pct = []
    prejuizo_acumulado_3d = 0.0
    try:
        conn = obter_db()
        rows = conn.execute(
            "SELECT pnl_usd, pnl_pct FROM trades_moeda WHERE symbol = ? AND ts >= ? AND pnl_usd < 0 ORDER BY ts DESC LIMIT 12;",
            (symbol, corte_3d),
        ).fetchall()
        for pnl_u, pnl_p in rows:
            perdas_3d += 1
            prejuizo_acumulado_3d += abs(float(pnl_u or 0.0))
            piores_perdas_pct.append(abs(min(0.0, float(pnl_p or 0.0))))
    except Exception:
        stats["erros_db"] = int(stats.get("erros_db", 0)) + 1
    perda_atual_pct = abs(min(0.0, float(var_pct)))
    perda_atual_usd = abs(min(0.0, float(pnl_usd)))
    maior_perda_pct = max([perda_atual_pct, *piores_perdas_pct]) if (perda_atual_pct > 0 or piores_perdas_pct) else 0.0
    expulsa_3d = (
        perdas_3d >= 3
        or (perdas_3d >= 2 and (prejuizo_acumulado_3d >= 25.0 or maior_perda_pct >= 0.022))
        or perda_atual_usd >= 20.0
    )
    if expulsa_3d:
        return JANELA_HISTORICO_3D_SEG, "EXPULSA_3D"
    if pnl_usd > 0:
        return 900.0, "LUCRO_LOCK"
    return 900.0, "SL_LOCK"


def reanalisar_e_registrar_trade(symbol, pos, bid_saida, pnl_usd, motivo):
    now = time.time()
    entry = float(pos["entry"])
    var_pct = (float(bid_saida) - entry) / max(entry, 1e-9)
    pico_pct = float(pos.get("pico_pct", 0.0))
    rapido_stop = 1 if ("STOP_LOSS" in motivo and var_pct <= -0.012) else 0
    ia_modo_pos = str(pos.get("ia_modo_entrada", ia_modo_atual()) or "SOMBRA")
    ia_prob_pos = float(pos.get("ia_prob_entrada", 0.5) or 0.5)
    try:
        conn = obter_db()
        conn.execute(
            """
            INSERT INTO trades_moeda (
                symbol, ts, tier, entry, exit_price, valor_usd, pnl_usd, pnl_pct,
                pico_pct, sl_usado_pct, trail_ativacao_pct, trail_recuo_pct,
                motivo_saida, rapido_stop, ia_modo, ia_prob_entrada
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                symbol,
                now,
                str(pos.get("perfil", "PADRAO")),
                entry,
                float(bid_saida),
                float(pos.get("valor_usd", VALOR_TRADE_FIXO_USD)),
                float(pnl_usd),
                float(var_pct),
                pico_pct,
                float(pos.get("sl_pct", SL_MAX_PCT)),
                TRAILING_ATIVACAO_FIXA,
                float(pos.get("recuo_trailing_pct", TRAILING_RECUO_BASE)),
                motivo,
                rapido_stop,
                ia_modo_pos,
                ia_prob_pos,
            ),
        )
        conn.commit()
    except Exception:
        stats["erros_db"] = int(stats.get("erros_db", 0)) + 1
    dur_cd, tipo_cd = calcular_lockdown_e_expulsao_3d(symbol, pnl_usd, var_pct)
    return {"lockdown_seg": dur_cd, "tipo_cd": tipo_cd}


def criar_exchange():
    params = {"enableRateLimit": False, "options": {"defaultType": "spot", "watchOrderBookLimit": BOOK_DEPTH_WS}}
    if BINANCE_API_KEY:
        params["apiKey"] = BINANCE_API_KEY
    if BINANCE_API_SECRET:
        params["secret"] = BINANCE_API_SECRET
    exchange = ccxt.binance(params)
    try:
        exchange.set_sandbox_mode(False)
    except Exception:
        pass
    return exchange


def encerrar_watcher(symbol):
    task = active_workers.pop(symbol, None)
    if task and not task.done():
        task.cancel()
    for d in (
        market_data,
        price_history,
        indicators_cache,
        _timing_estado,
        _ultimo_minuto_registrado,
        _ultimo_preco_periodo,
        _ultimo_bloco_5m_dna,
        _bloco_5m_estado,
    ):
        d.pop(symbol, None)


def moeda_em_cooldown(symbol, agora=None):
    info = cooldowns.get(symbol)
    if not info:
        return False
    now = time.time() if agora is None else agora
    if now < float(info.get("ate", 0.0)):
        return True
    cooldowns.pop(symbol, None)
    return False


def registrar_cooldown_venda(symbol, duracao_seg, tipo_cd):
    agora = time.time()
    cooldowns[symbol] = {"ate": agora + float(duracao_seg), "duracao": float(duracao_seg), "motivo": tipo_cd}


def calcular_pressao_book_10_niveis(bids, asks):
    niveis = min(len(PESOS_NIVEIS_BOOK_10), max(1, BOOK_DEPTH_WS))
    pesos = np.asarray(PESOS_NIVEIS_BOOK_10[:niveis], dtype=float)
    imb_niveis = []
    vol_bids_n = vol_asks_n = 0.0
    for i in range(niveis):
        vb = float(bids[i][1] or 0.0) if i < len(bids) else 0.0
        va = float(asks[i][1] or 0.0) if i < len(asks) else 0.0
        vol_bids_n += vb
        vol_asks_n += va
        total_nivel = vb + va
        imb_niveis.append(((vb - va) / total_nivel) if total_nivel > 0 else 0.0)
    imb_arr = np.asarray(imb_niveis, dtype=float)
    top_n = min(5, niveis)
    imb_top5 = float(np.sum(pesos[:top_n] * imb_arr[:top_n]) / max(float(np.sum(pesos[:top_n])), 1e-9))
    if niveis > 5:
        imb_6_10 = float(np.sum(pesos[5:] * imb_arr[5:]) / max(float(np.sum(pesos[5:])), 1e-9))
        pressao_ponderada = (BOOK_PESO_TOP5 * imb_top5) + (BOOK_PESO_6_A_10 * imb_6_10)
    else:
        pressao_ponderada = imb_top5
    bids_top5 = sum(float(bids[i][1] or 0.0) for i in range(min(5, len(bids))))
    asks_top5 = sum(float(asks[i][1] or 0.0) for i in range(min(5, len(asks))))
    ob_pressao_top5 = float(np.clip((bids_top5 - asks_top5) / (bids_top5 + asks_top5 + 1e-9), -1.0, 1.0))
    return float(np.clip(pressao_ponderada, -1.0, 1.0)), ob_pressao_top5, vol_bids_n, vol_asks_n, niveis


def obter_vwap_atual(md, hist):
    vol_sum, pv_sum = float((md or {}).get("vol_sum", 0.0)), float((md or {}).get("pv_sum", 0.0))
    if vol_sum > 0.0 and pv_sum > 0.0:
        vwap = pv_sum / vol_sum
        md["vwap"] = vwap
        return vwap
    closes = (hist or {}).get("close") or []
    return float(np.mean(closes[-JANELA_HISTORICO_RAM:])) if closes else 0.0


def obter_preco_venda_seguro(symbol, pos, agora_mono):
    hist = price_history.get(symbol) or {}
    closes = hist.get("close") or []
    ultimo_tick = float((pos or {}).get("ultimo_tick_mono", 0.0) or 0.0)
    if closes and (ultimo_tick <= 0.0 or (agora_mono - ultimo_tick) <= STALE_TICK_SEG):
        preco = float(closes[-1])
        if preco > 0.0:
            return preco, "WS_BOOK", max(0.0, agora_mono - ultimo_tick)
    tk = ws_tickers_cache.get(symbol) or {}
    preco_tk = float(tk.get("last") or tk.get("close") or tk.get("bid") or 0.0)
    if preco_tk > 0.0:
        return preco_tk, "TICKER_FALLBACK", max(0.0, agora_mono - ultimo_tick)
    if closes and float(closes[-1]) > 0.0:
        return float(closes[-1]), "WS_STALE", max(0.0, agora_mono - ultimo_tick)
    return float((pos or {}).get("entry", 0.0)), "ENTRY_FALLBACK", max(0.0, agora_mono - ultimo_tick)


def capital_em_uso():
    return sum(float((p or {}).get("valor_usd", 0.0)) for p in positions.values())


def saldo_disponivel_composto():
    return max(0.0, float(stats.get("banca", BANCA_INICIAL) or 0.0) - capital_em_uso())


def calcular_pnl_nao_realizado(agora_mono=None):
    now_m = time.monotonic() if agora_mono is None else agora_mono
    pnl_aberto = 0.0
    for sym, pos in list(positions.items()):
        if not pos:
            continue
        bid, _, _ = obter_preco_venda_seguro(sym, pos, now_m)
        entry = float(pos.get("entry", 0.0) or 0.0)
        if bid > 0 and entry > 0:
            pnl_aberto += calcular_pnl_liquido_binance(pos.get("valor_usd", 0.0), entry, bid)
    return pnl_aberto


async def _enviar_pergunta_retorno_24h(agora_ts):
    merc = resumo_mercado_geral()
    n_perg = int(stats.get("perguntas_retorno_enviadas", 0)) + 1
    stats["perguntas_retorno_enviadas"] = n_perg
    teclado = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ Sim, retornar", callback_data="retornar_sim"),
                InlineKeyboardButton("⏳ Não, +24h parado", callback_data="retornar_nao"),
            ]
        ]
    )
    msg = (
        f"⏰ <b>PAUSA DE 24H CONCLUÍDA (Dia {n_perg}/{MAX_PERGUNTAS_RETORNO_DIAS})</b>\n"
        f"💼 Banca: ${stats['banca']:,.2f} | Patrimônio: ${stats['patrimonio_atual']:,.2f}\n"
        f"📉 BTC 24h: <b>{merc['btc_pct']:+.2f}%</b> | Alts média: <b>{merc['media_alts']:+.2f}%</b> "
        f"({merc['em_queda_alts']:.0f}% em queda)\n"
        f"💡 Recomendação: <b>{merc['recomendacao']}</b>\n\n"
        f"Posso voltar a abrir novas compras? Use os botões ou <code>/retornar</code> / <code>/adiar</code>."
    )
    stats["ultima_pergunta_retorno_ts"] = agora_ts
    await enviar_alerta_telegram(msg, reply_markup=teclado)


async def atualizar_e_verificar_trava_global(agora_mono=None, agora_ts=None):
    now_ts = time.time() if agora_ts is None else agora_ts
    patrimonio = max(0.0, float(stats.get("banca", BANCA_INICIAL) or 0.0) + calcular_pnl_nao_realizado(agora_mono))
    stats["patrimonio_atual"] = patrimonio

    if not stats.get("pausa_compras_24h") and not stats.get("operacoes_finalizadas_7d"):
        pico_ref = max(float(stats.get("pico_global_referencia", BANCA_INICIAL) or BANCA_INICIAL), patrimonio, 1e-9)
        stats["pico_global_referencia"] = pico_ref
    else:
        pico_ref = max(float(stats.get("pico_global_referencia", BANCA_INICIAL) or BANCA_INICIAL), 1e-9)

    stats["pico_patrimonio"] = max(float(stats.get("pico_patrimonio", BANCA_INICIAL) or BANCA_INICIAL), patrimonio)
    stats["pico_dia"] = max(float(stats.get("pico_dia", BANCA_INICIAL) or BANCA_INICIAL), patrimonio)
    stats["drawdown_atual_pct"] = max(0.0, (pico_ref - patrimonio) / pico_ref)
    queda_global_pct = max(0.0, (pico_ref - patrimonio) / pico_ref)

    if (
        not stats.get("pausa_compras_24h")
        and not stats.get("operacoes_finalizadas_7d")
        and queda_global_pct >= PERDA_GLOBAL_MAX_PCT
    ):
        stats["pausa_compras_24h"] = True
        stats["trava_ativa"] = True
        stats["aguardando_confirmacao_retorno"] = False
        stats["perguntas_retorno_enviadas"] = 0
        stats["pausa_ate_ts"] = now_ts + PAUSA_GLOBAL_24H_SEG
        perda_usd = pico_ref - patrimonio
        motivo = (
            f"TRAVA GLOBAL {PERDA_GLOBAL_MAX_PCT*100:.0f}% ATIVADA! "
            f"Queda de {queda_global_pct*100:.2f}% (-${perda_usd:.2f}). "
            f"Posições abertas seguem até o fim; novas compras pausadas por 24h."
        )
        stats["motivo_trava"] = motivo
        stats["status"] = motivo
        salvar_estado(forcar=True)
        await enviar_alerta_telegram(
            f"🛑 <b>TRAVA GLOBAL DE {PERDA_GLOBAL_MAX_PCT*100:.0f}% ACIONADA</b>\n"
            f"📉 Queda global: <b>-{queda_global_pct*100:.2f}%</b> (-${perda_usd:.2f})\n"
            f"💼 Patrimônio: ${patrimonio:,.2f} (Pico ref.: ${pico_ref:,.2f})\n"
            f"📂 Carteiras abertas ({len(positions)}): continuam até SL/trailing.\n"
            f"⏸️ Novas compras bloqueadas por <b>24 horas</b> (até {MAX_PERGUNTAS_RETORNO_DIAS} perguntas diárias)."
        )

    if stats.get("pausa_compras_24h") and not stats.get("operacoes_finalizadas_7d"):
        if now_ts >= float(stats.get("pausa_ate_ts", 0.0) or 0.0):
            if int(stats.get("perguntas_retorno_enviadas", 0)) >= MAX_PERGUNTAS_RETORNO_DIAS:
                stats["operacoes_finalizadas_7d"] = True
                stats["pausa_compras_24h"] = False
                stats["aguardando_confirmacao_retorno"] = False
                stats["trava_ativa"] = True
                stats["motivo_trava"] = "OPERAÇÕES FINALIZADAS APÓS 7 DIAS SEM AUTORIZAÇÃO."
                stats["status"] = stats["motivo_trava"]
                salvar_estado(forcar=True)
                await enviar_alerta_telegram(
                    "🔒 <b>OPERAÇÕES FINALIZADAS</b>\n"
                    "Após <b>7 dias</b> de perguntas diárias sem autorização de retorno, "
                    "as operações foram encerradas. Envie <code>/start</code> ou <code>/retornar</code> para reativar."
                )
            else:
                stats["aguardando_confirmacao_retorno"] = True
                if (now_ts - float(stats.get("ultima_pergunta_retorno_ts", 0.0) or 0.0)) >= 3600.0:
                    await _enviar_pergunta_retorno_24h(now_ts)
                    salvar_estado(forcar=True)

    return bool(stats.get("pausa_compras_24h") or stats.get("operacoes_finalizadas_7d"))


def validar_sinal_entrada(symbol, md, ind, preco_atual, vwap_atual, tem_outras_opcoes=False):
    bypass_forte = _bypass_explosao_ativo(md, ind, symbol=symbol, preco_atual=preco_atual, vwap_atual=vwap_atual)
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    if spread_pct > MAX_SPREAD_ENTRADA_PCT:
        return False

    imb_atual = float(ind.get("imbalance", md.get("imbalance", 0.0)))
    if imb_atual <= IMBALANCE_MUITO_NEGATIVO:
        return False

    buy_v, sell_v = float(md.get("buy", 0.0)), float(md.get("sell", 0.0))
    vol_total = buy_v + sell_v
    cvd = buy_v - sell_v
    agressao_compra = (buy_v / vol_total) if vol_total > 0.0 else 0.5
    dist_vwap_pct = ((preco_atual - vwap_atual) / max(vwap_atual, 1e-9)) if vwap_atual > 0.0 else 0.0

    if bypass_forte:
        return bool(cvd > 0.0 and dist_vwap_pct <= VWAP_BYPASS_MAX_PCT)

    if tem_outras_opcoes and float(md.get("sweep", 0.0)) < SWEEP_THRESHOLD * 1.1:
        return False

    var_1h_pct, var_3h_pct, _ = estimar_volatilidade_1h_3h_e_atr(symbol, preco_atual, ind)
    if var_1h_pct < LATERAL_VAR_1H_MIN or var_3h_pct < LATERAL_VAR_3H_MIN:
        return False

    if not (cvd > 0.0 and agressao_compra >= AGRESSAO_COMPRA_MIN and dist_vwap_pct <= VWAP_DIST_MAX_PCT):
        return False

    sweep = float(md.get("sweep", 0.0))
    ob_pressao = float(md.get("ob_pressao", 0.0))
    ob_top5 = float(md.get("ob_pressao_top5", ob_pressao))
    adx, rsi, stoch = float(ind.get("adx", 0.0)), float(ind.get("rsi", 50.0)), float(ind.get("stoch", 50.0))
    stoch_rsi_k = float(ind.get("stoch_rsi_k", 50.0))
    stoch_rsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    p_di, m_di = float(ind.get("p_di", 0.0)), float(ind.get("m_di", 0.0))
    ema7, ema21 = float(ind.get("ema7", preco_atual)), float(ind.get("ema21", preco_atual))
    ema7_ok = (
        ema7 > 0.0
        and preco_atual >= ema7
        and bool(ind.get("ema7_inclinada", False))
        and float(ind.get("ema7_slope_pct", 0.0)) >= EMA7_SLOPE_MIN_PCT
    )
    ema21_ok = ema21 <= 0.0 or (
        preco_atual >= ema21
        and bool(ind.get("ema21_inclinada", False))
        and float(ind.get("ema21_slope_pct", 0.0)) >= EMA21_SLOPE_MIN_PCT
    )
    vwap_ok = vwap_atual <= 0.0 or preco_atual >= vwap_atual
    rsi_ok = rsi > 55.0 and (stoch_rsi_diag != "EXAUSTAO_REATIVA" or stoch_rsi_k < 92.0)

    imb_faixa_acompanhada = (IMBALANCE_FAIXA_MIN <= imb_atual < IMBALANCE_OURO_MIN) and (vwap_ok and ema7_ok and rsi_ok)
    if not (imb_faixa_acompanhada or imb_atual >= IMBALANCE_OURO_MIN):
        return False

    adx_di_ok = adx >= ADX_MINIMO and (p_di - m_di) >= DI_SPREAD_MIN_NORMAL
    return bool(
        vwap_ok
        and ema7_ok
        and ema21_ok
        and adx_di_ok
        and sweep >= SWEEP_THRESHOLD
        and rsi_ok
        and stoch < 80.0
        and ob_top5 >= OB_PRESSAO_ALTA_MIN * 0.85
        and ob_pressao >= OB_PRESSAO_ALTA_MIN * 0.5
    )


def wilder_smoothing(data, period):
    data = np.asarray(data, dtype=float)
    if len(data) < period:
        return np.array([float(np.mean(data))] if len(data) else [0.0])
    result = np.zeros_like(data)
    result[period - 1] = np.mean(data[:period])
    alpha = 1.0 / period
    inv_alpha = 1.0 - alpha
    for i in range(period, len(data)):
        result[i] = result[i - 1] * inv_alpha + data[i] * alpha
    return result[period - 1 :]


def calcular_ema(data, period=7):
    arr = np.asarray(data, dtype=float)
    if len(arr) == 0:
        return 0.0
    if len(arr) < period:
        return float(np.mean(arr))
    alpha = 2.0 / (period + 1.0)
    ema = float(arr[0])
    for val in arr[1:]:
        ema = alpha * float(val) + (1.0 - alpha) * ema
    return float(ema)


def get_indicators(d, md=None, symbol=None):
    close = np.asarray(d["close"], dtype=float)
    high = np.asarray(d["high"], dtype=float)
    low = np.asarray(d["low"], dtype=float)
    if len(close) < 12:
        return None
    periodo_ef = min(14, max(5, len(close) - 1))
    delta = np.diff(close)
    avg_gain = wilder_smoothing(np.where(delta > 0, delta, 0.0), periodo_ef)[-1]
    avg_loss = wilder_smoothing(np.where(delta < 0, -delta, 0.0), periodo_ef)[-1]
    rsi = 100.0 - (100.0 / (1.0 + (avg_gain / (avg_loss + 1e-9))))
    tr = np.maximum(high[1:] - low[1:], np.maximum(np.abs(high[1:] - close[:-1]), np.abs(low[1:] - close[:-1])))
    plus_dm = np.where((high[1:] - high[:-1]) > (low[:-1] - low[1:]), np.maximum(high[1:] - high[:-1], 0.0), 0.0)
    minus_dm = np.where((low[:-1] - low[1:]) > (high[1:] - high[:-1]), np.maximum(low[:-1] - low[1:], 0.0), 0.0)
    atr_s = wilder_smoothing(tr, periodo_ef)
    p_dm_s = wilder_smoothing(plus_dm, periodo_ef)
    m_dm_s = wilder_smoothing(minus_dm, periodo_ef)
    n = min(len(atr_s), len(p_dm_s), len(m_dm_s))
    atr_s, p_dm_s, m_dm_s = atr_s[-n:], p_dm_s[-n:], m_dm_s[-n:]
    p_di_s = 100.0 * (p_dm_s / (atr_s + 1e-9))
    m_di_s = 100.0 * (m_dm_s / (atr_s + 1e-9))
    adx_s = wilder_smoothing(100.0 * np.abs(p_di_s - m_di_s) / (p_di_s + m_di_s + 1e-9), periodo_ef)
    low_min, high_max = np.min(close[-periodo_ef:]), np.max(close[-periodo_ef:])
    stoch = ((close[-1] - low_min) / (high_max - low_min + 1e-9)) * 100.0

    ema7_atual = float(calcular_ema(close, 7))
    ema21_atual = float(calcular_ema(close, 21))

    ema7_hist = d.get("ema7")
    ema7_ant = (
        float(ema7_hist[-EMA7_SLOPE_LOOKBACK])
        if (isinstance(ema7_hist, list) and len(ema7_hist) >= EMA7_SLOPE_LOOKBACK)
        else (float(calcular_ema(close[:-EMA7_SLOPE_LOOKBACK], 7)) if len(close) > EMA7_SLOPE_LOOKBACK else ema7_atual)
    )
    ema7_slope_pct = (ema7_atual - ema7_ant) / max(abs(ema7_ant), 1e-9)

    ema21_hist = d.get("ema21")
    ema21_ant = (
        float(ema21_hist[-EMA21_SLOPE_LOOKBACK])
        if (isinstance(ema21_hist, list) and len(ema21_hist) >= EMA21_SLOPE_LOOKBACK)
        else (float(calcular_ema(close[:-EMA21_SLOPE_LOOKBACK], 21)) if len(close) > EMA21_SLOPE_LOOKBACK else ema21_atual)
    )
    ema21_slope_pct = (ema21_atual - ema21_ant) / max(abs(ema21_ant), 1e-9)

    bb_media, bb_upper, bb_lower, bb_largura_pct, bb_acima_sup = calcular_bollinger(close, float(close[-1]))

    md_d = md or {}
    buy_v, sell_v = float(md_d.get("buy", 0.0)), float(md_d.get("sell", 0.0))
    fluxo_imb = (buy_v - sell_v) / (buy_v + sell_v + 1e-9)
    book_imb = float(md_d.get("ob_pressao", md_d.get("ob_pressao_top5", 0.0)))
    imbalance = float(np.clip(0.6 * book_imb + 0.4 * fluxo_imb, -1.0, 1.0))

    if symbol:
        registrar_rsi_historico(symbol, float(rsi))
    stoch_rsi_k, stoch_rsi_d, stoch_rsi_delta, stoch_rsi_diag = calcular_stoch_rsi_reativo(symbol or "", float(rsi))

    return {
        "rsi": float(rsi),
        "stoch_rsi_k": float(stoch_rsi_k),
        "stoch_rsi_d": float(stoch_rsi_d),
        "stoch_rsi_delta": float(stoch_rsi_delta),
        "stoch_rsi_diag": stoch_rsi_diag,
        "adx": float(adx_s[-1]),
        "p_di": float(p_di_s[-1]),
        "m_di": float(m_di_s[-1]),
        "stoch": float(stoch),
        "atr": float(atr_s[-1]),
        "ema7": ema7_atual,
        "ema21": ema21_atual,
        "ema7_slope_pct": float(ema7_slope_pct),
        "ema7_inclinada": ema7_slope_pct >= EMA7_SLOPE_MIN_PCT,
        "ema21_slope_pct": float(ema21_slope_pct),
        "ema21_inclinada": ema21_slope_pct >= EMA21_SLOPE_MIN_PCT,
        "bb_media": bb_media,
        "bb_upper": bb_upper,
        "bb_lower": bb_lower,
        "bb_largura_pct": bb_largura_pct,
        "bb_acima_sup": bb_acima_sup,
        "imbalance": imbalance,
        "taxa_trade_pct": TAXA_BINANCE_COMPRA,
        "taxa_trade_roundtrip_pct": TAXA_BINANCE_TOTAL,
    }


async def worker_indicadores(symbol):
    while True:
        hist = price_history.get(symbol)
        if hist and len(hist.get("close") or []) >= 12:
            md = market_data.get(symbol)
            ind = get_indicators(hist, md, symbol=symbol)
            if ind:
                indicators_cache[symbol] = ind
                registrar_imbalance_historico(symbol, ind["imbalance"])
                for k, val in (("ema7", ind["ema7"]), ("ema21", ind["ema21"])):
                    lst = hist.setdefault(k, [])
                    lst.append(val)
                    if len(lst) > JANELA_HISTORICO_RAM:
                        lst.pop(0)
        await asyncio.sleep(SLEEP_INDICADORES_SEG)


async def _stream_trades(exchange, symbol):
    if not hasattr(exchange, "watch_trades"):
        return
    while True:
        try:
            trades = await exchange.watch_trades(symbol)
            md = market_data.get(symbol)
            if not md or not isinstance(trades, list):
                continue
            for t in trades:
                preco, qtd = float((t or {}).get("price") or 0.0), float((t or {}).get("amount") or 0.0)
                md["pv_sum"] = md["pv_sum"] * VWAP_DECAIMENTO + preco * qtd
                md["vol_sum"] = md["vol_sum"] * VWAP_DECAIMENTO + qtd
                if md["vol_sum"] > 0:
                    md["vwap"] = md["pv_sum"] / md["vol_sum"]
                md["sweep"] *= SWEEP_DECAIMENTO
                md["buy"] *= IMBALANCE_DECAIMENTO
                md["sell"] *= IMBALANCE_DECAIMENTO
                if (t or {}).get("side") == "buy":
                    md["buy"] += qtd
                    md["sweep"] += qtd
                else:
                    md["sell"] += qtd
                    md["sweep"] = max(0.0, md["sweep"] - qtd * 0.5)
                fluxo_imb = (md["buy"] - md["sell"]) / (md["buy"] + md["sell"] + 1e-9)
                book_imb = float(md.get("ob_pressao", md.get("ob_pressao_top5", 0.0)))
                md["imbalance"] = float(np.clip(0.6 * book_imb + 0.4 * fluxo_imb, -1.0, 1.0))
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[WS trades {symbol}] {type(e).__name__}: {e}", flush=True)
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
            spread_pct = ((ask - bid) / max(bid, 1e-9)) if ask > bid else 0.0
            atualizar_bloco_5m_em_tempo_real(symbol, bid)
            ob_pressao, ob_pressao_top5, vol_bids_n, vol_asks_n, niveis_lidos = calcular_pressao_book_10_niveis(bids, asks)
            md = market_data.get(symbol)
            if md is not None:
                prev_pressao = float(md.get("ob_pressao", ob_pressao))
                prev_top5 = float(md.get("ob_pressao_top5", ob_pressao_top5))
                md["ob_vol_bids"], md["ob_vol_asks"] = vol_bids_n, vol_asks_n
                md["ob_pressao"] = float(
                    np.clip(
                        (BOOK_BALANCE_DECAIMENTO * prev_pressao) + ((1.0 - BOOK_BALANCE_DECAIMENTO) * ob_pressao),
                        -1.0,
                        1.0,
                    )
                )
                md["ob_pressao_top5"] = float(
                    np.clip(
                        (BOOK_BALANCE_DECAIMENTO * prev_top5) + ((1.0 - BOOK_BALANCE_DECAIMENTO) * ob_pressao_top5),
                        -1.0,
                        1.0,
                    )
                )
                md["book_niveis"] = niveis_lidos
                md["spread_pct"] = spread_pct
                md["ultimo_tick_mono"] = agora_mono
                diag_book = analisar_incerteza_book(symbol, md, bids=bids, asks=asks)
                md["book_incerteza"] = diag_book["incerteza"]
                md["book_alertas"] = diag_book["motivos"]
                fluxo_imb = (md["buy"] - md["sell"]) / (md["buy"] + md["sell"] + 1e-9)
                md["imbalance"] = float(np.clip(0.6 * md["ob_pressao"] + 0.4 * fluxo_imb, -1.0, 1.0))
                registrar_imbalance_historico(symbol, md["imbalance"])
            pos = positions.get(symbol)
            if pos is not None:
                pos["ultimo_tick_mono"] = agora_mono
            d = price_history.get(symbol)
            if d is None:
                continue
            d["close"].append(bid)
            d["high"].append(bid * 1.0005)
            d["low"].append(bid * 0.9995)
            if len(d["close"]) > JANELA_HISTORICO_RAM:
                for k in ("high", "low", "close"):
                    d[k].pop(0)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[WS book {symbol}] {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(1.5)


async def start_watcher(exchange, symbol):
    market_data[symbol] = {
        "symbol": symbol,
        "pv_sum": 0.0,
        "vol_sum": 0.0,
        "vwap": 0.0,
        "vwap_seeded": False,
        "buy": 0.0,
        "sell": 0.0,
        "sweep": 0.0,
        "imbalance": 0.0,
        "ob_vol_bids": 0.0,
        "ob_vol_asks": 0.0,
        "ob_pressao": 0.0,
        "ob_pressao_top5": 0.0,
        "book_niveis": BOOK_DEPTH_WS,
        "book_incerteza": 0.0,
        "book_alertas": [],
        "spread_pct": 0.0,
        "ultimo_tick_mono": time.monotonic(),
    }
    price_history[symbol] = {"high": [], "low": [], "close": [], "ema7": [], "ema21": []}
    asyncio.create_task(semear_vwap_binance(exchange, symbol))
    tasks = [
        asyncio.create_task(worker_indicadores(symbol)),
        asyncio.create_task(_stream_trades(exchange, symbol)),
        asyncio.create_task(_stream_orderbook(exchange, symbol)),
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()


def _filtrar_tickers_usdt(tickers):
    if not isinstance(tickers, dict):
        return {}
    return {
        s: tk
        for s, tk in tickers.items()
        if isinstance(s, str) and s.endswith("/USDT") and isinstance(tk, dict)
    }


async def stream_tickers_ws(exchange):
    global ws_tickers_cache
    while True:
        try:
            if CCXT_PRO_DISPONIVEL and hasattr(exchange, "watch_tickers"):
                tickers = await exchange.watch_tickers()
                filtrados = _filtrar_tickers_usdt(tickers)
                if filtrados:
                    ws_tickers_cache.update(filtrados)
                    stats["ts_ultimo_tickers"] = time.time()
                continue
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        try:
            tickers = await asyncio.wait_for(exchange.fetch_tickers(), timeout=15.0)
            filtrados = _filtrar_tickers_usdt(tickers)
            if filtrados:
                ws_tickers_cache.update(filtrados)
                stats["ts_ultimo_tickers"] = time.time()
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[TICKERS] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(4.0)


def _calcular_recuo_trailing_adaptativo(pico_pct, fator_ia=1.0):
    if pico_pct <= 0.0040:
        base = 0.0005
    elif pico_pct <= 0.0050:
        base = 0.0010
    elif pico_pct <= 0.0100:
        base = 0.0015
    elif pico_pct <= 0.0200:
        base = 0.0020
    else:
        base = 0.0025
    return float(np.clip(base * float(fator_ia or 1.0), 0.0003, 0.0030))


def _snapshot_fluxo_tick(symbol, bid, pos):
    md = market_data.get(symbol) or {}
    ind = indicators_cache.get(symbol) or {}
    buy_v = float(md.get("buy", 0.0))
    sell_v = float(md.get("sell", 0.0))
    cvd = buy_v - sell_v
    imb = float(ind.get("imbalance", md.get("imbalance", 0.0)))
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    sweep = float(md.get("sweep", 0.0))
    prev_bid = float(pos.get("ultimo_bid_eval", bid) or bid)
    delta_bid = bid - prev_bid
    pos["ultimo_bid_eval"] = bid
    queda_forte = (
        imb <= FLUXO_QUEDA_IMB_MAX
        and ob_top5 <= FLUXO_QUEDA_OB_MAX
        and cvd <= 0.0
        and delta_bid <= 0.0
    )
    forca_alta = (
        imb >= FLUXO_FORCA_IMB_MIN
        and ob_top5 >= FLUXO_FORCA_OB_MIN
        and cvd > 0.0
        and delta_bid >= 0.0
    )
    return {
        "queda_forte": queda_forte,
        "forca_alta": forca_alta,
        "imb": imb,
        "ob_top5": ob_top5,
        "cvd": cvd,
        "sweep": sweep,
    }


def _reavaliar_2_ticks(symbol, bid, pos, chave_estado, modo_alvo):
    snap = _snapshot_fluxo_tick(symbol, bid, pos)
    pend = pos.get(chave_estado)
    if not isinstance(pend, dict):
        pos[chave_estado] = {"tick1_queda": snap["queda_forte"], "tick1_forca": snap["forca_alta"], "ts": time.monotonic()}
        return "AGUARDANDO_TICK2"

    t1_queda = bool(pend.get("tick1_queda", False))
    t1_forca = bool(pend.get("tick1_forca", False))
    pos.pop(chave_estado, None)

    if modo_alvo == "QUEDA":
        if t1_queda and snap["queda_forte"]:
            return "CONFIRMADO_QUEDA"
        if t1_forca or snap["forca_alta"]:
            return "CONFIRMADO_FORCA"
        return "INCERTO"

    if t1_forca and snap["forca_alta"]:
        return "CONFIRMADO_FORCA"
    if t1_queda or snap["queda_forte"]:
        return "CONFIRMADO_QUEDA"
    return "INCERTO"


async def _executar_saida_parcial_queda(symbol, pos, bid, origem_preco, idx_gatilho, gatilho_pct, frac_venda, agora_ts):
    async with _venda_lock:
        if symbol not in positions:
            return False
        parciais_feitas = set(pos.get("parciais_sl_feitas") or [])
        if idx_gatilho in parciais_feitas:
            return False
        valor_restante = float(pos.get("valor_usd", 0.0) or 0.0)
        if valor_restante <= 0.0:
            return False
        valor_venda = valor_restante * float(frac_venda)
        if valor_venda <= 0.0:
            return False
        entry = float(pos.get("entry", 0.0) or 0.0)
        pnl_parte = calcular_pnl_liquido_binance(valor_venda, entry, bid)
        novo_restante = max(0.0, valor_restante - valor_venda)
        pos["valor_usd"] = novo_restante
        pos["amount"] = novo_restante / max(bid, 1e-9)
        parciais_feitas.add(idx_gatilho)
        pos["parciais_sl_feitas"] = sorted(parciais_feitas)

        stats["banca"] = max(0.0, float(stats.get("banca", BANCA_INICIAL) or 0.0) + pnl_parte)
        stats["lucro_liq"] = float(stats.get("lucro_liq", 0.0) or 0.0) + pnl_parte
        if pnl_parte < 0:
            stats["loss"] += 1
        motivo_parcial = f"PARCIAL_SL_{idx_gatilho + 1}_-{gatilho_pct*100:.1f}%"
        reanalisar_e_registrar_trade(symbol, {**pos, "valor_usd": valor_venda}, bid, pnl_parte, motivo_parcial)
        ia_aprender_no_fechamento(symbol, pos, pnl_parte, motivo=motivo_parcial, eh_parcial=True)
        stats["ultima_venda"] = (
            f"{symbol} ({motivo_parcial} {frac_venda*100:.0f}%) "
            f"${pnl_parte:+.2f} @ {formatar_preco(bid)} [{origem_preco}]"
        )
        stats["ts_ultima_venda"] = agora_ts
        stats["status"] = (
            f"[SIM] Parcial {symbol} ({motivo_parcial}) ${pnl_parte:+.2f} "
            f"| rest=${novo_restante:.2f}"
        )
        salvar_estado(forcar=True)
        return novo_restante < 1.0


async def avaliar_e_atualizar_posicao(symbol, bid, pos, agora_mono, agora_ts=None):
    now_ts = time.time() if agora_ts is None else agora_ts
    entry = float(pos["entry"])
    var_pct = (bid - entry) / max(entry, 1e-9)
    pico_pct = max(float(pos.get("pico_pct", 0.0)), var_pct)
    pos["pico_pct"] = pico_pct
    tempo_aberta = max(0.0, agora_mono - float(pos.get("ts_compra_mono", agora_mono)))

    dec_ia_trail = ia_avaliar_trailing_e_protecao(symbol, pos, bid)

    # 1) Trailing stop (ativação em 0.40%)
    if pico_pct >= TRAILING_ATIVACAO_FIXA:
        pos["trailing_ativo"] = True
        recuo_atual = _calcular_recuo_trailing_adaptativo(pico_pct, fator_ia=dec_ia_trail["fator_recuo"])
        pos["recuo_trailing_pct"] = recuo_atual
        preco_trailing = entry * (1.0 + (pico_pct - recuo_atual))
        if preco_trailing > float(pos.get("sl", 0.0)):
            pos["sl"] = preco_trailing
            pos["sl_pct_efetivo"] = (preco_trailing - entry) / entry

    # 2) Saída parcial em stops mais largos (dentro do teto de -3.0%)
    sl_inicial_pct = float(pos.get("sl_base_pct", pos.get("sl_pct", SL_MAX_PCT)))
    if (not pos.get("trailing_ativo")) and sl_inicial_pct >= PARCIAL_STOP_LARGO_GATILHO_SL_PCT and var_pct < 0.0:
        parciais_feitas = set(pos.get("parciais_sl_feitas") or [])
        for idx, (gatilho_pct, frac_venda) in enumerate(PARCIAL_GATILHOS_QUEDA):
            if idx in parciais_feitas:
                continue
            if abs(var_pct) >= gatilho_pct:
                veredito_queda = _reavaliar_2_ticks(symbol, bid, pos, f"parcial_sl_{idx}", "QUEDA")
                if veredito_queda == "CONFIRMADO_QUEDA":
                    origem_preco = str(pos.get("origem_preco", "WS_BOOK"))
                    zerou = await _executar_saida_parcial_queda(
                        symbol, pos, bid, origem_preco, idx, gatilho_pct, frac_venda, now_ts
                    )
                    if zerou:
                        return True, 0.0, "PARCIAL_ZEROU"
                break

    # 3) Janela 10m e reavaliações de 5m: se estiver acima das taxas, vende na reversão
    ultimo_check_tp = float(pos.get("tp_tempo_ultimo_check_mono", 0.0) or 0.0)
    ciclo_tp = int(pos.get("tp_tempo_ultimo_ciclo", 0) or 0)
    pode_checar_tp = (
        (tempo_aberta >= TP_TEMPO_MIN_SEG and ciclo_tp == 0)
        or (ciclo_tp > 0 and (agora_mono - ultimo_check_tp) >= TP_TEMPO_REAVALIACAO_SEG)
    )
    if (not pos.get("trailing_ativo")) and pode_checar_tp:
        if var_pct < TAXA_BINANCE_TOTAL:
            pos["tp_tempo_ultimo_ciclo"] = max(1, ciclo_tp + 1)
            pos["tp_tempo_ultimo_check_mono"] = agora_mono
        else:
            veredito_tp = _reavaliar_2_ticks(symbol, bid, pos, "reav_tp_tick1", "FORCA")
            if veredito_tp != "AGUARDANDO_TICK2":
                ciclo_tp += 1
                pos["tp_tempo_ultimo_ciclo"] = ciclo_tp
                pos["tp_tempo_ultimo_check_mono"] = agora_mono
                min_equiv = 10 + (ciclo_tp - 1) * 5
                if veredito_tp == "CONFIRMADO_QUEDA":
                    pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
                    if pnl_usd > 0.0:
                        return True, pnl_usd, f"TP_TEMPO_{min_equiv}M_REVERSAO"

    # 4) Stop Loss / Trailing direto
    if bid <= float(pos.get("sl", 0.0)):
        pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
        if pos.get("trailing_ativo"):
            return True, pnl_usd, ("TRAILING" if pnl_usd > 0 else "TRAILING_TAXA")
        return True, pnl_usd, "STOP_LOSS"

    return False, 0.0, ""


async def executar_fechamento_posicao(symbol, pos, bid, origem_preco, pnl_usd, motivo, agora_ts):
    global _inicio_sem_posicao
    async with _venda_lock:
        if symbol not in positions:
            return False
        if motivo != "PARCIAL_ZEROU":
            if pnl_usd > 0:
                stats["win"] += 1
            else:
                stats["loss"] += 1
            stats["banca"] = max(0.0, float(stats.get("banca", BANCA_INICIAL) or 0.0) + pnl_usd)
            stats["lucro_liq"] = float(stats.get("lucro_liq", 0.0) or 0.0) + pnl_usd
            param = reanalisar_e_registrar_trade(symbol, pos, bid, pnl_usd, motivo)
            ia_aprender_no_fechamento(symbol, pos, pnl_usd, motivo=motivo, eh_parcial=False)
            registrar_cooldown_venda(symbol, param.get("lockdown_seg", 900.0), param.get("tipo_cd", "LOCK"))
            registrar_janela_recompra_24h(symbol, agora_ts)
            stats["ultima_venda"] = (
                f"{symbol} ({motivo}) ${pnl_usd:+.2f} @ {formatar_preco(bid)} [{origem_preco}]"
            )
            stats["ts_ultima_venda"] = agora_ts
        positions.pop(symbol, None)
        encerrar_watcher(symbol)
        if not positions:
            _inicio_sem_posicao = time.monotonic()
        stats["status"] = (
            f"[SIM] Vendeu {symbol} ({motivo}) ${pnl_usd:+.2f} "
            f"| ent={formatar_preco(pos['entry'])} sai={formatar_preco(bid)} "
            f"pico={float(pos.get('pico_pct', 0.0))*100:+.2f}%"
        )
        salvar_estado(forcar=True)
        return True


async def varrer_saidas_posicoes(agora_mono, agora_ts, via_watchdog=False):
    for symbol in list(positions.keys()):
        pos = positions.get(symbol)
        if not pos:
            continue
        bid, origem_preco, stale_s = obter_preco_venda_seguro(symbol, pos, agora_mono)
        pos["origem_preco"] = origem_preco
        pos["stale_s"] = round(stale_s, 1)
        if not bid or bid <= 0:
            continue
        fechou, pnl_usd, motivo = await avaliar_e_atualizar_posicao(symbol, bid, pos, agora_mono, agora_ts)
        if fechou:
            motivo_final = f"WD_{motivo}" if via_watchdog else motivo
            await executar_fechamento_posicao(symbol, pos, bid, origem_preco, pnl_usd, motivo_final, agora_ts)


async def _reiniciar_task_gerenciada(tasks_ref, chave, coro_factory, motivo):
    old_task = tasks_ref.get(chave)
    if old_task is not None and not old_task.done():
        old_task.cancel()
        try:
            await asyncio.wait_for(old_task, timeout=2.0)
        except Exception:
            pass
    tasks_ref[chave] = asyncio.create_task(coro_factory())
    stats["reconexoes_watchdog"] = int(stats.get("reconexoes_watchdog", 0)) + 1
    stats["alerta_watchdog"] = f"RECUPERADO ({motivo})"
    print(f"[WATCHDOG] Reiniciou '{chave}' -> {motivo}", flush=True)


async def watchdog_supervisor(exchange, tasks_ref):
    while True:
        await asyncio.sleep(WATCHDOG_INTERVALO_SEG)
        agora_mono = time.monotonic()
        now_ts = time.time()
        stats["ciclos_watchdog"] = int(stats.get("ciclos_watchdog", 0)) + 1
        stats["ts_ultimo_watchdog"] = now_ts

        for s in list(active_workers.keys()):
            task = active_workers.get(s)
            if task is None or task.done():
                active_workers.pop(s, None)
                stats["reconexoes_watchdog"] = int(stats.get("reconexoes_watchdog", 0)) + 1

        for sym, pos in list(positions.items()):
            if not pos:
                continue
            ultimo_tick = float(pos.get("ultimo_tick_mono", 0.0) or 0.0)
            if ultimo_tick > 0.0 and (agora_mono - ultimo_tick) > (STALE_TICK_SEG * 1.5):
                encerrar_watcher(sym)
                pos["ultimo_tick_mono"] = agora_mono
                stats["reconexoes_watchdog"] = int(stats.get("reconexoes_watchdog", 0)) + 1
            if sym not in active_workers and len(active_workers) < MAX_WATCHERS:
                active_workers[sym] = asyncio.create_task(start_watcher(exchange, sym))

        tk_task = tasks_ref.get("tickers")
        ts_tk = float(stats.get("ts_ultimo_tickers", 0.0) or 0.0)
        if tk_task is None or tk_task.done() or (ts_tk > 0.0 and (now_ts - ts_tk) > WATCHDOG_TICKERS_MAX_SEG):
            await _reiniciar_task_gerenciada(
                tasks_ref, "tickers", lambda: stream_tickers_ws(exchange), "TICKERS_STALE"
            )
            stats["ts_ultimo_tickers"] = now_ts

        painel_task = tasks_ref.get("painel")
        ts_painel = float(stats.get("ts_ultimo_painel", 0.0) or 0.0)
        if (
            painel_task is None
            or painel_task.done()
            or (ts_painel > 0.0 and (now_ts - ts_painel) > WATCHDOG_PAINEL_MAX_SEG)
        ):
            await _reiniciar_task_gerenciada(
                tasks_ref, "painel", exibir_painel, f"PAINEL_{max(0.0, now_ts - ts_painel):.0f}s"
            )
            stats["ts_ultimo_painel"] = now_ts

        sup_task = tasks_ref.get("supervisor")
        ts_ciclo = float(stats.get("ts_ultimo_ciclo", 0.0) or 0.0)
        atraso_sup = (now_ts - ts_ciclo) if ts_ciclo > 0.0 else 0.0
        if sup_task is None or sup_task.done() or atraso_sup > WATCHDOG_CONGELAMENTO_SEG:
            if positions:
                await varrer_saidas_posicoes(agora_mono, now_ts, via_watchdog=True)
            motivo_sup = f"SUPERVISOR_{atraso_sup:.0f}s" if atraso_sup > WATCHDOG_CONGELAMENTO_SEG else "SUPERVISOR_CAIU"
            await _reiniciar_task_gerenciada(
                tasks_ref, "supervisor", lambda: market_supervisor(exchange, iniciar_tickers=False), motivo_sup
            )
            stats["ts_ultimo_ciclo"] = now_ts
            await enviar_alerta_telegram(
                f"🐕 <b>WATCHDOG AUTORRECUPERAÇÃO</b>\n"
                f"Supervisor destravado automaticamente (<code>{motivo_sup}</code>).\n"
                f"📂 Carteiras: {len(positions)}/{MAX_POSICOES_SIMULTANEAS} | "
                f"Reconexões: {stats['reconexoes_watchdog']}"
            )
        else:
            stats["alerta_watchdog"] = "ATIVO"


async def market_supervisor(exchange, iniciar_tickers=True):
    global _inicio_sem_posicao
    erros_consecutivos = 0
    carregar_ia_mlp()
    obter_db()
    limpar_dados_antigos_3d(forcar_hora=True)
    if iniciar_tickers:
        asyncio.create_task(stream_tickers_ws(exchange))

    while not ws_tickers_cache:
        stats["ts_ultimo_ciclo"] = time.time()
        await asyncio.sleep(0.2)

    while True:
        inicio = time.perf_counter()
        agora_mono = time.monotonic()
        try:
            tickers = dict(ws_tickers_cache)
            erros_consecutivos = 0
            agora_ts = time.time()
            stats["ciclos_supervisor"] = int(stats.get("ciclos_supervisor", 0)) + 1
            stats["ts_ultimo_ciclo"] = agora_ts
            ia_modo_atual()
            limpar_dados_antigos_3d(agora_ts, forcar_hora=False)

            pausa_global = await atualizar_e_verificar_trava_global(agora_mono, agora_ts)

            for s in list(active_workers.keys()):
                task = active_workers.get(s)
                if task is None or task.done():
                    active_workers.pop(s, None)

            candidatos_filtrados = [
                (s, float(tk.get("percentage") or 0.0))
                for s, tk in tickers.items()
                if isinstance(s, str)
                and s.endswith("/USDT")
                and isinstance(tk, dict)
                and MIN_VOLUME_24H < float(tk.get("quoteVolume") or 0.0) < MAX_VOLUME_24H
                and float(tk.get("percentage") or 0.0) > MIN_ALTA_24H_PCT
                and not moeda_em_cooldown(s, agora_ts)
            ]
            candidatos_filtrados.sort(key=lambda item: item[1], reverse=True)
            candidatos_ordenados = [s for s, _ in candidatos_filtrados]

            vagas_altas = max(0, MAX_WATCHERS - len(positions))
            altas_selecionadas = [s for s in candidatos_ordenados if s not in positions][:vagas_altas]
            alvo_watchers = list(dict.fromkeys(list(positions.keys()) + altas_selecionadas))

            for s in list(active_workers.keys()):
                if s not in alvo_watchers and s not in positions:
                    encerrar_watcher(s)

            stats["top_gainers"] = [
                f"{s} ({float((tickers.get(s) or {}).get('percentage') or 0.0):+.2f}%)"
                for s in candidatos_ordenados[:6]
            ]

            for s in alvo_watchers:
                if s not in active_workers and len(active_workers) < MAX_WATCHERS:
                    active_workers[s] = asyncio.create_task(start_watcher(exchange, s))

            for s in list(active_workers.keys()):
                hist = price_history.get(s)
                closes_s = (hist or {}).get("close") or []
                preco_s = (
                    float(closes_s[-1])
                    if closes_s
                    else float((tickers.get(s) or {}).get("last") or 0.0)
                )
                if preco_s > 0:
                    registrar_periodo_moeda(s, preco_s, indicators_cache.get(s), market_data.get(s), agora_ts)

            moeda_propicia_encontrada = "Nenhuma no momento"
            tem_outras_opcoes = False
            bloqueio_ciclo = None

            await varrer_saidas_posicoes(agora_mono, agora_ts, via_watchdog=False)
            await atualizar_e_verificar_trava_global(agora_mono, agora_ts)

            if pausa_global:
                if stats.get("operacoes_finalizadas_7d"):
                    stats["ultimo_bloqueio_compra"] = "FINALIZADO_7D (/start p/ reativar)"
                elif stats.get("aguardando_confirmacao_retorno"):
                    stats["ultimo_bloqueio_compra"] = (
                        f"AGUARDANDO_CONFIRMACAO_24H ({stats.get('perguntas_retorno_enviadas', 0)}/{MAX_PERGUNTAS_RETORNO_DIAS})"
                    )
                else:
                    restante_h = max(0.0, (float(stats.get("pausa_ate_ts", 0.0) or 0.0) - agora_ts) / 3600.0)
                    stats["ultimo_bloqueio_compra"] = f"PAUSA_GLOBAL_24H ({restante_h:.1f}h)"
                stats["moeda_propicia"] = "Pausado (aguardando retorno)"
                stats["latencia"] = (time.perf_counter() - inicio) * 1000
                salvar_estado()
                await asyncio.sleep(SLEEP_SUPERVISOR_SEG)
                continue

            if len(positions) >= MAX_POSICOES_SIMULTANEAS:
                bloqueio_ciclo = f"SEM_VAGA ({len(positions)}/{MAX_POSICOES_SIMULTANEAS})"
            elif saldo_disponivel_composto() < VALOR_TRADE_FIXO_USD:
                bloqueio_ciclo = f"SEM_SALDO_LIVRE (${saldo_disponivel_composto():.2f})"

            candidatos_prontos = []
            for symbol in list(active_workers.keys()):
                if moeda_em_cooldown(symbol, agora_ts):
                    if symbol not in positions:
                        encerrar_watcher(symbol)
                    continue
                if symbol not in indicators_cache or symbol not in market_data or symbol not in price_history:
                    continue
                ind, md, hist = indicators_cache.get(symbol), market_data.get(symbol), price_history.get(symbol)
                if not ind or not md or not hist:
                    continue
                closes = hist.get("close") or []
                if not closes:
                    continue
                bid = float(closes[-1])
                if bid <= 0:
                    continue

                if symbol not in _ohlcv_1h_3h_cache and symbol not in _seed_em_andamento:
                    asyncio.create_task(buscar_historico_1h_3h_binance(exchange, symbol))
                if symbol not in _ohlcv_6h_cache and symbol not in _seed_6h_em_andamento:
                    asyncio.create_task(buscar_menor_baixa_6h_binance(exchange, symbol))
                if symbol not in _ohlcv_5m_binance_cache and symbol not in _seed_5m_em_andamento:
                    asyncio.create_task(buscar_5m_binance_autorizada(exchange, symbol))

                var_1h_est, _, _ = estimar_volatilidade_1h_3h_e_atr(symbol, bid, ind)
                vwap_atual = obter_vwap_atual(md, hist)
                sinal_valido = validar_sinal_entrada(symbol, md, ind, bid, vwap_atual, tem_outras_opcoes)
                if not sinal_valido:
                    _timing_estado.pop(symbol, None)
                    continue

                tem_outras_opcoes = True
                timing_ok, motivo_timing = analista_timing_entrada(symbol, bid, md, ind, vwap_atual, agora_mono)
                perfil_entrada = classificar_perfil_entrada(symbol, md, ind, motivo_timing, bid, vwap_atual)
                bypass_perfis = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=bid, vwap_atual=vwap_atual)
                bypass_ok = bool(bypass_perfis.get(perfil_entrada, False))

                sl_pct, vol_3h_pct, expelir_sl = calcular_sl_atr_e_filtro_3h(
                    symbol, bid, ind, perfil=perfil_entrada, bypass_ok=bypass_ok
                )
                if expelir_sl:
                    bloqueio_ciclo = f"FILTRO_3H ({symbol} {vol_3h_pct*100:.2f}%)"
                    continue

                ia_prob, probs_3, ia_modo, ia_fator_mao, ia_feats = ia_avaliar_entrada(
                    symbol, md, ind, preco_atual=bid, vwap_atual=vwap_atual, vol_3h_pct=vol_3h_pct
                )
                valor_usd = VALOR_TRADE_FIXO_USD * (ia_fator_mao if (ia_modo == "FORCA" and stats.get("ia_capital_liberado")) else 1.0)
                srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
                alertas_book = ",".join(md.get("book_alertas") or [])
                if moeda_propicia_encontrada == "Nenhuma no momento":
                    bk_txt = f" | BK[{alertas_book}]" if alertas_book else ""
                    bp_tag = "BP:OK" if bypass_ok else "BP:NO"
                    moeda_propicia_encontrada = (
                        f"{symbol} [{perfil_entrada} {bp_tag} SL=-{sl_pct*100:.2f}% "
                        f"MLP={ia_prob*100:.0f}% (C{probs_3[0]*100:.0f}/R{probs_3[1]*100:.0f}/X{probs_3[2]*100:.0f})/{ia_modo}] "
                        f"${valor_usd:.2f} | {motivo_timing} | {srsi_diag} | RSI {float(ind.get('rsi', 50.0)):.0f} "
                        f"| V3h {vol_3h_pct*100:.2f}%{bk_txt}"
                    )

                if not timing_ok:
                    bloqueio_ciclo = bloqueio_ciclo or f"TIMING ({symbol}:{motivo_timing})"
                    continue

                candidatos_prontos.append(
                    (
                        ia_prob,
                        symbol,
                        bid,
                        md,
                        vwap_atual,
                        var_1h_est,
                        motivo_timing,
                        perfil_entrada,
                        bypass_ok,
                        sl_pct,
                        vol_3h_pct,
                        valor_usd,
                        ia_modo,
                        probs_3.tolist(),
                        ia_feats,
                    )
                )

            if ia_modo_atual() in ("LEITURA", "FORCA") and len(candidatos_prontos) > 1:
                candidatos_prontos.sort(key=lambda item: item[0], reverse=True)

            for (
                ia_prob,
                symbol,
                bid,
                md,
                vwap_atual,
                var_1h_est,
                motivo_timing,
                perfil_entrada,
                bypass_ok,
                sl_pct,
                vol_3h_pct,
                valor_usd,
                ia_modo,
                probs_3_lista,
                ia_feats,
            ) in candidatos_prontos:
                vagas_livres = MAX_POSICOES_SIMULTANEAS - len(positions)
                if (
                    vagas_livres > 0
                    and symbol not in positions
                    and saldo_disponivel_composto() >= valor_usd
                ):
                    modo_recompra_24h, info_recompra = consultar_modo_recompra_24h(symbol, agora_ts)
                    modo_entrada = "RECOMPRA_24H" if modo_recompra_24h else "COMPRA_NORMAL"
                    restante_recompra_h = (
                        max(0.0, (float(info_recompra.get("ate", 0.0)) - agora_ts) / 3600.0)
                        if (modo_recompra_24h and isinstance(info_recompra, dict))
                        else 0.0
                    )
                    positions[symbol] = {
                        "tier": "FIXO",
                        "modo_entrada": modo_entrada,
                        "recompra_24h_ativa": modo_recompra_24h,
                        "recompra_ate_ts": float((info_recompra or {}).get("ate", 0.0)) if modo_recompra_24h else 0.0,
                        "perfil": perfil_entrada,
                        "bypass_ok": bypass_ok,
                        "premium": (perfil_entrada == "PREMIO"),
                        "ia_modo_entrada": ia_modo,
                        "ia_prob_entrada": ia_prob,
                        "ia_probs_3_entrada": probs_3_lista,
                        "ia_features": ia_feats,
                        "ia_aprendeu_parcial": False,
                        "ia_aprendeu_fechamento": False,
                        "ultimo_bid_eval": bid,
                        "timing_motivo": motivo_timing,
                        "entry": bid,
                        "ultimo_tick_mono": agora_mono,
                        "origem_preco": "WS_BOOK",
                        "stale_s": 0.0,
                        "spread_entrada_pct": float(md.get("spread_pct", 0.0) or 0.0),
                        "taxa_entrada_usd": round(valor_usd * TAXA_BINANCE_COMPRA, 4),
                        "taxa_saida_est_usd": round(valor_usd * TAXA_BINANCE_VENDA, 4),
                        "vwap_entrada": vwap_atual,
                        "valor_inicial_usd": valor_usd,
                        "valor_usd": valor_usd,
                        "parciais_sl_feitas": [],
                        "multiplicador_2x": MULTIPLICADOR_INVESTIMENTO,
                        "amount": valor_usd / bid,
                        "sl_inicial": bid * (1.0 - sl_pct),
                        "sl": bid * (1.0 - sl_pct),
                        "sl_base_pct": sl_pct,
                        "sl_pct": sl_pct,
                        "sl_pct_efetivo": -sl_pct,
                        "vol_3h_entrada_pct": vol_3h_pct,
                        "pico_pct": 0.0,
                        "trailing_ativo": False,
                        "trail_ativacao_pct": TRAILING_ATIVACAO_FIXA,
                        "recuo_trailing_pct": TRAILING_RECUO_BASE,
                        "vol_1h_entrada": var_1h_est,
                        "ts_compra_mono": agora_mono,
                        "tp_tempo_ultimo_ciclo": 0,
                        "tp_tempo_ultimo_check_mono": agora_mono,
                        "hora_compra": time.strftime("%H:%M:%S"),
                    }
                    stats["compras_total"] = int(stats.get("compras_total", 0)) + 1
                    stats["volume_comprado_usd"] = float(stats.get("volume_comprado_usd", 0.0)) + valor_usd
                    stats["ts_ultima_compra"] = agora_ts
                    tag_modo = f"{modo_entrada} {restante_recompra_h:.1f}h" if modo_recompra_24h else modo_entrada
                    stats["ultima_compra"] = (
                        f"#{stats['compras_total']} {symbol} [{modo_entrada} | {perfil_entrada} SL=-{sl_pct*100:.2f}% "
                        f"MLP={ia_prob*100:.0f}%/{ia_modo}] ${valor_usd:.2f} @ {formatar_preco(bid)} "
                        f"({motivo_timing} | V3h {vol_3h_pct*100:.2f}%)"
                    )
                    stats["ultima_tier"] = f"{tag_modo} | {perfil_entrada} SL=-{sl_pct*100:.2f}% (${valor_usd:.2f})"
                    stats["status"] = (
                        f"[SIM] Comprado [{tag_modo} | {perfil_entrada} SL=-{sl_pct*100:.2f}%] {symbol} @ {formatar_preco(bid)} "
                        f"| {motivo_timing} ({len(positions)}/{MAX_POSICOES_SIMULTANEAS})"
                    )
                    salvar_estado(forcar=True)

            if bloqueio_ciclo:
                stats["ultimo_bloqueio_compra"] = bloqueio_ciclo
            stats["moeda_propicia"] = moeda_propicia_encontrada
            if not positions and not stats.get("trava_ativa"):
                stats["status"] = (
                    f"Ciclo WS Altas 24h ({len(active_workers)}/{MAX_WATCHERS} W | "
                    f"0/{MAX_POSICOES_SIMULTANEAS} C) | Propícia: {moeda_propicia_encontrada}"
                )

        except Exception as e:
            erros_consecutivos += 1
            stats["status"] = f"Aguardando dados WS ({type(e).__name__})"
            print(f"[SUPERVISOR] {type(e).__name__}: {e}", flush=True)
            traceback.print_exc()
            await asyncio.sleep(min(5.0, 0.5 * erros_consecutivos))

        stats["latencia"] = (time.perf_counter() - inicio) * 1000
        salvar_estado()
        await asyncio.sleep(SLEEP_SUPERVISOR_SEG)


def _resumo_imbalance_watchers(limite=5):
    linhas = []
    for sym in list(active_workers.keys()):
        ind = indicators_cache.get(sym) or {}
        md = market_data.get(sym) or {}
        imb = float(ind.get("imbalance", md.get("imbalance", 0.0)))
        hist = _imbalance_hist.get(sym) or []
        med = float(np.mean(hist)) if hist else 0.0
        bate = "OK" if imbalance_bate_com_historico(sym, imb) else "--"
        top5 = float(md.get("ob_pressao_top5", 0.0))
        srsi_k = float(ind.get("stoch_rsi_k", 50.0))
        niveis = int(md.get("book_niveis", BOOK_DEPTH_WS))
        linhas.append(
            (imb, f"{sym} imb={imb:+.2f} (med={med:+.2f}/{bate}) bk{niveis}={top5:+.2f} sRSI={srsi_k:.0f}")
        )
    linhas.sort(key=lambda x: x[0], reverse=True)
    return " | ".join(txt for _, txt in linhas[:limite]) or "sem dados"


def montar_relatorio_telegram():
    comp = resumo_juros_compostos()
    tot = int(stats.get("win", 0)) + int(stats.get("loss", 0))
    win_rate = (int(stats.get("win", 0)) / tot * 100.0) if tot > 0 else 0.0
    ram_txt = f"{stats['ram_pct']:.1f}%" if stats.get("ram_pct") is not None else "N/D"
    now_ts = time.time()
    pulso_txt = f"#{stats.get('ciclos_supervisor', 0)} (há {formatar_idade_seg(stats.get('ts_ultimo_ciclo'), now_ts)})"
    wd_idade = formatar_idade_seg(stats.get("ts_ultimo_watchdog"), now_ts)
    trail_txt = resumo_trailing_posicoes()
    ia_n, ia_acc, ia_brier, _, ia_pronta_leitura, ia_pronta_forca = ia_metricas()
    ia_modo = ia_modo_atual()
    cap_txt = "CAP:ON" if stats.get("ia_capital_liberado") else "CAP:OFF"
    p3 = stats.get("ia_probs_3_ultima") or {}
    if stats.get("operacoes_finalizadas_7d"):
        pausa_txt = "FINALIZADO_7D"
    elif stats.get("pausa_compras_24h"):
        rest_h = max(0.0, (float(stats.get("pausa_ate_ts", 0.0) or 0.0) - now_ts) / 3600.0)
        pausa_txt = f"24H ({rest_h:.1f}h | {stats.get('perguntas_retorno_enviadas', 0)}/{MAX_PERGUNTAS_RETORNO_DIAS}d)"
    else:
        pausa_txt = "OFF"
    try:
        conn = obter_db()
        qtd_per = conn.execute("SELECT COUNT(*) FROM periodos_moeda").fetchone()[0]
        qtd_dna = conn.execute("SELECT COUNT(*) FROM dna_watchers_5m").fetchone()[0]
        qtd_tr = conn.execute("SELECT COUNT(*) FROM trades_moeda").fetchone()[0]
    except Exception:
        qtd_per, qtd_dna, qtd_tr = 0, 0, 0

    return (
        f"📊 <b>STATUS DO ROBÔ</b> [SIM WS 12x${VALOR_TRADE_FIXO_USD:.0f} | "
        f"{MULTIPLICADOR_INVESTIMENTO:.0f}x | TAXA {TAXA_BINANCE_TOTAL*100:.3f}%]\n"
        f"🧠 <b>MLP ({ia_mlp['versao']} h={IA_MLP_HIDDEN}):</b> modo <b>{ia_modo}</b> ({cap_txt}) | "
        f"n={ia_n} | acc={ia_acc:.1f}% | brier={ia_brier:.3f} | L/F={'SIM' if ia_pronta_forca else ('LEIT' if ia_pronta_leitura else 'NAO')} | "
        f"C/R/X={float(p3.get('continuacao', 0.33))*100:.0f}%/{float(p3.get('reversao', 0.33))*100:.0f}%/{float(p3.get('entrada_ruim', 0.34))*100:.0f}%\n"
        f"💓 <b>Pulso:</b> {pulso_txt} | ⚡ {float(stats.get('latencia', 0.0)):.0f}ms | DB err: {stats.get('erros_db', 0)}\n"
        f"🐕 <b>Watchdog:</b> {stats.get('alerta_watchdog', 'ATIVO')} (há {wd_idade} | rec: {stats.get('reconexoes_watchdog', 0)}) | "
        f"🛑 <b>PR {PERDA_GLOBAL_MAX_PCT*100:.0f}%:</b> {pausa_txt}\n"
        f"🆔 <b>Instância:</b> <code>{INSTANCIA_ID}</code>\n"
        f"👁️ <b>Watchers:</b> {len(active_workers)}/{MAX_WATCHERS} | "
        f"📂 <b>Carteiras:</b> {len(positions)}/{MAX_POSICOES_SIMULTANEAS} | 🧠 <b>RAM:</b> {ram_txt}\n"
        f"📈 <b>Trailing:</b> {trail_txt}\n"
        f"💼 <b>Banca:</b> ${float(stats.get('banca', 0.0)):,.2f} | <b>Livre:</b> ${saldo_disponivel_composto():,.2f} | "
        f"<b>Lucro:</b> ${float(stats.get('lucro_liq', 0.0)):+.2f}\n"
        f"💹 <b>Juros Compostos:</b> {comp['fator_banca']:.4f}x | <b>Dia:</b> {comp['lucro_dia_pct']:+.2f}% | "
        f"<b>1 Ano:</b> ${comp['previsao_1_ano_usd']:+,.2f}\n"
        f"🗄️ <b>DB 3D:</b> {qtd_per} per. | {qtd_dna} DNA5m | {qtd_tr} trades\n"
        f"♻️ <b>Recompra 24h:</b> {len([s for s in recompra_janelas_24h if consultar_modo_recompra_24h(s, now_ts)[0]])} ativas | <b>Expira:</b> 24h após venda\n"
        f"📏 <b>Mão:</b> Fixa ${VALOR_TRADE_FIXO_USD:.2f} (sem tiers) | <b>Perfis:</b> REPIQUE/PADRAO/PREMIO\n"
        f"⏱️ <b>TP Tempo:</b> 1ª {TP_TEMPO_MIN_SEG/60:.0f}m, depois cada {TP_TEMPO_REAVALIACAO_SEG/60:.0f}m (&gt;={TAXA_BINANCE_TOTAL*100:.2f}%)\n"
        f"🚀 <b>Bypass:</b> VWAP &lt;={VWAP_BYPASS_MAX_PCT*100:.1f}%\n"
        f"🛡️ <b>SL Faixa:</b> -{SL_MIN_PCT*100:.1f}% a -{SL_MAX_PCT*100:.1f}% "
        f"(R:-{SL_REPIQUE_TETO_PCT*100:.1f}%/P:-{SL_PADRAO_TETO_PCT*100:.1f}%/Pr:-{SL_PREMIO_TETO_PCT*100:.1f}%) | "
        f"<b>Parciais:</b> -1.2% / -2.1% (fluxo)\n"
        f"⚖️ <b>Embalo/Book/sRSI:</b> {_resumo_imbalance_watchers(4)}\n"
        f"✅ <b>Propícia:</b> {stats.get('moeda_propicia', 'Nenhuma no momento')}\n"
        f"🚧 <b>Bloqueio:</b> {stats.get('ultimo_bloqueio_compra', 'Nenhum')}\n"
        f"🛒 <b>Compras:</b> {stats.get('compras_total', 0)} (${float(stats.get('volume_comprado_usd', 0.0)):,.2f}) "
        f"[há {formatar_idade_seg(stats.get('ts_ultima_compra'), now_ts)}]\n"
        f"🧾 <b>Última compra:</b> {stats.get('ultima_compra', 'Nenhuma ainda')}\n"
        f"💸 <b>Última venda:</b> {stats.get('ultima_venda', 'Nenhuma ainda')} "
        f"[há {formatar_idade_seg(stats.get('ts_ultima_venda'), now_ts)}]\n"
        f"📊 <b>W/L:</b> {stats.get('win', 0)}/{stats.get('loss', 0)} ({win_rate:.0f}%)\n"
        f"📍 <b>Estado:</b> {stats.get('status', '')}"
    )


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        await update.message.reply_text(montar_relatorio_telegram(), parse_mode="HTML")


async def cmd_ia(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message:
        return
    _registrar_chat_id(update.message.chat_id)
    args = [str(a).strip().upper() for a in (context.args or [])]
    if not args:
        ia_n, ia_acc, ia_brier, _, ia_pronta_leitura, ia_pronta_forca = ia_metricas()
        p3 = stats.get("ia_probs_3_ultima") or {}
        await update.message.reply_text(
            f"🧠 <b>MLP ({ia_mlp['versao']}):</b> modo={ia_modo_atual()} (forçado={stats.get('ia_modo_forcado', 'AUTO')}) | "
            f"cap={'ON' if stats.get('ia_capital_liberado') else 'OFF'} | n={ia_n} | acc={ia_acc:.1f}% | brier={ia_brier:.3f} | "
            f"L/F={'SIM' if ia_pronta_forca else ('LEIT' if ia_pronta_leitura else 'NAO')}\n"
            f"3 classes (C/R/X): {float(p3.get('continuacao', 0.33))*100:.0f}% / "
            f"{float(p3.get('reversao', 0.33))*100:.0f}% / {float(p3.get('entrada_ruim', 0.34))*100:.0f}%\n"
            f"Use <code>/ia sombra</code>, <code>/ia leitura</code>, <code>/ia forca</code> ou <code>/ia auto</code>.",
            parse_mode="HTML",
        )
        return
    alvo = args[0]
    if alvo in ("SOMBRA", "LEITURA", "FORCA", "AUTO"):
        stats["ia_modo_forcado"] = alvo
        modo = ia_modo_atual()
        salvar_estado(forcar=True)
        aviso = " (capital travado até validação FORCA)" if (alvo == "FORCA" and not stats.get("ia_capital_liberado")) else ""
        await update.message.reply_text(
            f"🧠 Modo da MLP atualizado para <b>{modo}</b> (config={alvo}){aviso}.",
            parse_mode="HTML",
        )
    else:
        await update.message.reply_text("Use <code>/ia sombra</code>, <code>/ia leitura</code>, <code>/ia forca</code> ou <code>/ia auto</code>.", parse_mode="HTML")


async def cmd_ajuda(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        if stats.get("operacoes_finalizadas_7d"):
            msg = await _aplicar_decisao_retorno(True)
            await update.message.reply_text(f"{msg}\n🤖 ({TELEGRAM_BOT_URL})", parse_mode="HTML")
            return
        await update.message.reply_text(
            f"🤖 <b>Bot ativo!</b> ({TELEGRAM_BOT_URL})\n"
            f"Use <code>/status</code>, <code>/ia</code>, <code>/retornar</code>, <code>/adiar</code> ou <code>/limpar</code>.",
            parse_mode="HTML",
        )


async def _aplicar_decisao_retorno(aceitar: bool):
    agora_ts = time.time()
    if aceitar:
        stats["pausa_compras_24h"] = False
        stats["operacoes_finalizadas_7d"] = False
        stats["perguntas_retorno_enviadas"] = 0
        stats["trava_ativa"] = False
        stats["aguardando_confirmacao_retorno"] = False
        stats["pausa_ate_ts"] = 0.0
        stats["pico_global_referencia"] = max(float(stats.get("patrimonio_atual", stats["banca"]) or 1.0), 1.0)
        stats["motivo_trava"] = ""
        stats["status"] = "Retorno confirmado — novas compras liberadas."
        salvar_estado(forcar=True)
        return "✅ <b>Compras reativadas!</b> Novo pico de referência ajustado."
    stats["pausa_compras_24h"] = True
    stats["trava_ativa"] = True
    stats["aguardando_confirmacao_retorno"] = False
    stats["pausa_ate_ts"] = agora_ts + PAUSA_GLOBAL_24H_SEG
    stats["ultima_pergunta_retorno_ts"] = 0.0
    stats["status"] = (
        f"Pausa global estendida por mais 24h "
        f"({stats.get('perguntas_retorno_enviadas', 0)}/{MAX_PERGUNTAS_RETORNO_DIAS} dias)."
    )
    salvar_estado(forcar=True)
    return "⏳ <b>Entendido.</b> Mais <b>24 horas</b> parado; volto a perguntar amanhã."


async def cmd_retornar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        msg = await _aplicar_decisao_retorno(True)
        await update.message.reply_text(msg, parse_mode="HTML")


async def cmd_adiar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        msg = await _aplicar_decisao_retorno(False)
        await update.message.reply_text(msg, parse_mode="HTML")


async def on_callback_retorno(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not q:
        return
    if q.message:
        _registrar_chat_id(q.message.chat_id)
    await q.answer()
    aceitar = q.data == "retornar_sim"
    msg = await _aplicar_decisao_retorno(aceitar)
    await q.edit_message_text(msg, parse_mode="HTML")


async def cmd_limpar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        removidos = limpar_todos_registros_3d()
        await update.message.reply_text(f"🧹 Removidos: <b>{removidos}</b>", parse_mode="HTML")


async def main():
    global _telegram_app
    if not TOKEN_TELEGRAM:
        raise RuntimeError("Defina TELEGRAM_TOKEN no ambiente antes de iniciar o bot.")
    carregar_ia_mlp()
    salvar_estado(forcar=True)
    obter_db()
    limpar_dados_antigos_3d(forcar_hora=True)
    exchange = criar_exchange()
    app = ApplicationBuilder().token(TOKEN_TELEGRAM).build()
    _telegram_app = app
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("ia", cmd_ia))
    app.add_handler(CommandHandler(["start", "ajuda"], cmd_ajuda))
    app.add_handler(CommandHandler("retornar", cmd_retornar))
    app.add_handler(CommandHandler("adiar", cmd_adiar))
    app.add_handler(CommandHandler("limpar", cmd_limpar))
    app.add_handler(CallbackQueryHandler(on_callback_retorno, pattern="^retornar_(sim|nao)$"))
    await app.initialize()
    await app.updater.start_polling(drop_pending_updates=True)
    await app.start()

    agora_init = time.time()
    stats["ts_ultimo_ciclo"] = agora_init
    stats["ts_ultimo_painel"] = agora_init
    stats["ts_ultimo_tickers"] = agora_init
    stats["ts_ultimo_watchdog"] = agora_init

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
        salvar_ia_mlp()
        salvar_estado(forcar=True)
        try:
            await exchange.close()
        except Exception:
            pass
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


async def exibir_painel():
    ciclo_painel = 0
    while True:
        ciclo_painel += 1
        now_ts = time.time()
        stats["ts_ultimo_painel"] = now_ts
        ram_txt = f"{stats['ram_pct']:.1f}%" if stats.get("ram_pct") is not None else "N/D"
        wd_idade = formatar_idade_seg(stats.get("ts_ultimo_watchdog"), now_ts)
        ia_n, ia_acc, ia_brier, _, _, _ = ia_metricas()
        resumo_atual = (
            f"========================================\n"
            f"🖥️ PAINEL #{ciclo_painel} | 💓 CICLO #{stats.get('ciclos_supervisor', 0)} "
            f"(há {formatar_idade_seg(stats.get('ts_ultimo_ciclo'), now_ts)}) | "
            f"🐕 {stats.get('alerta_watchdog', 'ATIVO')} (há {wd_idade} | r:{stats.get('reconexoes_watchdog', 0)}) | "
            f"👁️ W: {len(active_workers)}/{MAX_WATCHERS} | 📂 C: {len(positions)}/{MAX_POSICOES_SIMULTANEAS} | "
            f"🧠 RAM: {ram_txt} | MLP:{ia_modo_atual()}({ia_n}n/{ia_acc:.0f}%/B{ia_brier:.2f})\n"
            f"📈 TRAIL: {resumo_trailing_posicoes()} | 🚧 BLOQ: {stats.get('ultimo_bloqueio_compra', 'Nenhum')}\n"
            f"💰 BANCA: {float(stats.get('banca', 0.0)):.2f} ({float(stats.get('lucro_liq', 0.0)):+.2f}) | "
            f"LIVRE: {saldo_disponivel_composto():.2f}\n"
            f"⚖️ EMBALO/BOOK/sRSI: {_resumo_imbalance_watchers(5)}\n"
            f"🛒 COMPRAS: {stats.get('compras_total', 0)} [há {formatar_idade_seg(stats.get('ts_ultima_compra'), now_ts)}] | "
            f"ÚLT: {stats.get('ultima_compra', 'Nenhuma ainda')}\n"
            f"💸 ÚLT VENDA: {stats.get('ultima_venda', 'Nenhuma ainda')} [há {formatar_idade_seg(stats.get('ts_ultima_venda'), now_ts)}]\n"
            f"📈 W/L: {stats.get('win', 0)}/{stats.get('loss', 0)} | ⚡ {float(stats.get('latencia', 0.0)):.1f}ms\n"
            f"📍 {stats.get('status', '')}\n"
            f"========================================"
        )
        print(resumo_atual, flush=True)
        await asyncio.sleep(SLEEP_PAINEL_SEG)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
