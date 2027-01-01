from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import gc
import json
import os
import socket
import sqlite3
import threading
import time
import traceback
import uuid
from typing import Any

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


# ==============================================================================
# 1. CONFIGURAÇÕES (MOTOR REORGANIZADO: MOMENTO -> QUALIDADE -> EXAUSTÃO -> RISCO)
# ==============================================================================
@dataclass(frozen=True)
class Config:
    token_telegram: str = os.getenv("TELEGRAM_TOKEN", "").strip()
    telegram_chat_id: str = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    telegram_bot_url: str = os.getenv("TELEGRAM_BOT_URL", "https://t.me/Sniperv13_bot").strip()
    arquivo_estado: str = os.getenv("ARQUIVO_ESTADO", "estado_bot.json")
    pasta_registros: str = os.getenv("PASTA_REGISTROS", "dados_3d")
    arquivo_db_3d: str = field(
        default_factory=lambda: os.getenv(
            "ARQUIVO_DB_3D",
            os.path.join(os.getenv("PASTA_REGISTROS", "dados_3d"), "inteligencia_3d.db"),
        )
    )
    instancia_id: str = field(
        default_factory=lambda: os.getenv("INSTANCIA_ID")
        or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:4]}"
    )

    janela_historico_3d_seg: float = 3 * 86400.0
    intervalo_limpeza_hora_seg: float = 3600.0
    janela_historico_ram: int = 16
    max_cache_ohlcv: int = 24
    book_depth_ws: int = 10

    sleep_ram_monitor_seg: float = float(os.getenv("SLEEP_RAM_MONITOR_SEG", "5.0"))
    stale_tick_seg: float = float(os.getenv("STALE_TICK_SEG", "45.0"))
    watchdog_intervalo_seg: float = float(os.getenv("WATCHDOG_INTERVALO_SEG", "4.0"))
    watchdog_congelamento_seg: float = float(os.getenv("WATCHDOG_CONGELAMENTO_SEG", "20.0"))
    watchdog_painel_max_seg: float = float(os.getenv("WATCHDOG_PAINEL_MAX_SEG", "15.0"))
    watchdog_tickers_max_seg: float = float(os.getenv("WATCHDOG_TICKERS_MAX_SEG", "25.0"))

    ema7_slope_lookback: int = int(os.getenv("EMA7_SLOPE_LOOKBACK", "2"))
    ema7_slope_min_pct: float = float(os.getenv("EMA7_SLOPE_MIN_PCT", "0.0002"))
    ema21_slope_lookback: int = int(os.getenv("EMA21_SLOPE_LOOKBACK", "2"))
    ema21_slope_min_pct: float = float(os.getenv("EMA21_SLOPE_MIN_PCT", "0.0001"))
    max_spread_entrada_pct: float = float(os.getenv("MAX_SPREAD_ENTRADA_PCT", "0.0035"))

    imbalance_decaimento: float = float(os.getenv("IMBALANCE_DECAIMENTO", "0.97"))
    book_balance_decaimento: float = float(os.getenv("BOOK_BALANCE_DECAIMENTO", "0.85"))
    imbalance_muito_negativo: float = float(os.getenv("IMBALANCE_MUITO_NEGATIVO", "-0.45"))
    imbalance_faixa_min: float = float(os.getenv("IMBALANCE_FAIXA_MIN", "0.15"))
    imbalance_ouro_min: float = float(os.getenv("IMBALANCE_OURO_MIN", "0.25"))
    imbalance_hist_max: int = 12
    agressao_compra_min: float = float(os.getenv("AGRESSAO_COMPRA_MIN", "0.53"))
    vwap_dist_max_pct: float = float(os.getenv("VWAP_DIST_MAX_PCT", "0.015"))
    vwap_bypass_max_pct: float = float(os.getenv("VWAP_BYPASS_MAX_PCT", "0.028"))
    ema7_esticado_max_pct: float = float(os.getenv("EMA7_ESTICADO_MAX_PCT", "0.014"))

    bb_periodo: int = int(os.getenv("BB_PERIODO", "12"))
    bb_desvio: float = float(os.getenv("BB_DESVIO", "2.0"))
    book_raso_vol_min: float = float(os.getenv("BOOK_RASO_VOL_MIN", "40.0"))
    book_iceberg_divergencia_max: float = float(os.getenv("BOOK_ICEBERG_DIVERGENCIA_MAX", "0.45"))
    book_absorcao_ask_ratio_max: float = float(os.getenv("BOOK_ABSORCAO_ASK_RATIO_MAX", "1.75"))

    stoch_rsi_periodo: int = int(os.getenv("STOCH_RSI_PERIODO", "7"))
    stoch_rsi_smooth_k: int = int(os.getenv("STOCH_RSI_SMOOTH_K", "2"))
    stoch_rsi_smooth_d: int = int(os.getenv("STOCH_RSI_SMOOTH_D", "2"))

    # --- DETECTOR DE MOMENTO & EXAUSTÃO ---
    exaustao_max_entrada: float = float(os.getenv("EXAUSTAO_MAX_ENTRADA", "65.0"))
    exaustao_max_premio: float = float(os.getenv("EXAUSTAO_MAX_PREMIO", "42.0"))
    exaustao_max_padrao: float = float(os.getenv("EXAUSTAO_MAX_PADRAO", "55.0"))
    velocidade_min_premio: float = float(os.getenv("VELOCIDADE_MIN_PREMIO", "0.00025"))
    velocidade_min_bypass: float = float(os.getenv("VELOCIDADE_MIN_BYPASS", "0.00010"))

    # --- DIMENSIONAMENTO INDEPENDENTE POR QUALIDADE (REPIQUE / PADRAO / PREMIO) ---
    max_posicoes_simultaneas: int = 12
    valor_trade_base_usd: float = float(os.getenv("VALOR_TRADE_FIXO_USD", "250.0"))
    mult_repique: float = float(os.getenv("MULT_QUALIDADE_REPIQUE", "1.0"))
    mult_padrao: float = float(os.getenv("MULT_QUALIDADE_PADRAO", "1.5"))
    mult_premio: float = float(os.getenv("MULT_QUALIDADE_PREMIO", "2.0"))
    valor_trade_max_usd: float = float(os.getenv("VALOR_TRADE_MAX_USD", "0.0"))

    timing_janela_min_seg: float = float(os.getenv("TIMING_JANELA_MIN_SEG", "1.0"))
    timing_janela_max_seg: float = float(os.getenv("TIMING_JANELA_MAX_SEG", "5.0"))
    timing_expira_seg: float = float(os.getenv("TIMING_EXPIRA_SEG", "9.0"))
    timing_recuo_min_pct: float = float(os.getenv("TIMING_RECUO_MIN_PCT", "0.0008"))
    timing_recuo_max_pct: float = float(os.getenv("TIMING_RECUO_MAX_PCT", "0.0120"))
    timing_book_top5_min: float = float(os.getenv("TIMING_BOOK_TOP5_MIN", "0.14"))
    timing_book_10n_min: float = float(os.getenv("TIMING_BOOK_10N_MIN", "0.12"))

    bypass_repique_sweep_mult: float = float(os.getenv("BYPASS_REPIQUE_SWEEP_MULT", "1.35"))
    bypass_repique_ob_min: float = float(os.getenv("BYPASS_REPIQUE_OB_MIN", "0.25"))
    bypass_padrao_sweep_mult: float = float(os.getenv("BYPASS_PADRAO_SWEEP_MULT", "1.85"))
    bypass_padrao_ob_min: float = float(os.getenv("BYPASS_PADRAO_OB_MIN", "0.38"))
    bypass_premio_sweep_mult: float = float(os.getenv("BYPASS_PREMIO_SWEEP_MULT", "2.40"))
    bypass_premio_ob_min: float = float(os.getenv("BYPASS_PREMIO_OB_MIN", "0.48"))

    # --- MOTOR DE STOP LOSS ESTRUTURAL & PROTEÇÃO POR DETERIORAÇÃO DE FLUXO ---
    sl_folga_6h_decimal: float = float(os.getenv("SL_FOLGA_6H_DECIMAL", "0.15"))
    sl_min_6h_pct: float = float(os.getenv("SL_MIN_6H_PCT", "0.016"))
    sl_max_6h_pct: float = float(os.getenv("SL_MAX_6H_PCT", "0.036"))
    sl_atr_mult: float = float(os.getenv("SL_ATR_MULT", "1.65"))
    sl_atr_teto_pct: float = float(os.getenv("SL_ATR_TETO_PCT", "0.036"))
    sl_expelir_3h_max_pct: float = float(os.getenv("SL_EXPELIR_3H_MAX_PCT", "0.080"))
    sl_expelir_ratio_3h: float = float(os.getenv("SL_EXPELIR_RATIO_3H", "2.2"))
    sl_fluxo_deterioracao_min_perda_pct: float = float(os.getenv("SL_FLUXO_MIN_PERDA_PCT", "0.0085"))
    sl_fluxo_tempo_min_seg: float = float(os.getenv("SL_FLUXO_TEMPO_MIN_SEG", "12.0"))
    tp_tempo_min_seg: float = float(os.getenv("TP_TEMPO_MIN_SEG", "600.0"))
    tp_tempo_reavaliacao_seg: float = float(os.getenv("TP_TEMPO_REAVALIACAO_SEG", "300.0"))

    parcial_stop_largo_gatilho_sl_pct: float = float(os.getenv("PARCIAL_STOP_LARGO_GATILHO_SL_PCT", "0.028"))
    parcial_gatilhos_queda: tuple[tuple[float, float], ...] = (
        (0.016, 0.35),
        (0.026, 0.35),
    )

    fluxo_queda_imb_max: float = float(os.getenv("FLUXO_QUEDA_IMB_MAX", "-0.12"))
    fluxo_queda_ob_max: float = float(os.getenv("FLUXO_QUEDA_OB_MAX", "-0.10"))
    fluxo_forca_imb_min: float = float(os.getenv("FLUXO_FORCA_IMB_MIN", "0.10"))
    fluxo_forca_ob_min: float = float(os.getenv("FLUXO_FORCA_OB_MIN", "0.10"))

    taxa_binance_compra: float = float(os.getenv("TAXA_BINANCE_COMPRA", "0.00075"))
    taxa_binance_venda: float = float(os.getenv("TAXA_BINANCE_VENDA", "0.00075"))

    @property
    def taxa_binance_total(self) -> float:
        return self.taxa_binance_compra + self.taxa_binance_venda

    modo_simulacao: bool = True
    binance_api_key: str = os.getenv("BINANCE_API_KEY", "").strip()
    binance_api_secret: str = os.getenv("BINANCE_API_SECRET", "").strip()

    min_volume_24h: float = float(os.getenv("MIN_VOLUME_24H", "500000"))
    max_volume_24h: float = float(os.getenv("MAX_VOLUME_24H", "8000000000"))
    min_alta_24h_pct: float = float(os.getenv("MIN_ALTA_24H_PCT", "0.0"))
    sweep_threshold: float = float(os.getenv("SWEEP_THRESHOLD", "20.0"))
    sweep_decaimento: float = float(os.getenv("SWEEP_DECAIMENTO", "0.985"))
    vwap_decaimento: float = float(os.getenv("VWAP_DECAIMENTO", "0.995"))
    adx_minimo: float = float(os.getenv("ADX_MINIMO", "25.0"))
    ob_pressao_alta_min: float = float(os.getenv("OB_PRESSAO_ALTA_MIN", "0.25"))

    lateral_var_1h_min: float = float(os.getenv("LATERAL_VAR_1H_MIN", "0.008"))
    lateral_var_3h_min: float = float(os.getenv("LATERAL_VAR_3H_MIN", "0.016"))
    di_spread_min_normal: float = float(os.getenv("DI_SPREAD_MIN_NORMAL", "2.0"))

    book_peso_top5: float = 0.75
    book_peso_6_a_10: float = 0.25
    pesos_niveis_book_10: tuple[float, ...] = (
        0.24, 0.18, 0.14, 0.11, 0.08,
        0.06, 0.055, 0.05, 0.045, 0.04,
    )

    trailing_ativacao_fixa: float = 0.0040
    trailing_recuo_base: float = float(os.getenv("TRAILING_RECUO_BASE", "0.0005"))

    perda_global_max_pct: float = float(os.getenv("PERDA_GLOBAL_MAX_PCT", "0.04"))
    pausa_global_24h_seg: float = 86400.0
    recompra_janela_24h_seg: float = float(os.getenv("RECOMPRA_JANELA_24H_SEG", "86400.0"))
    recompra_rapida_max_seg: float = float(os.getenv("RECOMPRA_RAPIDA_MAX_SEG", "1800.0"))
    max_perguntas_retorno_dias: int = 7

    banca_inicial: float = float(os.getenv("BANCA_INICIAL", "3000.0"))
    multiplicador_investimento: float = float(os.getenv("MULTIPLICADOR_INVESTIMENTO", "2.0"))
    max_watchers: int = int(os.getenv("MAX_WATCHERS", "50"))
    sleep_supervisor_seg: float = 0.50
    sleep_indicadores_seg: float = 0.65
    sleep_painel_seg: float = 3.0


CFG = Config()


# ==============================================================================
# 2. ESTADO COMPARTILHADO
# ==============================================================================
class BotState:
    def __init__(self, cfg: Config) -> None:
        now = time.time()
        self.stats: dict[str, Any] = {
            "banca": cfg.banca_inicial,
            "banca_inicio_dia": cfg.banca_inicial,
            "pico_dia": cfg.banca_inicial,
            "pico_global_referencia": cfg.banca_inicial,
            "data_dia": time.strftime("%Y-%m-%d"),
            "ts_inicio_operacao": now,
            "pico_patrimonio": cfg.banca_inicial,
            "patrimonio_atual": cfg.banca_inicial,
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
            "status": "Simulador WS | Momento + Qualidade Estrita + Filtro Exaustão + SL Estrutural",
            "ultima_tier": "QUALIDADE",
            "latencia": 0.0,
            "ram_pct": None,
            "top_gainers": [],
            "moeda_propicia": "Nenhuma no momento",
        }
        self.market_data: dict[str, dict[str, Any]] = {}
        self.price_history: dict[str, dict[str, list[float]]] = {}
        self.active_workers: dict[str, asyncio.Task[Any]] = {}
        self.indicators_cache: dict[str, dict[str, Any]] = {}
        self.cooldowns: dict[str, dict[str, Any]] = {}
        self.recompra_janelas_24h: dict[str, dict[str, Any]] = {}
        self.ws_tickers_cache: dict[str, dict[str, Any]] = {}
        self.positions: dict[str, dict[str, Any]] = {}
        self.timing_estado: dict[str, dict[str, Any]] = {}

        self.ultimo_minuto_registrado: dict[str, int] = {}
        self.ultimo_preco_periodo: dict[str, float] = {}
        self.ultimo_bloco_5m_dna: dict[str, int] = {}
        self.bloco_5m_estado: dict[str, list[Any]] = {}
        self.ohlcv_1h_3h_cache: dict[str, dict[str, Any]] = {}
        self.ohlcv_6h_cache: dict[str, dict[str, Any]] = {}
        self.ohlcv_5m_binance_cache: dict[str, dict[str, Any]] = {}
        self.imbalance_hist: dict[str, list[float]] = {}
        self.rsi_hist: dict[str, list[float]] = {}

        self.seed_em_andamento: set[str] = set()
        self.seed_6h_em_andamento: set[str] = set()
        self.seed_5m_em_andamento: set[str] = set()
        self.vwap_seed_em_andamento: set[str] = set()

        self.ultima_limpeza_hora_ts: float = 0.0
        self.ultimo_save_estado: float = 0.0
        self.inicio_sem_posicao: float = time.monotonic()

        self.db_conn: sqlite3.Connection | None = None
        self.db_lock = threading.Lock()
        self.estado_lock = threading.Lock()
        self.venda_lock = asyncio.Lock()

        self.telegram_app: Any = None
        self.chat_ids_conhecidos: set[str] = set()


STATE = BotState(CFG)


# ==============================================================================
# 3. UTILITÁRIOS, PERSISTÊNCIA E SQLITE 3D (COM MFE/MAE & TELEMETRIA DE ENTRADA)
# ==============================================================================
def formatar_preco(preco: float) -> str:
    val = float(preco or 0.0)
    if val <= 0.0:
        return "0.0000"
    if val < 0.01:
        return f"{val:.8f}"
    if val < 1.0:
        return f"{val:.6f}"
    return f"{val:.4f}"


def formatar_idade_seg(ts_evento: float | None, agora_ts: float | None = None) -> str:
    ts_e = float(ts_evento or 0.0)
    if ts_e <= 0.0:
        return "--"
    now = time.time() if agora_ts is None else float(agora_ts)
    delta = max(0.0, now - ts_e)
    if delta < 60.0:
        return f"{delta:.0f}s"
    if delta < 3600.0:
        return f"{delta / 60.0:.0f}m"
    return f"{delta / 3600.0:.1f}h"


def obter_ram_pct() -> float | None:
    if not PSUTIL_DISPONIVEL or psutil is None:
        return None
    try:
        return float(psutil.virtual_memory().percent)
    except Exception:
        return None


def calcular_pnl_liquido_binance(valor_usd: float, entry: float, exit_price: float) -> float:
    valor = float(valor_usd or 0.0)
    ent = max(float(entry or 0.0), 1e-9)
    sai = max(float(exit_price or 0.0), 0.0)
    if valor <= 0.0 or sai <= 0.0:
        return 0.0
    var_pct = (sai - ent) / ent
    bruto_usd = valor * var_pct
    taxas_usd = valor * (CFG.taxa_binance_compra + CFG.taxa_binance_venda * (1.0 + var_pct))
    return bruto_usd - taxas_usd


def resumo_juros_compostos() -> dict[str, float]:
    banca_atual = float(STATE.stats.get("banca", CFG.banca_inicial) or 0.0)
    lucro_liq = float(STATE.stats.get("lucro_liq", 0.0) or 0.0)
    base_sem_composto = max(0.0, CFG.banca_inicial + lucro_liq)
    efeito_composto_usd = banca_atual - base_sem_composto
    fator_banca = (banca_atual / CFG.banca_inicial) if CFG.banca_inicial > 0 else 1.0
    banca_ini_dia = max(float(STATE.stats.get("banca_inicio_dia", CFG.banca_inicial) or CFG.banca_inicial), 1e-9)
    lucro_dia_pct = ((banca_atual - banca_ini_dia) / banca_ini_dia) * 100.0
    inicio_op = float(STATE.stats.get("ts_inicio_operacao", time.time()) or time.time())
    dias_ativos = max(1.0 / 24.0, (time.time() - inicio_op) / 86400.0)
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


def _garantir_pasta() -> None:
    try:
        os.makedirs(CFG.pasta_registros, exist_ok=True)
    except Exception:
        pass


def _garantir_colunas_trades(conn: sqlite3.Connection) -> None:
    colunas_existentes = {row[1] for row in conn.execute("PRAGMA table_info(trades_moeda);").fetchall()}
    novas_colunas = {
        "mfe_pct": "REAL NOT NULL DEFAULT 0.0",
        "mae_pct": "REAL NOT NULL DEFAULT 0.0",
        "tempo_pico_seg": "REAL NOT NULL DEFAULT 0.0",
        "tempo_pior_seg": "REAL NOT NULL DEFAULT 0.0",
        "velocidade_entrada": "REAL NOT NULL DEFAULT 0.0",
        "dist_vwap_entrada_pct": "REAL NOT NULL DEFAULT 0.0",
        "adx_entrada": "REAL NOT NULL DEFAULT 0.0",
        "cvd_entrada": "REAL NOT NULL DEFAULT 0.0",
        "tipo_recompra": "TEXT NOT NULL DEFAULT 'COMPRA_NORMAL'",
        "score_exaustao": "REAL NOT NULL DEFAULT 0.0",
        "eh_parcial": "INTEGER NOT NULL DEFAULT 0",
    }
    for col, definicao in novas_colunas.items():
        if col not in colunas_existentes:
            conn.execute(f"ALTER TABLE trades_moeda ADD COLUMN {col} {definicao};")


def obter_db() -> sqlite3.Connection:
    with STATE.db_lock:
        if STATE.db_conn is not None:
            return STATE.db_conn
        _garantir_pasta()
        conn = sqlite3.connect(CFG.arquivo_db_3d, check_same_thread=False, timeout=15.0)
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
                mfe_pct REAL NOT NULL DEFAULT 0.0, mae_pct REAL NOT NULL DEFAULT 0.0,
                tempo_pico_seg REAL NOT NULL DEFAULT 0.0, tempo_pior_seg REAL NOT NULL DEFAULT 0.0,
                velocidade_entrada REAL NOT NULL DEFAULT 0.0, dist_vwap_entrada_pct REAL NOT NULL DEFAULT 0.0,
                adx_entrada REAL NOT NULL DEFAULT 0.0, cvd_entrada REAL NOT NULL DEFAULT 0.0,
                tipo_recompra TEXT NOT NULL DEFAULT 'COMPRA_NORMAL',
                score_exaustao REAL NOT NULL DEFAULT 0.0, eh_parcial INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        _garantir_colunas_trades(conn)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trades_sym_ts ON trades_moeda(symbol, ts);")
        conn.commit()
        STATE.db_conn = conn
        return conn


def registrar_janela_recompra_24h(
    symbol: str,
    ts_venda: float | None = None,
    preco_venda: float = 0.0,
    pnl_usd: float = 0.0,
    motivo_saida: str = "",
) -> None:
    now = time.time() if ts_venda is None else float(ts_venda)
    anterior = STATE.recompra_janelas_24h.get(symbol) or {}
    ciclos_anteriores = int(anterior.get("ciclos_concluidos", 0) or 0)
    perdas_seguidas = int(anterior.get("perdas_seguidas", 0) or 0)
    perdas_seguidas = (perdas_seguidas + 1) if pnl_usd < 0.0 else 0
    STATE.recompra_janelas_24h[symbol] = {
        "ts_venda": now,
        "ate": now + CFG.recompra_janela_24h_seg,
        "ciclos_concluidos": ciclos_anteriores + 1,
        "preco_venda": float(preco_venda or 0.0),
        "ultimo_pnl_usd": float(pnl_usd or 0.0),
        "ultimo_motivo": motivo_saida,
        "perdas_seguidas": perdas_seguidas,
    }


def consultar_modo_recompra_24h(symbol: str, agora_ts: float | None = None) -> tuple[bool, dict[str, Any] | None]:
    now = time.time() if agora_ts is None else float(agora_ts)
    info = STATE.recompra_janelas_24h.get(symbol)
    if not isinstance(info, dict):
        return False, None
    ate = float(info.get("ate", 0.0) or 0.0)
    if now <= ate:
        return True, info
    STATE.recompra_janelas_24h.pop(symbol, None)
    return False, None


def podar_janelas_recompra_expiradas(agora_ts: float | None = None) -> int:
    now = time.time() if agora_ts is None else float(agora_ts)
    expiradas = [
        sym
        for sym, info in list(STATE.recompra_janelas_24h.items())
        if not isinstance(info, dict) or now > float(info.get("ate", 0.0) or 0.0)
    ]
    for sym in expiradas:
        STATE.recompra_janelas_24h.pop(sym, None)
    return len(expiradas)


def _podar_cache_ohlcv() -> None:
    for cache in (STATE.ohlcv_1h_3h_cache, STATE.ohlcv_6h_cache, STATE.ohlcv_5m_binance_cache):
        if len(cache) > CFG.max_cache_ohlcv:
            ordenados = sorted(cache.items(), key=lambda kv: float((kv[1] or {}).get("ts", 0.0)))
            for sym, _ in ordenados[: max(0, len(cache) - CFG.max_cache_ohlcv)]:
                if sym not in STATE.active_workers and sym not in STATE.positions:
                    cache.pop(sym, None)
    for hist in (STATE.imbalance_hist, STATE.rsi_hist):
        if len(hist) > (CFG.max_cache_ohlcv * 2):
            for sym in list(hist.keys()):
                if sym not in STATE.active_workers and sym not in STATE.positions:
                    hist.pop(sym, None)
    agora_mono = time.monotonic()
    for sym in list(STATE.timing_estado.keys()):
        if (agora_mono - float((STATE.timing_estado.get(sym) or {}).get("ts_pronto", 0.0))) > (CFG.timing_expira_seg * 3.0):
            STATE.timing_estado.pop(sym, None)


def limpar_dados_antigos_3d(agora_ts: float | None = None, forcar_hora: bool = False) -> None:
    now = time.time() if agora_ts is None else agora_ts
    hoje_str = time.strftime("%Y-%m-%d", time.localtime(now))
    if STATE.stats.get("data_dia") != hoje_str:
        STATE.stats["data_dia"] = hoje_str
        banca_atual = float(STATE.stats.get("banca", CFG.banca_inicial) or CFG.banca_inicial)
        STATE.stats["banca_inicio_dia"] = banca_atual
        STATE.stats["pico_dia"] = banca_atual
    if not forcar_hora and (now - STATE.ultima_limpeza_hora_ts) < CFG.intervalo_limpeza_hora_seg:
        return
    STATE.ultima_limpeza_hora_ts = now
    corte = now - CFG.janela_historico_3d_seg
    podar_janelas_recompra_expiradas(now)
    _podar_cache_ohlcv()
    try:
        conn = obter_db()
        with STATE.db_lock:
            conn.execute("DELETE FROM periodos_moeda WHERE ts < ?", (corte,))
            conn.execute("DELETE FROM dna_watchers_5m WHERE ts < ?", (corte,))
            conn.execute("DELETE FROM trades_moeda WHERE ts < ?", (corte,))
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
    except Exception:
        STATE.stats["erros_db"] = int(STATE.stats.get("erros_db", 0)) + 1
    gc.collect()


def limpar_todos_registros_3d() -> int:
    conn = obter_db()
    with STATE.db_lock:
        c_per = conn.execute("SELECT COUNT(*) FROM periodos_moeda").fetchone()[0]
        c_dna = conn.execute("SELECT COUNT(*) FROM dna_watchers_5m").fetchone()[0]
        c_tr = conn.execute("SELECT COUNT(*) FROM trades_moeda").fetchone()[0]
        for tbl in ("periodos_moeda", "dna_watchers_5m", "trades_moeda"):
            conn.execute(f"DELETE FROM {tbl};")
        conn.commit()
    for d in (
        STATE.cooldowns,
        STATE.recompra_janelas_24h,
        STATE.timing_estado,
        STATE.ultimo_minuto_registrado,
        STATE.ultimo_preco_periodo,
        STATE.ultimo_bloco_5m_dna,
        STATE.bloco_5m_estado,
        STATE.ohlcv_1h_3h_cache,
        STATE.ohlcv_6h_cache,
        STATE.ohlcv_5m_binance_cache,
        STATE.imbalance_hist,
        STATE.rsi_hist,
    ):
        d.clear()
    gc.collect()
    return int(c_per + c_dna + c_tr)


def _escrever_json_atomico(caminho: str, payload: dict[str, Any]) -> None:
    tmp_path = f"{caminho}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, caminho)


def salvar_estado(forcar: bool = False) -> None:
    agora = time.monotonic()
    if not forcar and (agora - STATE.ultimo_save_estado) < 10.0:
        return
    with STATE.estado_lock:
        STATE.ultimo_save_estado = agora
        try:
            payload = {
                "instancia_id": CFG.instancia_id,
                "ambiente": "simulacao_ws",
                "simulacao": CFG.modo_simulacao,
                "multiplicador_investimento": CFG.multiplicador_investimento,
                "max_carteiras": CFG.max_posicoes_simultaneas,
                "valor_trade_base_usd": CFG.valor_trade_base_usd,
                "dimensionamento_qualidade": {
                    "REPIQUE": CFG.mult_repique,
                    "PADRAO": CFG.mult_padrao,
                    "PREMIO": CFG.mult_premio,
                },
                "sl_modo": "ESTRUTURAL_E_FLUXO_CONFIRMADO",
                "sl_atr_mult": CFG.sl_atr_mult,
                "sl_min_pct": CFG.sl_min_6h_pct,
                "sl_max_pct": CFG.sl_atr_teto_pct,
                "sl_expelir_3h_max_pct": CFG.sl_expelir_3h_max_pct,
                "tp_tempo_min_seg": CFG.tp_tempo_min_seg,
                "tp_tempo_reavaliacao_seg": CFG.tp_tempo_reavaliacao_seg,
                "perda_global_max_pct": CFG.perda_global_max_pct,
                "vwap_bypass_max_pct": CFG.vwap_bypass_max_pct,
                "atualizado_em": time.strftime("%Y-%m-%d %H:%M:%S"),
                "stats": STATE.stats,
                "recompra_janela_24h_seg": CFG.recompra_janela_24h_seg,
                "recompra_janelas_24h": STATE.recompra_janelas_24h,
                "posicoes_abertas_qtd": len(STATE.positions),
                "positions": STATE.positions,
            }
            _escrever_json_atomico(CFG.arquivo_estado, payload)
        except Exception:
            pass


# ==============================================================================
# 4. INDICADORES, SEED OHLCV E ANÁLISE DE BOOK
# ==============================================================================
def wilder_smoothing(data: Any, period: int) -> np.ndarray:
    arr = np.asarray(data, dtype=float)
    if len(arr) < period:
        return np.array([float(np.mean(arr))] if len(arr) else [0.0])
    result = np.zeros_like(arr)
    result[period - 1] = np.mean(arr[:period])
    alpha = 1.0 / period
    inv_alpha = 1.0 - alpha
    for i in range(period, len(arr)):
        result[i] = result[i - 1] * inv_alpha + arr[i] * alpha
    return result[period - 1 :]


def calcular_ema(data: Any, period: int = 7) -> float:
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


def calcular_bollinger(close_arr: Any, preco_atual: float) -> tuple[float, float, float, float, bool]:
    arr = np.asarray(close_arr, dtype=float)
    if len(arr) < 5:
        return preco_atual, preco_atual * 1.02, preco_atual * 0.98, 0.04, False
    janela = arr[-min(len(arr), CFG.bb_periodo) :]
    media = float(np.mean(janela))
    std = float(np.std(janela))
    upper = media + CFG.bb_desvio * std
    lower = max(1e-9, media - CFG.bb_desvio * std)
    return media, upper, lower, (upper - lower) / max(media, 1e-9), bool(preco_atual >= upper)


def registrar_imbalance_historico(symbol: str, imb_val: float) -> None:
    lista = STATE.imbalance_hist.setdefault(symbol, [])
    lista.append(float(np.clip(imb_val, -1.0, 1.0)))
    if len(lista) > CFG.imbalance_hist_max:
        del lista[: -CFG.imbalance_hist_max]


def registrar_rsi_historico(symbol: str, rsi_val: float) -> None:
    lista = STATE.rsi_hist.setdefault(symbol, [])
    lista.append(float(np.clip(rsi_val, 0.0, 100.0)))
    if len(lista) > 32:
        del lista[:-32]


def calcular_stoch_rsi_reativo(symbol: str, rsi_atual: float) -> tuple[float, float, float, str]:
    lista = list(STATE.rsi_hist.get(symbol) or [])
    if not lista or abs(lista[-1] - float(rsi_atual)) > 1e-6:
        lista.append(float(rsi_atual))
    if len(lista) < 3:
        return 50.0, 50.0, 0.0, "NEUTRO"
    arr = np.asarray(lista, dtype=float)
    n_win = min(len(arr), max(3, CFG.stoch_rsi_periodo))
    k_series = []
    start_idx = max(0, len(arr) - (CFG.stoch_rsi_smooth_k + CFG.stoch_rsi_smooth_d + 2))
    for i in range(start_idx, len(arr)):
        janela = arr[max(0, i - n_win + 1) : i + 1]
        r_min, r_max = float(np.min(janela)), float(np.max(janela))
        denom = max(r_max - r_min, 1e-6)
        k_series.append(float(np.clip(((arr[i] - r_min) / denom) * 100.0, 0.0, 100.0)))
    k_arr = np.asarray(k_series, dtype=float)
    k_smooth = float(np.mean(k_arr[-min(len(k_arr), CFG.stoch_rsi_smooth_k) :]))
    k_prev = float(np.mean(k_arr[-min(len(k_arr), CFG.stoch_rsi_smooth_k + 1) : -1])) if len(k_arr) > 1 else k_smooth
    d_smooth = float(np.mean(k_arr[-min(len(k_arr), CFG.stoch_rsi_smooth_d) :]))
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


def imbalance_bate_com_historico(symbol: str, imb_atual: float) -> bool:
    lista = STATE.imbalance_hist.get(symbol) or []
    if len(lista) < 4:
        return False
    med_hist, max_hist = float(np.mean(lista)), float(np.max(lista))
    return (imb_atual >= CFG.imbalance_ouro_min and med_hist >= 0.15) or (
        max_hist >= 0.45 and imb_atual >= med_hist * 0.85
    )


def get_indicators(d: dict[str, list[float]], md: dict[str, Any] | None = None, symbol: str | None = None) -> dict[str, Any] | None:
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

    ema7_atual = calcular_ema(close, 7)
    ema21_atual = calcular_ema(close, 21)

    ema7_hist = d.get("ema7")
    ema7_ant = (
        float(ema7_hist[-CFG.ema7_slope_lookback])
        if (isinstance(ema7_hist, list) and len(ema7_hist) >= CFG.ema7_slope_lookback)
        else (calcular_ema(close[: -CFG.ema7_slope_lookback], 7) if len(close) > CFG.ema7_slope_lookback else ema7_atual)
    )
    ema7_slope_pct = (ema7_atual - ema7_ant) / max(abs(ema7_ant), 1e-9)

    ema21_hist = d.get("ema21")
    ema21_ant = (
        float(ema21_hist[-CFG.ema21_slope_lookback])
        if (isinstance(ema21_hist, list) and len(ema21_hist) >= CFG.ema21_slope_lookback)
        else (calcular_ema(close[: -CFG.ema21_slope_lookback], 21) if len(close) > CFG.ema21_slope_lookback else ema21_atual)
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
        "ema7_inclinada": ema7_slope_pct >= CFG.ema7_slope_min_pct,
        "ema21_slope_pct": float(ema21_slope_pct),
        "ema21_inclinada": ema21_slope_pct >= CFG.ema21_slope_min_pct,
        "bb_media": bb_media,
        "bb_upper": bb_upper,
        "bb_lower": bb_lower,
        "bb_largura_pct": bb_largura_pct,
        "bb_acima_sup": bb_acima_sup,
        "imbalance": imbalance,
        "taxa_trade_pct": CFG.taxa_binance_compra,
        "taxa_trade_roundtrip_pct": CFG.taxa_binance_total,
    }


def estimar_volatilidade_1h_3h_e_atr(symbol: str, preco_atual: float, ind: dict[str, Any] | None) -> tuple[float, float, float]:
    preco = max(float(preco_atual), 1e-9)
    atr_pct = max(float((ind or {}).get("atr", 0.0)), 0.0) / preco
    hist = STATE.price_history.get(symbol) or {}
    closes = hist.get("close") or []
    if len(closes) >= 2:
        c_arr = np.asarray(closes[-CFG.janela_historico_ram :], dtype=float)
        vol_local_pct = float((np.max(c_arr) - np.min(c_arr)) / max(float(c_arr[0]), 1e-9))
    else:
        vol_local_pct = atr_pct * 3.0
    seed = STATE.ohlcv_1h_3h_cache.get(symbol)
    if seed:
        var_1h_pct = max(vol_local_pct, float(seed.get("var_1h_pct", 0.0)))
        var_3h_pct = max(var_1h_pct, float(seed.get("var_3h_pct", 0.0)))
        atr_pct = max(atr_pct, float(seed.get("atr_pct", 0.0)))
    else:
        var_1h_pct = vol_local_pct
        var_3h_pct = vol_local_pct * 1.5
    return float(max(0.0, var_1h_pct)), float(max(0.0, var_3h_pct)), float(max(0.0, atr_pct))


def calcular_pressao_book_10_niveis(bids: list[Any], asks: list[Any]) -> tuple[float, float, float, float, int]:
    niveis = min(len(CFG.pesos_niveis_book_10), max(1, CFG.book_depth_ws))
    pesos = np.asarray(CFG.pesos_niveis_book_10[:niveis], dtype=float)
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
        pressao_ponderada = (CFG.book_peso_top5 * imb_top5) + (CFG.book_peso_6_a_10 * imb_6_10)
    else:
        pressao_ponderada = imb_top5
    bids_top5 = sum(float(bids[i][1] or 0.0) for i in range(min(5, len(bids))))
    asks_top5 = sum(float(asks[i][1] or 0.0) for i in range(min(5, len(asks))))
    ob_pressao_top5 = float(np.clip((bids_top5 - asks_top5) / (bids_top5 + asks_top5 + 1e-9), -1.0, 1.0))
    return float(np.clip(pressao_ponderada, -1.0, 1.0)), ob_pressao_top5, vol_bids_n, vol_asks_n, niveis


def analisar_incerteza_book(md: dict[str, Any] | None, bids: list[Any] | None = None, asks: list[Any] | None = None) -> dict[str, Any]:
    md = md or {}
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ob_10n = float(md.get("ob_pressao", ob_top5))
    vol_b = float(md.get("ob_vol_bids", 0.0))
    vol_a = float(md.get("ob_vol_asks", 0.0))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)

    livro_raso = ((vol_b + vol_a) < CFG.book_raso_vol_min) or (spread_pct > CFG.max_spread_entrada_pct * 0.80)
    iceberg_suspeito = abs(ob_top5 - ob_10n) >= CFG.book_iceberg_divergencia_max
    cvd_positivo = (float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))) > 0.0
    ratio_ask_bid = (vol_a / max(vol_b, 1e-9)) if vol_b > 0 else 999.0
    absorcao_ativa = cvd_positivo and (ratio_ask_bid >= CFG.book_absorcao_ask_ratio_max) and (ob_top5 < 0.15)

    parede_anomala = False
    if bids and asks and len(bids) >= 3 and len(asks) >= 3:
        b1 = float(bids[0][1] or 0.0)
        b_rest = sum(float(x[1] or 0.0) for x in bids[1:5]) / 4.0
        a1 = float(asks[0][1] or 0.0)
        a_rest = sum(float(x[1] or 0.0) for x in asks[1:5]) / 4.0
        if (b_rest > 0 and b1 > b_rest * 4.0) or (a_rest > 0 and a1 > a_rest * 4.0):
            parede_anomala = True

    nivel_incerteza = 0.0
    motivos: list[str] = []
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

    return {"incerteza": float(np.clip(nivel_incerteza, 0.0, 1.0)), "motivos": motivos}


def obter_vwap_atual(md: dict[str, Any] | None, hist: dict[str, list[float]] | None) -> float:
    vol_sum, pv_sum = float((md or {}).get("vol_sum", 0.0)), float((md or {}).get("pv_sum", 0.0))
    if vol_sum > 0.0 and pv_sum > 0.0 and md is not None:
        vwap = pv_sum / vol_sum
        md["vwap"] = vwap
        return vwap
    closes = (hist or {}).get("close") or []
    return float(np.mean(closes[-CFG.janela_historico_ram :])) if closes else 0.0


async def semear_vwap_binance(exchange: Any, symbol: str) -> None:
    if symbol in STATE.vwap_seed_em_andamento:
        return
    STATE.vwap_seed_em_andamento.add(symbol)
    try:
        ohlcv = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, timeframe="1m", limit=30), timeout=8.0)
        md = STATE.market_data.get(symbol)
        if not ohlcv or md is None:
            return
        pv_sum = vol_sum = 0.0
        for c in ohlcv:
            high, low, close, vol = float(c[2] or 0.0), float(c[3] or 0.0), float(c[4] or 0.0), float(c[5] or 0.0)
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
        STATE.vwap_seed_em_andamento.discard(symbol)


async def buscar_historico_1h_3h_binance(exchange: Any, symbol: str) -> dict[str, Any] | None:
    agora = time.monotonic()
    cached = STATE.ohlcv_1h_3h_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 900.0:
        return cached
    if symbol in STATE.seed_em_andamento:
        return cached
    STATE.seed_em_andamento.add(symbol)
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
        c_1h, h_1h, l_1h = closes[-12:], highs[-12:], lows[-12:]
        min_1h, max_1h = float(np.min(l_1h)), float(np.max(h_1h))
        min_3h, max_3h = float(np.min(lows)), float(np.max(highs))
        tr = np.maximum(highs[1:] - lows[1:], np.maximum(np.abs(highs[1:] - closes[:-1]), np.abs(lows[1:] - closes[:-1])))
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
        STATE.ohlcv_1h_3h_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        STATE.seed_em_andamento.discard(symbol)


async def buscar_menor_baixa_6h_binance(exchange: Any, symbol: str) -> dict[str, Any] | None:
    agora = time.monotonic()
    cached = STATE.ohlcv_6h_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 900.0:
        return cached
    if symbol in STATE.seed_6h_em_andamento:
        return cached
    STATE.seed_6h_em_andamento.add(symbol)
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
        STATE.ohlcv_6h_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        STATE.seed_6h_em_andamento.discard(symbol)


async def buscar_5m_binance_autorizada(exchange: Any, symbol: str) -> dict[str, Any] | None:
    agora = time.monotonic()
    cached = STATE.ohlcv_5m_binance_cache.get(symbol)
    if cached and (agora - float(cached.get("ts", 0.0))) < 120.0:
        return cached
    if symbol in STATE.seed_5m_em_andamento:
        return cached
    STATE.seed_5m_em_andamento.add(symbol)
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
        tr = np.maximum(highs[1:] - lows[1:], np.maximum(np.abs(highs[1:] - closes[:-1]), np.abs(lows[1:] - closes[:-1])))
        atr_5m_pct = float(np.mean(tr[-10:]) / max(fechamento_5m, 1e-9)) if len(tr) >= 1 else 0.0
        info = {"ts": agora, "var_5m_pct": float((fechamento_5m - abertura_5m) / abertura_5m), "atr_5m_pct": atr_5m_pct}
        STATE.ohlcv_5m_binance_cache[symbol] = info
        _podar_cache_ohlcv()
        return info
    except Exception:
        return cached
    finally:
        STATE.seed_5m_em_andamento.discard(symbol)


def atualizar_bloco_5m_em_tempo_real(symbol: str, preco: float, agora_ts: float | None = None) -> None:
    now = time.time() if agora_ts is None else agora_ts
    preco_f = float(preco or 0.0)
    if preco_f <= 0.0:
        return
    bloco_5m = int(now // 300)
    estado = STATE.bloco_5m_estado.get(symbol)
    if estado is None or estado[0] != bloco_5m:
        STATE.bloco_5m_estado[symbol] = [bloco_5m, preco_f, 0.0, 0.0]
        return
    _, preco_ini, min_var, max_var = estado
    var_atual = (preco_f - preco_ini) / max(preco_ini, 1e-9)
    if var_atual < min_var:
        estado[2] = var_atual
    if var_atual > max_var:
        estado[3] = var_atual


def registrar_dna_watcher_5m(symbol: str, preco: float, ind: dict[str, Any] | None, md: dict[str, Any] | None, agora_ts: float) -> None:
    atualizar_bloco_5m_em_tempo_real(symbol, preco, agora_ts)
    bloco_5m = int(agora_ts // 300)
    estado = STATE.bloco_5m_estado.get(symbol)
    if not estado:
        return
    bloco_ant, preco_ini, min_var_5m, max_var_5m = estado
    if bloco_5m == bloco_ant or STATE.ultimo_bloco_5m_dna.get(symbol) == bloco_ant:
        return
    STATE.bloco_5m_estado[symbol] = [bloco_5m, preco, 0.0, 0.0]
    STATE.ultimo_bloco_5m_dna[symbol] = bloco_ant
    var_5m_pct = (preco - preco_ini) / max(preco_ini, 1e-9)
    var_1h_pct, _, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, preco, ind)
    atr_1h_pct = atr_pct
    try:
        conn = obter_db()
        with STATE.db_lock:
            row = conn.execute(
                "SELECT AVG(atr_pct) FROM dna_watchers_5m WHERE symbol = ? AND ts >= ?;",
                (symbol, agora_ts - 3600.0),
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
                    symbol, agora_ts, bloco_ant, preco_ini, preco, var_5m_pct,
                    min_var_5m, max_var_5m, atr_pct, atr_1h_pct,
                    atr_equiparado_pct, var_1h_pct,
                    float(md_d.get("ob_pressao_top5", md_d.get("ob_pressao", 0.0))),
                    float(md_d.get("sweep", 0.0)),
                ),
            )
            conn.commit()
    except Exception:
        STATE.stats["erros_db"] = int(STATE.stats.get("erros_db", 0)) + 1


def registrar_periodo_moeda(symbol: str, preco: float, ind: dict[str, Any] | None, md: dict[str, Any] | None, agora_ts: float) -> None:
    preco_f = float(preco or 0.0)
    if preco_f <= 0.0:
        return
    registrar_dna_watcher_5m(symbol, preco_f, ind, md, agora_ts)
    periodo_idx = int(agora_ts // 60)
    if STATE.ultimo_minuto_registrado.get(symbol) == periodo_idx:
        return
    STATE.ultimo_minuto_registrado[symbol] = periodo_idx
    preco_ant = float(STATE.ultimo_preco_periodo.get(symbol, preco_f))
    STATE.ultimo_preco_periodo[symbol] = preco_f
    var_periodo_pct = ((preco_f - preco_ant) / max(preco_ant, 1e-9)) if preco_ant > 0 else 0.0
    estado_ciclo = "POSICAO" if symbol in STATE.positions else "WATCHER"
    var_1h_pct, var_3h_pct, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, preco_f, ind)
    md_d, ind_d = md or {}, ind or {}
    ob_10n = float(md_d.get("ob_pressao", 0.0))
    try:
        conn = obter_db()
        with STATE.db_lock:
            conn.execute(
                """
                INSERT INTO periodos_moeda (
                    symbol, ts, periodo_idx, estado_ciclo, preco, var_periodo_pct,
                    var_1h_pct, var_3h_pct, atr_pct, ob_top5, ob_10n, sweep, adx, ema7, vwap
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    symbol, agora_ts, periodo_idx, estado_ciclo, preco_f, var_periodo_pct,
                    var_1h_pct, var_3h_pct, atr_pct,
                    float(md_d.get("ob_pressao_top5", ob_10n)), ob_10n,
                    float(md_d.get("sweep", 0.0)), float(ind_d.get("adx", 0.0)),
                    float(ind_d.get("ema7", preco_f)), float(md_d.get("vwap", preco_f)),
                ),
            )
            conn.commit()
    except Exception:
        STATE.stats["erros_db"] = int(STATE.stats.get("erros_db", 0)) + 1


# ==============================================================================
# 5. MÓDULO A: DETECTOR DE MOMENTO, EXAUSTÃO, RECOMPRA 24H E QUALIDADE ESTRITA
# ==============================================================================
def detectar_momento_e_exaustao(
    symbol: str,
    preco_atual: float,
    md: dict[str, Any],
    ind: dict[str, Any],
    vwap_atual: float,
) -> dict[str, Any]:
    """
    Detector rápido independente do ADX:
    - Velocidade e aceleração do preço nos últimos ticks
    - Eficiência da agressão compradora (CVD subindo sem preço avançar = absorção/topo)
    - Distância do preço em relação à EMA7 e VWAP
    - Novas máximas sem continuidade
    - Score de exaustão (0 a 100)
    """
    preco = max(float(preco_atual or 0.0), 1e-9)
    hist = STATE.price_history.get(symbol) or {}
    closes = [float(x) for x in (hist.get("close") or []) if float(x) > 0.0]

    vel_recente = 0.0
    vel_anterior = 0.0
    aceleracao = 0.0
    novas_max_sem_cont = False

    if len(closes) >= 6:
        c = np.asarray(closes[-8:], dtype=float)
        vel_recente = float((c[-1] - c[-3]) / max(c[-3], 1e-9))
        vel_anterior = float((c[-3] - c[-6]) / max(c[-6], 1e-9))
        aceleracao = vel_recente - vel_anterior
        pico_local = float(np.max(c[:-1]))
        # Fez topo local há 1-2 ticks mas já está devolvendo abaixo do pico
        novas_max_sem_cont = (pico_local > float(c[0]) * 1.002) and (c[-1] < pico_local * 0.9988)
    elif len(closes) >= 2:
        vel_recente = float((closes[-1] - closes[0]) / max(closes[0], 1e-9))

    ema7 = float(ind.get("ema7", preco) or preco)
    dist_ema7_pct = (preco - ema7) / max(ema7, 1e-9)
    dist_vwap_pct = ((preco - vwap_atual) / max(vwap_atual, 1e-9)) if vwap_atual > 0.0 else 0.0

    buy_v, sell_v = float(md.get("buy", 0.0)), float(md.get("sell", 0.0))
    cvd = buy_v - sell_v
    total_vol = buy_v + sell_v
    agressao = (buy_v / total_vol) if total_vol > 0.0 else 0.5
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    incerteza = float(md.get("book_incerteza", 0.0) or 0.0)
    alertas_book = set(md.get("book_alertas") or [])
    srsi_k = float(ind.get("stoch_rsi_k", 50.0))
    srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    bb_acima = bool(ind.get("bb_acima_sup", False))

    # Absorção de compra / divergência de esforço vs resultado:
    # Agressão forte e CVD positivo, mas preço parado ou recuando
    eficiencia_baixa = (cvd > 0.0 and agressao >= 0.58) and (vel_recente <= 0.00015)
    absorcao_venda_ativa = (ob_top5 >= 0.12) and (vel_recente >= 0.0) and (aceleracao >= -0.0002)

    score_exaustao = 0.0
    if dist_vwap_pct > CFG.vwap_dist_max_pct:
        score_exaustao += min(28.0, ((dist_vwap_pct - CFG.vwap_dist_max_pct) / 0.015) * 28.0)
    if dist_ema7_pct > CFG.ema7_esticado_max_pct * 0.65:
        score_exaustao += min(24.0, ((dist_ema7_pct - CFG.ema7_esticado_max_pct * 0.65) / 0.010) * 24.0)
    if bb_acima:
        score_exaustao += 14.0
    if aceleracao < -0.0004 and dist_ema7_pct > 0.004:
        score_exaustao += 16.0
    if novas_max_sem_cont:
        score_exaustao += 15.0
    if eficiencia_baixa or "ABSORCAO" in alertas_book:
        score_exaustao += 16.0
    if srsi_diag == "EXAUSTAO_REATIVA" or srsi_k >= 88.0:
        score_exaustao += 15.0
    if incerteza >= 0.45:
        score_exaustao += 10.0

    score_exaustao = float(np.clip(score_exaustao, 0.0, 100.0))
    retomando_movimento = (vel_recente > 0.0) and (aceleracao >= -0.00015) and not novas_max_sem_cont
    esticado = (dist_vwap_pct > CFG.vwap_bypass_max_pct) or (dist_ema7_pct > CFG.ema7_esticado_max_pct)

    return {
        "velocidade": float(vel_recente),
        "aceleracao": float(aceleracao),
        "dist_ema7_pct": float(dist_ema7_pct),
        "dist_vwap_pct": float(dist_vwap_pct),
        "score_exaustao": score_exaustao,
        "esticado": bool(esticado),
        "retomando": bool(retomando_movimento),
        "absorcao_ok": bool(absorcao_venda_ativa),
        "eficiencia_baixa": bool(eficiencia_baixa),
        "novas_max_sem_cont": bool(novas_max_sem_cont),
        "cvd": float(cvd),
        "agressao": float(agressao),
    }


def avaliar_recompra_24h(
    symbol: str,
    preco_atual: float,
    md: dict[str, Any],
    ind: dict[str, Any],
    momento: dict[str, Any],
    agora_ts: float,
) -> tuple[str, dict[str, Any] | None]:
    """
    Diferencia a janela de 24h em 3 estados:
    - COMPRA_NORMAL: fora da janela de 24h
    - RECOMPRA_RAPIDA: retomando força logo após pequena correção (<30m), sem exaustão
    - RECOMPRA_NORMAL: estrutura recuperada, fluxo comprador e preço bem localizado
    - RECOMPRA_BLOQUEADA: moeda esticada, enfraquecida ou em distribuição
    """
    ativa, info = consultar_modo_recompra_24h(symbol, agora_ts)
    if not ativa or not info:
        return "COMPRA_NORMAL", None

    ts_venda = float(info.get("ts_venda", 0.0) or 0.0)
    idade_venda_seg = max(0.0, agora_ts - ts_venda)
    preco_venda = float(info.get("preco_venda", 0.0) or 0.0)
    perdas_seguidas = int(info.get("perdas_seguidas", 0) or 0)

    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ema7 = float(ind.get("ema7", preco_atual) or preco_atual)
    ema21 = float(ind.get("ema21", preco_atual) or preco_atual)
    estrutura_ok = (preco_atual >= ema7 >= ema21) and bool(ind.get("ema7_inclinada", False))

    # Bloqueio se esticada, exausta, fluxo fraco ou sequência de perdas recentes sem estrutura sólida
    if (
        momento["esticado"]
        or momento["score_exaustao"] >= CFG.exaustao_max_padrao
        or momento["cvd"] <= 0.0
        or ob_top5 < CFG.timing_book_top5_min
        or (perdas_seguidas >= 2 and not estrutura_ok)
    ):
        return "RECOMPRA_BLOQUEADA", info

    # Recompra rápida: pouco tempo após saída, preço não disparou longe da venda, absorção e retomada confirmadas
    dist_venda_pct = abs(preco_atual - preco_venda) / max(preco_venda, 1e-9) if preco_venda > 0.0 else 0.0
    if (
        idade_venda_seg <= CFG.recompra_rapida_max_seg
        and dist_venda_pct <= 0.015
        and momento["retomando"]
        and momento["velocidade"] >= CFG.velocidade_min_bypass
        and momento["score_exaustao"] <= 40.0
        and perdas_seguidas == 0
    ):
        return "RECOMPRA_RAPIDA", info

    # Recompra normal: estrutura recuperada e preço bem localizado
    if estrutura_ok and momento["dist_vwap_pct"] <= CFG.vwap_dist_max_pct and momento["agressao"] >= CFG.agressao_compra_min:
        return "RECOMPRA_NORMAL", info

    return "RECOMPRA_BLOQUEADA", info


def avaliar_bypass_perfis(
    md: dict[str, Any] | None,
    ind: dict[str, Any] | None = None,
    symbol: str | None = None,
    preco_atual: float = 0.0,
    vwap_atual: float = 0.0,
    momento: dict[str, Any] | None = None,
) -> dict[str, bool]:
    md, ind = md or {}, ind or {}
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    sweep = float(md.get("sweep", 0.0))
    cvd = float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    if preco_atual <= 0.0 and symbol:
        closes = (STATE.price_history.get(symbol) or {}).get("close") or []
        if closes:
            preco_atual = float(closes[-1])
    if vwap_atual <= 0.0:
        vwap_atual = float(md.get("vwap", 0.0) or 0.0)

    mom = momento or detectar_momento_e_exaustao(symbol or "", preco_atual, md, ind, vwap_atual)
    dist_vwap_pct = float(mom["dist_vwap_pct"])

    # Bypass exige: fluxo positivo, spread controlado, preço NÃO esticado, SEM exaustão e retomada/aceleração ativa
    base_ok = (
        cvd > 0.0
        and spread_pct <= CFG.max_spread_entrada_pct
        and dist_vwap_pct <= CFG.vwap_bypass_max_pct
        and not mom["esticado"]
        and mom["score_exaustao"] < CFG.exaustao_max_entrada
        and mom["retomando"]
        and mom["velocidade"] >= CFG.velocidade_min_bypass
    )
    adx = float(ind.get("adx", 0.0))
    ema7 = float(ind.get("ema7", preco_atual))
    ema21 = float(ind.get("ema21", preco_atual))
    ema_alinhada = (
        ema7 > 0.0 and ema21 > 0.0
        and preco_atual >= ema7 >= ema21
        and bool(ind.get("ema7_inclinada", False))
        and bool(ind.get("ema21_inclinada", False))
    )
    srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    srsi_k = float(ind.get("stoch_rsi_k", 50.0))
    srsi_delta = float(ind.get("stoch_rsi_delta", 0.0))

    premio_ok = (
        base_ok
        and sweep >= CFG.sweep_threshold * CFG.bypass_premio_sweep_mult
        and ob_top5 >= CFG.bypass_premio_ob_min
        and adx >= CFG.adx_minimo
        and ema_alinhada
        and mom["score_exaustao"] <= CFG.exaustao_max_premio
        and mom["velocidade"] >= CFG.velocidade_min_premio
        and mom["aceleracao"] >= 0.0
    )
    padrao_ok = (
        base_ok
        and sweep >= CFG.sweep_threshold * CFG.bypass_padrao_sweep_mult
        and ob_top5 >= CFG.bypass_padrao_ob_min
        and ema_alinhada
        and adx >= CFG.adx_minimo * 0.85
        and mom["score_exaustao"] <= CFG.exaustao_max_padrao
    )
    repique_ok = (
        base_ok
        and ob_top5 >= CFG.timing_book_top5_min
        and mom["absorcao_ok"]
        and (
            (sweep >= CFG.sweep_threshold * CFG.bypass_repique_sweep_mult and ob_top5 >= CFG.bypass_repique_ob_min)
            or (srsi_diag == "REVERSAO_ALTA_REATIVA" or (srsi_k <= 32.0 and srsi_delta > 2.0))
        )
    )
    return {
        "PREMIO": bool(premio_ok),
        "PADRAO": bool(padrao_ok),
        "REPIQUE": bool(repique_ok),
    }


def calcular_score_qualidade_entrada(
    symbol: str,
    md: dict[str, Any],
    ind: dict[str, Any],
    preco_atual: float,
    vwap_atual: float,
    momento: dict[str, Any] | None = None,
    tipo_recompra: str = "COMPRA_NORMAL",
) -> tuple[str, float, float]:
    """
    Classifica a qualidade da entrada (REPIQUE, PADRAO, PREMIO) combinando:
    1) Score contínuo (0 a 100) com penalização por exaustão
    2) Requisitos mínimos estruturais obrigatórios por categoria (sem promoção automática só por score)
    3) Bloqueio de promoção automática para PREMIO em recompra apenas por Sweep isolado
    """
    mom = momento or detectar_momento_e_exaustao(symbol, preco_atual, md, ind, vwap_atual)
    bp = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=preco_atual, vwap_atual=vwap_atual, momento=mom)

    buy_v, sell_v = float(md.get("buy", 0.0)), float(md.get("sell", 0.0))
    cvd = buy_v - sell_v
    agressao = (buy_v / (buy_v + sell_v)) if (buy_v + sell_v) > 0.0 else 0.5
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    sweep = float(md.get("sweep", 0.0))
    adx = float(ind.get("adx", 0.0))
    p_di, m_di = float(ind.get("p_di", 0.0)), float(ind.get("m_di", 0.0))
    ema7, ema21 = float(ind.get("ema7", preco_atual)), float(ind.get("ema21", preco_atual))
    ema_alinhada = (
        ema7 > 0.0 and ema21 > 0.0
        and preco_atual >= ema7 >= ema21
        and bool(ind.get("ema7_inclinada", False))
        and bool(ind.get("ema21_inclinada", False))
    )
    vwap_bem_localizado = (vwap_atual <= 0.0) or (0.0 <= mom["dist_vwap_pct"] <= CFG.vwap_dist_max_pct)
    incerteza = float(md.get("book_incerteza", 0.0) or 0.0)
    srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    exaustao = float(mom["score_exaustao"])

    score = 0.0
    score += 20.0 if ema_alinhada else (8.0 if preco_atual >= ema7 else 0.0)
    score += 18.0 if (adx >= CFG.adx_minimo and (p_di - m_di) >= CFG.di_spread_min_normal) else (9.0 if adx >= CFG.adx_minimo * 0.85 else 0.0)
    score += 17.0 if (cvd > 0.0 and agressao >= CFG.agressao_compra_min and not mom["eficiencia_baixa"]) else (6.0 if cvd > 0.0 else 0.0)
    score += 15.0 if vwap_bem_localizado else (5.0 if mom["dist_vwap_pct"] <= CFG.vwap_bypass_max_pct else 0.0)
    score += 15.0 if ob_top5 >= CFG.bypass_padrao_ob_min else (8.0 if ob_top5 >= CFG.timing_book_top5_min else 0.0)
    score += 15.0 if (mom["retomando"] and mom["aceleracao"] >= 0.0 and incerteza < 0.40) else (6.0 if mom["retomando"] else 0.0)
    score -= exaustao * 0.35
    score = float(np.clip(score, 0.0, 100.0))

    eh_recompra = tipo_recompra in ("RECOMPRA_RAPIDA", "RECOMPRA_NORMAL")

    # Requisitos mínimos obrigatórios para PREMIO:
    # Tendência forte + aceleração confirmada + continuidade do fluxo + baixa exaustão
    req_premio = (
        score >= 78.0
        and ema_alinhada
        and adx >= CFG.adx_minimo
        and (p_di - m_di) >= CFG.di_spread_min_normal
        and cvd > 0.0
        and agressao >= CFG.agressao_compra_min
        and ob_top5 >= CFG.bypass_premio_ob_min
        and sweep >= CFG.sweep_threshold * 2.0
        and mom["velocidade"] >= CFG.velocidade_min_premio
        and mom["aceleracao"] >= 0.0
        and exaustao <= CFG.exaustao_max_premio
        and not mom["esticado"]
    )
    # Em recompra, não permite PREMIO apenas por explosão de Sweep: exige estrutura impecável e score >= 84
    if eh_recompra:
        req_premio = req_premio and (score >= 84.0) and vwap_bem_localizado

    if req_premio or (bp["PREMIO"] and score >= 78.0 and not eh_recompra):
        return "PREMIO", score, CFG.mult_premio

    # Requisitos mínimos obrigatórios para PADRAO:
    # Tendência positiva + fluxo comprador consistente + preço bem localizado + sem exaustão relevante
    req_padrao = (
        score >= 62.0
        and ema_alinhada
        and adx >= CFG.adx_minimo * 0.85
        and cvd > 0.0
        and agressao >= CFG.agressao_compra_min
        and ob_top5 >= CFG.ob_pressao_alta_min
        and vwap_bem_localizado
        and mom["retomando"]
        and exaustao <= CFG.exaustao_max_padrao
        and srsi_diag != "EXAUSTAO_REATIVA"
    )
    if req_padrao or (bp["PADRAO"] and score >= 62.0):
        return "PADRAO", score, CFG.mult_padrao

    # Caso contrário: REPIQUE (recuperação/retomada com absorção e mão conservadora 1.0x)
    return "REPIQUE", score, CFG.mult_repique


def calcular_valor_trade_por_qualidade(qualidade: str) -> tuple[float, float]:
    mult_map = {
        "REPIQUE": CFG.mult_repique,
        "PADRAO": CFG.mult_padrao,
        "PREMIO": CFG.mult_premio,
    }
    mult = float(mult_map.get(qualidade, CFG.mult_repique))
    valor = CFG.valor_trade_base_usd * mult
    if CFG.valor_trade_max_usd > 0.0:
        valor = min(valor, CFG.valor_trade_max_usd)
    return float(max(0.0, valor)), mult


# ==============================================================================
# 6. MÓDULO B: STOP ESTRUTURAL, TRAILING DINÂMICO, PARCIAIS E FECHAMENTO
# ==============================================================================
def calcular_sl_estrutural_e_filtro_3h(symbol: str, preco_compra: float, ind: dict[str, Any]) -> tuple[float, float, bool]:
    """
    Motor de Stop Loss estrutural (Priority 2):
    - Reduz dependência do piso fixo de 2,5% usando estrutura real de preço
      (suporte da EMA21, banda inferior de Bollinger, mínima recente e ATR),
      limitado pelo teto máximo de risco.
    """
    entry = max(float(preco_compra or 0.0), 1e-9)
    seed_3h = STATE.ohlcv_1h_3h_cache.get(symbol) or {}
    seed_5m = STATE.ohlcv_5m_binance_cache.get(symbol) or {}
    _, vol_3h_est, atr_pct = estimar_volatilidade_1h_3h_e_atr(symbol, entry, ind)
    atr_base_pct = max(atr_pct, float(seed_5m.get("atr_5m_pct", 0.0) or 0.0))

    sl_atr_pct = (atr_base_pct * CFG.sl_atr_mult) if atr_base_pct > 0.0 else CFG.sl_min_6h_pct

    # Distâncias estruturais abaixo do preço de entrada
    candidatos_estruturais: list[float] = []
    ema21 = float(ind.get("ema21", 0.0) or 0.0)
    if 0.0 < ema21 < entry:
        candidatos_estruturais.append(((entry - ema21) / entry) * 1.15)

    bb_lower = float(ind.get("bb_lower", 0.0) or 0.0)
    if 0.0 < bb_lower < entry:
        candidatos_estruturais.append(((entry - bb_lower) / entry) * 1.05)

    min_1h = float(seed_3h.get("min_1h", 0.0) or 0.0)
    if 0.0 < min_1h < entry:
        candidatos_estruturais.append(((entry - min_1h) / entry) * 1.10)

    min_6h = float((STATE.ohlcv_6h_cache.get(symbol) or {}).get("min_6h", 0.0) or 0.0)
    if 0.0 < min_6h < entry:
        candidatos_estruturais.append(((entry - min_6h) / entry) * (1.0 + CFG.sl_folga_6h_decimal))

    if candidatos_estruturais:
        # Usa suporte estrutural mais próximo que respeite a folga mínima de ruído (ATR)
        estrutural_pct = min(candidatos_estruturais)
        sl_base_pct = max(sl_atr_pct, estrutural_pct)
    else:
        sl_base_pct = sl_atr_pct

    teto_sl = max(CFG.sl_atr_teto_pct, CFG.sl_max_6h_pct)
    sl_pct = float(np.clip(sl_base_pct, CFG.sl_min_6h_pct, teto_sl))

    min_3h = float(seed_3h.get("min_3h", 0.0) or 0.0)
    vol_3h_pct = max(vol_3h_est, (entry - min_3h) / entry) if (0.0 < min_3h < entry) else vol_3h_est
    expelir_sl = vol_3h_pct >= CFG.sl_expelir_3h_max_pct or (
        vol_3h_pct > (sl_pct * CFG.sl_expelir_ratio_3h) and vol_3h_pct > teto_sl
    )
    return sl_pct, float(vol_3h_pct), bool(expelir_sl)


def validar_sinal_entrada(
    symbol: str,
    md: dict[str, Any],
    ind: dict[str, Any],
    preco_atual: float,
    vwap_atual: float,
    tem_outras_opcoes: bool = False,
    momento: dict[str, Any] | None = None,
) -> bool:
    mom = momento or detectar_momento_e_exaustao(symbol, preco_atual, md, ind, vwap_atual)

    # Filtro de exaustão global: nunca compra movimento esticado ou em exaustão severa
    if mom["esticado"] or mom["score_exaustao"] >= CFG.exaustao_max_entrada:
        return False

    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    if spread_pct > CFG.max_spread_entrada_pct:
        return False
    imb_atual = float(ind.get("imbalance", md.get("imbalance", 0.0)))
    if imb_atual <= CFG.imbalance_muito_negativo:
        return False

    buy_v, sell_v = float(md.get("buy", 0.0)), float(md.get("sell", 0.0))
    cvd = buy_v - sell_v
    agressao_compra = (buy_v / (buy_v + sell_v)) if (buy_v + sell_v) > 0.0 else 0.5
    dist_vwap_pct = float(mom["dist_vwap_pct"])

    # Filtro de volatilidade 1h/3h sempre aplicado (inclusive antes de bypass)
    var_1h_pct, var_3h_pct, _ = estimar_volatilidade_1h_3h_e_atr(symbol, preco_atual, ind)
    if var_1h_pct < CFG.lateral_var_1h_min or var_3h_pct < CFG.lateral_var_3h_min:
        return False

    bp = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=preco_atual, vwap_atual=vwap_atual, momento=mom)
    bypass_forte = bool(bp["PADRAO"] or bp["PREMIO"])
    if bypass_forte:
        return bool(cvd > 0.0 and dist_vwap_pct <= CFG.vwap_bypass_max_pct and mom["retomando"])

    if tem_outras_opcoes and float(md.get("sweep", 0.0)) < CFG.sweep_threshold * 1.1:
        return False

    if not (cvd > 0.0 and agressao_compra >= CFG.agressao_compra_min and dist_vwap_pct <= CFG.vwap_dist_max_pct):
        return False

    sweep = float(md.get("sweep", 0.0))
    ob_pressao = float(md.get("ob_pressao", 0.0))
    ob_top5 = float(md.get("ob_pressao_top5", ob_pressao))
    adx, rsi, stoch = float(ind.get("adx", 0.0)), float(ind.get("rsi", 50.0)), float(ind.get("stoch", 50.0))
    stoch_rsi_k = float(ind.get("stoch_rsi_k", 50.0))
    stoch_rsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
    p_di, m_di = float(ind.get("p_di", 0.0)), float(ind.get("m_di", 0.0))
    ema7, ema21 = float(ind.get("ema7", preco_atual)), float(ind.get("ema21", preco_atual))
    ema7_ok = ema7 > 0.0 and preco_atual >= ema7 and bool(ind.get("ema7_inclinada", False)) and float(ind.get("ema7_slope_pct", 0.0)) >= CFG.ema7_slope_min_pct
    ema21_ok = ema21 <= 0.0 or (preco_atual >= ema21 and bool(ind.get("ema21_inclinada", False)) and float(ind.get("ema21_slope_pct", 0.0)) >= CFG.ema21_slope_min_pct)
    vwap_ok = vwap_atual <= 0.0 or preco_atual >= vwap_atual
    rsi_ok = rsi > 55.0 and (stoch_rsi_diag != "EXAUSTAO_REATIVA" or stoch_rsi_k < 88.0)

    imb_faixa_acompanhada = (CFG.imbalance_faixa_min <= imb_atual < CFG.imbalance_ouro_min) and (vwap_ok and ema7_ok and rsi_ok)
    if not (imb_faixa_acompanhada or imb_atual >= CFG.imbalance_ouro_min):
        return False

    return bool(
        vwap_ok
        and ema7_ok
        and ema21_ok
        and (adx >= CFG.adx_minimo and (p_di - m_di) >= CFG.di_spread_min_normal)
        and sweep >= CFG.sweep_threshold
        and rsi_ok
        and stoch < 80.0
        and ob_top5 >= CFG.ob_pressao_alta_min * 0.85
        and ob_pressao >= CFG.ob_pressao_alta_min * 0.5
        and mom["retomando"]
    )


def analista_timing_entrada(
    symbol: str,
    bid: float,
    md: dict[str, Any],
    ind: dict[str, Any],
    vwap_atual: float,
    agora_mono: float,
    momento: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    preco = max(float(bid or 0.0), 1e-9)
    mom = momento or detectar_momento_e_exaustao(symbol, preco, md, ind, vwap_atual)
    bp = avaliar_bypass_perfis(md, ind, symbol=symbol, preco_atual=preco, vwap_atual=vwap_atual, momento=mom)

    # Bypass agora exige confirmação explícita de retomada/aceleração do preço e ausência de exaustão
    if (bp["PADRAO"] or bp["PREMIO"]) and mom["retomando"] and mom["velocidade"] >= CFG.velocidade_min_bypass:
        STATE.timing_estado.pop(symbol, None)
        return True, "BYPASS_ACELERACAO_OK"

    estado = STATE.timing_estado.get(symbol)
    if estado is None:
        STATE.timing_estado[symbol] = {"ts_pronto": agora_mono, "preco_ref": preco, "preco_min": preco, "teve_recuo": False}
        return False, "AGUARDANDO_JANELA"

    idade = agora_mono - float(estado.get("ts_pronto", agora_mono))
    preco_ref = max(float(estado.get("preco_ref", preco)), 1e-9)
    preco_min = min(float(estado.get("preco_min", preco)), preco)
    estado["preco_min"] = preco_min
    if CFG.timing_recuo_min_pct <= ((preco_ref - preco_min) / preco_ref) <= CFG.timing_recuo_max_pct:
        estado["teve_recuo"] = True

    if idade > CFG.timing_expira_seg:
        STATE.timing_estado[symbol] = {"ts_pronto": agora_mono, "preco_ref": preco, "preco_min": preco, "teve_recuo": False}
        return False, "REANCORADO"
    if idade < CFG.timing_janela_min_seg:
        return False, "OBSERVANDO"

    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ob_10n = float(md.get("ob_pressao", ob_top5))
    spread_pct = float(md.get("spread_pct", 0.0) or 0.0)
    cvd = float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))
    ema7 = float(ind.get("ema7", preco))

    estrutura_ok = (vwap_atual <= 0.0 or preco >= vwap_atual * 0.998) and (preco >= ema7 * 0.997)
    book_firme = ob_top5 >= CFG.timing_book_top5_min and ob_10n >= CFG.timing_book_10n_min and spread_pct <= CFG.max_spread_entrada_pct
    if idade <= CFG.timing_janela_max_seg:
        if estrutura_ok and book_firme and cvd > 0.0 and preco >= preco_min and mom["retomando"]:
            STATE.timing_estado.pop(symbol, None)
            return True, "ABSORCAO_RECUO_OK" if estado.get("teve_recuo") else "TIMING_CURTO_OK"
        return False, "AGUARDANDO_ABSORCAO"
    if estrutura_ok and book_firme and cvd > 0.0 and mom["retomando"]:
        STATE.timing_estado.pop(symbol, None)
        return True, "RETOMADA_CURTA_OK"
    return False, "AGUARDANDO_RETOMADA"


def capital_em_uso() -> float:
    return sum(float((p or {}).get("valor_usd", 0.0)) for p in STATE.positions.values())


def saldo_disponivel_composto() -> float:
    return max(0.0, float(STATE.stats.get("banca", CFG.banca_inicial) or 0.0) - capital_em_uso())


def obter_preco_venda_seguro(symbol: str, pos: dict[str, Any], agora_mono: float) -> tuple[float, str, float]:
    closes = (STATE.price_history.get(symbol) or {}).get("close") or []
    ultimo_tick = float((pos or {}).get("ultimo_tick_mono", 0.0) or 0.0)
    if closes and (ultimo_tick <= 0.0 or (agora_mono - ultimo_tick) <= CFG.stale_tick_seg):
        preco = float(closes[-1])
        if preco > 0.0:
            return preco, "WS_BOOK", max(0.0, agora_mono - ultimo_tick)
    tk = STATE.ws_tickers_cache.get(symbol) or {}
    preco_tk = float(tk.get("last") or tk.get("close") or tk.get("bid") or 0.0)
    if preco_tk > 0.0:
        return preco_tk, "TICKER_FALLBACK", max(0.0, agora_mono - ultimo_tick)
    if closes and float(closes[-1]) > 0.0:
        return float(closes[-1]), "WS_STALE", max(0.0, agora_mono - ultimo_tick)
    return float((pos or {}).get("entry", 0.0)), "ENTRY_FALLBACK", max(0.0, agora_mono - ultimo_tick)


def calcular_pnl_nao_realizado(agora_mono: float | None = None) -> float:
    now_m = time.monotonic() if agora_mono is None else agora_mono
    pnl_aberto = 0.0
    for sym, pos in list(STATE.positions.items()):
        if not pos:
            continue
        bid, _, _ = obter_preco_venda_seguro(sym, pos, now_m)
        entry = float(pos.get("entry", 0.0) or 0.0)
        if bid > 0 and entry > 0:
            pnl_aberto += calcular_pnl_liquido_binance(pos.get("valor_usd", 0.0), entry, bid)
    return pnl_aberto


def _calcular_recuo_trailing_dinamico(symbol: str, bid: float, pico_pct: float) -> float:
    """
    Trailing dinâmico (Priority 4):
    - Adapta o recuo ao tamanho do lucro já conquistado E à força/velocidade/exaustão atual.
    - Se o movimento ainda acelera com fluxo forte, dá um pouco mais de espaço;
      se mostra exaustão ou desaceleração no topo, aperta o recuo para proteger o lucro.
    """
    if pico_pct <= 0.0040:
        base = 0.0005
    elif pico_pct <= 0.0060:
        base = 0.0010
    elif pico_pct <= 0.0120:
        base = 0.0016
    elif pico_pct <= 0.0250:
        base = 0.0022
    else:
        base = 0.0028

    md = STATE.market_data.get(symbol) or {}
    ind = STATE.indicators_cache.get(symbol) or {}
    vwap_atual = obter_vwap_atual(md, STATE.price_history.get(symbol))
    mom = detectar_momento_e_exaustao(symbol, bid, md, ind, vwap_atual)

    if mom["score_exaustao"] >= 60.0 or mom["novas_max_sem_cont"]:
        return max(0.0004, base * 0.65)
    if mom["velocidade"] >= CFG.velocidade_min_premio and mom["aceleracao"] > 0.0 and mom["cvd"] > 0.0:
        return min(0.0040, base * 1.25)
    return base


def _snapshot_fluxo_tick(symbol: str, bid: float, pos: dict[str, Any]) -> dict[str, Any]:
    md = STATE.market_data.get(symbol) or {}
    ind = STATE.indicators_cache.get(symbol) or {}
    cvd = float(md.get("buy", 0.0)) - float(md.get("sell", 0.0))
    imb = float(ind.get("imbalance", md.get("imbalance", 0.0)))
    ob_top5 = float(md.get("ob_pressao_top5", md.get("ob_pressao", 0.0)))
    ema7 = float(ind.get("ema7", bid) or bid)
    prev_bid = float(pos.get("ultimo_bid_eval", bid) or bid)
    delta_bid = bid - prev_bid
    pos["ultimo_bid_eval"] = bid
    perdeu_ema7 = bid < (ema7 * 0.9985)
    return {
        "queda_forte": imb <= CFG.fluxo_queda_imb_max and ob_top5 <= CFG.fluxo_queda_ob_max and cvd <= 0.0 and delta_bid <= 0.0,
        "deterioracao_estrutural": (imb <= CFG.fluxo_queda_imb_max or ob_top5 <= CFG.fluxo_queda_ob_max) and cvd < 0.0 and perdeu_ema7 and delta_bid <= 0.0,
        "forca_alta": imb >= CFG.fluxo_forca_imb_min and ob_top5 >= CFG.fluxo_forca_ob_min and cvd > 0.0 and delta_bid >= 0.0,
    }


def _reavaliar_2_ticks(symbol: str, bid: float, pos: dict[str, Any], chave_estado: str, modo_alvo: str) -> str:
    snap = _snapshot_fluxo_tick(symbol, bid, pos)
    pend = pos.get(chave_estado)
    queda_atual = snap["queda_forte"] or snap["deterioracao_estrutural"]
    if not isinstance(pend, dict):
        pos[chave_estado] = {"tick1_queda": queda_atual, "tick1_forca": snap["forca_alta"], "ts": time.monotonic()}
        return "AGUARDANDO_TICK2"
    t1_queda = bool(pend.get("tick1_queda", False))
    t1_forca = bool(pend.get("tick1_forca", False))
    pos.pop(chave_estado, None)
    if modo_alvo == "QUEDA":
        return "CONFIRMADO_QUEDA" if (t1_queda and queda_atual) else ("CONFIRMADO_FORCA" if (t1_forca or snap["forca_alta"]) else "INCERTO")
    return "CONFIRMADO_FORCA" if (t1_forca and snap["forca_alta"]) else ("CONFIRMADO_QUEDA" if (t1_queda or queda_atual) else "INCERTO")


def calcular_lockdown_e_expulsao_3d(symbol: str, pnl_usd: float, var_pct: float) -> tuple[float, str]:
    corte_3d = time.time() - CFG.janela_historico_3d_seg
    perdas_3d = 0
    piores_perdas_pct = []
    prejuizo_acumulado_3d = 0.0
    try:
        conn = obter_db()
        with STATE.db_lock:
            rows = conn.execute(
                "SELECT pnl_usd, pnl_pct FROM trades_moeda WHERE symbol = ? AND ts >= ? AND eh_parcial = 0 AND pnl_usd < 0 ORDER BY ts DESC LIMIT 12;",
                (symbol, corte_3d),
            ).fetchall()
        for pnl_u, pnl_p in rows:
            perdas_3d += 1
            prejuizo_acumulado_3d += abs(float(pnl_u or 0.0))
            piores_perdas_pct.append(abs(min(0.0, float(pnl_p or 0.0))))
    except Exception:
        STATE.stats["erros_db"] = int(STATE.stats.get("erros_db", 0)) + 1
    perda_atual_pct = abs(min(0.0, float(var_pct)))
    perda_atual_usd = abs(min(0.0, float(pnl_usd)))
    maior_perda_pct = max([perda_atual_pct, *piores_perdas_pct]) if (perda_atual_pct > 0 or piores_perdas_pct) else 0.0
    expulsa_3d = perdas_3d >= 3 or (perdas_3d >= 2 and (prejuizo_acumulado_3d >= 25.0 or maior_perda_pct >= 0.022)) or perda_atual_usd >= 20.0
    if expulsa_3d:
        return CFG.janela_historico_3d_seg, "EXPULSA_3D"
    return 900.0, ("LUCRO_LOCK" if pnl_usd > 0 else "SL_LOCK")


def reanalisar_e_registrar_trade(
    symbol: str,
    pos: dict[str, Any],
    bid_saida: float,
    pnl_usd: float,
    motivo: str,
    eh_parcial: bool = False,
) -> dict[str, Any]:
    now = time.time()
    entry = float(pos["entry"])
    var_pct = (float(bid_saida) - entry) / max(entry, 1e-9)
    rapido_stop = 1 if ("STOP_LOSS" in motivo and var_pct <= -0.012) else 0
    try:
        conn = obter_db()
        with STATE.db_lock:
            conn.execute(
                """
                INSERT INTO trades_moeda (
                    symbol, ts, tier, entry, exit_price, valor_usd, pnl_usd, pnl_pct,
                    pico_pct, sl_usado_pct, trail_ativacao_pct, trail_recuo_pct,
                    motivo_saida, rapido_stop, mfe_pct, mae_pct, tempo_pico_seg, tempo_pior_seg,
                    velocidade_entrada, dist_vwap_entrada_pct, adx_entrada, cvd_entrada,
                    tipo_recompra, score_exaustao, eh_parcial
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    symbol,
                    now,
                    str(pos.get("qualidade", pos.get("perfil", "REPIQUE"))),
                    entry,
                    float(bid_saida),
                    float(pos.get("valor_usd", CFG.valor_trade_base_usd)),
                    float(pnl_usd),
                    float(var_pct),
                    float(pos.get("pico_pct", 0.0)),
                    float(pos.get("sl_pct", CFG.sl_atr_teto_pct)),
                    CFG.trailing_ativacao_fixa,
                    float(pos.get("recuo_trailing_pct", CFG.trailing_recuo_base)),
                    motivo,
                    rapido_stop,
                    float(pos.get("mfe_pct", pos.get("pico_pct", 0.0))),
                    float(pos.get("mae_pct", 0.0)),
                    float(pos.get("tempo_pico_seg", 0.0)),
                    float(pos.get("tempo_pior_seg", 0.0)),
                    float(pos.get("velocidade_entrada", 0.0)),
                    float(pos.get("dist_vwap_entrada_pct", 0.0)),
                    float(pos.get("adx_entrada", 0.0)),
                    float(pos.get("cvd_entrada", 0.0)),
                    str(pos.get("modo_entrada", "COMPRA_NORMAL")),
                    float(pos.get("score_exaustao_entrada", 0.0)),
                    1 if eh_parcial else 0,
                ),
            )
            conn.commit()
    except Exception:
        STATE.stats["erros_db"] = int(STATE.stats.get("erros_db", 0)) + 1
    if eh_parcial:
        return {"lockdown_seg": 0.0, "tipo_cd": "PARCIAL"}
    dur_cd, tipo_cd = calcular_lockdown_e_expulsao_3d(symbol, pnl_usd, var_pct)
    return {"lockdown_seg": dur_cd, "tipo_cd": tipo_cd}


def encerrar_watcher(symbol: str) -> None:
    task = STATE.active_workers.pop(symbol, None)
    if task and not task.done():
        task.cancel()
    for d in (
        STATE.market_data,
        STATE.price_history,
        STATE.indicators_cache,
        STATE.timing_estado,
        STATE.ultimo_minuto_registrado,
        STATE.ultimo_preco_periodo,
        STATE.ultimo_bloco_5m_dna,
        STATE.bloco_5m_estado,
    ):
        d.pop(symbol, None)


def moeda_em_cooldown(symbol: str, agora: float | None = None) -> bool:
    info = STATE.cooldowns.get(symbol)
    if not info:
        return False
    now = time.time() if agora is None else agora
    if now < float(info.get("ate", 0.0)):
        return True
    STATE.cooldowns.pop(symbol, None)
    return False


def registrar_cooldown_venda(symbol: str, duracao_seg: float, tipo_cd: str) -> None:
    agora = time.time()
    STATE.cooldowns[symbol] = {"ate": agora + float(duracao_seg), "duracao": float(duracao_seg), "motivo": tipo_cd}


async def _executar_saida_parcial_queda(symbol: str, pos: dict[str, Any], bid: float, origem_preco: str, idx_gatilho: int, gatilho_pct: float, frac_venda: float, agora_ts: float) -> bool:
    async with STATE.venda_lock:
        if symbol not in STATE.positions:
            return False
        parciais_feitas = set(pos.get("parciais_sl_feitas") or [])
        if idx_gatilho in parciais_feitas:
            return False
        valor_restante = float(pos.get("valor_usd", 0.0) or 0.0)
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

        # Acumula o PNL da parcial na operação; win/loss será contabilizado UMA única vez no encerramento final
        pos["pnl_parcial_acumulado_usd"] = float(pos.get("pnl_parcial_acumulado_usd", 0.0) or 0.0) + pnl_parte

        STATE.stats["banca"] = max(0.0, float(STATE.stats.get("banca", CFG.banca_inicial) or 0.0) + pnl_parte)
        STATE.stats["lucro_liq"] = float(STATE.stats.get("lucro_liq", 0.0) or 0.0) + pnl_parte
        motivo_parcial = f"PARCIAL_SL_{idx_gatilho + 1}_-{gatilho_pct * 100:.1f}%"
        reanalisar_e_registrar_trade(symbol, {**pos, "valor_usd": valor_venda}, bid, pnl_parte, motivo_parcial, eh_parcial=True)
        STATE.stats["ultima_venda"] = f"{symbol} ({motivo_parcial} {frac_venda * 100:.0f}%) ${pnl_parte:+.2f} @ {formatar_preco(bid)} [{origem_preco}]"
        STATE.stats["ts_ultima_venda"] = agora_ts
        STATE.stats["status"] = f"[SIM] Parcial {symbol} ({motivo_parcial}) ${pnl_parte:+.2f} | rest=${novo_restante:.2f}"
        salvar_estado(forcar=True)
        return novo_restante < 1.0


async def avaliar_e_atualizar_posicao(symbol: str, bid: float, pos: dict[str, Any], agora_mono: float, agora_ts: float | None = None) -> tuple[bool, float, str]:
    now_ts = time.time() if agora_ts is None else agora_ts
    entry = float(pos["entry"])
    var_pct = (bid - entry) / max(entry, 1e-9)
    tempo_aberta = max(0.0, agora_mono - float(pos.get("ts_compra_mono", agora_mono)))

    # Atualiza MFE (maior lucro potencial) e MAE (maior prejuízo potencial) com timestamps
    if var_pct > float(pos.get("mfe_pct", 0.0)):
        pos["mfe_pct"] = var_pct
        pos["tempo_pico_seg"] = tempo_aberta
    if var_pct < float(pos.get("mae_pct", 0.0)):
        pos["mae_pct"] = var_pct
        pos["tempo_pior_seg"] = tempo_aberta

    pico_pct = max(float(pos.get("pico_pct", 0.0)), var_pct)
    pos["pico_pct"] = pico_pct

    if pico_pct >= CFG.trailing_ativacao_fixa:
        pos["trailing_ativo"] = True
        recuo_atual = _calcular_recuo_trailing_dinamico(symbol, bid, pico_pct)
        pos["recuo_trailing_pct"] = recuo_atual
        preco_trailing = entry * (1.0 + (pico_pct - recuo_atual))
        if preco_trailing > float(pos.get("sl", 0.0)):
            pos["sl"] = preco_trailing
            pos["sl_pct_efetivo"] = (preco_trailing - entry) / entry

    # Proteção antecipada por deterioração confirmada do fluxo (evita devolver vários pequenos lucros)
    if (
        not pos.get("trailing_ativo")
        and tempo_aberta >= CFG.sl_fluxo_tempo_min_seg
        and var_pct <= -CFG.sl_fluxo_deterioracao_min_perda_pct
    ):
        if _reavaliar_2_ticks(symbol, bid, pos, "sl_fluxo_det", "QUEDA") == "CONFIRMADO_QUEDA":
            pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
            return True, pnl_usd, "STOP_FLUXO_DETERIORADO"

    sl_inicial_pct = float(pos.get("sl_base_pct", pos.get("sl_pct", CFG.sl_atr_teto_pct)))
    if (not pos.get("trailing_ativo")) and sl_inicial_pct >= CFG.parcial_stop_largo_gatilho_sl_pct and var_pct < 0.0:
        parciais_feitas = set(pos.get("parciais_sl_feitas") or [])
        for idx, (gatilho_pct, frac_venda) in enumerate(CFG.parcial_gatilhos_queda):
            if idx in parciais_feitas:
                continue
            if abs(var_pct) >= gatilho_pct:
                if _reavaliar_2_ticks(symbol, bid, pos, f"parcial_sl_{idx}", "QUEDA") == "CONFIRMADO_QUEDA":
                    zerou = await _executar_saida_parcial_queda(symbol, pos, bid, str(pos.get("origem_preco", "WS_BOOK")), idx, gatilho_pct, frac_venda, now_ts)
                    if zerou:
                        return True, 0.0, "PARCIAL_ZEROU"
                break

    ultimo_check_tp = float(pos.get("tp_tempo_ultimo_check_mono", 0.0) or 0.0)
    ciclo_tp = int(pos.get("tp_tempo_ultimo_ciclo", 0) or 0)
    pode_checar_tp = (tempo_aberta >= CFG.tp_tempo_min_seg and ciclo_tp == 0) or (
        ciclo_tp > 0 and (agora_mono - ultimo_check_tp) >= CFG.tp_tempo_reavaliacao_seg
    )
    if (not pos.get("trailing_ativo")) and pode_checar_tp:
        if var_pct < CFG.taxa_binance_total:
            pos["tp_tempo_ultimo_ciclo"] = max(1, ciclo_tp + 1)
            pos["tp_tempo_ultimo_check_mono"] = agora_mono
        else:
            veredito_tp = _reavaliar_2_ticks(symbol, bid, pos, "reav_tp_tick1", "FORCA")
            if veredito_tp != "AGUARDANDO_TICK2":
                ciclo_tp += 1
                pos["tp_tempo_ultimo_ciclo"] = ciclo_tp
                pos["tp_tempo_ultimo_check_mono"] = agora_mono
                if veredito_tp == "CONFIRMADO_QUEDA":
                    pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
                    if pnl_usd > 0.0:
                        return True, pnl_usd, f"TP_TEMPO_{10 + (ciclo_tp - 1) * 5}M_REVERSAO"

    if bid <= float(pos.get("sl", 0.0)):
        pnl_usd = calcular_pnl_liquido_binance(pos["valor_usd"], entry, bid)
        if pos.get("trailing_ativo"):
            return True, pnl_usd, ("TRAILING" if pnl_usd > 0 else "TRAILING_TAXA")
        return True, pnl_usd, "STOP_LOSS"

    return False, 0.0, ""


async def executar_fechamento_posicao(symbol: str, pos: dict[str, Any], bid: float, origem_preco: str, pnl_usd: float, motivo: str, agora_ts: float) -> bool:
    async with STATE.venda_lock:
        if symbol not in STATE.positions:
            return False
        pnl_parcial_acum = float(pos.get("pnl_parcial_acumulado_usd", 0.0) or 0.0)
        pnl_operacao_total = pnl_parcial_acum + (0.0 if motivo == "PARCIAL_ZEROU" else pnl_usd)

        # Contabiliza win/loss UMA única vez por operação completa (somando parciais + saída final)
        if pnl_operacao_total > 0.0:
            STATE.stats["win"] += 1
        else:
            STATE.stats["loss"] += 1

        if motivo != "PARCIAL_ZEROU":
            STATE.stats["banca"] = max(0.0, float(STATE.stats.get("banca", CFG.banca_inicial) or 0.0) + pnl_usd)
            STATE.stats["lucro_liq"] = float(STATE.stats.get("lucro_liq", 0.0) or 0.0) + pnl_usd
            param = reanalisar_e_registrar_trade(symbol, pos, bid, pnl_usd, motivo, eh_parcial=False)
            registrar_cooldown_venda(symbol, param.get("lockdown_seg", 900.0), param.get("tipo_cd", "LOCK"))
            registrar_janela_recompra_24h(symbol, agora_ts, preco_venda=bid, pnl_usd=pnl_operacao_total, motivo_saida=motivo)
            STATE.stats["ultima_venda"] = f"{symbol} ({motivo}) ${pnl_operacao_total:+.2f} @ {formatar_preco(bid)} [{origem_preco}]"
            STATE.stats["ts_ultima_venda"] = agora_ts
        else:
            registrar_janela_recompra_24h(symbol, agora_ts, preco_venda=bid, pnl_usd=pnl_operacao_total, motivo_saida=motivo)

        STATE.positions.pop(symbol, None)
        encerrar_watcher(symbol)
        if not STATE.positions:
            STATE.inicio_sem_posicao = time.monotonic()
        STATE.stats["status"] = (
            f"[SIM] Vendeu {symbol} ({motivo}) ${pnl_operacao_total:+.2f} "
            f"| ent={formatar_preco(pos['entry'])} sai={formatar_preco(bid)} "
            f"MFE={float(pos.get('mfe_pct', 0.0)) * 100:+.2f}% MAE={float(pos.get('mae_pct', 0.0)) * 100:+.2f}%"
        )
        salvar_estado(forcar=True)
        return True


async def varrer_saidas_posicoes(agora_mono: float, agora_ts: float, via_watchdog: bool = False) -> None:
    for symbol in list(STATE.positions.keys()):
        pos = STATE.positions.get(symbol)
        if not pos:
            continue
        bid, origem_preco, stale_s = obter_preco_venda_seguro(symbol, pos, agora_mono)
        pos["origem_preco"] = origem_preco
        pos["stale_s"] = round(stale_s, 1)
        if bid <= 0:
            continue
        fechou, pnl_usd, motivo = await avaliar_e_atualizar_posicao(symbol, bid, pos, agora_mono, agora_ts)
        if fechou:
            motivo_final = f"WD_{motivo}" if via_watchdog else motivo
            await executar_fechamento_posicao(symbol, pos, bid, origem_preco, pnl_usd, motivo_final, agora_ts)


# ==============================================================================
# 7. STREAMS WS, WATCHERS E SUPERVISOR (FLUXO EM 6 ETAPAS)
# ==============================================================================
def criar_exchange() -> Any:
    params: dict[str, Any] = {
        "enableRateLimit": False,
        "options": {"defaultType": "spot", "watchOrderBookLimit": CFG.book_depth_ws},
    }
    if CFG.binance_api_key:
        params["apiKey"] = CFG.binance_api_key
    if CFG.binance_api_secret:
        params["secret"] = CFG.binance_api_secret
    exchange = ccxt.binance(params)
    try:
        exchange.set_sandbox_mode(False)
    except Exception:
        pass
    return exchange


def _filtrar_tickers_usdt(tickers: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(tickers, dict):
        return {}
    return {s: tk for s, tk in tickers.items() if isinstance(s, str) and s.endswith("/USDT") and isinstance(tk, dict)}


async def stream_tickers_ws(exchange: Any) -> None:
    while True:
        try:
            if CCXT_PRO_DISPONIVEL and hasattr(exchange, "watch_tickers"):
                filtrados = _filtrar_tickers_usdt(await exchange.watch_tickers())
                if filtrados:
                    STATE.ws_tickers_cache.update(filtrados)
                    STATE.stats["ts_ultimo_tickers"] = time.time()
                continue
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        try:
            filtrados = _filtrar_tickers_usdt(await asyncio.wait_for(exchange.fetch_tickers(), timeout=15.0))
            if filtrados:
                STATE.ws_tickers_cache.update(filtrados)
                STATE.stats["ts_ultimo_tickers"] = time.time()
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[TICKERS] {type(e).__name__}: {e}", flush=True)
        await asyncio.sleep(4.0)


async def worker_indicadores(symbol: str) -> None:
    while True:
        hist = STATE.price_history.get(symbol)
        if hist and len(hist.get("close") or []) >= 12:
            ind = get_indicators(hist, STATE.market_data.get(symbol), symbol=symbol)
            if ind:
                STATE.indicators_cache[symbol] = ind
                registrar_imbalance_historico(symbol, ind["imbalance"])
                for k, val in (("ema7", ind["ema7"]), ("ema21", ind["ema21"])):
                    lst = hist.setdefault(k, [])
                    lst.append(val)
                    if len(lst) > CFG.janela_historico_ram:
                        lst.pop(0)
        await asyncio.sleep(CFG.sleep_indicadores_seg)


async def _stream_trades(exchange: Any, symbol: str) -> None:
    if not hasattr(exchange, "watch_trades"):
        return
    while True:
        try:
            trades = await exchange.watch_trades(symbol)
            md = STATE.market_data.get(symbol)
            if not md or not isinstance(trades, list):
                continue
            for t in trades:
                preco = float((t or {}).get("price") or 0.0)
                qtd = float((t or {}).get("amount") or 0.0)
                md["pv_sum"] = md["pv_sum"] * CFG.vwap_decaimento + preco * qtd
                md["vol_sum"] = md["vol_sum"] * CFG.vwap_decaimento + qtd
                if md["vol_sum"] > 0:
                    md["vwap"] = md["pv_sum"] / md["vol_sum"]
                md["sweep"] *= CFG.sweep_decaimento
                md["buy"] *= CFG.imbalance_decaimento
                md["sell"] *= CFG.imbalance_decaimento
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


async def _stream_orderbook(exchange: Any, symbol: str) -> None:
    if not hasattr(exchange, "watch_order_book"):
        return
    while True:
        try:
            ob = await exchange.watch_order_book(symbol, limit=CFG.book_depth_ws)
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
            md = STATE.market_data.get(symbol)
            if md is not None:
                prev_pressao = float(md.get("ob_pressao", ob_pressao))
                prev_top5 = float(md.get("ob_pressao_top5", ob_pressao_top5))
                md["ob_vol_bids"], md["ob_vol_asks"] = vol_bids_n, vol_asks_n
                md["ob_pressao"] = float(np.clip((CFG.book_balance_decaimento * prev_pressao) + ((1.0 - CFG.book_balance_decaimento) * ob_pressao), -1.0, 1.0))
                md["ob_pressao_top5"] = float(np.clip((CFG.book_balance_decaimento * prev_top5) + ((1.0 - CFG.book_balance_decaimento) * ob_pressao_top5), -1.0, 1.0))
                md["book_niveis"] = niveis_lidos
                md["spread_pct"] = spread_pct
                md["ultimo_tick_mono"] = agora_mono
                diag_book = analisar_incerteza_book(md, bids=bids, asks=asks)
                md["book_incerteza"] = diag_book["incerteza"]
                md["book_alertas"] = diag_book["motivos"]
                fluxo_imb = (md["buy"] - md["sell"]) / (md["buy"] + md["sell"] + 1e-9)
                md["imbalance"] = float(np.clip(0.6 * md["ob_pressao"] + 0.4 * fluxo_imb, -1.0, 1.0))
                registrar_imbalance_historico(symbol, md["imbalance"])
            pos = STATE.positions.get(symbol)
            if pos is not None:
                pos["ultimo_tick_mono"] = agora_mono
            d = STATE.price_history.get(symbol)
            if d is None:
                continue
            d["close"].append(bid)
            d["high"].append(bid * 1.0005)
            d["low"].append(bid * 0.9995)
            if len(d["close"]) > CFG.janela_historico_ram:
                for k in ("high", "low", "close"):
                    d[k].pop(0)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[WS book {symbol}] {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(1.5)


async def start_watcher(exchange: Any, symbol: str) -> None:
    STATE.market_data[symbol] = {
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
        "book_niveis": CFG.book_depth_ws,
        "book_incerteza": 0.0,
        "book_alertas": [],
        "spread_pct": 0.0,
        "ultimo_tick_mono": time.monotonic(),
    }
    STATE.price_history[symbol] = {"high": [], "low": [], "close": [], "ema7": [], "ema21": []}
    seed_task = asyncio.create_task(semear_vwap_binance(exchange, symbol))
    tasks = [
        asyncio.create_task(worker_indicadores(symbol)),
        asyncio.create_task(_stream_trades(exchange, symbol)),
        asyncio.create_task(_stream_orderbook(exchange, symbol)),
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        seed_task.cancel()
        for t in tasks:
            t.cancel()


# ==============================================================================
# 8. TELEGRAM, TRAVA GLOBAL, PAINEL E WATCHDOG
# ==============================================================================
def _registrar_chat_id(chat_id: Any) -> None:
    if chat_id:
        STATE.chat_ids_conhecidos.add(str(chat_id).strip())


async def enviar_alerta_telegram(texto: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
    if STATE.telegram_app is None:
        return
    destinos = set(STATE.chat_ids_conhecidos)
    if CFG.telegram_chat_id:
        destinos.add(CFG.telegram_chat_id)
    for dest in destinos:
        try:
            await STATE.telegram_app.bot.send_message(
                chat_id=dest,
                text=texto,
                parse_mode="HTML",
                reply_markup=reply_markup,
            )
        except Exception as e:
            print(f"[TG alerta {dest}] {type(e).__name__}: {e}", flush=True)


def resumo_mercado_geral() -> dict[str, Any]:
    tk_btc = STATE.ws_tickers_cache.get("BTC/USDT") or {}
    btc_pct = float(tk_btc.get("percentage") or 0.0)
    alts = [
        float((tk or {}).get("percentage") or 0.0)
        for sym, tk in list(STATE.ws_tickers_cache.items())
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
    return {"btc_pct": btc_pct, "media_alts": media_alts, "em_queda_alts": em_queda_alts, "recomendacao": recomendacao}


async def _enviar_pergunta_retorno_24h(agora_ts: float) -> None:
    merc = resumo_mercado_geral()
    n_perg = int(STATE.stats.get("perguntas_retorno_enviadas", 0)) + 1
    STATE.stats["perguntas_retorno_enviadas"] = n_perg
    teclado = InlineKeyboardMarkup(
        [[
            InlineKeyboardButton("✅ Sim, retornar", callback_data="retornar_sim"),
            InlineKeyboardButton("⏳ Não, +24h parado", callback_data="retornar_nao"),
        ]]
    )
    msg = (
        f"⏰ <b>PAUSA DE 24H CONCLUÍDA (Dia {n_perg}/{CFG.max_perguntas_retorno_dias})</b>\n"
        f"💼 Banca: ${STATE.stats['banca']:,.2f} | Patrimônio: ${STATE.stats['patrimonio_atual']:,.2f}\n"
        f"📉 BTC 24h: <b>{merc['btc_pct']:+.2f}%</b> | Alts média: <b>{merc['media_alts']:+.2f}%</b> "
        f"({merc['em_queda_alts']:.0f}% em queda)\n"
        f"💡 Recomendação: <b>{merc['recomendacao']}</b>\n\n"
        f"Posso voltar a abrir novas compras? Use os botões ou <code>/retornar</code> / <code>/adiar</code>."
    )
    STATE.stats["ultima_pergunta_retorno_ts"] = agora_ts
    await enviar_alerta_telegram(msg, reply_markup=teclado)


async def atualizar_e_verificar_trava_global(agora_mono: float | None = None, agora_ts: float | None = None) -> bool:
    now_ts = time.time() if agora_ts is None else agora_ts
    patrimonio = max(0.0, float(STATE.stats.get("banca", CFG.banca_inicial) or 0.0) + calcular_pnl_nao_realizado(agora_mono))
    STATE.stats["patrimonio_atual"] = patrimonio

    if not STATE.stats.get("pausa_compras_24h") and not STATE.stats.get("operacoes_finalizadas_7d"):
        pico_ref = max(float(STATE.stats.get("pico_global_referencia", CFG.banca_inicial) or CFG.banca_inicial), patrimonio, 1e-9)
        STATE.stats["pico_global_referencia"] = pico_ref
    else:
        pico_ref = max(float(STATE.stats.get("pico_global_referencia", CFG.banca_inicial) or CFG.banca_inicial), 1e-9)

    STATE.stats["pico_patrimonio"] = max(float(STATE.stats.get("pico_patrimonio", CFG.banca_inicial) or CFG.banca_inicial), patrimonio)
    STATE.stats["pico_dia"] = max(float(STATE.stats.get("pico_dia", CFG.banca_inicial) or CFG.banca_inicial), patrimonio)
    queda_global_pct = max(0.0, (pico_ref - patrimonio) / pico_ref)
    STATE.stats["drawdown_atual_pct"] = queda_global_pct

    if (
        not STATE.stats.get("pausa_compras_24h")
        and not STATE.stats.get("operacoes_finalizadas_7d")
        and queda_global_pct >= CFG.perda_global_max_pct
    ):
        STATE.stats["pausa_compras_24h"] = True
        STATE.stats["trava_ativa"] = True
        STATE.stats["aguardando_confirmacao_retorno"] = False
        STATE.stats["perguntas_retorno_enviadas"] = 0
        STATE.stats["pausa_ate_ts"] = now_ts + CFG.pausa_global_24h_seg
        perda_usd = pico_ref - patrimonio
        motivo = (
            f"TRAVA GLOBAL {CFG.perda_global_max_pct * 100:.0f}% ATIVADA! "
            f"Queda de {queda_global_pct * 100:.2f}% (-${perda_usd:.2f}). "
            f"Posições abertas seguem até o fim; novas compras pausadas por 24h."
        )
        STATE.stats["motivo_trava"] = motivo
        STATE.stats["status"] = motivo
        salvar_estado(forcar=True)
        await enviar_alerta_telegram(
            f"🛑 <b>TRAVA GLOBAL DE {CFG.perda_global_max_pct * 100:.0f}% ACIONADA</b>\n"
            f"📉 Queda global: <b>-{queda_global_pct * 100:.2f}%</b> (-${perda_usd:.2f})\n"
            f"💼 Patrimônio: ${patrimonio:,.2f} (Pico ref.: ${pico_ref:,.2f})\n"
            f"📂 Carteiras abertas ({len(STATE.positions)}): continuam até SL/trailing.\n"
            f"⏸️ Novas compras bloqueadas por <b>24 horas</b> (até {CFG.max_perguntas_retorno_dias} perguntas diárias)."
        )

    if STATE.stats.get("pausa_compras_24h") and not STATE.stats.get("operacoes_finalizadas_7d"):
        if now_ts >= float(STATE.stats.get("pausa_ate_ts", 0.0) or 0.0):
            if int(STATE.stats.get("perguntas_retorno_enviadas", 0)) >= CFG.max_perguntas_retorno_dias:
                STATE.stats["operacoes_finalizadas_7d"] = True
                STATE.stats["pausa_compras_24h"] = False
                STATE.stats["aguardando_confirmacao_retorno"] = False
                STATE.stats["trava_ativa"] = True
                STATE.stats["motivo_trava"] = "OPERAÇÕES FINALIZADAS APÓS 7 DIAS SEM AUTORIZAÇÃO."
                STATE.stats["status"] = STATE.stats["motivo_trava"]
                salvar_estado(forcar=True)
                await enviar_alerta_telegram(
                    "🔒 <b>OPERAÇÕES FINALIZADAS</b>\n"
                    "Após <b>7 dias</b> de perguntas diárias sem autorização de retorno, "
                    "as operações foram encerradas. Envie <code>/start</code> ou <code>/retornar</code> para reativar."
                )
            else:
                STATE.stats["aguardando_confirmacao_retorno"] = True
                if (now_ts - float(STATE.stats.get("ultima_pergunta_retorno_ts", 0.0) or 0.0)) >= 3600.0:
                    await _enviar_pergunta_retorno_24h(now_ts)
                    salvar_estado(forcar=True)

    return bool(STATE.stats.get("pausa_compras_24h") or STATE.stats.get("operacoes_finalizadas_7d"))


def resumo_trailing_posicoes() -> str:
    ativos = []
    for sym, pos in STATE.positions.items():
        pico = float((pos or {}).get("pico_pct", 0.0)) * 100.0
        if (pos or {}).get("trailing_ativo"):
            ativos.append((pico, f"{sym} +{pico:.2f}%"))
    ativos.sort(key=lambda x: x[0], reverse=True)
    if not ativos:
        return "0 armados"
    return f"{len(ativos)} armados ({', '.join(txt for _, txt in ativos[:3])})"


def _resumo_imbalance_watchers(limite: int = 5) -> str:
    linhas = []
    for sym in list(STATE.active_workers.keys()):
        ind = STATE.indicators_cache.get(sym) or {}
        md = STATE.market_data.get(sym) or {}
        imb = float(ind.get("imbalance", md.get("imbalance", 0.0)))
        hist = STATE.imbalance_hist.get(sym) or []
        med = float(np.mean(hist)) if hist else 0.0
        bate = "OK" if imbalance_bate_com_historico(sym, imb) else "--"
        top5 = float(md.get("ob_pressao_top5", 0.0))
        srsi_k = float(ind.get("stoch_rsi_k", 50.0))
        niveis = int(md.get("book_niveis", CFG.book_depth_ws))
        linhas.append((imb, f"{sym} imb={imb:+.2f} (med={med:+.2f}/{bate}) bk{niveis}={top5:+.2f} sRSI={srsi_k:.0f}"))
    linhas.sort(key=lambda x: x[0], reverse=True)
    return " | ".join(txt for _, txt in linhas[:limite]) or "sem dados"


async def market_supervisor(exchange: Any, iniciar_tickers: bool = True) -> None:
    erros_consecutivos = 0
    obter_db()
    limpar_dados_antigos_3d(forcar_hora=True)
    if iniciar_tickers:
        asyncio.create_task(stream_tickers_ws(exchange))

    while not STATE.ws_tickers_cache:
        STATE.stats["ts_ultimo_ciclo"] = time.time()
        await asyncio.sleep(0.2)

    while True:
        inicio = time.perf_counter()
        agora_mono = time.monotonic()
        try:
            tickers = dict(STATE.ws_tickers_cache)
            erros_consecutivos = 0
            agora_ts = time.time()
            STATE.stats["ciclos_supervisor"] = int(STATE.stats.get("ciclos_supervisor", 0)) + 1
            STATE.stats["ts_ultimo_ciclo"] = agora_ts
            limpar_dados_antigos_3d(agora_ts, forcar_hora=False)

            pausa_global = await atualizar_e_verificar_trava_global(agora_mono, agora_ts)

            for s in list(STATE.active_workers.keys()):
                task = STATE.active_workers.get(s)
                if task is None or task.done():
                    STATE.active_workers.pop(s, None)

            # 1. SELEÇÃO DA MOEDA (Volume, liquidez, spread e volatilidade 24h)
            candidatos_filtrados = [
                (s, float(tk.get("percentage") or 0.0))
                for s, tk in tickers.items()
                if isinstance(s, str)
                and s.endswith("/USDT")
                and isinstance(tk, dict)
                and CFG.min_volume_24h < float(tk.get("quoteVolume") or 0.0) < CFG.max_volume_24h
                and float(tk.get("percentage") or 0.0) > CFG.min_alta_24h_pct
                and not moeda_em_cooldown(s, agora_ts)
            ]
            candidatos_filtrados.sort(key=lambda item: item[1], reverse=True)
            candidatos_ordenados = [s for s, _ in candidatos_filtrados]

            vagas_altas = max(0, CFG.max_watchers - len(STATE.positions))
            altas_selecionadas = [s for s in candidatos_ordenados if s not in STATE.positions][:vagas_altas]
            alvo_watchers = list(dict.fromkeys(list(STATE.positions.keys()) + altas_selecionadas))

            for s in list(STATE.active_workers.keys()):
                if s not in alvo_watchers and s not in STATE.positions:
                    encerrar_watcher(s)

            STATE.stats["top_gainers"] = [
                f"{s} ({float((tickers.get(s) or {}).get('percentage') or 0.0):+.2f}%)"
                for s in candidatos_ordenados[:6]
            ]

            for s in alvo_watchers:
                if s not in STATE.active_workers and len(STATE.active_workers) < CFG.max_watchers:
                    STATE.active_workers[s] = asyncio.create_task(start_watcher(exchange, s))

            for s in list(STATE.active_workers.keys()):
                closes_s = (STATE.price_history.get(s) or {}).get("close") or []
                preco_s = float(closes_s[-1]) if closes_s else float((tickers.get(s) or {}).get("last") or 0.0)
                if preco_s > 0:
                    registrar_periodo_moeda(s, preco_s, STATE.indicators_cache.get(s), STATE.market_data.get(s), agora_ts)

            moeda_propicia_encontrada = "Nenhuma no momento"
            tem_outras_opcoes = False
            bloqueio_ciclo = None

            await varrer_saidas_posicoes(agora_mono, agora_ts, via_watchdog=False)
            await atualizar_e_verificar_trava_global(agora_mono, agora_ts)

            if pausa_global:
                if STATE.stats.get("operacoes_finalizadas_7d"):
                    STATE.stats["ultimo_bloqueio_compra"] = "FINALIZADO_7D (/start p/ reativar)"
                elif STATE.stats.get("aguardando_confirmacao_retorno"):
                    STATE.stats["ultimo_bloqueio_compra"] = f"AGUARDANDO_CONFIRMACAO_24H ({STATE.stats.get('perguntas_retorno_enviadas', 0)}/{CFG.max_perguntas_retorno_dias})"
                else:
                    restante_h = max(0.0, (float(STATE.stats.get("pausa_ate_ts", 0.0) or 0.0) - agora_ts) / 3600.0)
                    STATE.stats["ultimo_bloqueio_compra"] = f"PAUSA_GLOBAL_24H ({restante_h:.1f}h)"
                STATE.stats["moeda_propicia"] = "Pausado (aguardando retorno)"
                STATE.stats["latencia"] = (time.perf_counter() - inicio) * 1000
                salvar_estado()
                await asyncio.sleep(CFG.sleep_supervisor_seg)
                continue

            if len(STATE.positions) >= CFG.max_posicoes_simultaneas:
                bloqueio_ciclo = f"SEM_VAGA ({len(STATE.positions)}/{CFG.max_posicoes_simultaneas})"
            elif saldo_disponivel_composto() < CFG.valor_trade_base_usd:
                bloqueio_ciclo = f"SEM_SALDO_LIVRE (${saldo_disponivel_composto():.2f})"

            for symbol in list(STATE.active_workers.keys()):
                if moeda_em_cooldown(symbol, agora_ts):
                    if symbol not in STATE.positions:
                        encerrar_watcher(symbol)
                    continue
                ind = STATE.indicators_cache.get(symbol)
                md = STATE.market_data.get(symbol)
                hist = STATE.price_history.get(symbol)
                if not ind or not md or not hist:
                    continue
                closes = hist.get("close") or []
                if not closes:
                    continue
                bid = float(closes[-1])
                if bid <= 0:
                    continue

                if symbol not in STATE.ohlcv_1h_3h_cache and symbol not in STATE.seed_em_andamento:
                    asyncio.create_task(buscar_historico_1h_3h_binance(exchange, symbol))
                if symbol not in STATE.ohlcv_6h_cache and symbol not in STATE.seed_6h_em_andamento:
                    asyncio.create_task(buscar_menor_baixa_6h_binance(exchange, symbol))
                if symbol not in STATE.ohlcv_5m_binance_cache and symbol not in STATE.seed_5m_em_andamento:
                    asyncio.create_task(buscar_5m_binance_autorizada(exchange, symbol))

                var_1h_est, _, _ = estimar_volatilidade_1h_3h_e_atr(symbol, bid, ind)
                vwap_atual = obter_vwap_atual(md, hist)

                # 2. DETECTOR DE MOMENTO (Velocidade, aceleração, fluxo, absorção e exaustão)
                momento = detectar_momento_e_exaustao(symbol, bid, md, ind, vwap_atual)

                # 3. FILTRO DE EXAUSTÃO & VALIDAÇÃO DE SINAL
                if not validar_sinal_entrada(symbol, md, ind, bid, vwap_atual, tem_outras_opcoes, momento=momento):
                    STATE.timing_estado.pop(symbol, None)
                    continue

                # Avaliação específica da janela de Recompra 24h (Rápida / Normal / Bloqueada)
                modo_entrada, info_recompra = avaliar_recompra_24h(symbol, bid, md, ind, momento, agora_ts)
                if modo_entrada == "RECOMPRA_BLOQUEADA":
                    STATE.timing_estado.pop(symbol, None)
                    bloqueio_ciclo = bloqueio_ciclo or f"RECOMPRA_BLOQ ({symbol} EX={momento['score_exaustao']:.0f})"
                    continue

                tem_outras_opcoes = True
                timing_ok, motivo_timing = analista_timing_entrada(symbol, bid, md, ind, vwap_atual, agora_mono, momento=momento)

                # 4. CLASSIFICADOR DE QUALIDADE (REPIQUE / PADRAO / PREMIO com requisitos obrigatórios)
                qualidade_entrada, score_qualidade, mult_qualidade = calcular_score_qualidade_entrada(
                    symbol, md, ind, bid, vwap_atual, momento=momento, tipo_recompra=modo_entrada
                )
                valor_usd, mult_qualidade = calcular_valor_trade_por_qualidade(qualidade_entrada)

                # 5. GESTÃO DE RISCO (Stop estrutural + filtro 3h)
                sl_pct, vol_3h_pct, expelir_sl = calcular_sl_estrutural_e_filtro_3h(symbol, bid, ind)
                if expelir_sl:
                    bloqueio_ciclo = f"FILTRO_3H ({symbol} {vol_3h_pct * 100:.2f}%)"
                    continue

                srsi_diag = str(ind.get("stoch_rsi_diag", "NEUTRO"))
                alertas_book = ",".join(md.get("book_alertas") or [])
                if moeda_propicia_encontrada == "Nenhuma no momento":
                    bk_txt = f" | BK[{alertas_book}]" if alertas_book else ""
                    moeda_propicia_encontrada = (
                        f"{symbol} [{modo_entrada} | {qualidade_entrada} {mult_qualidade:.1f}x Q={score_qualidade:.0f} "
                        f"EX={momento['score_exaustao']:.0f} | SL=-{sl_pct * 100:.2f}%] ${valor_usd:.2f} "
                        f"| {motivo_timing} | {srsi_diag} | RSI {float(ind.get('rsi', 50.0)):.0f}{bk_txt}"
                    )

                if not timing_ok:
                    bloqueio_ciclo = bloqueio_ciclo or f"TIMING ({symbol}:{motivo_timing})"
                    continue

                livre = saldo_disponivel_composto()
                if (CFG.max_posicoes_simultaneas - len(STATE.positions)) > 0 and symbol not in STATE.positions and livre >= valor_usd:
                    modo_recompra_24h = modo_entrada != "COMPRA_NORMAL"
                    restante_recompra_h = max(0.0, (float((info_recompra or {}).get("ate", 0.0)) - agora_ts) / 3600.0) if modo_recompra_24h else 0.0
                    STATE.positions[symbol] = {
                        "tier": qualidade_entrada,
                        "qualidade": qualidade_entrada,
                        "qualidade_score": score_qualidade,
                        "mult_qualidade": mult_qualidade,
                        "modo_entrada": modo_entrada,
                        "recompra_24h_ativa": modo_recompra_24h,
                        "recompra_ate_ts": float((info_recompra or {}).get("ate", 0.0)) if modo_recompra_24h else 0.0,
                        "perfil": qualidade_entrada,
                        "ultimo_bid_eval": bid,
                        "timing_motivo": motivo_timing,
                        "entry": bid,
                        "ultimo_tick_mono": agora_mono,
                        "origem_preco": "WS_BOOK",
                        "stale_s": 0.0,
                        "spread_entrada_pct": float(md.get("spread_pct", 0.0) or 0.0),
                        "taxa_entrada_usd": round(valor_usd * CFG.taxa_binance_compra, 4),
                        "taxa_saida_est_usd": round(valor_usd * CFG.taxa_binance_venda, 4),
                        "vwap_entrada": vwap_atual,
                        "velocidade_entrada": float(momento["velocidade"]),
                        "dist_vwap_entrada_pct": float(momento["dist_vwap_pct"]),
                        "adx_entrada": float(ind.get("adx", 0.0)),
                        "cvd_entrada": float(momento["cvd"]),
                        "score_exaustao_entrada": float(momento["score_exaustao"]),
                        "valor_inicial_usd": valor_usd,
                        "valor_usd": valor_usd,
                        "pnl_parcial_acumulado_usd": 0.0,
                        "parciais_sl_feitas": [],
                        "multiplicador_2x": CFG.multiplicador_investimento,
                        "amount": valor_usd / bid,
                        "sl_inicial": bid * (1.0 - sl_pct),
                        "sl": bid * (1.0 - sl_pct),
                        "sl_base_pct": sl_pct,
                        "sl_pct": sl_pct,
                        "sl_pct_efetivo": -sl_pct,
                        "vol_3h_entrada_pct": vol_3h_pct,
                        "pico_pct": 0.0,
                        "mfe_pct": 0.0,
                        "mae_pct": 0.0,
                        "tempo_pico_seg": 0.0,
                        "tempo_pior_seg": 0.0,
                        "trailing_ativo": False,
                        "trail_ativacao_pct": CFG.trailing_ativacao_fixa,
                        "recuo_trailing_pct": CFG.trailing_recuo_base,
                        "vol_1h_entrada": var_1h_est,
                        "ts_compra_mono": agora_mono,
                        "tp_tempo_ultimo_ciclo": 0,
                        "tp_tempo_ultimo_check_mono": agora_mono,
                        "hora_compra": time.strftime("%H:%M:%S"),
                    }
                    STATE.stats["compras_total"] = int(STATE.stats.get("compras_total", 0)) + 1
                    STATE.stats["volume_comprado_usd"] = float(STATE.stats.get("volume_comprado_usd", 0.0)) + valor_usd
                    STATE.stats["ts_ultima_compra"] = agora_ts
                    tag_modo = f"{modo_entrada} {restante_recompra_h:.1f}h" if modo_recompra_24h else modo_entrada
                    STATE.stats["ultima_compra"] = (
                        f"#{STATE.stats['compras_total']} {symbol} [{modo_entrada} | {qualidade_entrada} {mult_qualidade:.1f}x "
                        f"Q={score_qualidade:.0f} EX={momento['score_exaustao']:.0f} | SL=-{sl_pct * 100:.2f}%] "
                        f"${valor_usd:.2f} @ {formatar_preco(bid)} ({motivo_timing})"
                    )
                    STATE.stats["ultima_tier"] = f"{qualidade_entrada} {mult_qualidade:.1f}x (${valor_usd:.2f})"
                    STATE.stats["status"] = (
                        f"[SIM] Comprado [{tag_modo} | {qualidade_entrada} {mult_qualidade:.1f}x | SL=-{sl_pct * 100:.2f}%] "
                        f"{symbol} @ {formatar_preco(bid)} ({len(STATE.positions)}/{CFG.max_posicoes_simultaneas})"
                    )
                    salvar_estado(forcar=True)

            if bloqueio_ciclo:
                STATE.stats["ultimo_bloqueio_compra"] = bloqueio_ciclo
            STATE.stats["moeda_propicia"] = moeda_propicia_encontrada
            if not STATE.positions and not STATE.stats.get("trava_ativa"):
                STATE.stats["status"] = f"Ciclo WS Altas 24h ({len(STATE.active_workers)}/{CFG.max_watchers} W | 0/{CFG.max_posicoes_simultaneas} C) | Propícia: {moeda_propicia_encontrada}"

        except Exception as e:
            erros_consecutivos += 1
            STATE.stats["status"] = f"Aguardando dados WS ({type(e).__name__})"
            print(f"[SUPERVISOR] {type(e).__name__}: {e}", flush=True)
            traceback.print_exc()
            await asyncio.sleep(min(5.0, 0.5 * erros_consecutivos))

        STATE.stats["latencia"] = (time.perf_counter() - inicio) * 1000
        salvar_estado()
        await asyncio.sleep(CFG.sleep_supervisor_seg)


async def monitor_ram_continuo() -> None:
    while True:
        ram_pct = obter_ram_pct()
        if ram_pct is not None:
            STATE.stats["ram_pct"] = ram_pct
            if ram_pct >= 90.0:
                _podar_cache_ohlcv()
                gc.collect()
        await asyncio.sleep(CFG.sleep_ram_monitor_seg)


async def exibir_painel() -> None:
    ciclo_painel = 0
    while True:
        ciclo_painel += 1
        now_ts = time.time()
        STATE.stats["ts_ultimo_painel"] = now_ts
        ram_txt = f"{STATE.stats['ram_pct']:.1f}%" if STATE.stats.get("ram_pct") is not None else "N/D"
        wd_idade = formatar_idade_seg(STATE.stats.get("ts_ultimo_watchdog"), now_ts)
        print(
            f"========================================\n"
            f"🖥️ PAINEL #{ciclo_painel} | 💓 CICLO #{STATE.stats.get('ciclos_supervisor', 0)} "
            f"(há {formatar_idade_seg(STATE.stats.get('ts_ultimo_ciclo'), now_ts)}) | "
            f"🐕 {STATE.stats.get('alerta_watchdog', 'ATIVO')} (há {wd_idade} | r:{STATE.stats.get('reconexoes_watchdog', 0)}) | "
            f"👁️ W: {len(STATE.active_workers)}/{CFG.max_watchers} | 📂 C: {len(STATE.positions)}/{CFG.max_posicoes_simultaneas} | "
            f"🧠 RAM: {ram_txt}\n"
            f"📈 TRAIL: {resumo_trailing_posicoes()} | 🚧 BLOQ: {STATE.stats.get('ultimo_bloqueio_compra', 'Nenhum')}\n"
            f"💰 BANCA: {float(STATE.stats.get('banca', 0.0)):.2f} ({float(STATE.stats.get('lucro_liq', 0.0)):+.2f}) | "
            f"LIVRE: {saldo_disponivel_composto():.2f}\n"
            f"⚖️ EMBALO/BOOK/sRSI: {_resumo_imbalance_watchers(5)}\n"
            f"🛒 COMPRAS: {STATE.stats.get('compras_total', 0)} [há {formatar_idade_seg(STATE.stats.get('ts_ultima_compra'), now_ts)}] | "
            f"ÚLT: {STATE.stats.get('ultima_compra', 'Nenhuma ainda')}\n"
            f"💸 ÚLT VENDA: {STATE.stats.get('ultima_venda', 'Nenhuma ainda')} [há {formatar_idade_seg(STATE.stats.get('ts_ultima_venda'), now_ts)}]\n"
            f"📈 W/L: {STATE.stats.get('win', 0)}/{STATE.stats.get('loss', 0)} | ⚡ {float(STATE.stats.get('latencia', 0.0)):.1f}ms\n"
            f"📍 {STATE.stats.get('status', '')}\n"
            f"========================================",
            flush=True,
        )
        await asyncio.sleep(CFG.sleep_painel_seg)


async def _reiniciar_task_gerenciada(tasks_ref: dict[str, asyncio.Task[Any]], chave: str, coro_factory: Any, motivo: str) -> None:
    old_task = tasks_ref.get(chave)
    if old_task is not None and not old_task.done():
        old_task.cancel()
        try:
            await asyncio.wait_for(old_task, timeout=2.0)
        except Exception:
            pass
    tasks_ref[chave] = asyncio.create_task(coro_factory())
    STATE.stats["reconexoes_watchdog"] = int(STATE.stats.get("reconexoes_watchdog", 0)) + 1
    STATE.stats["alerta_watchdog"] = f"RECUPERADO ({motivo})"
    print(f"[WATCHDOG] Reiniciou '{chave}' -> {motivo}", flush=True)


async def watchdog_supervisor(exchange: Any, tasks_ref: dict[str, asyncio.Task[Any]]) -> None:
    while True:
        await asyncio.sleep(CFG.watchdog_intervalo_seg)
        agora_mono = time.monotonic()
        now_ts = time.time()
        STATE.stats["ciclos_watchdog"] = int(STATE.stats.get("ciclos_watchdog", 0)) + 1
        STATE.stats["ts_ultimo_watchdog"] = now_ts

        for s in list(STATE.active_workers.keys()):
            task = STATE.active_workers.get(s)
            if task is None or task.done():
                STATE.active_workers.pop(s, None)
                STATE.stats["reconexoes_watchdog"] = int(STATE.stats.get("reconexoes_watchdog", 0)) + 1

        for sym, pos in list(STATE.positions.items()):
            if not pos:
                continue
            ultimo_tick = float(pos.get("ultimo_tick_mono", 0.0) or 0.0)
            if ultimo_tick > 0.0 and (agora_mono - ultimo_tick) > (CFG.stale_tick_seg * 1.5):
                encerrar_watcher(sym)
                pos["ultimo_tick_mono"] = agora_mono
                STATE.stats["reconexoes_watchdog"] = int(STATE.stats.get("reconexoes_watchdog", 0)) + 1
            if sym not in STATE.active_workers and len(STATE.active_workers) < CFG.max_watchers:
                STATE.active_workers[sym] = asyncio.create_task(start_watcher(exchange, sym))

        tk_task = tasks_ref.get("tickers")
        ts_tk = float(STATE.stats.get("ts_ultimo_tickers", 0.0) or 0.0)
        if tk_task is None or tk_task.done() or (ts_tk > 0.0 and (now_ts - ts_tk) > CFG.watchdog_tickers_max_seg):
            await _reiniciar_task_gerenciada(tasks_ref, "tickers", lambda: stream_tickers_ws(exchange), "TICKERS_STALE")
            STATE.stats["ts_ultimo_tickers"] = now_ts

        painel_task = tasks_ref.get("painel")
        ts_painel = float(STATE.stats.get("ts_ultimo_painel", 0.0) or 0.0)
        if painel_task is None or painel_task.done() or (ts_painel > 0.0 and (now_ts - ts_painel) > CFG.watchdog_painel_max_seg):
            await _reiniciar_task_gerenciada(tasks_ref, "painel", exibir_painel, f"PAINEL_{max(0.0, now_ts - ts_painel):.0f}s")
            STATE.stats["ts_ultimo_painel"] = now_ts

        sup_task = tasks_ref.get("supervisor")
        ts_ciclo = float(STATE.stats.get("ts_ultimo_ciclo", 0.0) or 0.0)
        atraso_sup = (now_ts - ts_ciclo) if ts_ciclo > 0.0 else 0.0
        if sup_task is None or sup_task.done() or atraso_sup > CFG.watchdog_congelamento_seg:
            if STATE.positions:
                await varrer_saidas_posicoes(agora_mono, now_ts, via_watchdog=True)
            motivo_sup = f"SUPERVISOR_{atraso_sup:.0f}s" if atraso_sup > CFG.watchdog_congelamento_seg else "SUPERVISOR_CAIU"
            await _reiniciar_task_gerenciada(tasks_ref, "supervisor", lambda: market_supervisor(exchange, iniciar_tickers=False), motivo_sup)
            STATE.stats["ts_ultimo_ciclo"] = now_ts
            await enviar_alerta_telegram(
                f"🐕 <b>WATCHDOG AUTORRECUPERAÇÃO</b>\n"
                f"Supervisor destravado automaticamente (<code>{motivo_sup}</code>).\n"
                f"📂 Carteiras: {len(STATE.positions)}/{CFG.max_posicoes_simultaneas} | "
                f"Reconexões: {STATE.stats['reconexoes_watchdog']}"
            )
        else:
            STATE.stats["alerta_watchdog"] = "ATIVO"


def montar_relatorio_telegram() -> str:
    comp = resumo_juros_compostos()
    tot = int(STATE.stats.get("win", 0)) + int(STATE.stats.get("loss", 0))
    win_rate = (int(STATE.stats.get("win", 0)) / tot * 100.0) if tot > 0 else 0.0
    ram_txt = f"{STATE.stats['ram_pct']:.1f}%" if STATE.stats.get("ram_pct") is not None else "N/D"
    now_ts = time.time()
    pulso_txt = f"#{STATE.stats.get('ciclos_supervisor', 0)} (há {formatar_idade_seg(STATE.stats.get('ts_ultimo_ciclo'), now_ts)})"
    wd_idade = formatar_idade_seg(STATE.stats.get("ts_ultimo_watchdog"), now_ts)
    if STATE.stats.get("operacoes_finalizadas_7d"):
        pausa_txt = "FINALIZADO_7D"
    elif STATE.stats.get("pausa_compras_24h"):
        rest_h = max(0.0, (float(STATE.stats.get("pausa_ate_ts", 0.0) or 0.0) - now_ts) / 3600.0)
        pausa_txt = f"24H ({rest_h:.1f}h | {STATE.stats.get('perguntas_retorno_enviadas', 0)}/{CFG.max_perguntas_retorno_dias}d)"
    else:
        pausa_txt = "OFF"
    try:
        conn = obter_db()
        with STATE.db_lock:
            qtd_per = conn.execute("SELECT COUNT(*) FROM periodos_moeda").fetchone()[0]
            qtd_dna = conn.execute("SELECT COUNT(*) FROM dna_watchers_5m").fetchone()[0]
            qtd_tr = conn.execute("SELECT COUNT(*) FROM trades_moeda WHERE eh_parcial = 0").fetchone()[0]
    except Exception:
        qtd_per = qtd_dna = qtd_tr = 0

    return (
        f"📊 <b>STATUS DO ROBÔ</b> [SIM WS base ${CFG.valor_trade_base_usd:.0f} | "
        f"Q: {CFG.mult_repique:.1f}x/{CFG.mult_padrao:.1f}x/{CFG.mult_premio:.1f}x | TAXA {CFG.taxa_binance_total * 100:.3f}%]\n"
        f"💓 <b>Pulso:</b> {pulso_txt} | ⚡ {float(STATE.stats.get('latencia', 0.0)):.0f}ms | DB err: {STATE.stats.get('erros_db', 0)}\n"
        f"🐕 <b>Watchdog:</b> {STATE.stats.get('alerta_watchdog', 'ATIVO')} (há {wd_idade} | rec: {STATE.stats.get('reconexoes_watchdog', 0)}) | "
        f"🛑 <b>PR {CFG.perda_global_max_pct * 100:.0f}%:</b> {pausa_txt}\n"
        f"🆔 <b>Instância:</b> <code>{CFG.instancia_id}</code>\n"
        f"👁️ <b>Watchers:</b> {len(STATE.active_workers)}/{CFG.max_watchers} | "
        f"📂 <b>Carteiras:</b> {len(STATE.positions)}/{CFG.max_posicoes_simultaneas} | 🧠 <b>RAM:</b> {ram_txt}\n"
        f"📈 <b>Trailing:</b> {resumo_trailing_posicoes()}\n"
        f"💼 <b>Banca:</b> ${float(STATE.stats.get('banca', 0.0)):,.2f} | <b>Livre:</b> ${saldo_disponivel_composto():,.2f} | "
        f"<b>Lucro:</b> ${float(STATE.stats.get('lucro_liq', 0.0)):+.2f}\n"
        f"💹 <b>Juros Compostos:</b> {comp['fator_banca']:.4f}x | <b>Dia:</b> {comp['lucro_dia_pct']:+.2f}% | "
        f"<b>1 Ano:</b> ${comp['previsao_1_ano_usd']:+,.2f}\n"
        f"🗄️ <b>DB 3D:</b> {qtd_per} per. | {qtd_dna} DNA5m | {qtd_tr} trades (MFE/MAE)\n"
        f"♻️ <b>Recompra 24h:</b> {len([s for s in STATE.recompra_janelas_24h if consultar_modo_recompra_24h(s, now_ts)[0]])} ativas | <b>Expira:</b> 24h após venda\n"
        f"📏 <b>Mão por Qualidade:</b> REPIQUE {CFG.mult_repique:.1f}x | PADRAO {CFG.mult_padrao:.1f}x | PREMIO {CFG.mult_premio:.1f}x\n"
        f"⏱️ <b>TP Tempo:</b> 1ª {CFG.tp_tempo_min_seg / 60:.0f}m, depois cada {CFG.tp_tempo_reavaliacao_seg / 60:.0f}m (&gt;={CFG.taxa_binance_total * 100:.2f}%)\n"
        f"🚀 <b>Bypass + Exaustão:</b> VWAP &lt;={CFG.vwap_bypass_max_pct * 100:.1f}% | EX &lt;{CFG.exaustao_max_entrada:.0f}\n"
        f"🛡️ <b>SL Estrutural:</b> -{CFG.sl_min_6h_pct * 100:.1f}% a -{CFG.sl_atr_teto_pct * 100:.1f}% + Fluxo 2-ticks\n"
        f"⚖️ <b>Embalo/Book/sRSI:</b> {_resumo_imbalance_watchers(4)}\n"
        f"✅ <b>Propícia:</b> {STATE.stats.get('moeda_propicia', 'Nenhuma no momento')}\n"
        f"🚧 <b>Bloqueio:</b> {STATE.stats.get('ultimo_bloqueio_compra', 'Nenhum')}\n"
        f"🛒 <b>Compras:</b> {STATE.stats.get('compras_total', 0)} (${float(STATE.stats.get('volume_comprado_usd', 0.0)):,.2f}) "
        f"[há {formatar_idade_seg(STATE.stats.get('ts_ultima_compra'), now_ts)}]\n"
        f"🧾 <b>Última compra:</b> {STATE.stats.get('ultima_compra', 'Nenhuma ainda')}\n"
        f"💸 <b>Última venda:</b> {STATE.stats.get('ultima_venda', 'Nenhuma ainda')} "
        f"[há {formatar_idade_seg(STATE.stats.get('ts_ultima_venda'), now_ts)}]\n"
        f"📊 <b>W/L:</b> {STATE.stats.get('win', 0)}/{STATE.stats.get('loss', 0)} ({win_rate:.0f}%)\n"
        f"📍 <b>Estado:</b> {STATE.stats.get('status', '')}"
    )


async def _aplicar_decisao_retorno(aceitar: bool) -> str:
    agora_ts = time.time()
    if aceitar:
        STATE.stats["pausa_compras_24h"] = False
        STATE.stats["operacoes_finalizadas_7d"] = False
        STATE.stats["perguntas_retorno_enviadas"] = 0
        STATE.stats["trava_ativa"] = False
        STATE.stats["aguardando_confirmacao_retorno"] = False
        STATE.stats["pausa_ate_ts"] = 0.0
        STATE.stats["pico_global_referencia"] = max(float(STATE.stats.get("patrimonio_atual", STATE.stats["banca"]) or 1.0), 1.0)
        STATE.stats["motivo_trava"] = ""
        STATE.stats["status"] = "Retorno confirmado — novas compras liberadas."
        salvar_estado(forcar=True)
        return "✅ <b>Compras reativadas!</b> Novo pico de referência ajustado."
    STATE.stats["pausa_compras_24h"] = True
    STATE.stats["trava_ativa"] = True
    STATE.stats["aguardando_confirmacao_retorno"] = False
    STATE.stats["pausa_ate_ts"] = agora_ts + CFG.pausa_global_24h_seg
    STATE.stats["ultima_pergunta_retorno_ts"] = 0.0
    STATE.stats["status"] = f"Pausa global estendida por mais 24h ({STATE.stats.get('perguntas_retorno_enviadas', 0)}/{CFG.max_perguntas_retorno_dias} dias)."
    salvar_estado(forcar=True)
    return "⏳ <b>Entendido.</b> Mais <b>24 horas</b> parado; volto a perguntar amanhã."


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        await update.message.reply_text(montar_relatorio_telegram(), parse_mode="HTML")


async def cmd_ajuda(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        if STATE.stats.get("operacoes_finalizadas_7d"):
            msg = await _aplicar_decisao_retorno(True)
            await update.message.reply_text(f"{msg}\n🤖 ({CFG.telegram_bot_url})", parse_mode="HTML")
            return
        await update.message.reply_text(
            f"🤖 <b>Bot ativo!</b> ({CFG.telegram_bot_url})\n"
            f"Use <code>/status</code>, <code>/retornar</code>, <code>/adiar</code> ou <code>/limpar</code>.",
            parse_mode="HTML",
        )


async def cmd_retornar(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        await update.message.reply_text(await _aplicar_decisao_retorno(True), parse_mode="HTML")


async def cmd_adiar(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        await update.message.reply_text(await _aplicar_decisao_retorno(False), parse_mode="HTML")


async def on_callback_retorno(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    q = update.callback_query
    if not q:
        return
    if q.message:
        _registrar_chat_id(q.message.chat_id)
    await q.answer()
    msg = await _aplicar_decisao_retorno(q.data == "retornar_sim")
    await q.edit_message_text(msg, parse_mode="HTML")


async def cmd_limpar(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        _registrar_chat_id(update.message.chat_id)
        removidos = limpar_todos_registros_3d()
        await update.message.reply_text(f"🧹 Removidos: <b>{removidos}</b>", parse_mode="HTML")


async def main() -> None:
    if not CFG.token_telegram:
        raise RuntimeError("Defina TELEGRAM_TOKEN no ambiente antes de iniciar o bot.")
    salvar_estado(forcar=True)
    obter_db()
    limpar_dados_antigos_3d(forcar_hora=True)

    exchange = criar_exchange()
    app = ApplicationBuilder().token(CFG.token_telegram).build()
    STATE.telegram_app = app
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler(["start", "ajuda"], cmd_ajuda))
    app.add_handler(CommandHandler("retornar", cmd_retornar))
    app.add_handler(CommandHandler("adiar", cmd_adiar))
    app.add_handler(CommandHandler("limpar", cmd_limpar))
    app.add_handler(CallbackQueryHandler(on_callback_retorno, pattern="^retornar_(sim|nao)$"))

    await app.initialize()
    await app.updater.start_polling(drop_pending_updates=True)
    await app.start()

    agora_init = time.time()
    STATE.stats.update({
        "ts_ultimo_ciclo": agora_init,
        "ts_ultimo_painel": agora_init,
        "ts_ultimo_tickers": agora_init,
        "ts_ultimo_watchdog": agora_init,
    })

    tasks_ref: dict[str, asyncio.Task[Any]] = {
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
        for t in list(STATE.active_workers.values()) + list(tasks_ref.values()):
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
        if STATE.db_conn is not None:
            with STATE.db_lock:
                STATE.db_conn.close()
                STATE.db_conn = None


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
