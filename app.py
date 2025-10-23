# app.py - KuCoin Trading Bot v6.4 (NO HMAC)
# Sistema anti-reuso de confirmation e sincronização Redis/Exchange
# HMAC signature validation has been DISABLED in this version

import os
import json
import time
import requests
from datetime import datetime, timezone
from typing import Optional, Tuple

from fastapi import FastAPI, Request, HTTPException, Query
from fastapi.responses import JSONResponse
import uvicorn
import redis
import ccxt
from decimal import Decimal, ROUND_DOWN

APP_NAME = "kucoin-bot"

# ---------- Config ----------
REDIS_URL = os.getenv("REDIS_URL", "")
CONF_THRESHOLD = float(os.getenv("CONF_THRESHOLD", "0.75"))

WORKER_ENABLED = os.getenv("WORKER_ENABLED", "false").lower() == "true"
DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"
USE_SANDBOX = os.getenv("USE_SANDBOX", "false").lower() == "true"

ORDER_PCT = float(os.getenv("ORDER_PCT", "0.10"))
LEVERAGE = int(os.getenv("LEVERAGE", "3"))
STOP_LOSS_PCT = float(os.getenv("STOP_LOSS_PCT", "0.034"))

KUCOIN_API_KEY = os.getenv("KUCOIN_API_KEY")
KUCOIN_API_SECRET = os.getenv("KUCOIN_API_SECRET")
KUCOIN_PASSPHRASE = os.getenv("KUCOIN_PASSPHRASE")

if not REDIS_URL:
    raise RuntimeError("REDIS_URL não definido")

REDIS_PREFIX = "kucoin:"

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
app = FastAPI(title=APP_NAME)

# ---------- Helpers ----------
def hmac_ok(raw_body: bytes, signature: str) -> bool:
    # HMAC validation disabled - always returns True
    return True

def idempotent(key: str) -> bool:
    if not key:
        return True
    return r.set(f"idemp:{REDIS_PREFIX}{key}", "1", ex=3600, nx=True) is True

# ---------- Sistema Anti-Reuso de Confirmation ----------
def mark_confirmation_used(symbol: str, timeframe: str):
    """Marca um sinal confirmation como já usado"""
    key = f"{REDIS_PREFIX}used:confirmation:{symbol.upper()}:{timeframe}"
    timestamp = int(time.time())
    r.set(key, timestamp)
    r.expire(key, 86400 * 7)
    print(f"[USED] Confirmation marcado como usado em {timestamp}")

def is_confirmation_already_used(symbol: str, timeframe: str) -> bool:
    """Verifica se o confirmation atual já foi usado"""
    key = f"{REDIS_PREFIX}used:confirmation:{symbol.upper()}:{timeframe}"
    used_timestamp = r.get(key)
    
    if not used_timestamp:
        return False
    
    current_conf = get_signal_state(symbol, timeframe, "confirmation")
    if not current_conf:
        return False
    
    current_timestamp = current_conf.get("timestamp", 0)
    used_ts = int(used_timestamp)
    
    if current_timestamp <= used_ts:
        print(f"[REUSE BLOCKED] Confirmation de {current_timestamp} já foi usado em {used_ts}")
        return True
    
    return False

def get_signal_age_minutes(symbol: str, timeframe: str, signal_type: str) -> float:
    """Retorna a idade do sinal em minutos"""
    state = get_signal_state(symbol, timeframe, signal_type)
    if not state:
        return float('inf')
    
    timestamp = state.get("timestamp", 0)
    if timestamp == 0:
        return float('inf')
    
    age = (time.time() - timestamp) / 60
    return age

def are_signals_fresh(symbol: str, timeframe: str, max_age_minutes: int = 120) -> bool:
    """Verifica se os sinais não são muito antigos"""
    conf_age = get_signal_age_minutes(symbol, timeframe, "confirmation")
    tech_age = get_signal_age_minutes(symbol, timeframe, "technical")
    confidence_age = get_signal_age_minutes(symbol, timeframe, "confidence")
    
    oldest = max(conf_age, tech_age, confidence_age)
    
    if oldest > max_age_minutes:
        print(f"[STALE] Sinais muito antigos - oldest: {oldest:.1f} min (max: {max_age_minutes} min)")
        return False
    
    return True

def clear_used_confirmation_if_new(symbol: str, timeframe: str):
    """Limpa marcação de uso se recebeu um novo confirmation"""
    used_key = f"{REDIS_PREFIX}used:confirmation:{symbol.upper()}:{timeframe}"
    used_timestamp = r.get(used_key)
    
    if used_timestamp:
        current_conf = get_signal_state(symbol, timeframe, "confirmation")
        if current_conf:
            current_ts = current_conf.get("timestamp", 0)
            if current_ts > int(used_timestamp):
                r.delete(used_key)
                print(f"[RESET] Novo confirmation detectado, limpando marcação de uso anterior")

# ---------- Gestão de Sinais ----------
def signal_state_key(symbol: str, timeframe: str, signal_type: str) -> str:
    """Chave para armazenar o estado atual de cada tipo de sinal"""
    return f"{REDIS_PREFIX}state:{symbol.upper()}:{timeframe}:{signal_type}"

def set_signal_state(symbol: str, timeframe: str, signal_type: str, side: str, value=None):
    """Define o estado atual de um sinal"""
    key = signal_state_key(symbol, timeframe, signal_type)
    
    data = {"side": side.upper(), "timestamp": int(time.time())}
    if value is not None:
        data["value"] = str(value)
    
    r.hset(key, mapping=data)
    r.expire(key, 86400)
    
    print(f"[SIGNAL UPDATE] {signal_type.upper()} → {side.upper()}" + 
          (f" (value={value})" if value else ""))

def get_signal_state(symbol: str, timeframe: str, signal_type: str) -> Optional[dict]:
    """Obtém o estado atual de um sinal"""
    key = signal_state_key(symbol, timeframe, signal_type)
    data = r.hgetall(key)
    
    if not data or "side" not in data:
        return None
    
    result = {"side": data["side"], "timestamp": int(data.get("timestamp", 0))}
    if "value" in data:
        result["value"] = float(data["value"])
    
    return result

def check_alignment(symbol: str, timeframe: str) -> Optional[str]:
    """Verifica se todos os 3 sinais estão alinhados"""
    confirmation = get_signal_state(symbol, timeframe, "confirmation")
    technical = get_signal_state(symbol, timeframe, "technical")
    confidence = get_signal_state(symbol, timeframe, "confidence")
    
    if not (confirmation and technical and confidence):
        print(f"[ALIGNMENT] Faltam sinais - conf={bool(confirmation)}, tech={bool(technical)}, confidence={bool(confidence)}")
        return None
    
    if is_confirmation_already_used(symbol, timeframe):
        print(f"[ALIGNMENT] Confirmation já foi usado para abrir posição")
        return None
    
    if not are_signals_fresh(symbol, timeframe, max_age_minutes=120):
        print(f"[ALIGNMENT] Sinais muito antigos, ignorando alinhamento")
        return None
    
    conf_side = confirmation.get("side")
    tech_side = technical.get("side")
    conf_side_val = confidence.get("side")
    conf_score = confidence.get("value", 0)
    
    if conf_score < CONF_THRESHOLD:
        print(f"[ALIGNMENT] Confidence score baixo: {conf_score} < {CONF_THRESHOLD}")
        return None
    
    if conf_side == tech_side == conf_side_val:
        print(f"[ALIGNMENT] ✔ ALINHADO em {conf_side} (confidence={conf_score})")
        return conf_side
    else:
        print(f"[ALIGNMENT] Não alinhado - conf={conf_side}, tech={tech_side}, confidence={conf_side_val}")
        return None

def clear_all_signals(symbol: str, timeframe: str):
    """Limpa todos os estados de sinais"""
    for signal_type in ["confirmation", "technical", "confidence"]:
        key = signal_state_key(symbol, timeframe, signal_type)
        r.delete(key)
    print(f"[CLEAR] Todos os sinais de {symbol}:{timeframe} limpos")

# ---------- Gestão de Posições ----------
def get_position(symbol: str, timeframe: str) -> Optional[str]:
    key = f"pos:{REDIS_PREFIX}{symbol.upper()}:{timeframe}"
    side = r.get(key)
    result = side.upper() if side else None
    print(f"[DEBUG] get_position('{symbol}', '{timeframe}') -> key='{key}', redis_value='{side}', returning={result}")
    return result

def set_position(symbol: str, timeframe: str, side: Optional[str]):
    key = f"pos:{REDIS_PREFIX}{symbol.upper()}:{timeframe}"
    if side:
        r.set(key, side.upper())
        print(f"[DEBUG] set_position -> SET '{key}' = '{side.upper()}'")
    else:
        r.delete(key)
        print(f"[DEBUG] set_position -> DELETE '{key}'")

# ---------- CCXT Exchange ----------
def normalize_symbol(symbol: str) -> str:
    if "/" in symbol:
        return symbol
    else:
        s = symbol.upper()
        if s.endswith("USDT"):
            base = s[:-4]
            return f"{base}/USDT:USDT"
        else:
            return s

def ccxt_exchange():
    if DRY_RUN:
        return None
    if not (KUCOIN_API_KEY and KUCOIN_API_SECRET and KUCOIN_PASSPHRASE):
        raise RuntimeError("KUCOIN_API_KEY/KUCOIN_API_SECRET/KUCOIN_PASSPHRASE ausentes.")
    
    config = {
        "apiKey": KUCOIN_API_KEY,
        "secret": KUCOIN_API_SECRET,
        "password": KUCOIN_PASSPHRASE,
        "enableRateLimit": True,
        "options": {
            "defaultType": "swap",
            "versions": {
                "public": {
                    "GET": {
                        "currencies/{currency}": "v2",
                    },
                },
                "private": {
                    "POST": {
                        "order": "v2",
                    },
                },
            },
        },
    }
    
    if USE_SANDBOX:
        config["hostname"] = "api-sandbox.kucoin.com"
        print("[INFO] Modo SANDBOX ativado")
    
    ex = ccxt.kucoinfutures(config)
    return ex

def quantize_amount(ex, markets, symbol_ccxt: str, raw_qty: float) -> float:
    try:
        return float(ex.amount_to_precision(symbol_ccxt, raw_qty))
    except Exception:
        pass
    
    precision_amt = markets[symbol_ccxt].get("precision", {}).get("amount", 4)
    if isinstance(precision_amt, int):
        return float(Decimal(raw_qty).quantize(Decimal(10) ** -precision_amt, rounding=ROUND_DOWN))
    
    step = markets[symbol_ccxt].get("limits", {}).get("amount", {}).get("min", 0.0001)
    step = float(step) if step else 0.0001
    return float((Decimal(raw_qty) / Decimal(step)).to_integral_value(rounding=ROUND_DOWN) * Decimal(step))

def _get_open_side_and_size_kucoin(ex, symbol_ccxt: str) -> Tuple[Optional[str], float]:
    side = None
    size = 0.0
    
    try:
        positions = ex.fetch_positions([symbol_ccxt])
        print(f"[DEBUG] Buscou {len(positions)} posições da exchange")
    except Exception as e:
        print(f"[WARN] fetch_positions falhou: {e}")
        return None, 0.0
    
    for p in positions or []:
        if p.get("symbol") == symbol_ccxt:
            contracts = p.get("contracts", 0) or p.get("contractSize", 0) or p.get("size", 0)
            if contracts and float(contracts) > 0:
                size = float(contracts)
                p_side = (p.get("side") or "").lower()
                if p_side in ("long", "buy"):
                    side = "LONG"
                elif p_side in ("short", "sell"):
                    side = "SHORT"
                print(f"[DEBUG] Exchange tem posição: {side} com {size} contratos")
                break
    
    if not side:
        print(f"[DEBUG] Exchange NÃO tem posição aberta")
    
    return side, size

# ---------- Place Order ----------
def place_order(symbol: str, side: str) -> dict:
    """Abre posição com Stop Loss"""
    if not WORKER_ENABLED:
        print("[INFO] WORKER_ENABLED=false, ordem não será executada")
        return {"status": "worker_disabled"}
    if DRY_RUN:
        print("[INFO] DRY_RUN=true, simulando ordem")
        return {"status": "dry_run", "symbol": symbol, "side": side}

    try:
        ex = ccxt_exchange()
        symbol_ccxt = normalize_symbol(symbol)
        
        markets = ex.load_markets(reload=True)
        
        if symbol_ccxt not in markets:
            return {"status": "error", "error": f"Símbolo não suportado: {symbol_ccxt}"}

        print(f"\n{'='*60}")
        print(f"[INFO] Preparando ordem {side} para {symbol_ccxt}")
        print(f"[CONFIG] ORDER_PCT={ORDER_PCT}, LEVERAGE={LEVERAGE}, STOP_LOSS_PCT={STOP_LOSS_PCT}")
        print(f"{'='*60}")

        # Configurar leverage
        try:
            print(f"[INFO] Configurando leverage para {LEVERAGE}x")
            ex.set_leverage(LEVERAGE, symbol_ccxt)
            print(f"[SUCCESS] Leverage configurado para {LEVERAGE}x")
        except Exception as e:
            print(f"[WARN] Erro ao configurar leverage: {e}")

        # Verificar posições existentes
        try:
            positions = ex.fetch_positions([symbol_ccxt])
            for pos in positions:
                if pos.get("symbol") == symbol_ccxt and pos.get("contracts", 0) > 0:
                    pos_contracts = pos.get("contracts")
                    pos_side = pos.get("side", "").lower()
                    
                    if (side.upper() == "LONG" and pos_side in ["short", "sell"]) or \
                       (side.upper() == "SHORT" and pos_side in ["long", "buy"]):
                        print(f"[INFO] Fechando posição oposta: {pos_side} ({pos_contracts} contratos)")
                        
                        close_side = "buy" if pos_side in ["short", "sell"] else "sell"
                        
                        close_order = ex.create_order(
                            symbol=symbol_ccxt,
                            type="market",
                            side=close_side,
                            amount=pos_contracts,
                            params={"reduceOnly": True}
                        )
                        print(f"[SUCCESS] Posição oposta fechada: {close_order.get('id')}")
                        time.sleep(3)
                    
                    elif (side.upper() == "LONG" and pos_side in ["long", "buy"]) or \
                         (side.upper() == "SHORT" and pos_side in ["short", "sell"]):
                        print(f"[INFO] Já existe posição {pos_side}")
                        return {
                            "status": "position_already_exists",
                            "symbol": symbol_ccxt,
                            "side": pos_side,
                            "contracts": pos_contracts
                        }
                        
        except Exception as e:
            print(f"[WARN] Erro ao verificar posições: {e}")

        # Buscar saldo
        try:
            bal = ex.fetch_balance()
            free = 0.0
            if "USDT" in bal and isinstance(bal["USDT"], dict):
                free = float(bal["USDT"].get("free", 0) or 0)
            print(f"[INFO] Saldo livre USDT: {free}")
        except Exception as e:
            return {"status": "error", "error": f"Erro ao buscar saldo: {e}"}
        
        if free <= 0:
            return {"status": "error", "error": "Saldo insuficiente"}

        # Buscar preço
        try:
            ticker = ex.fetch_ticker(symbol_ccxt)
            price = float(ticker.get("last", 0) or ticker.get("close", 0))
            print(f"[INFO] Preço atual: {price}")
        except Exception as e:
            return {"status": "error", "error": f"Erro ao buscar preço: {e}"}
        
        if price <= 0:
            return {"status": "error", "error": "Preço inválido"}

        # Calcular quantidade
        usdt_amount = free * ORDER_PCT * LEVERAGE
        contracts = usdt_amount / price
        contracts = quantize_amount(ex, markets, symbol_ccxt, contracts)
        
        print(f"[INFO] Quantidade calculada: {contracts} contratos")
        print(f"[INFO] Valor USDT: {usdt_amount:.2f}")

        # Criar ordem principal
        order_side = "buy" if side.upper() == "LONG" else "sell"
        
        try:
            print(f"[INFO] Criando ordem {order_side} de {contracts} {symbol_ccxt}")
            
            order = ex.create_order(
                symbol=symbol_ccxt,
                type="market",
                side=order_side,
                amount=contracts
            )
            
            print(f"[SUCCESS] Ordem executada: {order.get('id')}")
            
            # Criar Stop Loss
            try:
                entry_price = float(order.get("average", price))
                
                if side.upper() == "LONG":
                    stop_price = entry_price * (1 - STOP_LOSS_PCT)
                    sl_side = "sell"
                else:
                    stop_price = entry_price * (1 + STOP_LOSS_PCT)
                    sl_side = "buy"
                
                stop_price = float(ex.price_to_precision(symbol_ccxt, stop_price))
                
                print(f"[INFO] Criando Stop Loss em {stop_price}")
                
                sl_order = ex.create_order(
                    symbol=symbol_ccxt,
                    type="market",
                    side=sl_side,
                    amount=contracts,
                    stopPrice=stop_price,
                    params={
                        "stopPrice": stop_price,
                        "triggerPrice": stop_price,
                        "reduceOnly": True,
                        "closeOrder": True
                    }
                )
                
                print(f"[SUCCESS] Stop Loss criado: {sl_order.get('id')}")
                
            except Exception as e:
                print(f"[ERROR] Erro ao criar Stop Loss: {e}")
            
            return {
                "status": "opened_market",
                "symbol": symbol_ccxt,
                "side": side,
                "contracts": contracts,
                "order_id": order.get("id"),
                "entry_price": entry_price,
                "stop_loss": stop_price if 'stop_price' in locals() else None
            }
            
        except Exception as e:
            error_msg = str(e)[:200]
            print(f"[ERROR] Falha ao criar ordem: {error_msg}")
            return {"status": "error", "error": error_msg}
    
    except Exception as e:
        error_msg = str(e)[:200]
        print(f"[ERROR] Erro geral: {error_msg}")
        return {"status": "error", "error": error_msg}

def close_position(symbol: str, side: str) -> dict:
    """Fecha posição existente"""
    if DRY_RUN:
        return {"status": "dry_run"}
    
    try:
        ex = ccxt_exchange()
        symbol_ccxt = normalize_symbol(symbol)
        
        markets = ex.load_markets(reload=True)
        
        open_side, initial_amt = _get_open_side_and_size_kucoin(ex, symbol_ccxt)
        if not open_side or initial_amt <= 0:
            return {"status": "no_position", "symbol": symbol_ccxt}

        print(f"[INFO] Fechando posição {open_side} de {initial_amt} {symbol_ccxt}")

        try:
            ex.cancel_all_orders(symbol_ccxt)
        except Exception as e:
            print(f"[WARN] cancel_all_orders falhou: {e}")

        close_side = "sell" if open_side == "LONG" else "buy"
        
        try:
            order = ex.create_order(
                symbol=symbol_ccxt,
                type="market",
                side=close_side,
                amount=initial_amt,
                params={"reduceOnly": True}
            )
            
            print(f"[SUCCESS] Posição fechada: {order.get('id')}")
            return {
                "status": "closed",
                "symbol": symbol_ccxt,
                "qty": initial_amt,
                "order_id": order.get("id")
            }
            
        except Exception as e:
            return {
                "status": "error",
                "error": f"Falha ao fechar: {str(e)[:200]}",
                "symbol": symbol_ccxt,
                "qty": initial_amt
            }
    
    except Exception as e:
        return {"status": "error", "error": str(e)[:200]}

# ---------- Tentar Abrir se Alinhado ----------
def try_open_if_aligned(symbol: str, timeframe: str) -> dict:
    """Verifica alinhamento e tenta abrir posição"""
    print(f"\n[CHECK] Verificando alinhamento para {symbol}:{timeframe}")
    
    current_pos_redis = get_position(symbol, timeframe)
    aligned_side = check_alignment(symbol, timeframe)
    
    if not aligned_side:
        return {
            "status": "waiting_alignment",
            "current_position": current_pos_redis,
            "signals": {
                "confirmation": get_signal_state(symbol, timeframe, "confirmation"),
                "technical": get_signal_state(symbol, timeframe, "technical"),
                "confidence": get_signal_state(symbol, timeframe, "confidence")
            }
        }
    
    # Verificação com exchange
    print(f"[CHECK] Sinais alinhados em {aligned_side}, verificando exchange...")
    
    if not DRY_RUN and WORKER_ENABLED:
        try:
            ex = ccxt_exchange()
            symbol_ccxt = normalize_symbol(symbol)
            
            open_side_exchange, qty = _get_open_side_and_size_kucoin(ex, symbol_ccxt)
            
            if current_pos_redis and (not open_side_exchange or qty <= 0):
                print(f"[SYNC] Redis indicava {current_pos_redis} mas exchange não tem posição!")
                print(f"[SYNC] Corrigindo Redis...")
                set_position(symbol, timeframe, None)
                current_pos_redis = None
            
            elif current_pos_redis and open_side_exchange and open_side_exchange.upper() != current_pos_redis.upper():
                print(f"[SYNC] Redis={current_pos_redis}, Exchange={open_side_exchange}")
                print(f"[SYNC] Atualizando Redis...")
                set_position(symbol, timeframe, open_side_exchange.upper())
                current_pos_redis = open_side_exchange.upper()
            
            if open_side_exchange and open_side_exchange.upper() == aligned_side.upper():
                print(f"[CHECK] Exchange já tem {open_side_exchange}, não abrindo novamente")
                return {
                    "status": "position_already_open_same_side",
                    "current_position": open_side_exchange,
                    "aligned_side": aligned_side,
                    "qty": qty
                }
                
        except Exception as e:
            print(f"[WARN] Erro ao verificar exchange: {e}")
    
    if current_pos_redis and current_pos_redis.upper() == aligned_side.upper():
        print(f"[CHECK] Redis confirma {current_pos_redis}, não abrindo")
        return {
            "status": "position_already_open_same_side",
            "current_position": current_pos_redis,
            "aligned_side": aligned_side
        }
    
    # Abrir posição
    print(f"[ACTION] Abrindo posição {aligned_side}")
    res = place_order(symbol, aligned_side)
    
    if isinstance(res, dict) and res.get("status") == "opened_market":
        set_position(symbol, timeframe, aligned_side.upper())
        mark_confirmation_used(symbol, timeframe)
        clear_all_signals(symbol, timeframe)
        print(f"[SUCCESS] Posição {aligned_side} aberta")
        
        return {
            "status": "position_opened",
            "side": aligned_side,
            "exchange_response": res,
            "confirmation_consumed": True
        }
    else:
        print(f"[ERROR] Falha ao abrir")
        return {
            "status": "open_attempt_failed",
            "aligned_side": aligned_side,
            "exchange_response": res
        }

# ---------- Routes ----------
@app.get("/healthz")
def healthz():
    return {"status": "ok", "bot": "kucoin", "version": "6.4-no-hmac", "hmac_required": False}

@app.post("/webhook")
async def webhook(
    request: Request,
    symbol: str = Query(default="BTCUSDT", description="Trading symbol"),
    timeframe: str = Query(default="1m", description="Timeframe (ignored)")
):
    raw = await request.body()
    idem = request.headers.get("X-Idempotency-Key", "")
    
    if not idempotent(idem):
        return JSONResponse({"status": "duplicate"}, status_code=200)

    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="invalid json")

    signal_type = data.get("signal_type")
    symbol = symbol.upper()
    timeframe = "1m"  # FORCE ALL SIGNALS TO USE SAME TIMEFRAME
    side = (data.get("side") or data.get("direction") or "LONG").upper()

    if signal_type not in ("confirmation", "technical", "confidence"):
        raise HTTPException(status_code=400, detail="invalid signal_type")

    print(f"\n{'='*60}")
    print(f"[WEBHOOK] {signal_type.upper()} → {side}")
    print(f"{'='*60}")

    current_pos = get_position(symbol, timeframe)
    
    if signal_type == "confirmation":
        clear_used_confirmation_if_new(symbol, timeframe)
        
        if current_pos and current_pos.upper() != side.upper():
            print(f"[ACTION] Confirmation oposto - Fechando {current_pos}")
            res = close_position(symbol, current_pos)
            set_position(symbol, timeframe, None)
            clear_all_signals(symbol, timeframe)
            set_signal_state(symbol, timeframe, "confirmation", side)
            
            return {
                "status": "position_closed_by_opposite_confirmation",
                "was": current_pos,
                "new_confirmation": side,
                "exchange_response": res
            }
        
        set_signal_state(symbol, timeframe, "confirmation", side)
        return try_open_if_aligned(symbol, timeframe)
    
    if signal_type == "technical":
        set_signal_state(symbol, timeframe, "technical", side)
        return try_open_if_aligned(symbol, timeframe)
    
    if signal_type == "confidence":
        conf_score = float(data.get("confidence_score", 0) or data.get("value", 0))
        set_signal_state(symbol, timeframe, "confidence", side, conf_score)
        return try_open_if_aligned(symbol, timeframe)
    
    return {"status": "ignored"}

@app.get("/signal-status")
def signal_status(
    symbol: str = Query("BTCUSDT"),
    timeframe: str = Query("1m")
):
    aligned = check_alignment(symbol, timeframe)
    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "current_position": get_position(symbol, timeframe),
        "signals": {
            "confirmation": get_signal_state(symbol, timeframe, "confirmation"),
            "technical": get_signal_state(symbol, timeframe, "technical"),
            "confidence": get_signal_state(symbol, timeframe, "confidence")
        },
        "aligned_side": aligned,
        "is_aligned": aligned is not None,
        "timestamp": datetime.now().isoformat()
    }

@app.get("/current-positions")
def current_positions():
    try:
        ex = ccxt_exchange()
        positions = ex.fetch_positions()
        
        open_positions = []
        for p in positions:
            if p.get("contracts", 0) > 0:
                open_positions.append({
                    "symbol": p.get("symbol"),
                    "side": p.get("side"),
                    "contracts": p.get("contracts"),
                    "unrealizedPnl": p.get("unrealizedPnl"),
                    "percentage": p.get("percentage"),
                    "leverage": p.get("leverage")
                })
        
        return {"positions_count": len(open_positions), "positions": open_positions}
    except Exception as e:
        return {"error": str(e)[:200]}

@app.post("/force-clear-all")
def force_clear_all():
    """Limpa tudo do Redis"""
    try:
        deleted = 0
        patterns = [
            f"{REDIS_PREFIX}*",
            f"pos:{REDIS_PREFIX}*",
            f"idemp:{REDIS_PREFIX}*",
            "*BTCUSDT*kucoin*"
        ]
        
        for pattern in patterns:
            keys = r.keys(pattern)
            if keys:
                r.delete(*keys)
                deleted += len(keys)
        
        return {"deleted": deleted}
    except Exception as e:
        return {"error": str(e)}

@app.post("/force-close-all")
async def force_close_all():
    """Fecha todas as posições"""
    try:
        ex = ccxt_exchange()
        positions = ex.fetch_positions()
        closed = []
        
        for pos in positions:
            if pos.get("contracts", 0) > 0:
                symbol = pos.get("symbol")
                side = pos.get("side", "").lower()
                contracts = pos.get("contracts")
                
                close_side = "buy" if side in ["short", "sell"] else "sell"
                
                try:
                    order = ex.create_order(
                        symbol=symbol,
                        type="market",
                        side=close_side,
                        amount=contracts,
                        params={"reduceOnly": True}
                    )
                    closed.append({
                        "symbol": symbol,
                        "side": side,
                        "contracts": contracts,
                        "order_id": order.get("id")
                    })
                except Exception as e:
                    closed.append({"symbol": symbol, "error": str(e)[:200]})
        
        return {"status": "completed", "closed_positions": closed}
        
    except Exception as e:
        return {"status": "error", "error": str(e)[:200]}

@app.get("/flags")
def flags():
    return {
        "HMAC_REQUIRED": False,
        "WORKER_ENABLED": WORKER_ENABLED,
        "DRY_RUN": DRY_RUN,
        "USE_SANDBOX": USE_SANDBOX,
        "ORDER_PCT": ORDER_PCT,
        "LEVERAGE": LEVERAGE,
        "STOP_LOSS_PCT": STOP_LOSS_PCT,
        "CONF_THRESHOLD": CONF_THRESHOLD
    }

@app.on_event("startup")
def on_startup():
    try:
        r.ping()
        print(f"[OK] Redis conectado")
    except Exception as e:
        raise RuntimeError(f"Redis: {e}")
    
    mode = "SANDBOX" if USE_SANDBOX else "REAL"
    print(f"\n{'='*60}")
    print(f"[INFO] KuCoin Bot v6.4 (NO HMAC) iniciado")
    print(f"[INFO] HMAC Validation: DISABLED")
    print(f"[INFO] Mode: {mode}")
    print(f"[INFO] Worker: {WORKER_ENABLED}")
    print(f"[INFO] Dry Run: {DRY_RUN}")
    print(f"[CONFIG] Leverage: {LEVERAGE}x")
    print(f"[CONFIG] Order %: {ORDER_PCT*100}%")
    print(f"[CONFIG] Stop Loss: {STOP_LOSS_PCT*100}%")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    print(f"[INFO] Porta {port}")
    uvicorn.run(app, host="0.0.0.0", port=port)
