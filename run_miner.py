#!/usr/bin/env python3
# run_miner.py — verbose miner with LBFGS-compliant 17-dim payloads
import os, json, math, time, sys, requests, random, hashlib
from datetime import datetime
from typing import List, Tuple, Dict
from statistics import mean, pstdev

# ---------- Minimal .env loader (no dependencies) ----------
def load_dotenv_simple(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                # don't overwrite existing env
                if k and (k not in os.environ):
                    os.environ[k] = v
    except FileNotFoundError:
        pass

# load local .env next to this file
load_dotenv_simple(os.path.join(os.path.dirname(__file__), ".env"))

# ---------- prevent proxy bleed unless explicitly allowed ----------
if os.getenv("FORCE_PROXY", "0") != "1":
    for key in ["HTTP_PROXY","HTTPS_PROXY","ALL_PROXY","http_proxy","https_proxy","all_proxy"]:
        if key in os.environ:
            del os.environ[key]
# still allow NO_PROXY (or set sane defaults)
_default_no_proxy = "localhost,127.0.0.1,::1,.r2.dev,api.drand.sh,api.kraken.com,api.exchange.coinbase.com,api.coingecko.com"
if not os.getenv("NO_PROXY"):
    os.environ["NO_PROXY"] = _default_no_proxy
    os.environ["no_proxy"] = _default_no_proxy

# ---------- Resolve hotkey from env or bittensor ----------
def resolve_hotkey_ss58() -> str:
    # 1) HOTKEY explicit override wins if present
    hk = os.getenv("HOTKEY", "").strip()
    if len(hk) >= 48 and hk[0] in "123456789ABCDEFGHJKLMNPQRSTUVWXYZ":
        print(f"[wallet] using explicit HOTKEY override -> {hk}", flush=True)
        return hk

    # 2) Otherwise resolve via bittensor from WALLET / HOTKEY_NAME
    wallet_name = os.getenv("WALLET", "MANTIS")
    hotkey_name = os.getenv("HOTKEY_NAME", "MANTIS")
    try:
        import bittensor as bt
        w = bt.wallet(name=wallet_name, hotkey=hotkey_name)
        ss58 = getattr(getattr(w, "hotkey", None), "ss58_address", None)
        if not ss58:
            raise RuntimeError("Got empty ss58 from wallet")
        print(f"[wallet] using {wallet_name}/{hotkey_name} -> {ss58}", flush=True)
        return ss58
    except Exception as e:
        print(f"[wallet] ERROR resolving {wallet_name}/{hotkey_name}: {e}", flush=True)
        raise SystemExit(2)

# ---------- Imports that depend on env / config ----------
from config import CHALLENGES, OWNER_HPKE_PUBLIC_KEY_HEX
from generate_and_encrypt import generate_v2  # returns v2 envelope (dict)

# ---------------- Env ----------------
# Prefer R2_ACCOUNT_ID but support legacy ACCOUNT_ID
ACCOUNT_ID   = os.environ.get("R2_ACCOUNT_ID") or os.environ.get("ACCOUNT_ID") or ""
BUCKET       = os.environ.get("BUCKET", "mantis")
LOCK_SECS    = int(os.environ.get("LOCK_SECONDS", "30"))
SLEEP_SECS   = int(os.environ.get("SLEEP_SECS", os.environ.get("SLEEP_SECONDS", "60")))
NETUID       = int(os.environ.get("NETUID", "123"))
NETWORK      = os.environ.get("NETWORK", "finney")
LOG_LEVEL    = os.environ.get("LOG_LEVEL", "INFO").upper()
PUBLIC_GET_CHECK = os.environ.get("PUBLIC_GET_CHECK", "1") == "1"

# Resolve active hotkey (this controls the object name in R2)
HOTKEY       = resolve_hotkey_ss58()

# Public dev base (keep your default host unless overridden)
PUBLIC_BASE  = os.environ.get("PUBLIC_BASE", "https://pub-c173aec5bac847ab9f4b4890fc808699.r2.dev")
PUBLIC_URL   = f"{PUBLIC_BASE.rstrip('/')}/{HOTKEY}"

# Symbols for feature diversity
SYMBOLS = ["BTC", "ETH", "SOL", "BNB", "DOGE", "AVAX", "ADA"]

# ---------------- Logging ----------------
LOG_DIR  = os.path.expanduser("~/MANTIS/logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "mantis_miner.log")

LEVELS = {"DEBUG":10, "INFO":20, "WARN":30, "WARNING":30, "ERROR":40}
CUR_LEVEL = LEVELS.get(LOG_LEVEL, 20)

def _log(level: str, msg: str):
    if LEVELS.get(level, 99) < CUR_LEVEL: return
    line = f"[{datetime.utcnow().isoformat()}Z] {level:<5} {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass

def log(msg: str): _log("INFO", msg)
def dbg(msg: str): _log("DEBUG", msg)
def warn(msg: str): _log("WARN", msg)
def err(msg: str): _log("ERROR", msg)

# ---------------- R2 client ----------------
_s3 = None
def r2_client():
    global _s3
    if _s3 is not None:
        return _s3
    try:
        import boto3
        from botocore.config import Config
        _s3 = boto3.client(
            "s3",
            endpoint_url=(f"https://{ACCOUNT_ID}.r2.cloudflarestorage.com" if ACCOUNT_ID else None),
            aws_access_key_id=os.environ.get("R2_ACCESS_KEY_ID"),
            aws_secret_access_key=os.environ.get("R2_SECRET_ACCESS_KEY"),
            config=Config(s3={"addressing_style": "virtual"}, signature_version="s3v4"),
        )
        return _s3
    except Exception as e:
        warn(f"R2 client not configured ({e}). Will only write locally).")
        return None

# ---------------- Market data ----------------
UA = {"User-Agent": "mantis-miner/1.4 (+https://github.com/Barbariandev/MANTIS)"}

def timed(fn, *a, **k):
    t0 = time.time()
    out = fn(*a, **k)
    return out, time.time() - t0

def _fetch_coinbase(symbol: str, limit: int) -> list:
    prod = f"{symbol}-USD"
    url = f"https://api.exchange.coinbase.com/products/{prod}/candles?granularity=60"
    r = requests.get(url, headers=UA, timeout=6)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, dict) and data.get("message"):
        raise ValueError(data["message"])
    closes = [float(row[4]) for row in data if isinstance(row, list) and len(row) >= 5]
    closes.reverse()
    if not closes: raise ValueError("coinbase: no closes")
    return closes[-limit:]

KRAKEN_MAP = {"BTC":"XBTUSD","ETH":"ETHUSD","SOL":"SOLUSD","DOGE":"DOGEUSD","AVAX":"AVAXUSD","ADA":"ADAUSD"}
def _fetch_kraken(symbol: str, limit: int) -> list:
    pair = KRAKEN_MAP.get(symbol)
    if not pair: raise ValueError("kraken: no pair for " + symbol)
    url = f"https://api.kraken.com/0/public/OHLC?pair={pair}&interval=1"
    j = requests.get(url, headers=UA, timeout=6).json()
    if j.get("error"): raise ValueError("kraken: " + ";".join(j["error"]))
    res = next(iter(j.get("result", {}).values()), [])
    closes = [float(row[4]) for row in res if isinstance(row, list) and len(row) >= 5]
    if not closes: raise ValueError("kraken: no closes")
    return closes[-limit:]

CG_ID = {"BTC":"bitcoin","ETH":"ethereum","SOL":"solana","BNB":"binancecoin","DOGE":"dogecoin","AVAX":"avalanche-2","ADA":"cardano"}
def _fetch_coingecko(symbol: str, limit: int) -> list:
    cid = CG_ID.get(symbol)
    if not cid: raise ValueError("coingecko: no id for " + symbol)
    url = f"https://api.coingecko.com/api/v3/coins/{cid}/market_chart?vs_currency=usd&days=1&interval=minutely"
    j = requests.get(url, headers=UA, timeout=8).json()
    prices = j.get("prices", [])
    closes = [float(p[1]) for p in prices if isinstance(p, list) and len(p) >= 2]
    if not closes: raise ValueError("coingecko: no closes")
    return closes[-limit:]

def fetch_closes(symbol: str, limit: int) -> list:
    errs = []
    for name, fn in (("coinbase", _fetch_coinbase), ("kraken", _fetch_kraken), ("coingecko", _fetch_coingecko)):
        try:
            arr, dt = timed(fn, symbol, limit)
            dbg(f"[data] {name} {symbol} fetched {len(arr)} closes in {dt:.3f}s")
            return arr[-limit:]
        except Exception as e:
            errs.append(f"{name}: {e}")
    warn(f"[data] all providers failed for {symbol}: " + " | ".join(errs))
    return []

# ---------------- Featurization helpers ----------------
def clip_unit(x: float) -> float:
    return -1.0 if x < -1.0 else (1.0 if x > 1.0 else x)

def norm_to_unit(xs: list) -> list:
    if not xs: return []
    mn, mx = min(xs), max(xs)
    if mx - mn < 1e-12: return [0.0]*len(xs)
    return [clip_unit(((x - mn) / (mx - mn)) * 2.0 - 1.0) for x in xs]

def series_returns(closes: list) -> list:
    return [ (closes[i]/closes[i-1] - 1.0) for i in range(1, len(closes)) ]

def rsi(values: list, window: int = 14) -> list:
    if len(values) < window + 1: return []
    gains, losses = [], []
    rsis = []
    for i in range(1, len(values)):
        ch = values[i] - values[i-1]
        gains.append(max(ch, 0.0)); losses.append(-min(ch, 0.0))
        if i >= window:
            avg_gain = sum(gains[i-window:i]) / window
            avg_loss = sum(losses[i-window:i]) / window
            rs = float('inf') if avg_loss == 0 else avg_gain / max(avg_loss, 1e-12)
            rsis.append(100.0 - (100.0 / (1.0 + rs)))
    return [clip_unit(r/50.0 - 1.0) for r in rsis]

def zscore(xs: list, window: int) -> list:
    out = []
    for i in range(len(xs)):
        lo = max(0, i-window+1)
        seg = xs[lo:i+1]
        if len(seg) < 2: out.append(0.0); continue
        m = mean(seg); sd = pstdev(seg) or 1e-12
        out.append(clip_unit((xs[i]-m)/(sd*4.0)))
    return out

def _softmax(logits: List[float]) -> List[float]:
    m = max(logits)
    ex = [math.exp(x - m) for x in logits]
    s = sum(ex) or 1.0
    return [v/s for v in ex]

# ---------------- Embeddings builders ----------------
def _symbol_for_index(idx: int) -> str:
    base = SYMBOLS[idx % len(SYMBOLS)]
    return random.choice(SYMBOLS) if random.random() < 0.15 else base

def _lbfgs_payload_17(closes: list) -> List[float]:
    rets = series_returns(closes)
    if len(rets) < 25:
        p = [0.2]*5
        qs = [0.62, 0.50, 0.35] * 4
        return p + qs

    H = 20
    window = rets[-H:]
    mu = mean(window)
    sd = pstdev(window) or 1e-6
    z = mu / sd

    bucket_logits = [
        -abs(z + 2.0),
        -abs(z + 1.5),
        -abs(z + 0.0),
        -abs(z - 1.5),
        -abs(z - 2.0),
    ]
    p = _softmax(bucket_logits)
    eps = 1e-6
    p = [max(eps, min(1.0 - eps, v)) for v in p]
    s = sum(p);  p = [v/s for v in p]

    def sig(x): return 1.0 / (1.0 + math.exp(-x))
    thr = [0.5, 1.0, 2.0]
    base = [sig(abs(z) - t) for t in thr]

    def nudged(vals, k):
        out = []
        off = (k - 2.5) * 0.15
        for v in vals:
            v2 = max(eps, min(1.0 - eps, v + off*0.15))
            out.append(v2)
        return out

    q_c1 = nudged(base, 1)
    q_c2 = nudged(base, 2)
    q_c3 = nudged(base, 3)
    q_c4 = nudged(base, 4)

    vec17 = p + q_c1 + q_c2 + q_c3 + q_c4
    if len(vec17) != 17:
        vec17 = (vec17 + [0.2]*17)[:17]
    vec17 = [min(1.0 - eps, max(eps, v)) for v in vec17]
    s = sum(vec17[:5]); vec17[:5] = [v / (s or 1.0) for v in vec17[:5]]
    return vec17

def make_vec(dim: int, idx: int) -> List[float]:
    symbol = SYMBOLS[idx % len(SYMBOLS)]
    need = max(dim + 180, 240)
    closes = fetch_closes(symbol, need)
    if not closes:
        if dim == 17:
            return [0.2]*5 + [0.5,0.5,0.5]*4
        return [0.0] * dim

    if dim == 17:
        return _lbfgs_payload_17(closes)

    rets = series_returns(closes)
    rsi_seq = rsi(closes, 14)

    if dim == 2:
        if len(rets) >= 20:
            mu = mean(rets[-20:])
            sd = pstdev(rets[-20:]) or 1e-6
            z = mu/sd
        else:
            z = 0.0
        p = 1/(1+math.exp(-3.5*z))
        q = max(0.0, min(1.0, abs(z)/2.0))
        return [max(-1.0, min(1.0, 2*p-1)), max(-1.0, min(1.0, 2*q-1))]

    feat = []
    feat += norm_to_unit(closes)[-dim:]
    scaled_rets = [clip_unit(x*40.0) for x in rets]
    feat += scaled_rets[-dim:]
    feat += (rsi_seq[-dim:] if rsi_seq else [])
    if len(feat) < dim:
        feat = ([feat[0]]*(dim-len(feat)) + feat) if feat else [0.0]*dim
    return [clip_unit(v) for v in feat[-dim:]]

def build_embeddings() -> Tuple[list, list]:
    embs = []
    dims = []
    for j, c in enumerate(CHALLENGES):
        dim = int(c["dim"]) if isinstance(c, dict) and "dim" in c else int(c)
        vec = make_vec(dim, j)
        embs.append(vec); dims.append(dim)
    return embs, dims

def summarize_vec(vec: List[float]) -> Dict[str, float]:
    if not vec: return {"len": 0, "min": 0, "max": 0, "mean": 0, "nonzero": 0}
    nz = sum(1 for x in vec if abs(x) > 1e-12)
    return {"len": len(vec), "min": min(vec), "max": max(vec), "mean": sum(vec)/len(vec), "nonzero": nz}

# ---------------- One cycle ----------------
def one_cycle():
    t0 = time.time()

    (embs, dims), t_build = timed(build_embeddings)
    dbg(f"[cycle] built {len(embs)} vectors in {t_build:.3f}s")

    for idx, vec in enumerate(embs):
        dim = dims[idx]
        stats = summarize_vec(vec)
        if dim == 17:
            p = vec[:5]
            q = vec[5:]
            dbg(f"[vec] idx={idx:02d} dim=17 p_sum={sum(p):.6f} "
                f"p_min={min(p):.4f} p_max={max(p):.4f} "
                f"q_min={min(q):.4f} q_max={max(q):.4f}")
        else:
            head = ", ".join(f"{vec[i]:+.3f}" for i in range(min(3, len(vec))))
            tail = ", ".join(f"{vec[-i-1]:+.3f}" for i in reversed(range(min(3, len(vec))))) if vec else ""
            dbg(f"[vec] idx={idx:02d} dim={dim} nonzero={stats['nonzero']}/{stats['len']} "
                f"min={stats['min']:+.3f} max={stats['max']:+.3f} mean={stats['mean']:+.3f} "
                f"head=[{head}] tail=[{tail}]")

    payload, t_enc = timed(
        generate_v2,
        hotkey=HOTKEY,
        lock_seconds=LOCK_SECS,
        owner_pk_hex=os.environ.get("OWNER_HPKE_PUBLIC_KEY_HEX", OWNER_HPKE_PUBLIC_KEY_HEX),
        payload_text=None,
        embeddings=embs,
    )

    round_ = payload.get("round", None)
    alg    = payload.get("alg", "?")
    hk_in_env = payload.get("hk")
    owner_pk  = payload.get("owner_pk")
    payload_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    sha_env = hashlib.sha256(payload_bytes).hexdigest()

    dbg(f"[env] alg={alg} round={round_} bytes={len(payload_bytes)} sha256={sha_env}")
    dbg(f"[env] hk={hk_in_env} owner_pk={str(owner_pk)[:16]}…")

    with open(HOTKEY, "wb") as f:
        f.write(payload_bytes)
    size = os.path.getsize(HOTKEY)
    dbg(f"[file] wrote {HOTKEY} ({size} bytes) sha256={sha_env[:12]}…")

    t_up0 = time.time()
    client = r2_client()
    if client and ACCOUNT_ID and os.environ.get("R2_ACCESS_KEY_ID") and os.environ.get("R2_SECRET_ACCESS_KEY"):
        with open(HOTKEY, "rb") as f:
            resp = client.put_object(
                Bucket=BUCKET, Key=HOTKEY, Body=f,
                ContentType="application/json", CacheControl="no-store",
            )
        etag = resp.get("ETag", "").strip('"') if isinstance(resp, dict) else ""
        vid  = resp.get("VersionId", "") if isinstance(resp, dict) else ""
        log(f"✅ Uploaded -> r2://{BUCKET}/{HOTKEY} (etag={etag} ver={vid} t={time.time()-t_up0:.3f}s)")
    else:
        log(f"✅ Wrote local file '{HOTKEY}' (R2 client disabled or creds missing)")

    # 5) Public-read verification
    if PUBLIC_GET_CHECK:
        try:
            r = requests.head(PUBLIC_URL, timeout=8)
            log(f"[pub] HEAD {PUBLIC_URL} -> {r.status_code}")
            if r.status_code != 200:
                warn("[pub] Non-200 for public object; check bucket public access OR path mismatch")
        except Exception as e:
            warn(f"[pub] HEAD failed: {e}")

    return round_

# ---------------- Metrics ----------------
def fetch_metrics():
    try:
        import bittensor as bt
        sub = bt.Subtensor(network=NETWORK)
        mg  = sub.metagraph(NETUID)
        block = sub.block
        if HOTKEY in mg.hotkeys:
            uid = mg.hotkeys.index(HOTKEY)
            return dict(
                Block=int(block),
                UID=int(uid),
                Incentive=float(mg.I[uid]),
                Trust=float(mg.T[uid]),
                Emission=float(mg.E[uid]),
            )
        return dict(Block=int(block), UID=None)
    except Exception as e:
        warn(f"metrics error: {e}")
        return None

# ---------------- Main ----------------
def main():
    log(f"Starting MANTIS miner | LOG_LEVEL={LOG_LEVEL} | net={NETWORK}:{NETUID} | lock={LOCK_SECS}s")
    log(f"Hotkey={HOTKEY} | Bucket={BUCKET} | Account={ACCOUNT_ID or 'N/A'}")
    okp = os.environ.get("OWNER_HPKE_PUBLIC_KEY_HEX", OWNER_HPKE_PUBLIC_KEY_HEX)
    log(f"Owner HPKE pubkey (first 16 hex)={okp[:16]}…")
    log(f"Public URL: {PUBLIC_URL}")
    time.sleep(random.uniform(0.5, 2.5))

    while True:
        try:
            cycle_t0 = time.time()
            round_ = one_cycle()

            mt0 = time.time()
            m = fetch_metrics()
            mt = time.time() - mt0
            if m and m.get("UID") is not None:
                log(f"📊 block={m['Block']} UID={m['UID']} | I={m['Incentive']:.6f} T={m['Trust']:.6f} E={m['Emission']:.6f} (metrics {mt:.3f}s)")
            elif m:
                log(f"📊 block={m['Block']} UID=? (not registered) (metrics {mt:.3f}s)")
            else:
                log("📊 Metrics unavailable this cycle")

            now = time.time()
            sleep_left = 60 - (now % 60)
            sleep_left = max(1.0, sleep_left + random.uniform(-1.0, 1.0))
            total = now - cycle_t0
            dbg(f"[cycle] total={total:.3f}s | next sleep={sleep_left:.1f}s | drand_round={round_}")
            log(f"--- Sleeping {sleep_left:.1f}s before next upload ---")
            time.sleep(sleep_left)

        except KeyboardInterrupt:
            log("Interrupted by user. Exiting.")
            sys.exit(0)
        except Exception as e:
            err(f"cycle failed: {e}")
            time.sleep(max(5.0, SLEEP_SECS))

if __name__ == "__main__":
    main()
