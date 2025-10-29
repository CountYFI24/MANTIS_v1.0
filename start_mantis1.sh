#!/bin/bash
set -euo pipefail

APP_DIR="$HOME/MANTIS1"
VENV_DIR="$HOME/MANTIS/venv310"   # adjust if your venv is elsewhere
cd "$APP_DIR"

# --- Nuke bleedover ---
unset HOTKEY || true
unset hotkey || true
for k in HTTP_PROXY HTTPS_PROXY ALL_PROXY http_proxy https_proxy all_proxy; do
  unset "$k" || true
done

# --- Activate venv (optional but recommended) ---
if [ -d "$VENV_DIR" ]; then
  # shellcheck disable=SC1090
  source "$VENV_DIR/bin/activate"
fi

# --- Load .env (may contain old MANTIS values) ---
if [ -f ".env" ]; then
  while IFS='=' read -r k v; do
    if [ -z "${k// /}" ] || [[ "$k" =~ ^# ]]; then continue; fi
    v="${v%\"}"; v="${v#\"}"; v="${v%\'}"; v="${v#\'}"
    export "$k"="$v"
  done < .env
fi

###########################
# FORCE MANTIS1 SETTINGS  #
###########################

# 1) Hard override with the exact MANTIS1 ss58 to bypass wallet resolution
export HOTKEY="5GbdL4um2tLufkEkUuCZpWj6aW53ogjrwgBDEFAM4K6ni2Wx"

# 2) Still set wallet/hotkey name for metrics, etc. (won’t be used for resolution since HOTKEY is set)
export WALLET="MANTIS"
export HOTKEY_NAME="MANTIS1"

# 3) Force the correct bucket + public host for MANTIS1
export BUCKET="mantis1"
export PUBLIC_BASE="https://pub-7b060a74e40143d89605c8897a04009f.r2.dev"

# Network / cadence
export NETWORK="${NETWORK:-finney}"
export NETUID="${NETUID:-123}"
export LOCK_SECONDS="${LOCK_SECONDS:-75}"
export SLEEP_SECS="${SLEEP_SECS:-60}"

# Logging
export LOG_LEVEL="${LOG_LEVEL:-DEBUG}"

# R2 creds (must be valid for uploads)
export R2_ACCOUNT_ID="${R2_ACCOUNT_ID:-}"
export R2_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:-}"
export R2_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:-}"

# Proxy safety
export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,::1,.r2.dev,api.drand.sh,api.kraken.com,api.exchange.coinbase.com,api.coingecko.com}"
export no_proxy="$NO_PROXY"

# --- Run optimized miner ---
exec python3 run_miner.py
