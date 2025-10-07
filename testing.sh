#!/usr/bin/env bash
set -euo pipefail

# Create a venv if not exists
if [[ ! -d .venv ]]; then
  python3 -m venv .venv
fi
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r requirements.txt

if [[ -f endpoint.txt ]]; then
  export GFD_ENDPOINT="$(cat endpoint.txt | tr -d '\r')"
fi
if [[ -f api_key.txt ]]; then
  export GFD_API_KEY="$(cat api_key.txt | tr -d '\r')"
fi

# Run for 60s by default to avoid infinite runs in CI
DURATION="${DURATION:-60}"
python optionchain_subscribe.py \
  --exchange "${EXCHANGE:-NFO}" \
  --product "${PRODUCT:-NIFTY}" \
  --expiry "${EXPIRY:-07OCT2025}" \
  --strike "${STRIKE:-25000}" \
  --option-type "${OPTION_TYPE:-BOTH}" \
  --depth "${DEPTH:-15}" \
  --duration "$DURATION" \
  --log-file optionchain_only.log
