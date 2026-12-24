#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
selection="${1:-all}"
case "$selection" in
    all|card|aml) ;;
    *) echo "Usage: bash scripts/download_data.sh [all|card|aml]" >&2; exit 2 ;;
esac

if [[ "$selection" == all || "$selection" == card ]]; then
    for filename in credit_card_transactions-ibm_v2.csv sd254_cards.csv sd254_users.csv; do
        if [[ ! -s "data/raw/ibm_credit_card/$filename" ]]; then
            kaggle datasets download ealtman2019/credit-card-transactions \
                --file "$filename" --path data/raw/ibm_credit_card --unzip
        fi
    done
fi

if [[ "$selection" == all || "$selection" == aml ]]; then
    if [[ ! -s data/raw/ibm_aml/HI-Small_Trans.csv ]]; then
        kaggle datasets download ealtman2019/ibm-transactions-for-anti-money-laundering-aml \
            --file HI-Small_Trans.csv --path data/raw/ibm_aml --unzip
    fi
fi
