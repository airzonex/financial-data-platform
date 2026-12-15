#!/usr/bin/env bash
# Run interactively as root on fdp-storage. Refuse to replace credentials.
set -euo pipefail
umask 077
if (( EUID != 0 )) || [[ ! -t 0 ]]; then
    echo "Run using sudo from an interactive terminal." >&2
    exit 1
fi
if [[ ! -d /etc/fdp ]]; then
    install -d -m 0700 /etc/fdp
fi
if [[ -e /etc/fdp/telegram || -L /etc/fdp/telegram ]]; then
    echo "Credentials already exist. Leaving them unchanged." >&2
    exit 1
fi
read -r -s -p "Telegram bot token: " token
printf '\n'
read -r -p "Telegram numeric chat ID: " chat
if [[ ! $token =~ ^[0-9]+:[A-Za-z0-9_-]+$ || ! $chat =~ ^-?[0-9]+$ ]]; then
    echo "Invalid token or chat ID format." >&2
    exit 1
fi
tmp=$(mktemp /etc/fdp/.telegram.XXXXXX)
trap 'rm -f -- "$tmp"' EXIT
printf '%s\n%s\n' "$token" "$chat" > "$tmp"
ln -T "$tmp" /etc/fdp/telegram
echo TELEGRAM_CREDENTIALS_CREATED
