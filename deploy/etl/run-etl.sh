#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 )); then
    echo "Usage: $0 IMAGE_TAG CLI_COMMAND [ARGUMENTS...]" >&2
    exit 2
fi

image_tag="$1"
shift

cli_command="$1"

# accept Docker tag characters, with a maximum length of 128
if [[ ! "$image_tag" =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; then
    echo "Invalid image tag: $image_tag" >&2
    exit 2
fi

image="financial-etl:$image_tag"
env_file="/home/airat/fdp/config/etl.env"
ca_file="/home/airat/fdp/config/certs/etl-ca-bundle.pem"

if [[ ! -f "$env_file" || ! -r "$env_file" ]]; then
    echo "Environment file is missing or unreadable: $env_file" >&2
    exit 1
fi

if [[ ! -f "$ca_file" || ! -r "$ca_file" ]]; then
    echo "CA bundle is missing or unreachable: $ca_file" >&2
    exit 1
fi

exec sudo -n docker run --rm --pull=never \
    --label "fdp.application=financial-data" \
    --label "fdp.command=$cli_command" \
    --label "fdp.image-tag=$image_tag" \
    --env-file "$env_file" \
    --mount \
    "type=bind,src=$ca_file,dst=/app/certs/ca-bundle.pem,readonly" \
    -e SSL_CERT_FILE=/app/certs/ca-bundle.pem \
    "$image" \
    python -m financial_data.cli "$@"