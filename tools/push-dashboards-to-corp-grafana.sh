#!/bin/bash
#
# Push Grafonnet-generated dashboards to grafana.corp.redhat.com (org
# "Konflux perf&scale", orgId 26) through the Grafana HTTP API.
#
# Usage:
#   GRAFANA_CORP_COOKIE='...' tools/push-dashboards-to-corp-grafana.sh [--debug] [dashboard.json ...]
#
# Without arguments, pushes every dashboard from grafonnet-workdir/generated/.
#
# grafana.corp.redhat.com sits in front of Red Hat SSO (Apache mod_auth_mellon):
# requests without an SSO session are redirected to auth.redhat.com and never
# reach Grafana, so Grafana API tokens do not work - the script must send the
# Cookie request header value of a logged-in browser session:
#
#   1. Log in to https://grafana.corp.redhat.com in your browser.
#   2. Open the devtools (F12) -> Network tab -> any request -> Request Headers
#      -> copy the whole "Cookie:" header value.
#   3. Store it (e.g. in pass) and export it as GRAFANA_CORP_COOKIE.
#
# The SSO session expires after a few hours; when the script reports a redirect
# to the Red Hat SSO login, log in again and update the stored cookie.
#
# Append --debug to print request/response details (curl verbose output) with
# the Cookie header masked.

set -euo pipefail

grafana_url="${GRAFANA_CORP_URL:-https://grafana.corp.redhat.com}"
expected_org_id="${GRAFANA_CORP_ORG_ID:-26}"
cookie="${GRAFANA_CORP_COOKIE:?Set GRAFANA_CORP_COOKIE to the Cookie header value of a logged-in browser session. See README.md.}"
debug=0

# Separate --debug flag from dashboard file arguments
dashboard_args=()
for arg in "$@"; do
    if [ "$arg" = "--debug" ]; then
        debug=1
    else
        dashboard_args+=("$arg")
    fi
done

# Scratch file for curl stderr (verbose output)
curl_err="$(mktemp)"
trap 'rm -f "$curl_err"' EXIT

if [ "$debug" = 1 ]; then
    echo "DEBUG: url=$grafana_url expected_org_id=$expected_org_id" >&2
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
generated_dir="$repo_root/grafonnet-workdir/generated"

if [ ${#dashboard_args[@]} -gt 0 ]; then
    dashboards=("${dashboard_args[@]}")
else
    shopt -s nullglob
    dashboards=("$generated_dir"/*.json)
    shopt -u nullglob
fi
[ ${#dashboards[@]} -gt 0 ] || {
    echo "ERROR: No dashboards found in $generated_dir" >&2
    exit 1
}

# Perform a Grafana API request and print the JSON body on success.
# Fails with a readable error when the SSO proxy redirects to the login
# page instead of passing the request to Grafana.
# Usage: grafana_request METHOD PATH [JSON_BODY]
grafana_request() {
    local method="$1"
    local path="$2"
    local body="${3-}"
    local args=(-sS -H "Cookie: $cookie" -w '\n%{http_code}')
    local response http_code

    if [ "$method" != GET ]; then
        args+=(-X "$method")
    fi
    if [ -n "$body" ]; then
        args+=(-H 'Content-Type: application/json' -d @-)
    fi
    if [ "$debug" = 1 ]; then
        echo "DEBUG: ==> $method $path" >&2
        args+=(-v)
    fi

    # The body is fed via stdin (-d @-): dashboards are too large for the
    # command line (E2BIG), and stdin (not a terminal) never blocks on jq
    if ! response="$(curl "${args[@]}" "$grafana_url$path" <<<"$body" 2>"$curl_err")"; then
        echo "ERROR: Request to $path failed:" >&2
        tail -n 20 "$curl_err" >&2
        exit 1
    fi

    if [ "$debug" = 1 ]; then
        sed -E 's/^(> )?(Cookie): .*/\1\2: <masked>/' "$curl_err" >&2
    fi

    # curl appends "\n<http_code>" to the response body
    http_code="${response##*$'\n'}"
    body="${response%$'\n'*}"

    if [ "$debug" = 1 ]; then
        echo "DEBUG: <== HTTP $http_code body:" >&2
        head -c 500 <<<"$body" >&2
        echo >&2
    fi

    if [ "$http_code" != 200 ]; then
        echo "ERROR: $path returned HTTP $http_code" >&2
        if [ "$http_code" = 302 ] || [ "$http_code" = 303 ]; then
            echo "       Redirected to Red Hat SSO login: GRAFANA_CORP_COOKIE is" >&2
            echo "       missing or expired. See README.md." >&2
            exit 1
        fi
        head -c 300 <<<"$body" >&2
        echo >&2
        exit 1
    fi

    if ! jq empty <<<"$body" 2>/dev/null; then
        echo "ERROR: $path returned a non-JSON body (SSO login page?)." >&2
        echo "       Check that GRAFANA_CORP_COOKIE holds a valid session." >&2
        exit 1
    fi

    printf '%s' "$body"
}

# Fail fast on an expired session and on a session bound to the wrong organization
org_id="$(grafana_request GET /api/user | jq -r '.orgId')"
[ "$org_id" = "$expected_org_id" ] || {
    echo "ERROR: Session works but is bound to orgId $org_id, expected $expected_org_id." >&2
    echo "       Switch the org in the Grafana UI to 'Konflux perf&scale' and log in again." >&2
    exit 1
}

commit="$(git -C "$repo_root" rev-parse --short HEAD 2>/dev/null || echo 'unknown commit')"
message="Deployed from konflux-ci--perfscale $commit"

for dashboard in "${dashboards[@]}"; do
    jq empty "$dashboard"
    jq -er '.uid' "$dashboard" >/dev/null || {
        echo "ERROR: $dashboard has no 'uid', refusing to import" >&2
        exit 1
    }

    payload="$(jq -n --arg msg "$message" --slurpfile d "$dashboard" \
        '{dashboard: $d[0], overwrite: true, message: $msg}')"
    response="$(grafana_request POST /api/dashboards/db "$payload")"

    url="$(jq -r '.url' <<<"$response")"
    echo "Deployed $(basename "$dashboard") -> $grafana_url$url"
done
