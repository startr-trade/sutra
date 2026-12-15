#!/usr/bin/env bash
# Local runs of the two security scanners the public repository's GitHub workflows run
# (trivy.yml and codeql.yml), so a finding surfaces before a push instead of after it.
#
#   security-scan.sh deps           Trivy over the source tree: lockfiles and committed secrets.
#                                   Seconds once its vulnerability database is cached.
#   security-scan.sh image [IMAGE]  Trivy over an engine image (default sutra-rust-engine:dev;
#                                   build it with `make image`). Run it alongside tier-2.
#   security-scan.sh codeql         CodeQL for Rust: build-mode none, the default code-scanning
#                                   suite, scripts/codeql-config.yml. Several minutes; run it
#                                   before anything goes to the public repository.
#
# Trivy keeps its vulnerability database cached under ~/.cache/trivy and only fetches a new one
# when the cached copy's NextUpdate has passed, so a day-to-day scan can run on a database up to a
# day old and miss an advisory published since. A release gate must not: with TRIVY_FRESH_DB=1
# (what `make scan-deps RELEASE=1` / `make scan-image RELEASE=1` set) the cached database is
# replaced with the latest published one before the scan. A database fetched in the last
# TRIVY_FRESH_DB_MAX_AGE_S seconds (default 900) counts as fresh, so scan-deps then scan-image in
# one release session download it once. Every Trivy scan prints the database's UpdatedAt, so the
# gate's output says how current the scan was.
#
# Unlike the workflows, which only report, every subcommand exits non-zero on any finding. A
# Trivy finding with no reachable fix belongs in .trivyignore.yaml, time-boxed and with its
# justification written out, and nowhere else.
#
# Both tools come from pinned upstream artefacts, so nothing is installed system-wide: Trivy as
# its container image, CodeQL as the CLI bundle cached under ~/.cache/codeql. Needs docker, git,
# curl, tar and jq.
set -euo pipefail

# Keep these in step with the workflows: trivy.yml pins aquasecurity/trivy-action, whose default
# Trivy is 0.70.0; codeql.yml runs codeql-action@v4, which uses the current bundle.
TRIVY_VERSION=${TRIVY_VERSION:-0.70.0}
CODEQL_BUNDLE=${CODEQL_BUNDLE:-codeql-bundle-v2.27.7}
SEVERITY=UNKNOWN,LOW,MEDIUM,HIGH,CRITICAL

root=$(git rev-parse --show-toplevel)
cache=${XDG_CACHE_HOME:-$HOME/.cache}

scratch=()
cleanup() { [ ${#scratch[@]} -eq 0 ] || rm -rf "${scratch[@]}"; }
trap cleanup EXIT
# Sets $scratch_dir. Called directly, never as `$(new_scratch)`: a command substitution runs in
# a subshell, so the registration would be lost and the EXIT trap would never remove the dir.
new_scratch() {
    scratch_dir=$(mktemp -d)
    scratch+=("$scratch_dir")
}

# What a fresh checkout would contain (tracked files, plus untracked ones git does not ignore),
# copied to $1. The workflows scan a checkout; scanning the working directory instead would also
# read rust/target and installed node_modules, and report things GitHub never sees.
checkout_copy() {
    git -C "$root" ls-files -z --cached --others --exclude-standard \
        | tar -C "$root" --null --ignore-failed-read -T - -cf - \
        | tar -C "$1" -xf -
}

trivy() {
    mkdir -p "$cache/trivy"
    docker run --rm -v "$cache/trivy:/root/.cache/trivy" "$@"
}

# The cached database's metadata as one line (UpdatedAt / NextUpdate / DownloadedAt), or a note
# that there is none yet.
trivy_db_line() {
    local meta="$cache/trivy/db/metadata.json"
    if [ -f "$meta" ]; then
        jq -r '"Trivy DB UpdatedAt \(.UpdatedAt) (NextUpdate \(.NextUpdate), downloaded \(.DownloadedAt))"' "$meta"
    else
        echo "Trivy DB: none cached yet (the scan downloads it)"
    fi
}

# With TRIVY_FRESH_DB=1, replace the cached database with the latest published one, unless it was
# downloaded within TRIVY_FRESH_DB_MAX_AGE_S. Then print which database the scan will use.
trivy_db_prepare() {
    local meta="$cache/trivy/db/metadata.json" max_age=${TRIVY_FRESH_DB_MAX_AGE_S:-900}
    if [ "${TRIVY_FRESH_DB:-0}" = 1 ]; then
        local age=-1 downloaded
        if [ -f "$meta" ]; then
            downloaded=$(jq -r '.DownloadedAt // empty' "$meta")
            [ -n "$downloaded" ] && age=$(( $(date +%s) - $(date -d "$downloaded" +%s) ))
        fi
        if [ "$age" -ge 0 ] && [ "$age" -le "$max_age" ]; then
            echo "security-scan: Trivy DB downloaded ${age}s ago, within ${max_age}s; not refetching" >&2
        else
            echo "security-scan: TRIVY_FRESH_DB=1, fetching the latest Trivy DB" >&2
            # The container writes the cache as root, so the container removes it too.
            trivy "aquasec/trivy:$TRIVY_VERSION" clean --vuln-db
            trivy "aquasec/trivy:$TRIVY_VERSION" image --download-db-only --quiet
        fi
    fi
    echo "security-scan: $(trivy_db_line)"
}

scan_deps() {
    local tree
    trivy_db_prepare
    new_scratch; tree=$scratch_dir
    checkout_copy "$tree"
    trivy -v "$tree:/src:ro" -w /src "aquasec/trivy:$TRIVY_VERSION" fs \
        --scanners vuln,secret,misconfig --severity "$SEVERITY" \
        --ignorefile .trivyignore.yaml --exit-code 1 .
}

scan_image() {
    local image=${1:-sutra-rust-engine:dev}
    docker image inspect "$image" >/dev/null 2>&1 || {
        echo "security-scan: no image '$image'; build it first (make image)" >&2
        exit 2
    }
    trivy_db_prepare
    trivy -v /var/run/docker.sock:/var/run/docker.sock \
        -v "$root/.trivyignore.yaml:/trivyignore.yaml:ro" "aquasec/trivy:$TRIVY_VERSION" image \
        --severity "$SEVERITY" --ignorefile /trivyignore.yaml --exit-code 1 "$image"
}

codeql_cli() {
    local home="$cache/codeql/$CODEQL_BUNDLE"
    if [ ! -x "$home/codeql/codeql" ]; then
        echo "security-scan: fetching $CODEQL_BUNDLE (once; about 1 GB unpacked)" >&2
        mkdir -p "$home"
        curl -fsSL "https://github.com/github/codeql-action/releases/download/$CODEQL_BUNDLE/codeql-bundle-linux64.tar.gz" \
            | tar -xzf - -C "$home"
    fi
    echo "$home/codeql/codeql"
}

scan_codeql() {
    local codeql work sarif count
    codeql=$(codeql_cli)
    new_scratch; work=$scratch_dir
    mkdir -p "$work/src" "$root/rust/target/codeql"
    sarif="$root/rust/target/codeql/rust.sarif"
    checkout_copy "$work/src"
    "$codeql" database create "$work/db" --language=rust --build-mode=none \
        --source-root="$work/src" --codescanning-config="$root/scripts/codeql-config.yml" \
        --threads=0 --quiet
    "$codeql" database analyze "$work/db" --format=sarif-latest --output="$sarif" \
        --threads=0 --quiet
    count=$(jq '[.runs[].results[]] | length' "$sarif")
    if [ "$count" -gt 0 ]; then
        jq -r '.runs[].results[] | "\(.ruleId)  \(.locations[0].physicalLocation.artifactLocation.uri):\(.locations[0].physicalLocation.region.startLine)  \(.message.text | split("\n")[0])"' "$sarif" >&2
        echo "security-scan: CodeQL reported $count finding(s); full SARIF at $sarif" >&2
    fi
    # The verdict: every finding is either a defect or a line in scripts/codeql-triage.tsv.
    "$root/scripts/codeql-gate.sh" "$sarif"
}

case "${1:-}" in
    deps) scan_deps ;;
    image) scan_image "${2:-}" ;;
    codeql) scan_codeql ;;
    *)
        sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
        exit 2
        ;;
esac
