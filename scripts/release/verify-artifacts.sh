#!/usr/bin/env bash
# Read-only verification of published Maven artifacts in a Central-compatible repository.
# It checks required files (pom/jar/sources/javadoc/asc/sha1) and maven-metadata.xml.
set -euo pipefail

REPO_URL="https://repo1.maven.org/maven2"
GROUP=""
VERSION=""
RETRIES=6
DELAY=10
ARTIFACTS=()

FAIL=0
LAST_CODE=""

usage() {
  cat <<'EOF'
Usage: verify-artifacts.sh --version <x.y.z> --group <groupId> \
         --artifact <artifactId>:<pom|jar> [--artifact ...] [options]

Options:
  --repo <url>       Repository base URL (default: https://repo1.maven.org/maven2)
  --retries <n>      Retries per URL (default: 6)
  --delay <sec>      Delay between retries (default: 10)
  -h, --help         Show this help

Required for every artifact: .pom, .pom.asc, .pom.sha1.
Additional for jar packaging: .jar, -sources.jar, -javadoc.jar and their .asc/.sha1.
Exit code: 0 = all files present, 1 = missing files or metadata.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo) REPO_URL="$2"; shift 2 ;;
    --group) GROUP="$2"; shift 2 ;;
    --version) VERSION="$2"; shift 2 ;;
    --artifact) ARTIFACTS+=("$2"); shift 2 ;;
    --retries) RETRIES="$2"; shift 2 ;;
    --delay) DELAY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 2 ;;
  esac
done

if [[ -z "$GROUP" || -z "$VERSION" || ${#ARTIFACTS[@]} -eq 0 ]]; then
  echo "Missing required arguments." >&2
  usage
  exit 2
fi

# Normalize repository URL (strip trailing slash).
REPO_URL="${REPO_URL%/}"
GROUP_PATH="$(printf '%s' "$GROUP" | tr '.' '/')"

check_url() {
  local url="$1"
  local code=""
  local attempt=1
  while (( attempt <= RETRIES )); do
    code="$(curl -s -L --max-time 30 -o /dev/null -w '%{http_code}' -I "$url" || true)"
    if [[ "$code" == "200" ]]; then
      return 0
    fi
    if (( attempt < RETRIES )); then
      sleep "$DELAY"
    fi
    attempt=$((attempt + 1))
  done
  LAST_CODE="$code"
  return 1
}

echo "=== Artifact verification ==="
echo "repo:    $REPO_URL"
echo "group:   $GROUP"
echo "version: $VERSION"
echo

for spec in "${ARTIFACTS[@]}"; do
  artifact="${spec%%:*}"
  packaging="${spec##*:}"
  if [[ "$artifact" == "$spec" || -z "$artifact" || -z "$packaging" ]]; then
    echo "FAIL  invalid --artifact '$spec' (expected artifactId:pom|jar)"
    FAIL=1
    continue
  fi

  echo "--- $artifact ($packaging)"

  meta_url="$REPO_URL/$GROUP_PATH/$artifact/maven-metadata.xml"
  meta="$(curl -fsSL --max-time 30 --retry 3 --retry-delay 5 "$meta_url" 2>/dev/null || true)"
  meta_ok=1
  if [[ -z "$meta" ]]; then
    echo "FAIL  metadata missing: $meta_url"
    FAIL=1
    meta_ok=0
  elif printf '%s' "$meta" | grep -q "<version>$VERSION</version>"; then
    echo "OK    metadata contains $VERSION"
  else
    echo "FAIL  metadata does not contain $VERSION"
    FAIL=1
    meta_ok=0
  fi
  if [[ "$meta_ok" -eq 0 ]]; then
    echo "SKIP  file checks (metadata unavailable; retry later or raise --retries)"
    echo
    continue
  fi

  base="$REPO_URL/$GROUP_PATH/$artifact/$VERSION"
  files=("$artifact-$VERSION.pom" "$artifact-$VERSION.pom.asc" "$artifact-$VERSION.pom.sha1")
  if [[ "$packaging" == "jar" ]]; then
    files+=(
      "$artifact-$VERSION.jar"
      "$artifact-$VERSION.jar.asc"
      "$artifact-$VERSION.jar.sha1"
      "$artifact-$VERSION-sources.jar"
      "$artifact-$VERSION-sources.jar.asc"
      "$artifact-$VERSION-sources.jar.sha1"
      "$artifact-$VERSION-javadoc.jar"
      "$artifact-$VERSION-javadoc.jar.asc"
      "$artifact-$VERSION-javadoc.jar.sha1"
    )
  elif [[ "$packaging" != "pom" ]]; then
    echo "FAIL  unsupported packaging '$packaging' (use pom or jar)"
    FAIL=1
    continue
  fi

  for file in "${files[@]}"; do
    if check_url "$base/$file"; then
      echo "OK    $file"
    else
      echo "FAIL  $file (HTTP ${LAST_CODE:-no response})"
      FAIL=1
    fi
  done
  echo
done

if [[ "$FAIL" -eq 0 ]]; then
  echo "=== Result: PASS ==="
  exit 0
else
  echo "=== Result: FAIL ==="
  exit 1
fi
