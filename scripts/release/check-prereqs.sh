#!/usr/bin/env bash
# Read-only release prerequisite checker for the jmqx Maven multi-module project.
# It never reads or prints credentials, never modifies files, and never deploys.
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
PARENT_POM=""
PHASE="any"
VERSION=""
PROFILE=""
SERVER_ID=""
BRANCH="main"
SETTINGS="${HOME}/.m2/settings.xml"

FAIL=0
LAST_CODE=""

pass() { printf 'PASS  %s\n' "$*"; }
warn() { printf 'WARN  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*"; FAIL=1; }

usage() {
  cat <<'EOF'
Usage: check-prereqs.sh [options]

Options:
  --root <dir>          Repository root (default: git top-level)
  --parent-pom <file>   Parent POM (default: <root>/jmqx-parent/pom.xml)
  --phase <phase>       prepare | publish | next | any (default: any)
  --version <x.y.z>     Expected release version (default: derived from <revision>)
  --profile <id>        Release profile id (default: auto-detect from POM)
  --server-id <id>      Maven settings server id (default: auto-detect from POM)
  --branch <name>       Expected branch (default: main)
  --settings <file>     Maven settings.xml (default: ~/.m2/settings.xml)
  -h, --help            Show this help

Exit code: 0 = all checks passed, 1 = at least one FAIL.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --root) ROOT="$2"; shift 2 ;;
    --parent-pom) PARENT_POM="$2"; shift 2 ;;
    --phase) PHASE="$2"; shift 2 ;;
    --version) VERSION="$2"; shift 2 ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --server-id) SERVER_ID="$2"; shift 2 ;;
    --branch) BRANCH="$2"; shift 2 ;;
    --settings) SETTINGS="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage; exit 2 ;;
  esac
done

[[ -n "$PARENT_POM" ]] || PARENT_POM="$ROOT/jmqx-parent/pom.xml"

echo "=== Release prerequisite check ==="
echo "root:     $ROOT"
echo "phase:    $PHASE"
echo "pom:      $PARENT_POM"
echo

# --- Tooling -----------------------------------------------------------------
for cmd in git mvn gpg curl; do
  if command -v "$cmd" >/dev/null 2>&1; then
    pass "command available: $cmd"
  else
    fail "command missing: $cmd"
  fi
done

# --- Git state ---------------------------------------------------------------
if git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  pass "git repository"
else
  fail "not a git repository: $ROOT"
fi

CURRENT_BRANCH="$(git -C "$ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
if [[ "$CURRENT_BRANCH" == "$BRANCH" ]]; then
  pass "on branch $BRANCH"
else
  fail "current branch is '$CURRENT_BRANCH', expected '$BRANCH'"
fi

if [[ -z "$(git -C "$ROOT" status --porcelain 2>/dev/null || true)" ]]; then
  pass "working tree clean"
else
  fail "working tree is not clean"
fi

UPSTREAM="$(git -C "$ROOT" rev-parse --abbrev-ref --symbolic-full-name '@{u}' 2>/dev/null || true)"
if [[ -n "$UPSTREAM" ]]; then
  COUNTS="$(git -C "$ROOT" rev-list --left-right --count "HEAD...$UPSTREAM" 2>/dev/null || true)"
  if [[ -n "$COUNTS" ]]; then
    AHEAD="$(printf '%s' "$COUNTS" | awk '{ print $1 }')"
    BEHIND="$(printf '%s' "$COUNTS" | awk '{ print $2 }')"
    if (( ${BEHIND:-0} > 0 )); then
      fail "local branch is behind $UPSTREAM by $BEHIND commit(s); sync before releasing"
    elif (( ${AHEAD:-0} > 0 )); then
      pass "local branch is ahead of $UPSTREAM by $AHEAD commit(s) (expected during release)"
    else
      pass "local branch is in sync with $UPSTREAM"
    fi
  else
    warn "cannot compare with upstream $UPSTREAM"
  fi
else
  warn "no upstream tracking branch configured"
fi

if [[ -f "$PARENT_POM" ]]; then
  pass "parent POM found"
else
  fail "parent POM not found: $PARENT_POM"
fi

REVISION=""
if [[ -f "$PARENT_POM" ]]; then
  REVISION="$(sed -n 's:.*<revision>\(.*\)</revision>.*:\1:p' "$PARENT_POM" | head -1)"
fi
if [[ -n "$REVISION" ]]; then
  pass "revision: $REVISION"
else
  fail "cannot read <revision> from $PARENT_POM"
fi

# --- Release profile / server id (auto-detect, no vendor hardcoding) ---------
if [[ -z "$PROFILE" && -f "$PARENT_POM" ]]; then
  PROFILE="$(awk '
    /<profiles>/ { in_profiles = 1; next }
    /<\/profiles>/ { in_profiles = 0 }
    in_profiles && /<profile>/ { in_profile = 1; id = ""; has_release = 0; next }
    in_profile && /<id>/ && id == "" {
      line = $0; sub(/.*<id>/, "", line); sub(/<\/id>.*/, "", line); id = line
    }
    in_profile && /(maven-gpg-plugin|central-publishing-maven-plugin|maven-deploy-plugin)/ {
      has_release = 1
    }
    in_profile && /<\/profile>/ {
      if (has_release && id != "") { print id; exit }
      in_profile = 0
    }
  ' "$PARENT_POM")"
fi

if [[ -z "$SERVER_ID" && -f "$PARENT_POM" ]]; then
  SERVER_ID="$(sed -n 's:.*<publishingServerId>\(.*\)</publishingServerId>.*:\1:p' "$PARENT_POM" | head -1)"
fi
if [[ -z "$SERVER_ID" && -f "$PARENT_POM" ]]; then
  SERVER_ID="$(awk '/<distributionManagement>/,/<\/distributionManagement>/' "$PARENT_POM" \
    | sed -n 's:.*<id>\(.*\)</id>.*:\1:p' | head -1)"
fi

if [[ -n "$PROFILE" ]]; then
  if grep -q "<id>${PROFILE}</id>" "$PARENT_POM" 2>/dev/null; then
    pass "release profile found: $PROFILE"
  else
    fail "release profile '$PROFILE' not found in $PARENT_POM"
  fi
else
  if [[ "$PHASE" == "publish" ]]; then
    fail "no release profile detected; pass --profile <id>"
  else
    warn "no release profile detected (not required for phase '$PHASE')"
  fi
fi

if [[ -n "$SERVER_ID" ]]; then
  if [[ -f "$SETTINGS" ]] && grep -q "<id>${SERVER_ID}</id>" "$SETTINGS" 2>/dev/null; then
    pass "settings.xml contains server id: $SERVER_ID (content not read)"
  else
    if [[ "$PHASE" == "publish" ]]; then
      fail "server id '$SERVER_ID' not found in $SETTINGS"
    else
      warn "server id '$SERVER_ID' not found in $SETTINGS (required for publish)"
    fi
  fi
else
  warn "no publishing server id detected in POM"
fi

# --- GPG ---------------------------------------------------------------------
SEC_COUNT="$(gpg --list-secret-keys --with-colons 2>/dev/null | grep -c '^sec:' || true)"
if [[ "$SEC_COUNT" -eq 0 ]]; then
  if [[ "$PHASE" == "publish" ]]; then
    fail "no GPG secret key found"
  else
    warn "no GPG secret key found (required for publish)"
  fi
elif [[ "$SEC_COUNT" -gt 1 ]]; then
  warn "multiple GPG secret keys found ($SEC_COUNT); ensure the correct key signs the release"
else
  pass "GPG secret key available"
fi

# --- Java / Maven ------------------------------------------------------------
JAVA_VER="$(java -version 2>&1 | awk -F'"' '/version/ { print $2; exit }')"
JAVA_MAJOR="${JAVA_VER%%.*}"
if [[ "$JAVA_MAJOR" == "1" ]]; then
  JAVA_REST="${JAVA_VER#1.}"
  JAVA_MAJOR="${JAVA_REST%%.*}"
fi
if [[ -n "$JAVA_MAJOR" ]] && (( JAVA_MAJOR >= 17 )); then
  pass "Java version: $JAVA_VER"
else
  fail "Java 17+ required, found: ${JAVA_VER:-unknown}"
fi

MVN_VER="$(mvn -v 2>/dev/null | awk '/Apache Maven/ { print $3; exit }')"
MVN_MAJOR="${MVN_VER%%.*}"
MVN_REST="${MVN_VER#*.}"
MVN_MINOR="${MVN_REST%%.*}"
if [[ -n "$MVN_MAJOR" ]] && (( MVN_MAJOR > 3 || (MVN_MAJOR == 3 && MVN_MINOR >= 9) )); then
  pass "Maven version: $MVN_VER"
else
  fail "Maven 3.9+ required, found: ${MVN_VER:-unknown}"
fi

# --- Phase-specific state ----------------------------------------------------
RELEASE_VERSION=""
case "$PHASE" in
  prepare)
    if [[ "$REVISION" == *-SNAPSHOT ]]; then
      RELEASE_VERSION="${REVISION%-SNAPSHOT}"
      pass "development revision detected: $REVISION"
      if git -C "$ROOT" rev-parse -q --verify "refs/tags/$RELEASE_VERSION" >/dev/null 2>&1; then
        fail "tag $RELEASE_VERSION already exists"
      else
        pass "tag $RELEASE_VERSION does not exist yet"
      fi
    else
      fail "phase 'prepare' requires a -SNAPSHOT revision, found: $REVISION"
    fi
    ;;
  publish)
    if [[ "$REVISION" != *-SNAPSHOT ]]; then
      RELEASE_VERSION="${VERSION:-$REVISION}"
      pass "release revision detected: $REVISION"
      if git -C "$ROOT" rev-parse -q --verify "refs/tags/$RELEASE_VERSION" >/dev/null 2>&1; then
        pass "tag exists: $RELEASE_VERSION"
        TAG_COMMIT="$(git -C "$ROOT" rev-list -n 1 "$RELEASE_VERSION")"
        HEAD_COMMIT="$(git -C "$ROOT" rev-parse HEAD)"
        if [[ "$TAG_COMMIT" == "$HEAD_COMMIT" ]]; then
          pass "tag points at HEAD"
        else
          fail "tag $RELEASE_VERSION does not point at HEAD"
        fi
      else
        fail "tag $RELEASE_VERSION not found"
      fi
    else
      fail "phase 'publish' requires a non-SNAPSHOT revision, found: $REVISION"
    fi
    ;;
  next)
    if [[ "$REVISION" != *-SNAPSHOT ]]; then
      RELEASE_VERSION="${VERSION:-$REVISION}"
      pass "release revision detected: $REVISION"
      if git -C "$ROOT" rev-parse -q --verify "refs/tags/$RELEASE_VERSION" >/dev/null 2>&1; then
        if git -C "$ROOT" merge-base --is-ancestor "$RELEASE_VERSION" HEAD 2>/dev/null; then
          pass "tag $RELEASE_VERSION is in current history"
        else
          fail "tag $RELEASE_VERSION is not an ancestor of HEAD"
        fi
      else
        fail "tag $RELEASE_VERSION not found"
      fi
    else
      fail "phase 'next' requires a non-SNAPSHOT revision, found: $REVISION"
    fi
    ;;
  any)
    pass "phase 'any': no state assertion"
    ;;
  *)
    echo "Invalid phase: $PHASE" >&2
    exit 2
    ;;
esac

echo
echo "=== Summary ==="
echo "revision:        ${REVISION:-unknown}"
echo "release version: ${RELEASE_VERSION:-n/a}"
echo "profile:         ${PROFILE:-unknown}"
echo "server id:       ${SERVER_ID:-unknown}"
if [[ "$FAIL" -eq 0 ]]; then
  echo "result:          PASS"
  exit 0
else
  echo "result:          FAIL"
  exit 1
fi
