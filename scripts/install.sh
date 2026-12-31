#!/usr/bin/env sh
# drill-bit POSIX installer: downloads prebuilt `drill` Rust binary from GitHub Releases and verifies SHA-256.
set -eu

REPO="wst-ki/drill-bit"
VERSION="latest"
INSTALL_DIR="${HOME}/.local/bin"
BASE_URL=""
FROM_DIR=""

usage() {
  cat <<'EOF'
Usage: install.sh [OPTIONS]

Install the prebuilt Rust `drill` CLI binary from wst-ki/drill-bit GitHub Releases.

Options:
  --version <tag>   Release tag to install (default: latest, e.g. v0.4.0)
  --dir <path>      Target bin directory (default: ~/.local/bin)
  --mirror <url>    Optional release download base URL prefix
  --from-dir <path> Use an offline archive and SHA256SUMS.txt (requires --version)
  -h, --help        Show this help message

Fallback if your OS/arch has no prebuilt archive:
  - Rust source build: cd rust && cargo build --release
  - Zero-dependency Python 3.9+ CLI: python3 scripts/drill.py --help
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --version)
      VERSION="${2:?--version requires a value}"
      shift 2
      ;;
    --dir)
      INSTALL_DIR="${2:?--dir requires a value}"
      shift 2
      ;;
    --mirror)
      BASE_URL="${2:?--mirror requires a value}"
      shift 2
      ;;
    --from-dir)
      FROM_DIR="${2:?--from-dir requires a value}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

OS="$(uname -s)"
ARCH="$(uname -m)"

case "${OS}:${ARCH}" in
  Linux:x86_64|Linux:amd64)
    TARGET="x86_64-unknown-linux-gnu"
    ;;
  Linux:aarch64|Linux:arm64)
    TARGET="aarch64-unknown-linux-gnu"
    ;;
  Darwin:arm64|Darwin:aarch64)
    TARGET="aarch64-apple-darwin"
    ;;
  Darwin:x86_64)
    TARGET="x86_64-apple-darwin"
    ;;
  *)
    echo "Unsupported prebuilt platform: ${OS} (${ARCH})." >&2
    echo "Build from source: (cd rust && cargo build --release)" >&2
    echo "Or use zero-dependency Python CLI: python3 scripts/drill.py --help" >&2
    exit 1
    ;;
esac

if [ -n "$FROM_DIR" ] && { [ "$VERSION" = latest ] || [ -n "$BASE_URL" ]; }; then
  echo "Use --from-dir with an explicit --version and without --mirror." >&2
  exit 2
fi

if [ -z "$FROM_DIR" ] && ! command -v curl >/dev/null 2>&1; then
  echo "Error: curl is required to download release artifacts." >&2
  exit 1
fi

if [ "$VERSION" = "latest" ]; then
  API_URL="https://api.github.com/repos/${REPO}/releases/latest"
  TAG="$(curl -fsSL "$API_URL" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$TAG" ]; then
    echo "Failed to resolve latest release tag from GitHub API; pass --version v0.4.0 explicitly." >&2
    exit 1
  fi
else
  TAG="$VERSION"
fi

case "$TAG" in
  ''|*[!a-zA-Z0-9._-]*) echo "Invalid release tag." >&2; exit 2 ;;
esac
ARCHIVE="drill-${TAG}-${TARGET}.tar.gz"
if [ -n "$BASE_URL" ]; then
  DL_ROOT="${BASE_URL%/}"
else
  DL_ROOT="https://github.com/${REPO}/releases/download/${TAG}"
fi

TMPDIR="$(mktemp -d)"
cleanup() {
  rm -rf "$TMPDIR"
}
trap cleanup EXIT INT TERM

if [ -n "$FROM_DIR" ]; then
  cp "${FROM_DIR}/${ARCHIVE}" "${TMPDIR}/${ARCHIVE}"
  cp "${FROM_DIR}/SHA256SUMS.txt" "${TMPDIR}/SHA256SUMS.txt"
else
  echo "Downloading ${ARCHIVE} (${TAG})..."
  curl -fL --retry 2 --proto '=https' "${DL_ROOT}/${ARCHIVE}" -o "${TMPDIR}/${ARCHIVE}"
  curl -fL --retry 2 --proto '=https' "${DL_ROOT}/SHA256SUMS.txt" -o "${TMPDIR}/SHA256SUMS.txt"
fi

EXPECTED_SHA="$(awk -v name="$ARCHIVE" '$2 == name || $2 == ("./" name) { print $1; exit }' "${TMPDIR}/SHA256SUMS.txt")"
if [ -z "$EXPECTED_SHA" ]; then
  echo "Checksum entry for ${ARCHIVE} not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL_SHA="$(sha256sum "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL_SHA="$(shasum -a 256 "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')"
else
  echo "Error: neither sha256sum nor shasum is installed." >&2
  exit 1
fi

if [ "$ACTUAL_SHA" != "$EXPECTED_SHA" ]; then
  echo "SHA-256 verification failed for ${ARCHIVE}!" >&2
  echo "Expected: ${EXPECTED_SHA}" >&2
  echo "Actual:   ${ACTUAL_SHA}" >&2
  exit 1
fi

tar -xzf "${TMPDIR}/${ARCHIVE}" -C "${TMPDIR}"
if [ ! -f "${TMPDIR}/drill" ]; then
  echo "Error: archive did not contain 'drill' executable." >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR"
install -m 0755 "${TMPDIR}/drill" "${INSTALL_DIR}/drill"

echo "Installed: ${INSTALL_DIR}/drill"
"${INSTALL_DIR}/drill" --version
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo "Note: add ${INSTALL_DIR} to your PATH, e.g.:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
