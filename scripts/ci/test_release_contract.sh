#!/usr/bin/env bash
# Exercise the release metadata, archive-set, and installer contracts locally.

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fixture_root="$(mktemp -d "${TMPDIR:-/tmp}/astra-release-contract.XXXXXX")"
trap 'rm -rf "$fixture_root"' EXIT HUP INT TERM

package_dir="${fixture_root}/package"
windows_package_dir="${fixture_root}/windows-package"
dist_dir="${fixture_root}/dist"
second_dist_dir="${fixture_root}/second-dist"
fake_bin_dir="${fixture_root}/fake-bin"
install_dir="${fixture_root}/installed"
mkdir -p "$package_dir" "$windows_package_dir" "$dist_dir" "$second_dist_dir" "$fake_bin_dir" "$install_dir"
printf '%s\n' '#!/bin/sh' 'echo "astra 0.1.0"' > "${package_dir}/astra"
printf '%s\n' '#!/bin/sh' 'echo "astra-edge 0.1.0"' > "${package_dir}/astra-edge"
chmod 0755 "${package_dir}/astra" "${package_dir}/astra-edge"
install -m 0644 "${repo_root}/LICENSE" "${package_dir}/LICENSE"
printf '%s\n' 'astra windows fixture' > "${windows_package_dir}/astra.exe"
printf '%s\n' 'astra-edge windows fixture' > "${windows_package_dir}/astra-edge.exe"
chmod 0755 "${windows_package_dir}/astra.exe" "${windows_package_dir}/astra-edge.exe"
install -m 0644 "${repo_root}/LICENSE" "${windows_package_dir}/LICENSE"

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{ print $1 }'
    else
        shasum -a 256 "$1" | awk '{ print $1 }'
    fi
}

for suffix in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    archive="astra-v0.1.0-${suffix}.tar.gz"
    "${repo_root}/scripts/create_reproducible_release_archive.py" \
        "$package_dir" "${dist_dir}/${archive}" 1700000000
    printf '%s  %s\n' "$(sha256_file "${dist_dir}/${archive}")" "$archive" \
        > "${dist_dir}/${archive}.sha256"
done
windows_archive="astra-v0.1.0-windows-amd64.tar.gz"
"${repo_root}/scripts/create_reproducible_release_archive.py" \
    "$windows_package_dir" "${dist_dir}/${windows_archive}" 1700000000 \
    --exe-suffix .exe
printf '%s  %s\n' "$(sha256_file "${dist_dir}/${windows_archive}")" "$windows_archive" \
    > "${dist_dir}/${windows_archive}.sha256"

# Repackaging the same release source must reproduce the exact archives even
# when filesystem metadata has changed between runs.
touch "${package_dir}/astra" "${package_dir}/astra-edge" "${package_dir}/LICENSE"
touch "${windows_package_dir}/astra.exe" "${windows_package_dir}/astra-edge.exe" "${windows_package_dir}/LICENSE"
for suffix in linux-amd64 linux-arm64 darwin-amd64 darwin-arm64; do
    archive="astra-v0.1.0-${suffix}.tar.gz"
    "${repo_root}/scripts/create_reproducible_release_archive.py" \
        "$package_dir" "${second_dist_dir}/${archive}" 1700000000
    cmp "${dist_dir}/${archive}" "${second_dist_dir}/${archive}"
done
"${repo_root}/scripts/create_reproducible_release_archive.py" \
    "$windows_package_dir" "${second_dist_dir}/${windows_archive}" 1700000000 \
    --exe-suffix .exe
cmp "${dist_dir}/${windows_archive}" "${second_dist_dir}/${windows_archive}"

python3 - "${dist_dir}/astra-v0.1.0-linux-amd64.tar.gz" <<'PY'
import sys
import tarfile

with tarfile.open(sys.argv[1], mode="r:gz") as archive:
    members = archive.getmembers()
assert [member.name for member in members] == ["astra", "astra-edge", "LICENSE"]
assert [member.mode for member in members] == [0o755, 0o755, 0o644]
assert all(member.uid == 0 and member.gid == 0 for member in members)
assert all(member.uname == "root" and member.gname == "root" for member in members)
assert all(member.mtime == 1700000000 for member in members)
PY

python3 - "${dist_dir}/${windows_archive}" <<'PY'
import sys
import tarfile

with tarfile.open(sys.argv[1], mode="r:gz") as archive:
    members = archive.getmembers()
assert [member.name for member in members] == ["astra.exe", "astra-edge.exe", "LICENSE"]
assert [member.mode for member in members] == [0o755, 0o755, 0o644]
assert all(member.uid == 0 and member.gid == 0 for member in members)
assert all(member.uname == "root" and member.gname == "root" for member in members)
assert all(member.mtime == 1700000000 for member in members)
PY

if "${repo_root}/scripts/create_reproducible_release_archive.py" \
    "$package_dir" "${second_dist_dir}/invalid.tar.gz" not-an-epoch >/dev/null 2>&1; then
    echo "release archiver accepted an invalid source date epoch" >&2
    exit 1
fi
mv "${package_dir}/astra" "${package_dir}/astra.real"
ln -s astra.real "${package_dir}/astra"
if "${repo_root}/scripts/create_reproducible_release_archive.py" \
    "$package_dir" "${second_dist_dir}/invalid.tar.gz" 1700000000 >/dev/null 2>&1; then
    echo "release archiver accepted a symbolic-link member" >&2
    exit 1
fi
rm "${package_dir}/astra"
mv "${package_dir}/astra.real" "${package_dir}/astra"

"${repo_root}/scripts/verify-release-artifacts.sh" 0.1.0 "$dist_dir"
expected_manifest_hash="$(awk '{ print $1 }' "${dist_dir}/checksums.txt.sha256")"
actual_manifest_hash="$(sha256_file "${dist_dir}/checksums.txt")"
[[ "$expected_manifest_hash" = "$actual_manifest_hash" ]]

# Exercise the actual installer without network access. Its curl replacement
# serves the exact release fixture selected by the installer's platform logic.
printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    'destination=""' \
    'url=""' \
    'while [ "$#" -gt 0 ]; do' \
    '  case "$1" in' \
    '    -o) destination="$2"; shift 2 ;;' \
    '    -*) shift ;;' \
    '    *) url="$1"; shift ;;' \
    '  esac' \
    'done' \
    'case "$url" in' \
    '  */releases/latest) printf '\''{"tag_name":"v0.1.0"}\n'\''; exit 0 ;;' \
    'esac' \
    'cp "${ASTRA_TEST_RELEASE_DIR}/${url##*/}" "$destination"' \
    > "${fake_bin_dir}/curl"
chmod 0755 "${fake_bin_dir}/curl"
PATH="${fake_bin_dir}:${PATH}" \
    ASTRA_TEST_RELEASE_DIR="$dist_dir" \
    ASTRA_INSTALL_DIR="$install_dir" \
    "${repo_root}/scripts/install-astra.sh" --version 0.1.0 >/dev/null
[[ "$("${install_dir}/astra" --version)" = "astra 0.1.0" ]]
[[ "$("${install_dir}/astra-edge" --version)" = "astra-edge 0.1.0" ]]

# The installer's archive-member check must be locale-independent: under
# UTF-8 locales such as en_US.UTF-8 collation is case-insensitive, so an
# unpinned sort orders the members "astra astra-edge LICENSE" and every real
# install fails. Run the member-check path under such a locale when the
# runner provides one and skip gracefully otherwise.
utf8_locale=""
for candidate in en_US.UTF-8 en_US.utf8 zh_CN.UTF-8 zh_CN.utf8; do
    if [ "$(printf 'LICENSE\nastra\n' | LC_ALL="$candidate" sort 2>/dev/null)" \
        = "$(printf 'astra\nLICENSE\n')" ]; then
        utf8_locale="$candidate"
        break
    fi
done
if [ -n "$utf8_locale" ]; then
    utf8_install_dir="${fixture_root}/utf8-installed"
    mkdir -p "$utf8_install_dir"
    PATH="${fake_bin_dir}:${PATH}" \
        LC_ALL="$utf8_locale" \
        ASTRA_TEST_RELEASE_DIR="$dist_dir" \
        ASTRA_INSTALL_DIR="$utf8_install_dir" \
        "${repo_root}/scripts/install-astra.sh" --version 0.1.0 >/dev/null
    [[ "$("${utf8_install_dir}/astra" --version)" = "astra 0.1.0" ]]
    [[ "$("${utf8_install_dir}/astra-edge" --version)" = "astra-edge 0.1.0" ]]
fi

latest_output="$(
    PATH="${fake_bin_dir}:${PATH}" \
        ASTRA_TEST_RELEASE_DIR="$dist_dir" \
        ASTRA_INSTALL_DIR="$install_dir" \
        "${repo_root}/scripts/install-astra.sh" --dry-run
)"
grep -Fq "Release: v0.1.0" <<< "$latest_output"
grep -Fq "git clone --branch v0.1.0 --depth 1" <<< "$latest_output"
grep -Fq "make stack-setup" <<< "$latest_output"

for invalid_version in 01.0.0 0.1.0-01 0.1.0-rc..1; do
    if "${repo_root}/scripts/install-astra.sh" \
        --version "${invalid_version}" --dry-run >/dev/null 2>&1; then
        echo "installer accepted invalid semantic version ${invalid_version}" >&2
        exit 1
    fi
    if "${repo_root}/scripts/validate-release-version.sh" \
        "${invalid_version}" --syntax-only >/dev/null 2>&1; then
        echo "release preflight accepted invalid semantic version ${invalid_version}" >&2
        exit 1
    fi
done
"${repo_root}/scripts/validate-release-version.sh" \
    0.1.0-rc.1 --syntax-only >/dev/null
"${repo_root}/scripts/validate-release-version.sh" \
    0.1.0-rc.1 --root "${repo_root}" --syntax-only >/dev/null
if "${repo_root}/scripts/validate-release-version.sh" \
    0.1.0-rc.1 --root "${fixture_root}/missing-source" >/dev/null 2>&1; then
    echo "release preflight accepted a missing source root" >&2
    exit 1
fi
if "${repo_root}/scripts/validate-release-version.sh" \
    0.1.0-rc.1 --unknown-option >/dev/null 2>&1; then
    echo "release preflight accepted an unknown option" >&2
    exit 1
fi

# If replacing the second binary fails, the installer must restore the previous
# matching CLI/Runner pair instead of leaving a mixed installation behind.
rollback_install_dir="${fixture_root}/rollback-installed"
rollback_marker="${fixture_root}/fail-cli-move-once"
mkdir -p "$rollback_install_dir"
printf '%s\n' '#!/bin/sh' 'echo "astra old"' > "${rollback_install_dir}/astra"
printf '%s\n' '#!/bin/sh' 'echo "astra-edge old"' > "${rollback_install_dir}/astra-edge"
chmod 0755 "${rollback_install_dir}/astra" "${rollback_install_dir}/astra-edge"
real_mv="$(command -v mv)"
cat > "${fake_bin_dir}/mv" <<'SH'
#!/bin/sh
set -eu
case "${2:-}" in
    */.astra-install.*/astra)
        if [ ! -e "${ASTRA_TEST_MV_MARKER}" ]; then
            : > "${ASTRA_TEST_MV_MARKER}"
            exit 1
        fi
        ;;
esac
exec "${ASTRA_TEST_REAL_MV}" "$@"
SH
chmod 0755 "${fake_bin_dir}/mv"
if PATH="${fake_bin_dir}:${PATH}" \
    ASTRA_TEST_RELEASE_DIR="$dist_dir" \
    ASTRA_INSTALL_DIR="$rollback_install_dir" \
    ASTRA_TEST_MV_MARKER="$rollback_marker" \
    ASTRA_TEST_REAL_MV="$real_mv" \
    "${repo_root}/scripts/install-astra.sh" --version 0.1.0 >/dev/null 2>&1; then
    echo "installer unexpectedly succeeded after a simulated commit failure" >&2
    exit 1
fi
[[ "$("${rollback_install_dir}/astra" --version)" = "astra old" ]]
[[ "$("${rollback_install_dir}/astra-edge" --version)" = "astra-edge old" ]]

# A checksum sidecar is one exact record, not a file whose first line happens
# to be valid.
checksum_fixture="${dist_dir}/astra-v0.1.0-darwin-amd64.tar.gz.sha256"
printf '%s\n' 'unexpected second record' >> "$checksum_fixture"
if "${repo_root}/scripts/verify-release-artifacts.sh" 0.1.0 "$dist_dir" >/dev/null 2>&1; then
    echo "release artifact verification accepted an ambiguous checksum file" >&2
    exit 1
fi
printf '%s  %s\n' \
    "$(sha256_file "${dist_dir}/astra-v0.1.0-darwin-amd64.tar.gz")" \
    'astra-v0.1.0-darwin-amd64.tar.gz' > "$checksum_fixture"

# The GitHub Release uploads dist/*, so unrecognized files must not pass the
# pre-publication gate.
printf '%s\n' unexpected > "${dist_dir}/unexpected.txt"
if "${repo_root}/scripts/verify-release-artifacts.sh" 0.1.0 "$dist_dir" >/dev/null 2>&1; then
    echo "release artifact verification accepted an unrecognized asset" >&2
    exit 1
fi
rm -f "${dist_dir}/unexpected.txt"

# A mutated archive must never survive the checksum gate.
install -m 0644 "${repo_root}/LICENSE" \
    "${dist_dir}/astra-v0.1.0-linux-amd64.tar.gz"
if "${repo_root}/scripts/verify-release-artifacts.sh" 0.1.0 "$dist_dir" >/dev/null 2>&1; then
    echo "release artifact verification accepted a mutated archive" >&2
    exit 1
fi

installer_output="$("${repo_root}/scripts/install-astra.sh" --version 0.1.0 --dry-run)"
grep -Fq "github.com/matrixorigin/Astra/releases/download/v0.1.0" <<< "$installer_output"
if grep -Fqi "astra-suite" <<< "$installer_output"; then
    echo "installer still resolves assets through astra-suite" >&2
    exit 1
fi

# Windows dependency parsing must accept OS DLLs and reject redistributable runtimes.
python3 "${repo_root}/scripts/ci/test_windows_binary_dependencies.py"

# Selected-source validation must reject a pre-reference source before building.
mkdir -p "${fixture_root}/pre-reference"
if "${repo_root}/scripts/validate-release-version.sh" 0.1.0 \
    --root "${fixture_root}/pre-reference" >"${fixture_root}/missing-reference.log" 2>&1; then
    echo "release preflight accepted a source without a capability snapshot" >&2
    exit 1
fi
grep -Fq "selected release source has no capability reference" "${fixture_root}/missing-reference.log"
