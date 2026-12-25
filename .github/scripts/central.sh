#!/usr/bin/env bash
set -euo pipefail
# A dry run builds and verifies the same signed bundle without contacting Central.
mode=${1:?Expected dry-run or upload}
[[ $mode == dry-run || $mode == upload ]]
version=${2#v}
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
base="socketeer-$version"
path="io/github/vijiyarathan-rithush/socketeer/$version"
root=$(mktemp -d)
trap 'gpgconf --kill gpg-agent || true; rm -rf "$root"' EXIT
export GNUPGHOME="$root/keys"
mkdir -m 700 "$GNUPGHOME"
mkdir -p "$root/bundle/$path"
cd target/release
sha256sum --check --strict SHA256SUMS
if [[ $mode == dry-run ]]; then
    gpg --batch --pinentry-mode loopback --passphrase '' --quick-generate-key 'Local packaging test' ed25519 sign 1d
else
    [[ ${GITHUB_EVENT_NAME:-} == workflow_dispatch && ${GITHUB_REF_PROTECTED:-} == true && ${GITHUB_REF:-} == "refs/tags/v$version" ]]
    printf '%s' "${GPG_PRIVATE_KEY:?}" | gpg --batch --import
    unset GPG_PRIVATE_KEY
fi
for file in "$base.jar" "$base-sources.jar" "$base-javadoc.jar" "$base.pom"; do
    cp "$file" "$root/bundle/$path/"
    printf '%s\n' "${GPG_PASSPHRASE:-}" | gpg --batch --pinentry-mode loopback --passphrase-fd 0 \
        --armor --detach-sign --output "$root/bundle/$path/$file.asc" "$file"
    gpg --verify "$root/bundle/$path/$file.asc" "$file"
    for alg in md5 sha1 sha256 sha512; do
        "${alg}sum" "$file" | cut -d' ' -f1 > "$root/bundle/$path/$file.$alg"
    done
done
unset GPG_PASSPHRASE
zip_path="$PWD/../central.zip"
rm -f "$zip_path"
(cd "$root/bundle" && zip -q -r "$zip_path" io)
unzip -tq "$zip_path"
[[ $mode == upload ]] || exit 0
api=https://central.sonatype.com/api/v1/publisher
auth=$(printf '%s:%s' "${CENTRAL_USERNAME:?}" "${CENTRAL_PASSWORD:?}" | base64 -w0)
echo "::add-mask::$auth"
request() {
    curl --fail-with-body --silent --show-error --max-time 60 -H "Authorization: Bearer $auth" "$@"
}
status=$(curl -sS -o /dev/null --max-time 30 -w '%{http_code}' "https://repo.maven.apache.org/maven2/$path/$base.pom")
[[ $status == 404 ]] || { echo "Version exists or cannot be checked" >&2; exit 1; }
deployment=$(request -F "bundle=@$zip_path" "$api/upload?publishingType=AUTOMATIC&name=$base")
[[ $deployment =~ ^[0-9a-fA-F-]{36}$ ]]
echo "Central deployment $deployment"
for attempt in {1..60}; do
    state=$(request -X POST "$api/status?id=$deployment" | jq -er .deploymentState)
    case "$state" in
        PUBLISHED) exit 0 ;;
        FAILED) echo "Central rejected the bundle" >&2; exit 1 ;;
    esac
    sleep 10
done
echo "Inspect the existing deployment in Central before any retry" >&2
exit 1
