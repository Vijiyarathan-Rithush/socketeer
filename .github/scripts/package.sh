#!/usr/bin/env bash
set -euo pipefail
version=$(python3 -c "import xml.etree.ElementTree as ET; print(ET.parse('pom.xml').findtext('{*}version'))")
if [[ -n ${1:-} ]]; then
    [[ "$1" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ && "$1" == "v$version" ]] ||
        { echo "Release tag and POM version must match" >&2; exit 1; }
fi
base="socketeer-$version"
mkdir -p target/release
cp "target/$base.jar" "target/$base-sources.jar" "target/$base-javadoc.jar" target/release/
cp pom.xml "target/release/$base.pom"
[[ $(jdeps --print-module-deps "target/$base.jar") == java.base ]]
jar --describe-module --file "target/$base.jar" | grep -Fx 'exports sockets'
if jar tf "target/$base.jar" | grep -E '(^org/|Test.class|benchmark/|^META-INF/BenchmarkList)'; then
    echo "Unexpected test or benchmark content" >&2
    exit 1
fi
cd target/release
sha256sum "$base.jar" "$base-sources.jar" "$base-javadoc.jar" "$base.pom" > SHA256SUMS
