#!/bin/sh
# ----------------------------------------------------------------------------
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# ----------------------------------------------------------------------------

# ----------------------------------------------------------------------------
# Apache Maven Wrapper startup script ("only-script" distribution type).
#
# Downloads the Maven version named in .mvn/wrapper/maven-wrapper.properties
# into ~/.m2/wrapper/dists on first use, then runs it.
#
# Optional ENV vars
#   MAVEN_USER_HOME - where to keep downloaded Maven (default: ~/.m2)
#   MVNW_REPOURL    - repository base URL to download Maven from instead
#   MVNW_VERBOSE    - true: print what the wrapper is doing
# ----------------------------------------------------------------------------

set -euf

die() {
  printf %s\\n "$1" >&2
  exit 1
}

verbose() { :; }
[ "${MVNW_VERBOSE-}" != true ] || verbose() { printf %s\\n "${1-}"; }

# Same hash as Java's String.hashCode, so the cache folder name is stable.
hash_string() {
  str="${1:-}" h=0
  while [ -n "$str" ]; do
    char="${str%"${str#?}"}"
    h=$(((h * 31 + $(LC_CTYPE=C printf %d "'$char")) % 4294967296))
    str="${str#?}"
  done
  printf %x\\n $h
}

# Removes whitespace and carriage returns (properties files edited on Windows).
trim() {
  printf "%s" "${1}" | tr -d '[:space:]'
}

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
properties_file="$script_dir/.mvn/wrapper/maven-wrapper.properties"
[ -f "$properties_file" ] || die "cannot find $properties_file"

distributionUrl=""
distributionSha256Sum=""
while IFS="=" read -r key value || [ -n "${key-}" ]; do
  case "${key-}" in
  distributionUrl) distributionUrl=$(trim "${value-}") ;;
  distributionSha256Sum) distributionSha256Sum=$(trim "${value-}") ;;
  esac
done <"$properties_file"
[ -n "$distributionUrl" ] || die "cannot read distributionUrl property in $properties_file"

case "$distributionUrl" in
*?-bin.zip) ;;
*) die "distributionUrl must end with -bin.zip, but found '$distributionUrl'" ;;
esac

repo_pattern=/org/apache/maven/
[ -z "${MVNW_REPOURL-}" ] || distributionUrl="$MVNW_REPOURL$repo_pattern${distributionUrl#*"$repo_pattern"}"

distributionUrlName="${distributionUrl##*/}"
distributionUrlNameMain="${distributionUrlName%.*}"
distributionUrlNameMain="${distributionUrlNameMain%-bin}"
MAVEN_USER_HOME="${MAVEN_USER_HOME:-${HOME}/.m2}"
MAVEN_HOME="${MAVEN_USER_HOME}/wrapper/dists/${distributionUrlNameMain}/$(hash_string "$distributionUrl")"

exec_maven() {
  unset MVNW_VERBOSE MVNW_REPOURL || :
  exec "$MAVEN_HOME/bin/mvn" "$@" || die "cannot exec $MAVEN_HOME/bin/mvn"
}

if [ -d "$MAVEN_HOME" ]; then
  verbose "found existing MAVEN_HOME at $MAVEN_HOME"
  exec_maven "$@"
fi

if TMP_DOWNLOAD_DIR="$(mktemp -d)" && [ -d "$TMP_DOWNLOAD_DIR" ]; then
  clean() { rm -rf -- "$TMP_DOWNLOAD_DIR"; }
  trap clean HUP INT TERM EXIT
else
  die "cannot create temp dir"
fi

mkdir -p -- "${MAVEN_HOME%/*}"

# Use the .tar.gz distribution when unzip is not installed.
if ! command -v unzip >/dev/null; then
  distributionUrl="${distributionUrl%.zip}.tar.gz"
  distributionUrlName="${distributionUrl##*/}"
fi

verbose "Couldn't find MAVEN_HOME, downloading Maven from $distributionUrl"
target="$TMP_DOWNLOAD_DIR/$distributionUrlName"
if command -v curl >/dev/null; then
  curl --fail --silent --show-error --location --output "$target" "$distributionUrl" || die "curl: failed to download $distributionUrl"
elif command -v wget >/dev/null; then
  wget --quiet --output-document "$target" "$distributionUrl" || die "wget: failed to download $distributionUrl"
else
  die "Neither curl nor wget is installed; cannot download $distributionUrl"
fi

if [ -n "$distributionSha256Sum" ]; then
  if command -v sha256sum >/dev/null; then
    actual=$(sha256sum "$target" | cut -d' ' -f1)
  elif command -v shasum >/dev/null; then
    actual=$(shasum -a 256 "$target" | cut -d' ' -f1)
  else
    die "distributionSha256Sum is set but neither sha256sum nor shasum is installed"
  fi
  [ "$actual" = "$distributionSha256Sum" ] || die "SHA-256 of the downloaded Maven does not match distributionSha256Sum"
fi

if command -v unzip >/dev/null; then
  unzip -q "$target" -d "$TMP_DOWNLOAD_DIR" || die "failed to unzip $target"
else
  tar xzf "$target" -C "$TMP_DOWNLOAD_DIR" || die "failed to untar $target"
fi
printf %s\\n "$distributionUrl" >"$TMP_DOWNLOAD_DIR/$distributionUrlNameMain/mvnw.url"
# Another build may have installed the same version in parallel; that is fine.
mv -- "$TMP_DOWNLOAD_DIR/$distributionUrlNameMain" "$MAVEN_HOME" || [ -d "$MAVEN_HOME" ] || die "failed to move Maven into $MAVEN_HOME"

clean || :
trap - HUP INT TERM EXIT
exec_maven "$@"
