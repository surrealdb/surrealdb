#!/usr/bin/env bash
# Prints the value of a pointer in the public download bucket: the object's
# body with all whitespace removed (e.g. `v3.1.2`), or nothing when the key
# does not exist.
#
#   download-pointer.sh <key>          the value
#   download-pointer.sh --etag <key>   the value, a space and the ETag of the
#                                      object read (quoted, as S3 returns it);
#                                      nothing when the key does not exist
#
# Whether the key exists is decided by the bucket listing under the key's own
# name (exact match), whatever error a read of a missing key would return; a
# listed key is then read. A listing that fails, or a listed key that cannot be
# read, exits 1 with the AWS error on stderr, so a caller never mistakes a
# failed read for a missing pointer. AWS's stderr is never part of the output.
# The ETag is the one of the very object whose body was read, so a copy made
# conditional on it copies that value or nothing.
#
# Environment:
#   BUCKET  defaults to download.surrealdb.com
set -euo pipefail

with_etag=false
if [[ "${1:-}" == "--etag" ]]; then
	with_etag=true
	shift
fi
key="${1:?usage: download-pointer.sh [--etag] <key>}"
bucket="${BUCKET:-download.surrealdb.com}"

err="$(mktemp)"
body="$(mktemp)"
trap 'rm -f "${err}" "${body}"' EXIT

# The first key listed under the key's own name is the key itself when it
# exists: any other key with that prefix is longer.
if ! listed="$(aws s3api list-objects-v2 --bucket "${bucket}" --prefix "${key}" --max-keys 1 \
	--query 'Contents[0].Key' --output text 2>"${err}")"; then
	echo "listing s3://${bucket}/${key}: $(cat "${err}")" >&2
	exit 1
fi
if [[ "${listed}" != "${key}" ]]; then
	exit 0
fi
if ! etag="$(aws s3api get-object --bucket "${bucket}" --key "${key}" "${body}" \
	--query ETag --output text 2>"${err}")"; then
	echo "reading s3://${bucket}/${key}: $(cat "${err}")" >&2
	exit 1
fi
value="$(tr -d '[:space:]' <"${body}")"
if [[ "${with_etag}" == true ]]; then
	printf '%s %s\n' "${value}" "${etag}"
else
	printf '%s' "${value}"
fi
