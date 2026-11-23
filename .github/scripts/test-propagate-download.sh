#!/usr/bin/env bash

# Exercises download-pointer.sh, propagate-download.sh and the `major` pointer
# of publish-download.sh against a fake `aws` that keeps each bucket in a
# directory, and report-missing-mirrors.sh against a fake `gh` whose open
# `download-mirrors` issues are the lines of $FAKE/issues
# (`<number><tab><title>`). Run by CI;
# needs nothing but bash and coreutils.
#
# The fake answers `s3api list-objects-v2` with the first key under the prefix
# only when asked for exactly that (`--max-keys 1 --query Contents[0].Key`),
# and every key otherwise, so a caller that drops either flag sees a value that
# is not the key. FAKE_LIST_WARN makes a successful listing print to stderr;
# FAKE_LIST_FAIL / FAKE_GET_FAIL make listings / reads fail. A read answers the
# object's ETag (a checksum of its body) when asked with `--query ETag`; with
# FAKE_MOVE=<key>=<value>, the first read of <key> returns the old body and then
# rewrites it on the origin, the race a release on another line can win between
# a read and a copy. `s3api copy-object --copy-source-if-match` takes the
# source once and answers PreconditionFailed when its ETag is not the one
# given; to a region named in FAKE_COPY_DENIED it answers AccessDenied. A copy
# to a region named in FAKE_FAIL_ONCE fails the first time only, and one named
# in FAKE_FAIL_ALWAYS always fails.

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
regions=(af-south-1 ap-east-1 ap-south-1 ap-southeast-1 ap-southeast-2 ca-central-1 eu-central-1 eu-west-2 sa-east-1 us-west-2)

mkdir -p "${root}/bin"
cat >"${root}/bin/aws" <<'FAKE'
#!/usr/bin/env bash
echo "$*" >>"${FAKE}/aws.log"
region=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
	[[ "${args[$i]}" == --region ]] && region="${args[$((i + 1))]}"
done
etag() { cksum <"$1" | cut -d' ' -f1; }
fails() {
	[[ " ${FAKE_FAIL_ALWAYS:-} " == *" ${region} "* ]] && return 0
	if [[ " ${FAKE_FAIL_ONCE:-} " == *" ${region} "* && ! -e "${FAKE}/failed-${region}" ]]; then
		touch "${FAKE}/failed-${region}"
		return 0
	fi
	return 1
}
case "$1 $2" in
"s3api list-objects-v2")
	[[ -n "${FAKE_LIST_WARN:-}" ]] && echo "warning: ${FAKE_LIST_WARN}" >&2
	[[ -n "${FAKE_LIST_FAIL:-}" ]] && { echo "${FAKE_LIST_FAIL}" >&2; exit 254; }
	bucket="$4" prefix="$6"
	keys="$(cd "${FAKE}/buckets/${bucket}" 2>/dev/null && find . -type f | sed 's|^\./||' | LC_ALL=C sort | while read -r k; do if [[ "$k" == "${prefix}"* ]]; then echo "$k"; fi; done)"
	if [[ "$*" == *"--max-keys 1 --query Contents[0].Key --output text"* ]]; then
		first="$(head -n1 <<<"${keys}")"
		echo "${first:-None}"
	else
		echo "${keys}"
	fi
	;;
"s3api get-object")
	[[ -n "${FAKE_GET_FAIL:-}" ]] && { echo "${FAKE_GET_FAIL}" >&2; exit 254; }
	src="${FAKE}/buckets/$4/$6"
	cp "${src}" "$7"
	# The ETag is the body's returned above, as S3 answers both from one object.
	if [[ "$*" == *"--query ETag --output text"* ]]; then echo "\"$(etag "$7")\""; else echo '{}'; fi
	# S3 replaces an object atomically: the new body is renamed into place, once.
	if [[ -n "${FAKE_MOVE:-}" && "$6" == "${FAKE_MOVE%%=*}" ]] && mkdir "${FAKE}/moved" 2>/dev/null; then
		printf '%s\n' "${FAKE_MOVE#*=}" >"${FAKE}/moving"
		mv "${FAKE}/moving" "${src}"
	fi
	;;
"s3api copy-object")
	fails && { echo "copy to ${region} failed" >&2; exit 1; }
	if [[ " ${FAKE_COPY_DENIED:-} " == *" ${region} "* ]]; then
		echo "An error occurred (AccessDenied) when calling the CopyObject operation: Access Denied" >&2
		exit 254
	fi
	for ((i = 0; i < ${#args[@]}; i++)); do
		case "${args[$i]}" in
		--copy-source) source="${args[$((i + 1))]}" ;;
		--copy-source-if-match) match="${args[$((i + 1))]}" ;;
		--bucket) bucket="${args[$((i + 1))]}" ;;
		--key) key="${args[$((i + 1))]}" ;;
		esac
	done
	# S3 checks the precondition against the very object it copies: take the
	# object once, then check and place that copy.
	taken="$(mktemp "${FAKE}/taken.XXXXXX")"
	cp "${FAKE}/buckets/${source}" "${taken}"
	if [[ -n "${match:-}" && "\"$(etag "${taken}")\"" != "${match}" ]]; then
		echo "An error occurred (PreconditionFailed) when calling the CopyObject operation: At least one of the pre-conditions you specified did not hold" >&2
		exit 254
	fi
	mkdir -p "$(dirname "${FAKE}/buckets/${bucket}/${key}")"
	mv "${taken}" "${FAKE}/buckets/${bucket}/${key}"
	echo '{}'
	;;
"s3 sync")
	fails && { echo "sync to ${region} failed" >&2; exit 1; }
	echo "synced ${region}" >>"${FAKE}/synced"
	;;
"s3 cp")
	src="${args[$((${#args[@]} - 2))]}" dst="${args[$((${#args[@]} - 1))]}"
	if [[ "${src}" == s3://* && "${dst}" == s3://* ]]; then
		fails && { echo "copy to ${region} failed" >&2; exit 1; }
		mkdir -p "$(dirname "${FAKE}/buckets/${dst#s3://}")"
		cp "${FAKE}/buckets/${src#s3://}" "${FAKE}/buckets/${dst#s3://}"
	else
		mkdir -p "$(dirname "${FAKE}/buckets/${dst#s3://}")"
		cp "${src}" "${FAKE}/buckets/${dst#s3://}"
	fi
	;;
*) exit 64 ;;
esac
FAKE
chmod +x "${root}/bin/aws"

cat >"${root}/bin/gh" <<'FAKE'
#!/usr/bin/env bash
echo "$*" >>"${FAKE}/gh.log"
case "$1 $2" in
"label create")
	if [[ -n "${FAKE_GH_LABEL_FAIL:-}" ]]; then echo "${FAKE_GH_LABEL_FAIL}" >&2; exit 1; fi
	;;
"issue list")
	if [[ -n "${FAKE_GH_LIST_FAIL:-}" ]]; then echo "${FAKE_GH_LIST_FAIL}" >&2; exit 1; fi
	cat "${FAKE}/issues" 2>/dev/null || true
	;;
"issue create" | "issue comment")
	if [[ -n "${FAKE_GH_WRITE_FAIL:-}" ]]; then echo "${FAKE_GH_WRITE_FAIL}" >&2; exit 1; fi
	args=("$@")
	for ((i = 0; i < ${#args[@]}; i++)); do
		if [[ "${args[$i]}" == --body-file ]]; then cp "${args[$((i + 1))]}" "${FAKE}/issue-body"; fi
	done
	;;
*) exit 64 ;;
esac
FAKE
chmod +x "${root}/bin/gh"

failures=0
fail() {
	echo "FAIL: $*"
	failures=$((failures + 1))
}

# A fresh fake bucket store for each case.
reset() {
	export FAKE="${root}/fake.$1"
	rm -rf "${FAKE}"
	mkdir -p "${FAKE}/buckets/download.surrealdb.com"
	unset FAKE_LIST_WARN FAKE_LIST_FAIL FAKE_GET_FAIL FAKE_FAIL_ONCE FAKE_FAIL_ALWAYS FAKE_MOVE FAKE_COPY_DENIED \
		FAKE_GH_LIST_FAIL FAKE_GH_WRITE_FAIL FAKE_GH_LABEL_FAIL
	: >"${FAKE}/output"
}
put() { mkdir -p "$(dirname "${FAKE}/buckets/$1")" && printf '%s\n' "$2" >"${FAKE}/buckets/$1"; }
origin() { put "download.surrealdb.com/$1" "$2"; }
mirror() { cat "${FAKE}/buckets/download.$1.surrealdb.com/$2" 2>/dev/null || true; }
pointer() { PATH="${root}/bin:${PATH}" "${here}/download-pointer.sh" "$@"; }
propagate() {
	PATH="${root}/bin:${PATH}" GITHUB_STEP_SUMMARY="${FAKE}/summary" GITHUB_OUTPUT="${FAKE}/output" GITHUB_SHA=0123abcd \
		GITHUB_WORKSPACE="$(dirname "$(dirname "${here}")")" "${here}/propagate-download.sh" "$@"
}

# --- download-pointer.sh ---------------------------------------------------

reset absent
[[ "$(pointer latest.txt)" == "" ]] || fail "a missing pointer must read as empty"

reset present
origin latest.txt v3.1.2
origin latest.txt.bak v9.9.9
[[ "$(pointer latest.txt)" == "v3.1.2" ]] || fail "the pointer beside a longer key must read as its own value"
reset longer-only
origin latest.txt.bak v9.9.9
[[ "$(pointer latest.txt)" == "" ]] || fail "a longer key under the same name is not the pointer"

reset warning
origin v3.txt v3.1.2
export FAKE_LIST_WARN="credentials are about to expire"
[[ "$(pointer v3.txt 2>/dev/null)" == "v3.1.2" ]] || fail "stderr on a successful listing must not change the value"

reset list-fails
origin v3.txt v3.1.2
export FAKE_LIST_FAIL="An error occurred (AccessDenied) when calling the ListObjectsV2 operation"
if pointer v3.txt >/dev/null 2>&1; then fail "a failed listing must fail"; fi

reset read-fails
origin v3.txt v3.1.2
export FAKE_GET_FAIL="An error occurred (SlowDown) when calling the GetObject operation"
if pointer v3.txt >/dev/null 2>&1; then fail "a listed pointer that cannot be read must fail"; fi
reset read-fails-absent
export FAKE_GET_FAIL="An error occurred (AccessDenied) when calling the GetObject operation"
[[ "$(pointer v3.txt)" == "" ]] || fail "a missing pointer is decided by the listing, whatever a read would answer"

# --- publish-download.sh major ----------------------------------------------

reset major-keeps
origin v3.txt v3.2.0
out="$(cd "${root}" && PATH="${root}/bin:${PATH}" VERSION=3.1.10 "${here}/publish-download.sh" major)"
[[ "${out}" == *"Keeping v3.txt at v3.2.0"* ]] || fail "major must keep a newer pointer: ${out}"
[[ "$(cat "${FAKE}/buckets/download.surrealdb.com/v3.txt")" == "v3.2.0" ]] || fail "major moved a newer pointer back"

reset major-list-fails
origin v3.txt v3.2.0
export FAKE_LIST_FAIL="An error occurred (AccessDenied) when calling the ListObjectsV2 operation"
if (cd "${root}" && PATH="${root}/bin:${PATH}" VERSION=3.1.10 "${here}/publish-download.sh" major >/dev/null 2>&1); then
	fail "major must stop when the pointer cannot be listed"
fi

# --- propagate-download.sh --------------------------------------------------

reset check
for bad in "/" "../" "a/./b/" "v3.1.2"; do
	if DIRECTORIES="${bad}" POINTERS="" propagate check >/dev/null 2>&1; then fail "directory '${bad}' must be refused"; fi
done
for bad in "latest.txt" "../x.txt=v1.0.0" "latest.txt=3.1.2"; do
	if DIRECTORIES="v3.1.2/" POINTERS="${bad}" propagate check >/dev/null 2>&1; then fail "pointer '${bad}' must be refused"; fi
done
if DIRECTORIES="" propagate check >/dev/null 2>&1; then fail "an empty directory list must be refused"; fi
if DIRECTORIES="v3.1.2/" REGIONS="me-south-1" propagate check >/dev/null 2>&1; then fail "a region without a download bucket must be refused"; fi
if DIRECTORIES="v3.1.2/" REGIONS="us-west-2 us-west-2" propagate check >/dev/null 2>&1; then fail "a region listed twice must be refused"; fi
nl=$'\n'
if DIRECTORIES="v3.1.2/${nl}../" propagate check >/dev/null 2>&1; then fail "a DIRECTORIES with a second line must be refused"; fi
if DIRECTORIES="v3.1.2/" POINTERS="latest.txt=v3.1.2${nl}x" propagate check >/dev/null 2>&1; then fail "a POINTERS with a second line must be refused"; fi
if DIRECTORIES="v3.1.2/" REGIONS="us-west-2${nl}x" propagate check >/dev/null 2>&1; then fail "a REGIONS with a second line must be refused"; fi
DIRECTORIES="v1.0.0-beta.8+20230104/" POINTERS="" propagate check >/dev/null || fail "a build-metadata version directory must be accepted"

reset dry-run
out="$(DIRECTORIES="v3.1.2/" POINTERS="latest.txt=v3.1.2" DRY_RUN=true propagate run)"
[[ ! -e "${FAKE}/aws.log" ]] || fail "a dry run must make no AWS call"
[[ "${out}" == *"latest.txt if it is v3.1.2, conditional on the ETag read"* ]] || fail "a dry run must print the plan"

reset copies
origin latest.txt v3.1.2
origin v3.txt v3.1.2
DIRECTORIES="v3.1.2/" POINTERS="latest.txt=v3.1.2 v3.txt=v3.1.2" propagate run >/dev/null 2>&1 || fail "a clean copy must succeed"
for r in "${regions[@]}"; do
	[[ "$(mirror "$r" latest.txt)" == "v3.1.2" && "$(mirror "$r" v3.txt)" == "v3.1.2" ]] || fail "${r} must receive both pointers"
	# Each region's directory sync comes before any of its pointer copies.
	region_log="$(grep -e "--region ${r}\b" "${FAKE}/aws.log")"
	[[ "$(head -n1 <<<"${region_log}")" == "s3 sync "* ]] || fail "${r}: the directory must be synced before the pointers"
	[[ "$(grep -c '^s3api copy-object ' <<<"${region_log}")" == 2 ]] || fail "${r}: each pointer must be a conditional copy"
	grep -q -e "--copy-source-if-match" <<<"${region_log}" || fail "${r}: a pointer copy must be conditional on the ETag read"
done
[[ "$(grep -c '^synced' "${FAKE}/synced")" == "${#regions[@]}" ]] || fail "every region must be synced once"

reset race
origin latest.txt v3.1.2
export FAKE_MOVE="latest.txt=v3.2.0"
out="$(DIRECTORIES="v3.1.2/" POINTERS="latest.txt=v3.1.2" propagate run 2>&1)" || fail "a pointer moved between the read and the copy must not fail the run: ${out}"
for r in "${regions[@]}"; do
	[[ "$(mirror "$r" latest.txt)" != "v3.2.0" ]] || fail "${r} received a pointer moved after it was read"
done
[[ "${out}" == *"latest.txt moved on the origin after it was read as v3.1.2"* ]] || fail "a copy refused by its precondition must be noticed: ${out}"

reset origin-read-fails
origin latest.txt v3.1.2
export FAKE_GET_FAIL="An error occurred (SlowDown) when calling the GetObject operation"
if DIRECTORIES="v3.1.2/" POINTERS="latest.txt=v3.1.2" propagate run >/dev/null 2>&1; then
	fail "a pointer that cannot be read on the origin must fail its region"
fi
[[ -z "$(mirror us-west-2 latest.txt)" ]] || fail "an unread pointer must not be copied"

reset moved-on
origin v3.txt v3.2.1
out="$(DIRECTORIES="v3.1.10/" POINTERS="v3.txt=v3.1.10" propagate run 2>&1)" || fail "a pointer that moved on must not fail the run"
[[ -z "$(mirror us-west-2 v3.txt)" ]] || fail "a pointer the origin no longer holds must not be copied"
[[ "${out}" == *"::notice"*"v3.txt is v3.2.1 on the origin, not v3.1.10"* ]] || fail "a skipped pointer must be noticed: ${out}"

reset empty-pointers
DIRECTORIES="nightly/" POINTERS="" propagate run >/dev/null 2>&1 || fail "an empty pointer list must succeed"

reset retry
origin nightly.txt v4.0.0-nightly
export FAKE_FAIL_ONCE="ap-east-1"
out="$(DIRECTORIES="nightly/" POINTERS="nightly.txt=v4.0.0-nightly" propagate run 2>&1)" || fail "a region that recovers on retry must not fail the run"
[[ "${out}" != *"::error"* ]] || fail "a region that recovers on retry must not be an error: ${out}"
[[ "$(mirror ap-east-1 nightly.txt)" == "v4.0.0-nightly" ]] || fail "the retried region must receive the pointer"
[[ "$(grep -c -e "^s3 sync .*--region ap-east-1\b" "${FAKE}/aws.log")" == 2 ]] || fail "the retry must sync the region's directory again"

reset one-down
origin nightly.txt v4.0.0-nightly
export FAKE_FAIL_ALWAYS="sa-east-1"
out="$(DIRECTORIES="nightly/" POINTERS="nightly.txt=v4.0.0-nightly" propagate run 2>&1)" || fail "one region down keeps the quorum"
[[ "${out}" == *"::error title=Propagate binaries::Not copied to sa-east-1 after a retry"* ]] || fail "a region down after its retry must be an error: ${out}"
grep -q 'download.sa-east-1.surrealdb.com' "${FAKE}/summary" || fail "the summary must name the region"
grep -q 'git checkout 0123abcd && REGIONS="sa-east-1" DIRECTORIES="nightly/" POINTERS="nightly.txt=v4.0.0-nightly" .github/scripts/propagate-download.sh run' "${FAKE}/summary" || fail "the summary must give the repair command at the commit that ran"
grep -q '`.github/scripts/propagate-download.sh` from that commit' "${FAKE}/summary" || fail "the summary must name the script path that ran"
grep -q 'list and read' "${FAKE}/summary" || fail "the summary must say the origin is listed and read"
grep -qx 'failed-regions=sa-east-1' "${FAKE}/output" || fail "the failed regions must be a step output"
grep -q '^repair=git checkout 0123abcd && REGIONS="sa-east-1" ' "${FAKE}/output" || fail "the repair command must be a step output"
[[ -z "$(mirror sa-east-1 nightly.txt)" ]] || fail "a region whose files failed must not get the pointer"

reset copies-everywhere-no-output
origin nightly.txt v4.0.0-nightly
DIRECTORIES="nightly/" POINTERS="nightly.txt=v4.0.0-nightly" propagate run >/dev/null 2>&1 || fail "a clean copy must succeed"
[[ ! -s "${FAKE}/output" ]] || fail "a run that copied everywhere must report no failed regions"

reset copy-denied
origin nightly.txt v4.0.0-nightly
export FAKE_COPY_DENIED="ca-central-1"
out="$(DIRECTORIES="nightly/" POINTERS="nightly.txt=v4.0.0-nightly" propagate run 2>&1)" || fail "one region refused a copy keeps the quorum"
[[ "${out}" == *"::error title=Propagate binaries::Not copied to ca-central-1 after a retry"* ]] || fail "a copy failing other than by its precondition must fail the region: ${out}"
[[ -z "$(mirror ca-central-1 nightly.txt)" ]] || fail "a refused copy must not leave the pointer"

reset quorum-lost
export FAKE_FAIL_ALWAYS="af-south-1 ap-east-1 ap-south-1 ap-southeast-1 ap-southeast-2 ca-central-1"
if DIRECTORIES="nightly/" POINTERS="" propagate run >/dev/null 2>&1; then fail "losing the quorum must fail the run"; fi
grep -qx 'failed-regions=af-south-1 ap-east-1 ap-south-1 ap-southeast-1 ap-southeast-2 ca-central-1' "${FAKE}/output" ||
	fail "a lost quorum must still report its failed regions"

# --- report-missing-mirrors.sh ---------------------------------------------

# The action reports on every real run with failed regions, the job failing on
# a lost quorum included, and a failed report never changes the job's result.
action="$(dirname "${here}")/actions/propagate-binaries/action.yml"
grep -qF "if: \${{ always() && inputs.dry-run != 'true' && steps.distribute.outputs.failed-regions != '' }}" "${action}" ||
	fail "the report step must run after a failed copy and never on a dry run"
grep -A1 -F 'steps.distribute.outputs.failed-regions != ' "${action}" | grep -qx '      continue-on-error: true' ||
	fail "the report step must not change the job's result"

report() {
	PATH="${root}/bin:${PATH}" RELEASE="v3.1.2" FAILED_REGIONS="sa-east-1 ap-east-1" \
		REPAIR='git checkout 0123abcd && REGIONS="sa-east-1 ap-east-1" .github/scripts/propagate-download.sh run' \
		RUN_URL="https://example.invalid/runs/1" "${here}/report-missing-mirrors.sh"
}

reset issue-new
printf '7\tDownload mirrors missing v3.1.20\n' >"${FAKE}/issues"
report >/dev/null || fail "a report must succeed"
grep -q '^issue create --title Download mirrors missing v3.1.2 --label download-mirrors ' "${FAKE}/gh.log" || fail "with no open issue of that exact title, one must be opened with the label"
head -n 1 "${FAKE}/gh.log" | grep -q '^label create download-mirrors --force ' || fail "the label must be created before the issues are listed"
grep -q '^issue list .*--label download-mirrors' "${FAKE}/gh.log" || fail "the open issues must be listed by label"
if grep -q -- '--search' "${FAKE}/gh.log"; then fail "the open issues must not be found through search"; fi
grep -q 'download.ap-east-1.surrealdb.com' "${FAKE}/issue-body" || fail "the issue must name every region"
grep -qF 'REGIONS="sa-east-1 ap-east-1" .github/scripts/propagate-download.sh run' "${FAKE}/issue-body" || fail "the issue must give the repair command"
grep -q 'https://example.invalid/runs/1' "${FAKE}/issue-body" || fail "the issue must link the run"

reset issue-existing
printf '7\tDownload mirrors missing v3.1.20\n12\tDownload mirrors missing v3.1.2\n' >"${FAKE}/issues"
report >/dev/null || fail "a report must succeed"
grep -q '^issue comment 12 ' "${FAKE}/gh.log" || fail "an open issue with the exact title must get a comment"
if grep -q '^issue create' "${FAKE}/gh.log"; then fail "no second issue may be opened"; fi

reset issue-list-fails
printf '12\tDownload mirrors missing v3.1.2\n' >"${FAKE}/issues"
export FAKE_GH_LIST_FAIL="HTTP 502: Bad Gateway"
out="$(GITHUB_STEP_SUMMARY="${FAKE}/summary" report 2>&1)" || fail "a failed issue list must not fail the report"
[[ "${out}" == *"::warning title=Report regions missing the release::Could not list the open issues"*"HTTP 502"* ]] || fail "a failed issue list must be a warning: ${out}"
if grep -q '^issue create' "${FAKE}/gh.log"; then fail "with the open issues unknown, no issue may be opened"; fi
grep -q 'was not opened or updated' "${FAKE}/summary" || fail "a failed report must be in the step summary"

reset issue-create-fails
export FAKE_GH_WRITE_FAIL="API rate limit exceeded"
out="$(report 2>&1)" || fail "a failed issue create must not fail the report"
[[ "${out}" == *"::warning title=Report regions missing the release::Could not open an issue"*"rate limit"* ]] || fail "a failed create must be a warning: ${out}"

reset issue-label-fails
export FAKE_GH_LABEL_FAIL="HTTP 403: Resource not accessible"
out="$(report 2>&1)" || fail "a failed label create must not fail the report"
[[ "${out}" == *"::warning title=Report regions missing the release::Could not create or update the download-mirrors label"*"HTTP 403"* ]] || fail "a failed label create must be a warning: ${out}"
grep -q '^issue list .*--label download-mirrors' "${FAKE}/gh.log" || fail "a failed label create must still list the open issues, the label may exist"
grep -q '^issue create .*--label download-mirrors' "${FAKE}/gh.log" || fail "a failed label create must still open the labelled issue"

reset issue-missing-input
if PATH="${root}/bin:${PATH}" RELEASE="" FAILED_REGIONS="sa-east-1" REPAIR="x" RUN_URL="y" "${here}/report-missing-mirrors.sh" >/dev/null 2>&1; then
	fail "a report without a release must fail"
fi

if ((failures > 0)); then
	echo "${failures} failure(s)"
	exit 1
fi
echo "All propagation and pointer tests passed."
