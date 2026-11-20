#!/usr/bin/env bash
# Copies a release from download.surrealdb.com to every regional download
# bucket: each listed directory is synced, then each listed pointer is copied,
# so a region never serves a pointer naming a release whose files it does not
# hold yet. Nothing is deleted, and keys outside the lists are left alone.
#
#   propagate-download.sh check   validate DIRECTORIES, POINTERS and REGIONS only
#   propagate-download.sh run     copy (or, with DRY_RUN=true, print the plan)
#
# Environment:
#   DIRECTORIES  space-separated key prefixes, each "/"-separated names ending
#                in "/" (e.g. "v3.1.2/", "cli/extension/v1.0.0/")
#   POINTERS     space-separated `<key>=<value>` pairs: the pointers this
#                release wrote and the value it wrote (e.g. "latest.txt=v3.1.2");
#                may be empty
#   REGIONS      space-separated regions to copy to, each at most once;
#                defaults to every
#                regional download bucket
#   DRY_RUN      `true` prints what each region would receive and makes no
#                AWS call
#
# A pointer reaches a region only as the value this release wrote. Each copy
# reads the pointer on the origin with its ETag, and is skipped with a notice
# when the value is another; otherwise it is a CopyObject conditional on that
# ETag, so it copies exactly the object read or nothing. A pointer that a
# newer release moves at any point, between the read and the copy included,
# is therefore never copied by this run (S3 answers PreconditionFailed, also a
# notice): the newer release's own propagation copies it after its files.
#
# Every region is copied in parallel; a region that fails is retried once. The
# run succeeds when more than half the regions are copied. A region still
# failing after its retry is named in an error annotation and in the step
# summary, with the command that repairs it, whether or not the quorum is met,
# and the step outputs `failed-regions` and `repair` (in GITHUB_OUTPUT) carry
# the same, for report-missing-mirrors.sh to open or update an issue.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
pointer_value="${here}/download-pointer.sh"
source_bucket="download.surrealdb.com"
all_regions=(af-south-1 ap-east-1 ap-south-1 ap-southeast-1 ap-southeast-2 ca-central-1 eu-central-1 eu-west-2 sa-east-1 us-west-2)

read -ra dirs <<<"${DIRECTORIES:-}"
read -ra pointers <<<"${POINTERS:-}"
read -ra regions <<<"${REGIONS:-${all_regions[*]}}"

check() {
	local d p r v
	# One line each: everything after a newline would escape the checks below,
	# which read the first line only.
	for v in DIRECTORIES POINTERS REGIONS; do
		if [[ "${!v:-}" == *$'\n'* ]]; then
			echo "::error::${v} must be a single line"
			exit 1
		fi
	done
	if ((${#dirs[@]} == 0)); then
		echo "::error::no directory to propagate"
		exit 1
	fi
	# No bucket root, no pattern, and no "." or ".." segment.
	for d in ${dirs[@]+"${dirs[@]}"} ${pointers[@]+"${pointers[@]}"}; do
		d="${d%%=*}"
		if [[ "/${d}" == */./* || "/${d}" == */../* || "/${d}/" == */./ || "/${d}/" == */../ ]]; then
			echo "::error::'${d}' has a \".\" or \"..\" segment"
			exit 1
		fi
	done
	for d in ${dirs[@]+"${dirs[@]}"}; do
		if [[ ! "${d}" =~ ^([A-Za-z0-9._+-]+/)+$ ]]; then
			echo "::error::directory '${d}' must be \"/\"-separated names ending in \"/\""
			exit 1
		fi
	done
	for p in ${pointers[@]+"${pointers[@]}"}; do
		if [[ ! "${p}" =~ ^([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+\.txt=v[0-9A-Za-z.+-]+$ ]]; then
			echo "::error::pointer '${p}' must be <key>.txt=v<version>"
			exit 1
		fi
	done
	if ((${#regions[@]} == 0)); then
		echo "::error::no region to copy to"
		exit 1
	fi
	local seen=" "
	for r in "${regions[@]}"; do
		if [[ " ${all_regions[*]} " != *" ${r} "* ]]; then
			echo "::error::'${r}' is not a regional download bucket's region"
			exit 1
		fi
		if [[ "${seen}" == *" ${r} "* ]]; then
			echo "::error::region '${r}' is listed twice"
			exit 1
		fi
		seen+="${r} "
	done
}

# One region's copy: every directory, then every pointer still holding the
# value this release wrote. Stops at the first failure, so a region whose
# files did not all land never gets the pointers that name them. A skipped
# pointer is recorded in <log dir>/<region>.skipped.
propagate_region() {
	local region="$1" logdir="$2" d p key want got current etag
	local dest="download.${region}.surrealdb.com"
	for d in ${dirs[@]+"${dirs[@]}"}; do
		aws s3 sync --cli-connect-timeout 30 --cli-read-timeout 120 --storage-class INTELLIGENT_TIERING \
			--source-region eu-west-2 --region "${region}" \
			"s3://${source_bucket}/${d}" "s3://${dest}/${d}" || return 1
	done
	for p in ${pointers[@]+"${pointers[@]}"}; do
		key="${p%%=*}"
		want="${p#*=}"
		got="$(BUCKET="${source_bucket}" "${pointer_value}" --etag "${key}")" || return 1
		current="${got%% *}"
		etag="${got#* }"
		if [[ -z "${got}" || "${current}" != "${want}" ]]; then
			echo "${key} is ${current:-absent} on the origin, not ${want}" >>"${logdir}/${region}.skipped"
			continue
		fi
		# Copies the object read above or nothing. MetadataDirective and
		# TaggingDirective default to COPY, so Cache-Control: no-store and any
		# tags travel with it.
		if ! aws s3api copy-object --cli-connect-timeout 30 --cli-read-timeout 120 \
			--copy-source "${source_bucket}/${key}" --copy-source-if-match "${etag}" \
			--bucket "${dest}" --key "${key}" --storage-class INTELLIGENT_TIERING \
			--region "${region}" >/dev/null 2>"${logdir}/${region}.copy.err"; then
			if grep -q 'PreconditionFailed' "${logdir}/${region}.copy.err"; then
				echo "${key} moved on the origin after it was read as ${want}" >>"${logdir}/${region}.skipped"
				continue
			fi
			cat "${logdir}/${region}.copy.err" >&2
			return 1
		fi
	done
}

# Copies to the given regions in parallel and sets `failed` to those whose
# copy did not complete: a region counts as failed by its exit status, so one
# whose subshell aborted is failed too. Each failed region's log is printed in
# a group.
copy_regions() {
	local logdir="$1" attempt="$2" region i
	shift 2
	local todo=("$@") pids=()
	for region in "${todo[@]}"; do
		propagate_region "${region}" "${logdir}" >"${logdir}/${region}.${attempt}.log" 2>&1 &
		pids+=($!)
	done
	failed=()
	for i in "${!todo[@]}"; do
		region="${todo[$i]}"
		if ! wait "${pids[$i]}"; then
			echo "::group::Copy log for ${region} (${attempt}, failed)"
			cat "${logdir}/${region}.${attempt}.log"
			echo "::endgroup::"
			failed+=("${region}")
		fi
	done
}

run() {
	local region p
	if [[ "${DRY_RUN:-false}" == "true" ]]; then
		echo "::notice title=Propagate binaries::Dry run - nothing copied"
		for region in "${regions[@]}"; do
			echo "::group::Would copy to download.${region}.surrealdb.com"
			for p in ${dirs[@]+"${dirs[@]}"}; do echo "sync s3://${source_bucket}/${p}"; done
			for p in ${pointers[@]+"${pointers[@]}"}; do echo "copy s3://${source_bucket}/${p%%=*} if it is ${p#*=}, conditional on the ETag read"; done
			echo "::endgroup::"
		done
		return 0
	fi

	logdir="$(mktemp -d)"
	trap 'rm -rf "${logdir:-}"' EXIT

	failed=()
	copy_regions "${logdir}" first "${regions[@]}"
	if ((${#failed[@]} > 0)); then
		echo "::warning::Copy failed for ${failed[*]}; retrying once"
		copy_regions "${logdir}" retry "${failed[@]}"
	fi

	if compgen -G "${logdir}/*.skipped" >/dev/null; then
		sort -u "${logdir}"/*.skipped | while IFS= read -r line; do
			echo "::notice title=Propagate binaries::Left ${line}: the release that moved it propagates it."
		done
	fi

	local total=${#regions[@]}
	local quorum=$((total / 2 + 1))
	local copied=$((total - ${#failed[@]}))
	if ((${#failed[@]} > 0)); then
		# Re-running the job would also re-run every job that depends on it,
		# so the repair is this script, for the failed regions only, from the
		# commit whose copy of it ran: every caller runs GITHUB_SHA's .github
		# tree (checked out under .ci/, or, in ce-release, as the released
		# commit, whose .github is GITHUB_SHA's), and a script from another
		# commit may not take the same inputs.
		local commit ran repair
		commit="${GITHUB_SHA:-$(git -C "${here}" rev-parse HEAD 2>/dev/null || echo unknown)}"
		ran="${here}/propagate-download.sh"
		ran="${ran#"${GITHUB_WORKSPACE:-}/"}"
		# Built from the validated lists, not the raw inputs.
		repair="git checkout ${commit} && REGIONS=\"${failed[*]}\" DIRECTORIES=\"${dirs[*]}\" POINTERS=\"${pointers[*]+${pointers[*]}}\" .github/scripts/propagate-download.sh run"
		echo "::error title=Propagate binaries::Not copied to ${failed[*]} after a retry. Repair with: ${repair}"
		if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
			{
				echo "failed-regions=${failed[*]}"
				echo "repair=${repair}"
			} >>"${GITHUB_OUTPUT}"
		fi
		if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
			{
				echo "### Regions that did not receive this release"
				echo
				for region in "${failed[@]}"; do echo "- \`download.${region}.surrealdb.com\`"; done
				echo
				echo "Re-running this job would also re-run the jobs that depend on it. Instead, in a"
				echo "clone of this repository, run the script from commit \`${commit}\` (this job ran"
				echo "\`${ran}\` from that commit), with AWS credentials that may list and read"
				echo "\`download.surrealdb.com\` and write the regional download buckets (an administrator's"
				echo "session in the account that owns them):"
				echo
				echo '```bash'
				echo "${repair}"
				echo '```'
				echo
				echo "It copies only to those regions, is idempotent, and leaves a pointer that has since"
				echo "moved on to the release that moved it."
			} >>"${GITHUB_STEP_SUMMARY}"
		fi
	fi
	if ((copied < quorum)); then
		echo "::error::Only ${copied}/${total} regions copied, quorum of ${quorum} not met"
		return 1
	fi
	echo "Copied ${copied}/${total} regions"
}

case "${1:-}" in
check) check ;;
run)
	check
	run
	;;
*)
	echo "usage: propagate-download.sh check|run" >&2
	exit 2
	;;
esac
