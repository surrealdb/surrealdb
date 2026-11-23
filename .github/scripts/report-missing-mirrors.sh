#!/usr/bin/env bash
# Opens an issue, or comments on the open one, for a release that did not reach
# every regional download bucket, so a region left behind is tracked where it
# is seen, not only in a run's annotations. Run after propagate-download.sh
# when it reports failed regions; a run that copied everywhere calls nothing.
#
# The issue is titled "Download mirrors missing <release>" and carries the
# `download-mirrors` label, which the script creates or updates first; when that
# fails it warns and carries on, since the label may already exist (and if it
# does not, opening the labelled issue fails as a warning below). When an
# open issue with that label and exactly that title exists, the report is a
# comment on it; otherwise a new issue is opened. The open issues are listed by
# label, not found through search, so an issue opened moments earlier (a quick
# re-run) is already in the list. The report names the release, the regions,
# the run and the repair command.
#
# Reporting never decides the outcome of the propagation it reports on: a `gh`
# call that fails (an outage, a rate limit) is a ::warning:: and a line in the
# step summary, and the script exits 0. When the open issues cannot be listed,
# no issue is opened, since one with the same title may already be open.
#
# Environment:
#   RELEASE         what was propagated, e.g. `v3.1.2`, `nightly`, `surreal-ext v1.0.0`
#   FAILED_REGIONS  space-separated regions still failing after the retry
#   REPAIR          the command that copies to them (from propagate-download.sh)
#   RUN_URL         the run that failed to copy
#   GH_TOKEN        a token that may read and write issues; GH_REPO names the
#                   repository when the working directory is not its checkout
#
# Exit status: 0, including when reporting failed; 2 when an input is missing.
set -euo pipefail

for var in RELEASE FAILED_REGIONS REPAIR RUN_URL; do
	if [[ -z "${!var:-}" ]]; then
		echo "::warning title=Report regions missing the release::${var} must be set; no issue was opened."
		exit 2
	fi
done

title="Download mirrors missing ${RELEASE}"
label="download-mirrors"
body="$(mktemp)"
err="$(mktemp)"
trap 'rm -f "${body}" "${err}"' EXIT

# not_reported <what failed>: the warning and summary line for a report that
# could not be made, then a successful exit.
not_reported() {
	local message
	message="Could not $1 for \"${title}\": $(tr '\n' ' ' <"${err}")"
	echo "::warning title=Report regions missing the release::${message}"
	if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
		{
			echo
			echo "**The issue for these regions was not opened or updated.** ${message}"
			echo "Open it by hand from the regions and the repair command above."
		} >>"${GITHUB_STEP_SUMMARY}"
	fi
	exit 0
}

{
	echo "${RELEASE} did not reach these regional download buckets after a retry:"
	echo
	for region in ${FAILED_REGIONS}; do echo "- \`download.${region}.surrealdb.com\`"; done
	echo
	echo "Run: ${RUN_URL}"
	echo
	echo "Repair, in a clone of this repository, with AWS credentials that may list and read"
	echo "\`download.surrealdb.com\` and write the regional download buckets (an administrator's"
	echo "session in the account that owns them):"
	echo
	echo '```bash'
	echo "${REPAIR}"
	echo '```'
	echo
	echo "It copies only to those regions, is idempotent, and leaves a pointer that has since"
	echo "moved on to the release that moved it. Close this issue once they hold the release."
} >"${body}"

# The label narrows the list; the exact title decides.
if ! gh label create "${label}" --force --color b60205 \
	--description "A release missing from regional download buckets" 2>"${err}"; then
	echo "::warning title=Report regions missing the release::Could not create or update the ${label} label: $(tr '\n' ' ' <"${err}")"
fi
if ! listed="$(gh issue list --state open --label "${label}" --limit 100 \
	--json number,title --template '{{range .}}{{.number}}{{"\t"}}{{.title}}{{"\n"}}{{end}}' 2>"${err}")"; then
	not_reported "list the open issues"
fi
existing=""
while IFS=$'\t' read -r number found; do
	if [[ "${found}" == "${title}" ]]; then
		existing="${number}"
		break
	fi
done <<<"${listed}"

if [[ -n "${existing}" ]]; then
	gh issue comment "${existing}" --body-file "${body}" 2>"${err}" || not_reported "comment on #${existing}"
	echo "Commented on #${existing}: ${title}"
else
	gh issue create --title "${title}" --label "${label}" --body-file "${body}" 2>"${err}" || not_reported "open an issue"
	echo "Opened: ${title}"
fi
