use semver::{Comparator, Op, Prerelease, Version, VersionReq};

/// Check a [`VersionReq`] against a [`Version`] while ignoring the semver
/// "do not match pre-release versions unless explicitly named" rule — except
/// where that rule is the point.
///
/// Standard semver matches `>=3.0.1` against `3.0.5` (true) but rejects
/// `3.1.0-beta.1`, because a prerelease only satisfies a requirement when some
/// comparator names that same `major.minor.patch` *and* carries a prerelease of
/// its own. The rule exists so a `cargo` dependency on `>=3.0.1` cannot
/// silently pull in `4.0.0-rc1`. Upgrade tests want the opposite: a test gated
/// `importing-version = ">=3.0.1"` to skip 3.0.0 should run on every later
/// release, prerelease tags included. So a version that fails as-is is retried
/// with its prerelease identifier stripped.
///
/// The retry is withheld in exactly one case: when a prerelease comparator
/// names this version's own `major.minor.patch`. There the prerelease
/// identifier is the thing being compared, and stripping it would promote
/// `3.1.0-beta.1` to `3.1.0` and let it satisfy `>=3.1.0-beta.3`. Withholding
/// it more broadly — for any requirement that mentions a prerelease anywhere —
/// silently drops coverage: `3.3.0-beta.3` is unambiguously later than
/// `3.1.0-beta.3`, and a test gated on the latter must still run when the
/// former is the source.
///
/// A development build is matched as the release it leads to, with no
/// exception: `4.1.0-nightly` is the line toward 4.1.0 and carries every
/// prerelease of it cut so far, so it satisfies `>=4.1.0-rc.1` and fails
/// `<4.1.0-rc.1`, where comparing the tags themselves (`nightly` sorts before
/// `rc`) would answer the opposite.
pub fn version_matches(req: &VersionReq, version: &Version) -> bool {
	if is_development(version) {
		return req.matches(&release_of(version));
	}
	if req.matches(version) {
		return true;
	}
	if version.pre.is_empty() {
		return false;
	}
	let anchored_to_this_release = req.comparators.iter().any(|c| {
		!c.pre.is_empty()
			&& c.major == version.major
			&& c.minor == Some(version.minor)
			&& c.patch == Some(version.patch)
	});
	if anchored_to_this_release {
		return false;
	}
	req.matches(&release_of(version))
}

/// The prerelease tag of the workspace version between releases.
const DEVELOPMENT: &str = "nightly";

/// Whether `version` is a development build, the line toward a release, rather
/// than a prerelease published from it.
fn is_development(version: &Version) -> bool {
	version.pre.as_str() == DEVELOPMENT
}

/// The release `version` leads to: `version` without its prerelease tag.
fn release_of(version: &Version) -> Version {
	let mut release = version.clone();
	release.pre = Prerelease::EMPTY;
	release
}

/// Whether `version` is `release` or a later one: what a field naming the
/// release something first appeared in, such as `[test] introduced`, admits.
///
/// Matched with [`version_matches`] against `>=release`, so a development
/// build counts as the release it leads to: `4.1.0-nightly` is at or after
/// `4.1.0`, and after `4.1.0-rc.1`. A `release` that names a prerelease is
/// compared exactly against the published prereleases of the same release, so
/// `3.1.0-beta.1` is before `3.1.0-beta.3`.
///
/// A `release` that names a stable version also admits that version's
/// published prereleases: `3.3.0-beta.3` is at or after `3.3.0`. This leans
/// toward running a hop. A beta that cannot create the state fails its import,
/// which is loud and is fixed by naming the first prerelease that can, such as
/// `3.3.0-beta.5`; excluding the betas instead would drop their hops without a
/// sound.
pub fn at_or_after(version: &Version, release: &Version) -> bool {
	version_matches(&since(release), version)
}

/// `release` as the requirement `>=release`.
pub fn since(release: &Version) -> VersionReq {
	VersionReq {
		comparators: vec![Comparator {
			op: Op::GreaterEq,
			major: release.major,
			minor: Some(release.minor),
			patch: Some(release.patch),
			pre: release.pre.clone(),
		}],
	}
}
