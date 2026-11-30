use std::sync::Arc;

use crate::tests::TestLoadError;
use crate::tests::case::{CaseSet, TestCase};

pub trait RunConfig {
	fn name(&self, case: &CaseImports) -> String;

	/// Whether the rows of a statement nothing orders are graded as a multiset: the run executes
	/// under settings that leave their order unspecified.
	fn unordered_rows(&self) -> bool {
		false
	}
}

#[derive(Debug)]
pub struct CaseImports {
	pub test: Arc<TestCase>,
	pub imports: Vec<Arc<TestCase>>,
	/// Resolved `[test.chain] setup` script, dependencies first. Empty unless
	/// the case declares a chain.
	///
	/// Resolved for every build so a missing path is reported as a load error
	/// whichever runner is in use, but read only by the upgrade runner.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub chain_setup: Vec<Arc<TestCase>>,
	/// Resolved `[test.chain] mutate` script, dependencies first.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub chain_mutate: Vec<Arc<TestCase>>,
	/// Resolved `[[test.repair]] script`s, positionally aligned with the
	/// declarations in `test.repair`.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub repairs: Vec<Vec<Arc<TestCase>>>,
}

impl CaseImports {
	/// Whether a pairwise upgrade hop from a binary at `from` to one at `to` can
	/// run this case: the reader gate `version` against `to`, and the writer
	/// gates `importing-version`, `introduced` and each import's `version`
	/// against `from`, since the imports run on the source.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub fn admits_hop(&self, from: &semver::Version, to: &semver::Version) -> bool {
		let test = &self.test.config.parsed.test;
		if test.version.as_ref().is_some_and(|req| !crate::version::version_matches(req, to)) {
			return false;
		}
		if test.importing_version.as_ref().is_some_and(|req| !req.version_matches(from)) {
			return false;
		}
		// The writing binary has to be able to create the state in the first
		// place.
		if test.introduced.as_ref().is_some_and(|release| !crate::version::at_or_after(from, release))
		{
			return false;
		}
		self.imports.iter().all(|import| {
			import
				.config
				.parsed
				.test
				.version
				.as_ref()
				.is_none_or(|req| crate::version::version_matches(req, from))
		})
	}

	/// The release a chain walk first runs `setup` on: `[test.chain] since`, or
	/// `[test] introduced` when that is not set.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub fn walk_since(&self) -> Option<&semver::Version> {
		let test = &self.test.config.parsed.test;
		test.chain.as_ref().and_then(|chain| chain.since.as_ref()).or(test.introduced.as_ref())
	}

	/// The index in `walk` of the version a chain walk runs `setup` on: the
	/// first one at or after [`Self::walk_since`], or the first of all when
	/// neither is set. `None` when no version in the walk can create the state.
	#[cfg_attr(not(feature = "upgrade"), allow(dead_code))]
	pub fn walk_start(&self, walk: &[semver::Version]) -> Option<usize> {
		match self.walk_since() {
			Some(release) => walk.iter().position(|v| crate::version::at_or_after(v, release)),
			None => Some(0),
		}
	}

	/// Whether this case can run against a datastore at `version` that replays
	/// its imports itself, as the `run` and `bench` commands do. The upgrade
	/// runner applies its own gates per hop instead.
	///
	/// Every version gate is matched with [`crate::version::version_matches`],
	/// as the upgrade runner matches it. Strict semver rejects a prerelease
	/// against any requirement that does not name its own release, so a strict
	/// check would schedule a different set of tests on a nightly or beta than
	/// on the release cut from it, and a test that only fails on the release
	/// would stay hidden until the release branch runs it.
	pub fn runs_on(&self, version: &semver::Version) -> bool {
		let test = &self.test.config.parsed.test;
		if test.version.as_ref().is_some_and(|req| !crate::version::version_matches(req, version)) {
			return false;
		}
		if test.importing_version.as_ref().is_some_and(|req| !req.version_matches(version)) {
			return false;
		}
		// A feature this build cannot create is not testable against it, and the
		// test's fixture would fail to parse or apply.
		if test.introduced.as_ref().is_some_and(|release| !crate::version::at_or_after(version, release))
		{
			return false;
		}
		self.imports.iter().all(|import| {
			let import = &import.config.parsed.test;
			// An import written in a released binary's SurrealQL is replayed only
			// against a spawned release; the current parser does not accept it.
			!import.legacy_syntax
				&& import
					.version
					.as_ref()
					.is_none_or(|req| crate::version::version_matches(req, version))
		})
	}
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct TestRunId(usize);

impl TestRunId {
	#[allow(dead_code)]
	pub fn new(id: usize) -> Self {
		TestRunId(id)
	}

	/// The run's index in the set, unique within one invocation. Remote runs
	/// build each test's namespace name from it.
	#[cfg_attr(not(feature = "remote"), allow(dead_code))]
	pub fn index(self) -> usize {
		self.0
	}
}

/// A single instance of test being run with a given configuration of datastore.
#[derive(Debug)]
pub struct TestRun<T: RunConfig> {
	pub id: TestRunId,
	pub case: Arc<CaseImports>,
	pub config: T,
}

impl<T: RunConfig> TestRun<T> {
	pub fn name(&self) -> String {
		self.config.name(&self.case)
	}
}

type FilterFn<'a> = Box<dyn FnMut(&CaseImports) -> bool + 'a>;
type ExpandFn<'a, T> = Box<dyn FnMut(&CaseImports) -> Vec<T> + 'a>;

pub struct RunSetBuilder<'set, 'error, 'a, T: RunConfig> {
	set: &'set CaseSet,
	errors: &'error mut Vec<TestLoadError>,
	filters: Vec<FilterFn<'a>>,
	expanders: Vec<ExpandFn<'a, T>>,
}

impl<'set, 'error, 'a, T: RunConfig> RunSetBuilder<'set, 'error, 'a, T> {
	pub fn new(set: &'set CaseSet, errors: &'error mut Vec<TestLoadError>) -> Self {
		RunSetBuilder {
			set,
			errors,
			filters: Vec::new(),
			expanders: Vec::new(),
		}
	}

	pub fn with_filter<F>(mut self, filter: F) -> Self
	where
		F: FnMut(&CaseImports) -> bool + 'a,
	{
		self.filters.push(Box::new(filter));
		self
	}

	pub fn with_expander<F>(mut self, expander: F) -> Self
	where
		F: FnMut(&CaseImports) -> Vec<T> + 'a,
	{
		self.expanders.push(Box::new(expander));
		self
	}

	pub fn build(mut self) -> Vec<TestRun<T>> {
		let mut runs = Vec::new();

		for case in self.set.iter() {
			// Resolve imports transitively (imports-of-imports included).
			let Some(imports) = self.set.resolve_imports(
				&case.config.parsed.env.imports,
				case.id,
				&case.origin,
				self.errors,
			) else {
				continue;
			};

			// Chain and repair scripts resolve through the same machinery as
			// `[env] imports`, so they pick up transitive imports and report a
			// missing path as a load error rather than an empty run.
			let mut resolve_one = |path: &str| {
				self.set.resolve_imports(
					std::slice::from_ref(&path.to_owned()),
					case.id,
					&case.origin,
					self.errors,
				)
			};

			let chain = case.config.parsed.test.chain.as_ref();
			let chain_setup = match chain.map(|c| resolve_one(&c.setup)) {
				None => Vec::new(),
				Some(Some(x)) => x,
				Some(None) => continue,
			};
			let chain_mutate = match chain.and_then(|c| c.mutate.as_deref()).map(&mut resolve_one) {
				None => Vec::new(),
				Some(Some(x)) => x,
				Some(None) => continue,
			};

			let mut repairs = Vec::with_capacity(case.config.parsed.test.repair.len());
			let mut repair_failed = false;
			for repair in case.config.parsed.test.repair.iter() {
				match resolve_one(&repair.script) {
					Some(x) => repairs.push(x),
					None => {
						repair_failed = true;
						break;
					}
				}
			}
			if repair_failed {
				continue;
			}

			let case_imports = CaseImports {
				test: case.clone(),
				imports,
				chain_setup,
				chain_mutate,
				repairs,
			};

			if !self.filters.iter_mut().all(|x| x(&case_imports)) {
				continue;
			}

			let case_imports = Arc::new(case_imports);

			for x in self.expanders.iter_mut() {
				for r in x(&case_imports) {
					runs.push(TestRun {
						id: TestRunId(runs.len()),
						case: case_imports.clone(),
						config: r,
					});
				}
			}
		}

		runs
	}
}

#[cfg(test)]
mod gate_tests {
	use std::sync::Arc;

	use semver::Version;

	use super::CaseImports;
	use crate::tests::case::TestCase;

	fn case(id: usize, config: &str) -> Arc<TestCase> {
		TestCase::from_test_source(
			id,
			&format!("case_{id}.surql"),
			&format!("/**\n{config}\n*/\nRETURN 1;\n"),
		)
	}

	fn imports(test: Arc<TestCase>, imports: Vec<Arc<TestCase>>) -> CaseImports {
		CaseImports {
			test,
			imports,
			chain_setup: Vec::new(),
			chain_mutate: Vec::new(),
			repairs: Vec::new(),
		}
	}

	fn only(config: &str) -> CaseImports {
		imports(case(0, config), Vec::new())
	}

	fn v(s: &str) -> Version {
		Version::parse(s).unwrap()
	}

	#[test]
	fn a_nightly_runs_what_its_release_runs() {
		let gated = only("[test]\nversion = \">=3.4.0-a\"");
		assert!(gated.runs_on(&v("4.1.0-nightly")));
		assert!(gated.runs_on(&v("4.1.0")));

		let bounded = only("[test]\nimporting-version = \"<4.0.0-0\"");
		assert!(!bounded.runs_on(&v("4.1.0-nightly")));
		assert!(!bounded.runs_on(&v("4.0.0")));
		assert!(bounded.runs_on(&v("3.3.4")));

		let introduced = only("[test]\nintroduced = \"3.0.0\"");
		assert!(introduced.runs_on(&v("5.0.0-nightly")));
		assert!(introduced.runs_on(&v("5.0.0")));
		assert!(!introduced.runs_on(&v("2.6.0")));
	}

	#[test]
	fn introduced_admits_its_release_and_every_later_one() {
		let at = |release: &str, version: &str| {
			only(&format!("[test]\nintroduced = \"{release}\"")).runs_on(&v(version))
		};
		// A nightly counts as the release it leads to, past every prerelease of it.
		assert!(at("4.1.0", "4.1.0-nightly"));
		assert!(at("4.1.0-rc.1", "4.1.0-nightly"));
		assert!(at("4.1.0", "4.1.0"));
		assert!(!at("4.1.0", "4.0.1"));
		// A published prerelease is compared as itself against its own release's.
		assert!(!at("3.1.0-beta.3", "3.1.0-beta.1"));
		assert!(at("3.1.0-beta.3", "3.1.0-beta.3"));
		assert!(at("3.1.0-beta.3", "3.3.0-beta.3"));
		// A stable release admits its published prereleases, so a beta that cannot
		// create the state fails its import rather than having its hop dropped.
		assert!(at("3.3.0", "3.3.0-beta.3"));
	}

	#[test]
	fn a_requirement_is_not_an_introducing_release() {
		for key in ["introduced", "since"] {
			let table = if key == "since" {
				"[test.chain]\nsetup = \"s.surql\"\nsince"
			} else {
				"[test]\nintroduced"
			};
			let source = format!("/**\n{table} = \">=3.0.0\"\n*/\nRETURN 1;\n");
			assert!(crate::tests::case::CaseConfig::parse(&source).is_err(), "{key}");
		}
	}

	#[test]
	fn a_legacy_syntax_import_is_never_replayed() {
		let legacy = case(1, "[test]\nrun = false\nlegacy-syntax = true");
		let body = case(0, "[test]\nupgrade = true\nimporting-version = \">=3.4.0\"");
		let case = imports(body, vec![legacy]);
		assert!(!case.runs_on(&v("4.1.0-nightly")));
		assert!(!case.runs_on(&v("4.1.0")));
	}

	#[test]
	fn a_hop_gates_the_reader_on_its_target_and_the_writer_on_its_source() {
		let reader = only("[test]\nversion = \">=3.4.0-a\"");
		assert!(reader.admits_hop(&v("3.2.4"), &v("4.1.0-nightly")));
		assert!(!reader.admits_hop(&v("4.1.0-nightly"), &v("3.3.4")));

		let writer = only("[test]\nimporting-version = \"<4.0.0-0\"");
		assert!(writer.admits_hop(&v("3.3.4"), &v("4.0.0")));
		assert!(!writer.admits_hop(&v("4.0.0"), &v("4.1.0-nightly")));

		let introduced = only("[test]\nintroduced = \"3.1.0-beta.3\"");
		assert!(introduced.admits_hop(&v("3.1.0"), &v("3.1.1")));
		assert!(introduced.admits_hop(&v("4.0.0"), &v("4.1.0-nightly")));
		assert!(!introduced.admits_hop(&v("3.0.5"), &v("3.1.0")));

		// An import runs on the source, so its `version` gates the writer.
		let import = case(1, "[test]\nrun = false\nversion = \"<3.3.0\"");
		let body = imports(case(0, "[test]\nupgrade = true"), vec![import]);
		assert!(body.admits_hop(&v("3.2.4"), &v("4.0.0")));
		assert!(!body.admits_hop(&v("3.3.4"), &v("4.0.0")));
	}

	#[test]
	fn a_walk_starts_at_the_first_version_that_can_create_the_state() {
		let walk = [v("3.0.0"), v("3.1.0"), v("3.3.4"), v("4.0.0"), v("4.1.0-nightly")];
		let start = |introduced: Option<&str>, since: Option<&str>| {
			let mut config = String::new();
			if let Some(release) = introduced {
				config.push_str(&format!("[test]\nintroduced = \"{release}\"\n"));
			}
			config.push_str("[test.chain]\nsetup = \"s.surql\"\n");
			if let Some(release) = since {
				config.push_str(&format!("since = \"{release}\"\n"));
			}
			only(&config).walk_start(&walk)
		};

		assert_eq!(start(None, None), Some(0));
		assert_eq!(start(Some("3.1.0-beta.3"), None), Some(1));
		// `since` overrides `introduced` for the walk alone.
		assert_eq!(start(Some("3.0.0"), Some("3.3.0")), Some(2));
		// The nightly at the end of the walk counts as the release it leads to.
		assert_eq!(start(Some("4.1.0"), None), Some(4));
		assert_eq!(start(Some("5.0.0"), None), None);
	}
}
