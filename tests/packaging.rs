//! The `.deb` and the `.rpm` are not named after the crate, and several files have to
//! agree on their name.
//!
//! PGDG's apt repository carries another project, `pgsty/pg_exporter`, as `pg-exporter`.
//! While this project's `.deb` had that name, apt offered the other project's 1.x as an
//! upgrade of this exporter's 0.x and replaced it on `apt upgrade` (issue #60). The
//! packages are named `pg-exporter-rust` since then and conflict with that name. They
//! replace nothing by themselves: the other project used the same names, so a package
//! that took over from this project's 0.x would also remove an unrelated exporter.
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]

use serde_json::Value;
use std::{fs, path::Path, process::Command};

/// The name of the `.deb` and the `.rpm`.
const LINUX_PACKAGE: &str = "pg-exporter-rust";
/// The other project's package, and this project's `.deb` until 0.25.0.
const OTHER_PACKAGE: &str = "pg-exporter";
/// This project's `.rpm` until 0.25.0.
const FORMER_RPM: &str = "pg_exporter";

fn repository_file(path: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// A YAML or shell text without its comment lines: a check that is commented out is
/// not a check, and must not count as one here.
fn without_comments(text: &str) -> String {
    text.lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .flat_map(|line| [line, "\n"])
        .collect()
}

#[test]
fn a_commented_line_does_not_count() {
    let text = "  run: |\n    # echo \"a.deb\"\n    echo \"b.deb\"\n";
    let kept = without_comments(text);
    assert!(!kept.contains("a.deb"));
    assert!(kept.contains("echo \"b.deb\"\n"));
}

/// `[package.metadata]` of the crate, as Cargo reads it.
fn package_metadata() -> Value {
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--no-deps",
            "--format-version",
            "1",
            "--offline",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo metadata runs");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("cargo metadata is JSON");
    metadata
        .pointer("/packages/0/metadata")
        .cloned()
        .expect("the crate has package metadata")
}

#[test]
fn the_deb_has_its_own_name_and_only_conflicts_with_pg_exporter() {
    let metadata = package_metadata();
    let deb = metadata.get("deb").expect("[package.metadata.deb]");

    assert_eq!(deb.get("name"), Some(&Value::from(LINUX_PACKAGE)));
    // Both are needed for a takeover (Debian Policy 7.6.2): `Conflicts` alone leaves the
    // configuration file with the removed package, `Replaces` alone lets both be installed.
    assert_eq!(deb.get("conflicts"), Some(&Value::from(OTHER_PACKAGE)));
    assert_eq!(
        deb.get("replaces"),
        None,
        "the .deb must not take over from a package: it could remove another project's"
    );
    assert_eq!(
        deb.get("provides"),
        None,
        "another project's name must not be provided: a dependency on it does not ask for this exporter"
    );
}

#[test]
fn the_rpm_has_its_own_name_and_only_conflicts_with_pg_exporter() {
    let metadata = package_metadata();
    let rpm = metadata
        .get("generate-rpm")
        .expect("[package.metadata.generate-rpm]");

    assert_eq!(rpm.get("name"), Some(&Value::from(LINUX_PACKAGE)));
    let conflicts = rpm
        .get("conflicts")
        .and_then(Value::as_object)
        .expect("[package.metadata.generate-rpm.conflicts]");
    for name in [OTHER_PACKAGE, FORMER_RPM] {
        assert_eq!(
            conflicts.get(name),
            Some(&Value::from("*")),
            "the .rpm must conflict with every version of {name}"
        );
    }
    // Nothing is replaced automatically: the other project published `pg_exporter`
    // RPMs below 1.0 as well, and RPM cannot tell those from this project's.
    assert_eq!(
        rpm.get("obsoletes"),
        None,
        "the .rpm must not obsolete a package: it could remove another project's"
    );
    assert_eq!(rpm.get("provides"), None);

    // Without the flag an upgrade writes the packaged file over an edited one: the DSN
    // in the environment file, the account in the unit.
    let assets = rpm
        .get("assets")
        .and_then(Value::as_array)
        .expect("[package.metadata.generate-rpm] assets");
    for path in [
        "/etc/pg_exporter/pg_exporter.env",
        "/etc/systemd/system/pg_exporter.service",
    ] {
        let asset = assets
            .iter()
            .find(|asset| asset.get("dest") == Some(&Value::from(path)))
            .unwrap_or_else(|| panic!("the .rpm installs {path}"));
        assert_eq!(
            asset.get("config"),
            Some(&Value::from("noreplace")),
            "{path} must be config(noreplace)"
        );
    }
}

/// The `run:` script of the step called `name` in a workflow, without its indentation.
///
/// The script must be that step's own: its `run:` key sits directly in the step's
/// mapping (not in `env:` or another nested value), and the search ends at the next item
/// of the list of steps, whether it has a name or not.
fn step_script(workflow: &str, name: &str) -> String {
    let indent = |line: &str| line.len() - line.trim_start().len();
    let header = format!("- name: {name}");
    let mut lines = workflow.lines().skip_while(|line| line.trim() != header);
    let step_indent = indent(lines.next().unwrap_or_else(|| panic!("no step {name:?}")));
    let run_indent = loop {
        let line = lines
            .next()
            .unwrap_or_else(|| panic!("the step {name:?} has no run script"));
        assert!(
            line.trim().is_empty() || indent(line) > step_indent,
            "the step {name:?} has no run script"
        );
        // The keys of the step's mapping line up with `name:` after the "- ".
        if line.trim() == "run: |" && indent(line) == step_indent + 2 {
            break indent(line);
        }
    };
    lines
        .take_while(|line| line.trim().is_empty() || indent(line) > run_indent)
        .flat_map(|line| [line.get(run_indent + 2..).unwrap_or(""), "\n"])
        .collect()
}

#[test]
fn a_step_script_is_the_steps_own() {
    let workflow = "\
steps:
  - name: First
    shell: bash
    run: |
      echo first

      echo more
  - if: always()
    run: |
      echo unnamed
  - name: Empty
    shell: bash
  - run: |
      echo not of the step called Empty
  - name: Nested
    env:
      run: |
        echo a value, not the script
    run: |
      echo the script
";
    assert_eq!(step_script(workflow, "First"), "echo first\n\necho more\n");
    assert_eq!(step_script(workflow, "Nested"), "echo the script\n");
    let empty = std::panic::catch_unwind(|| step_script(workflow, "Empty"));
    assert!(
        empty.is_err(),
        "took the script of the next step: {empty:?}"
    );
}

/// The release publishes an immutable set of files and stops when a file is missing or
/// extra, so its list has to name the packages the way they are built.
///
/// This runs the step's own script, not a search of its text: a line that is commented
/// out, echoed elsewhere or misspelled passes a search and fails the release. The names
/// below are written out here, as cargo-deb, cargo-generate-rpm and the archive step
/// make them; the build's own check of them is the linux-packages action.
#[cfg(target_os = "linux")]
#[test]
fn the_release_accepts_exactly_the_files_the_build_makes() {
    const VERSION: &str = "1.2.3";
    let script = step_script(
        &repository_file(".github/workflows/release.yml"),
        "Check the release files",
    );
    let crate_name = env!("CARGO_PKG_NAME");
    let built = [
        format!("{crate_name}-{VERSION}-x86_64-unknown-linux-musl.tar.gz"),
        format!("{crate_name}-{VERSION}-aarch64-unknown-linux-musl.tar.gz"),
        format!("{crate_name}-{VERSION}.crate"),
        format!("{LINUX_PACKAGE}_{VERSION}-1_amd64.deb"),
        format!("{LINUX_PACKAGE}_{VERSION}-1_arm64.deb"),
        format!("{LINUX_PACKAGE}-{VERSION}-1.x86_64.rpm"),
        format!("{LINUX_PACKAGE}-{VERSION}-1.aarch64.rpm"),
    ];
    let accepts = |files: &[&str]| {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let dist = directory.path().join("dist");
        fs::create_dir(&dist).expect("dist is created");
        for file in files {
            fs::write(dist.join(file), "").expect("a release file is written");
        }
        Command::new("bash")
            .args(["-c", &script])
            .current_dir(directory.path())
            .env("PACKAGE", crate_name)
            .env("VERSION", VERSION)
            .output()
            .expect("bash runs the release check")
            .status
            .success()
    };

    let all: Vec<&str> = built.iter().map(String::as_str).collect();
    assert!(
        accepts(&all),
        "the release refuses the files the build makes"
    );
    for missing in &all {
        let rest: Vec<&str> = all.iter().copied().filter(|file| file != missing).collect();
        assert!(!accepts(&rest), "the release goes on without {missing}");
    }
    // Nothing else is published: not the names the packages had until 0.25.0, and not
    // any other file.
    for extra in [
        format!("{OTHER_PACKAGE}_{VERSION}-1_amd64.deb"),
        format!("{FORMER_RPM}-{VERSION}-1.x86_64.rpm"),
        "notes.txt".to_owned(),
    ] {
        let mut more = all.clone();
        more.push(&extra);
        assert!(!accepts(&more), "the release publishes {extra} as well");
    }
}

#[test]
fn the_action_and_the_docs_use_the_package_name() {
    let action = without_comments(&repository_file(
        ".github/actions/linux-packages/action.yml",
    ));
    assert!(
        action.contains(&format!("default: {LINUX_PACKAGE}\n")),
        "the linux-packages action must check for {LINUX_PACKAGE}"
    );

    let releasing = repository_file("RELEASING.md");
    let readme = repository_file("README.md");
    for file in [
        format!("{LINUX_PACKAGE}_X.Y.Z-1_amd64.deb"),
        format!("{LINUX_PACKAGE}-X.Y.Z-1.x86_64.rpm"),
    ] {
        assert!(
            releasing.contains(&file),
            "RELEASING.md does not name {file}"
        );
        assert!(readme.contains(&file), "README.md does not name {file}");
    }
}
