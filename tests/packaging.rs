//! The `.deb` and the `.rpm` are not named after the crate, and several files have to
//! agree on their name.
//!
//! PGDG's apt repository carries another project, `pgsty/pg_exporter`, as `pg-exporter`.
//! While this project's `.deb` had that name, apt offered the other project's 1.x as an
//! upgrade of this exporter's 0.x and replaced it on `apt upgrade` (issue #60). The
//! packages are named `pg-exporter-rust` since then, conflict with that name, and take
//! over from this project's own packages of 0.25.0 and before.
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
fn the_deb_has_its_own_name_and_takes_over_from_pg_exporter() {
    let metadata = package_metadata();
    let deb = metadata.get("deb").expect("[package.metadata.deb]");

    assert_eq!(deb.get("name"), Some(&Value::from(LINUX_PACKAGE)));
    // Both are needed for a takeover (Debian Policy 7.6.2): `Conflicts` alone leaves the
    // configuration file with the removed package, `Replaces` alone lets both be installed.
    assert_eq!(deb.get("conflicts"), Some(&Value::from(OTHER_PACKAGE)));
    assert_eq!(deb.get("replaces"), Some(&Value::from(OTHER_PACKAGE)));
    assert_eq!(
        deb.get("provides"),
        None,
        "another project's name must not be provided: a dependency on it does not ask for this exporter"
    );
}

#[test]
fn the_rpm_has_its_own_name_and_takes_over_from_pg_exporter() {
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
    // Versions below 1 only: those are this project's, and dnf replaces them. A 1.x of
    // that name would be the other project's and is left alone.
    assert_eq!(
        rpm.pointer("/obsoletes/pg_exporter"),
        Some(&Value::from("< 1"))
    );
    assert_eq!(rpm.get("provides"), None);

    // Without the flag an upgrade writes the example over the edited environment file,
    // DSN included.
    let environment_file = rpm
        .get("assets")
        .and_then(Value::as_array)
        .and_then(|assets| {
            assets.iter().find(|asset| {
                asset.get("dest") == Some(&Value::from("/etc/pg_exporter/pg_exporter.env"))
            })
        })
        .expect("the .rpm installs pg_exporter.env");
    assert_eq!(
        environment_file.get("config"),
        Some(&Value::from("noreplace"))
    );
}

/// The release publishes an immutable set of files and stops when a file is missing or
/// extra, so its list has to name the packages the way Cargo.toml does.
#[test]
fn the_workflows_and_the_docs_use_the_package_name() {
    let release = repository_file(".github/workflows/release.yml");
    assert!(
        release.contains(&format!("linux_package={LINUX_PACKAGE}\n")),
        "release.yml: the expected release files must use {LINUX_PACKAGE}"
    );
    for file in [
        "${linux_package}_${VERSION}-1_amd64.deb",
        "${linux_package}_${VERSION}-1_arm64.deb",
        "${linux_package}-${VERSION}-1.x86_64.rpm",
        "${linux_package}-${VERSION}-1.aarch64.rpm",
    ] {
        assert!(release.contains(file), "release.yml does not expect {file}");
    }

    let action = repository_file(".github/actions/linux-packages/action.yml");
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
