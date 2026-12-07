//! The bump and release workflow must agree on which notes belong to a version.
use anyhow::{Result, ensure};
use std::{fs, path::Path, process::Command};

#[test]
fn preserve_pending_notes_across_a_bump() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let changelog = directory.path().join("CHANGELOG.md");
    let helper = Path::new(env!("CARGO_MANIFEST_DIR")).join(".github/scripts/changelog.sh");
    let run = |op: &str| {
        Command::new("bash")
            .arg(&helper)
            .args([op, "1.0.1"])
            .current_dir(directory.path())
            .output()
    };
    for heading in [
        "## Unreleased",
        "## Unreleased  ",
        "## [Unreleased]",
        "## [Unreleased]\t",
    ] {
        fs::write(
            &changelog,
            format!("# Changelog\n\n{heading}\n\n- Pending notes.\n\n## [1.0.0]\n\n- Previous.\n"),
        )?;
        ensure!(run("release")?.status.success());
        let notes = run("notes")?;
        ensure!(notes.status.success());
        assert_eq!(
            String::from_utf8(notes.stdout)?.trim_end(),
            "- Pending notes.",
            "{heading:?}"
        );
    }
    let misplaced = "## [1.0.0]\n\n- Previous.\n\n## [Unreleased]  \n\n- Pending notes.\n";
    fs::write(&changelog, misplaced)?;
    ensure!(!run("release")?.status.success());
    assert_eq!(fs::read_to_string(changelog)?, misplaced);
    Ok(())
}
