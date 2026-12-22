//! Runs the finalizer on a segment a crash left open.

use apache_avro::{Schema, Writer, types::Record};
use std::{
    fs::{self, File},
    path::Path,
    process::{Command, Output},
};

fn repair(root: &Path, spool: Option<&Path>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_finalize_market_data_files"));
    command
        .args(["--apply", "--unfinalized-only", "--root"])
        .arg(root)
        .current_dir(root)
        .env_remove("MARKET_DATA_SEGMENT_SPOOL");
    if let Some(spool) = spool {
        command.env("MARKET_DATA_SEGMENT_SPOOL", spool);
    }
    command.output().unwrap()
}

#[test]
fn a_repaired_segment_is_announced() {
    let root = std::env::temp_dir().join(format!("monte-finalizer-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let open = root.join("100.avro");
    let schema = Schema::parse_str(
        r#"{"type":"record","name":"Row","fields":[{"name":"receivedTimestampNs","type":"long"}]}"#,
    )
    .unwrap();
    let mut writer = Writer::new(&schema, File::create(&open).unwrap());
    let mut row = Record::new(writer.schema()).unwrap();
    row.put("receivedTimestampNs", 200_i64);
    writer.append(row).unwrap();
    writer.flush().unwrap();

    let refused = repair(&root, None);
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success());
    assert!(
        error.contains("MARKET_DATA_SEGMENT_SPOOL is required"),
        "{error}"
    );
    assert!(open.exists());

    let spool = root.join("spool");
    assert!(repair(&root, Some(&spool)).status.success());
    assert!(root.join("100_200.avro").exists());
    assert_eq!(fs::read_dir(&spool).unwrap().count(), 1);
    fs::remove_dir_all(&root).unwrap();
}
