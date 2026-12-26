//! The source that was read, its digest and its debug output.

use super::*;

#[test]
fn blake3_matches_exact_raw_bytes_including_non_ascii_and_crlf() {
    let dir = TempDir::new().expect("tempdir");
    let raw = "export function plan() {\r\n  return { greeting: \"café 🚀\" };\r\n}\r\n".as_bytes();
    let expected = blake3::hash(raw).to_hex().to_string();
    assert_eq!(expected.len(), 64);
    assert!(
        expected
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "expected lowercase hex BLAKE3 digest: {expected}"
    );

    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, raw).expect("write raw bytes");

    let entry = ScriptEntry::read(&path).expect("read entry");
    assert_eq!(entry.blake3(), expected);

    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("load entry");
    assert_eq!(vm.entry_blake3(), expected);
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "greeting": "café 🚀" })
    );

    let direct_vm = ScriptVm::load(&path, &ScriptLimits::default()).expect("load directly");
    assert_eq!(direct_vm.entry_blake3(), expected);
}

#[test]
fn load_entry_evaluates_pre_read_bytes_after_disk_overwrite() {
    let dir = TempDir::new().expect("tempdir");
    let original = b"export function plan() { return { version: \"original\" }; }\n";
    let expected = blake3::hash(original).to_hex().to_string();
    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, original).expect("write original");

    let entry = ScriptEntry::read(&path).expect("read original entry");
    assert_eq!(entry.blake3(), expected);

    std::fs::write(
        &path,
        b"export function plan() { return { version: \"OVERWRITTEN_ON_DISK\" }; }\n",
    )
    .expect("overwrite on disk");

    let vm = ScriptVm::load_entry(entry, &ScriptLimits::default()).expect("load pre-read entry");
    assert_eq!(vm.entry_blake3(), expected);
    assert_eq!(
        vm.plan(BTreeMap::new()).expect("plans"),
        json!({ "version": "original" })
    );
}

#[test]
fn debug_output_leaves_the_source_out() {
    let dir = TempDir::new().expect("tempdir");
    let source = b"export function plan() { return { note: \"private note\" }; }\n";
    write_bytes(dir.path(), "pipeline.js", source);
    let entry = ScriptEntry::read(&dir.path().join("pipeline.js")).expect("read valid entry");
    let debug_text = format!("{entry:?}");
    assert!(debug_text.starts_with("ScriptEntry"), "{debug_text}");
    assert!(debug_text.contains(entry.blake3()), "{debug_text}");
    let length = format!("source_len: {}", source.len());
    assert!(debug_text.contains(&length), "{debug_text}");
    assert!(!debug_text.contains("private note"), "{debug_text}");
}
