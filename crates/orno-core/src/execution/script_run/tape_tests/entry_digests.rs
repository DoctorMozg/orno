//! The script digests in a recording header.

use super::*;

#[test]
fn tape_entry_digests_enforce_the_regular_file_size_limit() {
    let dir = tmp();
    let source = dir.path().join("pipeline.js");
    let tape = dir.path().join("run.ndjson");
    let loaded = b"export function run() { return 'loaded'; }";
    std::fs::write(&source, loaded).expect("write regular entry");
    let expected = blake3::hash(loaded).to_hex().to_string();
    assert_eq!(digest_of(&source).expect("regular digest"), expected);
    assert_eq!(
        ScriptRef::for_recording(&source, &tape)
            .expect("regular script reference")
            .blake3,
        expected
    );

    std::fs::File::create(&source)
        .expect("open oversized regular entry")
        .set_len(4 * 1024 * 1024 + 1)
        .expect("set entry size");
    for result in [
        digest_of(&source).map(|_| ()),
        ScriptRef::for_recording(&source, &tape).map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(TapeError::Io { ref source, .. }) if source.kind() == std::io::ErrorKind::InvalidData),
            "{result:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn tape_entry_digests_refuse_a_writerless_fifo_within_a_deadline() {
    let dir = tmp();
    let source = dir.path().join("pipeline.js");
    let tape = dir.path().join("run.ndjson");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&source)
            .status()
            .expect("create FIFO")
            .success()
    );
    let readers = [
        std::thread::spawn({
            let source = source.clone();
            move || digest_of(&source).map(|_| ())
        }),
        std::thread::spawn({
            let source = source.clone();
            move || ScriptRef::for_recording(&source, &tape).map(|_| ())
        }),
    ];
    for reader in readers {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !reader.is_finished() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        if !reader.is_finished() {
            // Release any blocked baseline readers so the failed test can exit.
            drop(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&source)
                    .expect("release FIFO readers"),
            );
            panic!("entry digest blocked on a writerless FIFO");
        }
        let result = reader.join().expect("digest thread");
        assert!(
            matches!(result, Err(TapeError::Io { ref source, .. }) if source.kind() == std::io::ErrorKind::InvalidInput),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn recording_header_uses_the_loaded_entry_after_disk_replacement() {
    let fixture = script(&spec_json(&budget(1, 10)), "return 'loaded entry';");
    let entry = fixture.dir.path().join("pipeline.js");
    let path = fixture.dir.path().join("run.ndjson");
    let original = std::fs::read(&entry).expect("original entry bytes");
    let replacement = b"export function run() { return 'replacement'; }";
    std::fs::write(&entry, replacement).expect("replace evaluated entry");

    let script = ScriptRef::for_recording_with_digest(&entry, &path, fixture.vm.entry_blake3())
        .expect("recording script reference");
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: None,
        script: Some(script),
        run_id: OVERLAP_RUN_ID.to_string(),
        clock_ms: OVERLAP_CLOCK_MS,
        env: BTreeMap::new(),
        policy_digest: None,
        refused: None,
    };
    let recorder = TapeRecorder::create(&path, header, Arc::new(InMemorySink::new()))
        .await
        .expect("create tape");
    recorder.finish().await.expect("finish recording");
    let replay = ReplayTape::load(&path, OnMiss::Fail).expect("read finished recording");
    assert_eq!(
        replay
            .header()
            .script
            .as_ref()
            .expect("cli recording")
            .blake3,
        blake3::hash(&original).to_hex().as_str()
    );
    assert_ne!(
        replay
            .header()
            .script
            .as_ref()
            .expect("cli recording")
            .blake3,
        blake3::hash(replacement).to_hex().as_str()
    );
}
