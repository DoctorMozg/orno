//! Recorder writes: slow storage and I/O failures.

use super::*;

async fn recorder_with_hooks(
    path: &Path,
    hooks: TapeIoHooks,
) -> Result<Arc<TapeRecorder>, TapeError> {
    TapeRecorder::create_with_hooks(
        path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_string(),
                blake3: "0".repeat(64),
            }),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        Arc::new(InMemorySink::new()),
        hooks,
    )
    .await
}

fn hold_tape_append_and_sync(
    seen: tokio::sync::mpsc::UnboundedSender<&'static str>,
    await_append: std::sync::mpsc::Receiver<()>,
    await_sync: std::sync::mpsc::Receiver<()>,
) -> TapeIoHooks {
    let await_append = std::sync::Mutex::new(await_append);
    let await_sync = std::sync::Mutex::new(await_sync);
    let count = AtomicUsize::new(0);
    let append_seen = seen.clone();
    TapeIoHooks {
        before_append: Some(Arc::new(move || {
            if count.fetch_add(1, Ordering::SeqCst) == 1 {
                append_seen.send("append").expect("report append");
                await_append
                    .lock()
                    .expect("append gate")
                    .recv_timeout(Duration::from_secs(3))
                    .map_err(std::io::Error::other)?;
            }
            Ok(())
        })),
        before_sync: Some(Arc::new(move || {
            seen.send("sync").expect("report sync");
            await_sync
                .lock()
                .expect("sync gate")
                .recv_timeout(Duration::from_secs(3))
                .map_err(std::io::Error::other)
        })),
        ..TapeIoHooks::default()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn recorder_finish_waits_for_slow_append_and_durable_sync() {
    let dir = tmp();
    let path = dir.path().join("slow-write.ndjson");
    let (seen, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let (release_append, await_append) = std::sync::mpsc::channel();
    let (release_sync, await_sync) = std::sync::mpsc::channel();
    let recorder = recorder_with_hooks(
        &path,
        hold_tape_append_and_sync(seen, await_append, await_sync),
    )
    .await
    .expect("open recorder");
    let recording = tokio::spawn(async move {
        recorder
            .record(Event::McpServerHandshaked {
                run_id: OVERLAP_RUN_ID.to_string(),
                server: "fixture".to_string(),
                tool_count: 0,
            })
            .await;
        recorder.finish().await
    });
    let mut recording = std::pin::pin!(recording);

    for (stage, published_lines, release) in
        [("append", 1, release_append), ("sync", 2, release_sync)]
    {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), entered.recv())
                .await
                .expect("I/O stage entered"),
            Some(stage)
        );
        let mut ticks = tokio::time::interval(Duration::from_millis(10));
        for _ in 0..4 {
            tokio::select! {
                result = &mut recording => panic!("completed while {stage} was held: {result:?}"),
                _ = ticks.tick() => {},
            }
        }
        assert_eq!(entries(&path).len(), published_lines);
        release.send(()).expect("release timely");
    }
    tokio::time::timeout(Duration::from_secs(5), recording)
        .await
        .expect("finish returns")
        .expect("recording task")
        .expect("durable recording");
    ReplayTape::load(&path, OnMiss::Fail).expect("finished file immediately parses");
}

#[rstest::rstest]
#[case::open("open")]
#[case::append("append")]
#[case::sync("sync")]
#[tokio::test]
async fn recorder_reports_the_first_io_failure(#[case] stage: &'static str) {
    let dir = tmp();
    let path = dir.path().join("fault.ndjson");
    let writes = Arc::new(AtomicUsize::new(0));
    let hooks = TapeIoHooks {
        before_open: (stage == "open")
            .then(|| Arc::new(|| Err(std::io::Error::other("open fault"))) as _),
        before_append: Some(Arc::new({
            let writes = writes.clone();
            move || {
                if writes.fetch_add(1, Ordering::SeqCst) == 1 && stage == "append" {
                    return Err(std::io::Error::other("append fault"));
                }
                Ok(())
            }
        })),
        before_sync: Some(Arc::new(|| Err(std::io::Error::other("sync fault")))),
    };

    let opened = recorder_with_hooks(&path, hooks).await;
    let error = if stage == "open" {
        assert!(!path.exists());
        opened.expect_err("injected open failure")
    } else {
        let recorder = opened.expect("header written before append or sync fault");
        for server in ["first", "second"] {
            recorder
                .record(Event::McpServerHandshaked {
                    run_id: OVERLAP_RUN_ID.to_string(),
                    server: server.to_string(),
                    tool_count: 0,
                })
                .await;
        }
        let err = recorder.finish().await.expect_err("terminal I/O failure");
        if stage == "append" {
            assert_eq!(writes.load(Ordering::SeqCst), 2);
            assert_eq!(entries(&path).len(), 1, "later lines never written");
        } else {
            assert_eq!(entries(&path).len(), 3, "sync follows all appends");
        }
        err
    };
    assert!(
        matches!(error, TapeError::Io { ref path, ref source } if path.ends_with("fault.ndjson") && source.to_string().contains(&format!("{stage} fault"))),
        "{error:?}"
    );
}
