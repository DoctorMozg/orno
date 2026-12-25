//! The byte cap of the queue.

use super::*;

/// How many 49-byte lines (50 bytes counted) a stalled writer's queue takes under `cap` before latching.
fn lines_accepted_before_the_latch(cap: usize) -> usize {
    within(
        Duration::from_secs(2),
        "enqueue on a stalled writer",
        move || {
            let (writer, _release) = stuck();
            let out = SdkOut::new(writer, cap).expect("start the writer");
            let mut accepted = 0;
            while accepted < 10 {
                out.enqueue(vec![b'x'; 49]);
                if out.is_broken() {
                    return accepted;
                }
                accepted += 1;
            }
            panic!("cap {cap} never latched broken");
        },
    )
}

#[test]
fn a_queue_filled_exactly_to_the_cap_is_healthy_and_one_byte_over_latches() {
    assert_eq!(
        lines_accepted_before_the_latch(250),
        5,
        "250 bytes fit a 250-byte cap"
    );
    assert_eq!(
        lines_accepted_before_the_latch(249),
        4,
        "250 bytes cross a 249-byte cap"
    );
}

// Pins the documented 64 MiB and 5 s so a change to either is a deliberate test edit.
#[test]
fn production_cap_and_grace_match_the_documented_values() {
    assert_eq!(SDK_OUT_MAX_QUEUED_BYTES, 64 * 1024 * 1024);
    assert_eq!(STDOUT_DRAIN_GRACE, Duration::from_secs(5));
}

#[tokio::test]
async fn a_stalled_host_never_blocks_enqueue_and_the_cap_latches_broken() {
    // Each 49-byte line counts 50 bytes with its newline: five fit under 260, the sixth crosses it.
    const CAP: usize = 260;
    let line = vec![b'x'; 49];
    let (writer, _release) = stuck();
    let out = SdkOut::new(writer, CAP).expect("start the writer");

    let producer = out.clone();
    within(
        Duration::from_secs(2),
        "enqueue on a stalled writer",
        move || {
            for i in 0..5 {
                producer.enqueue(line.clone());
                assert!(!producer.is_broken(), "latched after only {} lines", i + 1);
            }
            producer.enqueue(line.clone());
            assert!(
                producer.is_broken(),
                "the line crossing the cap must latch broken"
            );
            for _ in 0..100 {
                producer.enqueue(line.clone());
            }
        },
    );
    tokio::time::timeout(Duration::from_secs(1), out.broken())
        .await
        .expect("broken() must resolve once the cap latched");

    // The latch was set before shutdown, so it wins even though the writer is still stuck.
    assert_eq!(
        shutdown_within(&out, Duration::from_millis(200)),
        Drain::Broken
    );
}
