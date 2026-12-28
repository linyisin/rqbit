// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-27: end-to-end test for the
// session's wasted_bytes counter (qBittorrent's "session waste"). Licensed under Apache-2.0 like
// the rest of rqbit.

use std::{io::Write, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use super::e2e_fast_extension::{leecher, poll, seeder};

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_pieces_are_wasted() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), failed_pieces())
        .await
        .context("test timed out")?
}

async fn failed_pieces() -> anyhow::Result<()> {
    super::test_util::setup_test_logging();
    let seeder = seeder().await?;
    // The seeder checked its file; now corrupt it, so it sends pieces that fail the hash check.
    let file = seeder.handle.output_folder().join("data.bin");
    let mut f = std::fs::OpenOptions::new().write(true).open(&file)?;
    f.write_all(&vec![0xAA; 64 * 1024])?;
    f.sync_all()?;
    drop(f);

    let (session, _handle, _dir) = leecher(&seeder, None).await?;
    assert_eq!(session.stats_snapshot().counters.wasted_bytes, 0);
    poll(
        "a failed piece counted as waste",
        Duration::from_secs(30),
        || (session.stats_snapshot().counters.wasted_bytes >= 16 * 1024).then_some(()),
    )
    .await?;
    session.stop().await;
    seeder.session.stop().await;
    Ok(())
}
