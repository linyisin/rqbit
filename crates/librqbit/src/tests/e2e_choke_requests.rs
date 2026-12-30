// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-28: a peer without the Fast
// extension that chokes and unchokes us gets new requests (upstream issue #797). Licensed under
// Apache-2.0 like the rest of rqbit.

use std::time::{Duration, Instant};

use super::fake_peer::{
    ClientOpts, FakePeer, PIECES, Recv, SeederOpts, Wire, peer_id, run, start_client, start_seeder,
};

async fn requests_within(peer: &mut FakePeer, within: Duration) -> Vec<(u32, u32, u32)> {
    let deadline = Instant::now() + within;
    let mut requests = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match peer.recv(left).await {
            Recv::Msg(Wire::Request(piece, begin, len)) => requests.push((piece, begin, len)),
            Recv::Msg(_) => {}
            Recv::Timeout => return requests,
            Recv::Closed => panic!("the client closed the connection"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_requests_are_sent_again_after_choke_and_unchoke() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;

        // No Fast extension bit in the handshake: a choke discards the requests (BEP 3).
        let mut peer =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0002-")).await?;
        let all = u8::MAX << (8 - PIECES);
        peer.bitfield(&[all]).await?;
        peer.unchoke().await?;

        let first = requests_within(&mut peer, Duration::from_secs(2)).await;
        assert!(
            !first.is_empty(),
            "the client asks for blocks once unchoked"
        );

        // Choke, drop every request, but one block was already on its way.
        peer.send(0, &[]).await?;
        let (piece, begin, len) = first[0];
        peer.piece(piece, begin, seed.block(piece, begin, len))
            .await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        peer.unchoke().await?;

        let again = requests_within(&mut peer, Duration::from_secs(3)).await;
        assert!(
            !again.is_empty(),
            "after the unchoke the client must ask again, not wait for the discarded requests"
        );

        // Serve everything from now on: the download completes.
        for (piece, begin, len) in again {
            peer.piece(piece, begin, seed.block(piece, begin, len))
                .await?;
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        while !client.handle.stats().finished {
            let left = deadline.saturating_duration_since(Instant::now());
            anyhow::ensure!(!left.is_zero(), "the download never finished");
            match peer.recv(left.min(Duration::from_millis(200))).await {
                Recv::Msg(Wire::Request(piece, begin, len)) => {
                    peer.piece(piece, begin, seed.block(piece, begin, len))
                        .await?;
                }
                Recv::Msg(_) | Recv::Timeout => {}
                // Done: neither side is interested any more, so the client hangs up.
                Recv::Closed => break,
            }
        }
        anyhow::ensure!(
            client.handle.stats().finished,
            "the client hung up before finishing"
        );
        Ok(())
    })
    .await
}

// The client used to disconnect from peers that sent nothing for 10 s, and so never got unchoked by
// peers that take longer (libtorrent moves an unchoke slot every 15 s).
#[tokio::test(flavor = "multi_thread")]
async fn test_waits_for_a_silent_peer_to_unchoke() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;
        let mut peer =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0003-")).await?;
        peer.bitfield(&[u8::MAX << (8 - PIECES)]).await?;
        assert_eq!(
            requests_within(&mut peer, Duration::from_secs(12)).await,
            [],
            "choked"
        );
        peer.unchoke().await?;
        assert!(
            !requests_within(&mut peer, Duration::from_secs(2))
                .await
                .is_empty()
        );
        client.session.stop().await;
        seed.session.stop().await;
        Ok(())
    })
    .await
}
