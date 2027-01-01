// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2027-01-01: the contents are checked too, and a lost
// probe has to be sent again unchanged. Licensed under Apache-2.0 like the rest of librqbit-utp; this
// notice satisfies section 4(b).
use std::{collections::BTreeMap, time::Duration};

use tokio::io::AsyncWriteExt;

use crate::{
    SocketOpts,
    constants::{IPV4_HEADER, UDP_HEADER, UTP_HEADER},
    message::UtpMessage,
    raw::{Type::*, UtpHeader},
    stream_dispatch::tests::make_test_vsock,
    test_util::setup_test_logging,
    traits::UtpEnvironment,
};

/// Contents where a missing or repeated part can't go unnoticed.
fn stream(len: usize) -> Vec<u8> {
    (0..len as u32)
        .flat_map(|i| i.to_be_bytes())
        .take(len)
        .collect()
}

/// What the remote reads: the packets in order, no matter which copy of each one arrives.
fn check_contents(sent: &[UtpMessage]) {
    let mut packets = BTreeMap::new();
    for m in sent {
        let first = packets
            .entry(*m.header.seq_nr)
            .or_insert_with(|| m.payload().to_vec());
        assert_eq!(first, m.payload(), "packet {} changed", m.header.seq_nr);
    }
    let received: Vec<u8> = packets.into_values().flatten().collect();
    assert!(received == stream(received.len()), "the stream got damaged");
}

/// Sequence numbers and the MTU that each packet needs.
fn sizes(sent: &[UtpMessage]) -> Vec<(u16, u16)> {
    let headers = (IPV4_HEADER + UTP_HEADER + UDP_HEADER) as usize;
    sent.iter()
        .map(|m| (*m.header.seq_nr, (m.payload().len() + headers) as u16))
        .collect()
}

const fn calc_payload_size(mtu: u16) -> usize {
    (mtu - IPV4_HEADER - UTP_HEADER - UDP_HEADER) as usize
}

#[tokio::test]
async fn test_mtu_probing() {
    setup_test_logging();

    // Let's pretend the actual MTU is 1280. By probing through binary search, ensure it gets found quickly.
    let mut t = make_test_vsock(
        SocketOpts {
            link_mtu: Some(non_zero_const!(1500)),
            mtu_probe_max_retransmissions: Some(0),
            vsock_tx_bufsize_bytes_initial: Some(non_zero_const!(1024 * 1024)), // so that we can write the initial large payload without blocking
            disable_nagle: true,
            ..Default::default()
        },
        false,
    );
    let (_r, mut w) = t.stream.take().unwrap().split();

    t.vsock.segment_sizes.search_from_the_start();

    // Force congestion controller to have a very high window so that it doesn't interfere.
    t.vsock
        .congestion_controller
        .on_recovered(1024 * 1024, 100 * 1024 * 1024);

    #[derive(Debug)]
    enum TestCommand {
        ExpectSend(Vec<(u16, u16)>),
        Ack(u16),
        WaitForRto,
    }

    use TestCommand::*;

    const RWND: u32 = calc_payload_size(1280) as u32 * 6 - 1;

    // The data below assumes we send 3 packets with minimum segment size before sending an MTU probe.
    t.vsock
        .segment_sizes
        .set_probe_expiry_cooldown_max_packets(3);

    let commands = [
        ExpectSend(vec![
            (101, 576),
            (102, 1039), // (1500 + 576) / 2 + 1: first probe, successful
        ]),
        Ack(102),
        ExpectSend(vec![
            (103, 1039),
            (104, 1039),
            (105, 1039),
            (106, 1270), // (1500 + 1039) / 2 + 1: second probe, successful
        ]),
        Ack(106),
        ExpectSend(vec![
            (107, 1270),
            (108, 1270),
            (109, 1270),
            (110, 1386), // (1500 + 1270) / 2 + 1: third probe, unsuccessful
        ]),
        Ack(109),
        WaitForRto,
        ExpectSend(vec![
            (110, 1386), // the same bytes again, now as a normal packet
            (111, 1270),
            (112, 1270),
            (113, 1270),
            (114, 1328), // 4th probe, unsuccessful
        ]),
        Ack(113),
        WaitForRto,
        ExpectSend(vec![
            (114, 1328),
            (115, 1270),
            (116, 1270),
            (117, 1270),
            (118, 1299), // 5th probe, unsuccessful
        ]),
        Ack(117),
        WaitForRto,
        ExpectSend(vec![
            (118, 1299),
            (119, 1270),
            (120, 1270),
            (121, 1270),
            (122, 1285), // 6th probe, unsuccessful
        ]),
        Ack(121),
        WaitForRto,
        ExpectSend(vec![
            (122, 1285),
            (123, 1270),
            (124, 1270),
            (125, 1270),
            (126, 1278), // 7th probe, successful
        ]),
        // The ones sent in fragments (110, 114, ...) don't count as proof that their size fits.
        Ack(126),
        ExpectSend(vec![(127, 1278), (128, 1278), (129, 1278), (130, 1282)]), // 8th, unsuccessful
        Ack(129),
        WaitForRto,
        ExpectSend(vec![
            (130, 1282),
            (131, 1278),
            (132, 1278),
            (133, 1278),
            (134, 1280), // 9th probe, successful
        ]),
        Ack(134),
        ExpectSend(vec![(135, 1280), (136, 1280), (137, 1280), (138, 1281)]), // 10th, unsuccessful
        Ack(137),
        WaitForRto,
        // At this point final MTU was found, and we don't need to be limited by probes, but rather by other factors.
        // In this test's case we'll get limited by remote window.
        ExpectSend(vec![
            (138, 1281),
            (139, 1280),
            (140, 1280),
            (141, 1280),
            (142, 1280),
        ]),
    ];

    w.write_all(&stream(200000)).await.unwrap();

    let mut all = Vec::new();
    for command in commands {
        match command {
            ExpectSend(sent) => {
                t.poll_once_assert_pending().await;
                let messages = t.take_sent();
                assert_eq!(sizes(&messages), sent);
                all.extend(messages);
            }
            Ack(seq_nr) => {
                t.env.increment_now(Duration::from_secs(1));
                t.send_msg(
                    UtpHeader {
                        htype: ST_STATE,
                        seq_nr: 1.into(),
                        ack_nr: seq_nr.into(),
                        wnd_size: RWND,
                        ..Default::default()
                    },
                    "",
                );
            }
            WaitForRto => {
                t.poll_once_assert_pending().await;
                t.assert_sent_empty();
                t.env.increment_now(t.vsock.rtte.retransmission_timeout());
            }
        }
    }
    check_contents(&all);
}

#[tokio::test]
async fn probe_retry_if_emsgsize() {
    setup_test_logging();
    let mut t = make_test_vsock(
        SocketOpts {
            disable_nagle: true,
            ..Default::default()
        },
        false,
    );

    const FAKE_MTU: usize = 1000;

    // Anything above this will trigger emsgsize, and we should retry immediately.
    t.transport
        .set_max_payload_len((FAKE_MTU as u16 - IPV4_HEADER - UDP_HEADER) as usize);
    t.vsock
        .segment_sizes
        .set_probe_expiry_cooldown_max_packets(2);

    t.vsock.segment_sizes.search_from_the_start();

    // Force congestion controller to have a very high window so that it doesn't interfere.
    t.vsock
        .congestion_controller
        .on_recovered(1024 * 1024, 100 * 1024 * 1024);

    let (_r, mut w) = t.stream.take().unwrap().split();
    w.write_all(&stream(30000)).await.unwrap();

    #[derive(Debug)]
    enum TestCommand {
        ExpectSend(Vec<(u16, u16)>),
        Ack(u16),
    }

    use TestCommand::*;

    let commands = [
        ExpectSend(vec![
            (101, 576),
            (102, 1039), // (1500 + 576) / 2 + 1: first probe, unsuccessful. Will retry immediately.
            (102, 808),  // 2nd probe, successful
        ]),
        Ack(102),
        ExpectSend(vec![
            (103, 808), // cooldown
            (104, 808), // cooldown
            (105, 924), // 3rd probe, successful
        ]),
        Ack(105),
        ExpectSend(vec![
            (106, 924), // cooldown
            (107, 924), // cooldown
            (108, 982), // 4th probe, successful
        ]),
        Ack(108),
        ExpectSend(vec![
            (109, 982),  // cooldown
            (110, 982),  // cooldown
            (111, 1011), // 5th probe, unsuccessful
            (111, 997),  // 6th probe, successful
        ]),
        Ack(111),
        ExpectSend(vec![
            (112, 997),  // cooldown
            (113, 997),  // cooldown
            (114, 1004), // unsuccessful
            (114, 1001), // unsuccessful
            (114, 999),  // successful
        ]),
        Ack(114),
        ExpectSend(vec![
            (115, 999),  // cooldown
            (116, 999),  // cooldown
            (117, 1000), // successful
        ]),
        Ack(117),
        ExpectSend(vec![
            (118, 1000),
            (119, 1000),
            (120, 1000),
            (121, 1000),
            (122, 999), // limited by RWND (see below)
        ]),
    ];

    let mut all = Vec::new();
    for command in commands {
        match command {
            ExpectSend(sent) => {
                t.poll_once_assert_pending().await;
                let messages = t.take_sent();
                assert_eq!(sizes(&messages), sent);
                all.extend(messages);
            }
            Ack(seq_nr) => {
                t.env.increment_now(Duration::from_secs(1));
                t.send_msg(
                    UtpHeader {
                        htype: ST_STATE,
                        seq_nr: 1.into(),
                        wnd_size: (calc_payload_size(1000) * 5) as u32 - 1,
                        ack_nr: seq_nr.into(),
                        ..Default::default()
                    },
                    "",
                );
            }
        }
    }
    // Those that the system refused never left, so another one could take their number.
    let max = calc_payload_size(FAKE_MTU as u16);
    all.retain(|m| m.payload().len() <= max);
    check_contents(&all);
}

/// The system only learns from the first copy of a probe (ICMP "fragmentation needed") that it doesn't
/// fit, and refuses the second one.
#[tokio::test]
async fn probe_refused_when_sent_again() {
    setup_test_logging();
    let opts = SocketOpts {
        disable_nagle: true,
        ..Default::default()
    };
    let mut t = make_test_vsock(opts, false);
    t.vsock.segment_sizes.search_from_the_start();
    t.vsock
        .congestion_controller
        .on_recovered(1024 * 1024, 100 * 1024 * 1024);
    let (_r, mut w) = t.stream.take().unwrap().split();
    w.write_all(&stream(3000)).await.unwrap();
    let ack = |seq_nr: u16| UtpHeader {
        htype: ST_STATE,
        seq_nr: 1.into(),
        ack_nr: seq_nr.into(),
        wnd_size: 1024 * 1024,
        ..Default::default()
    };
    t.poll_once_assert_pending().await;
    let mut all = t.take_sent();
    assert_eq!(sizes(&all), [(101, 576), (102, 1039)]);
    t.send_msg(ack(101), "");
    t.poll_once_assert_pending().await;

    t.transport
        .set_max_probe_len(1000 - (IPV4_HEADER + UDP_HEADER) as usize);
    t.env.increment_now(t.vsock.rtte.retransmission_timeout());
    t.poll_once_assert_pending().await;
    let sent = t.take_sent();
    assert_eq!(sizes(&sent)[0], (102, 1039), "the same bytes, in fragments");
    all.extend(sent);
    t.send_msg(ack(102), "");
    t.poll_once_assert_pending().await;
    let sent = t.take_sent();
    assert!(sizes(&sent).iter().all(|(_, mtu)| *mtu <= 1000), "{sent:?}");
    all.extend(sent);
    check_contents(&all);
}

/// Most paths carry 1500 bytes: one probe is enough. Otherwise the search starts below it.
#[tokio::test]
async fn first_probe_has_the_size_of_the_link() {
    setup_test_logging();
    for works in [true, false] {
        let opts = SocketOpts {
            disable_nagle: true,
            mtu_probe_max_retransmissions: Some(0),
            ..Default::default()
        };
        let mut t = make_test_vsock(opts, false);
        t.vsock
            .congestion_controller
            .on_recovered(1024 * 1024, 100 * 1024 * 1024);
        let (_r, mut w) = t.stream.take().unwrap().split();
        w.write_all(&stream(20000)).await.unwrap();
        t.poll_once_assert_pending().await;
        let mut all = t.take_sent();
        assert_eq!(sizes(&all), [(101, 576), (102, 1500)]);
        let ack = UtpHeader {
            htype: ST_STATE,
            seq_nr: 1.into(),
            ack_nr: if works { 102 } else { 101 }.into(),
            wnd_size: 1024 * 1024,
            ..Default::default()
        };
        t.send_msg(ack, "");
        t.poll_once_assert_pending().await;
        if !works {
            t.env.increment_now(t.vsock.rtte.retransmission_timeout());
            t.poll_once_assert_pending().await;
        }
        let sent = t.take_sent();
        let mut next = sizes(&sent).into_iter();
        if works {
            assert!(next.take(8).all(|(_, mtu)| mtu == 1500));
        } else {
            assert_eq!(next.next(), Some((102, 1500)), "the same bytes again");
            assert_eq!(next.map(|(_, mtu)| mtu).max(), Some(1038));
        }
        all.extend(sent);
        check_contents(&all);
    }
}

/// After a timeout the window is smaller than a probe of the full size. Nothing else is in flight, so
/// waiting for the window to open would take forever.
#[tokio::test]
async fn lost_probe_is_sent_even_if_the_window_is_smaller() {
    setup_test_logging();
    let opts = SocketOpts {
        remote_inactivity_timeout: Some(Duration::from_secs(600)),
        ..Default::default()
    };
    let mut t = make_test_vsock(opts, false);
    let (_r, mut w) = t.stream.take().unwrap().split();
    w.write_all(&stream(20000)).await.unwrap();
    let ack = |seq_nr: u16| UtpHeader {
        htype: ST_STATE,
        seq_nr: 1.into(),
        ack_nr: seq_nr.into(),
        wnd_size: 1024 * 1024,
        ..Default::default()
    };
    t.poll_once_assert_pending().await;
    assert_eq!(sizes(&t.take_sent()), [(101, 576)]);
    t.send_msg(ack(101), "");
    t.poll_once_assert_pending().await;
    assert_eq!(sizes(&t.take_sent()), [(102, 1500)]);
    let now = t.env.now();
    t.vsock.congestion_controller.on_retransmission_timeout(now);
    assert!(t.vsock.congestion_controller.window() < calc_payload_size(1500));
    for _ in 0..3 {
        t.env.increment_now(t.vsock.rtte.retransmission_timeout());
        t.poll_once_assert_pending().await;
        assert_eq!(sizes(&t.take_sent()), [(102, 1500)]);
    }
    t.send_msg(ack(102), "");
    t.poll_once_assert_pending().await;
    assert!(!t.take_sent().is_empty());
}
