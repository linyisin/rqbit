// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-30: a block that trickles in is
// read in larger parts (Pace). 2026-12-31: read_message_or_chunk() reads chunks into the buffers they
// are kept in.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    io::IoSliceMut,
    time::{Duration, Instant},
};

use crate::{Error, Result};
use crate::{
    peer_connection::with_timeout, piece_writer::Chunk, type_aliases::BoxAsyncReadVectored,
    vectored_traits::AsyncReadVectoredExt,
};
use futures::TryFutureExt;
use librqbit_core::constants::CHUNK_SIZE;
use peer_binary_protocol::{Handshake, Message, MessageDeserializeError};
use tokio::io::AsyncReadExt;

// This should be greater than MAX_MSG_LEN
const BUFLEN: usize = 0x8000; // 32kb

/// qbt-rs: where a message has its type, and the type of blocks ("piece").
const MSGID_OFFSET: usize = 4;
const MSGID_PIECE: u8 = 7;
/// ... and what comes before its data: length, type, piece index, begin.
const CHUNK_HEADER: usize = 13;

/// qbt-rs: how much of what follows a chunk is read together with it.
const AFTER_CHUNK: usize = 512;

/// qbt-rs: see `ReadBuf::read_message_or_chunk`.
pub enum Received<'a> {
    Message(Message<'a>),
    Chunk(Chunk),
}

/// qbt-rs: reads in larger parts when a lot of data comes in small ones. A fast, but not local peer's
/// packets arrive one by one; waking up for each of them took most of the CPU time of a download.
///
/// Only for the data of blocks: nobody waits for the first half of one.
#[derive(Default)]
struct Pace {
    last_read: Option<Instant>,
    /// Small reads in a row.
    small_reads: usize,
}

impl Pace {
    /// Reads of less than this at shorter intervals than `PAUSE` are small ones.
    const SMALL: usize = 8 * 1024;
    const PAUSE: Duration = Duration::from_millis(1);
    /// More than arrives during a pause, at up to 1 Gbit/s.
    const LOW_WATER: usize = 256 * 1024;
    /// One or two happen at any speed: what is left of a block after a full buffer.
    const IN_A_ROW: usize = 4;

    fn on_read(&mut self, size: usize, now: Instant) {
        let is_soon = self
            .last_read
            .is_some_and(|last| now.saturating_duration_since(last) < Self::PAUSE);
        self.last_read = Some(now);
        self.small_reads = if is_soon && size < Self::SMALL {
            self.small_reads + 1
        } else {
            0
        };
    }

    /// Whether to pause before the next read.
    fn is_trickling(&self) -> bool {
        self.small_reads >= Self::IN_A_ROW
    }
}

/// A ringbuffer for reading bittorrent messages from socket.
/// Messages may thus span 2 slices (notably, Piece message and UtMetadata messages), which is reflected in their contents.
pub struct ReadBuf {
    buf: Box<[u8; BUFLEN]>,
    start: usize,
    len: usize,
    pace: Pace,
}

/// Advance by N bytes. A macro so that existing field-level
/// borrows are understood by the borrow checker.
macro_rules! advance {
    ($self:expr, $len:expr) => {
        $self.len = $self.len.saturating_sub($len);
        $self.start = ($self.start + $len) % BUFLEN;
    };
}

/// Convert readbuf into 2 slices. A macro so that field-level
/// borrows are understood by the borrow checker.
macro_rules! as_slices {
    ($self:expr) => {{
        let (first, second) = $self.as_slice_ranges();
        (&$self.buf[first], &$self.buf[second])
    }};
}

impl ReadBuf {
    pub fn new() -> Self {
        Self {
            buf: Box::new([0u8; BUFLEN]),
            start: 0,
            len: 0,
            pace: Pace::default(),
        }
    }

    /// qbt-rs: what is in the buffer starts with a part of a block.
    fn starts_with_block(&self) -> bool {
        self.len > MSGID_OFFSET && self.buf[(self.start + MSGID_OFFSET) % BUFLEN] == MSGID_PIECE
    }

    // Read the BT handshake.
    // This MUST be run as the first operation on the buffer.
    //
    // The 68-byte handshake may arrive split across several reads (e.g. when the
    // peer, or a proxy in between, writes it in more than one chunk), so keep
    // reading until it is complete. The timeout covers the whole handshake.
    pub async fn read_handshake(
        &mut self,
        conn: &mut BoxAsyncReadVectored,
        timeout: Duration,
    ) -> Result<Handshake> {
        self.start = 0;
        self.len = 0;
        with_timeout("reading", timeout, async {
            loop {
                let n = conn
                    .read(&mut self.buf[self.len..])
                    .await
                    .map_err(Error::ReadHandshake)?;
                if n == 0 {
                    return Err(Error::PeerDisconnectedReadingHandshake);
                }
                self.len += n;
                match Handshake::deserialize(&self.buf[..self.len]) {
                    Ok((h, size)) => {
                        self.advance(size);
                        return Ok(h);
                    }
                    Err(MessageDeserializeError::NotEnoughData(..)) => continue,
                    Err(e) => return Err(Error::DeserializeHandshake(e)),
                }
            }
        })
        .await
    }

    fn is_contiguous(&self) -> bool {
        self.start + self.len == (self.start + self.len) % BUFLEN
    }

    // In rare cases, we might need to make the buffer contiguous, as the message
    // parsing code won't work with a split ringbuffer. Only "bitfield" and "extended" messages
    // need contiguous buffers.
    // "Bitfield" however is always sent early, so in practice it won't ever happen. For "extended"
    // in practice, it would rarely happen with UtMetadata::Data messages if the split happens to land
    // in the middle of bencoded data (as we only can deserialize bencode from a single slice).
    fn make_contiguous(&mut self) -> Result<()> {
        if self.is_contiguous() {
            #[allow(clippy::cast_possible_truncation)]
            return Err(Error::BugReadBufMakeContiguous {
                start: self.start as u16,
                len: self.len as u16,
            });
        }

        // This should be so rare that it's not worth writing complex in-place code.
        // See the source in VecDequeue::make_contiguous to see how involved it would be
        // otherwise.
        let mut new = [0u8; BUFLEN];
        let (first, second) = as_slices!(self);
        new[..first.len()].copy_from_slice(first);
        new[first.len()..first.len() + second.len()].copy_from_slice(second);
        *self.buf = new;
        self.start = 0;
        Ok(())
    }

    /// Convert into 2 slices (as ranges).
    fn as_slice_ranges(&self) -> (std::ops::Range<usize>, std::ops::Range<usize>) {
        // These .min() calls are for asm to be branchless and the code panicless.
        let len = self.len.min(BUFLEN);
        let start = self.start.min(BUFLEN);

        let first_len = len.min(BUFLEN - start);
        let first = start..start + first_len;
        let second = 0..len.saturating_sub(first_len);
        (first, second)
    }

    fn advance(&mut self, len: usize) {
        advance!(self, len);
    }

    fn is_full(&self) -> bool {
        self.len == BUFLEN
    }

    /// Get a part of the buffer for reading into.
    fn unfilled_ioslices(&mut self) -> [IoSliceMut<'_>; 2] {
        let write_start = (self.start.saturating_add(self.len)) % BUFLEN;
        let available_len = BUFLEN.saturating_sub(self.len);
        let first_len = (BUFLEN.saturating_sub(write_start)).min(available_len);
        let second_len = available_len.saturating_sub(first_len);

        let (second, first) = self.buf.split_at_mut(write_start);

        let first_len = first_len.min(first.len());
        let second_len = second_len.min(second.len());
        [
            IoSliceMut::new(&mut first[..first_len]),
            IoSliceMut::new(&mut second[..second_len]),
        ]
    }

    #[cfg(test)]
    pub async fn read_message(
        &mut self,
        conn: &mut BoxAsyncReadVectored,
        timeout: Duration,
    ) -> Result<Message<'_>> {
        match self
            .read_message_or_chunk(conn, timeout, |_, _, _| None)
            .await?
        {
            Received::Message(message) => Ok(message),
            Received::Chunk(_) => unreachable!(),
        }
    }

    /// qbt-rs: the piece index, the begin and the length of the chunk that is arriving, if its header
    /// is there.
    fn chunk_header(&self) -> Option<(u32, u32, u32)> {
        if self.len < CHUNK_HEADER || !self.starts_with_block() {
            return None;
        }
        let number = |at: usize| {
            u32::from_be_bytes(std::array::from_fn(|i| {
                self.buf[(self.start + at + i) % BUFLEN]
            }))
        };
        let length = number(0).checked_sub(9)?;
        (1..=CHUNK_SIZE)
            .contains(&length)
            .then(|| (number(5), number(9), length))
    }

    /// qbt-rs: reads the rest of the chunk at the start of the buffer.
    async fn read_chunk(
        &mut self,
        conn: &mut BoxAsyncReadVectored,
        timeout: Duration,
        mut chunk: Chunk,
    ) -> Result<Chunk> {
        self.advance(CHUNK_HEADER);
        let data = chunk.data_mut();
        let (first, second) = as_slices!(self);
        let mut filled = first.len() + second.len();
        data[..first.len()].copy_from_slice(first);
        data[first.len()..filled].copy_from_slice(second);
        self.start = 0;
        self.len = 0;
        while filled < data.len() {
            self.pause_if_trickling(conn).await;
            let left = data.len() - filled;
            let mut slices = [
                IoSliceMut::new(&mut data[filled..]),
                IoSliceMut::new(&mut self.buf[..AFTER_CHUNK]),
            ];
            let read = conn.read_vectored(&mut slices).map_err(Error::Write);
            let size = with_timeout("reading", timeout, read).await?;
            if size == 0 {
                return Err(Error::PeerDisconnected);
            }
            self.pace.on_read(size, Instant::now());
            filled += size.min(left);
            self.len = size.saturating_sub(left);
        }
        Ok(chunk)
    }

    async fn pause_if_trickling(&self, conn: &mut BoxAsyncReadVectored) {
        if self.pace.is_trickling() {
            conn.set_low_water(Pace::LOW_WATER);
            tokio::time::sleep(Pace::PAUSE).await;
            conn.set_low_water(1);
        }
    }

    /// Read a message into the buffer, try to deserialize it and call the callback on it.
    ///
    /// qbt-rs: when a chunk (Message::Piece) is arriving, `chunk_to_receive` is called with its piece
    /// index, begin and length. If it returns a buffer, the data is read into that, without going
    /// through this one.
    pub async fn read_message_or_chunk(
        &mut self,
        conn: &mut BoxAsyncReadVectored,
        timeout: Duration,
        chunk_to_receive: impl Fn(u32, u32, u32) -> Option<Chunk>,
    ) -> Result<Received<'_>> {
        loop {
            let err = {
                // A workaround for borrow-checker not understanding early returns.
                //
                // A stacked reborrow of self. After this block we either return from
                // the function, or the block returns an owned error.
                //
                // Safety: there's nothing inherently unsafe here, this is just a
                // borrow checker workaround. However to ensure we respect aliasing
                // rules (&mut references are exclusive), there's a miri test below.
                //
                // In this case, 2 &mut references DO exist lexically, but in reality the
                // latter one is a reborrow that ends with the block.
                //
                // Run with `cargo +nightly miri test -p librqbit --features miri test_read_buf_miri -- --nocapture --ignore`
                let this = unsafe { &mut *(self as *mut Self) };
                let (first, second) = as_slices!(this);
                match Message::deserialize(first, second) {
                    Ok((msg, size)) => {
                        advance!(this, size);
                        return Ok(Received::Message(msg));
                    }
                    Err(e) => e,
                }
            };

            match err {
                MessageDeserializeError::NotEnoughData(mut need_additional_bytes, ..) => {
                    if let Some((index, begin, length)) = self.chunk_header()
                        && let Some(chunk) = chunk_to_receive(index, begin, length)
                    {
                        let chunk = self.read_chunk(conn, timeout, chunk).await?;
                        return Ok(Received::Chunk(chunk));
                    }
                    while need_additional_bytes > 0 {
                        if self.is_full() {
                            return Err(Error::ReadBufFull {
                                #[allow(clippy::cast_possible_truncation)]
                                need_additional_bytes: need_additional_bytes as u16,
                            });
                        }
                        if self.starts_with_block() {
                            self.pause_if_trickling(conn).await;
                        }
                        let size = with_timeout(
                            "reading",
                            timeout,
                            conn.read_vectored(&mut self.unfilled_ioslices())
                                .map_err(Error::Write),
                        )
                        .await?;
                        if size == 0 {
                            return Err(Error::PeerDisconnected);
                        }
                        self.len += size;
                        self.pace.on_read(size, Instant::now());
                        need_additional_bytes = need_additional_bytes.saturating_sub(size)
                    }
                }
                MessageDeserializeError::NeedContiguous => {
                    self.make_contiguous()?;
                    continue;
                }
                e => return Err(Error::Deserialize(e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::{constants::CHUNK_SIZE, lengths::Lengths};
    use peer_binary_protocol::{
        Handshake, MAX_MSG_LEN, Message, Piece,
        extended::{
            ExtendedMessage, PeerExtendedMessageIds,
            ut_metadata::{UtMetadata, UtMetadataData},
        },
    };
    use std::{
        net::Ipv4Addr,
        task::Poll,
        time::{Duration, Instant},
    };
    use tokio::io::{AsyncRead, AsyncWriteExt};

    use crate::{
        piece_writer::Chunk, tests::test_util::setup_test_logging,
        type_aliases::BoxAsyncReadVectored, vectored_traits::AsyncReadVectored,
    };

    use super::{BUFLEN, Pace, ReadBuf, Received};

    #[test]
    fn test_pauses_only_if_a_lot_comes_in_small_parts() {
        let trickling = |reads: &[(u64, usize)]| {
            let mut now = Instant::now();
            let mut pace = Pace::default();
            for (after_us, size) in reads {
                now += Duration::from_micros(*after_us);
                pace.on_read(*size, now);
            }
            pace.is_trickling()
        };
        assert!(trickling(&[(20, 1448); 5]));
        assert!(!trickling(&[(20, 1448); 4]));
        assert!(!trickling(&[(2000, 1448); 50]), "slow peer");
        assert!(!trickling(&[(20, 16384); 50]), "large parts");
        assert!(!trickling(&[(20, 16384), (20, 13), (20, 16384), (20, 13)]));
        // It starts over after the pause.
        assert!(!trickling(&[
            (20, 1448),
            (20, 1448),
            (20, 1448),
            (20, 1448),
            (1500, 32768)
        ]));
    }

    /// Sends 20 chunks and other messages in parts of `part` bytes. Every chunk that `is_wanted` is
    /// received into its own buffer; all messages arrive in order, and with the right data.
    async fn check_chunks(part: usize, is_wanted: impl Fn(u32) -> bool) {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let lengths = Lengths::new(1 << 24, 1 << 20).unwrap();
        let piece = lengths.validate_piece_index(3).unwrap();
        let chunks: Vec<_> = lengths.iter_chunk_infos(piece).take(20).collect();
        let data = |chunk: u32| -> Vec<u8> {
            (0..CHUNK_SIZE)
                .map(|i| ((i + chunk * 7) % 251) as u8)
                .collect()
        };
        let mut sent = Vec::new();
        let mut buf = vec![0u8; MAX_MSG_LEN];
        for chunk in &chunks {
            let data = data(chunk.chunk_index);
            for message in [
                Message::Have(chunk.chunk_index),
                Message::Piece(Piece::from_data(3, chunk.offset, &data)),
                Message::KeepAlive,
            ] {
                let len = message.serialize(&mut buf, &Default::default).unwrap();
                sent.extend_from_slice(&buf[..len]);
            }
        }
        tokio::spawn(async move {
            let mut w = tokio::net::TcpStream::connect(addr).await.unwrap();
            w.set_nodelay(true).unwrap();
            for part in sent.chunks(part) {
                w.write_all(part).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        let mut conn: BoxAsyncReadVectored =
            Box::new(listener.accept().await.unwrap().0.into_split().0);
        let mut buf = ReadBuf::new();
        for chunk in &chunks {
            let (mut seen_have, mut seen_chunk) = (false, false);
            loop {
                let received = buf
                    .read_message_or_chunk(
                        &mut conn,
                        Duration::from_secs(5),
                        |piece, begin, len| {
                            assert_eq!((piece, begin, len), (3, chunk.offset, chunk.size));
                            is_wanted(chunk.chunk_index)
                                .then(|| Chunk::new(*chunk))
                                .flatten()
                        },
                    )
                    .await;
                match received.unwrap() {
                    Received::Message(Message::Have(i)) => {
                        assert_eq!((i, seen_chunk), (chunk.chunk_index, false));
                        seen_have = true;
                    }
                    Received::Message(Message::Piece(piece)) => {
                        assert_eq!((piece.index, piece.begin), (3, chunk.offset));
                        let (first, second) = piece.data();
                        assert!([first, second].concat() == data(chunk.chunk_index));
                        seen_chunk = true;
                    }
                    Received::Chunk(mut received) => {
                        assert!(is_wanted(chunk.chunk_index));
                        assert_eq!(received.info, *chunk);
                        assert!(received.data_mut() == data(chunk.chunk_index));
                        seen_chunk = true;
                    }
                    Received::Message(Message::KeepAlive) => break,
                    Received::Message(other) => panic!("{other:?}"),
                }
            }
            assert!(seen_have && seen_chunk);
        }
    }

    #[tokio::test]
    async fn test_chunks_arrive_in_any_parts() {
        for part in [700, 1448, 5000, 16 * 1024, 40_000, usize::MAX] {
            check_chunks(part, |_| true).await;
            check_chunks(part, |_| false).await;
            check_chunks(part, |i| i % 3 == 0).await;
        }
    }

    #[test]
    fn test_ringbuf_ranges() {
        let mut b = ReadBuf::new();
        assert_eq!(b.as_slice_ranges(), (0..0, 0..0));

        b.start = 10;
        b.len = 10;
        assert_eq!(b.as_slice_ranges(), (10..20, 0..0));

        b.start = BUFLEN - 100;
        b.len = 100;
        assert_eq!(b.as_slice_ranges(), (BUFLEN - 100..BUFLEN, 0..0));

        b.start = BUFLEN - 100;
        b.len = 120;
        assert_eq!(b.as_slice_ranges(), (BUFLEN - 100..BUFLEN, 0..20));

        b.start = BUFLEN - 100;
        b.len = BUFLEN;
        assert_eq!(b.as_slice_ranges(), (BUFLEN - 100..BUFLEN, 0..BUFLEN - 100));
    }

    #[test]
    fn test_ringbuf_advance() {
        let mut b = ReadBuf::new();

        b.start = 10;
        b.len = 10;
        assert_eq!(b.as_slice_ranges(), (10..20, 0..0));
        b.advance(5);
        assert_eq!(b.as_slice_ranges(), (15..20, 0..0));

        b.start = BUFLEN - 5;
        b.len = 10;
        assert_eq!(b.as_slice_ranges(), (BUFLEN - 5..BUFLEN, 0..5));
        b.advance(5);
        assert_eq!(b.as_slice_ranges(), (0..5, 0..0));
    }

    #[test]
    fn test_ringbuf_make_contiguous() {
        let mut b = ReadBuf::new();
        assert!(b.is_contiguous());
        assert!(b.make_contiguous().is_err());

        fn fill(buf: &mut [u8], value: u8) {
            for b in buf.iter_mut() {
                *b = value;
            }
        }

        fill(&mut b.buf[BUFLEN - 100..], 42);
        fill(&mut b.buf[..200], 43);
        b.start = BUFLEN - 100;
        b.len = 300;
        assert!(!b.is_contiguous());
        assert!(b.make_contiguous().is_ok());
        assert_eq!(b.len, 300);
        assert_eq!(b.start, 0);
        assert_eq!(&b.buf[..100], &[42u8; 100]);
        assert_eq!(&b.buf[100..300], &[43u8; 200]);
        assert_eq!(&b.buf[300..], &[0u8; BUFLEN - 300]);
    }

    #[test]
    fn test_unfilled_ioslices() {
        ReadBuf::new();

        fn offset(buf: &ReadBuf, s: *const u8, len: usize) -> std::ops::Range<usize> {
            if len == 0 {
                return 0..0;
            }
            let offset = unsafe { s.byte_offset_from(buf.buf.as_ptr()) } as usize;
            offset..offset + len
        }

        fn offsets(
            buf: &ReadBuf,
            ioslices: [(*const u8, usize); 2],
        ) -> [std::ops::Range<usize>; 2] {
            [
                offset(buf, ioslices[0].0, ioslices[0].1),
                offset(buf, ioslices[1].0, ioslices[1].1),
            ]
        }

        #[track_caller]
        fn assert_one(start: usize, len: usize, ranges: [std::ops::Range<usize>; 2]) {
            let mut b = ReadBuf::new();
            b.start = start;
            b.len = len;
            let [f, s] = b.unfilled_ioslices();
            let slices = [(f.as_ptr(), f.len()), (s.as_ptr(), s.len())];
            assert_eq!(offsets(&b, slices), ranges)
        }

        // full
        assert_one(0, BUFLEN, [0..0, 0..0]);
        assert_one(100, BUFLEN, [0..0, 0..0]);
        assert_one(BUFLEN, BUFLEN, [0..0, 0..0]);

        // start=0
        assert_one(0, 100, [100..BUFLEN, 0..0]);
        assert_one(0, BUFLEN - 100, [BUFLEN - 100..BUFLEN, 0..0]);
        assert_one(0, BUFLEN - 1, [BUFLEN - 1..BUFLEN, 0..0]);

        // start=N
        assert_one(100, 100, [200..BUFLEN, 0..100]);
        assert_one(100, BUFLEN - 100, [0..100, 0..0]);
        assert_one(100, BUFLEN - 101, [BUFLEN - 1..BUFLEN, 0..100]);

        // start=BUFLEN-1
        assert_one(BUFLEN - 1, 100, [99..BUFLEN - 1, 0..0]);
    }

    fn test_handshake() -> Vec<u8> {
        let mut hs = Vec::new();
        hs.push(19u8);
        hs.extend_from_slice(b"BitTorrent protocol");
        hs.extend_from_slice(&[0u8; 8]);
        hs.extend_from_slice(&[0xaa; 20]); // info hash
        hs.extend_from_slice(&[0xbb; 20]); // peer id
        hs
    }

    async fn read_handshake_written_as(chunks: Vec<Vec<u8>>) -> crate::Result<Handshake> {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let writer = async move {
            let mut w = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
                .await
                .unwrap();
            w.set_nodelay(true).unwrap();
            for c in chunks {
                w.write_all(&c).await.unwrap();
                w.flush().await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // Keep the connection open until the reader is done.
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        let reader = async {
            let reader = listener.accept().await.unwrap().0.into_split().0;
            let mut reader: BoxAsyncReadVectored = Box::new(reader);
            let mut rb = ReadBuf::new();
            rb.read_handshake(&mut reader, Duration::from_secs(5)).await
        };
        let (h, ()) = tokio::join!(reader, writer);
        h
    }

    #[tokio::test]
    async fn handshake_split_across_reads_is_reassembled() {
        setup_test_logging();
        let hs = test_handshake();
        // Split in the middle of the info hash, and byte by byte for the first few.
        let mut chunks: Vec<Vec<u8>> = hs[..3].iter().map(|b| vec![*b]).collect();
        chunks.push(hs[3..40].to_vec());
        chunks.push(hs[40..].to_vec());
        let h = read_handshake_written_as(chunks).await.unwrap();
        assert_eq!(h.info_hash.0, [0xaa; 20]);
        assert_eq!(h.peer_id.0, [0xbb; 20]);
    }

    #[tokio::test]
    async fn handshake_cut_short_is_an_error() {
        setup_test_logging();
        let hs = test_handshake();
        let err = read_handshake_written_as(vec![hs[..40].to_vec()])
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::PeerDisconnectedReadingHandshake),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn can_read_long_metainfo_correctly() {
        setup_test_logging();
        let reader = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = reader.local_addr().unwrap().port();
        let mut writer = tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .unwrap()
            .into_split()
            .1;

        const ITERATIONS: u32 = 4096;

        let reader = async {
            let reader = reader.accept().await.unwrap().0.into_split().0;
            let mut reader: BoxAsyncReadVectored = Box::new(reader);
            let mut rb = ReadBuf::new();

            for piece in 0..ITERATIONS {
                let msg = rb
                    .read_message(&mut reader, Duration::from_millis(1000))
                    .await
                    .unwrap();
                let utdata = match msg {
                    Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(utdata))) => {
                        utdata
                    }
                    other => panic!("expected utdata, got {other:?}"),
                };
                assert_eq!(utdata.len(), CHUNK_SIZE as usize);
                assert_eq!(utdata.piece(), piece);
                #[allow(clippy::cast_possible_truncation)]
                let expected_byte = { piece as u8 };
                let all_good = utdata
                    .as_double_buf()
                    .get()
                    .into_iter()
                    .flatten()
                    .all(|b| *b == expected_byte);
                if !all_good {
                    panic!("broken data");
                }
            }
        };

        let pext = PeerExtendedMessageIds::my();
        let writer = async {
            let mut sbuf = [0u8; MAX_MSG_LEN];
            let mut pbuf = [0u8; CHUNK_SIZE as usize];
            for piece in 0..ITERATIONS {
                #[allow(clippy::cast_possible_truncation)]
                for b in pbuf.iter_mut() {
                    *b = piece as u8;
                }
                let len = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(
                    UtMetadataData::from_bytes(piece, CHUNK_SIZE * ITERATIONS, pbuf[..].into()),
                )))
                .serialize(&mut sbuf, &|| pext)
                .unwrap();
                writer.write_all(&sbuf[..len]).await.unwrap();
            }
        };

        tokio::join!(reader, writer);
    }

    /// A test to prove that unsafe usage in read_buf is not UB.
    #[test]
    #[ignore = "run with --features=miri only, doesn't work with tokio"]
    fn test_read_buf_miri() {
        struct BufWrap(std::vec::IntoIter<u8>);
        impl AsyncRead for BufWrap {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                unimplemented!("don't need this")
            }
        }

        impl AsyncReadVectored for BufWrap {
            fn poll_read_vectored(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                vec: &mut [std::io::IoSliceMut<'_>],
            ) -> Poll<std::io::Result<usize>> {
                // Yield one byte at a time to ensure that all code paths are executed
                // (both NotEnoughData and Ok).
                let this = self.get_mut();
                let byte = match this.0.next() {
                    Some(byte) => byte,
                    None => return Poll::Ready(Ok(0)),
                };
                let target = vec.iter_mut().find(|s| !s.is_empty()).unwrap();
                target[0] = byte;
                Poll::Ready(Ok(1))
            }
        }

        let mut rb = ReadBuf::new();
        rb.start = BUFLEN - 15;

        let mut src = {
            let mut buf = vec![0u8; 64];
            let piece = Message::Piece(Piece::from_data(42, 43, b"hello"));
            let len = piece.serialize(&mut buf, &|| Default::default()).unwrap();
            buf.truncate(len);
            Box::new(BufWrap(buf.into_iter())) as BoxAsyncReadVectored
        };

        pollster::block_on(async {
            let msg = rb.read_message(&mut src, Duration::ZERO).await.unwrap();
            match msg {
                Message::Piece(p) => {
                    assert_eq!(p.index, 42);
                    assert_eq!(p.begin, 43);
                    assert_eq!(p.data(), (b"he".as_slice(), b"llo".as_slice()));
                }
                _ => unreachable!(),
            }
            assert!(matches!(
                rb.read_message(&mut src, Duration::ZERO)
                    .await
                    .expect_err("expected error"),
                crate::Error::PeerDisconnected,
            ));
        })
    }
}
