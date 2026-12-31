// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-18:
//   - outgoing connections: encrypted (MSE/PE) handshake per ConnectionOptions::encryption.
//   - 2026-11-22: PeerConnectionHandler::on_encrypted() reports the MSE/PE result.
//   - 2026-11-21: WriterRequest::Hashes, the answer to a BitTorrent v2 hash request (BEP 52).
//   - 2026-11-22: an empty client name leaves "v" out of the extended handshake (anonymous mode).
//   - 2026-11-22: the Fast extension (BEP 6): when both sides support it, the first message is a
//     bitfield, "have all" or "have none" (serialize_bitfield_message_to_buf gets `fast`).
//   - 2026-12-29: PeerConnectionHandler::start_upload() (blocks the peer cancelled aren't sent).
//   - 2026-12-29: messages that are waiting to be sent go out in one write (MAX_WRITE); a write
//     times out when nothing was sent for that long, not when all of it takes longer.
//   - 2026-12-31: chunks are received into their own buffers (chunk_to_receive()).
//   - 2026-12-29: "have" messages are collected for up to 100 ms (HAVE_DELAY).
//   - 2026-12-29: PeerConnectionHandler::silence_timeout(); a keep-alive every 60 s, not 120.
//   - 2026-12-31: reads for uploads are counted (DiskStats).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{Error, Result, session::CheckedIncomingConnection, stream_connect::ConnectionKind};
use buffers::{ByteBuf, ByteBufOwned};
use futures::TryFutureExt;
use librqbit_core::{
    hash_id::Id20,
    lengths::{ChunkInfo, ValidPieceIndex},
    peer_id::try_decode_peer_id,
};
use parking_lot::RwLock;
use peer_binary_protocol::{
    Handshake, MAX_MSG_LEN, Message,
    extended::{
        ExtendedMessage, PeerExtendedMessageIds, handshake::ExtendedHandshake,
        ut_metadata::UtMetadata, ut_pex::UtPex,
    },
    serialize_piece_preamble,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use tokio::{sync::broadcast::error::TryRecvError, time::timeout};
use tracing::{Instrument, debug, trace, trace_span};

use crate::{
    piece_writer::Chunk,
    read_buf::{ReadBuf, Received},
    spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
};

/// qbt-rs: as much as this is sent at once if it is waiting: hundreds of requests, or 8 blocks.
const MAX_WRITE: usize = 8 * MAX_MSG_LEN;

/// qbt-rs: a peer that is sent more than one message at a time gets a buffer of up to MAX_WRITE,
/// for as long as something is sent this often.
const LARGE_BUFFER_IDLE: Duration = Duration::from_secs(1);

/// qbt-rs: how long a "have" waits for other messages to go out with. With 50 peers, sending each
/// one on its own took a sixth of the CPU time of a download.
const HAVE_DELAY: Duration = Duration::from_millis(100);
const HAVE_LEN: usize = 9;

/// qbt-rs: other work gets a turn after this many received messages.
const MESSAGES_PER_TURN: usize = 8;

pub trait PeerConnectionHandler {
    fn on_connected(&self, _connection_time: Duration) {}
    /// qbt-rs: the encrypted (MSE/PE) handshake succeeded; `rc4` = the whole stream is encrypted.
    fn on_encrypted(&self, _rc4: bool) {}
    /// qbt-rs: how long the peer may send nothing, or not take what it is sent, once the handshake
    /// is done (unless PeerConnectionOptions::read_write_timeout is set).
    fn silence_timeout(&self) -> Duration {
        Duration::from_secs(10)
    }
    fn should_send_bitfield(&self) -> bool;
    /// qbt-rs: unchoke the peer right after the handshake (upstream behaviour). Torrents that
    /// run the choker (crate::choker) send unchoke messages themselves.
    fn unchoke_on_connect(&self) -> bool {
        true
    }
    /// `fast`: both sides support the Fast extension (BEP 6), so "have all" / "have none" may be
    /// sent instead of a bitfield.
    fn serialize_bitfield_message_to_buf(
        &self,
        buf: &mut [u8],
        fast: bool,
    ) -> anyhow::Result<usize>;
    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()>;
    fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()>;
    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()>;
    /// qbt-rs: a chunk is arriving. If the result isn't `None`, it is received into that and given
    /// to `on_received_chunk`, otherwise it goes to `on_received_message`.
    fn chunk_to_receive(&self, _index: u32, _begin: u32, _length: u32) -> Option<Chunk> {
        None
    }
    async fn on_received_chunk(&self, _chunk: Chunk) -> anyhow::Result<()> {
        Ok(())
    }
    fn should_transmit_have(&self, id: ValidPieceIndex) -> bool;
    fn on_uploaded_bytes(&self, bytes: u32);
    /// qbt-rs: a queued block is about to be read and sent; `false` if the peer doesn't want it
    /// anymore.
    fn start_upload(&self, _chunk: &ChunkInfo) -> bool {
        true
    }
    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()>;
    fn update_my_extended_handshake(
        &self,
        _handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn client_name_and_version(&self) -> &str {
        crate::client_name_and_version()
    }
}

#[derive(Debug)]
pub enum WriterRequest {
    Message(Message<'static>),
    UtMetadata(UtMetadata<ByteBufOwned>),
    UtPex(UtPex<ByteBufOwned>),
    ReadChunkRequest(ChunkInfo),
    Disconnect(anyhow::Result<()>),
    /// qbt-rs: BEP 52 "hashes" (the concatenated 32-byte hashes).
    Hashes(peer_binary_protocol::HashRequest, bytes::Bytes),
}

#[serde_as]
#[derive(Default, Debug, Copy, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PeerConnectionOptions {
    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub connect_timeout: Option<Duration>,

    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub read_write_timeout: Option<Duration>,

    #[serde_as(as = "Option<serde_with::DurationSeconds>")]
    pub keep_alive_interval: Option<Duration>,

    /// The most chunk requests to keep outstanding per peer (default 500, and
    /// never more than the peer's reqq; fewer for slower peers). A newly needed piece, such as the
    /// one at a stream's read position after a seek, is requested only after
    /// those, so a smaller window makes streams react faster to seeks.
    pub max_request_window: Option<usize>,
}

pub(crate) struct PeerConnection<H> {
    handler: H,
    addr: SocketAddr,
    info_hash: Id20,
    peer_id: Id20,
    options: PeerConnectionOptions,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
}

#[cfg(not(feature = "miri"))]
pub(crate) async fn with_timeout<T>(
    name: &'static str,
    timeout_value: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> crate::Result<T> {
    match timeout(timeout_value, fut).await {
        Ok(v) => v,
        Err(_) => Err(Error::Timeout(name)),
    }
}

#[cfg(feature = "miri")]
pub(crate) async fn with_timeout<T>(
    _name: &'static str,
    _timeout_value: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> crate::Result<T> {
    fut.await
}

struct ManagePeerArgs {
    handshake_supports_extended: bool,
    handshake_supports_fast: bool,
    read_buf: ReadBuf,
    write_buf: Box<[u8; MAX_MSG_LEN]>,
    read: BoxAsyncReadVectored,
    write: BoxAsyncWrite,
    outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
}

impl<H: PeerConnectionHandler> PeerConnection<H> {
    pub fn new(
        addr: SocketAddr,
        info_hash: Id20,
        peer_id: Id20,
        handler: H,
        options: Option<PeerConnectionOptions>,
        spawner: BlockingSpawner,
        connector: Arc<StreamConnector>,
    ) -> Self {
        PeerConnection {
            handler,
            addr,
            info_hash,
            peer_id,
            spawner,
            options: options.unwrap_or_default(),
            connector,
        }
    }

    // By the time this is called:
    // read_buf should start with valuable data. The handshake should be removed from it.
    pub async fn manage_peer_incoming(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        mut incoming: CheckedIncomingConnection,
        have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;

        let rwtimeout = self
            .options
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        if incoming.handshake.info_hash != self.info_hash {
            return Err(Error::WrongInfoHash);
        }

        if incoming.handshake.peer_id == self.peer_id {
            return Err(Error::ConnectingToOurselves);
        }

        trace!(
            "incoming connection: id={:?}",
            try_decode_peer_id(incoming.handshake.peer_id)
        );

        let mut write_buf = Box::new([0u8; MAX_MSG_LEN]);
        let my_handshake = Handshake::new(self.info_hash, self.peer_id);
        let hlen = my_handshake.serialize_unchecked_len(&mut *write_buf);
        with_timeout(
            "writing handshake",
            rwtimeout,
            incoming
                .writer
                .write_all(&write_buf[..hlen])
                .map_err(Error::WriteHandshake),
        )
        .await?;

        // What the peer supports is in the peer's handshake, not in ours.
        let handshake_supports_extended = incoming.handshake.supports_extended();
        let handshake_supports_fast = incoming.handshake.supports_fast();

        self.handler
            .on_handshake(incoming.handshake, incoming.kind)
            .map_err(Error::Anyhow)?;

        self.manage_peer(ManagePeerArgs {
            handshake_supports_extended,
            handshake_supports_fast,
            read_buf: incoming.read_buf,
            write_buf,
            read: incoming.reader,
            write: incoming.writer,
            outgoing_chan,
            have_broadcast,
        })
        .await
    }

    pub async fn manage_peer_outgoing(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        have_broadcast: tokio::sync::broadcast::Receiver<ValidPieceIndex>,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let rwtimeout = self
            .options
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let connect_timeout = self
            .options
            .connect_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let now = Instant::now();
        let (ckind, mut read, mut write) = self
            .connect_maybe_encrypted(connect_timeout, rwtimeout)
            .await?;

        async move {
            self.handler.on_connected(now.elapsed());

            let mut write_buf = Box::new([0u8; MAX_MSG_LEN]);
            let handshake = Handshake::new(self.info_hash, self.peer_id);
            let hsz = handshake.serialize_unchecked_len(&mut *write_buf);
            with_timeout(
                "writing",
                rwtimeout,
                write
                    .write_all(&write_buf[..hsz])
                    .map_err(Error::WriteHandshake),
            )
            .await?;

            let mut read_buf = ReadBuf::new();
            let h = read_buf.read_handshake(&mut read, rwtimeout).await?;
            let handshake_supports_extended = h.supports_extended();
            let handshake_supports_fast = h.supports_fast();
            trace!(
                peer_id=?h.peer_id,
                decoded_id=?try_decode_peer_id(h.peer_id),
                "connected",
            );
            if h.info_hash != self.info_hash {
                return Err(Error::WrongInfoHash);
            }

            if h.peer_id == self.peer_id {
                return Err(Error::ConnectingToOurselves);
            }

            self.handler.on_handshake(h, ckind).map_err(Error::Anyhow)?;

            self.manage_peer(ManagePeerArgs {
                handshake_supports_extended,
                handshake_supports_fast,
                read_buf,
                write_buf,
                read,
                write,
                outgoing_chan,
                have_broadcast,
            })
            .await
        }
        .instrument(trace_span!("", kind=%ckind))
        .await
    }

    /// qbt-rs: connect, then do the encrypted (MSE/PE) handshake if the policy asks for it.
    /// With `Enabled`, a failed encrypted handshake is retried in plaintext on a new connection
    /// (like libtorrent's pe_enabled); with `Required` it is an error.
    async fn connect_maybe_encrypted(
        &self,
        connect_timeout: Duration,
        rwtimeout: Duration,
    ) -> Result<(ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite)> {
        use crate::mse::{EncryptionPolicy, MseReader, MseWriter};

        let policy = self.connector.encryption();
        let (ckind, mut read, mut write) = with_timeout(
            "connecting",
            connect_timeout,
            self.connector.connect(self.addr),
        )
        .await?;
        if policy == EncryptionPolicy::Disabled {
            return Ok((ckind, read, write));
        }
        let result = timeout(
            rwtimeout,
            crate::mse::initiate(&mut read, &mut write, self.info_hash, policy),
        )
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("timeout during encrypted handshake")));
        match result {
            Ok(established) => {
                trace!(selected = established.selected, "encrypted handshake done");
                self.handler
                    .on_encrypted(established.selected == crate::mse::CRYPTO_RC4);
                let read: BoxAsyncReadVectored = Box::new(MseReader::new(
                    read,
                    established.prefix,
                    established.read_cipher,
                ));
                let write: BoxAsyncWrite =
                    Box::new(MseWriter::new(write, established.write_cipher));
                Ok((ckind, read, write))
            }
            Err(e) if policy == EncryptionPolicy::Required => {
                Err(Error::Anyhow(e.context("encrypted handshake failed")))
            }
            Err(e) => {
                debug!("encrypted handshake failed, retrying in plaintext: {e:#}");
                drop((read, write));
                with_timeout(
                    "connecting",
                    connect_timeout,
                    self.connector.connect(self.addr),
                )
                .await
            }
        }
    }

    async fn manage_peer(&self, args: ManagePeerArgs) -> Result<()> {
        let ManagePeerArgs {
            handshake_supports_extended,
            handshake_supports_fast,
            mut read_buf,
            mut write_buf,
            mut read,
            mut write,
            mut outgoing_chan,
            mut have_broadcast,
        } = args;

        use tokio::io::AsyncWriteExt;

        let rwtimeout = self
            .options
            .read_write_timeout
            .unwrap_or_else(|| self.handler.silence_timeout());

        let extended_handshake: RwLock<Option<PeerExtendedMessageIds>> = RwLock::new(None);
        let extended_handshake_ref = &extended_handshake;
        let supports_extended = handshake_supports_extended;

        if supports_extended {
            let mut my_extended = ExtendedHandshake::new();
            // qbt-rs: no client version in anonymous mode (the name is empty then).
            let name = self.handler.client_name_and_version();
            my_extended.v = (!name.is_empty()).then_some(ByteBuf(name.as_bytes()));
            my_extended.yourip = Some(self.addr.ip().into());
            self.handler
                .update_my_extended_handshake(&mut my_extended)
                .map_err(Error::Anyhow)?;
            let my_extended = Message::Extended(ExtendedMessage::Handshake(my_extended));
            trace!("sending extended handshake: {:?}", &my_extended);
            let esz = my_extended.serialize(&mut *write_buf, &Default::default)?;
            with_timeout(
                "writing extended handshake",
                rwtimeout,
                write.write_all(&write_buf[..esz]).map_err(Error::Write),
            )
            .await?;
        }

        let writer = async move {
            let mut write_buf = (write_buf as Box<[u8]>).into_vec();
            let keep_alive_interval = self
                .options
                .keep_alive_interval
                // qbt-rs: half of what other clients wait for (libtorrent's peer_timeout).
                .unwrap_or_else(|| Duration::from_secs(60));

            // qbt-rs: with the Fast extension one of bitfield / have all / have none must be sent.
            let initial_have = if self.handler.should_send_bitfield() {
                Some(
                    self.handler
                        .serialize_bitfield_message_to_buf(&mut write_buf, handshake_supports_fast)
                        .map_err(Error::Anyhow)?,
                )
            } else if handshake_supports_fast {
                Some(Message::HaveNone.serialize(&mut write_buf, &Default::default)?)
            } else {
                None
            };
            if let Some(len) = initial_have {
                with_timeout(
                    "writing bitfield",
                    rwtimeout,
                    write.write_all(&write_buf[..len]).map_err(Error::Write),
                )
                .await?;
                trace!("sent bitfield");
            }

            if self.handler.unchoke_on_connect() {
                let len = Message::Unchoke.serialize(&mut write_buf, &Default::default)?;
                with_timeout(
                    "writing",
                    rwtimeout,
                    write.write_all(&write_buf[..len]).map_err(Error::Write),
                )
                .await?;
                trace!("sent unchoke");
            }

            let mut broadcast_closed = false;
            // A "have" that waits to be sent, and until when.
            let mut have: Option<(ValidPieceIndex, Instant)> = None;
            let mut last_write = Instant::now();
            // Chunks to read from the disk, and where they go in the buffer.
            let mut reads: Vec<(ChunkInfo, std::ops::Range<usize>)> = Vec::new();

            loop {
                let first = loop {
                    let large_buffer = write_buf.len() > MAX_MSG_LEN;
                    let idle = if large_buffer {
                        LARGE_BUFFER_IDLE
                    } else {
                        keep_alive_interval.saturating_sub(last_write.elapsed())
                    };
                    let have_due = have.map(|(_, due)| due.into());
                    break tokio::select! {
                        r = have_broadcast.recv(), if !broadcast_closed && have.is_none() => {
                            match r {
                                Ok(id) if self.handler.should_transmit_have(id) => {
                                    have = Some((id, Instant::now() + HAVE_DELAY));
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                    broadcast_closed = true;
                                    debug!("broadcast channel closed, will not poll it anymore");
                                }
                                _ => {}
                            }
                            continue
                        },
                        _ = tokio::time::sleep_until(have_due.unwrap_or_else(tokio::time::Instant::now)),
                            if have_due.is_some() => None,
                        r = timeout(idle, outgoing_chan.recv()) => match r {
                            Ok(Some(msg)) => Some(msg),
                            Ok(None) => {
                                return Err(Error::TorrentIsNotLive);
                            }
                            Err(_) if large_buffer => {
                                write_buf.truncate(MAX_MSG_LEN);
                                write_buf.shrink_to_fit();
                                continue;
                            }
                            Err(_) => Some(WriterRequest::Message(Message::KeepAlive)),
                        }
                    };
                };

                // Let whoever is sending us messages finish.
                tokio::task::yield_now().await;

                let ext_msg_ids = &|| {
                    extended_handshake_ref
                        .read()
                        .as_ref()
                        .map(|e| *e)
                        .unwrap_or_default()
                };

                let mut uploaded = 0;
                let mut disconnect = None;
                let mut len = 0;
                let mut next = first;
                while let Some(req) = next.take() {
                    trace!("about to send: {:?}", &req);
                    if write_buf.len() < len + MAX_MSG_LEN {
                        write_buf.resize(MAX_WRITE, 0);
                    }
                    let free = &mut write_buf[len..];
                    len += match req {
                        WriterRequest::Message(msg) => msg.serialize(free, ext_msg_ids)?,
                        WriterRequest::UtMetadata(utm) => {
                            Message::Extended(ExtendedMessage::UtMetadata(utm.as_borrowed()))
                                .serialize(free, ext_msg_ids)?
                        }
                        WriterRequest::UtPex(ut_pex) => {
                            Message::Extended(ExtendedMessage::UtPex(ut_pex.as_borrowed()))
                                .serialize(free, ext_msg_ids)?
                        }
                        WriterRequest::Hashes(request, hashes) => {
                            Message::Hashes(peer_binary_protocol::Hashes {
                                request,
                                hashes_0: ByteBuf(&hashes),
                                hashes_1: ByteBuf(&[]),
                            })
                            .serialize(free, ext_msg_ids)?
                        }
                        WriterRequest::ReadChunkRequest(chunk) => {
                            if self.handler.start_upload(&chunk) {
                                #[allow(unused_mut)]
                                let mut skip_reading_for_e2e_tests = false;

                                #[cfg(test)]
                                {
                                    use tracing::warn;
                                    // This is poor-mans fault injection for running e2e tests.
                                    use crate::tests::test_util::TestPeerMetadata;
                                    let tpm = TestPeerMetadata::from_peer_id(self.peer_id);
                                    use rand::RngExt;
                                    if rand::rng().random_bool(tpm.disconnect_probability()) {
                                        return Err(Error::TestDisconnect);
                                    }

                                    #[allow(clippy::cast_possible_truncation)]
                                    let sleep_ms = (rand::rng().random::<f64>()
                                        * (tpm.max_random_sleep_ms as f64))
                                        as u64;
                                    if sleep_ms > 0 {
                                        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                                    }

                                    if rand::rng().random_bool(tpm.bad_data_probability()) {
                                        warn!(
                                            "will NOT actually read the data to simulate a malicious peer that sends garbage"
                                        );
                                        free.fill(0);
                                        skip_reading_for_e2e_tests = true;
                                    }
                                }
                                let preamble_len = serialize_piece_preamble(&chunk, free);
                                let full_len = preamble_len + chunk.size as usize;
                                if !skip_reading_for_e2e_tests {
                                    reads.push((chunk, len + preamble_len..len + full_len));
                                }
                                uploaded += chunk.size;
                                full_len
                            } else {
                                0
                            }
                        }
                        WriterRequest::Disconnect(res) => {
                            trace!("disconnect requested, closing writer");
                            disconnect = Some(res);
                            break;
                        }
                    };
                    if len + MAX_MSG_LEN <= MAX_WRITE {
                        next = outgoing_chan.try_recv().ok();
                    }
                }

                // What has been downloaded meanwhile.
                while disconnect.is_none() && write_buf.len() - len >= HAVE_LEN {
                    let id = match have.take() {
                        Some((id, _)) => id,
                        None => match have_broadcast.try_recv() {
                            Ok(id) => id,
                            Err(TryRecvError::Lagged(_)) => continue,
                            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
                        },
                    };
                    if self.handler.should_transmit_have(id) {
                        let have = Message::Have(id.get());
                        len += have.serialize(&mut write_buf[len..], ext_msg_ids)?;
                    }
                }

                if !reads.is_empty() {
                    let disk = self.spawner.disk_stats();
                    let (_waiting, start) = (disk.peer_waits_to_read(), Instant::now());
                    self.spawner
                        .block_in_place_with_semaphore(|| {
                            reads.drain(..).try_for_each(|(chunk, range)| {
                                self.handler.read_chunk(&chunk, &mut write_buf[range])
                            })
                        })
                        .await
                        .map_err(Error::ReadChunk)?;
                    disk.request_answered(start.elapsed());
                }

                let mut written = 0;
                while written < len {
                    let n = with_timeout(
                        "writing",
                        rwtimeout,
                        write.write(&write_buf[written..len]).map_err(Error::Write),
                    )
                    .await?;
                    if n == 0 {
                        return Err(Error::Write(std::io::ErrorKind::WriteZero.into()));
                    }
                    written += n;
                }
                if written > 0 {
                    // An encrypted stream may still have some of it (MseWriter).
                    with_timeout("writing", rwtimeout, write.flush().map_err(Error::Write)).await?;
                    last_write = Instant::now();
                }

                if uploaded > 0 {
                    self.handler.on_uploaded_bytes(uploaded)
                }
                match disconnect {
                    Some(Ok(())) => return Err(Error::Disconnect),
                    Some(Err(e)) => return Err(Error::DisconnectWithSource(e)),
                    None => {}
                }
            }

            // For type inference.
            #[allow(unreachable_code)]
            Ok::<_, Error>(())
        };

        let reader = async move {
            for received in 1usize.. {
                let received_message = read_buf
                    .read_message_or_chunk(&mut read, rwtimeout, |index, begin, length| {
                        self.handler.chunk_to_receive(index, begin, length)
                    })
                    .await?;

                if received.is_multiple_of(MESSAGES_PER_TURN) {
                    tokio::task::yield_now().await;
                }

                let message = match received_message {
                    Received::Message(message) => message,
                    Received::Chunk(chunk) => {
                        trace!("received: {:?}", chunk.info);
                        self.handler
                            .on_received_chunk(chunk)
                            .await
                            .map_err(Error::Anyhow)?;
                        continue;
                    }
                };
                trace!("received: {:?}", &message);

                if let Message::Extended(ExtendedMessage::Handshake(h)) = &message {
                    *extended_handshake_ref.write() = Some(h.peer_extended_messages());
                    self.handler
                        .on_extended_handshake(h)
                        .map_err(Error::Anyhow)?;
                } else {
                    self.handler
                        .on_received_message(message)
                        .await
                        .map_err(Error::Anyhow)?;
                }
            }

            // For type inference.
            #[allow(unreachable_code)]
            Ok::<_, Error>(())
        };

        tokio::select! {
            r = reader => {
                if let Err(e) = r.as_ref() {
                    trace!("reader finished with error: {e:#}");
                } else {
                    trace!("reader finished without error");
                }
                r
            }
            r = writer => {
                if let Err(e) = r.as_ref() {
                    trace!("writer finished with error: {e:#}");
                } else {
                    trace!("writer finished without error");
                }
                r
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::{constants::CHUNK_SIZE, lengths::Lengths};
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::{
        mse::{MseReader, MseWriter, Rc4},
        stream_connect::StreamConnectorArgs,
        vectored_traits::AsyncReadVectoredIntoCompat,
    };

    struct Seeder;

    impl PeerConnectionHandler for Seeder {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn unchoke_on_connect(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(
            &self,
            _: &mut [u8],
            _: bool,
        ) -> anyhow::Result<usize> {
            unreachable!()
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn should_transmit_have(&self, _: ValidPieceIndex) -> bool {
            true
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
            #[allow(clippy::cast_possible_truncation)]
            buf.fill(chunk.chunk_index as u8);
            Ok(())
        }
    }

    // Blocks and "have" messages that are waiting go out together. All of it arrives, also if the
    // stream is encrypted and takes only a little at a time: the end of it used to wait until
    // something else was sent.
    #[tokio::test]
    async fn test_everything_is_sent_through_a_slow_encrypted_stream() {
        let addr = ([127, 0, 0, 1], 1).into();
        let connector = StreamConnectorArgs {
            enable_tcp: true,
            ..Default::default()
        };
        let connection = PeerConnection::new(
            addr,
            Id20::default(),
            Id20::default(),
            Seeder,
            None,
            BlockingSpawner::new(1),
            Arc::new(StreamConnector::new(connector).await.unwrap()),
        );
        let (ours, theirs) = tokio::io::duplex(1000);
        let (read, write) = tokio::io::split(ours);
        let (tx, outgoing_chan) = tokio::sync::mpsc::unbounded_channel();
        let (have_tx, have_broadcast) = tokio::sync::broadcast::channel(10);

        const BLOCKS: u32 = 20;
        let lengths = Lengths::new(u64::from(BLOCKS * CHUNK_SIZE), 2 * CHUNK_SIZE).unwrap();
        let piece = |i| lengths.validate_piece_index(i).unwrap();
        for i in 0..BLOCKS / 2 {
            for chunk in lengths.iter_chunk_infos(piece(i)) {
                tx.send(WriterRequest::ReadChunkRequest(chunk)).unwrap();
            }
        }
        for i in 0..3 {
            have_tx.send(piece(i)).unwrap();
        }

        let run = connection.manage_peer(ManagePeerArgs {
            handshake_supports_extended: false,
            handshake_supports_fast: false,
            read_buf: ReadBuf::new(),
            write_buf: Box::new([0; MAX_MSG_LEN]),
            read: Box::new(read.into_vectored_compat()),
            write: Box::new(MseWriter::new(write, Some(Rc4::new(b"key")))),
            outgoing_chan,
            have_broadcast,
        });
        let receive = async {
            let mut r = MseReader::new(theirs, Vec::new(), Some(Rc4::new(b"key")));
            let (mut blocks, mut haves) = (Vec::new(), Vec::new());
            while blocks.len() < BLOCKS as usize || haves.len() < 3 {
                let mut message = vec![0; r.read_u32().await.unwrap() as usize];
                r.read_exact(&mut message).await.unwrap();
                let index = u32::from_be_bytes(message[1..5].try_into().unwrap());
                if message[0] == 4 {
                    haves.push(index);
                    continue;
                }
                let begin = u32::from_be_bytes(message[5..9].try_into().unwrap());
                assert_eq!((message[0], message.len()), (7, 9 + CHUNK_SIZE as usize));
                assert!(
                    message[9..]
                        .iter()
                        .all(|b| u32::from(*b) == begin / CHUNK_SIZE)
                );
                blocks.push(index * 2 + begin / CHUNK_SIZE);
            }
            assert!(blocks.into_iter().eq(0..BLOCKS));
            assert_eq!(haves, [0, 1, 2]);
        };
        tokio::select! {
            r = run => panic!("the connection ended: {r:?}"),
            r = timeout(Duration::from_secs(5), receive) => r.expect("something wasn't sent"),
        }
    }
}
