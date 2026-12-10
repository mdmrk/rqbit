//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

/// How many of the next pieces a stream needs count as urgent: they may be
/// requested from several peers at once.
pub const URGENT_PIECES: usize = 4;

/// Peers that may download an urgent piece besides its owner.
pub const MAX_HELPERS: usize = 2;

/// A peer joins an urgent piece once it has been in flight as long as the
/// peer needs on average for a whole piece, and at most this long.
pub const HELP_AFTER_MAX: Duration = Duration::from_secs(1);

use buffers::ByteBuf;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    /// Other peers downloading the same (urgent) piece. Chunks from them
    /// count too; whoever completes the piece first finishes it.
    pub helpers: Vec<PeerHandle>,
    pub started: Instant,
    claims: HashMap<u32, Vec<PeerHandle>>,
}

impl InflightPiece {
    fn new(peer: PeerHandle) -> Self {
        Self {
            peer,
            helpers: Vec::new(),
            started: Instant::now(),
            claims: HashMap::new(),
        }
    }

    /// The owner or a helper.
    pub fn is_downloaded_by(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.helpers.contains(&peer)
    }

    fn forget_claims_of(&mut self, peer: PeerHandle) {
        for peers in self.claims.values_mut() {
            peers.retain(|p| *p != peer);
        }
        self.claims.retain(|_, peers| !peers.is_empty());
    }
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// The peer joins the download of an urgent piece as a helper.
    Helping(ValidPieceIndex),
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
    pub only_priority: bool,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Walk the priority pieces in order: reserve the first free one, or
    ///    help with one of the first [`URGENT_PIECES`] if it is taking long
    /// 3. Try to reserve a piece from the queue
    /// 4. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        let help_after = req
            .peer_avg_time
            .unwrap_or(Duration::ZERO)
            .min(HELP_AFTER_MAX);
        let mut needed = 0;
        for piece in &mut req.priority_pieces {
            if self.chunks.is_piece_have(piece) {
                continue;
            }
            let urgent = needed < URGENT_PIECES;
            needed += 1;
            if !(req.peer_has_piece)(piece) {
                continue;
            }
            match self.inflight.get_mut(&piece) {
                None => return self.reserve_piece(piece, req.peer),
                Some(info)
                    if urgent
                        && !info.is_downloaded_by(req.peer)
                        && info.helpers.len() < MAX_HELPERS
                        && info.started.elapsed() >= help_after =>
                {
                    info.helpers.push(req.peer);
                    return AcquireResult::Helping(piece);
                }
                Some(_) => {}
            }
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let queued: Vec<_> = if req.only_priority {
            Vec::new()
        } else {
            self.chunks
                .iter_queued_pieces(req.file_priorities, req.file_infos)
                .collect()
        };

        for piece in queued {
            if (req.peer_has_piece)(piece) {
                return self.reserve_piece(piece, req.peer);
            }
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(piece, InflightPiece::new(peer));
        AcquireResult::Reserved(piece)
    }

    pub fn help_blocked_piece<P>(
        &mut self,
        blocked: &[ValidPieceIndex],
        peer: PeerHandle,
        peer_has_piece: P,
    ) -> Option<AcquireResult>
    where
        P: Fn(ValidPieceIndex) -> bool,
    {
        for &piece in blocked {
            if self.chunks.is_piece_have(piece) || !peer_has_piece(piece) {
                continue;
            }
            if !self.inflight.contains_key(&piece) {
                return Some(self.reserve_piece(piece, peer));
            }
            if self.unclaimed_chunk(piece).is_none() {
                continue;
            }
            let info = self.inflight.get_mut(&piece)?;
            if info.is_downloaded_by(peer) {
                continue;
            }
            info.helpers.push(peer);
            return Some(AcquireResult::Helping(piece));
        }
        None
    }

    fn unclaimed_chunk(&self, piece: ValidPieceIndex) -> Option<ChunkInfo> {
        let info = self.inflight.get(&piece)?;
        self.chunks.get_lengths().iter_chunk_infos(piece).find(|c| {
            !self.chunks.is_chunk_downloaded(c) && !info.claims.contains_key(&c.chunk_index)
        })
    }

    pub fn claim_chunk(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> Option<ChunkInfo> {
        if !self.inflight.get(&piece)?.is_downloaded_by(peer) {
            return None;
        }
        let chunk = self.unclaimed_chunk(piece).or_else(|| {
            let info = self.inflight.get(&piece)?;
            self.chunks.get_lengths().iter_chunk_infos(piece).find(|c| {
                !self.chunks.is_chunk_downloaded(c)
                    && !info
                        .claims
                        .get(&c.chunk_index)
                        .is_some_and(|peers| peers.contains(&peer))
            })
        })?;
        self.inflight
            .get_mut(&piece)?
            .claims
            .entry(chunk.chunk_index)
            .or_default()
            .push(peer);
        Some(chunk)
    }

    pub fn should_help_blocked<P>(
        &self,
        blocked: &[ValidPieceIndex],
        peer: PeerHandle,
        peer_has_piece: P,
    ) -> bool
    where
        P: Fn(ValidPieceIndex) -> bool,
    {
        blocked.iter().any(|&piece| {
            !self.chunks.is_piece_have(piece)
                && peer_has_piece(piece)
                && match self.inflight.get(&piece) {
                    None => true,
                    Some(info) => {
                        !info.is_downloaded_by(peer) && self.unclaimed_chunk(piece).is_some()
                    }
                }
        })
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| !info.is_downloaded_by(req.peer))
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.forget_claims_of(old_peer);
        info.peer = req.peer;
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;
        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED,
    /// unless a helper is downloading it: then the first helper owns it.
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        for info in self.inflight.values_mut() {
            info.forget_claims_of(peer);
            info.helpers.retain(|h| *h != peer);
            if info.peer == peer && !info.helpers.is_empty() {
                info.peer = info.helpers.remove(0);
            }
        }

        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    /// Gives up an in-flight piece: it goes back to QUEUED. Returns the peers
    /// that were downloading it, the owner first.
    pub fn abandon_piece(&mut self, piece: ValidPieceIndex) -> Vec<PeerHandle> {
        let Some(info) = self.inflight.remove(&piece) else {
            return Vec::new();
        };
        self.chunks.mark_piece_broken_if_not_have(piece);
        let mut peers = vec![info.peer];
        peers.extend(info.helpers);
        peers
    }

    pub fn inflight_pieces(&self) -> impl Iterator<Item = ValidPieceIndex> + '_ {
        self.inflight.keys().copied()
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    pub fn forget_piece(&mut self, piece: ValidPieceIndex, file_infos: &FileInfos) -> bool {
        self.chunks.forget_piece(piece, file_infos)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        make_chunk_tracker(num_pieces, 16384)
    }

    fn make_chunk_tracker(num_pieces: u32, piece_length: u32) -> ChunkTracker {
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
            only_priority: false,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
            only_priority: false,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
            only_priority: false,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
            only_priority: false,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
            only_priority: false,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    const CHUNKS: u32 = 4;

    fn chunked_tracker() -> PieceTracker {
        PieceTracker::new(make_chunk_tracker(5, 16384 * CHUNKS))
    }

    fn chunked(i: u32) -> ValidPieceIndex {
        Lengths::new(16384 * u64::from(CHUNKS) * 5, 16384 * CHUNKS)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    #[test]
    fn peers_on_one_piece_ask_for_different_chunks_until_none_is_left() {
        let mut tracker = chunked_tracker();
        let piece = chunked(1);
        assert!(matches!(
            tracker.help_blocked_piece(&[piece], peer(1), |_| true),
            Some(AcquireResult::Reserved(p)) if p == piece
        ));
        assert_eq!(tracker.claim_chunk(piece, peer(1)).unwrap().chunk_index, 0);
        assert!(matches!(
            tracker.help_blocked_piece(&[piece], peer(2), |_| true),
            Some(AcquireResult::Helping(p)) if p == piece
        ));
        assert_eq!(tracker.claim_chunk(piece, peer(2)).unwrap().chunk_index, 1);
        assert_eq!(tracker.claim_chunk(piece, peer(1)).unwrap().chunk_index, 2);
        assert_eq!(tracker.claim_chunk(piece, peer(2)).unwrap().chunk_index, 3);

        assert_eq!(tracker.claim_chunk(piece, peer(1)).unwrap().chunk_index, 1);
        assert_eq!(tracker.claim_chunk(piece, peer(1)).unwrap().chunk_index, 3);
        assert!(tracker.claim_chunk(piece, peer(1)).is_none());
        assert_eq!(tracker.claim_chunk(piece, peer(2)).unwrap().chunk_index, 0);
        assert!(
            tracker.claim_chunk(piece, peer(3)).is_none(),
            "not on the piece"
        );
    }

    #[test]
    fn a_blocked_piece_takes_helpers_past_the_urgent_limit_while_chunks_are_free() {
        let mut tracker = chunked_tracker();
        let piece = chunked(0);
        tracker.help_blocked_piece(&[piece], peer(1), |_| true);
        for helper in 2..=CHUNKS {
            let helper = peer(helper.try_into().unwrap());
            assert!(matches!(
                tracker.help_blocked_piece(&[piece], helper, |_| true),
                Some(AcquireResult::Helping(p)) if p == piece
            ));
            tracker.claim_chunk(piece, helper).unwrap();
        }
        tracker.claim_chunk(piece, peer(1)).unwrap();
        assert!(tracker.get_inflight(piece).unwrap().helpers.len() > MAX_HELPERS);

        assert!(!tracker.should_help_blocked(&[piece], peer(9), |_| true));
        assert!(
            tracker
                .help_blocked_piece(&[piece], peer(9), |_| true)
                .is_none()
        );
    }

    #[test]
    fn a_peer_helps_only_with_blocked_pieces_it_has_and_does_not_download() {
        let mut tracker = chunked_tracker();
        let piece = chunked(2);
        assert!(!tracker.should_help_blocked(&[piece], peer(1), |_| false));
        assert!(tracker.should_help_blocked(&[piece], peer(1), |_| true));
        tracker.help_blocked_piece(&[piece], peer(1), |_| true);
        assert!(!tracker.should_help_blocked(&[piece], peer(1), |_| true));
        assert!(tracker.should_help_blocked(&[piece], peer(2), |_| true));
        assert!(!tracker.should_help_blocked(&[], peer(2), |_| true));
    }

    #[test]
    fn a_dead_or_robbed_peer_gives_its_chunks_back() {
        let mut tracker = chunked_tracker();
        let piece = chunked(0);
        tracker.help_blocked_piece(&[piece], peer(1), |_| true);
        tracker.help_blocked_piece(&[piece], peer(2), |_| true);
        assert_eq!(tracker.claim_chunk(piece, peer(1)).unwrap().chunk_index, 0);
        assert_eq!(tracker.claim_chunk(piece, peer(2)).unwrap().chunk_index, 1);
        tracker.release_pieces_owned_by(peer(2));
        tracker.help_blocked_piece(&[piece], peer(3), |_| true);
        assert_eq!(tracker.claim_chunk(piece, peer(3)).unwrap().chunk_index, 1);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(4),
            peer_avg_time: Some(Duration::ZERO),
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece,
            can_steal: |_| true,
            only_priority: true,
        });
        assert!(matches!(result, AcquireResult::Stolen { from_peer, .. } if from_peer == peer(1)));
        assert_eq!(tracker.claim_chunk(piece, peer(4)).unwrap().chunk_index, 0);
    }

    // Urgent stream pieces with helpers.

    fn acquire(
        tracker: &mut PieceTracker,
        peer: PeerHandle,
        priority: &[u32],
        file_infos: &FileInfos,
    ) -> AcquireResult {
        let file_priorities = make_default_file_priorities(file_infos);
        tracker.acquire_piece(AcquireRequest {
            peer,
            peer_avg_time: None,
            priority_pieces: priority.iter().map(|i| index(*i)),
            file_priorities: &file_priorities,
            file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: false,
        })
    }

    fn index(i: u32) -> ValidPieceIndex {
        Lengths::new(16384 * 20, 16384)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    #[test]
    fn urgent_pieces_get_helpers_up_to_the_limit() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let urgent = [0];
        assert!(matches!(
            acquire(&mut tracker, peer(1), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p == index(0)
        ));
        for helper in (2..).take(MAX_HELPERS) {
            assert!(matches!(
                acquire(&mut tracker, peer(helper), &urgent, &file_infos),
                AcquireResult::Helping(p) if p == index(0)
            ));
        }
        // Full: the next peer takes another piece.
        assert!(matches!(
            acquire(&mut tracker, peer(9), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.helpers.len(), MAX_HELPERS);
        assert!(info.is_downloaded_by(peer(2)));
        assert!(!info.is_downloaded_by(peer(9)));
    }

    #[test]
    fn a_peer_never_helps_with_its_own_piece() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert!(matches!(
            acquire(&mut tracker, peer(1), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
    }

    #[test]
    fn only_the_first_needed_pieces_are_urgent() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let window: Vec<u32> = (0..10).collect();
        for p in 0..10 {
            assert!(matches!(
                acquire(&mut tracker, peer(1), &window, &file_infos),
                AcquireResult::Reserved(r) if r == index(p)
            ));
        }
        // Every helper slot of the urgent pieces fills before anything else.
        let mut helped = Vec::new();
        for _ in 0..URGENT_PIECES * MAX_HELPERS {
            match acquire(&mut tracker, peer(2), &window, &file_infos) {
                AcquireResult::Helping(p) => helped.push(p.get()),
                // One peer helps once per piece, so fresh peers fill the rest.
                AcquireResult::Reserved(_) => {}
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(helped, (0..).take(URGENT_PIECES).collect::<Vec<u32>>());
        assert!(
            tracker
                .get_inflight(index(URGENT_PIECES.try_into().unwrap()))
                .unwrap()
                .helpers
                .is_empty(),
            "pieces past the urgent ones get no helpers"
        );
    }

    #[test]
    fn a_helper_never_steals_the_piece_it_is_helping_with() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        let file_priorities = make_default_file_priorities(&file_infos);
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: Some(Duration::ZERO),
            priority_pieces: [index(0)].into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            only_priority: true,
        });
        assert!(matches!(result, AcquireResult::NoneAvailable), "{result:?}");
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.peer, peer(1));
        assert!(info.is_downloaded_by(peer(2)));
    }

    #[test]
    fn a_helper_takes_over_when_the_owner_dies() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 0);
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.peer, peer(2));
        assert!(info.helpers.is_empty());

        // A dead helper just leaves.
        acquire(&mut tracker, peer(3), &[0], &file_infos);
        tracker.release_pieces_owned_by(peer(3));
        assert!(
            !tracker
                .get_inflight(index(0))
                .unwrap()
                .is_downloaded_by(peer(3))
        );
    }

    #[test]
    fn an_abandoned_piece_goes_back_to_the_queue_and_names_its_peers() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        acquire(&mut tracker, peer(3), &[0, 1], &file_infos);
        let mut inflight: Vec<u32> = tracker.inflight_pieces().map(|p| p.get()).collect();
        inflight.sort_unstable();
        assert_eq!(inflight, vec![0]);

        assert!(tracker.abandon_piece(index(5)).is_empty(), "not in flight");
        assert_eq!(
            tracker.abandon_piece(index(0)),
            vec![peer(1), peer(2), peer(3)]
        );
        assert!(tracker.get_inflight(index(0)).is_none());
        assert!(matches!(
            acquire(&mut tracker, peer(4), &[0], &file_infos),
            AcquireResult::Reserved(p) if p == index(0)
        ));
    }

    #[test]
    fn test_only_priority_skips_the_queue() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(5));
        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut acquire = |priority: &[u32]| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                priority_pieces: priority.iter().map(|i| index(*i)),
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
                only_priority: true,
            })
        };

        assert!(matches!(acquire(&[]), AcquireResult::NoneAvailable));
        match acquire(&[3]) {
            AcquireResult::Reserved(piece) => assert_eq!(piece.get(), 3),
            other => panic!("Expected Reserved(3), got {other:?}"),
        }
        assert!(matches!(acquire(&[3]), AcquireResult::NoneAvailable));
    }
}
