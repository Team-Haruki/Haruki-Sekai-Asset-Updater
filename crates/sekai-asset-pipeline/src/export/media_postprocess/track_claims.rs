//! Giving every extracted track an output name no other track writes to.
//!
//! Tracks are written as `<cue name>.<format>` beside their ACB. cridecoder
//! keeps the names apart inside one ACB, but two ACBs in one directory can
//! each hold a cue of the same name, and their tracks used to encode into one
//! file at the same time. JP `music/short/0010_02` ships `0010_02_short.acb`
//! and a stale `0010_02_short .acb` whose cues are both `0010_02_short`: the
//! MP3 came out as either song, or as the head of one spliced onto the tail of
//! the other, differently on every run.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use tracing::debug;

use super::super::payload::dedup::native_payload_signature;
use super::super::types::NativePayloadSignature;
use super::model::SharedAcbTrack;

/// The output names taken so far in one post-process call.
///
/// The first waveform to claim a name keeps it. A different waveform claiming
/// the same name is renamed with the `__dup<N>` suffix the Unity exporter uses
/// for colliding paths, and a byte-identical one is dropped: it would encode
/// to the file that is already being written.
#[derive(Debug, Default)]
pub(in crate::export) struct AcbTrackClaims {
    claimed: HashMap<AcbTrackClaimKey, NativePayloadSignature>,
}

/// Directory, output stem and lowercased source extension. The extension is
/// part of the key because an HCA track and a raw track of the same name write
/// different files.
type AcbTrackClaimKey = (PathBuf, String, String);

impl AcbTrackClaims {
    /// Names `tracks` for `output_dir`, dropping the ones already claimed
    /// with identical data.
    pub(in crate::export) fn claim_tracks(
        &mut self,
        output_dir: &Path,
        tracks: &mut Vec<SharedAcbTrack>,
    ) {
        tracks.retain_mut(|track| self.claim(output_dir, track));
    }

    fn claim(&mut self, output_dir: &Path, track: &mut SharedAcbTrack) -> bool {
        let signature = native_payload_signature(&track.data);
        let extension = track.extension.to_ascii_lowercase();
        let mut ordinal = 1usize;
        loop {
            let name = if ordinal == 1 {
                track.name.clone()
            } else {
                format!("{}__dup{ordinal}", track.name)
            };
            let key = (output_dir.to_path_buf(), name, extension.clone());
            match self.claimed.get(&key) {
                Some(existing) if *existing == signature => return false,
                Some(_) => ordinal += 1,
                None => {
                    if ordinal > 1 {
                        debug!(
                            output_dir = %output_dir.display(),
                            cue = %track.name,
                            output_name = %key.1,
                            "ACB track name collision; using deterministic duplicate suffix"
                        );
                        track.name.clone_from(&key.1);
                    }
                    self.claimed.insert(key, signature);
                    return true;
                }
            }
        }
    }
}

/// [`AcbTrackClaims`] for ACBs that are extracted concurrently.
///
/// Which waveform keeps a contested name has to depend on the inputs alone,
/// so each input claims in its queue position however early its extraction
/// finishes. Only the claim waits; extraction and encoding stay concurrent.
#[derive(Debug, Default)]
pub(in crate::export) struct OrderedAcbTrackClaims {
    state: Mutex<OrderedAcbTrackClaimState>,
    advanced: Condvar,
}

#[derive(Debug, Default)]
struct OrderedAcbTrackClaimState {
    next_index: usize,
    abandoned: bool,
    claims: AcbTrackClaims,
}

impl OrderedAcbTrackClaims {
    /// Reserves the turn of input `index`. Take it as soon as the input is
    /// dequeued, so a turn is never skipped.
    pub(in crate::export) fn turn(self: &Arc<Self>, index: usize) -> AcbTrackClaimTurn {
        AcbTrackClaimTurn {
            claims: self.clone(),
            index,
            finished: false,
        }
    }

    fn lock(&self) -> MutexGuard<'_, OrderedAcbTrackClaimState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One input's place in the claim order.
///
/// Dropping it unclaimed -- the extraction failed or panicked -- releases every
/// later input from waiting on it.
pub(in crate::export) struct AcbTrackClaimTurn {
    claims: Arc<OrderedAcbTrackClaims>,
    index: usize,
    finished: bool,
}

impl AcbTrackClaimTurn {
    /// Waits for every earlier input, then names `tracks`.
    ///
    /// Returns `false` when an earlier input never claimed: that input's
    /// failure is already the result of the whole call, so these tracks are
    /// not written.
    pub(in crate::export) fn claim(
        mut self,
        output_dir: &Path,
        tracks: &mut Vec<SharedAcbTrack>,
    ) -> bool {
        let mut state = self.claims.lock();
        while state.next_index != self.index && !state.abandoned {
            state = self
                .claims
                .advanced
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if state.abandoned {
            return false;
        }
        state.claims.claim_tracks(output_dir, tracks);
        state.next_index += 1;
        self.finished = true;
        drop(state);
        self.claims.advanced.notify_all();
        true
    }
}

impl Drop for AcbTrackClaimTurn {
    fn drop(&mut self) {
        if !self.finished {
            self.claims.lock().abandoned = true;
            self.claims.advanced.notify_all();
        }
    }
}
