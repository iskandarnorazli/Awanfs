//! #539: a volume's phase (`fsm::volume_step`) as the writes and compaction steps see it.

use s3_server::fsm::{VolumeAction, VolumeEvent, VolumePhase, VOLUME_COMPACT_NOT_SEALED};
use s3_server::{VolumeError, VolumeManager};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn volume(name: &str) -> Arc<VolumeManager> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir: PathBuf = std::env::temp_dir().join(format!("awanfs_phase_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    Arc::new(VolumeManager::open_mode(&dir, 1, false).unwrap())
}

#[test]
fn a_volume_goes_from_active_to_removed_and_refuses_writes_once_sealed() {
    let vm = volume("life");
    assert_eq!(vm.phase(), VolumePhase::Active);
    vm.write_needle(1, "a", b"one", 1, 0, 0).unwrap();
    assert_eq!(vm.volume_event(VolumeEvent::Roll), Ok(VolumeAction::RetireBuffers));
    assert_eq!(vm.phase(), VolumePhase::Full);
    vm.write_needle(1, "b", b"two", 1, 0, 0).expect("a writer that still holds a full volume may write");
    assert_eq!(vm.volume_event(VolumeEvent::CompactStart), Err(VOLUME_COMPACT_NOT_SEALED), "compaction lists only a sealed volume");
    vm.seal();
    assert_eq!(vm.phase(), VolumePhase::Sealed);
    assert!(matches!(vm.write_needle(1, "c", b"three", 1, 0, 0), Err(VolumeError::VolumeFull { .. })), "no write lands once sealed");
    assert_eq!(vm.writers_in_flight(), 0, "the refused write is not counted in flight");
    assert_eq!(vm.volume_event(VolumeEvent::CompactStart), Ok(VolumeAction::None));
    assert_eq!(vm.phase(), VolumePhase::Compacting);
    assert_eq!(vm.volume_event(VolumeEvent::CompactFailed), Ok(VolumeAction::None));
    assert_eq!(vm.phase(), VolumePhase::Sealed, "a failed pass leaves it sealed for the next one");
    assert_eq!(vm.volume_event(VolumeEvent::CompactStart), Ok(VolumeAction::None));
    assert_eq!(vm.volume_event(VolumeEvent::CompactDone), Ok(VolumeAction::None));
    assert_eq!(vm.phase(), VolumePhase::Removed);
}

/// A streamed writer that reserved its offset before the seal keeps compaction from listing
/// the volume until it is done (#167).
#[test]
fn compaction_waits_for_a_writer_that_reserved_before_the_seal() {
    let vm = volume("busy");
    let writer = vm.begin_needle(1, "s", 10, 1).unwrap();
    vm.seal();
    assert_eq!(vm.volume_event(VolumeEvent::CompactStart), Ok(VolumeAction::Busy));
    assert_eq!(vm.phase(), VolumePhase::Sealed);
    drop(writer);
    assert_eq!(vm.volume_event(VolumeEvent::CompactStart), Ok(VolumeAction::None));
    assert_eq!(vm.phase(), VolumePhase::Compacting);
}
