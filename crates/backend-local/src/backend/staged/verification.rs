use std::io::{self, Read as _};
#[cfg(all(any(test, feature = "test-support"), unix))]
use std::os::unix::fs::FileExt as _;
#[cfg(all(any(test, feature = "test-support"), windows))]
use std::os::windows::fs::FileExt as _;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::Ordering;

use cap_std::fs::{Dir, OpenOptions};

use super::WriteProbe;
use crate::storage::{VerificationEvidence, VerifyRequest};

pub(super) fn verify_local(
    staging: &Dir,
    name: &std::ffi::OsStr,
    request: &VerifyRequest,
    probe: &WriteProbe,
) -> io::Result<VerificationEvidence> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(any(test, feature = "test-support"))]
    options.write(true);
    let file = staging.open_with(name, &options)?.into_std();
    verify_file(file, request, probe)
}

pub(super) fn verify_file(
    mut file: std::fs::File,
    request: &VerifyRequest,
    probe: &WriteProbe,
) -> io::Result<VerificationEvidence> {
    #[cfg(any(test, feature = "test-support"))]
    let _verification = probe.verifying(&request.cancel);
    #[cfg(any(test, feature = "test-support"))]
    if probe.corrupt_before_verify.swap(false, Ordering::SeqCst) {
        #[cfg(unix)]
        file.write_at(&[0xff], 0)?;
        #[cfg(windows)]
        file.seek_write(&[0xff], 0)?;
    }
    #[cfg(not(any(test, feature = "test-support")))]
    let _ = probe;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; request.expected_size.clamp(1, 1024 * 1024) as usize];
    let mut verified_bytes = 0_u64;
    loop {
        if request.cancel.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "verification cancelled",
            ));
        }
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        verified_bytes = verified_bytes
            .checked_add(read as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "verified size overflow"))?;
        if verified_bytes > request.expected_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staged content is too large",
            ));
        }
        hasher.update(&buffer[..read]);
    }
    let digest = *hasher.finalize().as_bytes();
    if verified_bytes != request.expected_size || digest != request.expected_blake3 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staged content verification failed",
        ));
    }
    Ok(VerificationEvidence {
        verified_bytes,
        blake3: digest,
    })
}
