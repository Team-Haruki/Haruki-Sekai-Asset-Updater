//! Writing exported files so that hard links to them keep their content.
//!
//! An exported file can be one of several names of the same data: regions share
//! what they have in common. Writing into it would change all of them, so a
//! file is always written beside its target and then takes the target's place.

use std::io;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;
use std::time::SystemTime;

use sha2::{Digest, Sha256};

/// A file on its way to `target`. Dropped without [`commit`](Self::commit), it
/// leaves nothing behind.
#[derive(Debug)]
pub struct PendingFile {
    temporary: PathBuf,
    target: PathBuf,
}

impl PendingFile {
    pub fn new(target: &Path) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        // A run that was killed may have left a link to a shared file, and this
        // one must not write into it. A process ID says little: in a container
        // it is always the same.
        static RUN: LazyLock<u128> = LazyLock::new(|| {
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
            now.unwrap_or_default().as_nanos()
        });

        // Encoders choose the container by the extension.
        let mut name = std::ffi::OsString::from(format!(
            ".tmp-{:x}-{}",
            *RUN,
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        if let Some(extension) = target.extension() {
            name.push(".");
            name.push(extension);
        }
        Self {
            temporary: target.with_file_name(name),
            target: target.to_path_buf(),
        }
    }

    /// Where to write the content.
    pub fn path(&self) -> &Path {
        &self.temporary
    }

    /// Puts the file into place. A target that already has this content stays
    /// the file it is, with its links and its time.
    pub fn commit(self) -> io::Result<()> {
        move_into_place(&self.temporary, &self.target)
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        // Also after a rename: one name of a file renamed onto another name of
        // the same file leaves both in place.
        let _ = std::fs::remove_file(&self.temporary);
    }
}

/// Gives a finished file its final name, unless the file of that name has the
/// same content already.
pub(crate) fn move_into_place(finished: &Path, target: &Path) -> io::Result<()> {
    if files_are_identical(finished, target).unwrap_or(false) {
        return std::fs::remove_file(finished);
    }
    std::fs::rename(finished, target)
}

/// Writes a file that is complete in memory, unless it is there already.
pub fn write_output_file(target: &Path, content: &[u8]) -> io::Result<()> {
    let same_length = std::fs::metadata(target)
        .is_ok_and(|current| current.is_file() && current.len() == content.len() as u64);
    if same_length && std::fs::read(target).is_ok_and(|current| current == content) {
        return Ok(());
    }
    let pending = PendingFile::new(target);
    std::fs::write(pending.path(), content)?;
    pending.commit()
}

/// Whether two files have the same bytes.
pub fn files_are_identical(left: &Path, right: &Path) -> io::Result<bool> {
    let (left, right) = (std::fs::File::open(left)?, std::fs::File::open(right)?);
    if left.metadata()?.len() != right.metadata()?.len() {
        return Ok(false);
    }
    let mut left = io::BufReader::with_capacity(COMPARE_BUFFER, left);
    let mut right = io::BufReader::with_capacity(COMPARE_BUFFER, right);
    let mut buffers = (vec![0; COMPARE_BUFFER], vec![0; COMPARE_BUFFER]);
    loop {
        let read = read_full(&mut left, &mut buffers.0)?;
        if read != read_full(&mut right, &mut buffers.1)? || buffers.0[..read] != buffers.1[..read]
        {
            return Ok(false);
        }
        if read == 0 {
            return Ok(true);
        }
    }
}

/// The length of a file and the SHA-256 of its content in hex.
pub fn hash_file(path: &Path) -> io::Result<(u64, String)> {
    let mut file = std::fs::File::open(path)?;
    let mut digest = Sha256::new();
    let mut size = 0;
    let mut buffer = vec![0; COMPARE_BUFFER];
    loop {
        let read = read_full(&mut file, &mut buffer)?;
        digest.update(&buffer[..read]);
        size += read as u64;
        if read < buffer.len() {
            return Ok((size, hex::encode(digest.finalize())));
        }
    }
}

const COMPARE_BUFFER: usize = 128 * 1024;

/// Fills the buffer unless the file ends, so that two reads of the same place
/// have the same length.
fn read_full(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::os::unix::fs::MetadataExt;

    use tempfile::tempdir;

    fn names(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_link_keeps_its_content_when_the_file_is_written_again() {
        let dir = tempdir().unwrap();
        let (ours, theirs) = (dir.path().join("ours.png"), dir.path().join("theirs.png"));
        write_output_file(&ours, b"first").unwrap();
        std::fs::hard_link(&ours, &theirs).unwrap();
        let inode = |path: &Path| std::fs::metadata(path).unwrap().ino();
        let same_file = || inode(&ours) == inode(&theirs);

        write_output_file(&ours, b"first").unwrap();
        assert!(same_file(), "unchanged content must not break the link");
        let pending = PendingFile::new(&ours);
        std::fs::write(pending.path(), b"first").unwrap();
        pending.commit().unwrap();
        assert!(same_file());

        write_output_file(&ours, b"other").unwrap();
        assert_eq!(std::fs::read(&ours).unwrap(), b"other");
        assert_eq!(std::fs::read(&theirs).unwrap(), b"first");
        assert_eq!(names(dir.path()), ["ours.png", "theirs.png"]);
    }

    #[test]
    fn a_file_that_is_not_committed_leaves_the_target_alone() {
        let dir = tempdir().unwrap();
        let target = dir.path().join("song.mp3");
        std::fs::write(&target, b"old").unwrap();
        let pending = PendingFile::new(&target);
        assert_eq!(pending.path().extension().unwrap(), "mp3");
        std::fs::write(pending.path(), b"half").unwrap();
        drop(pending);
        assert_eq!(std::fs::read(&target).unwrap(), b"old");
        assert_eq!(names(dir.path()), ["song.mp3"]);

        assert!(
            PendingFile::new(&target).commit().is_err(),
            "nothing written"
        );
        assert!(write_output_file(&dir.path().join("none/a"), b"a").is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"old");
    }

    #[test]
    fn files_are_compared_to_the_last_byte() {
        let dir = tempdir().unwrap();
        let file = |name: &str, content: &[u8]| {
            let path = dir.path().join(name);
            std::fs::write(&path, content).unwrap();
            path
        };
        let long = vec![7; COMPARE_BUFFER * 2 + 9];
        let mut changed = long.clone();
        *changed.last_mut().unwrap() = 8;
        let first = file("first", &long);
        assert!(files_are_identical(&first, &file("same", &long)).unwrap());
        assert!(!files_are_identical(&first, &file("changed", &changed)).unwrap());
        assert!(!files_are_identical(&first, &file("shorter", &long[1..])).unwrap());
        assert!(files_are_identical(&first, &dir.path().join("none")).is_err());

        let expected = (long.len() as u64, hex::encode(Sha256::digest(&long)));
        assert_eq!(hash_file(&first).unwrap(), expected);
        let whole_buffer = file("whole", &long[..COMPARE_BUFFER]);
        let expected = hex::encode(Sha256::digest(&long[..COMPARE_BUFFER]));
        assert_eq!(hash_file(&whole_buffer).unwrap().1, expected);
        assert!(hash_file(&dir.path().join("none")).is_err());
    }
}
