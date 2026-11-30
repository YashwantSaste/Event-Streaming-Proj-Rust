use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::Path;

use common::error::storage_error::StorageError;

const TEMPORARY_EXTENSION: &str = "tmp";

/// Small files that are replaced as a whole: a reader sees the old or the new content, never a mix.
pub struct AtomicFile;

impl AtomicFile {
    pub fn write(path: &Path, contents: &[u8]) -> Result<(), StorageError> {
        let failed =
            |error| StorageError::with_cause(format!("Failed to write {}", path.display()), error);
        let temporary_path = path.with_extension(TEMPORARY_EXTENSION);

        let mut temporary_file = File::create(&temporary_path).map_err(failed)?;
        temporary_file.write_all(contents).map_err(failed)?;
        temporary_file.sync_all().map_err(failed)?;
        drop(temporary_file);

        fs::rename(&temporary_path, path).map_err(failed)?;
        Self::make_rename_durable(path);
        Ok(())
    }

    pub fn read_if_present(path: &Path) -> Result<Option<Vec<u8>>, StorageError> {
        match fs::read(path) {
            Ok(contents) => Ok(Some(contents)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(StorageError::with_cause(
                format!("Failed to read {}", path.display()),
                error,
            )),
        }
    }

    /// Syncing the directory persists the rename on POSIX systems; where directories cannot be
    /// opened (Windows) the rename is already durable, so a failure here is not an error.
    fn make_rename_durable(path: &Path) {
        if let Some(directory) = path.parent().and_then(|parent| File::open(parent).ok()) {
            let _ = directory.sync_all();
        }
    }
}
