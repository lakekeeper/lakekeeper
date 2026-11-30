use bytes::{BufMut as _, Bytes, BytesMut};

use crate::{
    ErrorKind, IOError, LakekeeperFileWrite, LakekeeperStorage, WriteError, WriteOutcome,
    hf::HfStorage,
};

/// Buffers the chunks of one file and hands them to [`HfStorage::write`] when it is closed.
///
/// The service takes a file as one body, so a chunk cannot go to storage on its own. Every
/// caller that needs a writer writes metadata files, which are small enough to hold.
#[derive(Debug)]
pub(crate) struct HfFileWrite {
    storage: HfStorage,
    path: String,
    buffer: BytesMut,
    closed: bool,
}

impl HfFileWrite {
    pub(crate) fn new(storage: HfStorage, path: String) -> Self {
        Self {
            storage,
            path,
            buffer: BytesMut::new(),
            closed: false,
        }
    }

    fn ensure_open(&self) -> Result<(), WriteError> {
        if self.closed {
            return Err(WriteError::IOError(IOError::new(
                ErrorKind::ConditionNotMatch,
                "Cannot write to closed writer",
                self.path.clone(),
            )));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl LakekeeperFileWrite for HfFileWrite {
    async fn write(&mut self, bytes: Bytes) -> Result<(), WriteError> {
        self.ensure_open()?;
        self.buffer.put(bytes);
        Ok(())
    }

    async fn close(&mut self) -> Result<WriteOutcome, WriteError> {
        self.ensure_open()?;
        // Closed before the write is awaited: a caller that drops this future mid-upload has
        // still handed over its chunks, and must not be able to append more to a second one.
        self.closed = true;
        let bytes = self.buffer.split().freeze();
        self.storage.write(&self.path, bytes).await
    }
}
