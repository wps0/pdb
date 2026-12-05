use prost::Message;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;

use crate::errors;

// Assumption: exclusive write access to the underlying file.
pub struct AtomicFile {
    path: PathBuf,
    tmp_path: PathBuf,

    parent_dir: File,
}

impl AtomicFile {
    pub async fn new(path: PathBuf) -> std::io::Result<Self> {
        if path.parent().is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "path has no parent directory",
            ));
        }
        tokio::fs::create_dir_all(path.parent().unwrap()).await?;
        let parent_dir = File::open(path.parent().unwrap()).await?;

        let mut tmp_path = path.clone();
        tmp_path.as_mut_os_string().push(".tmp");

        Ok(Self {
            path,
            tmp_path,
            parent_dir,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn read(&self) -> std::io::Result<Vec<u8>> {
        tokio::fs::read(&self.path).await
    }

    pub async fn write(&self, buf: &[u8]) -> std::io::Result<()> {
        let mut tmp = File::create(&self.tmp_path).await?;
        tmp.write_all(buf).await?;
        tmp.sync_data().await?;
        drop(tmp);

        tokio::fs::rename(&self.tmp_path, &self.path).await?;
        self.parent_dir.sync_data().await
    }
}

pub struct ProtoFile<M> {
    file: AtomicFile,
    _phantom_m: PhantomData<M>,
}

impl<M: Message + Default> ProtoFile<M> {
    pub async fn new(path: &Path) -> std::io::Result<Self> {
        Ok(Self {
            file: AtomicFile::new(path.to_path_buf()).await?,
            _phantom_m: PhantomData,
        })
    }
    pub fn path(&self) -> &Path {
        self.file.path()
    }
    pub async fn read(&self) -> std::io::Result<M> {
        let contents = self.file.read().await?;
        M::decode(contents.as_slice()).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, e)
        })
    }
    pub async fn write(&self, msg: &M) -> errors::Result<()> {
        self.file.write(&msg.encode_to_vec()).await?;
        Ok(())
    }
}
