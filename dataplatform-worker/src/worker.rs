use std::sync::Arc;

use crate::utils::aws::read_file;
use crate::utils::constants::*;
use crate::WorkerError;

use async_zip::base::write::ZipFileWriter;
use async_zip::{Compression, ZipEntryBuilder};
use aws_sdk_s3::Client;
use futures::stream::{self, StreamExt};
use futures::AsyncWriteExt;

#[tracing::instrument(level = "info", name = "processor", skip(client, other))]
pub async fn process(
    client: Arc<Client>,
    bucket: String,
    keys: Vec<String>,
    other: Vec<u8>,
    request_id: String,
) -> Result<Vec<u8>, WorkerError> {
    tracing::info!("start reading and zipping files");
    let mut zip_writer = ZipFileWriter::new(vec![]);

    let mut downloads = stream::iter(keys)
        .map(|key| {
            let client = client.clone();
            let bucket = bucket.clone();
            async move {
                let file_name = key.rsplit('/').next().unwrap_or_default().to_string();
                let result = read_file(client, bucket, key.clone()).await;
                (file_name, key, result)
            }
        })
        .buffer_unordered(MAX_ASYNC_WORKERS);

    while let Some((file_name, key, result)) = downloads.next().await {
        match result {
            Ok(data) => {
                let builder = ZipEntryBuilder::new(file_name.into(), Compression::Deflate);
                let mut entry_writer = zip_writer.write_entry_stream(builder).await?;
                entry_writer.write_all(&data).await?;
                entry_writer.close().await?;
            }
            Err(e) => {
                tracing::error!("Failed to read file {key}: {e:?}");
            }
        }
    }

    // Add JSON query result at the end
    {
        let builder = ZipEntryBuilder::new(
            format!("query-result-{request_id}.json").into(),
            Compression::Deflate,
        );
        let mut entry_writer = zip_writer.write_entry_stream(builder).await?;
        entry_writer.write_all(&other).await?;
        entry_writer.close().await?;
    }

    let buffer = zip_writer.close().await?;
    Ok(buffer)
}
