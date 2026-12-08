use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures::{TryStreamExt, future::BoxFuture, stream};
use tokio::io::{AsyncRead, AsyncReadExt};
use xlb_core::{
    BlakeHash,
    chunks::{CAS_CHUNK_BYTES, CAS_INDEX_LIMIT, ChunkIndex, MODEL_INDEX_PREFIX, ModelIndex, positioned_value},
    image::is_digest_hex,
};
use xlb_s3::{CasBucket, Creation};

pub const ORIGIN_OBJECT_PREFIX: &str = "models/blake3/";

rust_fsm::state_machine! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    chunk_publication(Checking)

    Checking => {
        Found => Complete [Finish],
        Missing => Writing [Write],
    },
    Writing => {
        Stored => Complete [Finish],
        Conflict => Rechecking [Check],
    },
    Rechecking => {
        Found => Complete [Finish],
        Missing => Retry [RetryWrite],
    },
}

pub fn origin_object_key(blake3: &str) -> Result<String> {
    ensure!(is_digest_hex(blake3), "CAS origin requires a lowercase BLAKE3 content hash");
    Ok(format!("{ORIGIN_OBJECT_PREFIX}{blake3}"))
}

pub async fn object_stored(origin: &CasBucket, key: &str, size: u64) -> Result<bool> {
    Ok(origin.object_length(key).await? == Some(size))
}

pub(crate) async fn cas_chunk_stored(origin: &CasBucket, hash: BlakeHash, size: u64) -> Result<bool> {
    object_stored(origin, &origin_object_key(&hash.to_hex())?, size).await
}

pub async fn publish_cas_chunk(origin: &CasBucket, bytes: Bytes) -> Result<BlakeHash> {
    let (bytes, hash) = tokio::task::spawn_blocking(move || {
        let hash = BlakeHash::hash(&bytes);
        (bytes, hash)
    }).await?;
    store_cas_object(origin, origin_object_key(&hash.to_hex())?, bytes).await?;
    Ok(hash)
}

// [impl -> dsn~xlb-model-origin~3]
// [impl -> dsn~xlb-s3-transfers~1]
async fn store_cas_object(origin: &CasBucket, key: String, bytes: Bytes) -> Result<()> {
    let size = bytes.len() as u64;
    let check_object = || async {
        match origin.object_length(&key).await? {
            Some(length) if length == size => Ok(true),
            Some(length) => bail!("existing CAS object {key} is {length} bytes, not {size}"),
            None => Ok(false),
        }
    };
    use chunk_publication::{Input, Output, StateMachine};
    let mut machine = StateMachine::new();
    let mut payload = Some(bytes);
    let mut conflict = None;
    let mut event = if check_object().await? { Input::Found } else { Input::Missing };
    loop {
        event = match machine.consume(&event).expect("valid CAS publication transition") {
            Some(Output::Finish) => return Ok(()),
            Some(Output::Check) => if check_object().await? { Input::Found } else { Input::Missing },
            Some(Output::RetryWrite) => {
                return Err(anyhow::Error::new(conflict.expect("conditional write conflict"))
                    .context(format!("CAS object {key} conflicted with a write that did not complete")));
            }
            Some(Output::Write) => {
                match origin.create(&key, payload.take().expect("CAS payload is written once")).await? {
                    Creation::Stored => Input::Stored,
                    Creation::Conflict(error) => { conflict = Some(error); Input::Conflict },
                }
            },
            None => unreachable!("each CAS publication transition has an action"),
        };
    }
}

/// Publishes a model's CAS chunks, as many at once as the S3 transfer
/// manager's memory pool holds, and then its index.
// [impl -> dsn~xlb-fuse-snapshots~2]
pub fn publish_model_index(
    origin: &CasBucket, reader: impl AsyncRead + Unpin + Send + 'static, digest: &str, size: u64,
) -> BoxFuture<'static, Result<()>> {
    let origin = origin.clone();
    let digest = digest.to_owned();
    Box::pin(publish_index(origin, reader, digest, size))
}

async fn publish_index(origin: CasBucket, reader: impl AsyncRead + Unpin + Send, digest: String, size: u64) -> Result<()> {
    ensure!(is_digest_hex(&digest), "model index requires a BLAKE3 digest");
    let window = origin.chunk_window();
    let ranges: Vec<_> = stream::try_unfold((reader, size), move |(mut reader, remaining)| {
        async move {
            if remaining == 0 {
                ensure!(reader.read(&mut [0]).await? == 0, "model exceeds its indexed size");
                return Ok::<_, anyhow::Error>(None);
            }
            let length = remaining.min(CAS_CHUNK_BYTES) as usize;
            let mut chunk = vec![0; length];
            reader.read_exact(&mut chunk).await.context("read model CAS chunk")?;
            Ok(Some(((size - remaining, Bytes::from(chunk)), (reader, remaining - length as u64))))
        }
    }).map_ok(|(offset, bytes)| {
        let origin = origin.clone();
        async move {
            let value = if size > CAS_CHUNK_BYTES {
                let payload = bytes.clone();
                Some(tokio::task::spawn_blocking(move || positioned_value(offset, &payload)).await?)
            } else { None };
            let hash = publish_cas_chunk(&origin, bytes).await?;
            Ok((hash, value))
        }
    })
        .try_buffered(window).try_collect().await?;
    let (chunks, values): (Vec<_>, Vec<_>) = ranges.into_iter().unzip();
    let layout = ChunkIndex { chunks, size_bytes: size };
    let index = ModelIndex { layout, chaining_values: values.into_iter().flatten().collect() };
    store_model_index(&origin, &digest, &index).await
}

pub async fn store_model_index(origin: &CasBucket, digest: &str, index: &ModelIndex) -> Result<()> {
    ensure!(is_digest_hex(digest), "model index requires a BLAKE3 digest");
    ensure!(index.matches_root(BlakeHash::from_hex(digest)?), "origin model differs from its BLAKE3 digest or size");
    ensure!(index.layout.chunks.len() < 2 || !index.chaining_values.is_empty(), "new multi-chunk indexes require BLAKE3 subtree values");
    let encoded = serde_json::to_vec(index)?;
    ensure!(encoded.len() <= CAS_INDEX_LIMIT, "model CAS index exceeds its read limit");
    let key = format!("{MODEL_INDEX_PREFIX}{digest}");
    if matching_model_index(origin, &key, index).await? { return Ok(()); }
    match origin.create(&key, Bytes::from(encoded)).await? {
        Creation::Stored => Ok(()),
        Creation::Conflict(error) => {
            if matching_model_index(origin, &key, index).await? { Ok(()) } else { Err(error.into()) }
        }
    }
}

async fn matching_model_index(origin: &CasBucket, key: &str, expected: &ModelIndex) -> Result<bool> {
    let Some(bytes) = origin.read_bounded(key, CAS_INDEX_LIMIT).await? else { return Ok(false) };
    if serde_json::from_slice::<ModelIndex>(&bytes).is_ok_and(|index| {
        index.layout == expected.layout
            && (index.chaining_values.is_empty() || index.chaining_values == expected.chaining_values)
    }) {
        Ok(true)
    } else {
        bail!("existing model CAS index {key} differs from verified chunks")
    }
}
