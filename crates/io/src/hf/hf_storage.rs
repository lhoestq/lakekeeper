use std::{
    collections::HashMap,
    future::Future,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use bytes::Bytes;
use futures::{StreamExt as _, stream::BoxStream};
use opendal::{Entry, Operator};

use crate::{
    DeleteBatchError, DeleteError, ErrorKind, FileInfo, IOError, InvalidLocationError,
    LakekeeperFileWrite, LakekeeperStorage, ObjectRead, ReadError, RetryableError as _, WriteError,
    WriteOutcome, delete_not_found_is_ok, execute_with_parallelism,
    hf::{HfAuth, HfLocation, MAX_PAGE_SIZE, hf_error::parse_error, hf_writer::HfFileWrite},
};

/// Concurrent delete requests of one batch delete.
const DELETE_PARALLELISM: usize = 16;
/// Most repositories whose operator one storage instance keeps. A warehouse uses one.
const MAX_CACHED_REPOSITORIES: usize = 64;

/// Hugging Face Storage Bucket storage: object data and metadata through the Hub API.
#[derive(Clone)]
pub struct HfStorage {
    auth: HfAuth,
    /// One operator per repository. An operator holds an HTTP client, so it is built once and
    /// reused across requests.
    operators: Arc<Mutex<HashMap<String, Operator>>>,
}

impl std::fmt::Debug for HfStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HfStorage").finish_non_exhaustive()
    }
}

impl HfStorage {
    #[must_use]
    pub fn new(auth: HfAuth) -> Self {
        Self {
            auth,
            operators: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// The operator of `repo_id`, built on first use.
    fn operator(&self, repo_id: &str) -> Result<Operator, IOError> {
        let mut operators = self.lock();
        if let Some(operator) = operators.get(repo_id) {
            return Ok(operator.clone());
        }

        let operator = crate::hf::build_operator(repo_id, &self.auth)
            .map_err(|err| parse_error(err, &format!("hf://buckets/{repo_id}")))?;
        if operators.len() >= MAX_CACHED_REPOSITORIES {
            operators.clear();
        }
        operators.insert(repo_id.to_string(), operator.clone());
        Ok(operator)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Operator>> {
        // The guarded section cannot panic, so a poisoned lock holds consistent data.
        self.operators
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Send a request, retrying errors that [`RetryableError::should_retry`] marks temporary.
async fn with_retry<T, F, Fut>(location: &HfLocation, send: F) -> Result<T, IOError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = opendal::Result<T>>,
{
    let result = tryhard::retry_fn(|| async {
        match send().await {
            Ok(response) => Ok(Ok(response)),
            Err(error) => {
                let error = parse_error(error, location.as_str());
                if error.should_retry() {
                    Err(error)
                } else {
                    Ok(Err(error))
                }
            }
        }
    })
    .retries(3)
    .exponential_backoff(std::time::Duration::from_millis(100))
    .max_delay(std::time::Duration::from_secs(10))
    .await;
    // The outer error is a temporary one the retries did not resolve.
    result.and_then(|inner| inner)
}

/// The metadata a listing entry or a stat reports, as [`FileInfo`].
fn file_info(
    repo_id: &str,
    path: &str,
    metadata: &opendal::Metadata,
) -> Result<FileInfo, InvalidLocationError> {
    let segments: Vec<&str> = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    let location = HfLocation::new(repo_id, &segments)?.into_location();
    Ok(FileInfo::new(
        metadata.last_modified().map(|last_modified| {
            chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::from(last_modified))
        }),
        location,
        Some(metadata.content_length()),
    )
    .with_e_tag(metadata.etag().map(ToString::to_string)))
}

/// Deletes one object of a batch delete, reporting a failure instead of ending the batch.
async fn delete_one(operator: Operator, location: HfLocation) -> Option<IOError> {
    let result = with_retry(&location, || operator.delete(location.path())).await;
    // Deleting an object that is already gone succeeds, as on the other backends.
    delete_not_found_is_ok(result).err()
}

#[async_trait::async_trait]
impl LakekeeperStorage for HfStorage {
    async fn delete(&self, path: &str) -> Result<(), DeleteError> {
        let location = HfLocation::try_from_str(path)?;
        let operator = self.operator(location.repo_id())?;
        delete_not_found_is_ok(with_retry(&location, || operator.delete(location.path())).await)?;
        Ok(())
    }

    async fn delete_batch(&self, paths: &[String]) -> Result<(), DeleteBatchError> {
        // Validate every location first so an invalid path fails the batch while all
        // objects are still present.
        let mut batch = Vec::with_capacity(paths.len());
        for path in paths {
            let location = HfLocation::try_from_str(path)?;
            batch.push((self.operator(location.repo_id())?, location));
        }

        // Futures stay lazy: `execute_with_parallelism` pulls them one at a time, so only
        // `DELETE_PARALLELISM` of them exist at once.
        let delete_futures = batch
            .into_iter()
            .map(|(operator, location)| delete_one(operator, location));
        let delete_stream = execute_with_parallelism(delete_futures, DELETE_PARALLELISM);
        tokio::pin!(delete_stream);

        while let Some(result) = delete_stream.next().await {
            let error = result.map_err(|join_err| {
                DeleteBatchError::IOError(
                    IOError::new_without_location(
                        ErrorKind::Unexpected,
                        format!("Task join error during batch delete: {join_err}"),
                    )
                    .with_context("Hugging Face batch delete"),
                )
            })?;
            if let Some(error) = error {
                return Err(DeleteBatchError::IOError(
                    error.with_context("Hugging Face batch delete"),
                ));
            }
        }
        Ok(())
    }

    async fn write(&self, path: &str, bytes: Bytes) -> Result<WriteOutcome, WriteError> {
        let location = HfLocation::try_from_str(path)?;
        let operator = self.operator(location.repo_id())?;
        let metadata =
            with_retry(&location, || operator.write(location.path(), bytes.clone())).await?;
        Ok(WriteOutcome {
            e_tag: metadata.etag().map(ToString::to_string),
            version: None,
        })
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn LakekeeperFileWrite>, WriteError> {
        Ok(Box::new(HfFileWrite::new(self.clone(), path.to_string())))
    }

    async fn read(&self, path: &str) -> Result<ObjectRead, ReadError> {
        // The size and the modification time of the object come from a separate `stat`: the
        // service reports them there and not next to the bytes.
        let info = self.metadata(path).await?;
        let bytes = self.read_single(path).await?;
        Ok(ObjectRead { bytes, info })
    }

    async fn read_single(&self, path: &str) -> Result<Bytes, ReadError> {
        let location = HfLocation::try_from_str(path)?;
        let operator = self.operator(location.repo_id())?;
        Ok(with_retry(&location, || operator.read(location.path()))
            .await?
            .to_bytes())
    }

    async fn read_range(&self, path: &str, range: Range<u64>) -> Result<Bytes, ReadError> {
        let location = HfLocation::try_from_str(path)?;
        let operator = self.operator(location.repo_id())?;
        Ok(with_retry(&location, || async {
            operator
                .read_with(location.path())
                .range(range.clone())
                .await
        })
        .await?
        .to_bytes())
    }

    async fn metadata(&self, path: &str) -> Result<FileInfo, ReadError> {
        let location = HfLocation::try_from_str(path)?;
        let operator = self.operator(location.repo_id())?;
        let metadata = with_retry(&location, || operator.stat(location.path())).await?;
        Ok(file_info(location.repo_id(), location.path(), &metadata)?)
    }

    async fn list(
        &self,
        path: &str,
        page_size: Option<usize>,
    ) -> Result<BoxStream<'_, Result<Vec<FileInfo>, IOError>>, InvalidLocationError> {
        let location = HfLocation::try_from_str(path)?;
        let repo_id = location.repo_id().to_string();
        let prefix = location.path().to_string();
        let operator = self.operator(&repo_id).map_err(|error| {
            InvalidLocationError::new(
                location.as_str().to_string(),
                format!("Cannot list a Hugging Face repository without a client: {error}"),
            )
        })?;
        let page_size = page_size
            .filter(|size| *size > 0)
            .map_or(MAX_PAGE_SIZE, |size| size.min(MAX_PAGE_SIZE));

        // The listing request runs inside the stream: its failure is an `IOError` of the
        // first page, not a reason to reject the location.
        let stream = async_stream::stream! {
            let lister = match operator
                .lister_with(&prefix)
                .recursive(true)
                .await
            {
                Ok(lister) => lister,
                Err(error) => {
                    yield Err(parse_error(error, location.as_str()));
                    return;
                }
            };
            tokio::pin!(lister);

            loop {
                let mut page = Vec::with_capacity(page_size.min(1024));
                while page.len() < page_size {
                    match lister.next().await {
                        Some(Ok(entry)) => match listed_file_info(&repo_id, &location, &entry) {
                            None => {}
                            Some(Ok(file_info)) => page.push(file_info),
                            Some(Err(error)) => {
                                yield Err(error);
                                return;
                            }
                        },
                        Some(Err(error)) => {
                            yield Err(parse_error(error, location.as_str()));
                            return;
                        }
                        None => break,
                    }
                }
                if page.is_empty() {
                    return;
                }
                yield Ok(page);
            }
        };

        Ok(stream.boxed())
    }
}

/// The [`FileInfo`] of a listing entry, or `None` for a directory placeholder.
fn listed_file_info(
    repo_id: &str,
    location: &HfLocation,
    entry: &Entry,
) -> Option<Result<FileInfo, IOError>> {
    let metadata = entry.metadata();
    if !metadata.is_file() {
        return None;
    }
    Some(file_info(repo_id, entry.path(), metadata).map_err(|error| {
        IOError::new(
            ErrorKind::ConditionNotMatch,
            format!("Listing returned a path that is not a valid location: {error}"),
            location.as_str().to_string(),
        )
    }))
}
