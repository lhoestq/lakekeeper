#![allow(clippy::module_name_repetitions)]

use lakekeeper_io::{
    InvalidLocationError, Location,
    hf::{HfAuth, HfStorage, validate_repo_id},
};
use serde::{Deserialize, Serialize};
use veil::Redact;

use crate::{
    CONFIG, WarehouseId,
    api::{CatalogConfig, iceberg::supported_endpoints},
    service::storage::{
        error::{CredentialsError, UpdateError, ValidationError},
        storage_layout::StorageLayout,
    },
};

/// A Hugging Face Storage Bucket.
///
/// A bucket holds objects outside of a git repository, so Lakekeeper writes and deletes them
/// without creating a commit. Models, datasets and Spaces are git repositories and record one
/// commit per write, which is why this profile accepts buckets only.
#[derive(Debug, Hash, Eq, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub struct HfProfile {
    /// Repository id of the bucket, `<namespace>/<name>`.
    /// The warehouse location is `hf://buckets/<namespace>/<name>/<key-prefix>`.
    pub bucket: String,
    /// Subpath in the bucket to use.
    pub key_prefix: Option<String>,
    /// Storage layout for namespace and tabular paths.
    #[serde(default)]
    pub storage_layout: Option<StorageLayout>,
}

#[derive(Redact, Hash, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(tag = "credential-type", rename_all = "kebab-case")]
/// Hugging Face credentials
pub enum HfCredential {
    /// A Hugging Face user access token.
    ///
    /// A fine-grained token scoped to the bucket grants the least: Lakekeeper writes and
    /// deletes objects below the warehouse location.
    #[cfg_attr(feature = "open-api", schema(title = "HfCredentialAccessToken"))]
    AccessToken {
        #[redact(partial)]
        token: String,
    },

    /// The token configured on the system that runs Lakekeeper: the `HF_TOKEN` environment
    /// variable, or the token file written by `hf auth login`.
    #[cfg_attr(feature = "open-api", schema(title = "HfCredentialSystemIdentity"))]
    SystemIdentity {},
}

#[derive(Debug, Hash, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum HfCredentialType {
    /// A user access token
    AccessToken,
    /// The token configured on the system that runs Lakekeeper
    SystemIdentity,
}

impl HfProfile {
    /// Create a new Hugging Face storage client.
    ///
    /// # Errors
    /// Fails if the credential is disabled on this deployment.
    pub fn lakekeeper_io(&self, credential: &HfCredential) -> Result<HfStorage, CredentialsError> {
        let auth = HfAuth::try_from(credential.clone())?;
        Ok(HfStorage::new(auth))
    }

    /// Validate the profile.
    ///
    /// # Errors
    /// Fails if the repository id is invalid or the key prefix is too long.
    pub(super) fn normalize(&mut self) -> Result<(), ValidationError> {
        validate_repo_id(&self.bucket)?;
        self.normalize_key_prefix()
    }

    /// Validate the profile with credentials.
    ///
    /// # Errors
    /// Fails if the bucket or key prefix changed.
    pub fn update_with(self, mut other: Self) -> Result<Self, UpdateError> {
        if self.bucket != other.bucket {
            return Err(UpdateError::ImmutableField("bucket".to_string()));
        }

        if self.key_prefix != other.key_prefix {
            return Err(UpdateError::ImmutableField("key_prefix".to_string()));
        }

        if other.storage_layout.is_none() {
            other.storage_layout = self.storage_layout;
        }

        Ok(other)
    }

    #[must_use]
    #[allow(clippy::unused_self)]
    pub fn generate_catalog_config(&self, _: WarehouseId) -> CatalogConfig {
        CatalogConfig {
            defaults: std::collections::HashMap::new(),
            overrides: std::collections::HashMap::new(),
            endpoints: supported_endpoints().to_vec(),
            idempotency_key_lifetime: None,
        }
    }

    /// Base location of this storage profile.
    ///
    /// # Errors
    /// Can fail for un-normalized profiles.
    pub fn base_location(&self) -> Result<Location, InvalidLocationError> {
        let segments: Vec<&str> = self
            .key_prefix
            .as_deref()
            .map(|prefix| prefix.split('/').collect())
            .unwrap_or_default();
        let location = lakekeeper_io::hf::HfLocation::new(&self.bucket, &segments)?;
        Ok(location.into_location())
    }

    fn normalize_key_prefix(&mut self) -> Result<(), ValidationError> {
        if let Some(key_prefix) = self.key_prefix.as_mut() {
            *key_prefix = key_prefix.trim_matches('/').to_string();
            if key_prefix.starts_with(".well-known/acme-challenge/") {
                return Err(crate::service::storage::error::InvalidProfileError {
                    source: None,
                    reason: "Storage Profile `key_prefix` cannot start with `.well-known/acme-challenge/`.".to_string(),
                    entity: "key_prefix".to_string(),
                }
                .into());
            }
        }

        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.is_empty()
        {
            self.key_prefix = None;
        }

        // Hugging Face derives the path from the repository, so the prefix only has to leave
        // room for tables below it.
        if let Some(key_prefix) = self.key_prefix.as_ref()
            && key_prefix.len() > 896
        {
            return Err(crate::service::storage::error::InvalidProfileError {
                source: None,
                reason: "Storage Profile `key_prefix` must be less than 896 characters."
                    .to_string(),
                entity: "key_prefix".to_string(),
            }
            .into());
        }

        Ok(())
    }

    #[must_use]
    /// Check whether the location of this storage profile overlaps the given one.
    pub fn is_overlapping_location(&self, other: &Self) -> bool {
        if self.bucket != other.bucket {
            return false;
        }

        if self.key_prefix == other.key_prefix {
            return true;
        }

        match (&self.key_prefix, &other.key_prefix) {
            (Some(key_prefix), Some(other_key_prefix)) => {
                let kp1 = format!("{key_prefix}/");
                let kp2 = format!("{other_key_prefix}/");
                kp1.starts_with(&kp2) || kp2.starts_with(&kp1)
            }
            (None, _) | (_, None) => true,
        }
    }
}

impl TryFrom<HfCredential> for HfAuth {
    type Error = CredentialsError;

    fn try_from(credential: HfCredential) -> Result<Self, Self::Error> {
        if !CONFIG.enable_hf_system_credentials
            && matches!(credential, HfCredential::SystemIdentity {})
        {
            return Err(CredentialsError::Misconfiguration(
                "Hugging Face system identity credentials are disabled in this Lakekeeper deployment."
                    .to_string(),
            ));
        }

        Ok(match credential {
            HfCredential::AccessToken { token } => HfAuth::AccessToken { token },
            HfCredential::SystemIdentity {} => HfAuth::SystemIdentity {},
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile(bucket: &str, key_prefix: Option<&str>) -> HfProfile {
        HfProfile {
            bucket: bucket.to_string(),
            key_prefix: key_prefix.map(ToString::to_string),
            storage_layout: None,
        }
    }

    #[test]
    fn base_location_names_the_bucket() {
        let location = profile("my-org/my-bucket", Some("warehouse"))
            .base_location()
            .unwrap();
        assert_eq!(location.as_str(), "hf://buckets/my-org/my-bucket/warehouse");
    }

    #[test]
    fn base_location_without_a_prefix_is_the_repository_root() {
        let location = profile("my-org/my-bucket", None).base_location().unwrap();
        assert_eq!(location.as_str(), "hf://buckets/my-org/my-bucket");
    }

    #[test]
    fn normalize_strips_slashes_from_the_key_prefix() {
        let mut profile = profile("my-org/my-bucket", Some("/warehouse/"));
        profile.normalize().unwrap();
        assert_eq!(profile.key_prefix.as_deref(), Some("warehouse"));
    }

    #[test]
    fn normalize_rejects_an_invalid_bucket() {
        let mut profile = profile("my-org", None);
        assert!(profile.normalize().is_err());
    }

    #[test]
    fn profiles_of_the_same_bucket_overlap() {
        let prefix = profile("my-org/my-bucket", Some("a"));
        let nested = profile("my-org/my-bucket", Some("a/b"));
        let other = profile("my-org/my-bucket", Some("c"));
        let other_bucket = profile("my-org/other", Some("a"));
        assert!(prefix.is_overlapping_location(&nested));
        assert!(nested.is_overlapping_location(&prefix));
        assert!(!prefix.is_overlapping_location(&other));
        assert!(!prefix.is_overlapping_location(&other_bucket));
    }

    #[test]
    fn the_bucket_and_the_key_prefix_are_immutable() {
        let current = profile("my-org/my-bucket", Some("a"));
        let moved = profile("my-org/my-bucket", Some("b"));
        assert!(matches!(
            current.clone().update_with(moved),
            Err(UpdateError::ImmutableField(_))
        ));
        let other_bucket = profile("my-org/other", Some("a"));
        assert!(matches!(
            current.update_with(other_bucket),
            Err(UpdateError::ImmutableField(_))
        ));
    }

    #[test]
    fn base_location_is_parseable_back() {
        let location = profile("my-org/my-bucket", Some("warehouse"))
            .base_location()
            .unwrap();
        let parsed = lakekeeper_io::hf::HfLocation::try_from_location(&location).unwrap();
        assert_eq!(parsed.repo_id(), "my-org/my-bucket");
        assert_eq!(parsed.path(), "warehouse");
    }
}
