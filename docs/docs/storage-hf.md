---
description: "Configure Lakekeeper Warehouses on Hugging Face Storage Buckets: parameters, access tokens, HF system identities and the engines that read hf:// locations."
---

# Hugging Face Storage Buckets

The `hf` storage profile backs Warehouses with a [Hugging Face Storage Bucket](https://huggingface.co/docs/hub/storage-buckets). Table locations use `hf://buckets/<namespace>/<bucket>`. Lakekeeper reads, writes, lists and deletes objects through the Hugging Face Hub API. The profile vends no credentials and does not support remote signing.

A Bucket holds objects outside of a git repository, so a write or a delete is a single request. Use a Bucket and not a model, dataset or Space: those are git repositories and record one commit per write, and the profile rejects them.

## Configuration Parameters

| Parameter        | Type    | Required | Default               | Description  |
|------------------|---------|----------|-----------------------|--------------|
| `bucket`         | String  | Yes      | -                     | Repository id of the Bucket, `<namespace>/<name>`. |
| `key-prefix`     | String  | No       | None                  | Subpath in the Bucket to use for this warehouse. |
| `storage-layout` | Object  | No       | `{"type": "default"}` | Controls how namespace and tabular directories are structured under the warehouse base location. See [Storage Layout](storage-layout.md). |

## Credentials

The `storage-credential` of a Hugging Face Warehouse has `"type": "hf"` and one of these `credential-type` values:

| `credential-type` | Use for |
|---|---|
| `access-token` | A Hugging Face user access token, see [Access Token](#access-token) |
| `system-identity` | The token the Lakekeeper process runs with, see [System Identity](#system-identity) |

Either way, the token needs write access to the Bucket. A [fine-grained token](https://huggingface.co/docs/hub/security-tokens) that grants only the Bucket keeps the token a client of the Warehouse could not widen. Lakekeeper writes Iceberg metadata and manifests, so read access alone is not enough to create tables.

### Access Token

```json
{
  "warehouse-name": "hf_dev",
  "storage-profile": {
    "type": "hf",
    "bucket": "my-org/my-bucket",
    "key-prefix": "warehouse"
  },
  "storage-credential": {
    "type": "hf",
    "credential-type": "access-token",
    "token": "hf_..."
  }
}
```

### System Identity

!!! warning
    Enabling Hugging Face system identities grants Lakekeeper access to every repository the token can write. Carefully review and limit the permissions of the token to avoid unintended access to sensitive resources. Additionally, limit Warehouse creation permissions in Lakekeeper to users who are authorized to access all locations that the system identity can access.

With a system identity, Lakekeeper uses the token of the environment it runs in: the `HF_TOKEN` environment variable, or the token file that `hf auth login` writes, which is `$HF_TOKEN_PATH` if set and `$HF_HOME/token` otherwise. The feature is disabled by default and must be enabled server-wide:

```bash
LAKEKEEPER__ENABLE_HF_SYSTEM_CREDENTIALS=true
```

Then create the Warehouse with:

```json
{
  "storage-credential": {
    "type": "hf",
    "credential-type": "system-identity"
  }
}
```

The private Hub of an Enterprise organization is named by `HF_ENDPOINT`, which falls back to `https://huggingface.co`.

## Network

Lakekeeper needs a direct network connection on port 443 to the Hugging Face Hub endpoint. Object data transfers go to the Xet storage that the Hub names, which is a second host. The image needs a CA certificate bundle, see [SSL Dependencies](configuration.md#ssl-dependencies).

## Clients

Lakekeeper vends no credentials for this storage, because the Hub has no API that narrows a token to a path. A client reads and writes the table with its own access token, which it passes to its file IO layer.

Query engines that read `hf://` locations with their own token:

| Client | How it reads `hf://` |
|---|---|
| [PyIceberg](https://py.iceberg.apache.org/configuration#fileio) | `FsspecFileIO`, which picks `HfFileSystem` for the `hf` scheme |
| [DuckDB](https://huggingface.co/docs/hub/storage-buckets-access) | The `hf` extension for writes, `httpfs` for reads |
| Rust engines on `iceberg-rust` | OpenDAL's `hf` service |

Spark, Trino, Flink and other engines that only read S3 do not read `hf://`. Point them at the [S3-compatible gateway](https://huggingface.co/docs/hub/storage-buckets-s3) of the Bucket instead, which speaks the S3 API for the same objects.

## Limitations

- Lakekeeper lists, reads and writes current objects only. A Bucket keeps no object versions, so `undrop` and version reads are not available for tables on this storage.
- [LoQE](engines.md#loqe) does not read this storage: a browser has no Hugging Face token.
- Storage validation runs the direct read and write checks and reports the credential-vending checks as skipped, because the profile vends nothing.

## Updating the Storage Profile

`bucket` and `key-prefix` cannot change on `update-storage-profile`. An update that omits `storage-layout` keeps the current layout.
