---
description: "How Lakekeeper Warehouses store data: storage profiles and credentials, the supported object stores (S3, STACKIT, ADLS, OneLake, GCS), table locations, credential vending, remote signing and CORS."
---

# Storage

Each Warehouse stores its data in one location, described by the Warehouse's storage profile. Lakekeeper accesses that location with the Warehouse's storage credential and gives query engines access to the tables in it. Profile and credential are set when the Warehouse is created, and Lakekeeper [validates](#validating-a-storage-configuration) them before it saves them.

## Supported Storage

<a id="configuration-parameters"></a>

Each storage has its own page with its configuration parameters, credentials and setup steps:

| Storage | Profile `type` | Vended credentials | Remote signing | System identity | [SQL page](engines.md#sql) |
|---|---|---|---|---|---|
| [S3](storage-s3.md): AWS, S3-compatible storage, Cloudflare R2, Alibaba Cloud OSS | `s3` | STS, where the storage offers it | Yes | AWS | Yes |
| [STACKIT Object Storage](storage-stackit.md) | `stackit` | STS on a credentials group | Yes | No | Yes |
| [Azure Data Lake Storage Gen2](storage-adls.md) | `adls` | SAS tokens | No | Yes | Read-only |
| [OneLake (Microsoft Fabric)](storage-onelake.md) | `onelake` | User-delegated SAS tokens | No | Yes | No |
| [Google Cloud Storage](storage-gcs.md) | `gcs` | Downscoped STS tokens | No | Yes | Yes |

A system identity is the identity the Lakekeeper process runs as, such as an instance profile or a managed identity. Warehouses that use it need no stored credential; each storage page explains how to enable it.

The SQL page reads storage only with vended credentials, because DuckDB does not support remote signing.

## Locations

Table and view locations must use the scheme of the Warehouse's storage, which most query engines expect. Lakekeeper assigns it to tables created without a location. A location the client provides must use it, or one of the alternative schemes below when `allow-alternative-protocols` is enabled.

| Storage | Scheme | With `allow-alternative-protocols` |
|---|---|---|
| S3 and STACKIT | `s3://` | S3 also accepts `s3a://` and `s3n://` |
| ADLS and OneLake | `abfss://` | ADLS also accepts `wasbs://` |
| GCS | `gs://` | - |

Alternative protocols are meant for registering legacy Hadoop-based tables. Tables with `s3a://` paths are not accessible outside the Java ecosystem.

Registering a table or a view adopts a metadata file that already exists in storage. The metadata file and the location of the table or view must be inside the Warehouse's storage location. They do not need to be inside the location of the namespace, so a table or view that comes from another catalog keeps its paths. Because these files can be anywhere in the Warehouse's storage, registering needs a right on the Warehouse: `register_table` for tables and `register_view` for views, in addition to the right to create in the namespace. With OpenFGA, both come with `modify` on the Warehouse. If authentication is enabled, Lakekeeper refuses to register a view from a metadata file that holds an owner property, such as `trino.run-as-owner`, that names the user a query engine runs the view as. See [Registering DEFINER Views](./view-security.md#registering-definer-views).

## How Clients Access Data

Lakekeeper gives query engines access to table data in one of two ways:

- **Vended credentials**: Lakekeeper issues temporary credentials and returns them with the table. It downscopes them to the table's location and ensures that no two table locations in a Warehouse overlap.
- **Remote signing** (S3 and STACKIT): the client sends the headers of each S3 request to Lakekeeper's sign endpoint. Lakekeeper checks that the request is allowed, signs it with its own credentials and returns the signature headers. The client then sends the request to the storage itself.

Views get neither: Lakekeeper returns no storage credentials and no storage settings with a View. Query engines load each Table that a View uses and read it with the access that Lakekeeper gives for that Table.

Clients choose with the `X-Iceberg-Access-Delegation` header, which takes the Iceberg REST values `vended-credentials` and `remote-signing`, plus Lakekeeper's `client-managed`:

- `client-managed` returns neither credentials nor signing information, so the client uses its own credentials.
- `vended-credentials` or `remote-signing` uses that method if the storage profile enables it.
- With both values or no header, Lakekeeper vends credentials if the profile enables it, and falls back to remote signing otherwise.
- A profile that disables both returns no credentials, whatever the header says.

What a client may do with the files depends on its privileges on the table or generic table. A client that may read and write gets credentials for reading, writing and deleting. A client that may only read gets read-only credentials. A client that may not read gets no credentials, even if it may write, because write credentials can also read. Loading a table or generic table, their credentials endpoints, creating a table and registering a table all follow this rule. With remote signing, Lakekeeper checks each request instead: reads need the read privilege, writes and deletes need the write privilege. Lakekeeper offers remote signing to clients that may read, so grant the write privilege together with the read privilege.

If a client does not implement the method Lakekeeper offers — DuckDB, for example, does not support remote signing — it needs its own storage credentials. For S3, region, endpoint and path-style settings are still returned in the table `config`, but no `storage-credentials` entry is returned.

### Disabling Credential Vending and Remote Signing

Each storage profile turns the methods on or off for its Warehouse. Disabled methods are never offered to clients, whatever the request headers say:

| Storage | Credential vending | Remote signing |
|---|---|---|
| S3 and STACKIT | `sts-enabled` | `remote-signing-enabled` |
| ADLS and OneLake | `sas-enabled` | - |
| GCS | `sts-enabled` | - |

Remote signing applies to [Generic Tables](./generic-tables.md) as well as Iceberg tables.

Remote signing keeps a client inside its table only if the object store checks every part of a signed request, as AWS S3 and Garage do. MinIO, SeaweedFS, and Ceph RGW before versions 19.2.6 and 20.2.4 or with `rgw_sigv4_insecure` enabled do not. On these stores a client can change a request after it was signed, for example to copy data from another table into its own or to delete files outside its table. Use vended credentials with these stores.

## CORS

The [SQL page](engines.md#sql), the in-browser query console, reads and writes table data directly from object storage, so the bucket must return a CORS (Cross-Origin Resource Sharing) policy that allows requests from the Lakekeeper origin. This applies to S3, STACKIT, Google Cloud Storage and ADLS, which the SQL page only reads; the SQL page does not support OneLake. It also applies only when the Warehouse vends credentials, because the SQL page cannot use remote signing. [Storage validation](storage-validation.md) reports a `cors-origin-allowed` warning when the Lakekeeper origin is not allowed.

Each storage page has the policy and how to apply it: [S3](storage-s3.md#cors), [STACKIT](storage-stackit.md#cors), [Google Cloud Storage](storage-gcs.md#cors), [ADLS](storage-adls.md#cors).

## Storage Layout

The storage layout controls how namespace and table directories are structured under the Warehouse location. It is set with the `storage-layout` field of the storage profile; see [Storage Layout](storage-layout.md).

## Changing Storage Settings

Settings such as token lifetimes can be changed later without sending the credential again. Lakekeeper keeps the stored credential and checks storage access with it before it saves the change. A request names only the settings to change: every other setting keeps its stored value.

These settings can be changed this way:

| Storage | Settings |
|---|---|
| S3 | `sts-enabled`, `sts-token-validity-seconds`, `sts-session-policy-principal`, `remote-signing-enabled`, `allow-object-tagging`, `allow-alternative-protocols`, `push-s3-delete-disabled`, `storage-layout` |
| STACKIT | `sts-enabled`, `sts-token-validity-seconds`, `remote-signing-enabled`, `push-s3-delete-disabled`, `storage-layout` |
| ADLS | `sas-enabled`, `sas-token-validity-seconds`, `allow-alternative-protocols`, `storage-layout` |
| OneLake | `sas-enabled`, `sas-token-validity-seconds`, `storage-layout` |
| GCS | `sts-enabled`, `storage-layout` |

A request can set `null` for `storage-layout`, `sas-token-validity-seconds`, `sts-session-policy-principal`, `allow-object-tagging` and, on S3 only, `allow-alternative-protocols`. This resets the setting to its default. Every other setting refuses `null`.

On S3, a settings change keeps `sts-enabled` at `true` for a Cloudflare R2 or Alibaba Cloud OSS credential.

Other fields, such as the endpoint or a role to assume, change only with a full update of the storage profile that includes the credential. Some fields, such as the bucket, cannot change at all: each storage page lists them. The [Management API reference](./api/management.md) describes both requests: Update Storage Settings and Update Storage Profile.

## Validating a Storage Configuration

Creating a Warehouse or updating its storage fails if any storage or configuration check fails. The validation endpoints run the same checks without saving anything and report each one; see [Storage Validation](storage-validation.md).
