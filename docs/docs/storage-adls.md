---
description: "Configure Lakekeeper Warehouses on Azure Data Lake Storage Gen2: parameters, App Registration and storage account setup, SAS vended credentials and Azure system identities."
---

# Azure Data Lake Storage Gen2

The `adls` storage profile backs Warehouses with an Azure Data Lake Storage Gen2 storage account. Table locations use `abfss://`. Lakekeeper vends SAS tokens to clients; ADLS has no remote signing. The [SQL page](engines.md#sql) reads ADLS but does not write it.

## Configuration Parameters

| Parameter                     | Type    | Required | Default                             | Description |
|-------------------------------|---------|----------|-------------------------------------|-----|
| `account-name`                | String  | Yes      | -                                   | Name of the Azure storage account. |
| `filesystem`                  | String  | Yes      | -                                   | Name of the ADLS filesystem, in blob storage also known as container. |
| `sas-enabled`                 | Boolean | No       | `true`                              | Whether to enable SAS (Shared Access Signature) token generation for Azure Data Lake Storage. When disabled, clients cannot use vended credentials for this storage profile. |
| `key-prefix`                  | String  | No       | None                                | Subpath in the filesystem to use. |
| `allow-alternative-protocols` | Boolean | No       | `false`                             | Whether to allow `wasbs://` in locations in addition to `abfss://`. This is disabled by default and should only be enabled for migrating legacy Hadoop-based tables via the register endpoint. |
| `host`                        | String  | No       | `dfs.core.windows.net`              | The host to use for the storage account. |
| `authority-host`              | URL     | No       | `https://login.microsoftonline.com` | The authority host to use for authentication. |
| `sas-token-validity-seconds`  | Integer | No       | `3600`                              | The validity period of the SAS token in seconds. |
| `storage-layout`              | Object  | No       | `{"type": "default"}`               | Controls how namespace and tabular directories are structured under the warehouse base location. See [Storage Layout](storage-layout.md). |

## Credentials

The `storage-credential` of an ADLS Warehouse has `"type": "az"` and one of these `credential-type` values:

| `credential-type` | Use for |
|---|---|
| `client-credentials` | An App Registration (service principal) with `client-id`, `client-secret` and `tenant-id`, see [Setup](#setup) |
| `shared-access-key` | The storage account's access key, in `key` |
| `azure-system-identity` | The managed identity of the Lakekeeper process, see [Azure System Identity](#azure-system-identity) |

## Setup

An ADLS Warehouse needs two Azure objects: the storage account, and an App Registration that Lakekeeper uses to access it and to delegate access to query engines.

First, create the App Registration:

1. Create a new "App Registration".
    - **Name**: any; in this example `Lakekeeper Warehouse (Development)`
    - **Redirect URI**: leave empty
2. Once it is created, select "Manage" → "Certificates & secrets" and create a "New client secret". Note down the secret's "Value".
3. On the App Registration's "Overview" page, note down the `Application (client) ID` and the `Directory (tenant) ID`.

Next, create a storage account with "Enable hierarchical namespace" selected in the "Advanced" section. For an existing storage account, check that its "Overview" page shows "Hierarchical namespace: Enabled". There are no other requirements. Note down the storage account's name. Then create the container that holds the data, and grant the App Registration access:

1. Open the storage account and select "Data storage" → "Containers". Add a new container; we call it `warehouse-dev`.
2. Select "Access Control (IAM)" in the left menu and "Add role assignment". Grant the `Storage Blob Data Contributor` and `Storage Blob Delegator` roles to the `Lakekeeper Warehouse (Development)` App Registration.

Now create the Warehouse through the UI or with a POST request to `/management/v1/warehouse`:

- **client-id**: the `Application (client) ID` of the App Registration
- **client-secret**: the "Value" of its client secret
- **tenant-id**: the `Directory (tenant) ID`
- **account-name**: the name of the storage account
- **filesystem**: the name of the container (Azure also calls it filesystem), `warehouse-dev` in our example

```json
{
  "warehouse-name": "azure_dev",
  "delete-profile": { "type": "hard" },
  "storage-credential": {
    "type": "az",
    "credential-type": "client-credentials",
    "client-id": "...",
    "client-secret": "...",
    "tenant-id": "..."
  },
  "storage-profile": {
    "type": "adls",
    "account-name": "...",
    "filesystem": "warehouse-dev"
  }
}
```

## Azure System Identity

!!! warning
    Enabling Azure system identities allows Lakekeeper to access any storage location that the managed identity has permissions for. To minimize security risks, ensure the managed identity is restricted to only the necessary resources. Additionally, limit Warehouse creation permission in Lakekeeper to users who are authorized to access all locations that the system identity can access.

With a system identity, Lakekeeper authenticates to ADLS with the managed identity of the virtual machine or application it runs on, and Warehouses are created without explicit credentials. The feature is disabled by default and must be enabled server-wide:

```bash
LAKEKEEPER__ENABLE_AZURE_SYSTEM_CREDENTIALS=true
```

Grant the managed identity access to the storage account and container, for example the `Storage Blob Data Contributor` and `Storage Blob Delegator` roles as in [Setup](#setup). Then create the Warehouse with:

```json
{
  "storage-credential": {
    "type": "az",
    "credential-type": "azure-system-identity"
  }
}
```

## CORS

The [SQL page](engines.md#sql) needs a [CORS policy](storage.md#cors) on the storage account to read from the browser. Azure applies the Blob service's CORS rules to the Data Lake endpoint too, so set them there: in the Azure portal, open the storage account, select "Settings" → "Resource sharing (CORS)", and add a rule on the **Blob service** tab:

| Field | Value |
|---|---|
| Allowed origins | The origin where your Lakekeeper instance is hosted, e.g. `https://lakekeeper.example.com` |
| Allowed methods | `GET`, `HEAD` |
| Allowed headers | `*` |
| Exposed headers | `*` |
| Max age | `3600` |

## Path Restrictions

Azure drops a dot at the end of a path segment, so `abfss://…/sales.` and `abfss://…/sales` name the same folder. Lakekeeper therefore refuses a location with a path segment that ends with a dot, also when spaces follow the dot. This applies to the `key-prefix` (the `directory-rel-path` on OneLake), to the `location` of a namespace, and to the location of a table, view or generic table, in ADLS and OneLake warehouses. With a [storage layout](storage-layout.md), the same applies to the path segments that the layout builds from names and templates: under the tabular template `{name}`, the table `t.` is refused, and under `{name}-{uuid}` it is not. A dot inside a segment, as in `v1.2` or `.hidden`, is allowed. On ADLS, an encoded dot, as in `t%2E`, is allowed too: Lakekeeper keeps `%2E` as written, and Azure stores it as part of the name. OneLake refuses every `%` in a path segment.

Earlier releases accepted such locations. On ADLS, SAS tokens never worked for them, so only clients with credentials of their own could write data files there, and Azure stored those files in the folder without the dot. After the upgrade Lakekeeper does not write metadata files there: commits fail, and so do loads when the warehouse vends SAS tokens. A drop with purge removes such a table from Lakekeeper, but the purge fails and leaves its files. A namespace with such a `location` keeps working, but a table created in it needs a location of its own.

To keep a table at such a location, move it to the location without the dot, before or after the upgrade:

1. Stop all writers to the table.
2. Register the table's current metadata file in an Iceberg catalog of your own that reaches the storage account with its own credentials, and run the Spark procedure [`rewrite_table_path`](https://iceberg.apache.org/docs/latest/spark-procedures/#rewrite_table_path) there, with the location without the dot as the target prefix.
3. Copy the rewritten files from the staging location to their targets. The data files are in place already.
4. Register the table in Lakekeeper again under its name, from the rewritten metadata file, with `overwrite` set. This replaces the old entry without deleting any file. Where grants are kept in the catalog database, as with Cedar, the grants on the table go with the old entry, and the caller of the register becomes its owner: [list them](grants.md) before this step and grant them again after it. Under OpenFGA the grants stay, because the table keeps its id.

Never drop the old table with purge before the upgrade: purging the location with the dot deletes the folder without it, which now holds the moved table. A drop purges unless it sets `purgeRequested=false`, and Spark's `DROP TABLE` sets nothing. To move the tables of such a namespace, create a new namespace, rename the tables into it, and move each of them as above: a rename keeps the location.

A warehouse with such a `key-prefix` has to be created again, and it is unavailable meanwhile:

1. Move every table to the prefix without the dot, up to step 3 above, and note its rewritten metadata file.
2. Note the namespaces with their properties, the definitions of views and generic tables, and the grants.
3. Drop every table, view and generic table with `purgeRequested=false` and `force=true`, so that no soft-deletion task blocks the warehouse deletion. Then drop the namespaces and delete the warehouse. A warehouse that still has namespaces cannot be deleted.
4. Create the warehouse at the prefix without the dot. Lakekeeper refuses it while the old warehouse exists in the same project, because both name the same folder.
5. Create the namespaces again without their old `location` property, so that Lakekeeper derives it from the new prefix. A location that you give a namespace, a view or a generic table must lie below the new prefix. Then register the tables, create the views and generic tables again, and grant again.

## Updating the Storage Profile

`filesystem`, `account-name`, `key-prefix`, `host` and `authority-host` cannot change on `update-storage-profile`. An update that omits `storage-layout` keeps the current layout.

To change settings without sending the credential again, see [Changing Storage Settings](storage.md#changing-storage-settings).
