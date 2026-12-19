---
description: "Where to start in the Lakekeeper documentation: install, concepts, storage, query engines, access control, production and configuration."
---

# Lakekeeper Documentation

Lakekeeper is an Apache Iceberg REST catalog. Start with the task you have:

- **Install Lakekeeper:** the [Getting Started Guide](../../getting-started.md) shows Docker Compose, the Helm chart for Kubernetes, a prebuilt binary and building from source. Then [bootstrap](bootstrap.md) the new server.
- **Understand the model:** [Concepts](concepts.md) explains projects, warehouses, namespaces, tables and views, and what happens when you drop one.
- **Store data:** [Storage](storage.md) explains how a warehouse uses S3, STACKIT, Azure Data Lake Storage, OneLake or Google Cloud Storage.
- **Connect a query engine:** [Query Engines](engines.md) shows how to connect Spark, Trino, DuckDB, PyIceberg and others.
- **Control access:** set up [authentication](authentication.md) with your identity provider, then choose an [authorization](authorization.md) backend.
- **Go to production:** work through the [Production Checklist](production.md).
- **Look up a setting:** the [Configuration](configuration.md) page is the reference for the server's environment variables.

Pages and sections with the <span class="lkp"></span> badge describe features of Lakekeeper Plus.
