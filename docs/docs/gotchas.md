---
description: "Common Lakekeeper problems and their causes: unexpected 403 responses, Helm and UI issues, and other frequently hit edge cases."
---

# Gotchas

## I got permissions but am still getting 403s

Lakekeeper does not always return 404s for missing objects. If you are getting 403s while having correct grants, it is likely that the object you are trying to access does not exist. This is a security feature to prevent information leakage.

## I'm using Helm and the UI seems to hang forever

Check out [our routing guide](./configuration.md#routing-and-base-url), both the catalog and UI create links pointing at the Lakekeeper instance. We use some heuristics by default and also offer a configuration escape hatch (`catalog.config.ICEBERG_REST__BASE_URI`).

### Examples

#### Local

```ssh
k port-forward services/my-lakekeeper 7777:8181
```

```yaml
catalog:
   # omitting the rest of the values
  config:
    # assuming that the catalog is forwarded to localhost:7777
    ICEBERG_REST__BASE_URI: "http://localhost:7777"
```

#### Public

```yaml
catalog:
   # omitting the rest of the values
  config:
    # assuming that the catalog is reachable at https://lakekeeper.example.com
    ICEBERG_REST__BASE_URI: "https://lakekeeper.example.com"
```

## Identifiers are case-insensitive

All entity names (Warehouses, Namespaces, Tables, Views, Roles) are case-insensitive. If you create a table named `MyTable`, querying for `mytable` or `MYTABLE` will find it. Attempting to create `mytable` in the same namespace where `MyTable` already exists will fail with a conflict error. See [Identifier Case Sensitivity](./concepts.md#identifier-case-sensitivity) for details.

## I'm using Postgres <15 and the Lakekeeper database migrations fail with syntax error

```
Caused by:
0: error returned from database: syntax error at or near "NULLS"
1: syntax error at or near "NULLS"
```

Lakekeeper is currently compatible with Postgres >= 15 since we rely on `NULLS not distinct` which was added with PG 15.

## Lakekeeper does not start because the OpenFGA token endpoint uses http

If Lakekeeper authenticates to OpenFGA with client credentials, it sends the client secret to `LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT` and receives an access token from it. By default, Lakekeeper sends these only over `https`. If the token endpoint uses `http` and its host is not `localhost` or a loopback address (`127.0.0.0/8`, `::1`), Lakekeeper and `lakekeeper migrate` stop at startup with an error about the `http` token URL.

To fix it, serve the token endpoint of your identity provider over `https` and set `LAKEKEEPER__OPENFGA__TOKEN_ENDPOINT` to the `https` URL. If the certificate of the identity provider comes from your own certificate authority, add that certificate authority to the trusted certificates of the Lakekeeper container, or point `SSL_CERT_FILE` or `SSL_CERT_DIR` to it.

If the network already encrypts and authenticates the connection to the identity provider, for example a service mesh that enforces mutual TLS between Lakekeeper and the identity provider, set `LAKEKEEPER__OPENFGA__ALLOW_HTTP_TOKEN_ENDPOINT=true`. Lakekeeper then sends the client secret over `http`, without TLS. Our [examples](https://github.com/lakekeeper/lakekeeper/tree/main/examples) also set it, because they run on one machine and their identity provider serves only `http`.
