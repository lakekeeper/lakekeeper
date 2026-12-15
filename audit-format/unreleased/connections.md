---
level: minor
---

**Authorization records cover connections to external databases. Actions on an existing connection are recorded on the new entity type `connection`, with the field `connection_id`.**

New `action_name` values:

- On a project: `create_connection` and `list_connections`.
- On a connection: `get_metadata`, `include_in_list`, `rename`, `update_settings`, `update_connection_login` and `update_endpoint`.

`create_connection` carries `name`. `create_connection` and `update_endpoint` carry the endpoint the client asked for, in the new context keys `connection_type`, `host`, `port`, `database`, `tls_mode` and `root_certificate`, which is `true` when the client gave a root certificate to check the database's TLS certificate with. A record never carries the login or the certificate.

**What to do:** Accept the entity type `connection`, the entity field `connection_id` and the new context keys.
