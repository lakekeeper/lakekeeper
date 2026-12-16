---
level: none
---

A bootstrap writes an authorization record on the server, allowed or refused, with the new `action_name` value `bootstrap`. A refused bootstrap records `action_forbidden`. A bootstrap of a server that is bootstrapped already is refused this way too, with the error `CatalogAlreadyBootstrapped`. A bootstrap that loses to a concurrent bootstrap is found only after its record: it gets an allowed record, then a refused one with the error `ConcurrentBootstrap`. A bootstrap whose server state cannot be read is refused with `internal_catalog_error`.
