---
level: none
---

**`privilege_source` has the new value `trusted_engine`.**

```text
privilege_source: "trusted_engine"
```

An authorization record carries it if the caller matched a trusted engine configured with `SKIP_AUTHORIZATION=true` and sent a request to the catalog API. Every action of such a request is allowed without asking the authorizer, including actions that read or write data. `actor` names the principal of the engine's token.

**What to do:** Accept the value `trusted_engine` in `privilege_source`. To find requests that were allowed without the authorizer, match it.
