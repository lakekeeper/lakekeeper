---
level: none
---

**`privilege_source` has the new value `trusted_engine`.**

```text
privilege_source: "trusted_engine"
```

An authorization record carries it if the caller matched a trusted engine configured with `SKIP_AUTHORIZATION=true` and sent a request to the catalog API. Lakekeeper decides the caller's own actions in such a request without asking the authorizer, including actions that read or write data. The authorizer still decides the `assume_role` action and every action that is checked for another principal, for example the check of the user that an owner property names. Such a check names that principal in `authorizations[].for_principal`. A record with this value can carry a denial: an action on an object of another warehouse than the request's is denied. The value describes the caller, so every authorization record of the request carries it. A replay record carries it too. Operation records do not carry `privilege_source`. `actor` names the principal of the engine's token.

**What to do:** Accept the value `trusted_engine` in `privilege_source`. To find the actions that were allowed without the authorizer, select the records with this value and read the entries of `authorizations` whose `allowed` is `true`. Leave out every entry for the `assume_role` action and every entry whose `for_principal` names another principal than the caller: the authorizer decided those.
