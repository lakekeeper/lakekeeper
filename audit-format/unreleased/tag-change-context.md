---
level: minor
---

The authorization record of a request that sets or removes a tag names the tag, the change, and the tag's state before the request.

```text
manage_tags (action)   new keys: tag_name, column_name, tag_change, new_tag_value
context                new keys: current_tag_set, current_tag_value
```

- `tag_name`: the tag, as its definition spells it; as the request names it when no definition has that name.
- `column_name`: the column, for a column tag only.
- `tag_change`: `set` or `remove`. A closed set.
- `new_tag_value`: the value a set writes. Absent for a marker, a tag without a value, and for a remove.
- `current_tag_set`: `true` when the tag was set on its object before the request.
- `current_tag_value`: the value the tag had. Absent when it was not set, or set as a marker.

The two `context` keys are absent when the request fails before it reads the tag: when the caller may not manage the object's tags, or the tag does not exist. A batch check of `manage_tags` carries the action keys only when it names a change.

**What to do:** Accept the new keys. To see what a tag change did, read `tag_change`, `new_tag_value` and `current_tag_value` together.
