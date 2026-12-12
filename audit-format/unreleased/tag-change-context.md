---
level: minor
---

The authorization record of a request that sets or removes a tag names the tag, the change the request asks for, and the tag's state when the request read it.

```text
manage_tags (action)   new keys: tag_name, column_name, tag_change, new_tag_value
context                new keys: current_tag_set, current_tag_value
```

- `tag_name`: the tag. A tag route names it as its definition spells it, or as the request does when no definition has that name. A batch check names it as the request does.
- `column_name`: the column, for a column tag only.
- `tag_change`: `set` or `remove`. A closed set.
- `new_tag_value`: the value the request asks to set. Absent for a marker, a tag without a value, and for a remove.
- `current_tag_set`: `true` when the tag was set on its object when the request read it, before the decisions.
- `current_tag_value`: the value the request read. Absent when the tag was not set, or set as a marker.

The two `context` keys are absent when the request fails before it reads the tag: when the caller may not manage the object's tags, or no tag definition has that name. A tag that was read and is not set is recorded with `current_tag_set: false`. A batch check of `manage_tags` carries the action keys only when it names a change.

**What to do:** Accept the new keys. To see what change a request asked for, read `tag_change`, `new_tag_value` and `current_tag_value` together. The record is written before the tag is stored, so it does not show that the change was stored.
