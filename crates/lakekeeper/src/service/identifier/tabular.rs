use std::{
    fmt::{Display, Formatter},
    ops::Deref,
};

use iceberg::TableIdent;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::entity_id::{GenericTableId, TableId, ViewId};

/// A table, view or generic table, by id. Keys other than `type` and `id` are refused.
#[derive(
    Hash, PartialOrd, PartialEq, Debug, Clone, Copy, Eq, Deserialize, Serialize, derive_more::From,
)]
#[serde(
    tag = "type",
    content = "id",
    rename_all = "kebab-case",
    deny_unknown_fields
)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "open-api", schema(as=TabularIdentUuid))]
pub enum TabularId {
    #[cfg_attr(feature = "open-api", schema(value_type = Uuid))]
    Table(TableId),
    #[cfg_attr(feature = "open-api", schema(value_type = Uuid))]
    View(ViewId),
    #[cfg_attr(feature = "open-api", schema(value_type = Uuid))]
    GenericTable(GenericTableId),
}

impl TabularId {
    #[must_use]
    pub fn typ_str(&self) -> &'static str {
        match self {
            TabularId::Table(_) => "Table",
            TabularId::View(_) => "View",
            TabularId::GenericTable(_) => "GenericTable",
        }
    }

    #[must_use]
    pub fn is_table(&self) -> bool {
        matches!(self, TabularId::Table(_))
    }

    #[must_use]
    pub fn is_view(&self) -> bool {
        matches!(self, TabularId::View(_))
    }

    #[must_use]
    pub fn is_generic_table(&self) -> bool {
        matches!(self, TabularId::GenericTable(_))
    }
}

impl AsRef<Uuid> for TabularId {
    fn as_ref(&self) -> &Uuid {
        match self {
            TabularId::Table(id) => id.as_ref(),
            TabularId::View(id) => id.as_ref(),
            TabularId::GenericTable(id) => id.as_ref(),
        }
    }
}

impl Display for TabularId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", **self)
    }
}

// We get these two types since we are using them as HashMap keys. Those need to be sized,
// implementing these types via Cow makes them not sized, so we go for two... not ideal.

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TabularIdentBorrowed<'a> {
    Table(&'a TableIdent),
    #[allow(dead_code)]
    View(&'a TableIdent),
    #[allow(dead_code)]
    GenericTable(&'a TableIdent),
}

impl TabularIdentBorrowed<'_> {
    #[must_use]
    pub fn typ_str(&self) -> &'static str {
        match self {
            TabularIdentBorrowed::Table(_) => "Table",
            TabularIdentBorrowed::View(_) => "View",
            TabularIdentBorrowed::GenericTable(_) => "GenericTable",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TabularIdentOwned {
    Table(TableIdent),
    View(TableIdent),
    GenericTable(TableIdent),
}

impl TabularIdentOwned {
    #[must_use]
    pub fn into_inner(self) -> TableIdent {
        match self {
            TabularIdentOwned::Table(ident)
            | TabularIdentOwned::View(ident)
            | TabularIdentOwned::GenericTable(ident) => ident,
        }
    }

    #[must_use]
    pub fn as_borrowed(&self) -> TabularIdentBorrowed<'_> {
        match self {
            TabularIdentOwned::Table(ident) => TabularIdentBorrowed::Table(ident),
            TabularIdentOwned::View(ident) => TabularIdentBorrowed::View(ident),
            TabularIdentOwned::GenericTable(ident) => TabularIdentBorrowed::GenericTable(ident),
        }
    }

    #[must_use]
    pub fn as_table_ident(&self) -> &TableIdent {
        match self {
            TabularIdentOwned::Table(ident)
            | TabularIdentOwned::View(ident)
            | TabularIdentOwned::GenericTable(ident) => ident,
        }
    }
}

impl<'a> From<TabularIdentBorrowed<'a>> for TabularIdentOwned {
    fn from(ident: TabularIdentBorrowed<'a>) -> Self {
        match ident {
            TabularIdentBorrowed::Table(ident) => TabularIdentOwned::Table(ident.clone()),
            TabularIdentBorrowed::View(ident) => TabularIdentOwned::View(ident.clone()),
            TabularIdentBorrowed::GenericTable(ident) => {
                TabularIdentOwned::GenericTable(ident.clone())
            }
        }
    }
}

impl TabularIdentBorrowed<'_> {
    #[must_use]
    pub fn as_table_ident(&self) -> &TableIdent {
        match self {
            TabularIdentBorrowed::Table(ident)
            | TabularIdentBorrowed::View(ident)
            | TabularIdentBorrowed::GenericTable(ident) => ident,
        }
    }
}

impl Deref for TabularId {
    type Target = Uuid;

    fn deref(&self) -> &Self::Target {
        match self {
            TabularId::Table(id) => id.as_ref(),
            TabularId::View(id) => id.as_ref(),
            TabularId::GenericTable(id) => id.as_ref(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tabular_id_parses_from_type_and_id() {
        let id = Uuid::now_v7();
        let parsed: TabularId =
            serde_json::from_value(serde_json::json!({ "type": "view", "id": id })).unwrap();
        assert_eq!(parsed, TabularId::View(ViewId::from(id)));
    }

    #[test]
    fn a_tabular_id_refuses_an_unknown_key() {
        let error = serde_json::from_value::<TabularId>(serde_json::json!({
            "type": "table",
            "id": Uuid::now_v7(),
            "target": "new-table",
        }))
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            r#"invalid value: string "target", expected "type" or "id""#
        );
    }
}
