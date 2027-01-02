#![allow(clippy::module_name_repetitions)]
use std::{fmt::Debug, sync::Arc};

use async_trait::async_trait;
use iceberg::{
    TableIdent, TableUpdate,
    spec::{TableMetadata, ViewMetadata},
};
use iceberg_ext::catalog::rest::{CreateTableRequest, CreateViewRequest, ErrorModel, ViewUpdate};

use crate::service::TabularId;

/// A trait for checking if a table change is allowed.
///
/// This trait is used to implement custom logic for checking if a table change is allowed. One
/// possible application is the enforcement of data contracts. For example, an external system could
/// be contacted to check if the changed table columns are part of an existing contract.
///
/// # Example
///
/// ```rust
///     use async_trait::async_trait;
///     use iceberg::spec::{TableMetadata, ViewMetadata};
///     use iceberg::{TableIdent, TableUpdate};
///     use lakekeeper::service::{TabularId, contract_verification::{ContractVerification, ContractVerificationOutcome}};
///     use iceberg_ext::catalog::rest::{CreateTableRequest, CreateViewRequest, ErrorModel, ViewUpdate};
///
///     #[derive(Debug)]
///     pub struct AllowAllChecker;
///
///     #[async_trait]
///     impl ContractVerification for AllowAllChecker {
///         fn name(&self) -> &'static str {
///             "AllowAllChecker"
///         }
///         async fn check_table_updates(
///             &self,
///             _table_updates: &[TableUpdate],
///             _current_metadata: &TableMetadata,
///         ) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///
///         async fn check_view_updates(&self, _view_updates: &[ViewUpdate], _current_metadata: &ViewMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///
///         async fn check_create_table(&self, _request: &CreateTableRequest, _table_metadata: &TableMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///
///         async fn check_create_view(&self, _request: &CreateViewRequest, _view_metadata: &ViewMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///
///         async fn check_drop(
///             &self,
///             _table_ident_uuid: TabularId,
///         ) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///
///         async fn check_rename(&self, source: TabularId, destination: &TableIdent) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Clear {})
///         }
///     }
///
///     #[derive(Debug)]
///     pub struct DenyAllChecker;
///
///     #[async_trait]
///     impl ContractVerification for DenyAllChecker {
///         fn name(&self) -> &'static str {
///             "DenyAllChecker"
///         }
///         async fn check_table_updates(
///             &self,
///             _table_updates: &[TableUpdate],
///             _current_metadata: &TableMetadata,
///         ) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .message("Denied")
///                     .r#type("ContractViolation".to_string())
///                     .build()
///                     .into(),
///             })
///         }
///
///         async fn check_view_updates(&self, _view_updates: &[ViewUpdate], _current_metadata: &ViewMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .message("Denied")
///                     .r#type("ContractViolation".to_string())
///                     .build()
///                     .into(),
///             })
///         }
///
///         async fn check_create_table(&self, _request: &CreateTableRequest, _table_metadata: &TableMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .message("Denied")
///                     .r#type("ContractViolation".to_string())
///                     .build()
///                     .into(),
///             })
///         }
///
///         async fn check_create_view(&self, _request: &CreateViewRequest, _view_metadata: &ViewMetadata) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .message("Denied")
///                     .r#type("ContractViolation".to_string())
///                     .build()
///                     .into(),
///             })
///         }
///
///         async fn check_drop(
///             &self,
///             _table_ident_uuid: TabularId,
///         ) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .r#type("ContractViolation".to_string())
///                     .message("Denied")
///                     .build()
///                     .into(),
///             })
///         }
///
///         async fn check_rename(&self, source: TabularId, destination: &TableIdent) -> Result<ContractVerificationOutcome, ErrorModel> {
///             Ok(ContractVerificationOutcome::Violation {
///                 error_model: ErrorModel::builder()
///                     .code(409)
///                     .r#type("ContractViolation".to_string())
///                     .message("Denied")
///                     .build()
///                     .into(),
///             })
///         }
///     }
/// ```
#[async_trait]
pub trait ContractVerification: Debug {
    fn name(&self) -> &'static str;

    async fn check_table_updates(
        &self,
        table_updates: &[TableUpdate],
        current_metadata: &TableMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel>;

    /// `view_updates` are the updates Lakekeeper commits. When the trusted engine that owns the
    /// view's owner property changes the query without writing that property, the list ends with
    /// a `remove-properties` of it that Lakekeeper adds.
    async fn check_view_updates(
        &self,
        _view_updates: &[ViewUpdate],
        _current_metadata: &ViewMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel>;

    /// `request` is the request as sent by the client: `location` is `None` unless the client set
    /// one. The resolved location is `table_metadata.location()`.
    async fn check_create_table(
        &self,
        _request: &CreateTableRequest,
        _table_metadata: &TableMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        Ok(ContractVerificationOutcome::Clear {})
    }

    /// `request` is the request as sent by the client: `location` is `None` unless the client set
    /// one. The resolved location is `view_metadata.location()`.
    async fn check_create_view(
        &self,
        _request: &CreateViewRequest,
        _view_metadata: &ViewMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_drop(
        &self,
        table_ident_uuid: TabularId,
    ) -> Result<ContractVerificationOutcome, ErrorModel>;

    /// Checks whether dropping every tabular in `tabular_ids` is allowed.
    ///
    /// Verifiers may override this method to verify a batch in fewer round-trips.
    /// The default implementation delegates each item to [`Self::check_drop`].
    async fn check_drop_batch(
        &self,
        tabular_ids: &[TabularId],
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for &tabular_id in tabular_ids {
            match self.check_drop(tabular_id).await? {
                ContractVerificationOutcome::Clear {} => {}
                violation @ ContractVerificationOutcome::Violation { .. } => {
                    return Ok(violation);
                }
            }
        }
        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_rename(
        &self,
        source: TabularId,
        destination: &TableIdent,
    ) -> Result<ContractVerificationOutcome, ErrorModel>;
}

#[derive(Debug)]
pub enum ContractVerificationOutcome {
    Clear {},
    Violation { error_model: ErrorModel },
}

impl ContractVerificationOutcome {
    /// Converts `self` into a `Result<(), ErrorModel>`.
    ///
    /// When using `ContractVerificationOutcome`, we are presented with a
    /// `Result<ContractVerificationOutcome, ErrorModel>`
    /// where the outer `ErrorModel` indicates that a checker failed, that would indicate a problem
    /// with the checker itself and may be returned as an internal server error. This function here
    /// offers convenience to go from the `ContractVerificationOutcome` to a `Result<(), ErrorModel>`
    /// which can be short-circuited using the `?` operator in the handler.
    ///
    /// # Example
    ///
    /// ```rust
    ///     use lakekeeper::service::contract_verification::ContractVerificationOutcome;
    ///     use iceberg_ext::catalog::rest::ErrorModel;
    ///
    ///     fn my_handler() -> Result<(), ErrorModel> {
    ///         let result: Result<ContractVerificationOutcome, ErrorModel> = Ok(ContractVerificationOutcome::Clear {});
    ///         result?.into_result()?;
    ///         Ok(())
    ///     }
    /// ```
    ///
    /// # Errors
    ///
    /// - extracts `error_model` from `ContractVerificationOutcome::Block` and returns it as an `Err` for
    ///   convenience.
    pub fn into_result(self) -> Result<(), ErrorModel> {
        match self {
            ContractVerificationOutcome::Clear {} => Ok(()),
            ContractVerificationOutcome::Violation { error_model } => Err(error_model),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ContractVerifiers {
    checkers: Vec<Arc<dyn ContractVerification + Sync + Send>>,
}

impl ContractVerifiers {
    #[must_use]
    pub fn new(checkers: Vec<Arc<dyn ContractVerification + Sync + Send>>) -> Self {
        Self { checkers }
    }
}

#[async_trait]
impl ContractVerification for ContractVerifiers {
    fn name(&self) -> &'static str {
        "ContractVerifiers"
    }

    async fn check_table_updates(
        &self,
        table_updates: &[TableUpdate],
        current_metadata: &TableMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker
                .check_table_updates(table_updates, current_metadata)
                .await
            {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked change on table '{}'",
                        checker.name(),
                        current_metadata.uuid()
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("Checker {} failed", checker.name());
                    return Err(error);
                }
            }
        }

        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_view_updates(
        &self,
        view_updates: &[ViewUpdate],
        current_metadata: &ViewMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker
                .check_view_updates(view_updates, current_metadata)
                .await
            {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked change on view '{}'",
                        checker.name(),
                        current_metadata.uuid()
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("Checker {} failed", checker.name());
                    return Err(error);
                }
            }
        }

        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_create_table(
        &self,
        request: &CreateTableRequest,
        table_metadata: &TableMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker.check_create_table(request, table_metadata).await {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked creation of table '{}'",
                        checker.name(),
                        table_metadata.uuid()
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("Checker {} failed", checker.name());
                    return Err(error);
                }
            }
        }

        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_create_view(
        &self,
        request: &CreateViewRequest,
        view_metadata: &ViewMetadata,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker.check_create_view(request, view_metadata).await {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked creation of view '{}'",
                        checker.name(),
                        view_metadata.uuid()
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("Checker {} failed", checker.name());
                    return Err(error);
                }
            }
        }

        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_drop(
        &self,
        table_ident_uuid: TabularId,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker.check_drop(table_ident_uuid).await {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked drop on table '{}'",
                        checker.name(),
                        table_ident_uuid
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("ContractVerifier '{}' failed", checker.name());
                    return Err(error);
                }
            }
        }
        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_drop_batch(
        &self,
        tabular_ids: &[TabularId],
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        if tabular_ids.is_empty() {
            return Ok(ContractVerificationOutcome::Clear {});
        }
        for checker in &self.checkers {
            match checker.check_drop_batch(tabular_ids).await {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked recursive drop of {} tabulars",
                        checker.name(),
                        tabular_ids.len()
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("ContractVerifier '{}' failed", checker.name());
                    return Err(error);
                }
            }
        }
        Ok(ContractVerificationOutcome::Clear {})
    }

    async fn check_rename(
        &self,
        source: TabularId,
        destination: &TableIdent,
    ) -> Result<ContractVerificationOutcome, ErrorModel> {
        for checker in &self.checkers {
            match checker.check_rename(source, destination).await {
                Ok(ContractVerificationOutcome::Clear {}) => {}
                Ok(block_result @ ContractVerificationOutcome::Violation { error_model: _ }) => {
                    tracing::info!(
                        "ContractVerifier '{}' blocked rename from '{}' to '{:?}'",
                        checker.name(),
                        source,
                        destination
                    );
                    return Ok(block_result);
                }
                Err(error) => {
                    tracing::warn!("ContractVerifier '{}' failed", checker.name());
                    return Err(error);
                }
            }
        }
        Ok(ContractVerificationOutcome::Clear {})
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use iceberg::{
        TableIdent, TableUpdate,
        spec::{TableMetadata, ViewMetadata},
    };
    use iceberg_ext::catalog::rest::{ErrorModel, ViewUpdate};
    use uuid::Uuid;

    use super::{ContractVerification, ContractVerificationOutcome, ContractVerifiers};
    use crate::service::{TableId, TabularId, ViewId};

    #[derive(Debug, Default)]
    struct MockDropVerifier {
        deny_ids: HashSet<TabularId>,
        seen_single: Mutex<Vec<TabularId>>,
    }

    #[async_trait]
    impl ContractVerification for MockDropVerifier {
        fn name(&self) -> &'static str {
            "MockDropVerifier"
        }

        async fn check_table_updates(
            &self,
            _: &[TableUpdate],
            _: &TableMetadata,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }

        async fn check_view_updates(
            &self,
            _: &[ViewUpdate],
            _: &ViewMetadata,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }

        async fn check_drop(
            &self,
            tabular_id: TabularId,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            self.seen_single.lock().unwrap().push(tabular_id);
            if self.deny_ids.contains(&tabular_id) {
                Ok(ContractVerificationOutcome::Violation {
                    error_model: ErrorModel::conflict(
                        "Protected by contract",
                        "ContractViolation",
                        None,
                    ),
                })
            } else {
                Ok(ContractVerificationOutcome::Clear {})
            }
        }

        async fn check_rename(
            &self,
            _: TabularId,
            _: &TableIdent,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }
    }

    #[derive(Debug, Default)]
    struct MockBatchDropVerifier {
        deny_ids: HashSet<TabularId>,
        seen_batches: Mutex<Vec<Vec<TabularId>>>,
    }

    #[async_trait]
    impl ContractVerification for MockBatchDropVerifier {
        fn name(&self) -> &'static str {
            "MockBatchDropVerifier"
        }

        async fn check_table_updates(
            &self,
            _: &[TableUpdate],
            _: &TableMetadata,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }

        async fn check_view_updates(
            &self,
            _: &[ViewUpdate],
            _: &ViewMetadata,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }

        async fn check_drop(
            &self,
            _: TabularId,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            unreachable!("batch verifier overrides check_drop_batch")
        }

        async fn check_drop_batch(
            &self,
            tabular_ids: &[TabularId],
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            self.seen_batches.lock().unwrap().push(tabular_ids.to_vec());
            if tabular_ids.iter().any(|id| self.deny_ids.contains(id)) {
                Ok(ContractVerificationOutcome::Violation {
                    error_model: ErrorModel::conflict(
                        "Protected by contract batch",
                        "ContractViolation",
                        None,
                    ),
                })
            } else {
                Ok(ContractVerificationOutcome::Clear {})
            }
        }

        async fn check_rename(
            &self,
            _: TabularId,
            _: &TableIdent,
        ) -> Result<ContractVerificationOutcome, ErrorModel> {
            Ok(ContractVerificationOutcome::Clear {})
        }
    }

    #[tokio::test]
    async fn test_check_drop_batch_default_delegates_and_short_circuits() {
        let t1 = TabularId::Table(TableId::from(Uuid::from_u128(1)));
        let v1 = TabularId::View(ViewId::from(Uuid::from_u128(2)));
        let t2 = TabularId::Table(TableId::from(Uuid::from_u128(3)));
        let verifier = Arc::new(MockDropVerifier {
            deny_ids: HashSet::from([v1]),
            ..Default::default()
        });
        let verifiers = ContractVerifiers::new(vec![verifier.clone()]);

        let outcome = verifiers.check_drop_batch(&[t1, v1, t2]).await.unwrap();
        assert!(matches!(
            outcome,
            ContractVerificationOutcome::Violation { .. }
        ));
        assert_eq!(*verifier.seen_single.lock().unwrap(), vec![t1, v1]);
    }

    #[tokio::test]
    async fn test_contract_verifiers_check_drop_batch_uses_override_and_stops_on_violation() {
        let t1 = TabularId::Table(TableId::from(Uuid::from_u128(10)));
        let v1 = TabularId::View(ViewId::from(Uuid::from_u128(11)));
        let first = Arc::new(MockBatchDropVerifier {
            deny_ids: HashSet::from([v1]),
            ..Default::default()
        });
        let second = Arc::new(MockDropVerifier::default());
        let verifiers = ContractVerifiers::new(vec![first.clone(), second.clone()]);

        assert!(matches!(
            verifiers.check_drop_batch(&[]).await.unwrap(),
            ContractVerificationOutcome::Clear {}
        ));
        assert!(first.seen_batches.lock().unwrap().is_empty());

        let outcome = verifiers.check_drop_batch(&[t1, v1]).await.unwrap();
        assert!(matches!(
            outcome,
            ContractVerificationOutcome::Violation { .. }
        ));
        assert_eq!(*first.seen_batches.lock().unwrap(), vec![vec![t1, v1]]);
        assert!(second.seen_single.lock().unwrap().is_empty());
    }
}
