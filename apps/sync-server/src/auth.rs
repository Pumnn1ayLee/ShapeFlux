use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sync_core::{Mutation, MutationKind, ShapeSpec, SyncEngine};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessControlConfig {
    #[serde(default)]
    pub principals: Vec<PrincipalPolicy>,
    #[serde(default)]
    pub shapes: Vec<RegisteredShape>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalPolicy {
    pub client_id: String,
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub allow_all_registered_shapes: bool,
    #[serde(default)]
    pub allowed_shapes: Vec<String>,
    #[serde(default)]
    pub allowed_mutation_tables: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredShape {
    pub shape: ShapeSpec,
    #[serde(default)]
    pub allowed_client_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct AccessRegistry {
    principals: BTreeMap<String, PrincipalPolicy>,
    shapes: BTreeMap<String, RegisteredShape>,
}

#[derive(Debug, Error)]
pub enum AccessControlError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("duplicate principal `{client_id}` in access-control config")]
    DuplicatePrincipal { client_id: String },
    #[error("duplicate shape `{shape_id}` in access-control config")]
    DuplicateShape { shape_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AuthorizationError {
    #[error("client `{client_id}` is not registered")]
    UnknownPrincipal { client_id: String },
    #[error("shape `{shape_id}` is not registered")]
    UnknownShape { shape_id: String },
    #[error("shape `{shape_id}` does not match the registered definition")]
    ShapeDefinitionMismatch { shape_id: String },
    #[error("client `{client_id}` is not allowed to subscribe to shape `{shape_id}`")]
    ShapeNotAllowed { client_id: String, shape_id: String },
    #[error("shape `{shape_id}` is outside the tenant scope for client `{client_id}`")]
    ShapeTenantMismatch { client_id: String, shape_id: String },
    #[error("client `{client_id}` is not allowed to mutate table `{table}`")]
    MutationTableNotAllowed { client_id: String, table: String },
    #[error("client `{client_id}` cannot mutate tenant `{tenant_id}`")]
    MutationTenantMismatch {
        client_id: String,
        tenant_id: String,
    },
    #[error("client `{client_id}` cannot delete tenant `{tenant_id}`")]
    DeleteTenantMismatch {
        client_id: String,
        tenant_id: String,
    },
}

impl AccessControlConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AccessControlError> {
        let content = std::fs::read_to_string(path)?;
        Ok(serde_json::from_str(&content)?)
    }

    pub fn into_registry(self) -> Result<AccessRegistry, AccessControlError> {
        let mut principals = BTreeMap::new();
        for principal in self.principals {
            let client_id = principal.client_id.clone();
            if principals.insert(client_id.clone(), principal).is_some() {
                return Err(AccessControlError::DuplicatePrincipal { client_id });
            }
        }

        let mut shapes = BTreeMap::new();
        for shape in self.shapes {
            let shape_id = shape.shape.id.clone();
            if shapes.insert(shape_id.clone(), shape).is_some() {
                return Err(AccessControlError::DuplicateShape { shape_id });
            }
        }

        Ok(AccessRegistry { principals, shapes })
    }
}

impl AccessRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AccessControlError> {
        AccessControlConfig::load(path)?.into_registry()
    }

    pub fn principals(&self) -> Vec<PrincipalPolicy> {
        self.principals.values().cloned().collect()
    }

    pub fn registered_shapes(&self) -> Vec<RegisteredShape> {
        self.shapes.values().cloned().collect()
    }

    pub fn to_config(&self) -> AccessControlConfig {
        AccessControlConfig {
            principals: self.principals(),
            shapes: self.registered_shapes(),
        }
    }

    pub fn principal_count(&self) -> usize {
        self.principals.len()
    }

    pub fn shape_count(&self) -> usize {
        self.shapes.len()
    }

    pub fn validate_hello(&self, client_id: &str) -> Result<(), AuthorizationError> {
        self.principal(client_id)?;
        Ok(())
    }

    pub fn resolve_shape(
        &self,
        client_id: &str,
        requested_shape: &ShapeSpec,
    ) -> Result<ShapeSpec, AuthorizationError> {
        let principal = self.principal(client_id)?;
        let registered = self.shape(&requested_shape.id)?;

        if registered.shape != *requested_shape {
            return Err(AuthorizationError::ShapeDefinitionMismatch {
                shape_id: requested_shape.id.clone(),
            });
        }

        let allowed_by_principal = principal.allow_all_registered_shapes
            || principal
                .allowed_shapes
                .iter()
                .any(|shape_id| shape_id == &requested_shape.id);
        let allowed_by_shape = registered.allowed_client_ids.is_empty()
            || registered
                .allowed_client_ids
                .iter()
                .any(|candidate| candidate == client_id);
        if !allowed_by_principal || !allowed_by_shape {
            return Err(AuthorizationError::ShapeNotAllowed {
                client_id: client_id.to_string(),
                shape_id: requested_shape.id.clone(),
            });
        }

        if let Some(tenant_id) = &principal.tenant_id
            && registered.shape.tenant_id.as_deref() != Some(tenant_id.as_str())
        {
            return Err(AuthorizationError::ShapeTenantMismatch {
                client_id: client_id.to_string(),
                shape_id: requested_shape.id.clone(),
            });
        }
        Ok(registered.shape.clone())
    }

    pub fn authorize_mutation(
        &self,
        client_id: &str,
        mutation: &Mutation,
        engine: &SyncEngine,
    ) -> Result<(), AuthorizationError> {
        let principal = self.principal(client_id)?;
        let table = mutation.table().to_string();

        if !principal
            .allowed_mutation_tables
            .iter()
            .any(|candidate| candidate == &table)
        {
            return Err(AuthorizationError::MutationTableNotAllowed {
                client_id: client_id.to_string(),
                table,
            });
        }

        if let Some(tenant_id) = &principal.tenant_id {
            match &mutation.kind {
                MutationKind::Put {
                    tenant_id: mutation_tenant_id,
                    ..
                } => {
                    if mutation_tenant_id != tenant_id {
                        return Err(AuthorizationError::MutationTenantMismatch {
                            client_id: client_id.to_string(),
                            tenant_id: mutation_tenant_id.clone(),
                        });
                    }
                }
                MutationKind::Delete { table, record_id } => {
                    if let Some(record) = engine.record(table, record_id)
                        && &record.tenant_id != tenant_id
                    {
                        return Err(AuthorizationError::DeleteTenantMismatch {
                            client_id: client_id.to_string(),
                            tenant_id: record.tenant_id,
                        });
                    }
                }
            }
        }

        Ok(())
    }

    fn principal(&self, client_id: &str) -> Result<&PrincipalPolicy, AuthorizationError> {
        self.principals
            .get(client_id)
            .ok_or_else(|| AuthorizationError::UnknownPrincipal {
                client_id: client_id.to_string(),
            })
    }

    fn shape(&self, shape_id: &str) -> Result<&RegisteredShape, AuthorizationError> {
        self.shapes
            .get(shape_id)
            .ok_or_else(|| AuthorizationError::UnknownShape {
                shape_id: shape_id.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sync_core::{Mutation, Record, SyncEngine};

    use super::*;

    fn registry() -> AccessRegistry {
        AccessControlConfig {
            principals: vec![PrincipalPolicy {
                client_id: "client-a".to_string(),
                tenant_id: Some("tenant-a".to_string()),
                allow_all_registered_shapes: false,
                allowed_shapes: vec!["tenant-a-open-issues".to_string()],
                allowed_mutation_tables: vec!["issues".to_string()],
            }],
            shapes: vec![RegisteredShape {
                shape: ShapeSpec::new("tenant-a-open-issues", "issues")
                    .with_tenant("tenant-a")
                    .with_equals("status", json!("open")),
                allowed_client_ids: vec![],
            }],
        }
        .into_registry()
        .unwrap()
    }

    #[test]
    fn registered_shape_requires_exact_definition() {
        let registry = registry();
        let requested = ShapeSpec::new("tenant-a-open-issues", "issues")
            .with_tenant("tenant-a")
            .with_equals("status", json!("closed"));

        let error = registry.resolve_shape("client-a", &requested).unwrap_err();
        assert!(matches!(
            error,
            AuthorizationError::ShapeDefinitionMismatch { .. }
        ));
    }

    #[test]
    fn tenant_scoped_mutation_is_enforced() {
        let registry = registry();
        let mut engine = SyncEngine::new();
        engine.seed_record(
            "issues",
            Record::new("issue-1", "tenant-b", 1, json!({"status": "open"})),
        );

        let put_error = registry
            .authorize_mutation(
                "client-a",
                &Mutation::put("issues", "issue-2", "tenant-b", json!({"status": "open"})),
                &engine,
            )
            .unwrap_err();
        assert!(matches!(
            put_error,
            AuthorizationError::MutationTenantMismatch { .. }
        ));

        let delete_error = registry
            .authorize_mutation("client-a", &Mutation::delete("issues", "issue-1"), &engine)
            .unwrap_err();
        assert!(matches!(
            delete_error,
            AuthorizationError::DeleteTenantMismatch { .. }
        ));
    }
}
