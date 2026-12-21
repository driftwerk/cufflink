use crate::errors::PlatformResult;
use deadpool_postgres::GenericClient;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffRow {
    pub tenant_id: Uuid,
    pub receiver: String,
    pub sender: String,
}

impl HandoffRow {
    pub fn declared(self) -> (String, String) {
        (self.receiver, self.sender)
    }
}

const DECLARED: &str = "SELECT s.tenant_id, s.name, sender.name
     FROM services s
     JOIN deployments d ON d.service_id = s.id AND d.version = s.current_version
     CROSS JOIN LATERAL jsonb_array_elements_text(d.manifest->'storage'->'handoff_from') AS sender(name)
     WHERE s.status = 'active'";

fn rows_to_handoffs(rows: &[tokio_postgres::Row]) -> Vec<HandoffRow> {
    rows.iter()
        .map(|row| HandoffRow {
            tenant_id: row.get(0),
            receiver: row.get(1),
            sender: row.get(2),
        })
        .collect()
}

pub async fn list_all(client: &impl GenericClient) -> PlatformResult<Vec<HandoffRow>> {
    Ok(rows_to_handoffs(&client.query(DECLARED, &[]).await?))
}

pub async fn list_for_tenant(
    client: &impl GenericClient,
    tenant_id: Uuid,
) -> PlatformResult<Vec<HandoffRow>> {
    Ok(rows_to_handoffs(
        &client
            .query(&format!("{DECLARED} AND s.tenant_id = $1"), &[&tenant_id])
            .await?,
    ))
}
