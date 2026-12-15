use br_notifier_contract::{
    DELIVER_VERSION, DeliverNotification, WITHDRAW_VERSION, WithdrawNotification,
    deliver_command_type, deliver_coords, withdraw_command_type, withdraw_coords,
};
use br_util_nats_fabric::{CommandCoords, EventMetadata, Fabric, IntegrationCommand};
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use crate::error::PublishError;

pub struct NotifierPublisher<'a> {
    fabric: &'a Fabric,
}

impl<'a> NotifierPublisher<'a> {
    pub fn new(fabric: &'a Fabric) -> Self {
        Self { fabric }
    }

    pub async fn deliver(
        &self,
        command: &DeliverNotification,
        metadata: EventMetadata,
    ) -> Result<(), PublishError> {
        self.publish(
            &deliver_coords(),
            deliver_command_type(),
            DELIVER_VERSION,
            metadata,
            command.clone(),
        )
        .await
    }

    pub async fn withdraw(
        &self,
        command: &WithdrawNotification,
        metadata: EventMetadata,
    ) -> Result<(), PublishError> {
        self.publish(
            &withdraw_coords(),
            withdraw_command_type(),
            WITHDRAW_VERSION,
            metadata,
            *command,
        )
        .await
    }

    async fn publish<T: Serialize>(
        &self,
        coords: &CommandCoords,
        command_type: String,
        version: u8,
        metadata: EventMetadata,
        payload: T,
    ) -> Result<(), PublishError> {
        let envelope = IntegrationCommand::new(
            Uuid::now_v7(),
            command_type,
            version,
            Utc::now(),
            metadata,
            payload,
        );
        self.fabric
            .publish_command(coords, &envelope)
            .await
            .map_err(PublishError::Publish)
    }
}
