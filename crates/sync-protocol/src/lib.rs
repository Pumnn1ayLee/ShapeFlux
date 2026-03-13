use serde::{Deserialize, Serialize};

use sync_core::{Checkpoint, DeltaBatch, Mutation, ShapeSpec, SubscriptionSnapshot};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientMessage {
    Hello {
        client_id: String,
    },
    Subscribe {
        shape: ShapeSpec,
        resume_from: Option<Checkpoint>,
    },
    Ack {
        checkpoint: Checkpoint,
    },
    Mutate(Mutation),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServerMessage {
    HelloAck { protocol_version: u16 },
    Snapshot(SubscriptionSnapshot),
    Delta(DeltaBatch),
    MutationAccepted { checkpoint: Checkpoint },
    Rejected { reason: String },
    ResyncRequired { reason: String },
}
