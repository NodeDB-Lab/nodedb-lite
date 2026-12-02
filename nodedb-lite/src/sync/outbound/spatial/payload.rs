//! Spatial payload identity and strict MessagePack codecs.

use super::{PendingSpatialDelete, PendingSpatialInsert};
use crate::{
    error::LiteError,
    sync::outbound::durable_queue::{PendingPayload, decode_payload, encode_payload},
};

impl PendingPayload for PendingSpatialInsert {
    fn batch_id(&self) -> u64 {
        self.batch_id
    }
    fn collection(&self) -> &str {
        &self.collection
    }
    fn seq(&self) -> u64 {
        self.seq
    }
    fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }
    fn encode(&self) -> Result<Vec<u8>, LiteError> {
        encode_payload(self)
    }
    fn decode(payload: &[u8]) -> Result<Self, LiteError> {
        decode_payload(payload)
    }
}
impl PendingPayload for PendingSpatialDelete {
    fn batch_id(&self) -> u64 {
        self.batch_id
    }
    fn collection(&self) -> &str {
        &self.collection
    }
    fn seq(&self) -> u64 {
        self.seq
    }
    fn set_seq(&mut self, seq: u64) {
        self.seq = seq;
    }
    fn encode(&self) -> Result<Vec<u8>, LiteError> {
        encode_payload(self)
    }
    fn decode(payload: &[u8]) -> Result<Self, LiteError> {
        decode_payload(payload)
    }
}
