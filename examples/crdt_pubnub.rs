use delta_stream::{
    crdt::{
        decode_crdt_envelope, encode_crdt_envelope, CrdtDecodeConfig, CrdtReplica, GCounter,
        ReplicaId,
    },
    transport::{pubnub::PubNubConfig, pubnub::PubNubRealtimeTransport, RealtimeTransport},
};
use futures::StreamExt;
use std::{error::Error, time::Duration};

const CHANNEL: &str = "delta-stream-crdt-demo";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = PubNubConfig::from_env()?;
    let transport = PubNubRealtimeTransport::new(config)?;
    let replica_id = ReplicaId::new(
        std::env::var("DELTA_STREAM_CRDT_REPLICA").unwrap_or_else(|_| "replica-a".to_string()),
    )?;
    let peer_id =
        std::env::var("DELTA_STREAM_CRDT_PEER").unwrap_or_else(|_| "replica-b".to_string());

    let mut replica = CrdtReplica::new(replica_id.clone(), GCounter::new());
    replica.state_mut().increment(&replica_id, 1)?;

    let mut stream = transport.subscribe(vec![CHANNEL.to_string()]).await?;
    let envelope = replica.make_envelope()?;
    transport
        .publish(CHANNEL, encode_crdt_envelope(&envelope)?)
        .await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => break,
            maybe = stream.next() => {
                let Some(message) = maybe else { break };
                let message = message?;
                let envelope = decode_crdt_envelope::<GCounter>(
                    &message.payload,
                    CrdtDecodeConfig::default(),
                )?;
                replica.merge_envelope(&envelope)?;
                if envelope.source.as_str() == peer_id {
                    break;
                }
            }
        }
    }

    println!(
        "{} observed counter value {} on channel {CHANNEL}",
        replica.replica_id(),
        replica.state().value()?
    );
    println!("Run two processes with DELTA_STREAM_CRDT_REPLICA=replica-a/replica-b and matching DELTA_STREAM_CRDT_PEER values.");
    Ok(())
}
