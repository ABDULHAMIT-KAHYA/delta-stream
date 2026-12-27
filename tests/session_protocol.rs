#![cfg(feature = "async-runtime")]

use std::time::Duration;

use delta_stream::{
    control::ControlMessage,
    error::DeltaError,
    packet::{Packet, DEFAULT_WIRE_VERSION},
    session::{PublisherSession, SessionTopics},
    state::AgentState,
    transport::{local::LocalTransport, RealtimeTransport},
};

use futures::StreamExt;
use tokio::time::timeout;

#[tokio::test]
async fn default_session_uses_v3() {
    let transport = LocalTransport::default();
    let topics = SessionTopics::new("default-version");

    let mut stream = transport
        .subscribe(vec![topics.data.clone()])
        .await
        .unwrap();

    let publisher = PublisherSession::new(transport, topics, AgentState::demo());

    assert_eq!(publisher.wire_version(), DEFAULT_WIRE_VERSION);
    assert_eq!(publisher.wire_version(), 3);

    let packet = publisher.publish_state(AgentState::demo()).await.unwrap();

    let message = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(message.payload[2], 3);
    assert_eq!(Packet::decode(&message.payload).unwrap(), packet);
}

#[tokio::test]
async fn configured_session_uses_selected_wire_version() {
    for version in [2, 3, 4, 5] {
        let transport = LocalTransport::default();
        let topics = SessionTopics::new(format!("version-{version}"));

        let mut stream = transport
            .subscribe(vec![topics.data.clone()])
            .await
            .unwrap();

        let publisher = PublisherSession::new(transport, topics, AgentState::demo())
            .with_wire_version(version)
            .unwrap();

        assert_eq!(publisher.wire_version(), version);

        let packet = publisher.publish_state(AgentState::demo()).await.unwrap();

        let message = timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert_eq!(message.payload[2], version);
        assert_eq!(Packet::decode(&message.payload).unwrap(), packet);
    }
}

#[test]
fn session_rejects_unsupported_wire_versions() {
    for version in [0, 1, 6, 255] {
        let publisher = PublisherSession::new(
            LocalTransport::default(),
            SessionTopics::new("invalid-version"),
            AgentState::demo(),
        );

        assert!(matches!(
            publisher.with_wire_version(version),
            Err(DeltaError::ProtocolVersionRange { .. })
        ));
    }
}

#[tokio::test]
async fn session_acknowledges_configured_wire_version() {
    for version in [2, 3, 4, 5] {
        let transport = LocalTransport::default();
        let topics = SessionTopics::new(format!("hello-{version}"));
        let reply_topic = topics.reply_for("client");

        let publisher =
            PublisherSession::new(transport.clone(), topics.clone(), AgentState::demo())
                .with_wire_version(version)
                .unwrap();

        let mut replies = transport
            .subscribe(vec![reply_topic.clone()])
            .await
            .unwrap();

        let hello = ControlMessage::Hello {
            client_id: "client".into(),
            min_version: 2,
            max_version: 5,
            reply_channel: reply_topic,
        };

        let payload = serde_json::to_vec(&hello).unwrap();

        // Poll the control loop directly alongside the client.
        // Retry Hello until the subscription is established.
        let client = async {
            loop {
                transport
                    .publish(&topics.control, payload.clone())
                    .await
                    .unwrap();

                if let Ok(Some(message)) = timeout(Duration::from_millis(20), replies.next()).await
                {
                    let message = message.unwrap();

                    let ack: ControlMessage = serde_json::from_slice(&message.payload).unwrap();

                    match ack {
                        ControlMessage::HelloAck {
                            client_id,
                            selected_version,
                        } => {
                            assert_eq!(client_id, "client");
                            assert_eq!(selected_version, version);
                            break;
                        }
                        other => panic!("unexpected control message: {other:?}"),
                    }
                }
            }
        };

        timeout(Duration::from_secs(2), async {
            tokio::select! {
                result = publisher.control_loop() => {
                    panic!("control loop exited: {result:?}");
                }
                _ = client => {}
            }
        })
        .await
        .expect("session negotiation timed out");
    }
}

#[tokio::test]
async fn v4_session_recovery_preserves_wire_version() {
    use delta_stream::packet::PacketKind;

    let transport = LocalTransport::default();
    let topics = SessionTopics::new("v4-recovery");
    let reply_topic = topics.reply_for("client");

    let publisher = PublisherSession::new(transport.clone(), topics.clone(), AgentState::demo())
        .with_wire_version(4)
        .unwrap();

    let mut replies = transport
        .subscribe(vec![reply_topic.clone()])
        .await
        .unwrap();

    let mut state = AgentState::demo();
    let mut published = Vec::new();

    for _ in 0..8 {
        state = state.advance();
        published.push(publisher.publish_state(state.clone()).await.unwrap());
    }

    let latest_sequence = published.last().unwrap().sequence;

    let client = async {
        let hello = ControlMessage::Hello {
            client_id: "client".into(),
            min_version: 4,
            max_version: 4,
            reply_channel: reply_topic.clone(),
        };

        let hello_payload = serde_json::to_vec(&hello).unwrap();

        // Establish control-loop readiness.
        loop {
            transport
                .publish(&topics.control, hello_payload.clone())
                .await
                .unwrap();

            if let Ok(Some(message)) = timeout(Duration::from_millis(20), replies.next()).await {
                let message = message.unwrap();

                assert!(matches!(
                    serde_json::from_slice::<ControlMessage>(&message.payload).unwrap(),
                    ControlMessage::HelloAck {
                        selected_version: 4,
                        ..
                    }
                ));

                break;
            }
        }

        // Request replay of the final two packets.
        let request = ControlMessage::ResyncRequest {
            client_id: "client".into(),
            local_sequence: Some(latest_sequence - 2),
            required_sequence: latest_sequence - 1,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&request).unwrap())
            .await
            .unwrap();

        for expected in &published[published.len() - 2..] {
            let message = replies.next().await.unwrap().unwrap();

            assert_eq!(message.payload[2], 4);

            let packet = Packet::decode(&message.payload).unwrap();

            assert_eq!(packet.kind, PacketKind::Delta);
            assert_eq!(&packet, expected);
        }

        // A subscriber without local state requires a snapshot.
        let request = ControlMessage::ResyncRequest {
            client_id: "client".into(),
            local_sequence: None,
            required_sequence: latest_sequence,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&request).unwrap())
            .await
            .unwrap();

        let message = replies.next().await.unwrap().unwrap();

        assert_eq!(message.payload[2], 4);

        let snapshot = Packet::decode(&message.payload).unwrap();

        assert_eq!(snapshot.kind, PacketKind::Snapshot);
        assert_eq!(snapshot.sequence, latest_sequence);
        assert_eq!(snapshot.base_sequence, 0);
    };

    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = publisher.control_loop() => {
                panic!("control loop exited: {result:?}");
            }
            _ = client => {}
        }
    })
    .await
    .expect("recovery test timed out");
}

#[tokio::test]
async fn v4_session_does_not_acknowledge_incompatible_client() {
    let transport = LocalTransport::default();
    let topics = SessionTopics::new("incompatible-client");
    let reply_topic = topics.reply_for("client");

    let publisher = PublisherSession::new(transport.clone(), topics.clone(), AgentState::demo())
        .with_wire_version(4)
        .unwrap();

    let mut replies = transport
        .subscribe(vec![reply_topic.clone()])
        .await
        .unwrap();

    let client = async {
        let compatible = ControlMessage::Hello {
            client_id: "client".into(),
            min_version: 2,
            max_version: 4,
            reply_channel: reply_topic.clone(),
        };

        let payload = serde_json::to_vec(&compatible).unwrap();

        // Establish control-loop readiness.
        loop {
            transport
                .publish(&topics.control, payload.clone())
                .await
                .unwrap();

            if let Ok(Some(message)) = timeout(Duration::from_millis(20), replies.next()).await {
                let message = message.unwrap();

                assert!(matches!(
                    serde_json::from_slice::<ControlMessage>(&message.payload).unwrap(),
                    ControlMessage::HelloAck {
                        selected_version: 4,
                        ..
                    }
                ));

                break;
            }
        }

        let incompatible = ControlMessage::Hello {
            client_id: "incompatible".into(),
            min_version: 2,
            max_version: 3,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&incompatible).unwrap())
            .await
            .unwrap();

        // Send a compatible request after the incompatible one.
        // This confirms the control loop processed both requests.
        let sentinel = ControlMessage::Hello {
            client_id: "sentinel".into(),
            min_version: 4,
            max_version: 4,
            reply_channel: reply_topic,
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&sentinel).unwrap())
            .await
            .unwrap();

        let message = replies.next().await.unwrap().unwrap();

        match serde_json::from_slice::<ControlMessage>(&message.payload).unwrap() {
            ControlMessage::HelloAck {
                client_id,
                selected_version,
            } => {
                assert_eq!(client_id, "sentinel");
                assert_eq!(selected_version, 4);
            }
            other => panic!("unexpected response: {other:?}"),
        }
    };

    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = publisher.control_loop() => {
                panic!("control loop exited: {result:?}");
            }
            _ = client => {}
        }
    })
    .await
    .expect("compatibility test timed out");
}

#[tokio::test]
async fn v5_session_recovery_preserves_wire_version() {
    use delta_stream::packet::PacketKind;

    let transport = LocalTransport::default();
    let topics = SessionTopics::new("v5-recovery");
    let reply_topic = topics.reply_for("client");

    let publisher = PublisherSession::new(transport.clone(), topics.clone(), AgentState::demo())
        .with_wire_version(5)
        .unwrap();

    let mut replies = transport
        .subscribe(vec![reply_topic.clone()])
        .await
        .unwrap();

    let mut state = AgentState::demo();
    let mut published = Vec::new();

    for _ in 0..8 {
        state = state.advance();
        published.push(publisher.publish_state(state.clone()).await.unwrap());
    }

    let latest_sequence = published.last().unwrap().sequence;

    let client = async {
        let hello = ControlMessage::Hello {
            client_id: "client".into(),
            min_version: 5,
            max_version: 5,
            reply_channel: reply_topic.clone(),
        };

        let hello_payload = serde_json::to_vec(&hello).unwrap();

        // Establish control-loop readiness.
        loop {
            transport
                .publish(&topics.control, hello_payload.clone())
                .await
                .unwrap();

            if let Ok(Some(message)) = timeout(Duration::from_millis(20), replies.next()).await {
                let message = message.unwrap();

                assert!(matches!(
                    serde_json::from_slice::<ControlMessage>(&message.payload).unwrap(),
                    ControlMessage::HelloAck {
                        selected_version: 5,
                        ..
                    }
                ));

                break;
            }
        }

        // Request replay of the final two packets.
        let request = ControlMessage::ResyncRequest {
            client_id: "client".into(),
            local_sequence: Some(latest_sequence - 2),
            required_sequence: latest_sequence - 1,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&request).unwrap())
            .await
            .unwrap();

        for expected in &published[published.len() - 2..] {
            let message = replies.next().await.unwrap().unwrap();

            assert_eq!(message.payload[2], 5);

            let packet = Packet::decode(&message.payload).unwrap();

            assert_eq!(packet.kind, PacketKind::Delta);
            assert_eq!(&packet, expected);
        }

        // A subscriber without local state requires a snapshot.
        let request = ControlMessage::ResyncRequest {
            client_id: "client".into(),
            local_sequence: None,
            required_sequence: latest_sequence,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&request).unwrap())
            .await
            .unwrap();

        let message = replies.next().await.unwrap().unwrap();

        assert_eq!(message.payload[2], 5);

        let snapshot = Packet::decode(&message.payload).unwrap();

        assert_eq!(snapshot.kind, PacketKind::Snapshot);
        assert_eq!(snapshot.sequence, latest_sequence);
        assert_eq!(snapshot.base_sequence, 0);
        assert_eq!(snapshot.target_hash, Some(snapshot.base_hash));
        let mut decoder = delta_stream::Decoder::default();
        decoder.apply_packet(snapshot).unwrap();
        assert_eq!(decoder.state(), Some(&state));
    };

    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = publisher.control_loop() => {
                panic!("control loop exited: {result:?}");
            }
            _ = client => {}
        }
    })
    .await
    .expect("recovery test timed out");
}

#[tokio::test]
async fn v5_session_does_not_acknowledge_incompatible_client() {
    let transport = LocalTransport::default();
    let topics = SessionTopics::new("incompatible-client");
    let reply_topic = topics.reply_for("client");

    let publisher = PublisherSession::new(transport.clone(), topics.clone(), AgentState::demo())
        .with_wire_version(5)
        .unwrap();

    let mut replies = transport
        .subscribe(vec![reply_topic.clone()])
        .await
        .unwrap();

    let client = async {
        let compatible = ControlMessage::Hello {
            client_id: "client".into(),
            min_version: 2,
            max_version: 5,
            reply_channel: reply_topic.clone(),
        };

        let payload = serde_json::to_vec(&compatible).unwrap();

        // Establish control-loop readiness.
        loop {
            transport
                .publish(&topics.control, payload.clone())
                .await
                .unwrap();

            if let Ok(Some(message)) = timeout(Duration::from_millis(20), replies.next()).await {
                let message = message.unwrap();

                assert!(matches!(
                    serde_json::from_slice::<ControlMessage>(&message.payload).unwrap(),
                    ControlMessage::HelloAck {
                        selected_version: 5,
                        ..
                    }
                ));

                break;
            }
        }

        let incompatible = ControlMessage::Hello {
            client_id: "incompatible".into(),
            min_version: 2,
            max_version: 4,
            reply_channel: reply_topic.clone(),
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&incompatible).unwrap())
            .await
            .unwrap();

        // Send a compatible request after the incompatible one.
        // This confirms the control loop processed both requests.
        let sentinel = ControlMessage::Hello {
            client_id: "sentinel".into(),
            min_version: 5,
            max_version: 5,
            reply_channel: reply_topic,
        };

        transport
            .publish(&topics.control, serde_json::to_vec(&sentinel).unwrap())
            .await
            .unwrap();

        let message = replies.next().await.unwrap().unwrap();

        match serde_json::from_slice::<ControlMessage>(&message.payload).unwrap() {
            ControlMessage::HelloAck {
                client_id,
                selected_version,
            } => {
                assert_eq!(client_id, "sentinel");
                assert_eq!(selected_version, 5);
            }
            other => panic!("unexpected response: {other:?}"),
        }
    };

    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = publisher.control_loop() => {
                panic!("control loop exited: {result:?}");
            }
            _ = client => {}
        }
    })
    .await
    .expect("compatibility test timed out");
}

#[test]
fn shared_session_rejects_wire_version_change() {
    let publisher = PublisherSession::new(
        LocalTransport::default(),
        SessionTopics::new("shared-version"),
        AgentState::demo(),
    );
    let shared = publisher.clone();
    assert!(publisher.with_wire_version(5).is_err());
    assert_eq!(shared.wire_version(), 3);
}

#[tokio::test]
async fn published_session_rejects_wire_version_change() {
    let publisher = PublisherSession::new(
        LocalTransport::default(),
        SessionTopics::new("published-version"),
        AgentState::demo(),
    );
    publisher.publish_state(AgentState::demo()).await.unwrap();
    assert!(publisher.with_wire_version(5).is_err());
}
