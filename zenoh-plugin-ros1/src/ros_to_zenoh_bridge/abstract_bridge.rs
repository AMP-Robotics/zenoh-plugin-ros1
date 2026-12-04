//
// Copyright (c) 2022 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

use std::{sync::Arc, time::Instant};

use rosrust::RawMessageDescription;
use tracing::{debug, error, info};
use zenoh::{bytes::Encoding, internal::bail, key_expr::keyexpr, Result as ZResult, Wait};

use super::{
    bridge_type::BridgeType, ros1_client, topic_descriptor::TopicDescriptor,
    topic_utilities::make_zenoh_key, zenoh_client,
};
use crate::{blockon_runtime, spawn_blocking_runtime, spawn_runtime};

pub struct AbstractBridge {
    _impl: BridgeIml,
}

impl AbstractBridge {
    pub async fn new(
        b_type: BridgeType,
        topic: &TopicDescriptor,
        ros1_client: &ros1_client::Ros1Client,
        zenoh_client: &Arc<zenoh_client::ZenohClient>,
    ) -> ZResult<Self> {
        let _impl = {
            match b_type {
                BridgeType::Publisher => {
                    BridgeIml::Pub(Ros1ToZenoh::new(topic, ros1_client, zenoh_client).await?)
                }
                BridgeType::Subscriber => {
                    BridgeIml::Sub(ZenohToRos1::new(topic, ros1_client, zenoh_client).await?)
                }
                BridgeType::Service => BridgeIml::Service(
                    Ros1ToZenohService::new(topic, ros1_client, zenoh_client).await?,
                ),
                BridgeType::Client => BridgeIml::Client(
                    Ros1ToZenohClient::new(topic, ros1_client, zenoh_client.clone()).await?,
                ),
            }
        };
        Ok(Self { _impl })
    }
}

enum BridgeIml {
    Client(Ros1ToZenohClient),
    Service(Ros1ToZenohService),
    Pub(Ros1ToZenoh),
    Sub(ZenohToRos1),
}

struct Ros1ToZenohClient {
    _service: rosrust::Service,
}
impl Ros1ToZenohClient {
    async fn new(
        topic: &TopicDescriptor,
        ros1_client: &ros1_client::Ros1Client,
        zenoh_client: Arc<zenoh_client::ZenohClient>,
    ) -> ZResult<Ros1ToZenohClient> {
        info!("Creating ROS1 -> Zenoh Client bridge for {:?}", topic);

        let zenoh_key = make_zenoh_key(topic);
        match ros1_client.service::<rosrust::RawMessage, _>(
            topic,
            move |q| -> rosrust::ServiceResult<rosrust::RawMessage> {
                return Self::on_query(&zenoh_key, q, zenoh_client.as_ref());
            },
        ) {
            Ok(service) => Ok(Ros1ToZenohClient { _service: service }),
            Err(e) => {
                bail!("Ros error: {}", e)
            }
        }
    }

    //PRIVATE:
    fn on_query(
        key: &keyexpr,
        query: rosrust::RawMessage,
        zenoh_client: &zenoh_client::ZenohClient,
    ) -> rosrust::ServiceResult<rosrust::RawMessage> {
        return blockon_runtime(Self::do_zenoh_query(key, query, zenoh_client));
    }

    async fn do_zenoh_query(
        key: &keyexpr,
        query: rosrust::RawMessage,
        zenoh_client: &zenoh_client::ZenohClient,
    ) -> rosrust::ServiceResult<rosrust::RawMessage> {
        let started = Instant::now();
        // A query deadline leaves the outcome unknown. Forward each ROS request only once.
        let replies = zenoh_client.make_query_sync(key, query.0).await.map_err(|e| {
            let reason = e.to_string();
            error!(%key, elapsed_ms = started.elapsed().as_millis(), %reason, "Could not start Zenoh service query");
            reason
        })?;
        let reply = replies.recv_async().await.map_err(|e| {
            let reason = format!("Zenoh service query completed without a reply: {e}");
            error!(%key, elapsed_ms = started.elapsed().as_millis(), %reason);
            reason
        })?;
        let replier = reply.replier_id();
        match reply.into_result() {
            Ok(sample) => {
                let data = sample.payload().to_bytes().into_owned();
                debug!(%key, ?replier, elapsed_ms = started.elapsed().as_millis(), bytes = data.len(), "Received Zenoh service reply");
                Ok(rosrust::RawMessage(data))
            }
            Err(e) => {
                let reason = match e.payload().try_to_string() {
                    Ok(text) if !text.is_empty() => text.into_owned(),
                    _ => format!(
                        "Zenoh service error (encoding {}, {} bytes)",
                        e.encoding(),
                        e.payload().len()
                    ),
                };
                error!(%key, ?replier, elapsed_ms = started.elapsed().as_millis(), %reason, "Zenoh service query failed");
                Err(reason)
            }
        }
    }
}

struct Ros1ToZenohService {
    _queryable: zenoh::query::Queryable<()>,
}
impl Ros1ToZenohService {
    async fn new<'b>(
        topic: &TopicDescriptor,
        ros1_client: &ros1_client::Ros1Client,
        zenoh_client: &'b zenoh_client::ZenohClient,
    ) -> ZResult<Ros1ToZenohService> {
        info!(
            "Creating ROS1 -> Zenoh Service bridge for topic {}, datatype {}",
            topic.name, topic.datatype
        );

        match ros1_client.client(topic) {
            Ok(client) => {
                let client_in_arc = Arc::new(client);
                let topic_in_arc = Arc::new(topic.clone());
                let queryable = zenoh_client
                    .make_queryable(make_zenoh_key(topic), move |query| {
                        spawn_runtime(Self::on_query(
                            client_in_arc.clone(),
                            query,
                            topic_in_arc.clone(),
                        ));
                    })
                    .await?;
                Ok(Ros1ToZenohService {
                    _queryable: queryable,
                })
            }
            Err(e) => {
                bail!("Ros error: {}", e.to_string())
            }
        }
    }

    //PRIVATE:
    async fn on_query(
        ros1_client: Arc<rosrust::Client<rosrust::RawMessage>>,
        query: zenoh::query::Query,
        topic: Arc<TopicDescriptor>,
    ) {
        if let Err(e) = Self::reply_to_query(ros1_client, &query, &topic).await {
            error!(key = %query.key_expr(), error = %e, "Could not send Zenoh service reply");
        }
    }

    async fn reply_to_query(
        ros1_client: Arc<rosrust::Client<rosrust::RawMessage>>,
        query: &zenoh::query::Query,
        topic: &TopicDescriptor,
    ) -> ZResult<()> {
        let Some(payload) = query.payload() else {
            let reason = "Zenoh service query is missing a request payload";
            error!(key = %query.key_expr(), %reason);
            return query.reply_err(reason).encoding(Encoding::TEXT_PLAIN).await;
        };

        let started = Instant::now();
        debug!(key = %query.key_expr(), bytes = payload.len(), "Received Zenoh service query for ROS1");
        let payload = rosrust::RawMessage(payload.to_bytes().into_owned());
        let description = RawMessageDescription {
            msg_definition: String::from("*"),
            md5sum: topic.md5.clone(),
            msg_type: topic.datatype.clone(),
        };
        // The rosrust call blocks, so keep it off the async runtime's worker threads.
        let result =
            spawn_blocking_runtime(move || ros1_client.req_with_description(&payload, description))
                .await;

        let reason = match result {
            Ok(Ok(Ok(response))) => {
                debug!(key = %query.key_expr(), elapsed_ms = started.elapsed().as_millis(), bytes = response.0.len(), "Received ROS1 service reply");
                return query.reply(query.key_expr().clone(), response.0).await;
            }
            Ok(Ok(Err(reason))) => reason,
            Ok(Err(e)) => format!("ROS1 service request failed: {e}"),
            Err(e) => format!("ROS1 service task failed: {e}"),
        };
        error!(key = %query.key_expr(), elapsed_ms = started.elapsed().as_millis(), %reason, "ROS1 service query failed");
        query.reply_err(reason).encoding(Encoding::TEXT_PLAIN).await
    }
}

struct Ros1ToZenoh {
    _subscriber: rosrust::Subscriber,
}
impl Ros1ToZenoh {
    async fn new<'b>(
        topic: &TopicDescriptor,
        ros1_client: &ros1_client::Ros1Client,
        zenoh_client: &'b zenoh_client::ZenohClient,
    ) -> ZResult<Ros1ToZenoh> {
        info!(
            "Creating ROS1 -> Zenoh bridge for topic {}, datatype {}",
            topic.name, topic.datatype
        );

        let publisher = zenoh_client.publish(make_zenoh_key(topic)).await?;
        match ros1_client.subscribe(topic, move |msg: rosrust::RawMessage| {
            debug!("ROS1 -> Zenoh: sending {} bytes!", msg.0.len());
            match publisher.put(msg.0).wait() {
                Ok(_) => {}
                Err(e) => {
                    error!("ROS1 -> Zenoh: error publishing: {}", e);
                }
            }
        }) {
            Ok(subscriber) => Ok(Ros1ToZenoh {
                _subscriber: subscriber,
            }),
            Err(e) => {
                bail!("Ros error: {}", e.to_string())
            }
        }
    }
}

struct ZenohToRos1 {
    _subscriber: zenoh::pubsub::Subscriber<()>,
}
impl ZenohToRos1 {
    async fn new(
        topic: &TopicDescriptor,
        ros1_client: &ros1_client::Ros1Client,
        zenoh_client: &Arc<zenoh_client::ZenohClient>,
    ) -> ZResult<Self> {
        info!(
            "Creating Zenoh -> ROS1 bridge for topic {}, datatype {}",
            topic.name, topic.datatype
        );

        match ros1_client.publish(topic) {
            Ok(publisher) => {
                let publisher_in_arc = Arc::new(publisher);
                let subscriber = zenoh_client
                    .subscribe(make_zenoh_key(topic), move |sample| {
                        let publisher_in_arc_cloned = publisher_in_arc.clone();
                        spawn_blocking_runtime(move || {
                            let data = sample.payload().to_bytes();
                            debug!("Zenoh -> ROS1: sending {} bytes!", data.len());
                            match publisher_in_arc_cloned
                                .send(rosrust::RawMessage(data.into_owned()))
                            {
                                Ok(_) => {}
                                Err(e) => {
                                    error!("Zenoh -> ROS1: error publishing: {}", e);
                                }
                            }
                        });
                    })
                    .await?;
                Ok(ZenohToRos1 {
                    _subscriber: subscriber,
                })
            }
            Err(e) => {
                bail!("Ros error: {}", e.to_string())
            }
        }
    }
}
