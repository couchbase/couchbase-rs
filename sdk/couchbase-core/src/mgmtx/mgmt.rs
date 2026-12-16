/*
 *
 *  * Copyright (c) 2025 Couchbase, Inc.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

use crate::cbconfig::{FullBucketConfig, FullClusterConfig, TerseConfig};
use crate::httpx::client::Client;
use crate::httpx::request::{Auth, OnBehalfOfInfo, Request};
use crate::httpx::response::Response;
use crate::mgmtx::error;
use crate::mgmtx::mgmt_query::IndexStatus;
use crate::mgmtx::options::{
    GetAutoFailoverSettingsOptions, GetBucketStatsOptions, GetFullBucketConfigOptions,
    GetFullClusterConfigOptions, GetTerseBucketConfigOptions, GetTerseClusterConfigOptions,
    IndexStatusOptions, LoadSampleBucketOptions,
};
use crate::tracingcomponent::TracingComponent;
use bytes::Bytes;
use http::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

static FIELD_NAME_MAP: LazyLock<HashMap<String, String>> = LazyLock::new(|| {
    HashMap::from([
        (
            "durability_min_level".to_string(),
            "DurabilityMinLevel".to_string(),
        ),
        ("ramquota".to_string(), "RamQuotaMB".to_string()),
        ("replicanumber".to_string(), "ReplicaNumber".to_string()),
        ("maxttl".to_string(), "MaxTTL".to_string()),
        ("history".to_string(), "HistoryEnabled".to_string()),
        ("numvbuckets".to_string(), "numVBuckets".to_string()),
    ])
});

#[derive(Debug)]
pub struct Management<C: Client> {
    pub http_client: Arc<C>,
    pub user_agent: String,
    pub endpoint: String,
    pub canonical_endpoint: String,
    pub auth: Auth,
    pub(crate) tracing: Arc<TracingComponent>,
}

impl<C: Client> Management<C> {
    pub fn new_request(
        &self,
        method: Method,
        path: impl Into<String>,
        content_type: impl Into<String>,
        on_behalf_of: Option<OnBehalfOfInfo>,
        headers: Option<HashMap<&str, &str>>,
        body: Option<Bytes>,
    ) -> Request {
        let auth = if let Some(obo) = on_behalf_of {
            Auth::OnBehalfOf(OnBehalfOfInfo {
                username: obo.username,
                password_or_domain: obo.password_or_domain,
            })
        } else {
            self.auth.clone()
        };

        let mut req = Request::new(method, format!("{}/{}", self.endpoint, path.into()))
            .auth(auth)
            .service(crate::service_type::ServiceType::MGMT)
            .user_agent(self.user_agent.clone())
            .content_type(content_type.into())
            .body(body);

        if let Some(headers) = headers {
            for (key, value) in headers.into_iter() {
                req = req.add_header(key, value);
            }
        }

        req
    }

    pub async fn execute(
        &self,
        method: Method,
        path: impl Into<String>,
        content_type: impl Into<String>,
        on_behalf_of: Option<OnBehalfOfInfo>,
        headers: Option<HashMap<&str, &str>>,
        body: Option<Bytes>,
    ) -> error::Result<Response> {
        let req = self.new_request(method, path, content_type, on_behalf_of, headers, body);

        self.http_client
            .execute(req)
            .await
            .map_err(error::Error::from)
    }

    pub(crate) async fn decode_common_error(
        method: Method,
        path: String,
        feature: impl Into<String>,
        response: Response,
    ) -> error::Error {
        let status = response.status();
        let url = response.url().to_string();
        let body = match response.bytes().await {
            Ok(b) => b,
            Err(e) => {
                return error::Error::new_message_error(format!(
                    "could not parse response body: {e}"
                ))
            }
        };

        let body_str = match String::from_utf8(body.to_vec()) {
            Ok(s) => s,
            Err(e) => {
                return error::Error::new_message_error(format!(
                    "could not parse error response: {e}"
                ))
            }
        };

        let lower_body_str = body_str.to_lowercase();

        let kind = if lower_body_str.contains("not found") && lower_body_str.contains("collection")
        {
            error::ServerErrorKind::CollectionNotFound
        } else if lower_body_str.contains("not found") && lower_body_str.contains("scope") {
            error::ServerErrorKind::ScopeNotFound
        } else if lower_body_str.contains("not found") && lower_body_str.contains("bucket") {
            error::ServerErrorKind::BucketNotFound
        } else if (lower_body_str.contains("not found") && lower_body_str.contains("user"))
            || lower_body_str.contains("unknown user")
        {
            error::ServerErrorKind::UserNotFound
        } else if (lower_body_str.contains("not found") && lower_body_str.contains("group"))
            || lower_body_str.contains("unknown group")
        {
            error::ServerErrorKind::GroupNotFound
        } else if lower_body_str.contains("already exists") && lower_body_str.contains("collection")
        {
            error::ServerErrorKind::CollectionExists
        } else if lower_body_str.contains("already exists") && lower_body_str.contains("scope") {
            error::ServerErrorKind::ScopeExists
        } else if lower_body_str.contains("already exists") && lower_body_str.contains("bucket") {
            error::ServerErrorKind::BucketExists
        } else if lower_body_str.contains("flush is disabled") {
            error::ServerErrorKind::FlushDisabled
        } else if lower_body_str.contains("requested resource not found")
            || lower_body_str.contains("non existent bucket")
        {
            error::ServerErrorKind::BucketNotFound
        } else if lower_body_str.contains("not yet complete, but will continue") {
            error::ServerErrorKind::OperationDelayed
        } else if status == 400 {
            let s_err = Self::parse_for_invalid_arg(&lower_body_str);
            if let Some(ia) = s_err {
                let key = ia.0;
                if FIELD_NAME_MAP.contains_key(&key) {
                    error::ServerErrorKind::ServerInvalidArg {
                        arg: Some(key),
                        reason: ia.1,
                    }
                } else {
                    error::ServerErrorKind::ServerInvalidArg {
                        arg: None,
                        reason: body_str.to_string(),
                    }
                }
            } else if lower_body_str.contains("not allowed on this type of bucket") {
                error::ServerErrorKind::ServerInvalidArg {
                    arg: Some("historyEnabled".to_string()),
                    reason: body_str.to_string(),
                }
            } else if lower_body_str.contains("already loaded") {
                error::ServerErrorKind::SampleAlreadyLoaded
            } else if lower_body_str.contains("not a valid sample") {
                error::ServerErrorKind::InvalidSampleBucket
            } else {
                error::ServerErrorKind::ServerInvalidArg {
                    arg: None,
                    reason: body_str.to_string(),
                }
            }
        } else if status == 404 {
            error::ServerErrorKind::UnsupportedFeature {
                feature: feature.into(),
            }
        } else if status == 401 {
            error::ServerErrorKind::AccessDenied
        } else {
            error::ServerErrorKind::Unknown
        };

        error::ServerError::new(status, url, method, path, body_str, kind).into()
    }

    fn parse_for_invalid_arg(body: &str) -> Option<(String, String)> {
        let inv_arg: ServerErrors = match serde_json::from_str(body) {
            Ok(i) => i,
            Err(_e) => {
                return None;
            }
        };

        if let Some((k, v)) = inv_arg.errors.into_iter().next() {
            return Some((k, v));
        }

        None
    }

    /// Counted as an attempt in the periodic stats (e.g. polling for a change to take effect).
    pub async fn get_terse_cluster_config(
        &self,
        opts: &GetTerseClusterConfigOptions<'_>,
    ) -> error::Result<TerseConfig> {
        parse_json_body(
            &self
                .terse_config_bytes(
                    "pools/default/nodeServices".to_string(),
                    "get_terse_cluster_config",
                    opts.on_behalf_of_info,
                    false,
                )
                .await?,
        )
    }

    /// Fetched as config housekeeping: not counted as an attempt in the periodic stats.
    pub async fn get_terse_cluster_config_bytes(
        &self,
        opts: &GetTerseClusterConfigOptions<'_>,
    ) -> error::Result<Bytes> {
        self.terse_config_bytes(
            "pools/default/nodeServices".to_string(),
            "get_terse_cluster_config",
            opts.on_behalf_of_info,
            true,
        )
        .await
    }

    async fn terse_config_bytes(
        &self,
        path: String,
        feature: &str,
        on_behalf_of_info: Option<&OnBehalfOfInfo>,
        is_housekeeping: bool,
    ) -> error::Result<Bytes> {
        let method = Method::GET;
        let req = self
            .new_request(
                method.clone(),
                &path,
                "",
                on_behalf_of_info.cloned(),
                None,
                None,
            )
            .housekeeping(is_housekeeping);
        let resp = self
            .http_client
            .execute(req)
            .await
            .map_err(error::Error::from)?;

        if resp.status() != 200 {
            return Err(Self::decode_common_error(method, path, feature, resp).await);
        }

        read_response_body(resp).await
    }

    pub async fn get_full_cluster_config(
        &self,
        opts: &GetFullClusterConfigOptions<'_>,
    ) -> error::Result<FullClusterConfig> {
        let method = Method::GET;
        let path = "pools/default".to_string();

        let resp = self
            .execute(
                method.clone(),
                &path,
                "",
                opts.on_behalf_of_info.cloned(),
                None,
                None,
            )
            .await?;

        if resp.status() != 200 {
            return Err(
                Self::decode_common_error(method, path, "get_full_cluster_config", resp).await,
            );
        }

        parse_response_json(resp).await
    }

    /// Counted as an attempt in the periodic stats (e.g. polling for a change to take effect).
    pub async fn get_terse_bucket_config(
        &self,
        opts: &GetTerseBucketConfigOptions<'_>,
    ) -> error::Result<TerseConfig> {
        parse_json_body(
            &self
                .terse_config_bytes(
                    format!("pools/default/b/{}", opts.bucket_name),
                    "get_terse_bucket_config",
                    opts.on_behalf_of_info,
                    false,
                )
                .await?,
        )
    }

    /// Fetched as config housekeeping: not counted as an attempt in the periodic stats.
    pub async fn get_terse_bucket_config_bytes(
        &self,
        opts: &GetTerseBucketConfigOptions<'_>,
    ) -> error::Result<Bytes> {
        self.terse_config_bytes(
            format!("pools/default/b/{}", opts.bucket_name),
            "get_terse_bucket_config",
            opts.on_behalf_of_info,
            true,
        )
        .await
    }

    pub async fn get_full_bucket_config(
        &self,
        opts: &GetFullBucketConfigOptions<'_>,
    ) -> error::Result<FullBucketConfig> {
        let method = Method::GET;
        let path = format!("pools/default/buckets/{}", opts.bucket_name);

        let resp = self
            .execute(
                method.clone(),
                &path,
                "",
                opts.on_behalf_of_info.cloned(),
                None,
                None,
            )
            .await?;

        if resp.status() != 200 {
            return Err(
                Self::decode_common_error(method, path, "get_full_bucket_config", resp).await,
            );
        }

        parse_response_json(resp).await
    }

    pub async fn load_sample_bucket(
        &self,
        opts: &LoadSampleBucketOptions<'_>,
    ) -> error::Result<()> {
        let method = Method::POST;
        let path = "sampleBuckets/install";
        let body = Bytes::from(opts.bucket_name.to_string());

        let resp = self
            .execute(
                method.clone(),
                path,
                "application/json",
                opts.on_behalf_of_info.cloned(),
                None,
                Some(body),
            )
            .await?;

        if resp.status() != 202 {
            return Err(Self::decode_common_error(
                method,
                path.to_string(),
                "load_sample_bucket",
                resp,
            )
            .await);
        }

        Ok(())
    }

    pub async fn index_status(&self, opts: &IndexStatusOptions<'_>) -> error::Result<IndexStatus> {
        let method = Method::GET;
        let path = "indexStatus";

        let resp = self
            .execute(
                method.clone(),
                path,
                "application/json",
                opts.on_behalf_of_info.cloned(),
                None,
                None,
            )
            .await?;

        if resp.status() != 200 {
            return Err(
                Self::decode_common_error(method, path.to_string(), "index_status", resp).await,
            );
        }

        parse_response_json(resp).await
    }

    pub async fn get_auto_failover_settings(
        &self,
        opts: &GetAutoFailoverSettingsOptions<'_>,
    ) -> error::Result<AutoFailoverSettings> {
        let method = Method::GET;
        let path = "settings/autoFailover";

        let resp = self
            .execute(
                method.clone(),
                path,
                "",
                opts.on_behalf_of_info.cloned(),
                None,
                None,
            )
            .await?;

        if resp.status() != 200 {
            return Err(Self::decode_common_error(
                method,
                path.to_string(),
                "get_autofailover_settings",
                resp,
            )
            .await);
        }

        parse_response_json(resp).await
    }

    pub async fn get_bucket_stats(
        &self,
        opts: &GetBucketStatsOptions<'_>,
    ) -> error::Result<Box<RawValue>> {
        let method = Method::GET;
        let path = format!("pools/default/buckets/{}/stats", opts.bucket_name);

        let resp = self
            .execute(
                method.clone(),
                &path,
                "",
                opts.on_behalf_of_info.cloned(),
                None,
                None,
            )
            .await?;

        if resp.status() != 200 {
            return Err(Self::decode_common_error(method, path, "get_bucket_stats", resp).await);
        }

        parse_response_json(resp).await
    }
}

pub(crate) async fn parse_response_json<T: DeserializeOwned>(resp: Response) -> error::Result<T> {
    parse_json_body(&read_response_body(resp).await?)
}

async fn read_response_body(resp: Response) -> error::Result<Bytes> {
    resp.bytes()
        .await
        .map_err(|e| error::Error::new_message_error(format!("could not read response: {e}")))
}

fn parse_json_body<T: DeserializeOwned>(body: &[u8]) -> error::Result<T> {
    serde_json::from_slice(body)
        .map_err(|e| error::Error::new_message_error(format!("could not parse response: {e}")))
}

#[derive(Deserialize)]
struct ServerErrors {
    errors: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct AutoFailoverSettings {
    pub enabled: bool,
    #[serde(deserialize_with = "deserialize_duration_secs")]
    pub timeout: Duration,
    pub count: usize,
    #[serde(rename = "failoverOnDataDiskIssues")]
    pub failover_on_data_disk_issues: FailoverOnDataDiskIssues,
    #[serde(rename = "maxCount")]
    pub max_count: usize,
    pub can_abort_rebalance: bool,
    #[serde(rename = "failoverPreserveDurabilityMajority")]
    pub failover_preserve_durability_majority: Option<bool>,
    #[serde(rename = "failoverOnDataDiskNonResponsiveness")]
    pub failover_on_data_disk_non_responsiveness: Option<bool>,
    #[serde(rename = "allowFailoverEphemeralNoReplicas")]
    pub allow_failover_ephemeral_no_replicas: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct FailoverOnDataDiskIssues {
    pub enabled: bool,
    #[serde(rename = "timePeriod", deserialize_with = "deserialize_duration_secs")]
    pub time_period: Duration,
}

#[derive(Debug, Deserialize)]
pub struct FailoverOnDataDiskNonResponsiveness {
    pub enabled: bool,
    #[serde(rename = "timePeriod", deserialize_with = "deserialize_duration_secs")]
    pub time_period: Duration,
}

fn deserialize_duration_secs<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let secs: u64 = Deserialize::deserialize(deserializer)?;
    Ok(Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::httpx::client::{ClientConfig, ReqwestClient};
    use crate::httpx::connection_log::tests::serve_once;
    use crate::httpx::request::BasicAuth;
    use crate::stats::{StatsCollector, StatsService};

    const CONFIG: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";

    async fn management(stats: &Arc<StatsCollector>) -> Management<ReqwestClient> {
        let addr = serve_once(CONFIG).await;
        Management {
            http_client: Arc::new(
                ReqwestClient::new(ClientConfig::new().stats(stats.clone())).unwrap(),
            ),
            user_agent: "test".to_string(),
            endpoint: format!("http://{addr}"),
            canonical_endpoint: format!("http://{addr}"),
            auth: Auth::BasicAuth(BasicAuth::new("user", "pass")),
            tracing: Default::default(),
        }
    }

    fn management_attempts(stats: &StatsCollector) -> u64 {
        stats.rotate().service(StatsService::Management).attempts
    }

    #[tokio::test]
    async fn config_fetches_are_housekeeping() {
        let stats = Arc::new(StatsCollector::new(true));

        let mgmt = management(&stats).await;
        mgmt.get_terse_cluster_config_bytes(&GetTerseClusterConfigOptions {
            on_behalf_of_info: None,
        })
        .await
        .unwrap();
        let mgmt = management(&stats).await;
        mgmt.get_terse_bucket_config_bytes(&GetTerseBucketConfigOptions {
            on_behalf_of_info: None,
            bucket_name: "default",
        })
        .await
        .unwrap();
        assert_eq!(management_attempts(&stats), 0);

        let mgmt = management(&stats).await;
        // "{}" is not a terse config, but the attempt was made.
        let _ = mgmt
            .get_terse_bucket_config(&GetTerseBucketConfigOptions {
                on_behalf_of_info: None,
                bucket_name: "default",
            })
            .await;
        assert_eq!(management_attempts(&stats), 1);
    }
}
