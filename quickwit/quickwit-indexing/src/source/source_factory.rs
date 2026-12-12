// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use quickwit_config::SourceParams;
use quickwit_proto::metastore::SourceType;
use quickwit_proto::types::SourceId;
use thiserror::Error;

use super::ingest::IngestSource;
use super::ingest_api_source::IngestApiSource;
use super::stdin_source::StdinSource;
use super::{FileSource, Source, SourceRuntime, VecSource, VoidSource};

// Keep construction errors distinct from a top-level metastore NotFound, which the
// indexing pipeline interprets as a deleted index rather than a failed source startup.
#[derive(Debug, Error)]
#[error("failed to create source `{source_id}` of type `{source_type}`. Cause: {error:?}")]
pub(crate) struct SourceCreationError {
    source_id: SourceId,
    source_type: SourceType,
    #[source]
    error: anyhow::Error,
}

pub(crate) async fn load_source(
    runtime: SourceRuntime,
    params: SourceParams,
) -> Result<Box<dyn Source>, SourceCreationError> {
    let source_id = runtime.source_id().to_string();
    let source_type = params.source_type();
    create_source(runtime, params)
        .await
        .map_err(|error| SourceCreationError {
            source_id,
            source_type,
            error,
        })
}

async fn create_source(
    runtime: SourceRuntime,
    params: SourceParams,
) -> anyhow::Result<Box<dyn Source>> {
    let source: Box<dyn Source> = match params {
        SourceParams::File(params) => Box::new(FileSource::try_new(runtime, params).await?),
        SourceParams::Ingest => Box::new(IngestSource::new(runtime)),
        SourceParams::IngestApi => Box::new(IngestApiSource::try_new(runtime).await?),
        SourceParams::IngestCli => anyhow::bail!("the CLI source requires a file or stdin input"),
        SourceParams::Stdin => Box::new(StdinSource::new()),
        SourceParams::Vec(params) => Box::new(VecSource::try_new(runtime, params).await?),
        SourceParams::Void(_) => Box::new(VoidSource),
        #[cfg(feature = "gcp-pubsub")]
        SourceParams::PubSub(params) => {
            Box::new(super::GcpPubSubSource::try_new(runtime, params).await?)
        }
        #[cfg(not(feature = "gcp-pubsub"))]
        SourceParams::PubSub(_) => {
            anyhow::bail!("Quickwit was compiled without the `gcp-pubsub` feature")
        }
        #[cfg(feature = "kafka")]
        SourceParams::Kafka(params) => {
            Box::new(super::KafkaSource::try_new(runtime, params).await?)
        }
        #[cfg(not(feature = "kafka"))]
        SourceParams::Kafka(_) => {
            anyhow::bail!("Quickwit was compiled without the `kafka` feature")
        }
        #[cfg(feature = "kinesis")]
        SourceParams::Kinesis(params) => {
            Box::new(super::KinesisSource::try_new(runtime, params).await?)
        }
        #[cfg(not(feature = "kinesis"))]
        SourceParams::Kinesis(_) => {
            anyhow::bail!("Quickwit was compiled without the `kinesis` feature")
        }
        #[cfg(feature = "pulsar")]
        SourceParams::Pulsar(params) => {
            Box::new(super::PulsarSource::try_new(runtime, params).await?)
        }
        #[cfg(not(feature = "pulsar"))]
        SourceParams::Pulsar(_) => {
            anyhow::bail!("Quickwit was compiled without the `pulsar` feature")
        }
    };
    Ok(source)
}

#[cfg(test)]
mod tests {
    use quickwit_config::{SourceConfig, SourceParams};
    use quickwit_proto::types::IndexUid;

    use crate::source::tests::SourceRuntimeBuilder;

    #[tokio::test]
    async fn test_source_loader_success() -> anyhow::Result<()> {
        let config = SourceConfig::for_test("test-source", SourceParams::void());
        let source = SourceRuntimeBuilder::new(IndexUid::for_test("test-index", 0), config)
            .build_source()
            .await?;
        assert_eq!(source.name(), "VoidSource");
        Ok(())
    }

    #[cfg(not(feature = "kafka"))]
    #[tokio::test]
    async fn test_disabled_connector_reports_missing_feature() {
        let params = quickwit_config::KafkaSourceParams {
            topic: "logs".to_string(),
            client_log_level: None,
            client_params: serde_json::Value::Null,
            enable_backfill_mode: false,
        };
        let config = SourceConfig::for_test("test-kafka", SourceParams::Kafka(params));
        let error = SourceRuntimeBuilder::new(IndexUid::for_test("test-index", 0), config)
            .build_source()
            .await
            .err()
            .expect("Kafka requires the kafka feature");
        assert!(error.to_string().contains("test-kafka"));
        assert!(error.to_string().contains("without the `kafka` feature"));
    }

    #[tokio::test]
    async fn test_cli_placeholder_is_not_a_runnable_source() {
        let config = SourceConfig::cli();
        let source_id = config.source_id.clone();
        let error = SourceRuntimeBuilder::new(IndexUid::for_test("test-index", 0), config)
            .build_source()
            .await
            .err()
            .expect("expected CLI placeholder to be rejected");
        assert!(error.to_string().contains(&source_id));
        assert!(error.to_string().contains("file or stdin"));
    }
}
