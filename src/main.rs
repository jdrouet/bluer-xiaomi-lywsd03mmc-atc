use anyhow::Context;
use bluer::{AdapterEvent, Address, DiscoveryFilter};
use opentelemetry::{
    InstrumentationScope, KeyValue,
    metrics::{Counter, Gauge},
    trace::TracerProvider,
};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{Resource, trace::BatchSpanProcessor};
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::{Layer, layer::SubscriberExt, util::SubscriberInitExt};

const SERVICE_ID: uuid::Uuid = uuid::Uuid::from_u128(488837762788578050050668711589115);

fn otel_filter() -> tracing_subscriber::EnvFilter {
    let level = std::env::var("OTEL_INNER_LEVEL").unwrap_or_else(|_| String::from("off"));
    tracing_subscriber::EnvFilter::from_default_env()
        .add_directive(format!("h2={level}").parse().unwrap())
        .add_directive(format!("hyper_util={level}").parse().unwrap())
        .add_directive(format!("opentelemetry={level}").parse().unwrap())
        .add_directive(format!("reqwest={level}").parse().unwrap())
        .add_directive(format!("tonic={level}").parse().unwrap())
        .add_directive(format!("tower={level}").parse().unwrap())
}

struct OpentelemetryConfig {
    endpoint: String,
    environment: String,
    service_name: &'static str,
}

impl OpentelemetryConfig {
    fn from_env() -> anyhow::Result<Self> {
        let endpoint = std::env::var("OTEL_COLLECTOR_ENDPOINT")?;
        let environment = std::env::var("ENV").unwrap_or_else(|_| "local".into());
        Ok(Self {
            endpoint,
            environment,
            service_name: env!("CARGO_PKG_NAME"),
        })
    }

    fn resources(&self) -> Resource {
        use opentelemetry_semantic_conventions::resource;

        Resource::builder()
            .with_attribute(KeyValue::new(
                resource::SERVICE_NAME,
                self.service_name.to_string(),
            ))
            .with_attribute(KeyValue::new(
                "deployment.environment",
                self.environment.clone(),
            ))
            .build()
    }

    fn setup_metrics(&self) -> anyhow::Result<()> {
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_tonic()
            .with_protocol(opentelemetry_otlp::Protocol::Grpc)
            .with_endpoint(self.endpoint.to_string())
            .build()?;

        let provider = opentelemetry_sdk::metrics::MeterProviderBuilder::default()
            .with_periodic_exporter(exporter)
            .with_resource(self.resources())
            .build();

        opentelemetry::global::set_meter_provider(provider);

        Ok(())
    }

    fn setup_traces(&self) -> anyhow::Result<()> {
        let span_exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_protocol(opentelemetry_otlp::Protocol::Grpc)
            .with_endpoint(self.endpoint.to_string())
            .build()?;

        let span_processor = BatchSpanProcessor::builder(span_exporter).build();

        let tracer_provider = opentelemetry_sdk::trace::TracerProviderBuilder::default()
            .with_span_processor(span_processor)
            .with_resource(self.resources())
            .build();

        let scope = InstrumentationScope::builder(self.service_name)
            .with_version(env!("CARGO_PKG_VERSION"))
            .with_schema_url(opentelemetry_semantic_conventions::SCHEMA_URL)
            .with_attributes(None)
            .build();
        let tracer = tracer_provider.tracer_with_scope(scope);

        opentelemetry::global::set_tracer_provider(tracer_provider);

        let telemetry = OpenTelemetryLayer::new(tracer);

        let log_exporter = opentelemetry_otlp::LogExporter::builder()
            .with_tonic()
            .with_protocol(opentelemetry_otlp::Protocol::Grpc)
            .with_endpoint(self.endpoint.to_string())
            .build()?;

        let log_provider = opentelemetry_sdk::logs::SdkLoggerProvider::builder()
            .with_resource(self.resources())
            .with_batch_exporter(log_exporter)
            .build();

        let otel_layer =
            opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&log_provider)
                .with_filter(otel_filter());

        tracing_subscriber::registry()
            .with(telemetry.with_filter(otel_filter()))
            .with(otel_layer.with_filter(otel_filter()))
            .with(tracing_subscriber::fmt::layer().with_filter(otel_filter()))
            .try_init()?;

        Ok(())
    }

    fn setup(&self) -> anyhow::Result<()> {
        self.setup_metrics()?;
        self.setup_traces()?;
        Ok(())
    }
}

const TEMPERATURE_INDEX: usize = 6;
const HUMIDITY_INDEX: usize = 8;
const BATTERY_INDEX: usize = 9;

fn read_temperature(data: &[u8]) -> Option<f64> {
    let index = TEMPERATURE_INDEX;
    let value = [*data.get(index)?, *data.get(index + 1)?];
    Some(i16::from_be_bytes(value) as f64 / 10.0)
}

fn read_humidity(data: &[u8]) -> Option<f64> {
    read_u8(data, HUMIDITY_INDEX).map(|v| v as f64)
}

fn read_battery(data: &[u8]) -> Option<f64> {
    read_u8(data, BATTERY_INDEX).map(|v| v as f64)
}

fn read_u8(data: &[u8], index: usize) -> Option<u8> {
    data.get(index).copied()
}

async fn shutdown_signal(token: CancellationToken) {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("shutdown requested");

    token.cancel();
}

struct Runner {
    adapter: bluer::Adapter,
    cancel: CancellationToken,
    event_count: Counter<u64>,
    temperature: Gauge<f64>,
    humidity: Gauge<f64>,
    battery: Gauge<f64>,
}

impl Runner {
    async fn new() -> anyhow::Result<Self> {
        let meter = opentelemetry::global::meter("sensor");

        let session = bluer::Session::new()
            .await
            .context("unable to create session")?;
        let adapter = session
            .default_adapter()
            .await
            .context("unable to find default adapter")?;

        Ok(Self {
            adapter,
            cancel: CancellationToken::new(),
            event_count: meter
                .u64_counter("system.bluetooth.event")
                .with_description("Number of received events")
                .build(),
            temperature: meter
                .f64_gauge("measurement.temperature")
                .with_unit("degree celcius")
                .build(),
            humidity: meter
                .f64_gauge("measurement.humidity")
                .with_unit("percentage")
                .build(),
            battery: meter
                .f64_gauge("system.battery")
                .with_unit("percentage")
                .build(),
        })
    }

    async fn handle_device_added(&self, address: Address) -> anyhow::Result<()> {
        let device = self
            .adapter
            .device(address)
            .context("unable to get device")?;
        let mut attributes = Vec::with_capacity(2);
        attributes.push(KeyValue::new("address", address.to_string()));
        if let Some(name) = device.name().await.context("unable to get device name")? {
            Span::current().record("device.name", &name);
            attributes.push(KeyValue::new("name", name))
        }
        if let Some(mut service_data) = device
            .service_data()
            .await
            .context("unable to get service data")?
        {
            if let Some(data) = service_data.remove(&SERVICE_ID) {
                if let Some(value) = read_temperature(&data) {
                    self.temperature.record(value, &attributes);
                }
                if let Some(value) = read_humidity(&data) {
                    self.humidity.record(value, &attributes);
                }
                if let Some(value) = read_battery(&data) {
                    self.battery.record(value, &attributes);
                }
            } else {
                tracing::debug!(
                    message = "incompatible device",
                    address = %address,
                );
            }
        }
        Ok(())
    }

    async fn scan(&self) -> anyhow::Result<()> {
        tracing::info!("starting reader");
        self.adapter
            .set_discovery_filter(DiscoveryFilter {
                // uuids: HashSet::from_iter([SERVICE_ID]),
                // transport: bluer::DiscoveryTransport::Auto,
                ..Default::default()
            })
            .await
            .context("unable to set discovery filter")?;
        tracing::info!("preparing reader");
        let mut events = self.adapter.discover_devices_with_changes().await?;
        while let Some(event) = events.next().await {
            self.event_count.add(
                1,
                &[KeyValue::new(
                    "kind",
                    match event {
                        AdapterEvent::DeviceAdded(_) => "device-added",
                        AdapterEvent::DeviceRemoved(_) => "device-removed",
                        AdapterEvent::PropertyChanged(_) => "property-changed",
                    },
                )],
            );
            match event {
                AdapterEvent::DeviceAdded(address) => {
                    if let Err(err) = self.handle_device_added(address).await {
                        tracing::warn!(
                            message = "unable to handle device",
                            address = %address,
                            error = ?err,
                        );
                    }
                    //
                }
                AdapterEvent::DeviceRemoved(address) => {
                    tracing::debug!(message = "device removed", address = %address);
                }
                AdapterEvent::PropertyChanged(property) => {
                    tracing::debug!(message = "property changed", property = ?property);
                }
            }
        }
        tracing::info!("stopped reader");
        Ok(())
    }

    async fn scan_forever(&self) -> anyhow::Result<()> {
        while !self.cancel.is_cancelled() {
            tokio::select! {
                res = self.scan() => {
                    res?;
                }
                _ = self.cancel.cancelled() => {
                    tracing::info!("stop scanning");
                }
            }
        }
        Ok(())
    }

    async fn run(self) -> anyhow::Result<()> {
        tracing::info!("starting");
        self.adapter
            .set_powered(true)
            .await
            .context("unable to power bluetooth adapter")?;
        let token = self.cancel.clone();
        tokio::spawn(shutdown_signal(token));
        self.scan_forever().await?;
        tracing::info!("completed");
        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    OpentelemetryConfig::from_env()?.setup()?;
    Runner::new().await?.run().await
}
