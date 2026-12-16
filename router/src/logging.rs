use opentelemetry::trace::TraceContextExt;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{global, KeyValue};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;
use std::fmt;
use text_embeddings_backend::OtlpProtocol;
use tracing::{Event, Subscriber};
use std::sync::{Arc, OnceLock};
use tracing::dispatcher::WeakDispatch;
use tracing::Dispatch;
use tracing_subscriber::fmt::format::{Format, Json, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

type ExporterError = Box<dyn std::error::Error + Send + Sync>;

fn env_endpoint(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn otlp_exporter(endpoint: &str, protocol: OtlpProtocol) -> Result<SpanExporter, ExporterError> {
    let traces_endpoint = env_endpoint("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT");
    let generic_endpoint = env_endpoint("OTEL_EXPORTER_OTLP_ENDPOINT");
    match protocol {
        OtlpProtocol::Grpc => {
            let endpoint = traces_endpoint
                .or(generic_endpoint)
                .unwrap_or_else(|| endpoint.to_owned());
            Ok(SpanExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint)
                .build()?)
        }
        OtlpProtocol::HttpProto => {
            let (endpoint, signal_path) = match traces_endpoint {
                Some(traces_endpoint) => (traces_endpoint, false),
                None => (generic_endpoint.unwrap_or_else(|| endpoint.to_owned()), true),
            };
            let endpoint = endpoint.as_str();
            let invalid_endpoint = || {
                ExporterError::from(
                    "Invalid OTLP HTTP endpoint: expected an HTTP(S) URL without a fragment",
                )
            };
            let uri = endpoint
                .parse::<::http::Uri>()
                .map_err(|_| invalid_endpoint())?;
            if uri.authority().is_none() {
                return Err(invalid_endpoint());
            }
            let mut url = reqwest::Url::parse(endpoint).map_err(|_| invalid_endpoint())?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || url.fragment().is_some()
            {
                return Err(invalid_endpoint());
            }
            if signal_path {
                let path = url.path().trim_end_matches('/');
                let trace_path = if path.ends_with("/v1/traces") {
                    path.to_owned()
                } else {
                    format!("{path}/v1/traces")
                };
                url.set_path(&trace_path);
            }
            Ok(SpanExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(url.as_str())
                .build()?)
        }
    }
}

/// JSON event formatter that adds the OpenTelemetry `trace_id` and `span_id` of the
/// current span to each record, so log lines can be matched with their exported trace.
/// Records outside of a span, or without the OpenTelemetry layer, are left unchanged.
struct JsonWithTraceIds(Format<Json>, DispatchSlot);

#[derive(Clone, Default)]
struct DispatchSlot(Arc<OnceLock<WeakDispatch>>);

impl<S: Subscriber> Layer<S> for DispatchSlot {
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        let _ = self.0.set(dispatch.downgrade());
    }
}

impl<S, N> FormatEvent<S, N> for JsonWithTraceIds
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let ids = ctx
            .event_scope()
            .and_then(|mut scope| scope.next().map(|span| span.id()))
            .and_then(|id| {
                let dispatch = self.1 .0.get()?.upgrade()?;
                tracing_opentelemetry::get_otel_context(&id, &dispatch)
            })
            .and_then(|cx| {
                let span_context = cx.span().span_context().clone();
                span_context
                    .is_valid()
                    .then(|| (span_context.trace_id(), span_context.span_id()))
            });

        let Some((trace_id, span_id)) = ids else {
            return self.0.format_event(ctx, writer, event);
        };

        let mut line = String::new();
        self.0.format_event(ctx, Writer::new(&mut line), event)?;
        // The JSON formatter writes one object per line, so the ids go before the closing brace
        match line.trim_end().strip_suffix('}') {
            Some(record) => writeln!(
                writer,
                "{record},\"trace_id\":\"{trace_id}\",\"span_id\":\"{span_id}\"}}"
            ),
            None => writer.write_str(&line),
        }
    }
}

#[cfg(feature = "http")]
pub mod http {
    use axum::{extract::Request, middleware::Next, response::Response};
    use opentelemetry::propagation::Extractor;
    use opentelemetry::trace::{SpanContext, TraceContextExt};
    use opentelemetry::trace::{SpanId, TraceFlags, TraceId};
    use opentelemetry::{global, Context};
    use tracing::Instrument;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    struct HeaderExtractor<'a>(&'a axum::http::HeaderMap);

    impl Extractor for HeaderExtractor<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).and_then(|value| value.to_str().ok())
        }

        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(|key| key.as_str()).collect()
        }
    }

    pub async fn otel_server_span(request: Request, next: Next) -> Response {
        let parent = global::get_text_map_propagator(|propagator| {
            propagator.extract(&HeaderExtractor(request.headers()))
        });
        let route = request
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .map(|path| path.as_str().to_owned())
            .unwrap_or_else(|| request.uri().path().to_owned());
        let span = tracing::info_span!(
            "HTTP request",
            otel.name = %format!("{} {}", request.method(), route),
            otel.kind = "server",
            http.request.method = %request.method(),
            http.route = %route,
            url.path = %request.uri().path(),
            http.response.status_code = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        let _ = span.set_parent(parent);
        let response = next.run(request).instrument(span.clone()).await;
        let status = response.status();
        span.record("http.response.status_code", status.as_u16());
        if status.is_server_error() {
            span.record("otel.status_code", "ERROR");
        }
        response
    }
    struct TraceParent {
        #[allow(dead_code)]
        version: u8,
        trace_id: TraceId,
        parent_id: SpanId,
        trace_flags: TraceFlags,
    }

    fn parse_traceparent(header_value: &str) -> Option<TraceParent> {
        let parts: Vec<&str> = header_value.split('-').collect();
        if parts.len() != 4 {
            return None;
        }

        let version = u8::from_str_radix(parts[0], 16).ok()?;
        if version == 0xff {
            return None;
        }

        let trace_id = TraceId::from_hex(parts[1]).ok()?;
        let parent_id = SpanId::from_hex(parts[2]).ok()?;
        let trace_flags = u8::from_str_radix(parts[3], 16).ok()?;

        Some(TraceParent {
            version,
            trace_id,
            parent_id,
            trace_flags: TraceFlags::new(trace_flags),
        })
    }

    pub async fn trace_context_middleware(mut request: Request, next: Next) -> Response {
        let context = request
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_traceparent)
            .map(|traceparent| {
                Context::new().with_remote_span_context(SpanContext::new(
                    traceparent.trace_id,
                    traceparent.parent_id,
                    traceparent.trace_flags,
                    true,
                    Default::default(),
                ))
            });

        request.extensions_mut().insert(context);

        next.run(request).await
    }
}

/// Init logging using env variables LOG_LEVEL and LOG_FORMAT:
///     - otlp_endpoint is an optional URL to an Open Telemetry collector
///     - LOG_LEVEL may be TRACE, DEBUG, INFO, WARN or ERROR (default to INFO)
pub fn init_logging(
    otlp_endpoint: Option<&String>,
    otlp_service_name: String,
    otlp_protocol: OtlpProtocol,
    json_output: bool,
    disable_spans: bool,
) -> Option<SdkTracerProvider> {
    let mut layers = Vec::new();

    // STDOUT/STDERR layer
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_file(true)
        .with_line_number(true);

    let dispatch_slot = DispatchSlot::default();
    let fmt_layer = match json_output {
        true => fmt_layer
            .json()
            .flatten_event(true)
            .with_current_span(!disable_spans)
            .with_span_list(!disable_spans)
            .map_event_format({
                let dispatch_slot = dispatch_slot.clone();
                move |format| JsonWithTraceIds(format, dispatch_slot)
            })
            .boxed(),
        false => fmt_layer.boxed(),
    };
    layers.push(fmt_layer);
    layers.push(dispatch_slot.boxed());

    // OpenTelemetry tracing layer
    let mut tracer_provider = None;
    let mut initialization_error = None;
    if let Some(otlp_endpoint) = otlp_endpoint {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let tracer = otlp_exporter(otlp_endpoint, otlp_protocol).map(|exporter| {
            let provider = SdkTracerProvider::builder()
                .with_span_processor(
                    BatchSpanProcessor::builder(exporter, opentelemetry_sdk::runtime::Tokio)
                        .build(),
                )
                .with_resource(
                    Resource::builder()
                        .with_attributes([KeyValue::new("service.name", otlp_service_name)])
                        .build(),
                )
                .with_sampler(Sampler::AlwaysOn)
                .build();
            let tracer = provider.tracer("text-embeddings-router");
            global::set_tracer_provider(provider.clone());
            (tracer, provider)
        });

        match tracer {
            Ok((tracer, provider)) => {
                layers.push(tracing_opentelemetry::layer().with_tracer(tracer).boxed());
                tracer_provider = Some(provider);
            }
            Err(error) => initialization_error = Some(error),
        }
    }

    // Filter events with LOG_LEVEL
    let env_filter =
        EnvFilter::try_from_env("LOG_LEVEL").unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(layers)
        .init();
    if let Some(error) = initialization_error {
        tracing::error!(%error, "Could not initialize OTLP tracing");
    }
    tracer_provider
}

#[cfg(test)]
mod tests;
