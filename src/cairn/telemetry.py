"""OpenTelemetry configuration and W3C traceparent context propagation."""

from __future__ import annotations

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_PROPAGATOR = TraceContextTextMapPropagator()


def _normalize_otlp_traces_endpoint(otlp_endpoint: str) -> str:
    trimmed = otlp_endpoint.rstrip("/")
    if trimmed.endswith("/v1/traces"):
        return trimmed
    return f"{trimmed}/v1/traces"


def configure_telemetry(
    service_name: str,
    otlp_endpoint: str | None = None,
) -> TracerProvider:
    """Create and register a TracerProvider with optional OTLP HTTP export."""
    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    if otlp_endpoint:
        exporter = OTLPSpanExporter(endpoint=_normalize_otlp_traces_endpoint(otlp_endpoint))
        provider.add_span_processor(BatchSpanProcessor(exporter))
    if isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider):
        trace.set_tracer_provider(provider)
    return provider


def current_traceparent() -> str | None:
    """Return the active span's W3C traceparent header value, or None if no span is active."""
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier)
    return carrier.get("traceparent")


def extract_parent_context(traceparent: str | None) -> Context:
    """Extract an OpenTelemetry Context from a W3C traceparent header string."""
    if not traceparent:
        return Context()
    return _PROPAGATOR.extract({"traceparent": traceparent})
