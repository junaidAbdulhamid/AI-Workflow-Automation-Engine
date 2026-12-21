"""Trace requests using registered route templates in metrics."""

from time import perf_counter

from app.observability.runtime import count, observe, span


async def observe_request(request, call_next):
    from opentelemetry import context as otel_context
    from opentelemetry import propagate

    token = otel_context.attach(propagate.extract(request.headers))
    start = perf_counter()
    status = 500
    try:
        with span("engine.http.request") as current:
            try:
                response = await call_next(request)
                status = response.status_code
                return response
            finally:
                route = getattr(request.scope.get("route"), "path", None) or "unmatched"
                method = (
                    request.method
                    if request.method in ("GET", "POST", "DELETE", "HEAD", "OPTIONS")
                    else "OTHER"
                )
                attrs = {
                    "method": method,
                    "route": route,
                    "status_class": f"{status // 100}xx",
                }
                if current is not None:
                    current.update_name(f"{method} {route}")
                    current.set_attributes(
                        {
                            "http.route": route,
                            "http.request.method": method,
                            "http.response.status_code": status,
                        }
                    )
                count("engine_http_requests", attrs)
                observe("engine_http_request_duration", perf_counter() - start, attrs)
    finally:
        otel_context.detach(token)
