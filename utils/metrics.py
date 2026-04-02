import time
import asyncio
from typing import Dict, List, Optional, Callable, Any
from dataclasses import dataclass, field
from collections import defaultdict
from functools import wraps
from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware


@dataclass
class Metric:
    name: str
    value: float
    labels: Dict[str, str] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)


@dataclass
class HistogramBucket:
    le: float
    count: int = 0


class Counter:
    def __init__(self, name: str, description: str, labels: List[str] = None):
        self.name = name
        self.description = description
        self.labels = labels or []
        self._values: Dict[tuple, float] = defaultdict(float)
    
    def inc(self, value: float = 1.0, **label_values):
        key = tuple(sorted(label_values.items()))
        self._values[key] += value
    
    def get(self, **label_values) -> float:
        key = tuple(sorted(label_values.items()))
        return self._values[key]
    
    def collect(self) -> List[Metric]:
        metrics = []
        for labels_tuple, value in self._values.items():
            labels = dict(labels_tuple)
            metrics.append(Metric(name=self.name, value=value, labels=labels))
        return metrics


class Gauge:
    def __init__(self, name: str, description: str, labels: List[str] = None):
        self.name = name
        self.description = description
        self.labels = labels or []
        self._values: Dict[tuple, float] = defaultdict(float)
    
    def set(self, value: float, **label_values):
        key = tuple(sorted(label_values.items()))
        self._values[key] = value
    
    def inc(self, value: float = 1.0, **label_values):
        key = tuple(sorted(label_values.items()))
        self._values[key] += value
    
    def dec(self, value: float = 1.0, **label_values):
        key = tuple(sorted(label_values.items()))
        self._values[key] -= value
    
    def get(self, **label_values) -> float:
        key = tuple(sorted(label_values.items()))
        return self._values[key]
    
    def collect(self) -> List[Metric]:
        metrics = []
        for labels_tuple, value in self._values.items():
            labels = dict(labels_tuple)
            metrics.append(Metric(name=self.name, value=value, labels=labels))
        return metrics


class Histogram:
    DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
    
    def __init__(self, name: str, description: str, labels: List[str] = None, buckets: tuple = None):
        self.name = name
        self.description = description
        self.labels = labels or []
        self.buckets = buckets or self.DEFAULT_BUCKETS
        self._values: Dict[tuple, List[float]] = defaultdict(list)
        self._sums: Dict[tuple, float] = defaultdict(float)
        self._counts: Dict[tuple, int] = defaultdict(int)
    
    def observe(self, value: float, **label_values):
        key = tuple(sorted(label_values.items()))
        self._values[key].append(value)
        self._sums[key] += value
        self._counts[key] += 1
    
    def get_percentile(self, percentile: float, **label_values) -> float:
        key = tuple(sorted(label_values.items()))
        values = sorted(self._values[key])
        if not values:
            return 0.0
        index = int(len(values) * percentile / 100)
        return values[min(index, len(values) - 1)]
    
    def collect(self) -> List[Metric]:
        metrics = []
        for labels_tuple in self._values.keys():
            labels = dict(labels_tuple)
            values = sorted(self._values[labels_tuple])
            for bucket in self.buckets:
                bucket_count = sum(1 for v in values if v <= bucket)
                metrics.append(Metric(
                    name=f"{self.name}_bucket",
                    value=bucket_count,
                    labels={**labels, "le": str(bucket)}
                ))
            metrics.append(Metric(
                name=f"{self.name}_bucket",
                value=len(values),
                labels={**labels, "le": "+Inf"}
            ))
            metrics.append(Metric(
                name=f"{self.name}_sum",
                value=self._sums[labels_tuple],
                labels=labels
            ))
            metrics.append(Metric(
                name=f"{self.name}_count",
                value=self._counts[labels_tuple],
                labels=labels
            ))
        return metrics


class MetricsRegistry:
    def __init__(self):
        self._metrics: Dict[str, Any] = {}
    
    def counter(self, name: str, description: str, labels: List[str] = None) -> Counter:
        if name not in self._metrics:
            self._metrics[name] = Counter(name, description, labels)
        return self._metrics[name]
    
    def gauge(self, name: str, description: str, labels: List[str] = None) -> Gauge:
        if name not in self._metrics:
            self._metrics[name] = Gauge(name, description, labels)
        return self._metrics[name]
    
    def histogram(self, name: str, description: str, labels: List[str] = None, buckets: tuple = None) -> Histogram:
        if name not in self._metrics:
            self._metrics[name] = Histogram(name, description, labels, buckets)
        return self._metrics[name]
    
    def collect_all(self) -> List[Metric]:
        all_metrics = []
        for metric in self._metrics.values():
            all_metrics.extend(metric.collect())
        return all_metrics
    
    def format_prometheus(self) -> str:
        lines = []
        for metric in self._metrics.values():
            lines.append(f"# HELP {metric.name} {metric.description}")
            if isinstance(metric, Counter):
                lines.append(f"# TYPE {metric.name} counter")
            elif isinstance(metric, Gauge):
                lines.append(f"# TYPE {metric.name} gauge")
            elif isinstance(metric, Histogram):
                lines.append(f"# TYPE {metric.name} histogram")
            
            for m in metric.collect():
                labels_str = ""
                if m.labels:
                    label_pairs = [f'{k}="{v}"' for k, v in m.labels.items()]
                    labels_str = "{" + ",".join(label_pairs) + "}"
                lines.append(f"{m.name}{labels_str} {m.value}")
        return "\n".join(lines)


registry = MetricsRegistry()

http_requests_total = registry.counter(
    "http_requests_total",
    "Total number of HTTP requests",
    ["method", "endpoint", "status"]
)

http_request_duration_seconds = registry.histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "endpoint"]
)

http_requests_in_progress = registry.gauge(
    "http_requests_in_progress",
    "Number of HTTP requests in progress",
    ["method", "endpoint"]
)

tasks_created_total = registry.counter(
    "tasks_created_total",
    "Total number of tasks created",
    ["processor", "mode"]
)

tasks_completed_total = registry.counter(
    "tasks_completed_total",
    "Total number of tasks completed",
    ["processor", "status"]
)

credits_used_total = registry.counter(
    "credits_used_total",
    "Total credits used",
    ["operation"]
)

findall_runs_total = registry.counter(
    "findall_runs_total",
    "Total number of FindAll runs",
    ["processor", "status"]
)

monitors_active = registry.gauge(
    "monitors_active",
    "Number of active monitors"
)

active_users = registry.gauge(
    "active_users",
    "Number of active users"
)


class MetricsMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, exclude_paths: List[str] = None):
        super().__init__(app)
        self.exclude_paths = exclude_paths or ["/metrics", "/health", "/favicon.ico"]
    
    async def dispatch(self, request: Request, call_next) -> Response:
        if any(request.url.path.startswith(path) for path in self.exclude_paths):
            return await call_next(request)
        
        method = request.method
        endpoint = self._normalize_path(request.url.path)
        
        http_requests_in_progress.inc(method=method, endpoint=endpoint)
        start_time = time.time()
        
        try:
            response = await call_next(request)
            status = str(response.status_code)
            return response
        except Exception as e:
            status = "500"
            raise
        finally:
            duration = time.time() - start_time
            http_requests_total.inc(method=method, endpoint=endpoint, status=status)
            http_request_duration_seconds.observe(duration, method=method, endpoint=endpoint)
            http_requests_in_progress.dec(method=method, endpoint=endpoint)
    
    def _normalize_path(self, path: str) -> str:
        parts = path.split("/")
        normalized = []
        for part in parts:
            if part.isdigit() or (len(part) > 20 and "_" in part):
                normalized.append("{id}")
            else:
                normalized.append(part)
        return "/".join(normalized)


def get_metrics_response() -> str:
    return registry.format_prometheus()


def track_task_created(processor: str, mode: str):
    tasks_created_total.inc(processor=processor, mode=mode)


def track_task_completed(processor: str, status: str):
    tasks_completed_total.inc(processor=processor, status=status)


def track_credits_used(operation: str, amount: float):
    credits_used_total.inc(value=amount, operation=operation)


def track_findall_run(processor: str, status: str):
    findall_runs_total.inc(processor=processor, status=status)


def set_active_monitors(count: int):
    monitors_active.set(count)


def set_active_users(count: int):
    active_users.set(count)
