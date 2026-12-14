"""Project fixtures registered with tenzir-test."""

from __future__ import annotations

# Import modules so their decorators register fixtures on import.
from . import abs  # noqa: F401
from . import abs_proxy  # noqa: F401
from . import amqp  # noqa: F401
from . import avro_registry  # noqa: F401
from . import axiom  # noqa: F401
from . import azure_log_analytics  # noqa: F401
from . import clickhouse  # noqa: F401
from . import cloudwatch  # noqa: F401
from . import cloudwatch_fake  # noqa: F401
from . import cloudwatch_repeat_token  # noqa: F401
from . import duckdb  # noqa: F401
from . import http_request_chunked  # noqa: F401
from . import files_permission_tree  # noqa: F401
from . import ftp  # noqa: F401
from . import gcs  # noqa: F401
from . import google_cloud_logging  # noqa: F401
from . import google_cloud_monitoring  # noqa: F401
from . import google_cloud_pubsub  # noqa: F401
from . import google_secops  # noqa: F401
from . import http  # noqa: F401
from . import http_connect_proxy  # noqa: F401
from . import hydrolix  # noqa: F401
from . import kafka  # noqa: F401
from . import local_files  # noqa: F401
from . import localstack  # noqa: F401
from . import loki_push_mock  # noqa: F401
from . import loki_query_mock  # noqa: F401
from . import loki_s3  # noqa: F401
from . import microsoft_defender  # noqa: F401
from . import microsoft_graph  # noqa: F401
from . import microsoft_365_activity  # noqa: F401
from . import microsoft_sql  # noqa: F401
from . import mysql  # noqa: F401
from . import nats  # noqa: F401
from . import nic  # noqa: F401
from . import node  # noqa: F401
from . import openai_responses  # noqa: F401
from . import otlp_grpc  # noqa: F401
from . import package_http  # noqa: F401
from . import packages  # noqa: F401
from . import s3  # noqa: F401
from . import sentinelone  # noqa: F401
from . import sigma_large  # noqa: F401
from . import snowflake
from . import splunk  # noqa: F401
from . import system_one  # noqa: F401
from . import platform_ws  # noqa: F401
from . import platform_telemetry  # noqa: F401
from . import prometheus  # noqa: F401
from . import prometheus_remote_write_mock  # noqa: F401
from . import quack  # noqa: F401
from . import read_pushdown  # noqa: F401
from . import redis  # noqa: F401
from . import relp  # noqa: F401
from . import rsyslog_relp  # noqa: F401
from . import http_request  # noqa: F401
from . import http_paginate  # noqa: F401
from . import http_server  # noqa: F401
from . import iceberg_rest  # noqa: F401
from . import s3_proxy  # noqa: F401
from . import tcp  # noqa: F401
from . import uds  # noqa: F401
from . import udp  # noqa: F401
from . import velociraptor  # noqa: F401
from . import wef  # noqa: F401
from . import xlsx  # noqa: F401
from . import zmq  # noqa: F401
from . import mock_s3  # noqa: F401

__all__ = [
    "abs",
    "abs_proxy",
    "amqp",
    "avro_registry",
    "axiom",
    "azure_log_analytics",
    "clickhouse",
    "cloudwatch",
    "cloudwatch_repeat_token",
    "http_request_chunked",
    "files_permission_tree",
    "ftp",
    "gcs",
    "google_cloud_logging",
    "google_cloud_pubsub",
    "google_secops",
    "http",
    "http_connect_proxy",
    "http_request",
    "http_paginate",
    "http_server",
    "iceberg_rest",
    "kafka",
    "local_files",
    "localstack",
    "loki_push_mock",
    "loki_query_mock",
    "loki_s3",
    "microsoft_defender",
    "microsoft_graph",
    "microsoft_365_activity",
    "microsoft_sql",
    "mock_s3",
    "mysql",
    "nats",
    "nic",
    "node",
    "openai_responses",
    "otlp_grpc",
    "packages",
    "platform_telemetry",
    "platform_ws",
    "prometheus",
    "prometheus_remote_write_mock",
    "read_pushdown",
    "redis",
    "relp",
    "rsyslog_relp",
    "s3",
    "s3_proxy",
    "sentinelone",
    "snowflake",
    "splunk",
    "system_one",
    "tcp",
    "uds",
    "udp",
    "velociraptor",
    "wef",
    "xlsx",
    "zmq",
]
