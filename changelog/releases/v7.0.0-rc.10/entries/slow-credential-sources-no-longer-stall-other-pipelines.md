---
title: Slow credential sources no longer stall other pipelines
type: bugfix
authors:
  - jachris
created: 2026-11-27T13:58:30.478232Z
---

Other pipelines on the same node now keep running while an operator waits for a slow credential source. Previously, refreshing AWS credentials for `from_amazon_sqs`, `to_amazon_sqs`, `to_amazon_cloudwatch`, or `to_amazon_kinesis` from an instance metadata service or a credential process, or fetching an Azure access token for `from_microsoft_defender` or `from_azure_log_analytics`, could slow down unrelated pipelines for as long as the refresh took.
