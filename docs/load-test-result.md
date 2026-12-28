# Fluxion Load Test Results

## Run 1 — Baseline

**Date:** December 7, 2026

### Configuration

- Transport: Cloudflare Queues
- Events published: 500
- Producer concurrency: 1
- Consumer workers: 10
- Batch size: 10
- Simulated processing delay: 500 ms
- Processor event logging: Disabled

### Producer results

| Metric                |          Result |
| --------------------- | --------------: |
| Total requests        |             500 |
| Successful            |             500 |
| Failed                |               0 |
| Elapsed time          |        143.74 s |
| Acceptance throughput | 3.48 requests/s |

### Consumer results

| Metric                      |    Result |
| --------------------------- | --------: |
| Messages received           |       500 |
| Events processed            |       500 |
| Messages acknowledged       |       500 |
| Processing failures         |         0 |
| Active workers after drain  |         0 |
| Total processing duration   |  257.83 s |
| Average processing duration | 515.65 ms |

### Interpretation

All 500 published events were received, processed, and acknowledged. No processing failures were observed.

The average processing duration was consistent with the configured 500 ms simulated processing delay.

Producer acceptance throughput and consumer processing throughput are separate measurements. This run establishes a baseline for comparing producer concurrency.

**Limitations:** This is one run, not a statistically stable benchmark. End-to-end latency and precise consumer wall-clock throughput were not measured.
