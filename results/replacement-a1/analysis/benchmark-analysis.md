# Benchmark analysis

Percentiles use nearest rank. Empty measures are reported with zero samples and null statistics; missing consumer completion records are excluded from latency samples and counted as incomplete. Message failure rate is unknown when there are incomplete records. Throughput is total measured messages divided by summed per-run HTTP request windows.

- **HTTP latency:** n=100, mean=97997924, P95=121560100, P99=136767200 ns
- **Queueing delay:** n=100, mean=1903647, P95=2892100, P99=3688300 ns
- **Consumer processing duration:** n=100, mean=166811, P95=257200, P99=350500 ns
- **End-to-end asynchronous latency:** n=100, mean=2071373, P95=3066200, P99=3907100 ns

HTTP success: 1.0
Consumer completion: 1.0
Message failure: 0.0
Incomplete messages: 0
Throughput by run: [{'run_id': '0b3f3baf5d3145e5b9a0495ce38ae862', 'message_count': 100, 'elapsed_seconds': 9.832317900001726, 'throughput_messages_per_second': 10.170541780385523}]
