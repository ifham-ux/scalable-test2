# Benchmark analysis

Percentiles use nearest rank. Empty measures are reported with zero samples and null statistics; missing consumer completion records are excluded from latency samples and counted as incomplete. Message failure rate is unknown when there are incomplete records. Throughput is total measured messages divided by summed per-run HTTP request windows.

- **HTTP latency:** n=200, mean=77910809.5, P95=100813400, P99=107193200 ns
- **Queueing delay:** n=200, mean=16119107.5, P95=23664400, P99=28616300 ns
- **Consumer processing duration:** n=200, mean=75781.5, P95=97900, P99=128100 ns
- **End-to-end asynchronous latency:** n=200, mean=16195224, P95=23749200, P99=28828400 ns

HTTP success: 1.0
Consumer completion: 1.0
Message failure: 0.0
Incomplete messages: 0
Throughput by run: [{'run_id': '4a6f174ec8554dff8b1e4d65f6fbd42f', 'message_count': 100, 'elapsed_seconds': 7.92843830000038, 'throughput_messages_per_second': 12.612824394432787}, {'run_id': 'f4fff1ecbc71482ba02230ac9f83b4f5', 'message_count': 100, 'elapsed_seconds': 7.693406800000048, 'throughput_messages_per_second': 12.998142773367888}]
