# Shared-page acceptance report (20261210T070908Z UTC)

- Base URL: `http://127.0.0.1:18090`
- Stack: mysql=127.0.0.1:13316(native) redis=127.0.0.1:16380
- Topology: entries=200 concurrency=50 rounds=5
- Result: **1/1 scenarios passed**

| Scenario | Result | Detail |
| --- | --- | --- |
| `09_latency_50x200_mixed` | ✅ PASS | n=250 success=167 SUCCESS p95=50.9ms(<=200) p99=57.7ms(<=500) max=58.7ms; ALL p95=50.2 p99=57.1 max=58.7ms(<=5000); codes={'409': 83, '1': 167} transport=0 5xx=0 |
