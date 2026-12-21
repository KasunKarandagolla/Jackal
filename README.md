# OpenBot Northflank connectivity diagnostic

One-shot public Binance USD-M market-data checks on container startup. No keys, orders, account access or continuous collection. HTTP and WebSocket checks are intentionally small. A successful probe only confirms connectivity at the time tested.

## Northflank
Connect this repository using Build and deploy a Git repo. Select the Dockerfile at the repository root, one replica and the smallest free eligible compute. Configure HTTP port 8080. Use the service logs for the JSON report, or GET /report if you enable public HTTPS ingress. Public ingress is optional. Check billing before deploying.

A restart repeats the test once. Stop the service after testing. HTTP 403/418/429/451 stops further probes. Respect exchange restrictions and rate limits. No proxy or IP rotation is used. No secrets are needed. Do not use this to bypass geographical restrictions.

The report is a connectivity smoke test. It does not establish data completeness, order-book synchronization, entitlement to trading, or long-term reliability.
