# Redis keys (mirror of docs/00-contract.md)
| Key / channel | Writer | Reader |
|---|---|---|
| ws_ticket:<uuid> (TTL 30s, GETDEL) | API | gateway |
| market:ticks:<symbol>:<tf> pub/sub | ingestor | gateway |
| candle:live:<symbol>:<tf> hash | ingestor | gateway, API |
| candle:closed:<symbol>:<tf> hash TTL 30s | ingestor | API |
| candle:1s:<symbol> capped list ~3600 | ingestor | gateway, API |
| quote:<symbol> hash | ingestor | gateway, API |
| market:quotes pub/sub | ingestor | gateway |
| symbols:active hash | API | gateway, ingestor |
| ingestor:control / gateway:control pub/sub | API | ingestor / gateway |
| ws:conns / ws:kline_subs / ws:quote_subs | gateway | API |
| ingestor:leader, ingestor:heartbeat:<symbol>:<tf> | ingestor | API |
