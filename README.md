# ChronosMart

ChronosMart 是一個以 Spring Boot + Kafka + MySQL 為核心的微服務實戰 Lab，採用 Saga Choreography 架構，模擬訂單與庫存事件流，並逐步加入：

- 事件追蹤（traceId / correlation id）
- 消費端防重（idempotency）
- Kafka retry / DLT
- 庫存一致性保護（悲觀鎖）
- 後續規劃：樂觀鎖實驗、metrics、Prometheus、Grafana

## Current Progress

- Phase 4.1 完成：事件追蹤
- Phase 4.2 完成：消費端防重
- Phase 4.3 完成：Retry / DLT
- Phase 4.4 完成：悲觀鎖避免超賣