# Architecture — ChronosMart Saga Microservices

本文件描述 ChronosMart 系統的整體架構設計、服務責任邊界、事件流、資料一致性策略，以及關鍵設計決策。

---

## 1. System Overview

ChronosMart 是一個採用 **Saga Choreography + Event-Driven Architecture** 的微服務系統，用於模擬電商訂單流程：

- Order → Inventory → Payment → Order 收斂

系統目標：

- 展示分散式交易一致性（最終一致性）
- 展示 Saga 補償流程
- 展示 Kafka 驅動的服務解耦
- 展示 idempotency 與 retry 設計

---

## 2. Architecture Style

本系統採用以下架構風格：

### 2.1 Microservices

每個服務擁有：

- 獨立資料庫（Database per Service）
- 獨立部署單位
- 明確責任邊界

服務包含：

- Order Service
- Inventory Service
- Payment Service

---

### 2.2 Event-Driven Architecture

服務之間**不直接呼叫彼此 API**，而是透過 Kafka 進行事件傳遞：

Service → Publish Event → Kafka → Other Service Consume

優點：

- 低耦合
- 可擴展
- 可觀察（event replay）

---

### 2.3 Saga Choreography

本系統採用 **Choreography（編舞式 Saga）**：

- 沒有中央 orchestrator
- 每個服務根據事件自行決策

order.submitted  
→ inventory.reserved / inventory.rejected  
→ payment.succeeded / payment.failed  
→ compensation（inventory release）

---

## 3. High-Level Architecture

![](C:\Users\arkly365\AppData\Roaming\msbmarkdown\images\2026-03-29-23-59-04-image.png)



---

## 4. Service Responsibilities

---

### 4.1 Order Service

**職責：**

- 建立訂單
- submit 訂單
- 發布 `order.submitted`
- 接收最終結果事件
- 更新訂單狀態（COMPLETED / FAILED）

**狀態流：**

CREATED → SUBMITTED → COMPLETED / FAILED

**關鍵設計：**

- Transactional Outbox
- API Idempotency（Redis）
- Saga 最終收斂點（由 Payment 結果決定）

---

### 4.2 Inventory Service

**職責：**

- 處理 `order.submitted`
- 扣減庫存（reservation）
- 發布：
  - `inventory.reserved`
  - `inventory.rejected`
- 處理 `payment.failed`
- 進行補償（release inventory）
- 發布 `inventory.released`

**關鍵設計：**

- Reservation Table（核心）
- 防止超賣
- Compensation 可追蹤

---

### 4.3 Payment Service

**職責：**

- 處理 `inventory.reserved`
- 建立 payment record
- 模擬成功 / 失敗
- 發布：
  - `payment.succeeded`
  - `payment.failed`

**關鍵設計：**

- Payment 為最終決策點
- 提供查詢 API（驗證 Saga）

---

## 5. Event Flow Design

---

### 5.1 Success Flow

order.submitted  
→ inventory.reserved  
→ payment.succeeded  
→ order COMPLETED

---

### 5.2 Inventory Failure Flow

order.submitted  
→ inventory.rejected  
→ order FAILED

---

### 5.3 Payment Failure Compensation Flow

order.submitted  
→ inventory.reserved  
→ payment.failed  
→ inventory.released  
→ order FAILED

---

## 6. Data Model Design

---

### 6.1 Order DB

- orders
- order_items
- outbox_events

---

### 6.2 Inventory DB

- inventory_items
- inventory_reservations
- processed_events

---

### 6.3 Payment DB

- payments
- processed_events

---

## 7. Consistency Strategy

---

### 7.1 Why Not 2PC?

2PC（Two-Phase Commit）問題：

- 高耦合
- 效能差
- 不適合微服務

→ 改用 Saga（最終一致性）

---

### 7.2 Idempotency Layers

#### API Idempotency（Redis）

SET key NX EX

避免：

- 重複 submit
- client retry

---

#### Consumer Idempotency

使用：

processed_events

避免：

- Kafka 重複消費
- 重複扣庫存 / 重複付款

---

### 7.3 At-Least-Once Delivery Handling

Kafka 預設：

- 可能重複 delivery

系統對策：

- Idempotent consumer
- eventId 防重

---

## 8. Inventory Consistency

---

### 問題：超賣（Overselling）

當兩筆訂單同時搶購：

Stock = 3  
Order A → 2  
Order B → 2

若沒有保護 → 會變成 -1

---

### 解法：

- Reservation Model
- DB Lock（悲觀 / 樂觀）
- 每筆 reservation 可追蹤

---

## 9. Compensation Design

---

### 為什麼需要 Compensation？

Saga 中：

- 沒有 rollback
- 只能 forward recovery

---

### Payment Failure → Inventory Release

payment.failed  
→ find reservations by orderId  
→ release quantity  
→ mark reservation RELEASED

---

### 設計重點：

- 可重試（idempotent）
- 可審計（reservation table）
- 可追蹤

---

## 10. Transactional Outbox

---

### 問題：雙寫不一致

DB commit 成功  
Kafka publish 失敗

---

### 解法：

DB Transaction:  

- update order  
- insert outbox_event  

Background:  

- poll NEW  
- publish Kafka  
- mark PUBLISHED

---

## 11. Error Handling Strategy

---

### Retry + DLT

Retry → Still Fail → DLT

工具：

- DefaultErrorHandler
- DeadLetterPublishingRecoverer

---

### 目的：

- 不讓 consumer 卡死
- 保留壞資料
- 支援人工處理 / replay

---

## 12. Observability (Current State)

目前實作：

- Correlation ID（X-Correlation-Id）
- traceId（event）
- MDC logging

---

### Flow：

HTTP → MDC → Event(traceId) → Consumer → MDC → Log

---

## 13. Design Trade-offs

---

### 1. Choreography vs Orchestration

選擇 Choreography：

- 更貼近 event-driven
- 較低耦合

缺點：

- flow 分散
- tracing 較難

---

### 2. Reservation vs Direct Deduct

選擇 Reservation：

- 支援補償
- 可追蹤

成本：

- schema 複雜
- 邏輯較重

---

### 3. At-least-once vs Exactly-once

選擇：

- at-least-once + idempotency

原因：

- 簡單
- 實務可行

---

## 14. Scalability Considerations

---

未來可擴展：

- Kafka partition scaling
- service horizontal scaling
- read model（CQRS）
- cache（Redis）

---

## 15. Future Improvements

---

- Payment Outbox
- Saga State Visualization
- OpenTelemetry tracing
- Metrics（Prometheus + Grafana）
- DLT reprocessing pipeline
- Chaos testing

---

## 16. Summary

ChronosMart 架構核心價值：

- 使用 Saga 解決分散式交易
- 使用 Kafka 解耦服務
- 使用 idempotency 對抗重複
- 使用 compensation 處理失敗
- 使用 outbox 保證事件可靠發布

這個系統展示的不是「功能」，而是：

👉 **分散式系統思維 + 工程實作能力**
