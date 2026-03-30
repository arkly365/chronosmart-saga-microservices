# ChronosMart — Saga Choreography Microservices Lab

ChronosMart 是一個以 **Spring Boot + Kafka + MySQL + Redis** 為核心的微服務實戰專案，模擬電商系統中的 **Order / Inventory / Payment** 協作流程，並以 **Saga Choreography** 的方式處理跨服務交易一致性，而不是使用 2PC。  
目前已完成 **成功流、失敗補償流、consumer idempotency、Redis API idempotency、Kafka retry / DLT、Transactional Outbox（Order Service）**，可作為微服務、事件驅動架構、分散式一致性與面試展示作品。

---

## Overview

這個 Lab 的目標，不是做一個真正串接第三方金流的商業系統，而是做出一個：

- 可運行
- 可展示
- 可面試說明
- 能清楚講出分散式系統核心問題與解法

的微服務作品。

本專案聚焦於下列主題：

- **Saga Choreography**
- **Event-Driven Architecture**
- **Database per Service**
- **Consumer Idempotency**
- **API Idempotency**
- **Retry / Dead Letter Topic**
- **Inventory Consistency Protection**
- **Transactional Outbox**

---

## Architecture

目前系統由以下服務與基礎元件組成：

- **Order Service**
  - 訂單建立
  - 訂單 submit
  - 訂單狀態收斂
  - Order Service Outbox 發布 `order.submitted`
- **Inventory Service**
  - 消費 `order.submitted`
  - 扣減庫存 / 建立 reservation
  - 發布 `inventory.reserved`
  - 庫存不足時發布 `inventory.rejected`
  - 收到 `payment.failed` 後進行補償釋放，發布 `inventory.released`
- **Payment Service**
  - 消費 `inventory.reserved`
  - 建立付款紀錄
  - 模擬付款成功 / 失敗
  - 發布 `payment.succeeded` 或 `payment.failed`
  - 提供 Payment Query API
- **Kafka**
  - 作為服務間事件傳遞媒介
  - 採用 at-least-once delivery 思維
- **MySQL**
  - 各服務獨立資料庫
  - `order_db`
  - `inventory_db`
  - `payment_db`
- **Redis**
  - API submit idempotency gate
  - 防止短時間重複 submit 同一張訂單

---

## High-Level Architecture Diagram

![](C:\Users\arkly365\AppData\Roaming\msbmarkdown\images\2026-03-29-14-56-16-image.png)

<img width="1291" height="546" alt="image" src="https://github.com/user-attachments/assets/3cbe8843-cf48-4aef-ab16-1a96d4d2d182" />

---

## Saga Flow

### 1. Success Flow

POST /api/orders/{id}/submit  
→ order-service writes outbox event  
→ outbox publisher publishes order.submitted  
→ inventory-service reserves inventory  
→ inventory-service publishes inventory.reserved  
→ payment-service processes payment  
→ payment-service publishes payment.succeeded  
→ order-service updates order to COMPLETED

最終結果：

- `orders.status = COMPLETED`
- `payments.status = SUCCESS`
- `inventory_reservations.status = RESERVED`

這條成功流已完成最終驗證。

---

### 2. Inventory Failure Flow

POST /api/orders/{id}/submit  
→ order.submitted  
→ inventory-service detects insufficient stock  
→ inventory-service publishes inventory.rejected  
→ order-service updates order to FAILED

最終結果：

- `orders.status = FAILED`
- 不進入 payment 階段

這條線代表 Saga 中「局部決策影響全局結果」的最小失敗流。

---

### 3. Payment Failure Compensation Flow

POST /api/orders/{id}/submit  
→ order.submitted  
→ inventory.reserved  
→ payment-service publishes payment.failed  
→ inventory-service releases reserved inventory  
→ inventory-service publishes inventory.released  
→ order-service remains / converges to FAILED

最終結果：

- `orders.status = FAILED`
- `payments.status = FAILED`
- `inventory_reservations.status = RELEASED`
- `inventory_items` 庫存正確回補

這條補償流與 Saga 閉環已完成驗證，是目前專案最重要的亮點之一。

---

## Consistency & Reliability Design

本專案沒有使用 2PC，而是以多層保護機制來處理最終一致性與失敗恢復。

### 1. API Layer Idempotency

在 `POST /api/orders/{id}/submit` 入口加入 Redis 防重：

SET idem:submit-order:{orderId} value NX EX 300

作用：

- 防止使用者重複點擊 submit
- 防止 client retry 造成重複請求
- 取得不到 key 時直接回 `409 Conflict`

這層保護的目的是 **API 入口防重**，不是取代 consumer 防重。

---

### 2. Consumer Idempotency

各服務對 Kafka 消費採用 `processed_events` 表做防重，避免同一筆事件重複造成副作用，例如：

- 重複扣庫存
- 重複更新訂單狀態
- 重複建立 payment
- 重複執行 inventory release

這是因為 Kafka 在實務上常用的是 **at-least-once delivery**，重複消費不是例外，而是必須預期的風險。

---

### 3. Inventory Consistency Protection

Inventory Service 使用一致性保護來避免超賣；主線設計採悲觀鎖思路處理競爭更新，另有樂觀鎖實驗分支做比較。  
在兩筆不同訂單幾乎同時搶同一個商品庫存時，系統必須確保不會把 3 件庫存賣成 4 件。這也是 Phase 4.4 的核心目標。

---

### 4. Retry / Dead Letter Topic

Kafka consumer 錯誤處理採用：

- `DefaultErrorHandler`
- `DeadLetterPublishingRecoverer`
- `.DLT` topic

策略：

- 暫時性錯誤先 retry
- 不可恢復錯誤進 DLT
- 避免整個 consumer 因單筆壞訊息而卡死

這讓系統不只可以跑成功流，也能展示失敗治理能力。

---

### 5. Correlation / Trace Propagation

系統統一使用：

- HTTP Header：`X-Correlation-Id`
- 程式內欄位：`traceId`
- Log MDC key：`traceId`

流程為：

- HTTP 進來時建立 / 傳入 `X-Correlation-Id`
- 寫入 MDC
- 建立 event 時帶入 `traceId`
- consumer 收到 event 後再放回 MDC
- 所有服務 log 以相同 traceId 串起來

這讓 Order → Inventory → Payment → Compensation 整條鏈都能追蹤。

---

### 6. Transactional Outbox

Order Service 已導入 **Transactional Outbox**，用來解決：

- 訂單 DB 成功，但 Kafka 沒送出去
- Kafka 送出去了，但本地交易失敗

的雙寫問題。

做法是：

- submit order 時，在同一個本地交易中：
  - 更新訂單狀態
  - 寫入 `outbox_events`
- 再由背景 publisher 掃描 `NEW` 狀態事件並送往 Kafka
- 成功後將狀態改為 `PUBLISHED`
- 失敗則保留 retry / failed 記錄

這讓 Saga 起點事件的發布更可靠。

---

## Key Design Decisions

### Why Saga Choreography instead of 2PC?

因為這個 Lab 的核心是展示：

- 微服務邊界
- 最終一致性
- 事件驅動協作
- 失敗補償

而不是依賴中央協調者或全域交易來硬保一致。

Saga Choreography 的優點是：

- 服務間低耦合
- 容易展示事件流
- 更貼近實務中的 event-driven 微服務

---

### Why Payment is the Final Convergence Point?

`inventory.reserved` 只代表「資源已保留」，不是訂單完成。  
真正決定訂單最後是否完成的，是 `payment.succeeded / payment.failed`。因此 Order 最終狀態的主線收斂點應該放在 Payment Result，而不是 Inventory Reserved。這也是後來針對 order consumer 責任做調整的原因。

---

### Why Reservation Table is Required for Compensation?

付款失敗後不能只憑 `inventory_items.available_quantity` 與 `reserved_quantity` 粗略回補；系統必須能回答：

- 這張訂單保留了哪些商品
- 每個商品保留多少
- 是否已 release 過

所以 `inventory_reservations` 是補償可追蹤、可防重、可審計的基礎。

---

## Demo Scenarios

目前可展示的重點情境：

1. **Successful Payment Flow**
   - 建立訂單
   - submit
   - inventory.reserved
   - payment.succeeded
   - order COMPLETED
2. **Payment Failed Compensation Flow**
   - 建立高金額訂單
   - submit
   - inventory.reserved
   - payment.failed
   - inventory.released
   - order FAILED
3. **Payment Query API**
   - `GET /api/payments/order/{orderId}`
4. **Duplicate Submit**
   - Redis idempotency gate 擋掉重複 submit
5. **Duplicate Event**
   - 重送 Kafka event，consumer idempotency 擋掉副作用
6. **Retry & DLT**
   - 模擬 consumer failure，驗證 retry 與 dead letter topic
7. **Concurrent Orders**
   - 多筆訂單同時搶同一商品，不超賣

這些情境正是文件裡建議要寫入 `demo-script.md` 與 `test-scenarios.md` 的主軸。

---

## Example APIs

### Create Order

POST /api/orders  
Content-Type: application/json

{  
  "customerId": 70001,  
  "items": [  
    {  
      "productId": 1001,  
      "productName": "Mechanical Keyboard",  
      "quantity": 1,  
      "unitPrice": 2500.00  
    }  
  ]  
}

---

### Submit Order

POST /api/orders/{orderId}/submit  
X-Correlation-Id: demo-success-001

---

### Query Payment

GET /api/payments/order/{orderId}

Payment Query API 已作為 Payment MVP 的一部分，用來驗證 Saga 是否真的跑到付款結果。

---

## 🔀 Concurrency Strategy Comparison

This project demonstrates two concurrency control approaches:

### 🔴 Pessimistic Lock (main branch)
- Uses DB locking
- Guarantees no overselling
- Lower throughput under high contention

### 🟢 Optimistic Lock (experiment/optimistic-lock)
- Uses version control
- Retry on conflict
- Higher throughput but requires compensation handling

--- 

## How to Run

### 1. Start Infra

docker compose up -d

啟動：

- MySQL
- Kafka
- Redis
- 相關基礎服務

---

### 2. Start Microservices

分別啟動：

- `order-service`
- `inventory-service`
- `payment-service`

---

### 3. Prepare Test Data

確認 `inventory_items` 有測試商品，例如：

- `product_id = 1001`
- `product_name = Mechanical Keyboard`

並將庫存重設為測試值。

---

### 4. Run Demo Scenarios

依序執行：

- 成功流
- 付款失敗補償流
- Payment Query API
- Duplicate Submit
- Retry / DLT
- Concurrent Orders

---

## Repository Structure

chronosmart/  
├─ README.md  
├─ docs/  
│  ├─ architecture.md  
│  ├─ demo-script.md  
│  ├─ test-scenarios.md  
│  └─ interview-notes.md  
├─ infra/  
├─ order-service/  
├─ inventory-service/  
├─ payment-service/  
└─ ...

---

## Current Status

目前專案已完成：

- Order / Inventory / Payment 基本服務拆分
- Success Saga Flow
- Payment Failure Compensation Flow
- Inventory Reservation Model
- Consumer Idempotency
- Redis API Idempotency
- Retry / DLT
- Correlation / Trace Flow
- Order Service Transactional Outbox
- Saga Final Verification

這代表第一版已經從「有基本事件流」進化成「有補償、可追蹤、可防重、可展示」的完整作品。

---

## What This Project Demonstrates

這個專案可以用來展示你具備以下能力：

- Spring Boot 微服務拆分
- Kafka 事件驅動設計
- Saga Choreography
- 最終一致性思維
- Idempotency 設計
- Consumer 失敗處理
- 補償流程設計
- 分散式 trace 基礎
- 以作品方式表達系統設計能力

---

## Next Steps

後續可持續升級方向：

- 更完整的 observability
- 更細緻的 outbox retry / backoff
- Payment Service outbox 化
- 更完整的 DLT reprocessing strategy
- OpenTelemetry / tracing platform
- 更完整的 production-grade 文件化

---

## Documents

更多細節可參考：

- `docs/architecture.md`
- `docs/demo-script.md`
- `docs/test-scenarios.md`
- `docs/interview-notes.md`

---

## License

This project is for learning, architecture practice, and interview demonstration.
