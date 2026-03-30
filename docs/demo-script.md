# Demo Script — ChronosMart Saga Microservices

本文件提供一套可實際操作的 Demo 流程

---

# 🎯 Demo 目標

這個 Demo 的目標不是「展示 API」，而是展示：

👉 如何解決 **分散式交易一致性問題**

---

這個專案是我設計的一個微服務 Lab，主要模擬電商系統中的訂單流程。

這個系統有三個服務：

- Order Service
- Inventory Service
- Payment Service

服務之間沒有直接呼叫，而是透過 Kafka 做事件傳遞，並使用 **Saga Choreography** 來處理跨服務交易。

這個系統可以展示三個重點：

1. 正常成功流程
2. 付款失敗補償流程（Saga Compensation）
3. 如何處理重複請求與重複事件（Idempotency）

---

# 🏗 Demo 環境確認

docker compose up -d

確認：

- Kafka
- MySQL
- Redis
- 三個服務都已啟動

---

# 🧪 Scenario 1：成功流程（Happy Path）

---

基本的成功流程，這是一個完整的 Saga 成功閉環。

---

## Step 1：建立訂單

POST /api/orders

{  
  "customerId": 70001,  
  "items": [  
    {  
      "productId": 1001,  
      "productName": "Mechanical Keyboard",  
      "quantity": 1,  
      "unitPrice": 2500  
    }  
  ]  
}



----------------------------------------------------------------------------------

$bodyA = @{
    customerId = 50001
    items = @(
        @{
            productId = 1001
            productName = "Mechanical Keyboard"
            quantity = 2
            unitPrice = 2500
        }
    )
} | ConvertTo-Json -Depth 5

$orderA = Invoke-RestMethod `
  -Method Post `
  -Uri "http://127.0.0.1:8081/api/orders" `
  -ContentType "application/json" `
  -Body $bodyA

$orderA

這一步只是建立訂單，狀態是 `CREATED`

---

## Step 2：Submit 訂單

POST /api/orders/{orderId}/submit  
X-Correlation-Id: demo-success-001

-----------------------------------------------------------------------------

  Invoke-RestMethod `
  -Method Post `
  -Uri "http://127.0.0.1:8081/api/orders/{order_id}/submit" `
  -Headers @{ "X-Correlation-Id" = "opt-concurrency-a-001" }



這一步是 Saga 的起點：

- Order Service 不直接呼叫 Inventory
- 而是寫入 **Outbox Event**
- 再由 background publisher 發送 `order.submitted`

---

## Step 3：觀察事件流

接下來會發生：

order.submitted  
→ inventory.reserved  
→ payment.succeeded

---

## Step 4：查詢Order

Invoke-RestMethod `
  -Method Get `
  -Uri "http://127.0.0.1:8081/api/orders/{order_id}"

order狀態更新為submit

---

## Step 5：查詢 Payment

GET /api/payments/order/{orderId}

Payment Service 已經成功處理付款

---

## Step 6：查 DB

- order = COMPLETED
- payment = SUCCESS
- inventory = RESERVED

---

## 🎯 收斂講解

這代表 Saga 成功完成：

👉 沒有分散式交易，但最終一致

---

# 🧪 Scenario 2：付款失敗補償

---

 展示這個系統最重要的部分：

👉 **Saga Compensation（補償機制）**

---

## Step 1：建立高金額訂單

👉（讓 Payment 失敗）

$bodyFail = @{
    customerId = 70002
    items = @(
        @{
            productId = 1001
            productName = "Mechanical Keyboard"
            quantity = 3
            unitPrice = 2500.00
        }
    )
} | ConvertTo-Json -Depth 5

$orderFail = Invoke-RestMethod `
  -Method Post `
  -Uri "http://127.0.0.1:8081/api/orders" `
  -ContentType "application/json" `
  -Body $bodyFail

$orderFail

---

## Step 2：Submit

POST /api/orders/{orderId}/submit  
X-Correlation-Id: demo-fail-001

---

## Step 3：事件流

order.submitted  
→ inventory.reserved  
→ payment.failed  
→ inventory.released

---

## 🎤 關鍵講解

👉 系統不會 rollback  
👉 而是用「補償」來修正狀態

---

## Step 4：查詢Order

Invoke-RestMethod `-Method Get` -Uri "[http://127.0.0.1:8081/api/orders/{order_id}"](http://127.0.0.1:8081/api/orders/%7Border_id%7D")

order狀態更新為submit

---

## Step 5：查 Payment

GET /api/payments/order/{orderId}

👉 FAILED

---

## Step 6：查 Inventory

庫存已經被釋放（release）

---

## 🎯 總結

這個設計的核心是：

👉 **Forward Recovery，而不是 Rollback**

---

# 🧪 Scenario 3：Duplicate Submit（API Idempotency）

---

在真實系統中，使用者可能會：

- 重複點擊
- retry request

---

## 測試方式

👉 連續送兩次：

POST /api/orders/{orderId}/submit

---

## 結果

- 第一筆成功
- 第二筆 → `409 Conflict`

---

因為我在 API 層加了：

SET key NX EX

👉 Redis Idempotency Gate

---

# 🧪 Scenario 4：Duplicate Event（Consumer Idempotency）

---

Kafka 是 **at-least-once delivery**

👉 可能會重複送 event

---

## 測試方式

👉 手動重送 Kafka event（或模擬）

---

## 結果

👉 不會重複扣庫存 / 不會重複付款

---

因為我使用：

processed_events table

來做 consumer idempotency

---

# 🧪 Scenario 5：Retry & DLT

---

如果 consumer 發生錯誤：

- 先 retry
- 再進 DLT

---

## 🎯 重點

👉 系統不會卡死  
👉 壞資料可追蹤

---

# 🧠 系統設計總結

---

這個系統我主要解決了幾個分散式系統問題：

---

### 1️⃣ 分散式交易一致性

👉 使用 Saga（不是 2PC）

---

### 2️⃣ 重複請求

👉 API Idempotency（Redis）

---

### 3️⃣ 重複事件

👉 Consumer Idempotency

---

### 4️⃣ 失敗補償

👉 Inventory Release

---

### 5️⃣ 雙寫問題

👉 Transactional Outbox