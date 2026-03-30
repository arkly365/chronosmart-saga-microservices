Test Scenarios — ChronosMart Saga Microservices



本文件描述 ChronosMart 系統的測試情境，用於：

- 驗證 Saga 流程正確性
- 驗證補償機制
- 驗證 idempotency
- Demo 展示

---

# 🎯 測試目標

本系統主要驗證：

- 最終一致性
- Saga 成功 / 失敗 / 補償
- 重複請求與事件防護
- Kafka retry / DLT 行為

---

# 🧪 Scenario 1：Successful Saga Flow

---

## 測試目的

驗證完整成功流程：

order.submitted → inventory.reserved → payment.succeeded → order COMPLETED

---

## 測試步驟

1. 建立訂單
2. submit 訂單
3. 等待事件處理
4. 查詢 Payment

---

## 預期結果

| 元件                    | 狀態        |
| --------------------- | --------- |
| order                 | COMPLETED |
| payment               | SUCCESS   |
| inventory_reservation | RESERVED  |

---

## 驗證 SQL

SELECT status FROM orders WHERE id = ?;  
SELECT status FROM payments WHERE order_id = ?;  
SELECT status FROM inventory_reservations WHERE order_id = ?;

---

# 🧪 Scenario 2：Inventory Insufficient

---

## 測試目的

驗證庫存不足時直接失敗：

order.submitted → inventory.rejected → order FAILED

---

## 測試步驟

1. 將庫存設為 0
2. 建立訂單
3. submit

---

## 預期結果

| 元件      | 狀態     |
| ------- | ------ |
| order   | FAILED |
| payment | 不存在    |

---

---

# 🧪 Scenario 3：Payment Failure Compensation（🔥重點）

---

## 測試目的

驗證補償流程：

order.submitted → inventory.reserved → payment.failed → inventory.released

---

## 測試步驟

1. 建立高金額訂單（觸發 payment fail）
2. submit
3. 等待事件完成

---

## 預期結果

| 元件                    | 狀態       |
| --------------------- | -------- |
| order                 | FAILED   |
| payment               | FAILED   |
| inventory_reservation | RELEASED |

---

## 驗證 SQL

SELECT status FROM inventory_reservations WHERE order_id = ?;  
SELECT available_quantity FROM inventory_items WHERE product_id = ?;

---

# 🧪 Scenario 4：Duplicate Submit（API Idempotency）

---

## 測試目的

驗證 Redis 防重：

---

## 測試步驟

1. 同一 orderId 連續 submit 兩次

---

## 預期結果

| 次數  | 結果           |
| --- | ------------ |
| 第一次 | 成功           |
| 第二次 | 409 Conflict |

---

---

# 🧪 Scenario 5：Duplicate Event（Consumer Idempotency）

---

## 測試目的

驗證 Kafka 重複事件不會造成副作用

---

## 測試方式

1. 重送相同 eventId

---

## 預期結果

- 不重複扣庫存
- 不重複建立 payment

---

---

# 🧪 Scenario 6：Retry & DLT

---

## 測試目的

驗證錯誤處理流程

---

## 測試步驟

1. 人為讓 consumer throw exception
2. 觀察 retry
3. 最後進 DLT

---

## 預期結果

- retry 次數符合設定
- 訊息進入 `.DLT`

---

---

# 🧪 Scenario 7：Concurrent Orders（防超賣）

---

## 測試目的

驗證不會 oversell

---

## 測試步驟

1. 設庫存 = 3
2. 同時送兩筆訂單，各買 2

---

## 預期結果

| 訂單  | 結果  |
| --- | --- |
| A   | 成功  |
| B   | 失敗  |

---

---

# 🧪 Scenario 8：Outbox Reliability

---

## 測試目的

驗證 DB commit 與 Kafka publish 不一致時仍可靠

---

## 測試方式

1. 模擬 Kafka publish 失敗

---

## 預期結果

- outbox_event 保留
- 系統可 retry 發送

---

---

# 🧪 Scenario 9：Trace Flow

---

## 測試目的

驗證 traceId 傳遞

---

## 測試方式

1. 帶 X-Correlation-Id
2. 查看 logs

---

## 預期結果

- 所有 service log 具有相同 traceId