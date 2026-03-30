# Database Schema — ChronosMart Saga Microservices

本文件描述 ChronosMart 的資料庫結構設計，包含各服務的核心資料表、用途、欄位說明，以及這些 schema 如何支撐：

- Saga flow
- consumer idempotency
- compensation
- transactional outbox
- traceability

ChronosMart 採用 **Database per Service** 設計，各服務擁有自己的獨立資料庫與表結構，這也是整體微服務規劃的一部分。最初規劃中就已將 `order_db`、`inventory_db`、`payment_db` 分開。

---

## 1. Schema Overview

系統目前使用的主要資料庫：

- `order_db`
- `inventory_db`
- `payment_db`

主要核心表：

### order_db

- `orders`
- `order_items`
- `processed_events`
- `outbox_events`

### inventory_db

- `inventory_items`
- `inventory_reservations`
- `processed_events`

### payment_db

- `payments`
- `processed_events`

其中：

- `processed_events` 用於 consumer idempotency
- `outbox_events` 用於 producer side reliable publish
- `inventory_reservations` 用於 compensation 與審計

---

## 2. order_db

Order Service 是流程起點與訂單真實擁有者，負責建立訂單、submit 訂單、管理訂單狀態，以及發送與接收訂單相關事件。

---

### 2.1 `orders`

#### Purpose

儲存訂單主檔。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS orders (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    order_no VARCHAR(50) NOT NULL UNIQUE,  
    customer_id BIGINT NOT NULL,  
    status VARCHAR(30) NOT NULL,  
    total_amount DECIMAL(15,2) NOT NULL,  
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP  
);

#### Columns

- `id`：訂單主鍵
- `order_no`：訂單編號，對外識別
- `customer_id`：客戶 ID
- `status`：訂單狀態，例如 `DRAFT / SUBMITTED / COMPLETED / FAILED`
- `total_amount`：訂單總金額
- `created_at`：建立時間
- `updated_at`：更新時間

#### Notes

最初規劃就將 `orders` 作為 Order Service 的核心表，並定義訂單狀態欄位。

---

### 2.2 `order_items`

#### Purpose

儲存訂單明細。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS order_items (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    order_id BIGINT NOT NULL,  
    product_id BIGINT NOT NULL,  
    product_name VARCHAR(100) NOT NULL,  
    quantity INT NOT NULL,  
    unit_price DECIMAL(15,2) NOT NULL,  
    subtotal DECIMAL(15,2) NOT NULL,  
    CONSTRAINT fk_order_items_order_id  
        FOREIGN KEY (order_id) REFERENCES orders(id)  
);

#### Columns

- `id`：明細主鍵
- `order_id`：關聯訂單
- `product_id`：商品 ID
- `product_name`：商品名稱
- `quantity`：數量
- `unit_price`：單價
- `subtotal`：小計

#### Notes

這張表提供後續 event payload 所需的商品資料，也是 `order.submitted` 的來源之一。

---

### 2.3 `processed_events`

#### Purpose

Order Service 在 consumer 端做防重，避免重複消費造成重複狀態更新。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS processed_events (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    event_id VARCHAR(100) NOT NULL,  
    consumer_name VARCHAR(100) NOT NULL,  
    processed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    UNIQUE KEY uk_processed_event (event_id, consumer_name)  
);

#### Columns

- `id`：主鍵
- `event_id`：事件唯一識別
- `consumer_name`：哪個 consumer 處理過
- `processed_at`：處理時間

#### Notes

這張表的目的不是發事件，而是防止 `payment.succeeded`、`payment.failed`、`inventory.rejected` 等事件被重複處理。這也是你整體設計中 consumer idempotency 的基礎。

---

### 2.4 `outbox_events`

#### Purpose

解決 Order Service 本地 DB 更新與 Kafka 發送非原子問題。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS outbox_events (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    aggregate_type VARCHAR(100) NOT NULL,  
    aggregate_id VARCHAR(100) NOT NULL,  
    event_type VARCHAR(100) NOT NULL,  
    topic VARCHAR(200) NOT NULL,  
    event_key VARCHAR(200) NOT NULL,  
    payload JSON NOT NULL,  
    status VARCHAR(30) NOT NULL,  
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    published_at DATETIME NULL,  
    retry_count INT NOT NULL DEFAULT 0,  
    last_error VARCHAR(1000) NULL,  
    INDEX idx_outbox_status_created_at (status, created_at),  
    INDEX idx_outbox_aggregate (aggregate_type, aggregate_id)  
);

#### Columns

- `id`：主鍵
- `aggregate_type`：聚合類型，例如 `ORDER`
- `aggregate_id`：聚合 ID，例如 orderId
- `event_type`：事件型別，例如 `ORDER_SUBMITTED`
- `topic`：Kafka topic，例如 `order.submitted`
- `event_key`：Kafka key
- `payload`：JSON payload
- `status`：`NEW / PUBLISHED / FAILED`
- `created_at`：建立時間
- `published_at`：成功發布時間
- `retry_count`：重試次數
- `last_error`：最近錯誤訊息

#### Notes

Outbox 是 Phase 7 的核心強化項，目的是把「event 發送」轉成「本地資料庫可追蹤的待辦資料」，再由背景 publisher 可靠補送。

---

## 3. inventory_db

Inventory Service 只管庫存，不管付款；它負責維護商品庫存、扣庫存 / 回報失敗、以及在付款失敗時做補償釋放。

---

### 3.1 `inventory_items`

#### Purpose

儲存目前商品可用庫存與保留數量。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS inventory_items (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    product_id BIGINT NOT NULL UNIQUE,  
    product_name VARCHAR(100) NOT NULL,  
    available_quantity INT NOT NULL,  
    reserved_quantity INT NOT NULL DEFAULT 0,  
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP  
);

#### Columns

- `id`：主鍵
- `product_id`：商品 ID
- `product_name`：商品名稱
- `available_quantity`：可用庫存
- `reserved_quantity`：已保留庫存
- `updated_at`：更新時間

#### Notes

這張表是庫存數量的當前快照；成功單會使 `available_quantity` 下降、`reserved_quantity` 上升。最初規劃文件中已將它列為 Inventory Service 核心表。

---

### 3.2 `inventory_reservations`

#### Purpose

記錄某張訂單對哪些商品做了 reservation，支援 compensation、審計與防重 release。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS inventory_reservations (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    order_id BIGINT NOT NULL,  
    order_no VARCHAR(64) NOT NULL,  
    product_id BIGINT NOT NULL,  
    product_name VARCHAR(100) NOT NULL,  
    reserved_quantity INT NOT NULL,  
    status VARCHAR(30) NOT NULL,  
    trace_id VARCHAR(100),  
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    released_at DATETIME NULL,  
    UNIQUE KEY uk_order_product (order_id, product_id),  
    INDEX idx_order_id (order_id),  
    INDEX idx_status (status)  
);

#### Columns

- `id`：主鍵
- `order_id`：對應訂單
- `order_no`：訂單編號
- `product_id`：商品 ID
- `product_name`：商品名稱
- `reserved_quantity`：保留數量
- `status`：`RESERVED / RELEASED`
- `trace_id`：鏈路追蹤碼
- `created_at`：保留建立時間
- `released_at`：釋放時間

#### Notes

這張表非常重要。沒有它，payment failed 時只能粗略回補數量，無法知道：

- 哪張訂單保留了哪些商品
- 是否已 release 過
- 是否重複釋放

因此它是 compensation 的基礎。你最終驗證文件中也用它來檢查成功流應為 `RESERVED`、失敗補償流應為 `RELEASED`。

---

### 3.3 `processed_events`

#### Purpose

Inventory Service 的 consumer idempotency 表。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS processed_events (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    event_id VARCHAR(100) NOT NULL,  
    consumer_name VARCHAR(100) NOT NULL,  
    processed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    UNIQUE KEY uk_processed_event (event_id, consumer_name)  
);

#### Notes

用來防止：

- 同一筆 `order.submitted` 重複扣庫存
- 同一筆 `payment.failed` 重複做 release

這與 `inventory_reservations` 搭配後，補償流程才真正具備 idempotent 能力。

---

## 4. payment_db

Payment Service 只管支付，不直接修改訂單明細或庫存；它消費 `inventory.reserved`，建立 payment 紀錄，並發布 `payment.succeeded / payment.failed`。

---

### 4.1 `payments`

#### Purpose

儲存付款結果主檔。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS payments (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    order_id BIGINT NOT NULL,  
    payment_no VARCHAR(64) NOT NULL,  
    amount DECIMAL(15,2) NOT NULL,  
    status VARCHAR(32) NOT NULL,  
    trace_id VARCHAR(100),  
    failure_reason VARCHAR(255),  
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,  
    UNIQUE KEY uk_payment_order (order_id),  
    UNIQUE KEY uk_payment_no (payment_no)  
);

#### Columns

- `id`：主鍵
- `order_id`：對應訂單
- `payment_no`：付款編號
- `amount`：付款金額
- `status`：`SUCCESS / FAILED`
- `trace_id`：鏈路追蹤碼
- `failure_reason`：失敗原因，例如 `AMOUNT_EXCEEDED_LIMIT`
- `created_at`：建立時間
- `updated_at`：更新時間

#### Notes

最初規劃文件只要求最小欄位 `id / order_id / payment_no / amount / status / created_at`，後續 MVP 則補強了 `trace_id`、`failure_reason` 與唯一鍵，讓它更適合 demo、查詢與故障追查。

---

### 4.2 `processed_events`

#### Purpose

Payment Service 的 consumer 防重表。

#### Suggested SQL

CREATE TABLE IF NOT EXISTS processed_events (  
    id BIGINT PRIMARY KEY AUTO_INCREMENT,  
    event_id VARCHAR(100) NOT NULL,  
    consumer_name VARCHAR(100) NOT NULL,  
    processed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,  
    UNIQUE KEY uk_processed_event (event_id, consumer_name)  
);

#### Notes

避免 `inventory.reserved` 被重複消費時：

- 重複建立 payment
- 重複送出 `payment.succeeded / payment.failed`

---

## 5. Recommended Status Values

### order status

- `DRAFT`
- `SUBMITTED`
- `COMPLETED`
- `FAILED`
- `CANCELLED`

### payment status

- `SUCCESS`
- `FAILED`

### reservation status

- `RESERVED`
- `RELEASED`

### outbox status

- `NEW`
- `PUBLISHED`
- `FAILED`

---

## 6. Key Design Rationale

### Why `processed_events` exists

因為 Kafka 是 at-least-once delivery，consumer 端必須能安全忽略重複事件。

### Why `outbox_events` exists

因為 DB + MQ 雙寫不是原子的，producer 端需要可靠發布機制。

### Why `inventory_reservations` exists

因為 compensation 不能只做「數量加回去」，必須可追蹤、可防重、可審計。

### Why `payments.order_id` is unique

因為在這一版設計中，一張訂單只應有一筆 payment 結果，這也是 payment domain 的業務冪等基礎。

---

## 7. Verification Queries

### Success flow

SELECT status FROM orders WHERE id = ?;  
SELECT status FROM payments WHERE order_id = ?;  
SELECT status, released_at FROM inventory_reservations WHERE order_id = ?;  
SELECT available_quantity, reserved_quantity FROM inventory_items WHERE product_id = ?;

### Failure compensation flow

SELECT status FROM orders WHERE id = ?;  
SELECT status, failure_reason FROM payments WHERE order_id = ?;  
SELECT status, released_at FROM inventory_reservations WHERE order_id = ?;  
SELECT available_quantity, reserved_quantity FROM inventory_items WHERE product_id = ?;

### Outbox flow

SELECT id, aggregate_id, event_type, status, retry_count, last_error, created_at, published_at  
FROM outbox_events  
ORDER BY id DESC  
LIMIT 10;

你的 Phase 7 驗證文件也特別提到：成功時 `outbox_events.status` 應由 `NEW` 轉為 `PUBLISHED`，這正是 Outbox 可觀察性的價值。

---

## 8. Summary

ChronosMart 的 schema 設計不是單純為了 CRUD，而是為了支撐整個分散式流程中的關鍵能力：

- `orders / order_items`：承載業務主資料
- `inventory_items`：承載當前庫存
- `inventory_reservations`：承載補償與審計
- `payments`：承載付款結果
- `processed_events`：承載 consumer idempotency
- `outbox_events`：承載 producer reliable publish

這些表一起構成了你目前這個 Saga + Compensation + Outbox Lab 的資料層基礎。
