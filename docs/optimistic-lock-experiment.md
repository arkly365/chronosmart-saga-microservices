# Optimistic Lock Experiment

## 目的
驗證 inventory-service 使用 optimistic lock 時，
在併發扣庫存衝突下，是否能透過 retry 收斂為正確結果。

## 變更內容
- Inventory entity 加入 @Version
- reservation 流程改用 optimistic locking
- Kafka consumer 搭配 retry 機制重新處理衝突

## 驗證結果
- 同時競爭同一商品庫存時，只有一筆成功扣減
- 另一筆因 optimistic lock 衝突進入 retry
- 最終收斂為 inventory.rejected
- Order 狀態正確回寫為 REJECTED

## 結論
optimistic lock 可避免長時間資料庫鎖定，
但在高競爭場景下需要依賴 retry 機制與事件收斂設計。
主線仍保留 pessimistic lock 作為穩定方案，
此分支作為實驗與比較用途。