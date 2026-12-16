-- Câu hỏi: 5 ngày nào có tổng tiền gian lận cao nhất?
-- Tỷ lệ được tính lại từ tử số và mẫu số, KHÔNG lấy trung bình cột fraud_rate_pct.
SELECT day_index, SUM(txn_count) AS txn_count, SUM(fraud_count) AS fraud_count,
       SUM(fraud_amount) AS fraud_amount,
       ROUND(SUM(fraud_count) * 100.0 / SUM(txn_count), 6) AS fraud_rate_pct
FROM daily_type
GROUP BY day_index
ORDER BY fraud_amount DESC, day_index
LIMIT 5
