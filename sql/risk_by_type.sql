-- Câu hỏi: trong ngày mô phỏng :day, loại giao dịch nào gây thiệt hại gian lận lớn nhất?
-- Người dùng: chuyên viên giám sát rủi ro, dùng để phân người kiểm tra theo loại giao dịch.
-- Nguồn: bảng Gold daily_type (1 dòng = 1 ngày x 1 loại). Tiền: đơn vị tiền của PaySim.
SELECT type, type_name_vi, txn_count, total_amount, fraud_count, fraud_amount, fraud_rate_pct
FROM daily_type
WHERE day_index = :day
ORDER BY fraud_amount DESC, txn_count DESC, type
