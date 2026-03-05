-- ===========================================
-- Vietnamese Fake News Detection - Database Schema
-- 3-CLASS CLASSIFICATION: SUPPORT / REFUTE / NEI
-- ===========================================

-- Xóa bảng cũ nếu cần reset (uncomment để reset)
-- DROP TABLE IF EXISTS fake_news_predictions;
-- DROP TABLE IF EXISTS fake_news_statistics;

-- Bảng lưu kết quả phân tích fake news (3-class)
CREATE TABLE IF NOT EXISTS fake_news_predictions (
    id SERIAL PRIMARY KEY,
    news_id VARCHAR(64) NOT NULL,
    statement TEXT,                    -- Statement riêng
    evidence TEXT,                     -- Evidence riêng
    text TEXT NOT NULL,                -- Combined: "statement [SEP] evidence"
    
    -- Ground truth labels (từ dataset)
    ground_truth INTEGER,              -- 0: SUPPORT, 1: REFUTE, 2: NEI
    ground_truth_label VARCHAR(20),    -- SUPPORT / REFUTE / NEI
    
    -- Prediction results
    prediction INTEGER NOT NULL,       -- 0: SUPPORT, 1: REFUTE, 2: NEI
    prediction_label VARCHAR(20),      -- SUPPORT / REFUTE / NEI
    confidence FLOAT,                  -- Probability của predicted class
    
    -- Metadata
    model_name VARCHAR(100),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    kafka_timestamp TIMESTAMP,
    batch_id VARCHAR(64)
);

-- Bảng thống kê theo thời gian (3-class)
CREATE TABLE IF NOT EXISTS fake_news_statistics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    total_posts INTEGER DEFAULT 0,
    support_count INTEGER DEFAULT 0,   -- Label 0: SUPPORT
    refute_count INTEGER DEFAULT 0,    -- Label 1: REFUTE
    nei_count INTEGER DEFAULT 0,       -- Label 2: NEI
    avg_confidence FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index để tối ưu query
CREATE INDEX IF NOT EXISTS idx_predictions_time ON fake_news_predictions(processed_at);
CREATE INDEX IF NOT EXISTS idx_predictions_result ON fake_news_predictions(prediction);
CREATE INDEX IF NOT EXISTS idx_predictions_label ON fake_news_predictions(prediction_label);
CREATE INDEX IF NOT EXISTS idx_predictions_ground_truth ON fake_news_predictions(ground_truth);
CREATE INDEX IF NOT EXISTS idx_statistics_window ON fake_news_statistics(window_start, window_end);

-- View thống kê tổng quan (3-class)
CREATE OR REPLACE VIEW fake_news_summary AS
SELECT 
    COUNT(*) as total_posts,
    SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as support_count,
    SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as refute_count,
    SUM(CASE WHEN prediction = 2 THEN 1 ELSE 0 END) as nei_count,
    ROUND(AVG(confidence)::numeric, 4) as avg_confidence,
    
    -- Percentages
    ROUND((SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0) * 100)::numeric, 2) as support_pct,
    ROUND((SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0) * 100)::numeric, 2) as refute_pct,
    ROUND((SUM(CASE WHEN prediction = 2 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0) * 100)::numeric, 2) as nei_pct,
    
    -- Accuracy (if ground_truth available)
    ROUND(
        (SUM(CASE WHEN prediction = ground_truth THEN 1 ELSE 0 END)::float / 
         NULLIF(SUM(CASE WHEN ground_truth IS NOT NULL THEN 1 ELSE 0 END), 0) * 100)::numeric, 
        2
    ) as accuracy_pct
FROM fake_news_predictions;

-- View per-class performance
CREATE OR REPLACE VIEW fake_news_class_performance AS
SELECT 
    prediction_label,
    COUNT(*) as total_predictions,
    ROUND(AVG(confidence)::numeric, 4) as avg_confidence,
    SUM(CASE WHEN prediction = ground_truth THEN 1 ELSE 0 END) as correct_count,
    ROUND(
        (SUM(CASE WHEN prediction = ground_truth THEN 1 ELSE 0 END)::float / 
         NULLIF(COUNT(*), 0) * 100)::numeric, 
        2
    ) as accuracy_pct
FROM fake_news_predictions
WHERE prediction_label IS NOT NULL
GROUP BY prediction_label
ORDER BY prediction_label;
