-- ==========================================
-- init_db.sql
-- Schéma de la base de données SQLite
-- ==========================================

-- Table des transactions
CREATE TABLE IF NOT EXISTS transactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT UNIQUE NOT NULL,
    step INTEGER,
    type TEXT,
    amount REAL,
    nameOrig TEXT,
    oldbalanceOrg REAL,
    newbalanceOrig REAL,
    nameDest TEXT,
    oldbalanceDest REAL,
    newbalanceDest REAL,
    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
    is_fraud_actual INTEGER DEFAULT 0,
    is_processed INTEGER DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- Index pour performances
CREATE INDEX IF NOT EXISTS idx_transaction_id ON transactions(transaction_id);
CREATE INDEX IF NOT EXISTS idx_timestamp ON transactions(timestamp);
CREATE INDEX IF NOT EXISTS idx_nameOrig ON transactions(nameOrig);
CREATE INDEX IF NOT EXISTS idx_type ON transactions(type);

-- Table des prédictions de fraude
CREATE TABLE IF NOT EXISTS fraud_predictions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT NOT NULL,
    fraud_probability REAL,
    is_fraud_predicted INTEGER,
    prediction_timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
    model_version TEXT DEFAULT 'v1.0',
    features_json TEXT,
    FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id)
);

-- Index pour performances
CREATE INDEX IF NOT EXISTS idx_pred_transaction_id ON fraud_predictions(transaction_id);
CREATE INDEX IF NOT EXISTS idx_pred_timestamp ON fraud_predictions(prediction_timestamp);
CREATE INDEX IF NOT EXISTS idx_is_fraud_predicted ON fraud_predictions(is_fraud_predicted);

-- Table des alertes
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT NOT NULL,
    alert_type TEXT,
    severity TEXT CHECK(severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    description TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    is_resolved INTEGER DEFAULT 0,
    resolved_at DATETIME,
    resolved_by TEXT,
    notes TEXT,
    FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id)
);

-- Index pour performances
CREATE INDEX IF NOT EXISTS idx_alert_transaction_id ON alerts(transaction_id);
CREATE INDEX IF NOT EXISTS idx_alert_created_at ON alerts(created_at);
CREATE INDEX IF NOT EXISTS idx_alert_severity ON alerts(severity);
CREATE INDEX IF NOT EXISTS idx_is_resolved ON alerts(is_resolved);

-- Table des statistiques (pour le dashboard)
CREATE TABLE IF NOT EXISTS statistics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    date DATE DEFAULT (DATE('now')),
    hour INTEGER,
    total_transactions INTEGER DEFAULT 0,
    total_frauds_detected INTEGER DEFAULT 0,
    total_frauds_actual INTEGER DEFAULT 0,
    true_positives INTEGER DEFAULT 0,
    false_positives INTEGER DEFAULT 0,
    true_negatives INTEGER DEFAULT 0,
    false_negatives INTEGER DEFAULT 0,
    total_amount REAL DEFAULT 0,
    fraud_amount REAL DEFAULT 0,
    avg_fraud_probability REAL DEFAULT 0,
    model_accuracy REAL,
    model_precision REAL,
    model_recall REAL,
    model_f1_score REAL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date, hour)
);

-- Index pour performances
CREATE INDEX IF NOT EXISTS idx_stats_date ON statistics(date);
CREATE INDEX IF NOT EXISTS idx_stats_hour ON statistics(hour);

-- Table de configuration du système
CREATE TABLE IF NOT EXISTS system_config (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    key TEXT UNIQUE NOT NULL,
    value TEXT,
    description TEXT,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- Insérer la configuration par défaut
INSERT OR IGNORE INTO system_config (key, value, description) VALUES
    ('model_version', 'v1.0', 'Version actuelle du modèle ML'),
    ('fraud_threshold', '0.7', 'Seuil de probabilité pour détecter une fraude'),
    ('alert_email', '', 'Email pour les alertes'),
    ('last_model_training', '', 'Date du dernier entraînement du modèle'),
    ('total_transactions_processed', '0', 'Nombre total de transactions traitées');

-- Vue pour les statistiques en temps réel
CREATE VIEW IF NOT EXISTS realtime_stats AS
SELECT 
    COUNT(*) as total_transactions,
    SUM(CASE WHEN fp.is_fraud_predicted = 1 THEN 1 ELSE 0 END) as frauds_detected,
    SUM(CASE WHEN t.is_fraud_actual = 1 THEN 1 ELSE 0 END) as actual_frauds,
    SUM(t.amount) as total_amount,
    SUM(CASE WHEN fp.is_fraud_predicted = 1 THEN t.amount ELSE 0 END) as fraud_amount,
    AVG(fp.fraud_probability) as avg_fraud_prob,
    COUNT(DISTINCT t.nameOrig) as unique_clients
FROM transactions t
LEFT JOIN fraud_predictions fp ON t.transaction_id = fp.transaction_id;

-- Vue pour les alertes non résolues
CREATE VIEW IF NOT EXISTS active_alerts AS
SELECT 
    a.id,
    a.transaction_id,
    a.alert_type,
    a.severity,
    a.description,
    a.created_at,
    t.type as transaction_type,
    t.amount,
    t.nameOrig,
    fp.fraud_probability
FROM alerts a
JOIN transactions t ON a.transaction_id = t.transaction_id
LEFT JOIN fraud_predictions fp ON t.transaction_id = fp.transaction_id
WHERE a.is_resolved = 0
ORDER BY a.created_at DESC;

-- Vue pour l'analyse de performance du modèle
CREATE VIEW IF NOT EXISTS model_performance AS
SELECT 
    DATE(t.timestamp) as date,
    COUNT(*) as total,
    SUM(CASE WHEN fp.is_fraud_predicted = 1 AND t.is_fraud_actual = 1 THEN 1 ELSE 0 END) as true_positives,
    SUM(CASE WHEN fp.is_fraud_predicted = 1 AND t.is_fraud_actual = 0 THEN 1 ELSE 0 END) as false_positives,
    SUM(CASE WHEN fp.is_fraud_predicted = 0 AND t.is_fraud_actual = 0 THEN 1 ELSE 0 END) as true_negatives,
    SUM(CASE WHEN fp.is_fraud_predicted = 0 AND t.is_fraud_actual = 1 THEN 1 ELSE 0 END) as false_negatives,
    CAST(SUM(CASE WHEN fp.is_fraud_predicted = 1 AND t.is_fraud_actual = 1 THEN 1 ELSE 0 END) AS REAL) / 
        NULLIF(SUM(CASE WHEN fp.is_fraud_predicted = 1 THEN 1 ELSE 0 END), 0) as precision,
    CAST(SUM(CASE WHEN fp.is_fraud_predicted = 1 AND t.is_fraud_actual = 1 THEN 1 ELSE 0 END) AS REAL) / 
        NULLIF(SUM(CASE WHEN t.is_fraud_actual = 1 THEN 1 ELSE 0 END), 0) as recall
FROM transactions t
LEFT JOIN fraud_predictions fp ON t.transaction_id = fp.transaction_id
GROUP BY DATE(t.timestamp);

-- Triggers pour maintenir les statistiques

-- Trigger après insertion d'une transaction
CREATE TRIGGER IF NOT EXISTS update_stats_after_insert
AFTER INSERT ON transactions
BEGIN
    UPDATE system_config 
    SET value = CAST((CAST(value AS INTEGER) + 1) AS TEXT),
        updated_at = CURRENT_TIMESTAMP
    WHERE key = 'total_transactions_processed';
END;

-- Trigger après insertion d'une alerte
CREATE TRIGGER IF NOT EXISTS log_alert_creation
AFTER INSERT ON alerts
BEGIN
    INSERT INTO statistics (date, hour, total_frauds_detected)
    VALUES (
        DATE('now'),
        CAST(strftime('%H', 'now') AS INTEGER),
        1
    )
    ON CONFLICT(date, hour) DO UPDATE SET
        total_frauds_detected = total_frauds_detected + 1,
        updated_at = CURRENT_TIMESTAMP;
END;

-- Afficher le résumé de la structure
SELECT 'Database schema initialized successfully!' as status;

-- Afficher les tables créées
SELECT 'Tables created:' as info;
SELECT name FROM sqlite_master WHERE type='table' ORDER BY name;

-- Afficher les vues créées
SELECT 'Views created:' as info;
SELECT name FROM sqlite_master WHERE type='view' ORDER BY name;