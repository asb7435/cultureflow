USE cultureflow_app;

CREATE TABLE IF NOT EXISTS auth_password_resets (
    email_key CHAR(64) NOT NULL,
    user_id BIGINT UNSIGNED NULL,
    token_hash CHAR(64) NULL,
    requested_at DATETIME(6) NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    used_at DATETIME(6) NULL,
    PRIMARY KEY (email_key),
    UNIQUE KEY uq_auth_password_reset_token (token_hash),
    KEY idx_auth_password_reset_expiry (expires_at),
    KEY idx_auth_password_reset_requested (requested_at),
    CONSTRAINT fk_auth_password_reset_user
        FOREIGN KEY (user_id)
        REFERENCES auth_accounts (user_id)
        ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
