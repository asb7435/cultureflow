USE cultureflow_app;

CREATE TABLE IF NOT EXISTS auth_account_profiles (
    user_id BIGINT UNSIGNED NOT NULL,
    full_name VARCHAR(30) NOT NULL,
    birth_date DATE NOT NULL,
    PRIMARY KEY (user_id),
    CONSTRAINT fk_auth_account_profile
        FOREIGN KEY (user_id)
        REFERENCES auth_accounts (user_id)
        ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
