USE cultureflow_app;

CREATE TABLE IF NOT EXISTS auth_login_attempts (

    email_key CHAR(64)
        CHARACTER SET ascii
        COLLATE ascii_bin
        NOT NULL,

    failed_count INT UNSIGNED
        NOT NULL DEFAULT 0,

    locked_until DATETIME(6) NULL,

    updated_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (email_key),

    INDEX idx_login_attempts_updated (
        updated_at
    )

) ENGINE=InnoDB;
