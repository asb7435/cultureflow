USE cultureflow_app;

-- =========================================
-- 1. Authentication Accounts
-- =========================================

CREATE TABLE IF NOT EXISTS auth_accounts (

    user_id BIGINT UNSIGNED NOT NULL,

    email VARCHAR(254) NOT NULL,

    password_hash VARCHAR(255) NOT NULL,

    last_login_at DATETIME(6) NULL,

    created_at DATETIME(6) NOT NULL
        DEFAULT CURRENT_TIMESTAMP(6),

    updated_at DATETIME(6) NOT NULL
        DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (user_id),

    CONSTRAINT uq_auth_email
        UNIQUE (email),

    CONSTRAINT fk_auth_user
        FOREIGN KEY (user_id)
        REFERENCES users(user_id)
        ON DELETE CASCADE

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


-- =========================================
-- 2. Conversations
-- =========================================

CREATE TABLE IF NOT EXISTS conversations (

    conversation_id BIGINT UNSIGNED
        NOT NULL AUTO_INCREMENT,

    user_id BIGINT UNSIGNED NOT NULL,

    title VARCHAR(200) NOT NULL
        DEFAULT '새 채팅',

    created_at DATETIME(6) NOT NULL
        DEFAULT CURRENT_TIMESTAMP(6),

    updated_at DATETIME(6) NOT NULL
        DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (conversation_id),

    INDEX idx_conversations_user_updated (
        user_id,
        updated_at,
        conversation_id
    ),

    CONSTRAINT fk_conversation_user
        FOREIGN KEY (user_id)
        REFERENCES users(user_id)
        ON DELETE CASCADE

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;


-- =========================================
-- 3. Chat Messages
-- =========================================

CREATE TABLE IF NOT EXISTS chat_messages (

    message_id BIGINT UNSIGNED
        NOT NULL AUTO_INCREMENT,

    conversation_id BIGINT UNSIGNED NOT NULL,

    role ENUM('user', 'assistant') NOT NULL,

    content TEXT NOT NULL,

    response_json JSON NULL,

    created_at DATETIME(6) NOT NULL
        DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (message_id),

    INDEX idx_messages_conversation (
        conversation_id,
        message_id
    ),

    CONSTRAINT fk_message_conversation
        FOREIGN KEY (conversation_id)
        REFERENCES conversations(conversation_id)
        ON DELETE CASCADE,

    CONSTRAINT chk_message_content
        CHECK (
            CHAR_LENGTH(TRIM(content)) > 0
        ),

    CONSTRAINT chk_message_response
        CHECK (
            role = 'assistant'
            OR response_json IS NULL
        )

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;
