CREATE DATABASE IF NOT EXISTS cultureflow_app
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE cultureflow_app;


-- ==========================================
-- 1. 사용자 마스터
-- ==========================================

CREATE TABLE IF NOT EXISTS users (

    user_id BIGINT UNSIGNED
        NOT NULL AUTO_INCREMENT,

    user_name VARCHAR(100)
        NOT NULL,

    preferred_district VARCHAR(50),

    is_active BOOLEAN
        NOT NULL DEFAULT TRUE,

    created_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    updated_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (user_id)

) ENGINE=InnoDB;


-- ==========================================
-- 2. 즐겨찾기
-- ==========================================

CREATE TABLE IF NOT EXISTS favorites (

    favorite_id BIGINT UNSIGNED
        NOT NULL AUTO_INCREMENT,

    user_id BIGINT UNSIGNED
        NOT NULL,

    event_key VARCHAR(100)
        NOT NULL,

    created_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    updated_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (favorite_id),

    CONSTRAINT uq_favorite_user_event
        UNIQUE (user_id, event_key),

    CONSTRAINT fk_favorites_user
        FOREIGN KEY (user_id)
        REFERENCES users(user_id)
        ON DELETE RESTRICT,

    INDEX idx_favorites_event (event_key)

) ENGINE=InnoDB;


-- ==========================================
-- 3. 사용자 행동 로그
-- ==========================================

CREATE TABLE IF NOT EXISTS user_events (

    activity_id BIGINT UNSIGNED
        NOT NULL AUTO_INCREMENT,

    user_id BIGINT UNSIGNED
        NOT NULL,

    event_key VARCHAR(100),

    action_type VARCHAR(30)
        NOT NULL,

    search_query VARCHAR(500),

    occurred_at DATETIME(6)
        NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    PRIMARY KEY (activity_id),

    CONSTRAINT fk_user_events_user
        FOREIGN KEY (user_id)
        REFERENCES users(user_id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_action_type
        CHECK (
            action_type IN (
                'SEARCH',
                'VIEW',
                'CLICK',
                'FAVORITE',
                'UNFAVORITE',
                'RECOMMEND'
            )
        ),

    INDEX idx_activity_user_time (
        user_id,
        occurred_at
    ),

    INDEX idx_activity_event_time (
        event_key,
        occurred_at
    ),

    INDEX idx_activity_occurred_at (
        occurred_at
    )

) ENGINE=InnoDB;
