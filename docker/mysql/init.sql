DROP TABLE IF EXISTS `node_range_journal`;

CREATE TABLE `node_range_journal` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `node_id` VARCHAR(32) NOT NULL,
    `start` INT UNSIGNED,
    `end` INT UNSIGNED,
    PRIMARY KEY (`id`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

# ------------------------------------------------------------

DROP TABLE IF EXISTS `nodes_coordination_keys`;

CREATE TABLE `nodes_coordination_keys` (
    `key_id` VARCHAR(32) NOT NULL,
    `value` VARCHAR(64) NOT NULL,
    `version` INT UNSIGNED,
    PRIMARY KEY (`key_id`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

# ------------------------------------------------------------

DROP TABLE IF EXISTS `customer`;

CREATE TABLE `customer` (
    `id`         VARCHAR(36)  NOT NULL,
    `auth_token` VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_customer_auth_token` (`auth_token`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

# ------------------------------------------------------------

DROP TABLE IF EXISTS `customer_usage`;

-- Per-customer quota counters. The counter row is locked/updated inside the same
-- transaction that inserts (or deletes) a url_token row, making the configured
-- creation budget a hard invariant under concurrent requests.
CREATE TABLE `customer_usage` (
    `customer_id` VARCHAR(36) NOT NULL,
    `used`        INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (`customer_id`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

# ------------------------------------------------------------

DROP TABLE IF EXISTS `url_token`;

-- `token` is a case-sensitive base62 encoding of the numeric ID (the alphabet
-- distinguishes upper and lower case, e.g. Q2A != Q2a). The unique key must use
-- a binary/case-sensitive collation; the server default (utf8mb4_0900_ai_ci /
-- utf8mb4_unicode_ci) is case-insensitive and would collapse distinct tokens.
CREATE TABLE `url_token` (
   `token`       VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
   `url`         VARCHAR(100) NOT NULL,
   `headers`     JSON         DEFAULT NULL,
   `og_html`     TEXT         DEFAULT NULL,
   `customer_id` VARCHAR(36)  NOT NULL DEFAULT '',
   PRIMARY KEY (`token`),
   KEY `idx_url_token_customer_id` (`customer_id`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_bin;

# ------------------------------------------------------------

DROP TRIGGER IF EXISTS `check_version_before_insert`;

DELIMITER //
CREATE TRIGGER check_version_before_insert
    BEFORE INSERT ON nodes_coordination_keys
    FOR EACH ROW
BEGIN
    DECLARE existing_version INT;

    SELECT version INTO existing_version
    FROM nodes_coordination_keys
    WHERE key_id = NEW.key_id;

    IF existing_version IS NOT NULL AND NEW.version <= existing_version THEN
        SIGNAL SQLSTATE '45000'
        SET MESSAGE_TEXT = 'Error: The requested version value must be more than the existing version value.';
END IF;
END;//
DELIMITER ;