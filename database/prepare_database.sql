CREATE DATABASE `telemetria`;
USE `telemetria`;

-- telemetria.bronze_telemetry_landing definition
CREATE TABLE `bronze_telemetry_landing` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `device_mac` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL,
  `src_ingest_timestamp` timestamp NOT NULL,
  `data` json NOT NULL,
  `ingest_timestamp` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `src_ingest_date` date GENERATED ALWAYS AS (cast(`src_ingest_timestamp` as date)) STORED,
  `api_version` varchar(6) COLLATE utf8mb4_unicode_ci NOT NULL,
  `row_hash` binary(16) GENERATED ALWAYS AS (unhex(md5(concat_ws(_utf8mb4'|',`device_mac`,`src_ingest_timestamp`,`data`)))) STORED,
  `api_endpoint` varchar(50) COLLATE utf8mb4_unicode_ci NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;


-- telemetria.silver_devices_dim definition
CREATE TABLE `silver_devices_dim` (
  `id` int unsigned NOT NULL AUTO_INCREMENT,
  `mac` binary(6) NOT NULL,
  `manufacturer` varchar(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `model` varchar(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `display_name` varchar(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT 'esp32',
  `description` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `is_active` tinyint(1) NOT NULL DEFAULT '1',
  `last_update` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- telemetria.silver_telemetry_dim definition
CREATE TABLE `silver_telemetry_dim` (
  `id` smallint unsigned NOT NULL AUTO_INCREMENT,
  `canonical_name` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `display_name` varchar(32) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `description` varchar(100) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `value_type` varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT 'text',
  `units` varchar(16) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `last_update` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `api_endpoint` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `is_active` tinyint(1) NOT NULL DEFAULT '1',
  PRIMARY KEY (`id`),
  UNIQUE KEY `silver_telemetry_dim_unique` (`canonical_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- telemetria.silver_telemetry_fact definition
CREATE TABLE `silver_telemetry_fact` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `device_id` int unsigned NOT NULL,
  `metric_id` smallint unsigned NOT NULL,
  `src_timestamp` timestamp NOT NULL,
  `ingest_timestamp` timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  `value_num` decimal(16,4) DEFAULT NULL,
  `value_text` varchar(100) COLLATE utf8mb4_unicode_ci NOT NULL,
  `is_deleted` tinyint(1) NOT NULL DEFAULT '0',
  PRIMARY KEY (`id`),
  UNIQUE KEY `silver_telemetry_fact_unique` (`device_id`,`metric_id`,`src_timestamp`),
  KEY `silver_telemetry_fact_silver_telemetry_dim_FK` (`metric_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

