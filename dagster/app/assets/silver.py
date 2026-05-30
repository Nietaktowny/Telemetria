import dagster as dg
from sqlalchemy import text

@dg.asset(
    required_resource_keys={"mysql_engine"},
    deps=["bronze_telemetry_landing"]
)
def silver_devices_dim(context: dg.AssetExecutionContext):
    sql = """
        INSERT IGNORE INTO silver_devices_dim 
        (
            mac,
            manufacturer,
            model
        ) SELECT 
            UNHEX(REPLACE(btl.device_mac, ':', '')),
            btl.`data`->>'$.manufacturer' as manufacturer,
            btl.`data`->>'$.model' as model
        from bronze_telemetry_landing btl 
        where btl.api_endpoint = 'health';
    """
    
    with context.resources.mysql_engine.connect() as conn:
        result = conn.execute(text(sql))
    return None


@dg.asset(
    required_resource_keys={"mysql_engine"},
)
def silver_telemetry_dim(context: dg.AssetExecutionContext):
    sql = """
    -- telemetria.silver_telemetry_dim definition
    CREATE TABLE IF NOT EXISTS `silver_telemetry_dim` (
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
    """
    
    with context.resources.mysql_engine.connect() as conn:
        result = conn.execute(text(sql))
    return None

@dg.asset(
    required_resource_keys={"mysql_engine"},
    deps=["bronze_telemetry_landing"]
)
def silver_telemetry_fact(context: dg.AssetExecutionContext):
    insert_health = """
        insert ignore into silver_telemetry_fact (
            device_id,
            metric_id,
            src_timestamp,
            value_num,
            value_text
        )
        with ipv4 as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.ipv4' as value,
                "ipv4" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        rssi as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.rssi' as value,
                "rssi" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        ssid as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.ssid' as value,
                "ssid" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        model as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.model' as value,
                "model" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        manufacturer as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.manufacturer' as value,
                "manufacturer" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        firmware_version as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.firmware_version' as value,
                "firmware_version" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        last_restart_reason as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.last_restart_reason' as value,
                "last_restart_reason" as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'health'
        ),
        all_data as (
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from ipv4
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from rssi
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from ssid
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from model
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from manufacturer
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from firmware_version
            union all
            select mac, `value`, value_type, src_ingest_timestamp, api_endpoint from last_restart_reason
        ) select
            d.id as `device_id`,
            m.id as `metric_id`,
            all_data.src_ingest_timestamp as `src_timestamp`,
            IF(m.value_type = 'numeric', CAST(all_data.`value` as DECIMAL(16, 4)), NULL) as value_num,
            all_data.`value` as value_text
        from all_data all_data
        inner join silver_telemetry_dim m
        on all_data.`value_type` = m.canonical_name
        and all_data.api_endpoint = m.api_endpoint
        inner join silver_devices_dim d
        on all_data.mac = d.mac;
    """
    
    insert_sensors_values = """
        insert ignore into silver_telemetry_fact (
            device_id,
            metric_id,
            src_timestamp,
            value_num,
            value_text
        )
        with base as (
            select
                UNHEX(REPLACE(btl.device_mac, ':', '')) as `mac`,
                btl.`data`->>'$.sensor' as sensor,
                btl.`data`->>'$.value' as value,
                btl.`data`->>'$.value_type' as value_type,
                btl.src_ingest_timestamp,
                btl.api_endpoint as `api_endpoint`
            from bronze_telemetry_landing btl
            where btl.api_endpoint = 'sensor'
        ) select
            d.id as `device_id`,
            m.id as `metric_id`,
            base.src_ingest_timestamp as `src_timestamp`,
            IF(m.value_type = 'numeric', CAST(base.`value` as DECIMAL(16, 4)), NULL) as value_num,
            base.`value` as value_text
        from base
        inner join silver_telemetry_dim m
        on base.`value_type` = m.canonical_name
        and base.api_endpoint = m.api_endpoint
        inner join silver_devices_dim d
        on base.mac = d.mac;    
    """
    
    with context.resources.mysql_engine.connect() as conn:
        for sql in [insert_sensors_values, insert_health]:
            result = conn.execute(text(sql))
    return None