from typing import Any

import dagster as dg
from sqlalchemy import text

from resources import MySQLResource
from partitions import daily_including_today

@dg.asset(
    deps=["bronze_telemetry_landing"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def silver_devices_dim(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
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
        where btl.api_endpoint = 'health'
        and btl.src_ingest_date = :partition_date
    """

    with mysql.begin() as con:
        result = mysql.execute(con=con, sql=sql, params={"partition_date": context.partition_key})
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}


@dg.asset
def silver_telemetry_dim(mysql: MySQLResource):
    TELEMETRY_DIMENSIONS = [
        {
            "canonical_name": "temperature",
            "display_name": "Temperature",
            "description": "Temperature in Celsius degrees",
            "value_type": "numeric",
            "units": "C",
            "api_endpoint": "sensor",
        },
        {
            "canonical_name": "humidity",
            "display_name": "Humidity",
            "description": "Air humidity in %",
            "value_type": "numeric",
            "units": "%",
            "api_endpoint": "sensor",
        },
        {
            "canonical_name": "pressure",
            "display_name": "Pressure",
            "description": "Pressure in hekto Pascal",
            "value_type": "numeric",
            "units": "hPa",
            "api_endpoint": "sensor",
        },
        {
            "canonical_name": "ipv4",
            "display_name": "IPv4 Address",
            "description": "Local IPv4 address of the device",
            "value_type": "text",
            "units": None,
            "api_endpoint": "health",
        },
        {
            "canonical_name": "rssi",
            "display_name": "RSSI",
            "description": "WiFi signal strength",
            "value_type": "numeric",
            "units": "dBm",
            "api_endpoint": "health",
        },
        {
            "canonical_name": "ssid",
            "display_name": "SSID",
            "description": "Connected WiFi name",
            "value_type": "text",
            "units": None,
            "api_endpoint": "health",
        },
        {
            "canonical_name": "last_restart_reason",
            "display_name": "Last restart reason",
            "description": "The reason device restarted last time",
            "value_type": "text",
            "units": None,
            "api_endpoint": "health",
        },
        {
            "canonical_name": "firmware_version",
            "display_name": "Firmware version",
            "description": "Current version of firmware running",
            "value_type": "text",
            "units": None,
            "api_endpoint": "health",
        },
        {
            "canonical_name": "is_alive",
            "display_name": "Is alive",
            "description": "Heartbeat signal, 1 when the device reported it is alive",
            "value_type": "numeric",
            "units": None,
            "api_endpoint": "is_alive",
        },
    ]

    create_sql = """
    CREATE TABLE IF NOT EXISTS silver_telemetry_dim (
        id smallint unsigned NOT NULL AUTO_INCREMENT,
        canonical_name varchar(32) NOT NULL,
        display_name varchar(32) DEFAULT NULL,
        description varchar(100) DEFAULT NULL,
        value_type varchar(16) DEFAULT 'text',
        units varchar(16) DEFAULT NULL,
        created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
        last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
        api_endpoint varchar(32) NOT NULL,
        is_active tinyint(1) NOT NULL DEFAULT 1,
        PRIMARY KEY (id),
        UNIQUE KEY silver_telemetry_dim_unique (canonical_name)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    insert_sql = """
    INSERT INTO silver_telemetry_dim (
        canonical_name,
        display_name,
        description,
        value_type,
        units,
        api_endpoint
    )
    VALUES (
        :canonical_name,
        :display_name,
        :description,
        :value_type,
        :units,
        :api_endpoint
    )
    ON DUPLICATE KEY UPDATE
        display_name = VALUES(display_name),
        description = VALUES(description),
        value_type = VALUES(value_type),
        units = VALUES(units),
        api_endpoint = VALUES(api_endpoint),
        last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as conn:
        conn.execute(text(create_sql))

        for metric in TELEMETRY_DIMENSIONS:
            conn.execute(text(insert_sql), metric)

        conn.commit()

@dg.asset(
    deps=["bronze_telemetry_landing", "silver_telemetry_dim", "silver_devices_dim"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def silver_telemetry_fact(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
            and btl.src_ingest_date = :partition_date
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
    insert_is_alive = """
        insert ignore into silver_telemetry_fact (
            device_id,
            metric_id,
            src_timestamp,
            value_num,
            value_text
        )
        select
            d.id as `device_id`,
            m.id as `metric_id`,
            btl.src_ingest_timestamp as `src_timestamp`,
            IF(btl.`data`->>'$.is_alive' = 'true', 1, 0) as value_num,
            btl.`data`->>'$.is_alive' as value_text
        from bronze_telemetry_landing btl
        inner join silver_telemetry_dim m
        on m.canonical_name = 'is_alive'
        and btl.api_endpoint = m.api_endpoint
        inner join silver_devices_dim d
        on UNHEX(REPLACE(btl.device_mac, ':', '')) = d.mac
        where btl.api_endpoint = 'is_alive'
        and btl.src_ingest_date = :partition_date;
    """

    rowcount = 0
    with mysql.begin() as con:
        for key, sql in {"health": insert_health, "sensors": insert_sensors_values, "is_alive": insert_is_alive}.items():
            result = mysql.execute(con=con, sql=sql, params={"partition_date": context.partition_key})
            context.log.info(f"Updated {result.rowcount} rows for values of type '{key}'")
            rowcount += result.rowcount
    return {"updated_rows": rowcount}
