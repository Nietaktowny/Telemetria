from typing import Any

import dagster as dg

from resources import MySQLResource
from partitions import daily_including_today

# Nominal time between two is_alive signals sent by a device (simulator default: 11 loops * 60 s).
HEARTBEAT_INTERVAL_SECONDS = 660
# Device is considered online when its last is_alive signal is not older than two intervals.
ONLINE_THRESHOLD_SECONDS = HEARTBEAT_INTERVAL_SECONDS * 2
# How far back to look for the latest values of a device in gold_devices_current_dim.
CURRENT_LOOKBACK_DAYS = 7


@dg.asset(
    deps=["silver_telemetry_fact", "silver_telemetry_dim"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def gold_sensor_hourly_fact(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
    create_sql = """
        CREATE TABLE IF NOT EXISTS gold_sensor_hourly_fact (
            device_id int unsigned NOT NULL,
            metric_id smallint unsigned NOT NULL,
            hour_start datetime NOT NULL,
            avg_value decimal(16,4) DEFAULT NULL,
            min_value decimal(16,4) DEFAULT NULL,
            max_value decimal(16,4) DEFAULT NULL,
            sample_count int unsigned NOT NULL,
            last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (device_id, metric_id, hour_start),
            KEY gold_sensor_hourly_fact_metric_hour (metric_id, hour_start)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    sql = """
        INSERT INTO gold_sensor_hourly_fact
        (
            device_id,
            metric_id,
            hour_start,
            avg_value,
            min_value,
            max_value,
            sample_count
        ) SELECT
            f.device_id,
            f.metric_id,
            DATE_FORMAT(f.src_timestamp, '%Y-%m-%d %H:00:00') as hour_start,
            AVG(f.value_num),
            MIN(f.value_num),
            MAX(f.value_num),
            COUNT(*)
        from silver_telemetry_fact f
        inner join silver_telemetry_dim m
        on f.metric_id = m.id
        where m.api_endpoint = 'sensor'
        and m.value_type = 'numeric'
        and f.is_deleted = 0
        and f.src_timestamp >= :partition_date
        and f.src_timestamp < DATE_ADD(:partition_date, INTERVAL 1 DAY)
        group by f.device_id, f.metric_id, hour_start
        ON DUPLICATE KEY UPDATE
            avg_value = VALUES(avg_value),
            min_value = VALUES(min_value),
            max_value = VALUES(max_value),
            sample_count = VALUES(sample_count),
            last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as con:
        mysql.execute(con=con, sql=create_sql)
        result = mysql.execute(con=con, sql=sql, params={"partition_date": context.partition_key})
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}


@dg.asset(
    deps=["silver_telemetry_fact", "silver_telemetry_dim", "silver_devices_dim"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def gold_sensor_daily_model_fact(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
    create_sql = """
        CREATE TABLE IF NOT EXISTS gold_sensor_daily_model_fact (
            fact_date date NOT NULL,
            model varchar(32) NOT NULL,
            metric_id smallint unsigned NOT NULL,
            avg_value decimal(16,4) DEFAULT NULL,
            min_value decimal(16,4) DEFAULT NULL,
            max_value decimal(16,4) DEFAULT NULL,
            device_count int unsigned NOT NULL,
            sample_count int unsigned NOT NULL,
            last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (fact_date, model, metric_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    sql = """
        INSERT INTO gold_sensor_daily_model_fact
        (
            fact_date,
            model,
            metric_id,
            avg_value,
            min_value,
            max_value,
            device_count,
            sample_count
        ) SELECT
            :partition_date as fact_date,
            d.model,
            f.metric_id,
            AVG(f.value_num),
            MIN(f.value_num),
            MAX(f.value_num),
            COUNT(DISTINCT f.device_id),
            COUNT(*)
        from silver_telemetry_fact f
        inner join silver_telemetry_dim m
        on f.metric_id = m.id
        inner join silver_devices_dim d
        on f.device_id = d.id
        where m.api_endpoint = 'sensor'
        and m.value_type = 'numeric'
        and f.is_deleted = 0
        and f.src_timestamp >= :partition_date
        and f.src_timestamp < DATE_ADD(:partition_date, INTERVAL 1 DAY)
        group by d.model, f.metric_id
        ON DUPLICATE KEY UPDATE
            avg_value = VALUES(avg_value),
            min_value = VALUES(min_value),
            max_value = VALUES(max_value),
            device_count = VALUES(device_count),
            sample_count = VALUES(sample_count),
            last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as con:
        mysql.execute(con=con, sql=create_sql)
        result = mysql.execute(con=con, sql=sql, params={"partition_date": context.partition_key})
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}


@dg.asset(
    deps=["silver_telemetry_fact", "silver_telemetry_dim"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def gold_device_availability_daily_fact(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
    create_sql = """
        CREATE TABLE IF NOT EXISTS gold_device_availability_daily_fact (
            device_id int unsigned NOT NULL,
            fact_date date NOT NULL,
            heartbeat_count int unsigned NOT NULL,
            first_seen timestamp NULL DEFAULT NULL,
            last_seen timestamp NULL DEFAULT NULL,
            max_gap_seconds int unsigned DEFAULT NULL,
            availability_pct decimal(5,2) NOT NULL,
            last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (device_id, fact_date),
            KEY gold_device_availability_daily_fact_date (fact_date)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    # Expected number of heartbeats is counted from the start of the day up to now (or the end of the day).
    sql = """
        INSERT INTO gold_device_availability_daily_fact
        (
            device_id,
            fact_date,
            heartbeat_count,
            first_seen,
            last_seen,
            max_gap_seconds,
            availability_pct
        ) with heartbeats as (
            select
                f.device_id,
                f.src_timestamp,
                TIMESTAMPDIFF(
                    SECOND,
                    LAG(f.src_timestamp) OVER (PARTITION BY f.device_id ORDER BY f.src_timestamp),
                    f.src_timestamp
                ) as gap_seconds
            from silver_telemetry_fact f
            inner join silver_telemetry_dim m
            on f.metric_id = m.id
            where m.canonical_name = 'is_alive'
            and f.is_deleted = 0
            and f.src_timestamp >= :partition_date
            and f.src_timestamp < DATE_ADD(:partition_date, INTERVAL 1 DAY)
        ) select
            device_id,
            :partition_date as fact_date,
            COUNT(*) as heartbeat_count,
            MIN(src_timestamp) as first_seen,
            MAX(src_timestamp) as last_seen,
            MAX(gap_seconds) as max_gap_seconds,
            LEAST(
                100,
                ROUND(
                    COUNT(*) * 100 / GREATEST(
                        1,
                        FLOOR(
                            TIMESTAMPDIFF(
                                SECOND,
                                :partition_date,
                                LEAST(NOW(), DATE_ADD(:partition_date, INTERVAL 1 DAY))
                            ) / :heartbeat_interval
                        )
                    ),
                    2
                )
            ) as availability_pct
        from heartbeats
        group by device_id
        ON DUPLICATE KEY UPDATE
            heartbeat_count = VALUES(heartbeat_count),
            first_seen = VALUES(first_seen),
            last_seen = VALUES(last_seen),
            max_gap_seconds = VALUES(max_gap_seconds),
            availability_pct = VALUES(availability_pct),
            last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as con:
        mysql.execute(con=con, sql=create_sql)
        result = mysql.execute(
            con=con,
            sql=sql,
            params={
                "partition_date": context.partition_key,
                "heartbeat_interval": HEARTBEAT_INTERVAL_SECONDS,
            },
        )
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}


@dg.asset(
    deps=["silver_telemetry_fact", "silver_telemetry_dim"],
    io_manager_key="json_io",
    partitions_def=daily_including_today
)
def gold_device_health_daily_fact(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
    create_sql = """
        CREATE TABLE IF NOT EXISTS gold_device_health_daily_fact (
            device_id int unsigned NOT NULL,
            fact_date date NOT NULL,
            health_report_count int unsigned NOT NULL,
            rssi_avg decimal(16,4) DEFAULT NULL,
            rssi_min decimal(16,4) DEFAULT NULL,
            rssi_max decimal(16,4) DEFAULT NULL,
            firmware_version varchar(100) DEFAULT NULL,
            ipv4 varchar(100) DEFAULT NULL,
            ssid varchar(100) DEFAULT NULL,
            last_restart_reason varchar(100) DEFAULT NULL,
            firmware_changed tinyint(1) NOT NULL DEFAULT 0,
            ipv4_changed tinyint(1) NOT NULL DEFAULT 0,
            ssid_changed tinyint(1) NOT NULL DEFAULT 0,
            last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (device_id, fact_date),
            KEY gold_device_health_daily_fact_date (fact_date)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    # Text columns hold the last value reported during the day, *_changed flags tell if it changed within the day.
    sql = """
        INSERT INTO gold_device_health_daily_fact
        (
            device_id,
            fact_date,
            health_report_count,
            rssi_avg,
            rssi_min,
            rssi_max,
            firmware_version,
            ipv4,
            ssid,
            last_restart_reason,
            firmware_changed,
            ipv4_changed,
            ssid_changed
        ) with health as (
            select
                f.device_id,
                m.canonical_name,
                f.value_num,
                f.value_text,
                ROW_NUMBER() OVER (
                    PARTITION BY f.device_id, f.metric_id
                    ORDER BY f.src_timestamp DESC
                ) as rn
            from silver_telemetry_fact f
            inner join silver_telemetry_dim m
            on f.metric_id = m.id
            where m.api_endpoint = 'health'
            and f.is_deleted = 0
            and f.src_timestamp >= :partition_date
            and f.src_timestamp < DATE_ADD(:partition_date, INTERVAL 1 DAY)
        ) select
            device_id,
            :partition_date as fact_date,
            COUNT(CASE WHEN canonical_name = 'rssi' THEN 1 END) as health_report_count,
            AVG(CASE WHEN canonical_name = 'rssi' THEN value_num END) as rssi_avg,
            MIN(CASE WHEN canonical_name = 'rssi' THEN value_num END) as rssi_min,
            MAX(CASE WHEN canonical_name = 'rssi' THEN value_num END) as rssi_max,
            MAX(CASE WHEN canonical_name = 'firmware_version' AND rn = 1 THEN value_text END) as firmware_version,
            MAX(CASE WHEN canonical_name = 'ipv4' AND rn = 1 THEN value_text END) as ipv4,
            MAX(CASE WHEN canonical_name = 'ssid' AND rn = 1 THEN value_text END) as ssid,
            MAX(CASE WHEN canonical_name = 'last_restart_reason' AND rn = 1 THEN value_text END) as last_restart_reason,
            COUNT(DISTINCT CASE WHEN canonical_name = 'firmware_version' THEN value_text END) > 1 as firmware_changed,
            COUNT(DISTINCT CASE WHEN canonical_name = 'ipv4' THEN value_text END) > 1 as ipv4_changed,
            COUNT(DISTINCT CASE WHEN canonical_name = 'ssid' THEN value_text END) > 1 as ssid_changed
        from health
        group by device_id
        ON DUPLICATE KEY UPDATE
            health_report_count = VALUES(health_report_count),
            rssi_avg = VALUES(rssi_avg),
            rssi_min = VALUES(rssi_min),
            rssi_max = VALUES(rssi_max),
            firmware_version = VALUES(firmware_version),
            ipv4 = VALUES(ipv4),
            ssid = VALUES(ssid),
            last_restart_reason = VALUES(last_restart_reason),
            firmware_changed = VALUES(firmware_changed),
            ipv4_changed = VALUES(ipv4_changed),
            ssid_changed = VALUES(ssid_changed),
            last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as con:
        mysql.execute(con=con, sql=create_sql)
        result = mysql.execute(con=con, sql=sql, params={"partition_date": context.partition_key})
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}


@dg.asset(
    deps=["silver_telemetry_fact", "silver_telemetry_dim", "silver_devices_dim"],
    io_manager_key="json_io"
)
def gold_devices_current_dim(context: dg.AssetExecutionContext, mysql: MySQLResource) -> dict[str, Any]:
    create_sql = """
        CREATE TABLE IF NOT EXISTS gold_devices_current_dim (
            device_id int unsigned NOT NULL,
            mac binary(6) NOT NULL,
            manufacturer varchar(32) NOT NULL,
            model varchar(32) NOT NULL,
            firmware_version varchar(100) DEFAULT NULL,
            ssid varchar(100) DEFAULT NULL,
            ipv4 varchar(100) DEFAULT NULL,
            rssi decimal(16,4) DEFAULT NULL,
            temperature decimal(16,4) DEFAULT NULL,
            humidity decimal(16,4) DEFAULT NULL,
            pressure decimal(16,4) DEFAULT NULL,
            last_seen timestamp NULL DEFAULT NULL,
            last_heartbeat timestamp NULL DEFAULT NULL,
            is_online tinyint(1) NOT NULL DEFAULT 0,
            last_update timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (device_id),
            UNIQUE KEY gold_devices_current_dim_mac (mac)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
    """

    # Latest values are searched only in the last CURRENT_LOOKBACK_DAYS days.
    # src_timestamp is cast to DATETIME, otherwise MySQL fills missing values with a zero date.
    sql = """
        INSERT INTO gold_devices_current_dim
        (
            device_id,
            mac,
            manufacturer,
            model,
            firmware_version,
            ssid,
            ipv4,
            rssi,
            temperature,
            humidity,
            pressure,
            last_seen,
            last_heartbeat,
            is_online
        ) with latest as (
            select
                f.device_id,
                m.canonical_name,
                CAST(f.src_timestamp AS DATETIME) as src_timestamp,
                f.value_num,
                f.value_text,
                ROW_NUMBER() OVER (
                    PARTITION BY f.device_id, f.metric_id
                    ORDER BY f.src_timestamp DESC
                ) as rn
            from silver_telemetry_fact f
            inner join silver_telemetry_dim m
            on f.metric_id = m.id
            where f.is_deleted = 0
            and f.src_timestamp >= DATE_SUB(NOW(), INTERVAL :lookback_days DAY)
        ), pivoted as (
            select
                device_id,
                MAX(CASE WHEN canonical_name = 'firmware_version' THEN value_text END) as firmware_version,
                MAX(CASE WHEN canonical_name = 'ssid' THEN value_text END) as ssid,
                MAX(CASE WHEN canonical_name = 'ipv4' THEN value_text END) as ipv4,
                MAX(CASE WHEN canonical_name = 'rssi' THEN value_num END) as rssi,
                MAX(CASE WHEN canonical_name = 'temperature' THEN value_num END) as temperature,
                MAX(CASE WHEN canonical_name = 'humidity' THEN value_num END) as humidity,
                MAX(CASE WHEN canonical_name = 'pressure' THEN value_num END) as pressure,
                MAX(src_timestamp) as last_seen,
                MAX(CASE WHEN canonical_name = 'is_alive' THEN src_timestamp END) as last_heartbeat
            from latest
            where rn = 1
            group by device_id
        ) select
            d.id,
            d.mac,
            d.manufacturer,
            d.model,
            p.firmware_version,
            p.ssid,
            p.ipv4,
            p.rssi,
            p.temperature,
            p.humidity,
            p.pressure,
            p.last_seen,
            p.last_heartbeat,
            COALESCE(p.last_heartbeat >= DATE_SUB(NOW(), INTERVAL :online_threshold SECOND), 0) as is_online
        from silver_devices_dim d
        left join pivoted p
        on d.id = p.device_id
        ON DUPLICATE KEY UPDATE
            manufacturer = VALUES(manufacturer),
            model = VALUES(model),
            firmware_version = VALUES(firmware_version),
            ssid = VALUES(ssid),
            ipv4 = VALUES(ipv4),
            rssi = VALUES(rssi),
            temperature = VALUES(temperature),
            humidity = VALUES(humidity),
            pressure = VALUES(pressure),
            last_seen = VALUES(last_seen),
            last_heartbeat = VALUES(last_heartbeat),
            is_online = VALUES(is_online),
            last_update = CURRENT_TIMESTAMP;
    """

    with mysql.begin() as con:
        mysql.execute(con=con, sql=create_sql)
        result = mysql.execute(
            con=con,
            sql=sql,
            params={
                "lookback_days": CURRENT_LOOKBACK_DAYS,
                "online_threshold": ONLINE_THRESHOLD_SECONDS,
            },
        )
        context.log.info(f"Updated {result.rowcount} rows")
    return {"updated_rows": result.rowcount}
