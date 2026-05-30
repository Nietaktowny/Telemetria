import dagster as dg
from sqlalchemy import text

@dg.asset(
    required_resource_keys={"mysql_engine"}
)
def bronze_telemetry_landing(context: dg.AssetExecutionContext) -> None:
    sql = """
    -- telemetria.bronze_telemetry_landing definition
    CREATE TABLE IF NOT EXISTS `bronze_telemetry_landing` (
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
    """
    
    with context.resources.mysql_engine.connect() as conn:
        result = conn.execute(text(sql))
    return None