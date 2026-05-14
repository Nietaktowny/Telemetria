import datetime
import json
import os
import structlog
import threading
import time
from queue import Queue
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, URL
from sqlalchemy.exc import PendingRollbackError
from typing import Any

logger = structlog.get_logger(module="database")

class Database:
    def __init__(self) -> None:
        url = URL.create(
            "mysql+mysqlconnector",
            username=os.getenv("MYSQL_APP_USER", "root"),
            password=os.getenv("MYSQL_APP_PASSWORD"),
            host=os.getenv("MYSQL_HOST", "mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "telemetry"),
        )
        self.engine = create_engine(
            url,
            pool_pre_ping=True,
            pool_recycle=1800,
            pool_size=5,
            max_overflow=10,
            pool_timeout=30,
        )
        self.connection: Connection | None = None
        
        # Batch queue configuration
        self.batch_queue: Queue = Queue()
        self.batch_size = int(os.getenv("DB_BATCH_SIZE", "100"))
        self.flush_interval = float(os.getenv("DB_FLUSH_INTERVAL", "5.0"))  # seconds
        self.is_running = True
        self.flush_lock = threading.Lock()
        
        # Start background flush thread
        self.flush_thread = threading.Thread(target=self._flush_loop, daemon=True)
        self.flush_thread.start()
    
    def connect(self) -> Connection:
        try:
            if self.connection is None or self.connection.closed:
                self.connection = self.engine.connect()
        except PendingRollbackError:
            logger.warning("PendingRollbackError detected, closing and reconnecting")
            self.close()
            self.connection = self.engine.connect()
        return self.connection

    def get_connection(self) -> Connection:
        return self.connect()
    
    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def dispose(self) -> None:
        self.is_running = False
        self.flush_batch(force=True)  # Flush remaining items
        if self.flush_thread.is_alive():
            self.flush_thread.join(timeout=5)
        self.close()
        self.engine.dispose()
        
    def __enter__(self):
        self.connect()
        return self.connection
    
    def __exit__(self, exc_type, exc_value, traceback):
        self.dispose()
        
    def __str__(self) -> str:
        return f"Database(url={self.engine.url})"
    
    def __repr__(self) -> str:
        return self.__str__()

    def __del__(self):
        self.dispose()

    def _handle_rollback_error(self):
        """Recover from PendingRollbackError by resetting connection."""
        try:
            if self.connection is not None:
                self.connection.rollback()
        except Exception:
            pass
        self.close()
        return self.get_connection()

    def _flush_loop(self):
        """Background thread that periodically flushes the batch queue."""
        while self.is_running:
            time.sleep(self.flush_interval)
            if not self.batch_queue.empty():
                inserted = self.flush_batch()
                logger.debug("Flushed batch queue", inserted=inserted)

    def flush_batch(self, force: bool = False) -> int:
        """Flush accumulated batch to database. Returns number of records inserted."""
        with self.flush_lock:
            items = []
            while not self.batch_queue.empty() and (len(items) < self.batch_size or force):
                try:
                    items.append(self.batch_queue.get_nowait())
                except:
                    break
            
            if not items:
                return 0
            
            inserted = 0
            for item in items:
                try:
                    if item["type"] == "telemetry":
                        inserted += self._execute_telemetry_insert(item)
                    elif item["type"] == "health":
                        inserted += self._execute_telemetry_insert(item)
                    elif item["type"] == "row":
                        inserted += self._execute_row_insert(item)
                except Exception as e:
                    logger.error(f"Error flushing batch item: {e}")
            
            logger.debug(f"Flushed {inserted} records from batch queue")
            return inserted

    def _execute_telemetry_insert(self, item: dict) -> int:
        """Execute a single telemetry insert."""
        try:
            connection = self.get_connection()
            
            result = connection.execute(
                text(
                    "INSERT INTO bronze_telemetry_landing (device_mac, src_ingest_timestamp, data, api_endpoint, api_version) "
                    "VALUES (:mac, :timestamp, :data, :api_endpoint, :api_version)"
                ),
                {
                    "mac": item["mac"],
                    "timestamp": item["timestamp"],
                    "data": item["data"],
                    "api_endpoint": item["api_endpoint"],
                    "api_version": item["api_version"],
                },
            )
            connection.commit()
            return result.rowcount
        except PendingRollbackError:
            logger.warning(f"PendingRollbackError in telemetry insert, retrying...")
            connection = self._handle_rollback_error()
            
            result = connection.execute(
                text(
                    "INSERT INTO bronze_telemetry_landing (device_mac, src_ingest_timestamp, data, api_endpoint, api_version) "
                    "VALUES (:mac, :timestamp, :data, :api_endpoint, :api_version)"
                ),
                {
                    "mac": item["mac"],
                    "timestamp": item["timestamp"],
                    "data": item["data"],
                    "api_endpoint": item["api_endpoint"],
                    "api_version": item["api_version"],
                },
            )
            connection.commit()
            return result.rowcount

    def _execute_row_insert(self, item: dict) -> int:
        """Execute a single row insert."""
        try:
            connection = self.get_connection()
            
            data = item["data"]
            named_params = {key: value for key, value in data.items()}
            columns = ", ".join(data.keys())
            placeholders = ", ".join([f":{key}" for key in data.keys()])
            
            result = connection.execute(
                text(f"INSERT INTO {item['table']} ({columns}) VALUES ({placeholders})"),
                named_params,
            )
            connection.commit()
            return result.rowcount
        except PendingRollbackError:
            logger.warning(f"PendingRollbackError in row insert, retrying...")
            connection = self._handle_rollback_error()
            
            data = item["data"]
            named_params = {key: value for key, value in data.items()}
            columns = ", ".join(data.keys())
            placeholders = ", ".join([f":{key}" for key in data.keys()])
            
            result = connection.execute(
                text(f"INSERT INTO {item['table']} ({columns}) VALUES ({placeholders})"),
                named_params,
            )
            connection.commit()
            return result.rowcount

    def queue_telemetry(self, mac: str, data: Any, timestamp: datetime, api_endpoint: str, api_version: str = "v1") -> None:
        """Queue telemetry data for batch insertion."""
        if isinstance(data, dict):
            data = json.dumps(data)
        
        self.batch_queue.put({
            "type": "telemetry",
            "mac": mac,
            "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
            "data": data,
            "api_endpoint": api_endpoint,
            "api_version": api_version,
        })
        
        # Flush if batch size reached
        if self.batch_queue.qsize() >= self.batch_size:
            self.flush_batch()

    def queue_row(self, table: str, data: dict) -> None:
        """Queue row data for batch insertion."""
        self.batch_queue.put({
            "type": "row",
            "table": table,
            "data": data,
        })
        
        # Flush if batch size reached
        if self.batch_queue.qsize() >= self.batch_size:
            self.flush_batch()

    def insert_telemetry(self, mac: str, data: Any, timestamp: datetime, api_endpoint: str, api_version: str = "v1") -> int:
        """Direct insert (blocking). Use queue_telemetry() for async batch inserts."""
        try:
            connection = self.get_connection()
            
            if isinstance(data, dict):
                data = json.dumps(data)
            
            result = connection.execute(
                text(
                    "INSERT INTO bronze_telemetry_landing (device_mac, src_ingest_timestamp, data, api_endpoint, api_version) "
                    "VALUES (:mac, :timestamp, :data, :api_endpoint, :api_version)"
                ),
                {
                    "mac": mac,
                    "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                    "data": data,
                    "api_endpoint": api_endpoint,
                    "api_version": api_version,
                },
            )
            connection.commit()
            return result.rowcount
        except PendingRollbackError:
            logger.warning(f"PendingRollbackError in insert_telemetry, retrying...")
            connection = self._handle_rollback_error()
            
            result = connection.execute(
                text(
                    "INSERT INTO bronze_telemetry_landing (device_mac, src_ingest_timestamp, data, api_endpoint, api_version) "
                    "VALUES (:mac, :timestamp, :data, :api_endpoint, :api_version)"
                ),
                {
                    "mac": mac,
                    "timestamp": timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                    "data": data,
                    "api_endpoint": api_endpoint,
                    "api_version": api_version,
                },
            )
            connection.commit()
            return result.rowcount