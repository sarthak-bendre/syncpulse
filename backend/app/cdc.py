import asyncio
import logging
import os
import threading
from datetime import datetime, timezone

from pymysql.connections import Connection
from pymysql.err import MySQLError, OperationalError
from pymysqlreplication import BinLogStreamReader
from pymysqlreplication.event import HeartbeatLogEvent, QueryEvent, RotateEvent, XidEvent
from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent

from .store import SCHEMA, checkpoint, connect, db_settings, persist

logger = logging.getLogger("uvicorn.error")
OPERATIONS = {WriteRowsEvent: "INSERT", UpdateRowsEvent: "UPDATE", DeleteRowsEvent: "DELETE"}
MAX_TRANSACTION_ROWS = 20_000
EXPECTED_FIELDS = {"id", "customer_name", "product_name", "status", "updated_at"}


class StreamGap(Exception):
    pass


class ReplicationConnection(Connection):
    def _read_packet(self, *args, **kwargs):
        # The reader normally reconnects from its in-memory cursor. Reopen the
        # whole reader after a disconnect so partial transactions are discarded.
        try:
            return super()._read_packet(*args, **kwargs)
        except OperationalError as exc:
            if exc.args[0] in (2006, 2013):
                raise ConnectionError("Replication connection was interrupted") from exc
            raise


def normalize(event, log_file, server_uuid, log_pos):
    operation = OPERATIONS[type(event)]
    timestamp = datetime.fromtimestamp(event.timestamp, timezone.utc).replace(tzinfo=None)
    for index, row in enumerate(event.rows):
        if operation == "UPDATE":
            before, after = row["before_values"], row["after_values"]
        elif operation == "INSERT":
            before, after = None, row["values"]
        else:
            before, after = row["values"], None
        if any(set(image) != EXPECTED_FIELDS for image in (before, after) if image is not None):
            raise StreamGap("The orders schema changed. Review the schema before resuming capture.")
        keys = (after or before).keys()
        fields = [key for key in keys if (before or {}).get(key) != (after or {}).get(key)]
        event_id = f"{server_uuid}:{log_file}:{log_pos}:{index}"
        yield event_id, operation, (after or before)["id"], before, after, fields, timestamp


class CDC:
    def __init__(self, loop, hub):
        self.loop = loop
        self.hub = hub
        self.stop = threading.Event()
        self.status = {"state": "starting", "message": "Connecting to MySQL", "cursor": None}
        self.thread = threading.Thread(target=self.run, name="mysql-cdc", daemon=True)

    def run(self):
        while not self.stop.is_set():
            try:
                self.capture()
            except StreamGap as exc:
                logger.error("CDC paused: %s", exc)
                self.status = {**self.status, "state": "resync_required", "message": str(exc)}
                return
            except Exception as exc:
                if isinstance(exc, MySQLError) and exc.args and exc.args[0] == 1236:
                    self.status = {**self.status, "state": "resync_required", "message": "MySQL rejected the saved binlog position."}
                    return
                if not self.stop.is_set():
                    logger.exception("CDC disconnected; retrying from checkpoint")
                    self.status = {**self.status, "state": "reconnecting", "message": "Reconnecting to MySQL"}
                    self.stop.wait(2)

    def capture(self):
        saved = checkpoint()
        with connect(cdc=True) as db, db.cursor() as cur:
            cur.execute("SELECT @@server_uuid AS uuid")
            server_uuid = cur.fetchone()["uuid"]
            cur.execute("SHOW BINARY LOGS")
            files = [row["Log_name"] for row in cur.fetchall()]
        if saved and (saved["server_uuid"] != server_uuid or saved["log_file"] not in files):
            raise StreamGap("The source changed or the required binlog was purged.")
        if not saved and (not files or not files[0].endswith(".000001")):
            raise StreamGap("The initial binlog is unavailable. A consistent bootstrap is required.")
        log_file = saved["log_file"] if saved else files[0]
        log_pos = saved["log_pos"] if saved else 4
        stream = BinLogStreamReader(
            connection_settings=db_settings(cdc=True),
            server_id=int(os.getenv("CDC_SERVER_ID", "42")),
            blocking=True, resume_stream=True,
            only_events=[*OPERATIONS, XidEvent, RotateEvent, QueryEvent, HeartbeatLogEvent],
            only_schemas=[SCHEMA], only_tables=["orders"], log_file=log_file, log_pos=log_pos,
            slave_heartbeat=2, enable_logging=False, pymysql_wrapper=ReplicationConnection,
        )
        records = []
        try:
            for event in stream:
                if self.stop.is_set():
                    return
                self.status = {"state": "connected", "message": "Reading MySQL binary log",
                               "cursor": {"file": stream.log_file, "position": stream.log_pos}}
                if type(event) in OPERATIONS:
                    records.extend(normalize(event, stream.log_file, server_uuid, stream.log_pos))
                    if len(records) > MAX_TRANSACTION_ROWS:
                        raise StreamGap("A transaction exceeded the configured row limit.")
                elif isinstance(event, QueryEvent) and event.query.strip().upper() == "ROLLBACK":
                    records.clear()
                elif isinstance(event, XidEvent) and records:
                    self.commit(records, stream.log_file, stream.log_pos, server_uuid)
                    records.clear()
                elif isinstance(event, RotateEvent) and event.timestamp and not records:
                    self.commit([], stream.log_file, stream.log_pos, server_uuid)
            if not self.stop.is_set():
                raise ConnectionError("The binlog stream ended")
        finally:
            stream.close()

    def commit(self, records, log_file, log_pos, server_uuid):
        published = persist(records, log_file, log_pos, server_uuid)
        if published:
            async def dispatch():
                self.hub.publish(published)
            asyncio.run_coroutine_threadsafe(dispatch(), self.loop).result(timeout=8)
