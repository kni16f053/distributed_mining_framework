"""Generic Kafka producer: sliding window, buffered JSONL writes, manual commits."""
"""Универсальный производитель Kafka: скользящее окно, буферизованная запись в формате JSONL, ручная фиксация."""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from confluent_kafka import Consumer as KafkaConsumer, KafkaError, Producer as KafkaProducer

from producer.init_modules.backup import _atomic_write_json, ParserBackup
from producer.init_modules.result_store import JsonLinesResultStore

logger = logging.getLogger(__name__)


def _pending_request_key(item: Any, request_id: str) -> str:
    return f"({repr(item)}, {request_id})"


class Producer:
    def __init__(
        self,
        items_file_path: str,
        backup_file_path: str,
        kafka_brokers: str,
        request_topic: str,
        response_topic: str,
        results_file_path: Optional[str] = None,
        done_file_path: Optional[str] = None,
        *,
        window_size: int = 100,
        results_buffer_size: int = 10,
        response_group_id: str = "producer-response-consumer",
        kafka_drain_timeout_ms: int = 50,
    ):
        self.items_file_path = Path(items_file_path)
        self.window_size = window_size
        # Cap buffer to window; backup value takes precedence (set later in _recover_state)
        self._results_buffer_size = min(results_buffer_size, window_size)
        self._kafka_drain_timeout_ms = kafka_drain_timeout_ms
        self.input_file_checksum = self._compute_input_checksum(self.items_file_path)
        self._discard_loaded_backup = False

        self.all_items = self._load_items(self.items_file_path)
        self.read_pointer = 0
        self.total_items = len(self.all_items)

        self._snapshot: Dict[str, Any] = {
            "input_file": str(self.items_file_path),
            "input_checksum": self.input_file_checksum,
            "read_pointer": 0,
            "window_size": window_size,
            "buffer_size": self._results_buffer_size,
            "pending_requests": {},
        }

        # Load backup (calls backup_restore, may set _discard_loaded_backup)
        self.backup = ParserBackup(backup_file_path, self.backup_collect, self.backup_restore)

        # Init results store
        self.results_store: Optional[JsonLinesResultStore] = (
            JsonLinesResultStore(results_file_path) if results_file_path else None
        )

        # On fresh start or checksum mismatch: clear stale results.json
        if self._discard_loaded_backup:
            self._clear_backup_marker()
            if self.results_store is not None:
                self.results_store.clear()
                logger.info("results.json cleared (fresh start or checksum mismatch)")

        self.done_file_path = Path(done_file_path) if done_file_path else None
        self.started_at = datetime.now(timezone.utc)
        self._clear_done_marker()

        self.request_topic = request_topic
        self.response_topic = response_topic

        self.producer = KafkaProducer({
            "bootstrap.servers": kafka_brokers,
            "acks": "all",
            "enable.idempotence": True,
        })

        self.response_consumer = KafkaConsumer({
            "bootstrap.servers": kafka_brokers,
            "group.id": response_group_id,
            # On first run (no committed offset) replay from beginning;
            # stale responses are filtered by request_id matching.
            "auto.offset.reset": "earliest",
            # Manual commit: offset is committed only AFTER backup.json is saved.
            "enable.auto.commit": False,
        })
        self.response_consumer.subscribe([response_topic])

        # In-memory response buffer: (item_key, response_value, kafka_msg, pending_dict_key)
        self._buffer: List[Tuple[str, Any, Any, str]] = []

        self._recover_state()
        logger.info(
            "Producer initialized: window=%s buffer=%s items=%s",
            self.window_size, self._results_buffer_size, self.total_items,
        )

    # -------------------------------------------------------------------------
    # Lifecycle helpers (Помощники по жизненному циклу)
    # -------------------------------------------------------------------------

    def _clear_done_marker(self) -> None:
        if self.done_file_path is None:
            return
        self.done_file_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.done_file_path.unlink()
        except FileNotFoundError:
            pass

    def _clear_backup_marker(self) -> None:
        try:
            self.backup.backup_path.unlink()
        except FileNotFoundError:
            pass

    # -------------------------------------------------------------------------
    # Input loading and checksum (Загрузка входных данных и контрольная сумма)
    # -------------------------------------------------------------------------

    @staticmethod
    def _load_items(path: Path) -> List[Any]:
        if path.suffix.lower() != ".json":
            raise ValueError(f"INPUT_FILE must be a .json file with a top-level list, got: {path}")
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise ValueError("INPUT_FILE JSON must be a top-level list of items")
        return raw

    @staticmethod
    def _compute_input_checksum(path: Path) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    # -------------------------------------------------------------------------
    # Backup collect / restore (Восстановление из бэкапа)
    # -------------------------------------------------------------------------

    def backup_collect(self) -> Dict[str, Any]:
        return copy.deepcopy(self._snapshot)

    def backup_restore(self, data: Dict[str, Any]) -> None:
        if not data:
            # No existing backup → fresh start; results.json will be cleared after init
            self._discard_loaded_backup = True
            self._snapshot = self._empty_snapshot()
            return
        backup_checksum = data.get("input_checksum")
        if backup_checksum != self.input_file_checksum:
            logger.warning(
                "Backup ignored: input checksum mismatch for %s "
                "(backup=%s current=%s). Starting from beginning.",
                self.items_file_path, backup_checksum, self.input_file_checksum,
            )
            self._discard_loaded_backup = True
            self._snapshot = self._empty_snapshot()
            return
        self._snapshot = {
            "input_file": str(self.items_file_path),
            "input_checksum": self.input_file_checksum,
            "read_pointer": int(data.get("read_pointer", 0)),
            "window_size": int(data.get("window_size", self.window_size)),
            # Backup value takes precedence (same rule as window_size)
            "buffer_size": int(data.get("buffer_size", self._results_buffer_size)),
            "pending_requests": dict(data.get("pending_requests") or {}),
        }

    def _empty_snapshot(self) -> Dict[str, Any]:
        return {
            "input_file": str(self.items_file_path),
            "input_checksum": self.input_file_checksum,
            "read_pointer": 0,
            "window_size": self.window_size,
            "buffer_size": self._results_buffer_size,
            "pending_requests": {},
        }

    def _recover_state(self) -> None:
        """Apply snapshot values to runtime fields. Backup takes precedence over .env."""
        self.read_pointer = int(self._snapshot.get("read_pointer", 0))
        self.window_size = int(self._snapshot.get("window_size", self.window_size))
        self._results_buffer_size = int(self._snapshot.get("buffer_size", self._results_buffer_size))
        pending = self._snapshot.get("pending_requests") or {}
        # Build O(1) request_id → pending_dict_key index from loaded snapshot.
        # This is a runtime-only structure; it is NOT persisted in backup.json.
        self._rid_to_pkey: Dict[str, str] = {
            v["request_id"]: k for k, v in pending.items()
        }
        if self.read_pointer > 0 or pending:
            logger.info(
                "Restore: read_pointer=%s pending=%s window_size=%s buffer_size=%s",
                self.read_pointer, len(pending), self.window_size, self._results_buffer_size,
            )

    # -------------------------------------------------------------------------
    # Item key (Ключ к элементу)
    # -------------------------------------------------------------------------

    @staticmethod
    def _item_key(item: Any) -> str:
        try:
            return json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        except Exception:
            return repr(item)

    # -------------------------------------------------------------------------
    # Window management (менеджер скользящего окна)
    # -------------------------------------------------------------------------

    def _enqueue_item(self, item: Any, *, resumed: bool = False) -> None:
        """Add one item to the pending window and produce its Kafka request."""
        request_id = str(uuid.uuid4())
        pkey = _pending_request_key(item, request_id)
        self._snapshot["pending_requests"][pkey] = {
            "item": item,
            "item_key": self._item_key(item),
            "request_id": request_id,
            "timestamp_sent": int(datetime.now().timestamp()),
        }
        self._rid_to_pkey[request_id] = pkey
        msg_body: Dict[str, Any] = {
            "request_id": request_id,
            "item": item,
            "timestamp": int(datetime.now().timestamp()),
        }
        if resumed:
            msg_body["resumed"] = True
        self.producer.produce(
            self.request_topic,
            key=request_id.encode("utf-8"),
            value=json.dumps(msg_body, ensure_ascii=False).encode("utf-8"),
        )

    def _fill_window(self) -> None:
        """Fill the sliding window to capacity on a fresh start."""
        initial = min(self.window_size, self.total_items - self.read_pointer)
        for _ in range(initial):
            self._enqueue_item(self.all_items[self.read_pointer])
            self.read_pointer += 1
        self._snapshot["read_pointer"] = self.read_pointer
        self.producer.flush(30)
        self.backup.persist()
        logger.info("Window filled: %s items in flight", initial)

    def _find_in_pending(self, request_id: str) -> Tuple[Optional[str], Optional[Dict]]:
        pkey = self._rid_to_pkey.get(request_id)
        if pkey is None:
            return None, None
        return pkey, self._snapshot["pending_requests"].get(pkey)

    def _flush_buffer(self) -> None:
        """
        Atomic flush sequence (called when buffer reaches buffer_size or on poll timeout):

        1. Append buffer entries to results.json (JSONL + fsync)
        2. Update window: remove completed items, insert next pending items
        3. Send new pending items to Kafka (idempotent producer)
        4. Save backup.json
        5. Commit Kafka response offsets
        """
        if not self._buffer:
            return

        # 1. Append to results.json
        if self.results_store is not None:
            entries: List[Tuple[str, Any]] = [(ik, v) for ik, v, _m, _pk in self._buffer]
            self.results_store.append_lines(entries)

        # 2 + 3. Update window and collect new items to send
        new_send: List[Tuple[Any, str]] = []
        for _ik, _v, _msg, matched_key in self._buffer:
            old_rid = self._snapshot["pending_requests"][matched_key]["request_id"]
            del self._snapshot["pending_requests"][matched_key]
            self._rid_to_pkey.pop(old_rid, None)
            if self.read_pointer < self.total_items:
                next_item = self.all_items[self.read_pointer]
                next_rid = str(uuid.uuid4())
                next_pkey = _pending_request_key(next_item, next_rid)
                self._snapshot["pending_requests"][next_pkey] = {
                    "item": next_item,
                    "item_key": self._item_key(next_item),
                    "request_id": next_rid,
                    "timestamp_sent": int(datetime.now().timestamp()),
                }
                self._rid_to_pkey[next_rid] = next_pkey
                self.read_pointer += 1
                new_send.append((next_item, next_rid))
        self._snapshot["read_pointer"] = self.read_pointer

        for item, rid in new_send:
            self.producer.produce(
                self.request_topic,
                key=rid.encode("utf-8"),
                value=json.dumps(
                    {"request_id": rid, "item": item, "timestamp": int(datetime.now().timestamp())},
                    ensure_ascii=False,
                ).encode("utf-8"),
            )
        if new_send:
            self.producer.flush(30)

        # 4. Save backup
        self.backup.persist()

        # 5. Commit Kafka response offsets (AFTER backup saved)
        for _ik, _v, kafka_msg, _pk in self._buffer:
            try:
                self.response_consumer.commit(message=kafka_msg, asynchronous=False)
            except Exception as e:
                logger.warning("Offset commit failed: %s", e)

        n = len(self._buffer)
        self._buffer.clear()
        logger.debug(
            "Flushed %s items | read_pointer=%s pending=%s",
            n, self.read_pointer, len(self._snapshot["pending_requests"]),
        )

    # -------------------------------------------------------------------------
    # Recovery (Восстановление)
    # -------------------------------------------------------------------------

    def _drain_kafka(self) -> int:
        """
        Commit all Kafka response messages that arrive within the drain timeout.
        Used during recovery to advance the committed offset past messages that
        were written to results.json in the last flush but not yet committed.
        """
        drained = 0
        timeout_s = self._kafka_drain_timeout_ms / 1000.0
        while True:
            msg = self.response_consumer.poll(timeout_s)
            if msg is None:
                break
            if msg.error():
                continue
            try:
                self.response_consumer.commit(message=msg, asynchronous=False)
                drained += 1
            except Exception as e:
                logger.warning("Drain commit failed: %s", e)
        return drained

    def _do_recovery(self) -> None:
        """
        Recovery sequence after crash:

        1. Read last buffer_size keys from results.json
        2. Reconcile pending window: remove items already in results
        3. Drain Kafka: commit offsets for those reconciled messages
        4. Refill window for reconciled slots
        5. Send all pending to Kafka (idempotent)
        6. Save backup
        """
        pending = self._snapshot["pending_requests"]
        logger.info(
            "Recovery: read_pointer=%s pending=%s window_size=%s buffer_size=%s",
            self.read_pointer, len(pending), self.window_size, self._results_buffer_size,
        )

        # 1. Read last buffer_size keys from results.json
        already_done: Set[str] = set()
        if self.results_store is not None:
            already_done = self.results_store.read_last_n_keys(self._results_buffer_size)
        logger.info(
            "Recovery: found %s keys in last %s lines of results.json",
            len(already_done), self._results_buffer_size,
        )

        # 2. Reconcile
        keys_to_remove = [k for k, v in pending.items() if v.get("item_key") in already_done]
        reconciled_count = len(keys_to_remove)
        for k in keys_to_remove:
            self._rid_to_pkey.pop(pending[k]["request_id"], None)
            del pending[k]
        if reconciled_count:
            logger.info("Recovery: reconciled %s items already saved in results.json", reconciled_count)

        # 3. Drain Kafka: commit uncommitted offsets for reconciled messages
        drained = self._drain_kafka()
        if drained:
            logger.info("Recovery: drained and committed %s Kafka messages", drained)

        # 4. Refill window for reconciled slots
        new_request_ids: Set[str] = set()
        for _ in range(reconciled_count):
            if self.read_pointer >= self.total_items:
                break
            next_item = self.all_items[self.read_pointer]
            next_rid = str(uuid.uuid4())
            next_pkey = _pending_request_key(next_item, next_rid)
            pending[next_pkey] = {
                "item": next_item,
                "item_key": self._item_key(next_item),
                "request_id": next_rid,
                "timestamp_sent": int(datetime.now().timestamp()),
            }
            self._rid_to_pkey[next_rid] = next_pkey
            self.read_pointer += 1
            new_request_ids.add(next_rid)
        self._snapshot["read_pointer"] = self.read_pointer

        # 5. Send ALL pending to Kafka (carried-over re-sent, refilled sent fresh)
        for v in pending.values():
            is_new = v["request_id"] in new_request_ids
            msg_body: Dict[str, Any] = {
                "request_id": v["request_id"],
                "item": v["item"],
                "timestamp": int(datetime.now().timestamp()),
            }
            if not is_new:
                msg_body["resumed"] = True
            self.producer.produce(
                self.request_topic,
                key=v["request_id"].encode("utf-8"),
                value=json.dumps(msg_body, ensure_ascii=False).encode("utf-8"),
            )
        if pending:
            self.producer.flush(30)

        # 6. Save backup with reconciled + refilled state
        self.backup.persist()
        logger.info(
            "Recovery complete: read_pointer=%s pending=%s",
            self.read_pointer, len(pending),
        )

    # -------------------------------------------------------------------------
    # Completion check (Проверка выполнения работы)
    # -------------------------------------------------------------------------

    def _is_done(self) -> bool:
        return (
            self.read_pointer >= self.total_items
            and not self._snapshot["pending_requests"]
            and not self._buffer
        )

    # -------------------------------------------------------------------------
    # Main run loop (Цикл основного запуска)
    # -------------------------------------------------------------------------

    def run(self) -> None:
        logger.info("Run: read_pointer=%s total_items=%s", self.read_pointer, self.total_items)
        try:
            pending = self._snapshot.get("pending_requests") or {}
            if pending:
                self._do_recovery()
            else:
                self._fill_window()

            while not self._is_done():
                msg = self.response_consumer.poll(1.0)
                # Trigger Kafka producer delivery callbacks
                self.producer.poll(0)

                if msg is None:
                    # Poll timeout: flush any partial buffer accumulated so far.
                    # This handles the draining phase (last partial batch) and
                    # also prevents indefinite wait on slow response streams.
                    if self._buffer:
                        self._flush_buffer()
                    continue

                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Poll error: %s", msg.error())
                    continue

                try:
                    response = json.loads(msg.value().decode("utf-8"))
                except Exception as e:
                    logger.error("Failed to decode response: %s", e)
                    continue

                request_id = response.get("request_id")
                if not request_id:
                    continue

                matched_key, matched_entry = self._find_in_pending(request_id)
                if matched_key is None:
                    # Stale / duplicate response — skip.
                    # Its offset is committed implicitly with the next flush.
                    continue

                persisted = dict(response)
                persisted.pop("request_id", None)
                self._buffer.append((matched_entry["item_key"], persisted, msg, matched_key))

                if len(self._buffer) >= self._results_buffer_size:
                    self._flush_buffer()

            # Write completion marker
            if self.done_file_path is not None:
                payload = {
                    "done": True,
                    "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
                    "started_at": self.started_at.isoformat(timespec="seconds").replace("+00:00", "Z"),
                    "read_pointer": self.read_pointer,
                    "total_items": self.total_items,
                    "processed_count": self.total_items,
                    "pending_requests": 0,
                }
                _atomic_write_json(self.done_file_path, payload)
                logger.info("Job completed. Done marker written to %s", self.done_file_path)
            self._clear_backup_marker()

        finally:
            # Best-effort final flush of any remaining buffer
            if self._buffer:
                try:
                    self._flush_buffer()
                except Exception as e:
                    logger.error("Final buffer flush failed: %s", e)
            self.close()

    def close(self) -> None:
        try:
            self.producer.flush(30)
        finally:
            try:
                self.response_consumer.close()
            except Exception:
                pass
