from __future__ import annotations

import hashlib
import json
import math
import os
import re
import secrets
import sqlite3
import stat
import time
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


DISABLED_PENDING_BIND = "disabled_pending_bind"
CMS_BOUND_PENDING_ACTIVATION = "cms_bound_pending_activation"
ACTIVATION_FAILED = "activation_failed"
ACTIVATED = "activated"

# Compatibility aliases for callers developed against the first standalone
# store draft. Persisted rows always use the final values above.
PENDING_BINDING = DISABLED_PENDING_BIND
BOUND_PENDING_ACTIVATION = CMS_BOUND_PENDING_ACTIVATION
DISABLE_FAILED = ACTIVATION_FAILED
ACTIVE = ACTIVATED

GATE_STATES = frozenset(
    {
        DISABLED_PENDING_BIND,
        CMS_BOUND_PENDING_ACTIVATION,
        ACTIVATION_FAILED,
        ACTIVATED,
    }
)
GATE_CHANNELS = frozenset({"web", "tg"})
PENDING_STATES = frozenset(
    {
        DISABLED_PENDING_BIND,
        CMS_BOUND_PENDING_ACTIVATION,
        ACTIVATION_FAILED,
    }
)

_ALLOWED_TRANSITIONS = {
    DISABLED_PENDING_BIND: frozenset({CMS_BOUND_PENDING_ACTIVATION}),
    CMS_BOUND_PENDING_ACTIVATION: frozenset(
        {ACTIVATION_FAILED, ACTIVATED}
    ),
    ACTIVATION_FAILED: frozenset(
        {CMS_BOUND_PENDING_ACTIVATION, ACTIVATED}
    ),
    ACTIVATED: frozenset(),
}
_EMBY_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ERROR_CODE_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_NOTIFICATION_EVENT_RE = re.compile(r"^[a-z0-9][a-z0-9_]{0,63}$")
_SENSITIVE_POLICY_KEYS = frozenset(
    {
        "cookie",
        "cookies",
        "cookie_header",
        "cookie_value",
        "passwd",
        "password",
        "qr",
        "qr_code",
        "qr_context",
        "qrcode",
    }
)
_DUMMY_DIGEST = "0" * 64
_MAX_SQLITE_INTEGER = 2**63 - 1
_MIN_SQLITE_INTEGER = -(2**63)


class GateStoreError(RuntimeError):
    """Base class for safe persistent-gate failures."""


class GateValidationError(GateStoreError, ValueError):
    pass


class GateRecordExists(GateStoreError):
    pass


class GateRecordNotFound(GateStoreError):
    pass


class GateTransitionError(GateStoreError):
    pass


@dataclass(frozen=True, slots=True)
class GateRecord:
    emby_id: str
    username: str
    channel: str
    subject_id: str
    state: str
    original_policy: dict[str, Any] | None
    recovery_token_digest: str
    client_key: str
    resume_expires_at: float | None
    telegram_chat_id: int | None
    telegram_message_id: int | None
    created_at: float
    updated_at: float
    last_error: str | None
    version: int


class GateStore:
    """Durable state for accounts disabled pending verified 115 binding.

    Connections are short-lived so one store can safely be called by multiple
    threads and multiple store instances. SQLite WAL and ``BEGIN IMMEDIATE``
    serialize writes across processes. Only recovery-token digests are stored;
    Cookie, QR and password data have no columns and are rejected if embedded
    in an original-policy payload.
    """

    def __init__(
        self,
        db_path: str | os.PathLike[str],
        *,
        busy_timeout_ms: int = 5_000,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not isinstance(busy_timeout_ms, int) or isinstance(
            busy_timeout_ms, bool
        ):
            raise GateValidationError("busy_timeout_ms must be an integer")
        if busy_timeout_ms <= 0 or busy_timeout_ms > 120_000:
            raise GateValidationError(
                "busy_timeout_ms must be between 1 and 120000"
            )
        if not callable(clock):
            raise GateValidationError("clock must be callable")

        raw_path = os.fspath(db_path)
        if (
            not isinstance(raw_path, str)
            or not raw_path
            or raw_path == ":memory:"
            or raw_path.startswith("file:")
        ):
            raise GateValidationError(
                "db_path must be a persistent filesystem path"
            )
        requested_file = Path(raw_path).expanduser()
        if requested_file.is_symlink():
            raise GateValidationError("db_path must not be a symlink")
        db_file = requested_file.resolve()
        self.db_path = str(db_file)
        self.busy_timeout_ms = busy_timeout_ms
        self._clock = clock

        self._secure_storage()
        self._initialize()

    def _secure_storage(self) -> None:
        db_file = Path(self.db_path)
        parent = db_file.parent
        try:
            parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            parent.chmod(0o700)
            descriptor = os.open(
                self.db_path,
                os.O_CREAT | os.O_RDWR,
                0o600,
            )
            os.close(descriptor)
            db_file.chmod(0o600)
        except OSError as exc:
            raise GateStoreError(
                "gate database storage permissions could not be secured"
            ) from exc
        if (
            stat.S_IMODE(parent.stat().st_mode) != 0o700
            or stat.S_IMODE(db_file.stat().st_mode) != 0o600
        ):
            raise GateStoreError(
                "gate database storage permissions are unsafe"
            )

    @staticmethod
    def _validate_text(
        value: Any,
        field: str,
        *,
        maximum: int,
    ) -> str:
        if not isinstance(value, str):
            raise GateValidationError(f"{field} must be a string")
        if not value or value != value.strip() or len(value) > maximum:
            raise GateValidationError(f"{field} is invalid")
        if any(ord(character) < 32 or ord(character) == 127 for character in value):
            raise GateValidationError(f"{field} is invalid")
        return value

    @classmethod
    def _validate_emby_id(cls, emby_id: Any) -> str:
        if not isinstance(emby_id, str) or not _EMBY_ID_RE.fullmatch(emby_id):
            raise GateValidationError("emby_id is invalid")
        return emby_id

    @classmethod
    def _validate_username(cls, username: Any) -> str:
        return cls._validate_text(username, "username", maximum=256)

    @classmethod
    def _validate_channel(cls, channel: Any) -> str:
        if not isinstance(channel, str) or channel not in GATE_CHANNELS:
            raise GateValidationError("channel must be web or tg")
        return channel

    @classmethod
    def _validate_subject_id(cls, subject_id: Any) -> str:
        return cls._validate_text(subject_id, "subject_id", maximum=256)

    @classmethod
    def _validate_client_key(cls, client_key: Any) -> str:
        return cls._validate_text(client_key, "client_key", maximum=128)

    @staticmethod
    def _validate_state(state: Any) -> str:
        if not isinstance(state, str) or state not in GATE_STATES:
            raise GateValidationError("state is invalid")
        return state

    @staticmethod
    def _validate_recovery_token(token: Any) -> str:
        if (
            not isinstance(token, str)
            or not 32 <= len(token) <= 512
            or token != token.strip()
            or any(ord(character) < 33 or ord(character) == 127 for character in token)
        ):
            raise GateValidationError("recovery token is invalid")
        return token

    @staticmethod
    def _validate_card_id(
        value: Any,
        field: str,
        *,
        positive: bool,
    ) -> int | None:
        if value is None:
            return None
        if not isinstance(value, int) or isinstance(value, bool):
            raise GateValidationError(f"{field} must be an integer")
        if not _MIN_SQLITE_INTEGER <= value <= _MAX_SQLITE_INTEGER:
            raise GateValidationError(f"{field} is out of range")
        if (positive and value <= 0) or (not positive and value == 0):
            raise GateValidationError(f"{field} is invalid")
        return value

    @classmethod
    def _validate_chat_id(cls, value: Any) -> int | None:
        return cls._validate_card_id(
            value, "telegram_chat_id", positive=False
        )

    @classmethod
    def _validate_message_id(cls, value: Any) -> int | None:
        return cls._validate_card_id(
            value, "telegram_message_id", positive=True
        )

    @staticmethod
    def _validate_error_code(code: Any) -> str | None:
        if code is None:
            return None
        if not isinstance(code, str) or not _ERROR_CODE_RE.fullmatch(code):
            raise GateValidationError("last_error must be a safe error code")
        return code

    @staticmethod
    def _validate_resume_expiry(
        channel: str, value: Any
    ) -> float | None:
        if value is None:
            if channel == "web":
                raise GateValidationError(
                    "resume_expires_at is required for web records"
                )
            return None
        if channel != "web":
            raise GateValidationError(
                "resume_expires_at is only valid for web records"
            )
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or float(value) <= 0
        ):
            raise GateValidationError("resume_expires_at is invalid")
        return float(value)

    @classmethod
    def _reject_sensitive_policy_keys(cls, value: Any) -> None:
        if isinstance(value, Mapping):
            for key, child in value.items():
                if not isinstance(key, str):
                    raise GateValidationError(
                        "original_policy keys must be strings"
                    )
                normalized = key.strip().lower().replace("-", "_")
                if normalized in _SENSITIVE_POLICY_KEYS:
                    raise GateValidationError(
                        "original_policy contains sensitive data"
                    )
                cls._reject_sensitive_policy_keys(child)
        elif isinstance(value, (list, tuple)):
            for child in value:
                cls._reject_sensitive_policy_keys(child)

    @classmethod
    def _encode_policy(
        cls, policy: Mapping[str, Any] | None
    ) -> str | None:
        if policy is None:
            return None
        if not isinstance(policy, Mapping):
            raise GateValidationError("original_policy must be an object")
        cls._reject_sensitive_policy_keys(policy)
        try:
            encoded = json.dumps(
                dict(policy),
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                sort_keys=True,
            )
        except (TypeError, ValueError) as exc:
            raise GateValidationError(
                "original_policy must contain valid JSON values"
            ) from exc
        decoded = json.loads(encoded)
        if not isinstance(decoded, dict):
            raise GateValidationError("original_policy must be an object")
        return encoded

    @staticmethod
    def _digest(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    def _now(self) -> float:
        now = self._clock()
        if (
            isinstance(now, bool)
            or not isinstance(now, (int, float))
            or not math.isfinite(float(now))
        ):
            raise GateStoreError("clock returned an invalid timestamp")
        return float(now)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.db_path,
            timeout=self.busy_timeout_ms / 1_000,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._connection() as connection:
            journal_mode = connection.execute(
                "PRAGMA journal_mode=WAL"
            ).fetchone()[0]
            if str(journal_mode).lower() != "wal":
                raise GateStoreError("SQLite WAL mode is unavailable")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS gate_records (
                    emby_id TEXT PRIMARY KEY NOT NULL,
                    username TEXT NOT NULL,
                    channel TEXT NOT NULL
                        CHECK (channel IN ('web', 'tg')),
                    subject_id TEXT NOT NULL,
                    state TEXT NOT NULL
                        CHECK (
                            state IN (
                                'disabled_pending_bind',
                                'cms_bound_pending_activation',
                                'activation_failed',
                                'activated'
                            )
                        ),
                    original_policy_json TEXT,
                    recovery_token_digest TEXT NOT NULL UNIQUE
                        CHECK (length(recovery_token_digest) = 64),
                    client_key TEXT NOT NULL,
                    resume_expires_at REAL,
                    telegram_chat_id INTEGER,
                    telegram_message_id INTEGER,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    last_error TEXT,
                    version INTEGER NOT NULL DEFAULT 1
                        CHECK (version >= 1),
                    CHECK (
                        (
                            channel = 'web'
                            AND resume_expires_at IS NOT NULL
                        )
                        OR (
                            channel = 'tg'
                            AND resume_expires_at IS NULL
                        )
                    )
                );

                CREATE INDEX IF NOT EXISTS gate_records_tg_pending
                    ON gate_records (
                        channel,
                        subject_id,
                        state,
                        updated_at DESC
                    );

                CREATE INDEX IF NOT EXISTS gate_records_client_key
                    ON gate_records (client_key);

                CREATE TABLE IF NOT EXISTS gate_notification_state (
                    emby_id TEXT NOT NULL,
                    event TEXT NOT NULL,
                    last_attempt_at REAL,
                    sent_at REAL,
                    attempts INTEGER NOT NULL DEFAULT 0
                        CHECK (attempts >= 0),
                    PRIMARY KEY (emby_id, event),
                    FOREIGN KEY (emby_id)
                        REFERENCES gate_records (emby_id)
                        ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS gate_notification_state_due
                    ON gate_notification_state (event, sent_at, last_attempt_at);

                PRAGMA user_version=1;
                """
            )
        try:
            Path(self.db_path).chmod(0o600)
        except OSError as exc:
            raise GateStoreError(
                "gate database permissions could not be secured"
            ) from exc
        if stat.S_IMODE(Path(self.db_path).stat().st_mode) != 0o600:
            raise GateStoreError("gate database permissions are unsafe")

    @staticmethod
    def _record(row: sqlite3.Row | None) -> GateRecord | None:
        if row is None:
            return None
        raw_policy = row["original_policy_json"]
        policy = json.loads(raw_policy) if raw_policy is not None else None
        if policy is not None and not isinstance(policy, dict):
            raise GateStoreError("stored original_policy is invalid")
        return GateRecord(
            emby_id=row["emby_id"],
            username=row["username"],
            channel=row["channel"],
            subject_id=row["subject_id"],
            state=row["state"],
            original_policy=policy,
            recovery_token_digest=row["recovery_token_digest"],
            client_key=row["client_key"],
            resume_expires_at=(
                float(row["resume_expires_at"])
                if row["resume_expires_at"] is not None
                else None
            ),
            telegram_chat_id=row["telegram_chat_id"],
            telegram_message_id=row["telegram_message_id"],
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            last_error=row["last_error"],
            version=int(row["version"]),
        )

    @staticmethod
    def _select_by_emby(
        connection: sqlite3.Connection, emby_id: str
    ) -> sqlite3.Row | None:
        return connection.execute(
            "SELECT * FROM gate_records WHERE emby_id = ?",
            (emby_id,),
        ).fetchone()

    def create_pending(
        self,
        emby_id: str,
        username: str,
        channel: str,
        subject_id: str,
        recovery_token: str,
        client_key: str,
        *,
        original_policy: Mapping[str, Any] | None = None,
        resume_expires_at: float | None = None,
        telegram_chat_id: int | None = None,
        telegram_message_id: int | None = None,
    ) -> GateRecord:
        if channel == "web" and resume_expires_at is None:
            resume_expires_at = self._now() + 600
        values = self._pending_values(
            emby_id,
            username,
            channel,
            subject_id,
            recovery_token,
            client_key,
            original_policy,
            resume_expires_at,
            telegram_chat_id,
            telegram_message_id,
        )
        now = self._now()
        if (
            values["resume_expires_at"] is not None
            and values["resume_expires_at"] <= now
        ):
            raise GateValidationError(
                "resume_expires_at must be in the future"
            )
        try:
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute(
                    """
                    INSERT INTO gate_records (
                        emby_id,
                        username,
                        channel,
                        subject_id,
                        state,
                        original_policy_json,
                        recovery_token_digest,
                        client_key,
                        resume_expires_at,
                        telegram_chat_id,
                        telegram_message_id,
                        created_at,
                        updated_at,
                        last_error,
                        version
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 1)
                    """,
                    (
                        values["emby_id"],
                        values["username"],
                        values["channel"],
                        values["subject_id"],
                        PENDING_BINDING,
                        values["original_policy_json"],
                        values["recovery_token_digest"],
                        values["client_key"],
                        values["resume_expires_at"],
                        values["telegram_chat_id"],
                        values["telegram_message_id"],
                        now,
                        now,
                    ),
                )
                row = self._select_by_emby(
                    connection, values["emby_id"]
                )
                connection.commit()
        except sqlite3.IntegrityError as exc:
            raise GateRecordExists("gate record already exists") from exc
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record was not created")
        return record

    def _pending_values(
        self,
        emby_id: Any,
        username: Any,
        channel: Any,
        subject_id: Any,
        recovery_token: Any,
        client_key: Any,
        original_policy: Mapping[str, Any] | None,
        resume_expires_at: Any,
        telegram_chat_id: Any,
        telegram_message_id: Any,
    ) -> dict[str, Any]:
        exact_channel = self._validate_channel(channel)
        return {
            "emby_id": self._validate_emby_id(emby_id),
            "username": self._validate_username(username),
            "channel": exact_channel,
            "subject_id": self._validate_subject_id(subject_id),
            "recovery_token_digest": self._digest(
                self._validate_recovery_token(recovery_token)
            ),
            "client_key": self._validate_client_key(client_key),
            "original_policy_json": self._encode_policy(original_policy),
            "resume_expires_at": self._validate_resume_expiry(
                exact_channel, resume_expires_at
            ),
            "telegram_chat_id": self._validate_chat_id(
                telegram_chat_id
            ),
            "telegram_message_id": self._validate_message_id(
                telegram_message_id
            ),
        }

    def upsert_pending(
        self,
        emby_id: str,
        username: str,
        channel: str,
        subject_id: str,
        recovery_token: str,
        client_key: str,
        *,
        original_policy: Mapping[str, Any] | None = None,
        resume_expires_at: float | None = None,
        telegram_chat_id: int | None = None,
        telegram_message_id: int | None = None,
    ) -> GateRecord:
        if channel == "web" and resume_expires_at is None:
            resume_expires_at = self._now() + 600
        values = self._pending_values(
            emby_id,
            username,
            channel,
            subject_id,
            recovery_token,
            client_key,
            original_policy,
            resume_expires_at,
            telegram_chat_id,
            telegram_message_id,
        )
        now = self._now()
        if (
            values["resume_expires_at"] is not None
            and values["resume_expires_at"] <= now
        ):
            raise GateValidationError(
                "resume_expires_at must be in the future"
            )
        try:
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                current = self._select_by_emby(
                    connection, values["emby_id"]
                )
                if current is None:
                    connection.execute(
                        """
                        INSERT INTO gate_records (
                            emby_id,
                            username,
                            channel,
                            subject_id,
                            state,
                            original_policy_json,
                            recovery_token_digest,
                            client_key,
                            resume_expires_at,
                            telegram_chat_id,
                            telegram_message_id,
                            created_at,
                            updated_at,
                            last_error,
                            version
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 1)
                        """,
                        (
                            values["emby_id"],
                            values["username"],
                            values["channel"],
                            values["subject_id"],
                            PENDING_BINDING,
                            values["original_policy_json"],
                            values["recovery_token_digest"],
                            values["client_key"],
                            values["resume_expires_at"],
                            values["telegram_chat_id"],
                            values["telegram_message_id"],
                            now,
                            now,
                        ),
                    )
                else:
                    current_state = str(current["state"])
                    if current_state != DISABLED_PENDING_BIND:
                        raise GateTransitionError(
                            f"cannot reset {current_state} to "
                            f"{DISABLED_PENDING_BIND}"
                        )
                    policy_json = values["original_policy_json"]
                    if policy_json is None:
                        policy_json = current["original_policy_json"]
                    connection.execute(
                        """
                        UPDATE gate_records
                        SET username = ?,
                            channel = ?,
                            subject_id = ?,
                            state = ?,
                            original_policy_json = ?,
                            recovery_token_digest = ?,
                            client_key = ?,
                            resume_expires_at = ?,
                            telegram_chat_id = ?,
                            telegram_message_id = ?,
                            updated_at = ?,
                            last_error = NULL,
                            version = version + 1
                        WHERE emby_id = ?
                        """,
                        (
                            values["username"],
                            values["channel"],
                            values["subject_id"],
                            PENDING_BINDING,
                            policy_json,
                            values["recovery_token_digest"],
                            values["client_key"],
                            values["resume_expires_at"],
                            values["telegram_chat_id"],
                            values["telegram_message_id"],
                            now,
                            values["emby_id"],
                        ),
                    )
                row = self._select_by_emby(
                    connection, values["emby_id"]
                )
                connection.commit()
        except sqlite3.IntegrityError as exc:
            raise GateRecordExists("gate record already exists") from exc
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record was not upserted")
        return record

    def get_by_emby_id(self, emby_id: str) -> GateRecord | None:
        exact_id = self._validate_emby_id(emby_id)
        with self._connection() as connection:
            row = self._select_by_emby(connection, exact_id)
        return self._record(row)

    def list_records(self) -> list[GateRecord]:
        """Return all durable gate rows for background policy reconciliation."""

        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT *
                FROM gate_records
                ORDER BY created_at ASC, emby_id ASC
                """
            ).fetchall()
        records: list[GateRecord] = []
        for row in rows:
            record = self._record(row)
            if record is not None:
                records.append(record)
        return records

    def get_by_recovery_token(
        self, recovery_token: str, client_key: str
    ) -> GateRecord | None:
        token = self._validate_recovery_token(recovery_token)
        expected_digest = self._digest(token)
        expected_client = self._validate_client_key(client_key)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT *
                FROM gate_records
                WHERE client_key = ?
                ORDER BY emby_id
                """,
                (expected_client,),
            ).fetchall()

        match: sqlite3.Row | None = None
        candidates: tuple[sqlite3.Row | None, ...] = (
            tuple(rows) if rows else (None,)
        )
        for row in candidates:
            stored_digest = (
                str(row["recovery_token_digest"])
                if row is not None
                else _DUMMY_DIGEST
            )
            stored_client = (
                str(row["client_key"]) if row is not None else expected_client
            )
            digest_matches = secrets.compare_digest(
                stored_digest, expected_digest
            )
            client_matches = secrets.compare_digest(
                stored_client, expected_client
            )
            if row is not None and digest_matches and client_matches:
                match = row
        if match is None:
            return None
        if (
            match["channel"] == "web"
            and (
                match["resume_expires_at"] is None
                or float(match["resume_expires_at"]) <= self._now()
            )
        ):
            return None
        return self._record(match)

    def get_verified_by_recovery_token(
        self, recovery_token: str, client_key: str
    ) -> GateRecord | None:
        """Compatibility spelling emphasizing that both credentials match."""

        return self.get_by_recovery_token(recovery_token, client_key)

    def get_pending_by_tg_subject(
        self, subject_id: str
    ) -> GateRecord | None:
        exact_subject = self._validate_subject_id(subject_id)
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT *
                FROM gate_records
                WHERE channel = 'tg'
                  AND subject_id = ?
                  AND state IN (
                      'disabled_pending_bind',
                      'cms_bound_pending_activation',
                      'activation_failed'
                  )
                ORDER BY updated_at DESC, emby_id ASC
                LIMIT 1
                """,
                (exact_subject,),
            ).fetchone()
        return self._record(row)

    def update_original_policy(
        self, emby_id: str, original_policy: Mapping[str, Any]
    ) -> GateRecord:
        exact_id = self._validate_emby_id(emby_id)
        policy_json = self._encode_policy(original_policy)
        now = self._now()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = self._select_by_emby(connection, exact_id)
            if current is None:
                raise GateRecordNotFound("gate record not found")
            if current["state"] != DISABLED_PENDING_BIND:
                raise GateTransitionError(
                    "original policy cannot change after binding"
                )
            connection.execute(
                """
                UPDATE gate_records
                SET original_policy_json = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE emby_id = ?
                """,
                (policy_json, now, exact_id),
            )
            row = self._select_by_emby(connection, exact_id)
            connection.commit()
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record disappeared")
        return record

    def update_card(
        self,
        emby_id: str,
        telegram_chat_id: int | None,
        telegram_message_id: int | None,
    ) -> GateRecord:
        exact_id = self._validate_emby_id(emby_id)
        chat_id = self._validate_chat_id(telegram_chat_id)
        message_id = self._validate_message_id(telegram_message_id)
        now = self._now()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = self._select_by_emby(connection, exact_id)
            if current is None:
                raise GateRecordNotFound("gate record not found")
            if current["channel"] != "tg" and (
                chat_id is not None or message_id is not None
            ):
                raise GateValidationError(
                    "Telegram card IDs require a tg gate record"
                )
            connection.execute(
                """
                UPDATE gate_records
                SET telegram_chat_id = ?,
                    telegram_message_id = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE emby_id = ?
                """,
                (chat_id, message_id, now, exact_id),
            )
            row = self._select_by_emby(connection, exact_id)
            connection.commit()
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record disappeared")
        return record

    def transition(
        self,
        emby_id: str,
        new_state: str,
        *,
        expected_state: str | None = None,
        expected_version: int | None = None,
    ) -> GateRecord:
        exact_id = self._validate_emby_id(emby_id)
        target_state = self._validate_state(new_state)
        expected = (
            self._validate_state(expected_state)
            if expected_state is not None
            else None
        )
        if (
            expected_version is not None
            and (
                not isinstance(expected_version, int)
                or isinstance(expected_version, bool)
                or expected_version < 1
            )
        ):
            raise GateValidationError("expected_version is invalid")
        now = self._now()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = self._select_by_emby(connection, exact_id)
            if current is None:
                raise GateRecordNotFound("gate record not found")
            current_state = str(current["state"])
            if expected is not None and current_state != expected:
                raise GateTransitionError(
                    "gate state changed before transition"
                )
            current_version = int(current["version"])
            if (
                expected_version is not None
                and current_version != expected_version
            ):
                raise GateTransitionError(
                    "gate version changed before transition"
                )
            source_state = expected or current_state
            if target_state not in _ALLOWED_TRANSITIONS[source_state]:
                raise GateTransitionError(
                    f"transition {source_state} -> {target_state} is not allowed"
                )
            cursor = connection.execute(
                """
                UPDATE gate_records
                SET state = ?,
                    updated_at = ?,
                    last_error = NULL,
                    version = version + 1
                WHERE emby_id = ? AND state = ? AND version = ?
                """,
                (
                    target_state,
                    now,
                    exact_id,
                    source_state,
                    current_version,
                ),
            )
            if cursor.rowcount != 1:
                raise GateTransitionError(
                    "gate state changed before transition"
                )
            row = self._select_by_emby(connection, exact_id)
            connection.commit()
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record disappeared")
        return record

    def mark_error(
        self, emby_id: str, error_code: str | None
    ) -> GateRecord:
        exact_id = self._validate_emby_id(emby_id)
        safe_code = self._validate_error_code(error_code)
        now = self._now()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = self._select_by_emby(connection, exact_id)
            if current is None:
                raise GateRecordNotFound("gate record not found")
            connection.execute(
                """
                UPDATE gate_records
                SET last_error = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE emby_id = ?
                """,
                (safe_code, now, exact_id),
            )
            row = self._select_by_emby(connection, exact_id)
            connection.commit()
        record = self._record(row)
        if record is None:
            raise GateStoreError("gate record disappeared")
        return record

    @staticmethod
    def _validate_notification_event(event: Any) -> str:
        if (
            not isinstance(event, str)
            or not _NOTIFICATION_EVENT_RE.fullmatch(event)
        ):
            raise GateValidationError("notification event is invalid")
        return event

    def claim_notification(
        self,
        emby_id: str,
        event: str,
        *,
        cooldown_seconds: float = 300.0,
    ) -> bool:
        """Atomically claim one notification attempt.

        A sent event remains suppressed until ``clear_notification`` is called.
        Failed attempts are retried only after the bounded cooldown, which
        prevents a Telegram outage from becoming a notification flood.
        """

        exact_id = self._validate_emby_id(emby_id)
        exact_event = self._validate_notification_event(event)
        try:
            cooldown = float(cooldown_seconds)
        except (TypeError, ValueError) as exc:
            raise GateValidationError(
                "notification cooldown is invalid"
            ) from exc
        if not math.isfinite(cooldown) or cooldown < 0 or cooldown > 86_400:
            raise GateValidationError("notification cooldown is invalid")
        now = self._now()

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT last_attempt_at, sent_at
                FROM gate_notification_state
                WHERE emby_id = ? AND event = ?
                """,
                (exact_id, exact_event),
            ).fetchone()
            if row is not None:
                if row["sent_at"] is not None:
                    connection.rollback()
                    return False
                last_attempt = row["last_attempt_at"]
                if (
                    last_attempt is not None
                    and now - float(last_attempt) < cooldown
                ):
                    connection.rollback()
                    return False
                connection.execute(
                    """
                    UPDATE gate_notification_state
                    SET last_attempt_at = ?,
                        attempts = attempts + 1
                    WHERE emby_id = ? AND event = ?
                    """,
                    (now, exact_id, exact_event),
                )
            else:
                connection.execute(
                    """
                    INSERT INTO gate_notification_state (
                        emby_id, event, last_attempt_at, sent_at, attempts
                    ) VALUES (?, ?, ?, NULL, 1)
                    """,
                    (exact_id, exact_event, now),
                )
            connection.commit()
        return True

    def complete_notification(self, emby_id: str, event: str) -> None:
        """Mark a previously claimed notification as delivered."""

        exact_id = self._validate_emby_id(emby_id)
        exact_event = self._validate_notification_event(event)
        now = self._now()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                """
                UPDATE gate_notification_state
                SET sent_at = ?
                WHERE emby_id = ? AND event = ?
                """,
                (now, exact_id, exact_event),
            )
            if cursor.rowcount == 0:
                connection.execute(
                    """
                    INSERT INTO gate_notification_state (
                        emby_id, event, last_attempt_at, sent_at, attempts
                    ) VALUES (?, ?, ?, ?, 1)
                    """,
                    (exact_id, exact_event, now, now),
                )
            connection.commit()

    def clear_notification(self, emby_id: str, event: str) -> None:
        """Forget a delivered/failed event after the underlying state recovers."""

        exact_id = self._validate_emby_id(emby_id)
        exact_event = self._validate_notification_event(event)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """
                DELETE FROM gate_notification_state
                WHERE emby_id = ? AND event = ?
                """,
                (exact_id, exact_event),
            )
            connection.commit()

    def delete(self, emby_id: str) -> bool:
        exact_id = self._validate_emby_id(emby_id)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "DELETE FROM gate_records WHERE emby_id = ?",
                (exact_id,),
            )
            connection.commit()
        return cursor.rowcount == 1
