"""Transactional compute-unit reservations and measured settlement."""

import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional


class BudgetExceeded(RuntimeError):
    pass


class ReservationConflict(RuntimeError):
    pass


@dataclass(frozen=True)
class Balance:
    limit: int
    reserved: int
    used: int

    @property
    def available(self):
        return self.limit - self.reserved - self.used


@dataclass(frozen=True)
class Reservation:
    estimate: int
    actual: Optional[int] = None


class Budget:
    def __init__(self, path):
        self._path = path
        with self._transaction(write=True) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS accounts (
                tenant TEXT PRIMARY KEY, allowance INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS reservations (
                tenant TEXT NOT NULL REFERENCES accounts(tenant), job TEXT NOT NULL,
                estimate INTEGER NOT NULL, actual INTEGER, PRIMARY KEY (tenant, job))""")

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    @staticmethod
    def _units(value, minimum):
        if type(value) is not int or not minimum <= value <= 2**63 - 1:
            raise ValueError(f"units must be a signed 64-bit integer >= {minimum}")

    @staticmethod
    def _name(key):
        if not isinstance(key, str) or not key:
            raise ValueError("tenant and job IDs must be nonempty strings")

    def register(self, tenant, allowance):
        self._name(tenant)
        self._units(allowance, 0)
        with self._transaction(write=True) as db:
            db.execute("INSERT OR IGNORE INTO accounts VALUES (?, ?)", (tenant, allowance))
            if self._balance(db, tenant).limit != allowance:
                raise ReservationConflict("tenant already has a different allowance")

    @staticmethod
    def _balance(db, tenant):
        account = db.execute("SELECT allowance FROM accounts WHERE tenant = ?", (tenant,)).fetchone()
        if account is None:
            raise KeyError(tenant)
        reserved, used = db.execute("""SELECT
            COALESCE(SUM(CASE WHEN actual IS NULL THEN estimate END), 0),
            COALESCE(SUM(actual), 0) FROM reservations WHERE tenant = ?""", (tenant,)).fetchone()
        return Balance(account[0], reserved, used)

    def balance(self, tenant):
        self._name(tenant)
        with self._transaction() as db:
            return self._balance(db, tenant)

    @staticmethod
    def _reservation(db, tenant, job):
        row = db.execute("SELECT estimate, actual FROM reservations WHERE tenant = ? AND job = ?",
                         (tenant, job)).fetchone()
        return Reservation(*row) if row is not None else None

    def reserve(self, tenant, job, estimate):
        self._name(tenant)
        self._name(job)
        self._units(estimate, 1)
        with self._transaction(write=True) as db:
            existing = self._reservation(db, tenant, job)
            if existing is not None:
                if existing.estimate != estimate:
                    raise ReservationConflict("job already has a different estimate")
                return existing
            if estimate > self._balance(db, tenant).available:
                raise BudgetExceeded("insufficient uncommitted units")
            db.execute("INSERT INTO reservations VALUES (?, ?, ?, NULL)", (tenant, job, estimate))
            return Reservation(estimate)

    def settle(self, tenant, job, actual):
        self._name(tenant)
        self._name(job)
        self._units(actual, 0)
        with self._transaction(write=True) as db:
            existing = self._reservation(db, tenant, job)
            if existing is None:
                raise KeyError((tenant, job))
            if existing.actual is not None:
                if existing.actual != actual:
                    raise ReservationConflict("job was already settled with different usage")
                return existing
            if actual > existing.estimate + self._balance(db, tenant).available:
                raise BudgetExceeded("actual usage exceeds the available budget")
            db.execute("UPDATE reservations SET actual = ? WHERE tenant = ? AND job = ?", (actual, tenant, job))
            return Reservation(existing.estimate, actual)
