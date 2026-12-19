"""Frames and rows shared by the tests of silver (the tests run with `--import-mode=importlib`, so conftest puts this folder on the path)."""
import datetime as dt

D = dt.date(2025, 1, 5)
TX = ("step int, type string, amount double, name_orig int, name_dest int, bank_orig string, bank_dest string, days_in_bank_orig int, days_in_bank_dest int, "
      "phone_changes_orig int, phone_changes_dest int, oldbalance_orig double, newbalance_orig double, oldbalance_dest double, newbalance_dest double, "
      "is_sar int, pattern_id int, model_type int, shard_id string, ingest_date date")


def tx(type="TRANSFER", amount=10.0, orig=1, dest=2, bank_o="bank_a", bank_d="bank_a", sar=0, pattern=-1, model=0, day=D, shard="s00"):
    return (0, type, amount, orig, dest, bank_o, bank_d, 5, 6, 0, 1, 100.0, 90.0, 20.0, 30.0, sar, pattern, model, shard, day)


TRANS = ("variant string, ts string, from_bank string, from_account_raw string, to_bank string, to_account_raw string, amount_received double, "
         "receiving_currency string, amount_paid double, payment_currency string, payment_format string, is_laundering int, ingest_date date")
PATTERNS = ("variant string, attempt_id int, pattern_type string, ts string, from_bank string, from_account_raw string, to_bank string, to_account_raw string, "
            "amount_received double, receiving_currency string, amount_paid double, payment_currency string, payment_format string, is_laundering int")


def ibm_row(frm="010", account="A", to="0220", to_account="B", received=5.0, rc="Euro", paid=5.0, pc="Euro", fmt="Credit Card", label=0, ts="2022-09-01 00:20:00"):
    return ("HI-Small", ts, frm, account, to, to_account, received, rc, paid, pc, fmt, label, dt.date.fromisoformat(ts[:10]))


def as_ts(df):
    return df.withColumn("ts", df["ts"].cast("timestamp"))


def ibm_pattern(row, attempt=1, kind="FAN-OUT"):
    return (row[0], attempt, kind, *row[1:12 + 1 - 1])


