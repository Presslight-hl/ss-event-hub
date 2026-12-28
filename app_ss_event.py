import streamlit as st
import pandas as pd
import numpy as np
import sqlite3
import re
import os
import io
import json
import hashlib
import urllib.request
import urllib.error
from datetime import datetime, date
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

try:
    import plotly.express as px
    HAS_PLOTLY = True
except ImportError:
    HAS_PLOTLY = False

# ==============================================================================
# PAGE CONFIG & DAVIES PAINTS INDONESIA BRAND STYLING
# ==============================================================================
st.set_page_config(
    page_title="Davies Paints Indonesia | SS Event Sales, Incentive & Voucher Hub",
    page_icon="▪",
    layout="wide",
    initial_sidebar_state="expanded"
)

OUTPUT_DIR = "ss_event_data"
DB_PATH = os.path.join(OUTPUT_DIR, "ss_event_incentive.db")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ==============================================================================
# HYBRID CLOUD DATABASE ENGINE (TURSO SQLITE CLOUD + LOCAL SQLITE FALLBACK)
# ==============================================================================
def get_turso_credentials():
    url = ""
    token = ""
    try:
        if "TURSO_DATABASE_URL" in st.secrets:
            url = str(st.secrets["TURSO_DATABASE_URL"]).strip()
        if "TURSO_AUTH_TOKEN" in st.secrets:
            token = str(st.secrets["TURSO_AUTH_TOKEN"]).strip()
    except Exception:
        pass
    if not url:
        url = os.environ.get("TURSO_DATABASE_URL", "").strip()
    if not token:
        token = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    return url.rstrip("/"), token

def is_cloud_db_active():
    u, t = get_turso_credentials()
    return bool(u and t)

def _is_null_scalar(val):
    if val is None:
        return True
    if isinstance(val, (float, np.floating)):
        return bool(np.isnan(val) or not np.isfinite(val))
    try:
        res = pd.isna(val)
        if isinstance(res, (bool, np.bool_)):
            return bool(res)
    except Exception:
        pass
    return False

def _turso_http_pipeline(statements):
    """Executes one or more SQL statements against Turso HTTP Hrana v2 pipeline (0 extra dependencies)."""
    base_url, token = get_turso_credentials()
    endpoint = f"{base_url}/v2/pipeline"
    requests_payload = []
    for sql_str, params in statements:
        stmt_obj = {"sql": sql_str}
        if params:
            args = []
            for p in params:
                if _is_null_scalar(p):
                    args.append({"type": "null"})
                elif isinstance(p, (bool, np.bool_)):
                    args.append({"type": "integer", "value": "1" if bool(p) else "0"})
                elif isinstance(p, (int, np.integer)):
                    args.append({"type": "integer", "value": str(int(p))})
                elif isinstance(p, (float, np.floating)):
                    args.append({"type": "float", "value": float(p)})
                else:
                    args.append({"type": "text", "value": str(p)})
            stmt_obj["args"] = args
        requests_payload.append({"type": "execute", "stmt": stmt_obj})
    requests_payload.append({"type": "close"})

    req = urllib.request.Request(
        endpoint,
        data=json.dumps({"requests": requests_payload}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        err_body = ""
        try:
            err_body = e.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        raise RuntimeError(f"Turso HTTP {e.code}: {err_body or e.reason}") from e

    results = []
    for res_item in data.get("results", []):
        if res_item.get("type") == "error":
            raise RuntimeError(res_item.get("error", {}).get("message", "Turso SQL error"))
        if res_item.get("type") == "ok" and "result" in res_item.get("response", {}):
            r_obj = res_item["response"]["result"]
            cols = [c["name"] for c in r_obj.get("cols", [])]
            rows = []
            for r in r_obj.get("rows", []):
                parsed_row = []
                for cell in r:
                    ctype = cell.get("type")
                    val = cell.get("value")
                    if ctype == "null" or val is None:
                        parsed_row.append(None)
                    elif ctype == "integer":
                        parsed_row.append(int(val))
                    elif ctype == "float":
                        parsed_row.append(float(val))
                    else:
                        parsed_row.append(str(val))
                rows.append(tuple(parsed_row))
            results.append((cols, rows, int(r_obj.get("affected_row_count", 0))))
    return results

def _is_read_query(sql):
    s_up = str(sql).strip().upper()
    if s_up.startswith(("SELECT", "PRAGMA", "WITH", "EXPLAIN")):
        return True
    if " RETURNING " in s_up:
        return True
    return False

class CloudCursor:
    """PEP 249 DB-API 2.0 compatible cursor wrapper for Turso HTTP and local SQLite."""
    def __init__(self, conn_wrapper):
        self._conn = conn_wrapper
        self._rows = []
        self._cols = []
        self._idx = 0
        self._description = None
        self.rowcount = -1
        self.arraysize = 1
        self._local_cur = None if conn_wrapper.is_cloud else conn_wrapper._local.cursor()

    @property
    def description(self):
        if self._conn.is_cloud:
            return self._description
        return self._local_cur.description

    def _set_cloud_result(self, cols, rows, affected):
        self._cols = list(cols)
        self._rows = list(rows)
        self._idx = 0
        self.rowcount = int(affected)
        self._description = (
            tuple((c, None, None, None, None, None, None) for c in self._cols)
            if self._cols else None
        )

    def execute(self, sql, params=None):
        if self._conn.is_cloud:
            self._conn.queue_stmt(sql, params)
            if _is_read_query(sql):
                res_list = self._conn.flush()
                if res_list:
                    self._set_cloud_result(*res_list[-1])
                else:
                    self._set_cloud_result([], [], 0)
            else:
                self._cols = []
                self._rows = []
                self._idx = 0
                self._description = None
                self.rowcount = 1
                if len(self._conn._pending) >= 150:
                    res_list = self._conn.flush()
                    if res_list:
                        self.rowcount = int(res_list[-1][2])
        else:
            if params is not None:
                self._local_cur.execute(sql, params)
            else:
                self._local_cur.execute(sql)
            self.rowcount = self._local_cur.rowcount
        return self

    def executemany(self, sql, seq_of_params):
        if self._conn.is_cloud:
            total_affected = 0
            for p in seq_of_params:
                self._conn.queue_stmt(sql, p)
                if len(self._conn._pending) >= 150:
                    res_list = self._conn.flush()
                    total_affected += sum(int(x[2]) for x in res_list)
            self._cols = []
            self._rows = []
            self._idx = 0
            self._description = None
            self.rowcount = total_affected if total_affected > 0 else -1
        else:
            self._local_cur.executemany(sql, seq_of_params)
            self.rowcount = self._local_cur.rowcount
        return self

    def fetchall(self):
        if self._conn.is_cloud:
            rem = self._rows[self._idx:]
            self._idx = len(self._rows)
            return rem
        return self._local_cur.fetchall()

    def fetchmany(self, size=None):
        if self._conn.is_cloud:
            n = self.arraysize if size is None else int(size)
            chunk = self._rows[self._idx:self._idx + n]
            self._idx += len(chunk)
            return chunk
        return self._local_cur.fetchmany(size if size is not None else self.arraysize)

    def fetchone(self):
        if self._conn.is_cloud:
            if self._idx < len(self._rows):
                row = self._rows[self._idx]
                self._idx += 1
                return row
            return None
        return self._local_cur.fetchone()

    def close(self):
        if not self._conn.is_cloud and self._local_cur is not None:
            self._local_cur.close()

class HybridDBConnection:
    """Drop-in replacement for sqlite3.connect that routes to Turso Cloud when configured, else local SQLite."""
    def __init__(self, db_path):
        self.is_cloud = is_cloud_db_active()
        self._pending = []
        self._local = None if self.is_cloud else sqlite3.connect(db_path)

    def queue_stmt(self, sql, params=None):
        self._pending.append((sql, list(params) if params is not None else None))

    def flush(self):
        if not self._pending:
            return []
        batch = self._pending[:]
        self._pending = []
        return _turso_http_pipeline(batch)

    def cursor(self):
        return CloudCursor(self)

    def execute(self, sql, params=None):
        if self.is_cloud:
            cur = CloudCursor(self)
            return cur.execute(sql, params)
        else:
            if params is not None:
                return self._local.execute(sql, params)
            return self._local.execute(sql)

    def executemany(self, sql, seq_of_params):
        if self.is_cloud:
            cur = CloudCursor(self)
            return cur.executemany(sql, seq_of_params)
        return self._local.executemany(sql, seq_of_params)

    def commit(self):
        if self.is_cloud:
            self.flush()
        else:
            self._local.commit()

    def rollback(self):
        if self.is_cloud:
            self._pending = []
        elif self._local is not None:
            self._local.rollback()

    def close(self):
        if self.is_cloud:
            self.flush()
        elif self._local is not None:
            self._local.close()

def get_db_conn():
    return HybridDBConnection(DB_PATH)

def db_read_sql(sql, conn, params=None):
    if isinstance(conn, HybridDBConnection):
        if conn.is_cloud:
            conn.queue_stmt(sql, params)
            res_list = conn.flush()
            if not res_list:
                return pd.DataFrame()
            cols, rows, _ = res_list[-1]
            return pd.DataFrame(rows, columns=cols)
        else:
            return pd.read_sql(sql, conn._local, params=params)
    return pd.read_sql(sql, conn, params=params)

def db_read_batch(queries, conn):
    """
    Executes multiple SELECT/PRAGMA queries in a single Turso HTTP round-trip
    when cloud is active, or sequentially on local SQLite.
    queries: list of (sql, params) tuples.
    Returns: list of pandas DataFrames in the same order.
    """
    if not queries:
        return []
    if isinstance(conn, HybridDBConnection) and conn.is_cloud:
        if conn._pending:
            conn.flush()
        for sql, params in queries:
            conn.queue_stmt(sql, params)
        res_list = conn.flush()
        dfs = []
        for idx in range(len(queries)):
            if idx < len(res_list):
                cols, rows, _ = res_list[idx]
                dfs.append(pd.DataFrame(rows, columns=cols))
            else:
                dfs.append(pd.DataFrame())
        return dfs
    else:
        target = conn._local if isinstance(conn, HybridDBConnection) else conn
        return [pd.read_sql(sql, target, params=params) for sql, params in queries]

def db_exec_counts(statements, conn):
    """
    Executes multiple write statements (DELETE/UPDATE) in a single Turso HTTP call
    and returns the real affected_row_count for each statement.
    """
    if not statements:
        return []
    if isinstance(conn, HybridDBConnection) and conn.is_cloud:
        if conn._pending:
            conn.flush()
        for sql, params in statements:
            conn.queue_stmt(sql, params)
        res_list = conn.flush()
        return [int(res_list[i][2]) if i < len(res_list) else 0 for i in range(len(statements))]
    else:
        cur = conn.cursor()
        counts = []
        for sql, params in statements:
            if params is not None:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            counts.append(max(0, int(cur.rowcount or 0)))
        return counts

def db_delete_by_ids(table_name, id_col, ids, conn, chunk_size=100):
    """Deletes rows in chunked IN (...) batches for fast cloud & local execution."""
    clean_ids = [str(x) for x in ids if not _is_null_scalar(x) and str(x) != ""]
    if not clean_ids:
        return 0
    stmts = []
    for i in range(0, len(clean_ids), chunk_size):
        chunk = clean_ids[i:i + chunk_size]
        ph = ", ".join(["?"] * len(chunk))
        stmts.append((f'DELETE FROM "{table_name}" WHERE "{id_col}" IN ({ph})', chunk))
    return sum(db_exec_counts(stmts, conn))

def db_to_sql(df, table_name, conn, if_exists="append", index=False):
    if isinstance(conn, HybridDBConnection) and conn.is_cloud:
        if if_exists == "replace":
            conn.queue_stmt(f'DELETE FROM "{table_name}"', None)
            conn.flush()
        if df.empty:
            return
        cols = list(df.columns)
        col_str = ", ".join([f'"{c}"' for c in cols])
        ph_str = ", ".join(["?"] * len(cols))
        ins_sql = f'INSERT INTO "{table_name}" ({col_str}) VALUES ({ph_str})'
        clean_df = df.astype(object).where(pd.notna(df), None)
        records = clean_df.values.tolist()
        for row_vals in records:
            conn.queue_stmt(ins_sql, row_vals)
            if len(conn._pending) >= 150:
                conn.flush()
        conn.flush()
    else:
        if df.empty and if_exists != "replace":
            return
        target = conn._local if isinstance(conn, HybridDBConnection) else conn
        cur_chk = target.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            (table_name,)
        ).fetchone()
        if if_exists == "replace" and cur_chk is not None:
            target.execute(f'DELETE FROM "{table_name}"')
            if df.empty:
                return
            cols = list(df.columns)
            col_str = ", ".join([f'"{c}"' for c in cols])
            ph_str = ", ".join(["?"] * len(cols))
            ins_sql = f'INSERT INTO "{table_name}" ({col_str}) VALUES ({ph_str})'
            clean_df = df.astype(object).where(pd.notna(df), None)
            target.executemany(ins_sql, clean_df.values.tolist())
            return
        if if_exists == "replace" and df.empty:
            target.execute(f'DELETE FROM "{table_name}"')
            return
        df.to_sql(table_name, target, if_exists=if_exists, index=index)

# ==============================================================================
# HELPER FUNCTIONS: PARSING, PRODUCT NORMALIZATION & SAFE CONVERSIONS
# ==============================================================================
def _clean_str(val):
    if _is_null_scalar(val):
        return ""
    s = str(val).strip()
    return "" if s.lower() in ("nan", "none") else s

def _safe_float(val, default=0.0):
    if _is_null_scalar(val):
        return float(default)
    try:
        v = float(val)
        return float(default) if (np.isnan(v) or not np.isfinite(v)) else v
    except (ValueError, TypeError):
        return float(default)

def _safe_filename(name):
    return re.sub(r'[\\/:*?"<>|]+', "_", str(name)).strip()

def df_to_csv_bytes(df):
    return df.to_csv(index=False).encode("utf-8-sig")

def clean_phone(val):
    if pd.isna(val):
        return ""
    raw = str(val).strip()
    if raw in ("", "-", "nan", "None", "NaN"):
        return ""
    if re.match(r"^\d+\.0+$", raw):
        raw = raw.split(".")[0]
    digits = re.sub(r"\D", "", raw)
    if not digits:
        return ""
    if digits.startswith("62"):
        return digits
    if digits.startswith("0"):
        return "62" + digits[1:]
    return "62" + digits

def normalize_ewallet_account(val):
    if pd.isna(val):
        return ""
    raw = str(val).strip()
    raw = re.sub(r"[\u200e\u200f\u202a-\u202e]", "", raw).strip()
    if raw in ("", "-", "nan", "None", "NaN"):
        return ""
    if re.match(r"^\d+\.0+$", raw):
        raw = raw.split(".")[0]
    digits = re.sub(r"\D", "", raw)
    if len(digits) >= 8:
        if digits.startswith("60808"):
            digits = "08" + digits[5:]
        elif digits.startswith("628"):
            digits = "08" + digits[3:]
        return digits
    return raw.lower()

def normalize_receipt_no(val):
    if pd.isna(val):
        return ""
    raw = str(val).strip().upper()
    if raw in ("", "-", "NAN", "NONE"):
        return ""
    if re.match(r"^\d+\.0+$", raw):
        raw = raw.split(".")[0]
    return re.sub(r"[\s\-\.]+", "", raw)

def normalize_merchant_name(val):
    if pd.isna(val):
        return "Unknown"
    raw = str(val).strip()
    if raw in ("", "-", "nan", "None", "NaN"):
        return "Unknown"
    u = raw.upper()
    if "GOPAY" in u or "GO-PAY" in u:
        return "GoPay"
    if "DANA" in u:
        return "Dana"
    if "SHOPEE" in u:
        return "ShopeePay"
    if "OVO" in u:
        return "Ovo"
    return raw.title()

def parse_numeric_idr(val):
    if pd.isna(val):
        return 0.0
    if isinstance(val, (int, float, np.integer, np.floating)):
        fval = float(val)
        return fval if np.isfinite(fval) else 0.0
    s = str(val).strip()
    if s in ("", "-", "nan", "None", "NaN"):
        return 0.0
    s = re.sub(r"(?i)rp\.?", "", s).strip()
    s = re.sub(r"[,\.]?\s*-$", "", s).strip()
    if re.match(r"^-?\d{1,3}(\.\d{3})+,\d+$", s):
        s = s.replace(".", "").replace(",", ".")
    elif re.match(r"^-?\d{1,3}(\.\d{3})+$", s):
        s = s.replace(".", "")
    elif re.match(r"^-?\d{1,3}(,\d{3})+(\.\d+)?$", s):
        s = s.replace(",", "")
    s_clean = re.sub(r"[^\d.-]", "", s)
    try:
        return float(s_clean) if s_clean not in ("", "-", ".") else 0.0
    except ValueError:
        return 0.0

def parse_volume_from_product(prod_name):
    if pd.isna(prod_name):
        return 0.0
    m = re.search(r"(\d+(?:\.\d+)?)\s*(LT|L|KG)\b", str(prod_name).upper())
    if m:
        return float(m.group(1))
    return 0.0

def normalize_product_family(prod_name):
    if pd.isna(prod_name):
        return ""
    u = str(prod_name).upper().strip()
    u = re.sub(r"^[JT]/\s*", "", u)
    if "STAY CLEAN" in u or re.search(r"\bSC\b", u):
        return "STAY CLEAN"
    if "MEGASHIELD ULTRA" in u or "MS ULTRA" in u:
        return "MEGASHIELD ULTRA"
    if "MEGASHIELD PRO" in u or "MS PRO" in u:
        return "MEGASHIELD PRO"
    if "MEGAPRIME" in u:
        return "MEGAPRIME"
    if "PEARLFLEX" in u:
        return "PEARLFLEX"
    if "HARMONIE" in u:
        return "HARMONIE"
    if "PRIMERITE" in u:
        return "PRIMERITE"
    if "QUICK DRY ENAMEL" in u or "QD ENAMEL" in u:
        return "QUICK DRY ENAMEL"
    if "COAT SAVER" in u:
        return "COAT SAVER"
    if "CEILING" in u:
        return "CEILING PAINT"
    if "CPAINT" in u:
        return "CPAINT"
    if "COLOR FACTORY" in u or "COLORANT" in u:
        return "COLORANT"
    u = re.sub(r"\b\d+(?:\.\d+)?\s*(LT|L|KG)\b", "", u)
    u = re.sub(r"\bBASE[-\s]*[ABC]\b", "", u)
    u = re.sub(r"\s+", " ", u).strip()
    return u

def extract_base_code(prod_name):
    if pd.isna(prod_name):
        return ""
    u = str(prod_name).upper()
    m = re.search(r"\bBASE[-\s]*([ABC])\b", u)
    if m:
        return m.group(1)
    m2 = re.search(r"\(([ABC])\)", u)
    if m2:
        return m2.group(1)
    return ""

def classify_product_tier(prod_name):
    if pd.isna(prod_name) or str(prod_name).strip() == "":
        return "Premium"
    u = str(prod_name).upper()
    if any(k in u for k in ("COAT SAVER", "CEILING", "CPAINT")):
        return "Medium"
    return "Premium"

def smart_parse_timestamp(series):
    def parse_one(x):
        if pd.isna(x) or str(x).strip() == "":
            return pd.NaT
        if isinstance(x, (datetime, pd.Timestamp)):
            return pd.Timestamp(x)
        s = str(x).strip()
        for fmt in (
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d",
            "%d/%m/%Y %H:%M:%S",
            "%d/%m/%Y",
            "%m/%d/%Y %H:%M:%S",
            "%m/%d/%Y",
        ):
            try:
                return pd.to_datetime(s, format=fmt)
            except Exception:
                pass
        return pd.to_datetime(s, errors="coerce")
    return series.apply(parse_one)

def smart_read_table(uploaded_file, preferred_sheets, key_headers):
    """
    Reads CSV or Excel by scanning ALL sheets (starting with preferred_sheets) and scanning
    the first 25 rows to find the true header row where key_headers appear.
    """
    uploaded_file.seek(0)
    fname = uploaded_file.name.lower()
    key_set = {k.strip().lower() for k in key_headers}

    def find_header_in_raw(raw_no_hdr):
        best_row = 0
        best_hits = -1
        scan_limit = min(25, len(raw_no_hdr))
        for r_idx in range(scan_limit):
            vals = [str(v).strip().lower() for v in raw_no_hdr.iloc[r_idx].tolist() if pd.notna(v)]
            hits = sum(1 for v in vals if v in key_set)
            if hits > best_hits:
                best_hits = hits
                best_row = r_idx
        if best_hits >= 1:
            hdrs = [str(v).strip() if pd.notna(v) and str(v).strip() != "" else f"col_{i}" for i, v in enumerate(raw_no_hdr.iloc[best_row].tolist())]
            df_out = raw_no_hdr.iloc[best_row + 1:].copy()
            df_out.columns = hdrs
            df_out = df_out.reset_index(drop=True)
            return df_out, best_hits
        return pd.DataFrame(), 0

    if fname.endswith(".csv"):
        raw0 = pd.read_csv(uploaded_file, header=None, dtype=str)
        df_res, hits = find_header_in_raw(raw0)
        if hits >= 1:
            return df_res, "CSV"
        uploaded_file.seek(0)
        return pd.read_csv(uploaded_file, dtype=str), "CSV"

    xls = pd.ExcelFile(uploaded_file)
    ordered_sheets = []
    for p in preferred_sheets:
        for s in xls.sheet_names:
            if s.strip().lower() == p.strip().lower() and s not in ordered_sheets:
                ordered_sheets.append(s)
    for s in xls.sheet_names:
        if s not in ordered_sheets:
            ordered_sheets.append(s)

    best_df = pd.DataFrame()
    best_sh = ordered_sheets[0] if ordered_sheets else ""
    best_score = -1

    for sh in ordered_sheets:
        raw_sh = pd.read_excel(xls, sheet_name=sh, header=None, dtype=str)
        if raw_sh.empty:
            continue
        df_cand, hits = find_header_in_raw(raw_sh)
        if hits > best_score:
            best_score = hits
            best_df = df_cand
            best_sh = sh
        if sh in preferred_sheets and hits >= 2:
            return df_cand, sh

    if best_score >= 1:
        return best_df, best_sh

    fallback_df = pd.read_excel(xls, sheet_name=best_sh, dtype=str)
    return fallback_df, best_sh


# ==============================================================================
# DATABASE INITIALIZATION & MIGRATIONS
# ==============================================================================
def init_db():
    conn = get_db_conn()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS sales_transactions (
            tx_id TEXT PRIMARY KEY,
            tx_timestamp TEXT,
            tx_date TEXT,
            tx_month TEXT,
            pic_name TEXT,
            store_name TEXT,
            customer_name TEXT,
            customer_email TEXT,
            customer_phone TEXT,
            customer_type TEXT,
            item_code TEXT,
            product TEXT,
            color_code TEXT,
            quantity REAL,
            no_receipt TEXT,
            receipt_link TEXT,
            gift TEXT,
            unit_volume REAL,
            total_volume REAL,
            sales_rp REAL,
            product_tier TEXT,
            sales_source TEXT DEFAULT 'Form / Sheet',
            fingerprint TEXT UNIQUE
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS area_salaries (
            area_name TEXT PRIMARY KEY,
            base_salary REAL NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS pic_master (
            pic_name TEXT PRIMARY KEY,
            area_name TEXT NOT NULL,
            target_premium REAL NOT NULL DEFAULT 750,
            target_medium REAL NOT NULL DEFAULT 375,
            rate_premium REAL NOT NULL DEFAULT 2500,
            rate_medium REAL NOT NULL DEFAULT 1000,
            active_status TEXT NOT NULL DEFAULT 'Active',
            sales_aliases TEXT DEFAULT '',
            active_from TEXT DEFAULT '',
            active_to TEXT DEFAULT ''
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS incentive_tiers (
            tier_id INTEGER PRIMARY KEY AUTOINCREMENT,
            tier_label TEXT NOT NULL,
            min_achv REAL NOT NULL,
            incentive_pct REAL NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS voucher_rules (
            rule_id INTEGER PRIMARY KEY AUTOINCREMENT,
            effective_from TEXT NOT NULL,
            min_spend_rp REAL NOT NULL,
            voucher_unit_rp REAL NOT NULL,
            max_voucher_rp REAL NOT NULL,
            is_multiple INTEGER NOT NULL DEFAULT 1,
            rule_note TEXT DEFAULT ''
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS voucher_claims (
            claim_id TEXT PRIMARY KEY,
            claim_timestamp TEXT,
            claim_date TEXT,
            claim_month TEXT,
            customer_name TEXT,
            customer_phone TEXT,
            customer_email TEXT,
            receipt_link TEXT,
            store_name TEXT,
            receipt_no TEXT,
            receipt_norm TEXT,
            merchant TEXT,
            ewallet_account TEXT,
            ewallet_norm TEXT,
            account_holder_name TEXT,
            sales_include_rp REAL,
            recorded_qty REAL,
            recorded_spent_rp REAL,
            calculated_qty INTEGER,
            calculated_voucher_rp REAL,
            applied_min_spend_rp REAL,
            claim_status TEXT,
            note TEXT,
            fraud_flags TEXT,
            fingerprint TEXT UNIQUE
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS app_settings (
            setting_key TEXT PRIMARY KEY,
            setting_value TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS event_cost_ledger (
            cost_id TEXT PRIMARY KEY,
            tx_month TEXT NOT NULL,
            area_name TEXT NOT NULL,
            vehicle_service_rp REAL NOT NULL DEFAULT 150000.0,
            other_ops_rp REAL NOT NULL DEFAULT 0.0,
            cost_note TEXT DEFAULT ''
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS partner_pos_sales (
            pos_id TEXT PRIMARY KEY,
            rcpt_norm TEXT,
            receipt_no_raw TEXT,
            item_raw TEXT,
            fam TEXT,
            base TEXT,
            vol REAL,
            amt_num REAL,
            qty_num REAL,
            tx_date TEXT DEFAULT '',
            tx_month TEXT DEFAULT '',
            store_name TEXT DEFAULT '',
            item_code TEXT DEFAULT '',
            product_tier TEXT DEFAULT '',
            total_vol REAL DEFAULT 0,
            salesperson TEXT DEFAULT ''
        )
    """)

    meta_dfs = db_read_batch([
        ("PRAGMA table_info(sales_transactions)", None),
        ("PRAGMA table_info(pic_master)", None),
        ("PRAGMA table_info(partner_pos_sales)", None),
        ("SELECT setting_key FROM app_settings", None),
        ("SELECT COUNT(*) AS cnt FROM area_salaries", None),
        ("SELECT COUNT(*) AS cnt FROM pic_master", None),
        ("SELECT COUNT(*) AS cnt FROM incentive_tiers", None),
        ("SELECT COUNT(*) AS cnt FROM voucher_rules", None),
    ], conn)

    tx_info_df, pic_info_df, pos_info_df, sett_keys_df, sal_cnt_df, pic_cnt_df, tier_cnt_df, vr_cnt_df = meta_dfs

    existing_cols = tx_info_df["name"].tolist() if (not tx_info_df.empty and "name" in tx_info_df.columns) else []
    if "sales_source" not in existing_cols:
        conn.execute("ALTER TABLE sales_transactions ADD COLUMN sales_source TEXT DEFAULT 'Form / Sheet'")

    pic_cols_now = pic_info_df["name"].tolist() if (not pic_info_df.empty and "name" in pic_info_df.columns) else []
    for col_name, col_def in [
        ("active_from", "TEXT DEFAULT ''"),
        ("active_to", "TEXT DEFAULT ''"),
        ("rate_premium", "REAL NOT NULL DEFAULT 2500"),
        ("rate_medium", "REAL NOT NULL DEFAULT 1000"),
    ]:
        if col_name not in pic_cols_now:
            conn.execute(f"ALTER TABLE pic_master ADD COLUMN {col_name} {col_def}")

    pos_cols_now = pos_info_df["name"].tolist() if (not pos_info_df.empty and "name" in pos_info_df.columns) else []
    for col_name, col_def in [
        ("tx_date", "TEXT DEFAULT ''"),
        ("tx_month", "TEXT DEFAULT ''"),
        ("store_name", "TEXT DEFAULT ''"),
        ("item_code", "TEXT DEFAULT ''"),
        ("product_tier", "TEXT DEFAULT ''"),
        ("total_vol", "REAL DEFAULT 0"),
        ("salesperson", "TEXT DEFAULT ''"),
    ]:
        if col_name not in pos_cols_now:
            conn.execute(f"ALTER TABLE partner_pos_sales ADD COLUMN {col_name} {col_def}")

    existing_settings = set(sett_keys_df["setting_key"].tolist()) if (not sett_keys_df.empty and "setting_key" in sett_keys_df.columns) else set()
    default_settings = [
        ("usd_rate", "17500"),
        ("default_service_rp", "150000"),
        ("default_rate_premium", "2500"),
        ("default_rate_medium", "1000"),
        ("min_achv_pct", "100"),
    ]
    missing_settings = [(k, v) for k, v in default_settings if k not in existing_settings]
    if missing_settings:
        conn.executemany(
            "INSERT OR IGNORE INTO app_settings (setting_key, setting_value) VALUES (?, ?)",
            missing_settings
        )

    if int(sal_cnt_df.iloc[0]["cnt"]) == 0:
        conn.executemany(
            "INSERT INTO area_salaries (area_name, base_salary) VALUES (?, ?)",
            [
                ("SS EVENT JABO", 5600000.0),
                ("SS EVENT BALI", 4901798.0),
            ]
        )

    if int(pic_cnt_df.iloc[0]["cnt"]) == 0:
        conn.executemany(
            "INSERT INTO pic_master (pic_name, area_name, target_premium, target_medium, rate_premium, rate_medium, active_status, sales_aliases, active_from, active_to) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                ("Sutu Nur Oktaviani", "SS EVENT JABO", 750.0, 375.0, 2500.0, 1000.0, "Active", "SITI NUR OKTAVIA,SUTU NUR OKTAVIANI", "2026-10", ""),
                ("Risma Estriyana Clara Putri", "SS EVENT BALI", 750.0, 375.0, 2500.0, 1000.0, "Active", "RISMA ESTRIYANA CLARA PUTRI", "2026-10", ""),
            ]
        )

    if int(tier_cnt_df.iloc[0]["cnt"]) == 0:
        conn.executemany(
            "INSERT INTO incentive_tiers (tier_label, min_achv, incentive_pct) VALUES (?, ?, ?)",
            [
                ("< 80%", 0.0, 0.0),
                ("80% - 90%", 0.80, 0.20),
                ("90% - 100%", 0.90, 0.25),
                ("> 100%", 1.000001, 0.30),
            ]
        )

    if int(vr_cnt_df.iloc[0]["cnt"]) == 0:
        conn.executemany(
            "INSERT INTO voucher_rules (effective_from, min_spend_rp, voucher_unit_rp, max_voucher_rp, is_multiple, rule_note) VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("2025-01-01", 1000000.0, 50000.0, 500000.0, 1, "Initial Promo Rule (Rp 1.000.000 min spend)"),
                ("2027-01-02", 1500000.0, 50000.0, 500000.0, 1, "Updated Rule effective Jan 02, 2027 (Rp 1.500.000 min spend)"),
            ]
        )
    else:
        conn.execute(
            "UPDATE voucher_rules SET effective_from = '2027-01-02', rule_note = 'Updated Rule effective Jan 02, 2027 (Rp 1.500.000 min spend)' "
            "WHERE effective_from = '2027-01-02' AND min_spend_rp = 1500000.0"
        )

    conn.commit()
    missing_af_df = db_read_sql(
        "SELECT pic_name, sales_aliases FROM pic_master WHERE active_from IS NULL OR TRIM(active_from) = ''",
        conn
    )
    if not missing_af_df.empty:
        tx_rows = db_read_sql(
            "SELECT DISTINCT pic_name, tx_month FROM sales_transactions WHERE tx_month IS NOT NULL AND TRIM(tx_month) != ''",
            conn
        )
        updates_af = []
        for _, prow in missing_af_df.iterrows():
            p_name = _clean_str(prow["pic_name"])
            als = {p_name.upper()}
            for a in _clean_str(prow["sales_aliases"]).split(","):
                if a.strip():
                    als.add(a.strip().upper())
            if not tx_rows.empty:
                m_vals = tx_rows[tx_rows["pic_name"].fillna("").astype(str).str.strip().str.upper().isin(als)]["tx_month"]
                matched_months = sorted({str(m).strip()[:7] for m in m_vals if len(str(m).strip()) >= 7})
            else:
                matched_months = []
            inferred_start = matched_months[0] if matched_months else "2026-10"
            updates_af.append((inferred_start, p_name))
        if updates_af:
            conn.executemany("UPDATE pic_master SET active_from = ? WHERE pic_name = ?", updates_af)

    conn.execute("CREATE INDEX IF NOT EXISTS idx_tx_date ON sales_transactions(tx_date);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tx_month ON sales_transactions(tx_month);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tx_pic ON sales_transactions(pic_name);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tx_store ON sales_transactions(store_name);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tx_rcpt ON sales_transactions(no_receipt);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_pos_rcpt ON partner_pos_sales(rcpt_norm);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_vc_date ON voucher_claims(claim_date);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_vc_merchant ON voucher_claims(merchant);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_vc_rcpt ON voucher_claims(receipt_norm);")
    conn.commit()
    conn.close()

@st.cache_resource(show_spinner=False)
def ensure_db_initialized():
    init_db()
    return True

ensure_db_initialized()

# ==============================================================================
# VOUCHER CALCULATION & SECURITY FRAUD DETECTION ENGINE
# ==============================================================================
def get_applicable_voucher_rule(claim_date_str, rules_df):
    if rules_df.empty:
        return 1500000.0, 50000.0, 500000.0, 1
    r_sorted = rules_df.sort_values("effective_from", ascending=True).reset_index(drop=True)
    if not claim_date_str or str(claim_date_str).strip() == "":
        row = r_sorted.iloc[-1]
        return float(row["min_spend_rp"]), float(row["voucher_unit_rp"]), float(row["max_voucher_rp"]), int(row["is_multiple"])

    d_clean = str(claim_date_str)[:10]
    matched = r_sorted[r_sorted["effective_from"] <= d_clean]
    if matched.empty:
        row = r_sorted.iloc[0]
    else:
        row = matched.iloc[-1]
    return float(row["min_spend_rp"]), float(row["voucher_unit_rp"]), float(row["max_voucher_rp"]), int(row["is_multiple"])

def compute_single_voucher(sales_rp, min_spend, unit_rp, max_rp, is_multiple=1):
    if min_spend <= 0 or sales_rp < min_spend:
        return 0, 0.0
    if is_multiple:
        raw_qty = int(sales_rp // min_spend)
        max_qty = int(max_rp // unit_rp) if unit_rp > 0 else raw_qty
        final_qty = min(raw_qty, max_qty)
    else:
        final_qty = 1
    return final_qty, float(final_qty * unit_rp)

def normalize_claim_status(raw_status):
    if pd.isna(raw_status) or str(raw_status).strip() == "":
        return "Pending"
    s = str(raw_status).strip().lower()
    if s in ("done", "paid", "sent", "completed", "sudah", "selesai", "transferred"):
        return "Done"
    if "dup" in s or "ganda" in s:
        return "Duplicate"
    if "period" in s or "periode" in s or "reject" in s or "invalid" in s or "tolak" in s or "batal" in s:
        return "Rejected"
    return "Pending"

def recompute_voucher_security_and_values(df_claims, rules_df, sales_df=None, partner_pos_df=None):
    if df_claims.empty:
        return df_claims

    work = df_claims.copy()
    work["receipt_norm"] = work["receipt_norm"].fillna("").astype(str)
    work["ewallet_norm"] = work["ewallet_norm"].fillna("").astype(str)
    work["customer_phone"] = work["customer_phone"].fillna("").astype(str)

    rcpt_sales_map = {}
    if sales_df is not None and not sales_df.empty:
        s_tmp = sales_df.copy()
        s_tmp["r_norm"] = s_tmp["no_receipt"].apply(normalize_receipt_no)
        s_tmp["sales_rp"] = pd.to_numeric(s_tmp["sales_rp"], errors="coerce").fillna(0.0)
        s_tmp = s_tmp[(s_tmp["r_norm"] != "") & (s_tmp["sales_rp"] > 0)]
        if not s_tmp.empty:
            rcpt_sales_map = s_tmp.groupby("r_norm")["sales_rp"].sum().to_dict()

    pos_rcpt_map = {}
    if partner_pos_df is not None and not partner_pos_df.empty:
        p_tmp = partner_pos_df.copy()
        p_tmp["r_norm"] = p_tmp["rcpt_norm"].apply(normalize_receipt_no)
        p_tmp["amt_num"] = pd.to_numeric(p_tmp["amt_num"], errors="coerce").fillna(0.0)
        p_tmp = p_tmp[(p_tmp["r_norm"] != "") & (p_tmp["amt_num"] > 0)]
        if not p_tmp.empty:
            pos_rcpt_map = p_tmp.groupby("r_norm")["amt_num"].sum().to_dict()

    combined_rcpt_sales = dict(pos_rcpt_map)
    combined_rcpt_sales.update(rcpt_sales_map)

    calc_qtys = []
    calc_vals = []
    applied_mins = []
    updated_sales = []

    for _, r in work.iterrows():
        c_date = _clean_str(r.get("claim_date", ""))
        r_norm = _clean_str(r.get("receipt_norm", ""))
        s_val = _safe_float(r.get("sales_include_rp"), 0.0)
        if s_val <= 0 and r_norm:
            matched_sum = 0.0
            for tok in re.split(r"[,;/]+", r_norm):
                t = tok.strip()
                if not t:
                    continue
                if t in combined_rcpt_sales:
                    matched_sum += float(combined_rcpt_sales[t])
                elif len(t) >= 7:
                    partial_hits = [v for k, v in combined_rcpt_sales.items() if k.startswith(t) or t.startswith(k)]
                    if len(partial_hits) == 1:
                        matched_sum += float(partial_hits[0])
            if matched_sum > 0:
                s_val = matched_sum
        updated_sales.append(s_val)

        min_sp, unit_rp, max_rp, is_mult = get_applicable_voucher_rule(c_date, rules_df)
        applied_mins.append(min_sp)
        q, v = compute_single_voucher(s_val, min_sp, unit_rp, max_rp, is_mult)
        calc_qtys.append(q)
        calc_vals.append(v)

    work["sales_include_rp"] = updated_sales
    work["applied_min_spend_rp"] = applied_mins
    work["calculated_qty"] = calc_qtys
    work["calculated_voucher_rp"] = calc_vals

    work = work.sort_values("claim_timestamp", ascending=True).reset_index(drop=True)

    rcpt_counts = {}
    for val in work["receipt_norm"]:
        if not val:
            continue
        for token in re.split(r"[,;/]+", val):
            t = token.strip()
            if len(t) >= 5:
                rcpt_counts[t] = rcpt_counts.get(t, 0) + 1

    ew_counts = work[work["ewallet_norm"].str.len() >= 8]["ewallet_norm"].value_counts().to_dict()
    phone_counts = work[work["customer_phone"].str.len() >= 8]["customer_phone"].value_counts().to_dict()

    has_sales_db = bool(combined_rcpt_sales)

    flags_list = []
    for _, r in work.iterrows():
        row_flags = []
        r_norm = str(r["receipt_norm"])
        ew_norm = str(r["ewallet_norm"])
        ph_norm = str(r["customer_phone"])
        rec_spent = _safe_float(r["recorded_spent_rp"], 0.0)
        calc_v = _safe_float(r["calculated_voucher_rp"], 0.0)
        s_inc = _safe_float(r["sales_include_rp"], 0.0)

        has_dup_rcpt = False
        rcpt_tokens = [t.strip() for t in re.split(r"[,;/]+", r_norm) if len(t.strip()) >= 5] if r_norm else []
        for t in rcpt_tokens:
            if rcpt_counts.get(t, 0) > 1:
                has_dup_rcpt = True
                break
        if has_dup_rcpt:
            row_flags.append(f"Duplicate Receipt ({r['receipt_no']})")

        if len(ew_norm) >= 8 and ew_counts.get(ew_norm, 0) > 1:
            row_flags.append(f"Repeat E-Wallet ({ew_counts[ew_norm]}x)")

        if len(ph_norm) >= 8 and phone_counts.get(ph_norm, 0) > 1:
            row_flags.append(f"Repeat Phone ({phone_counts[ph_norm]}x)")

        if rec_spent > 500000:
            row_flags.append(f"Exceeds Max Cap (Rp {rec_spent:,.0f})")
        elif s_inc > 0 and rec_spent > 0 and abs(rec_spent - calc_v) >= 50000:
            row_flags.append(f"Rule Mismatch (Paid Rp {rec_spent:,.0f} vs Calc Rp {calc_v:,.0f})")

        if has_sales_db and rcpt_tokens:
            def token_verified(tok):
                if tok in combined_rcpt_sales:
                    return True
                if len(tok) >= 7:
                    return any(k.startswith(tok) or tok.startswith(k) for k in combined_rcpt_sales)
                return False
            if not any(token_verified(t) for t in rcpt_tokens):
                row_flags.append("Receipt Not in Sales DB")

        flags_list.append(" | ".join(row_flags) if row_flags else "Clean")

    work["fraud_flags"] = flags_list
    return work

def ingest_voucher_files(uploaded_files, mode="append"):
    ensure_db_initialized()
    conn = get_db_conn()
    rules_df, sales_df, pos_df_db = db_read_batch([
        ("SELECT * FROM voucher_rules", None),
        ("SELECT no_receipt, sales_rp FROM sales_transactions", None),
        ("SELECT rcpt_norm, amt_num FROM partner_pos_sales", None),
    ], conn)

    parts = []
    for uf in uploaded_files:
        raw, _ = smart_read_table(
            uf,
            preferred_sheets=["Form Responses 1", "Voucher", "Klaim"],
            key_headers=["Timestamp", "Nama", "Nomor Telepon", "Receipt No", "No Receipt", "Jenis E-Wallet", "Akun E-wallet"]
        )

        if raw.empty:
            continue

        cols_map = {str(c).strip().lower(): c for c in raw.columns}
        def pick(cands):
            for c in cands:
                if c.lower() in cols_map:
                    return raw[cols_map[c.lower()]]
            return pd.Series([""] * len(raw), index=raw.index)

        df = pd.DataFrame(index=raw.index)
        ts_parsed = smart_parse_timestamp(pick(["Timestamp", "Tanggal", "Date", "claim_timestamp"]))
        df["claim_timestamp"] = ts_parsed.dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
        df["claim_date"] = ts_parsed.dt.strftime("%Y-%m-%d").fillna("")
        df["claim_month"] = ts_parsed.dt.strftime("%Y-%m").fillna("")

        df["customer_name"] = pick(["Nama", "Customer Name", "Nama Customer", "customer_name"]).fillna("").astype(str).str.strip()
        df["customer_phone"] = pick(["Nomor Telepon", "No Telepon", "No HP", "Phone", "Customer Number", "customer_phone"]).apply(clean_phone)
        em1 = pick(["Email", "customer_email"]).fillna("").astype(str).str.strip()
        em2 = pick(["Email Address"]).fillna("").astype(str).str.strip()
        df["customer_email"] = np.where(em1 != "", em1, em2)

        df["receipt_link"] = pick(["Bukti Foto Struk", "Receipt Link", "Bukti Struk", "receipt_link"]).fillna("").astype(str).str.strip()
        st1 = pick(["Nama Store", "Store Name", "Toko", "store_name"]).fillna("").astype(str).str.strip()
        st2 = pick(["Nama Store 2"]).fillna("").astype(str).str.strip()
        df["store_name"] = np.where(st1 != "", st1, st2)

        df["receipt_no"] = pick(["Receipt No", "No Receipt", "No. Receipt", "No Struk", "receipt_no"]).fillna("").astype(str).str.strip()
        df["receipt_norm"] = df["receipt_no"].apply(normalize_receipt_no)
        df["merchant"] = pick(["Jenis E-Wallet", "Merchant", "E-Wallet", "merchant"]).apply(normalize_merchant_name)
        df["ewallet_account"] = pick(["Akun E-wallet", "Akun E-Wallet", "Nomor E-Wallet", "E-Wallet Account", "ewallet_account"]).fillna("").astype(str).str.strip()
        df["ewallet_norm"] = df["ewallet_account"].apply(normalize_ewallet_account)
        df["account_holder_name"] = pick(["Nama Akun", "Nama Akun E-Wallet", "Account Name", "account_holder_name"]).fillna("").astype(str).str.strip()

        df["sales_include_rp"] = pick(["Sales Include", "Total Belanja", "Sales (Rp)", "Sales", "Amount", "sales_include_rp"]).apply(parse_numeric_idr)
        df["recorded_qty"] = pick(["Voucher Qty", "Qty Voucher", "recorded_qty"]).apply(parse_numeric_idr)
        df["recorded_spent_rp"] = pick(["Voucher Spent", "Nominal Voucher", "Voucher (Rp)", "recorded_spent_rp"]).apply(parse_numeric_idr)
        df["claim_status"] = pick(["Status", "Status Klaim", "claim_status"]).apply(normalize_claim_status)
        df["note"] = pick(["Note", "Notes", "Keterangan", "note"]).fillna("").astype(str).str.strip()

        df = df[(df["claim_timestamp"] != "") | (df["customer_name"] != "") | (df["receipt_no"] != "")].copy()
        if not df.empty:
            parts.append(df)

    if not parts:
        conn.close()
        return 0, 0

    new_df = pd.concat(parts, ignore_index=True)

    def make_fp(r):
        raw_fp = f"{r['claim_timestamp']}|{r['customer_phone']}|{r['receipt_norm']}|{r['ewallet_norm']}"
        return hashlib.sha256(raw_fp.encode("utf-8")).hexdigest()[:24]

    new_df["fingerprint"] = new_df.apply(make_fp, axis=1)
    new_df = new_df.drop_duplicates(subset=["fingerprint"], keep="last").reset_index(drop=True)
    new_df["claim_id"] = ["VC-" + fp[:12].upper() for fp in new_df["fingerprint"]]

    if mode == "replace":
        combined = new_df.copy()
    else:
        existing = db_read_sql("SELECT * FROM voucher_claims", conn)
        if existing.empty:
            combined = new_df.copy()
        else:
            new_by_fp = new_df.set_index("fingerprint").to_dict("index")
            for idx, r in existing.iterrows():
                fp = r["fingerprint"]
                if fp in new_by_fp:
                    nr = new_by_fp[fp]
                    if _safe_float(nr.get("sales_include_rp")) > 0:
                        existing.at[idx, "sales_include_rp"] = _safe_float(nr["sales_include_rp"])
                    if _clean_str(nr.get("receipt_no")):
                        existing.at[idx, "receipt_no"] = _clean_str(nr["receipt_no"])
                        existing.at[idx, "receipt_norm"] = _clean_str(nr["receipt_norm"])
                    if _safe_float(r.get("recorded_spent_rp")) <= 0 and _safe_float(nr.get("recorded_spent_rp")) > 0:
                        existing.at[idx, "recorded_spent_rp"] = _safe_float(nr["recorded_spent_rp"])
                    if (_clean_str(r.get("claim_status")) or "Pending") == "Pending" and (_clean_str(nr.get("claim_status")) or "Pending") != "Pending":
                        existing.at[idx, "claim_status"] = _clean_str(nr["claim_status"])
            existing_fps = set(existing["fingerprint"].tolist())
            fresh_only = new_df[~new_df["fingerprint"].isin(existing_fps)].copy()
            combined = pd.concat([existing, fresh_only], ignore_index=True)

    final_df = recompute_voucher_security_and_values(combined, rules_df, sales_df=sales_df, partner_pos_df=pos_df_db)

    mask_done_zero = (final_df["claim_status"] == "Done") & (pd.to_numeric(final_df["recorded_spent_rp"], errors="coerce").fillna(0) <= 0)
    final_df.loc[mask_done_zero, "recorded_spent_rp"] = final_df.loc[mask_done_zero, "calculated_voucher_rp"]
    mask_qty_zero = (final_df["claim_status"] == "Done") & (pd.to_numeric(final_df["recorded_qty"], errors="coerce").fillna(0) <= 0)
    final_df.loc[mask_qty_zero, "recorded_qty"] = final_df.loc[mask_qty_zero, "calculated_qty"]

    db_to_sql(final_df, "voucher_claims", conn, if_exists="replace", index=False)
    total_cnt = int(conn.execute("SELECT COUNT(*) FROM voucher_claims").fetchone()[0])
    conn.commit()
    conn.close()
    return len(new_df), total_cnt

# ==============================================================================
# PARTNER POS LOOKUP & AUTO-RECONCILIATION ENGINE
# ==============================================================================
def build_partner_pos_lookup(partner_files):
    parts = []
    for pf in partner_files:
        df_p, _ = smart_read_table(
            pf,
            preferred_sheets=["Sales Detail", "Detail", "POS", "Sales"],
            key_headers=["Receipt No", "No. Receipt", "Receipt", "No Struk", "Item Name", "Amount Include Sales", "Sales (Rp)", "Net Sales"]
        )

        if df_p.empty:
            continue

        cols_map = {str(c).strip().lower(): c for c in df_p.columns}
        def pick_col(cands):
            for c in cands:
                if c.lower() in cols_map:
                    return df_p[cols_map[c.lower()]]
            return None

        s_rcpt = pick_col(["Receipt No", "No. Receipt", "No Receipt", "Receipt", "No Struk", "Transaction No", "Invoice No", "no_receipt"])
        s_item = pick_col(["Item Name", "Product", "Product Name", "Description", "Nama Produk", "item_name"])
        s_amt = pick_col(["Amount Include Sales", "Amount Inc Sales", "Sales Include", "Sales (Rp)", "Amount", "Net Sales", "Gross Sales", "Total Amount", "Total"])
        s_qty = pick_col(["Qty", "Quantity", "qty"])
        s_date = pick_col(["Receipt Date", "Transaction Date", "Date", "Tanggal"])
        s_store = pick_col(["Name", "Store Name", "Store", "Toko"])
        s_icode = pick_col(["Item No", "Item No ", "Item Code", "Kode Item"])
        s_tier = pick_col(["Type Sub Function", "Tier", "Product Tier"])
        s_vol = pick_col(["Volume", "Vol"])
        s_tvol = pick_col(["Total Volume", "Total Vol"])
        s_spg = pick_col(["Salescode Name", "Salesperson", "SPG"])

        if s_rcpt is None or s_amt is None:
            raise ValueError(
                f"File '{pf.name}' is missing required Partner POS columns: 'Receipt No' or 'Amount Include Sales'."
            )

        dt_parsed = smart_parse_timestamp(s_date) if s_date is not None else pd.Series([pd.NaT] * len(df_p))
        sub = pd.DataFrame({
            "receipt_no_raw": s_rcpt.fillna("").astype(str).str.strip(),
            "rcpt_norm": s_rcpt.apply(normalize_receipt_no),
            "item_raw": s_item.fillna("").astype(str).str.strip() if s_item is not None else "DAVIES ITEM",
            "amt_num": s_amt.apply(parse_numeric_idr),
            "qty_num": pd.to_numeric(s_qty, errors="coerce").fillna(1.0) if s_qty is not None else 1.0,
            "tx_date": dt_parsed.dt.strftime("%Y-%m-%d").fillna(""),
            "tx_month": dt_parsed.dt.strftime("%Y-%m").fillna(""),
            "store_name": s_store.fillna("").astype(str).str.strip() if s_store is not None else "",
            "item_code": s_icode.fillna("").astype(str).str.strip() if s_icode is not None else "",
            "tier_raw": s_tier.fillna("").astype(str).str.strip() if s_tier is not None else "",
            "vol_raw": pd.to_numeric(s_vol, errors="coerce") if s_vol is not None else np.nan,
            "tvol_raw": pd.to_numeric(s_tvol, errors="coerce") if s_tvol is not None else np.nan,
            "salesperson": s_spg.fillna("").astype(str).str.strip() if s_spg is not None else "",
        })

        sub = sub[sub["rcpt_norm"] != ""].copy()
        if not sub.empty:
            davies_rcpts = set(sub[sub["item_raw"].str.upper().str.contains("DAVIES", na=False)]["rcpt_norm"])
            if davies_rcpts:
                sub = sub[(sub["item_raw"].str.upper().str.contains("DAVIES", na=False)) | (~sub["rcpt_norm"].isin(davies_rcpts))].copy()
            sub["fam"] = sub["item_raw"].apply(normalize_product_family)
            sub["base"] = sub["item_raw"].apply(extract_base_code)
            vol_parsed = sub["item_raw"].apply(parse_volume_from_product)
            sub["vol"] = np.where(sub["vol_raw"].notna() & (sub["vol_raw"] > 0), sub["vol_raw"], vol_parsed)
            sub["total_vol"] = np.where(sub["tvol_raw"].notna() & (sub["tvol_raw"] != 0), sub["tvol_raw"], sub["vol"] * sub["qty_num"])
            tier_auto = sub["item_raw"].apply(classify_product_tier)
            sub["product_tier"] = np.where(sub["tier_raw"].isin(["Premium", "Medium"]), sub["tier_raw"], tier_auto)
            parts.append(sub)

    if not parts:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()

    pos_new = pd.concat(parts, ignore_index=True)

    conn = get_db_conn()
    pos_new["pos_id"] = [
        hashlib.sha256(f"{r['rcpt_norm']}|{r['item_raw']}|{r['amt_num']}|{r['qty_num']}|{idx}".encode("utf-8")).hexdigest()[:24]
        for idx, r in pos_new.iterrows()
    ]
    existing_pos = db_read_sql("SELECT * FROM partner_pos_sales", conn)
    if existing_pos.empty:
        pos_all = pos_new.copy()
    else:
        refreshed_rcpts = set(pos_new["rcpt_norm"].unique())
        kept_old = existing_pos[~existing_pos["rcpt_norm"].isin(refreshed_rcpts)].copy()
        pos_all = pd.concat([kept_old, pos_new], ignore_index=True)

    save_cols = [
        "pos_id", "rcpt_norm", "receipt_no_raw", "item_raw", "fam", "base", "vol",
        "amt_num", "qty_num", "tx_date", "tx_month", "store_name", "item_code",
        "product_tier", "total_vol", "salesperson"
    ]
    db_to_sql(pos_all[save_cols], "partner_pos_sales", conn, if_exists="replace", index=False)
    conn.commit()
    conn.close()

    exact_base, family_vol, rcpt_only = build_lookup_from_pos_df(pos_all)
    return exact_base, family_vol, rcpt_only, pos_all

def build_lookup_from_pos_df(pos_all):
    if pos_all is None or pos_all.empty:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
    exact_base = (
        pos_all.groupby(["rcpt_norm", "fam", "base", "vol"], as_index=False)
        .agg(
            pos_amt=("amt_num", "sum"),
            pos_qty=("qty_num", "sum"),
            pos_items=("item_raw", lambda x: " | ".join(sorted(set(x))))
        )
    )
    family_vol = (
        pos_all.groupby(["rcpt_norm", "fam", "vol"], as_index=False)
        .agg(
            pos_amt=("amt_num", "sum"),
            pos_qty=("qty_num", "sum"),
            pos_items=("item_raw", lambda x: " | ".join(sorted(set(x))))
        )
    )
    rcpt_only = (
        pos_all.groupby(["rcpt_norm"], as_index=False)
        .agg(
            pos_amt=("amt_num", "sum"),
            pos_qty=("qty_num", "sum"),
            pos_items=("item_raw", lambda x: " | ".join(sorted(set(x))))
        )
    )
    return exact_base, family_vol, rcpt_only

def apply_partner_sales_matching(df_tx, exact_base_df, family_vol_df, rcpt_only_df=None, overwrite_existing=False):
    if df_tx.empty or (exact_base_df.empty and family_vol_df.empty):
        return df_tx, 0

    work = df_tx.copy()
    work["rcpt_norm"] = work["no_receipt"].apply(normalize_receipt_no)
    work["fam"] = work["product"].apply(normalize_product_family)
    work["base"] = work["product"].apply(extract_base_code)
    work["vol"] = pd.to_numeric(work["unit_volume"], errors="coerce").fillna(0.0)
    work["qty_num"] = pd.to_numeric(work["quantity"], errors="coerce").fillna(1.0)
    work["curr_sales"] = pd.to_numeric(work["sales_rp"], errors="coerce").fillna(0.0)

    work["grp_qty_exact"] = work.groupby(["rcpt_norm", "fam", "base", "vol"])["qty_num"].transform("sum")
    work["grp_qty_fam"] = work.groupby(["rcpt_norm", "fam", "vol"])["qty_num"].transform("sum")
    work["grp_vol_rcpt"] = work.groupby(["rcpt_norm"])["vol"].transform(lambda s: (s * work.loc[s.index, "qty_num"]).sum())
    work["grp_cnt_rcpt"] = work.groupby(["rcpt_norm"])["qty_num"].transform("count")

    m1 = work.merge(
        exact_base_df.rename(columns={"pos_amt": "amt_m1", "pos_items": "items_m1"}),
        on=["rcpt_norm", "fam", "base", "vol"],
        how="left"
    )

    m2 = m1.merge(
        family_vol_df.rename(columns={"pos_amt": "amt_m2", "pos_items": "items_m2"}),
        on=["rcpt_norm", "fam", "vol"],
        how="left"
    )

    if rcpt_only_df is not None and not rcpt_only_df.empty:
        m3 = m2.merge(
            rcpt_only_df.rename(columns={"pos_amt": "amt_m3", "pos_items": "items_m3"}),
            on=["rcpt_norm"],
            how="left"
        )
    else:
        m3 = m2.copy()
        m3["amt_m3"] = np.nan

    updated_count = 0
    new_sales = []
    new_sources = []

    for _, r in m3.iterrows():
        curr_val = float(r["curr_sales"])
        curr_src = _clean_str(r.get("sales_source", "Form / Sheet")) or "Form / Sheet"

        if not overwrite_existing and curr_val > 0:
            new_sales.append(curr_val)
            new_sources.append(curr_src)
            continue

        matched_val = None
        if pd.notna(r["amt_m1"]) and float(r["amt_m1"]) > 0 and r["base"] != "":
            ratio = (r["qty_num"] / r["grp_qty_exact"]) if r["grp_qty_exact"] > 0 else 1.0
            matched_val = round(float(r["amt_m1"]) * ratio, 0)
        elif pd.notna(r["amt_m2"]) and float(r["amt_m2"]) > 0:
            ratio = (r["qty_num"] / r["grp_qty_fam"]) if r["grp_qty_fam"] > 0 else 1.0
            matched_val = round(float(r["amt_m2"]) * ratio, 0)
        elif pd.notna(r["amt_m3"]) and float(r["amt_m3"]) > 0 and r["rcpt_norm"] != "":
            row_vol = float(r["vol"]) * float(r["qty_num"])
            if float(r["grp_vol_rcpt"]) > 0 and row_vol > 0:
                ratio = row_vol / float(r["grp_vol_rcpt"])
            else:
                ratio = 1.0 / max(1.0, float(r["grp_cnt_rcpt"]))
            matched_val = round(float(r["amt_m3"]) * ratio, 0)

        if (matched_val is None or matched_val <= 0) and len(str(r["rcpt_norm"])) >= 7 and not family_vol_df.empty:
            tail6 = str(r["rcpt_norm"])[-6:]
            cand_f = family_vol_df[
                (family_vol_df["rcpt_norm"].str.endswith(tail6)) &
                (family_vol_df["fam"] == r["fam"]) &
                (np.isclose(family_vol_df["vol"], float(r["vol"]), atol=0.1))
            ]
            if len(cand_f) == 1 and float(cand_f.iloc[0]["pos_amt"]) > 0:
                pos_q = float(cand_f.iloc[0]["pos_qty"]) or 1.0
                ratio = min(1.0, float(r["qty_num"]) / pos_q) if pos_q > 0 else 1.0
                matched_val = round(float(cand_f.iloc[0]["pos_amt"]) * ratio, 0)

        if matched_val is not None and matched_val > 0:
            new_sales.append(matched_val)
            new_sources.append("Partner POS Matched")
            updated_count += 1
        else:
            new_sales.append(curr_val)
            new_sources.append(curr_src)

    work["sales_rp"] = new_sales
    work["sales_source"] = new_sources
    drop_helpers = ["rcpt_norm", "fam", "base", "vol", "qty_num", "curr_sales", "grp_qty_exact", "grp_qty_fam", "grp_vol_rcpt", "grp_cnt_rcpt"]
    work = work.drop(columns=[c for c in drop_helpers if c in work.columns])
    return work, updated_count

def reconcile_db_with_partner_files(partner_files, overwrite_existing=False):
    ensure_db_initialized()
    exact_base_df, family_vol_df, rcpt_only_df, pos_all_df = build_partner_pos_lookup(partner_files)
    if exact_base_df.empty and family_vol_df.empty and rcpt_only_df.empty:
        return 0, 0

    conn = get_db_conn()
    tx_df, rules_df, vc_df = db_read_batch([
        ("SELECT * FROM sales_transactions", None),
        ("SELECT * FROM voucher_rules", None),
        ("SELECT * FROM voucher_claims", None),
    ], conn)
    matched_cnt = 0

    if not tx_df.empty:
        updated_df, matched_cnt = apply_partner_sales_matching(
            tx_df, exact_base_df, family_vol_df, rcpt_only_df=rcpt_only_df, overwrite_existing=overwrite_existing
        )
        if matched_cnt > 0:
            old_rp = pd.to_numeric(tx_df["sales_rp"], errors="coerce").fillna(0.0).tolist()
            old_src = tx_df["sales_source"].fillna("").astype(str).tolist()
            updates = []
            for idx, r in updated_df.reset_index(drop=True).iterrows():
                nrp = _safe_float(r["sales_rp"], 0.0)
                nsrc = _clean_str(r["sales_source"]) or "Form / Sheet"
                if abs(nrp - old_rp[idx]) > 1e-6 or nsrc != old_src[idx]:
                    updates.append((nrp, nsrc, str(r["tx_id"])))
            if updates:
                conn.executemany(
                    "UPDATE sales_transactions SET sales_rp = ?, sales_source = ? WHERE tx_id = ?",
                    updates
                )
                conn.commit()
    else:
        updated_df = tx_df

    if not vc_df.empty:
        recomp = recompute_voucher_security_and_values(vc_df, rules_df, sales_df=updated_df, partner_pos_df=pos_all_df)
        db_to_sql(recomp, "voucher_claims", conn, if_exists="replace", index=False)
        conn.commit()

    still_missing = int(conn.execute("SELECT COUNT(*) FROM sales_transactions WHERE sales_rp IS NULL OR sales_rp <= 0").fetchone()[0])
    conn.close()
    return matched_cnt, still_missing

# ==============================================================================
# EXCEL / CSV INGESTION & MERGE ENGINE (SALES)
# ==============================================================================
def ingest_sales_files(uploaded_files, partner_files=None, mode="append", overwrite_existing_sales=False):
    ensure_db_initialized()
    all_parts = []

    for uf in uploaded_files:
        raw_df, _ = smart_read_table(
            uf,
            preferred_sheets=["SALES", "Form Responses 1", "Sales Data", "Data"],
            key_headers=["Timestamp", "Name", "Store Name", "Customer Name", "Product", "No. Receipt", "Receipt No", "Quantity"]
        )

        if raw_df.empty:
            continue

        cols_map = {str(c).strip().lower(): c for c in raw_df.columns}
        def pick(cands):
            for c in cands:
                if c.lower() in cols_map:
                    return raw_df[cols_map[c.lower()]]
            return pd.Series([""] * len(raw_df), index=raw_df.index)

        df = pd.DataFrame(index=raw_df.index)
        ts_parsed = smart_parse_timestamp(pick(["Timestamp", "Tanggal", "Date", "tx_timestamp"]))
        df["tx_timestamp"] = ts_parsed.dt.strftime("%Y-%m-%d %H:%M:%S").fillna("")
        df["tx_date"] = ts_parsed.dt.strftime("%Y-%m-%d").fillna("")
        df["tx_month"] = ts_parsed.dt.strftime("%Y-%m").fillna("")

        df["pic_name"] = pick(["Name", "Nama PIC", "PIC", "pic_name"]).fillna("").astype(str).str.strip()
        df["store_name"] = pick(["Store Name", "Store", "Toko", "store_name"]).fillna("").astype(str).str.strip()
        df["customer_name"] = pick(["Customer Name", "Customer", "Nama Customer", "customer_name"]).fillna("").astype(str).str.strip()
        df["customer_email"] = pick(["Customer Email", "Email", "customer_email"]).fillna("").astype(str).str.strip()
        df["customer_phone"] = pick(["Customer Number", "Phone", "No HP", "customer_phone"]).apply(clean_phone)
        df["customer_type"] = pick(["Customer Type", "Segment", "customer_type"]).fillna("").astype(str).str.strip()
        df["item_code"] = pick(["Item Code", "Kode Item", "item_code"]).fillna("").astype(str).str.strip()
        df["product"] = pick(["Product", "Item Name", "Produk", "product"]).fillna("").astype(str).str.strip()
        df["color_code"] = pick(["Color Code", "Kode Warna", "color_code"]).fillna("").astype(str).str.strip()
        df["quantity"] = pd.to_numeric(pick(["Quantity", "Qty", "quantity"]), errors="coerce").fillna(1.0)
        df["no_receipt"] = pick(["No. Receipt", "Receipt No", "No Struk", "no_receipt"]).fillna("").astype(str).str.strip()
        df["receipt_link"] = pick(["Receipt", "Receipt Link", "Bukti Struk", "receipt_link"]).fillna("").astype(str).str.strip()
        df["gift"] = pick(["Gift", "Hadiah", "gift"]).fillna("").astype(str).str.strip()

        u_vol_raw = pd.to_numeric(pick(["Vol", "Unit Volume", "unit_volume"]), errors="coerce")
        u_vol_parsed = df["product"].apply(parse_volume_from_product)
        df["unit_volume"] = np.where((u_vol_raw.notna()) & (u_vol_raw > 0), u_vol_raw, u_vol_parsed)

        t_vol_raw = pd.to_numeric(pick(["Total Vol", "Total Volume", "total_volume"]), errors="coerce")
        df["total_volume"] = np.where((t_vol_raw.notna()) & (t_vol_raw > 0), t_vol_raw, df["unit_volume"] * df["quantity"])

        sales_raw = pick(["Sales (Rp)", "Sales", "Amount", "sales_rp"]).apply(parse_numeric_idr)
        df["sales_rp"] = sales_raw
        df["sales_source"] = np.where(df["sales_rp"] > 0, "Form / Sheet", "Missing")

        tier_raw = pick(["Tier", "Product Tier", "product_tier"]).fillna("").astype(str).str.strip()
        tier_auto = df["product"].apply(classify_product_tier)
        df["product_tier"] = np.where(tier_raw.isin(["Premium", "Medium"]), tier_raw, tier_auto)

        df = df[(df["product"] != "") | (df["no_receipt"] != "") | (df["customer_name"] != "")].copy()
        summary_pat = r"^(TOTAL|GRAND TOTAL|SUBTOTAL|JUMLAH)$"
        df = df[
            ~df["product"].str.strip().str.upper().str.match(summary_pat, na=False) &
            ~df["customer_name"].str.strip().str.upper().str.match(summary_pat, na=False) &
            ~df["pic_name"].str.strip().str.upper().str.match(summary_pat, na=False)
        ].copy()
        if not df.empty:
            all_parts.append(df)

    if not all_parts:
        return 0, 0, 0, 0, 0

    new_df = pd.concat(all_parts, ignore_index=True)

    pos_batch_cnt = 0
    if partner_files:
        exact_base_df, family_vol_df, rcpt_only_df, _ = build_partner_pos_lookup(partner_files)
        new_df, pos_batch_cnt = apply_partner_sales_matching(
            new_df, exact_base_df, family_vol_df, rcpt_only_df=rcpt_only_df, overwrite_existing=overwrite_existing_sales
        )
    else:
        conn_pos_chk = get_db_conn()
        pos_existing_all = db_read_sql("SELECT * FROM partner_pos_sales", conn_pos_chk)
        conn_pos_chk.close()
        if not pos_existing_all.empty:
            eb_db, fv_db, ro_db = build_lookup_from_pos_df(pos_existing_all)
            new_df, pos_batch_cnt = apply_partner_sales_matching(
                new_df, eb_db, fv_db, rcpt_only_df=ro_db, overwrite_existing=overwrite_existing_sales
            )

    def make_fp(r):
        rcpt_part = normalize_receipt_no(r['no_receipt'])
        prod_part = re.sub(r"\s+", " ", _clean_str(r['product']).upper())
        col_part = re.sub(r"\s+", " ", _clean_str(r['color_code']).upper())
        qty_part = f"{_safe_float(r['quantity'], 0.0):.2f}"
        if not rcpt_part:
            dt_part = _clean_str(r['tx_date']) or _clean_str(r['tx_timestamp'])[:10]
            raw_s = f"{dt_part}|{prod_part}|{col_part}|{qty_part}"
        else:
            raw_s = f"{rcpt_part}|{prod_part}|{col_part}|{qty_part}"
        return hashlib.sha256(raw_s.encode("utf-8")).hexdigest()[:24]

    new_df["fingerprint"] = new_df.apply(make_fp, axis=1)
    new_df = new_df.drop_duplicates(subset=["fingerprint"], keep="last").reset_index(drop=True)
    new_df["tx_id"] = ["TX-" + fp[:12].upper() for fp in new_df["fingerprint"]]

    conn = get_db_conn()
    added_cnt = 0
    upd_ex_cnt = 0

    if mode == "replace":
        db_to_sql(new_df, "sales_transactions", conn, if_exists="replace", index=False)
        added_cnt = len(new_df)
    else:
        existing_df = deduplicate_sales_table(conn)
        ex_map = existing_df.set_index("fingerprint").to_dict("index") if not existing_df.empty else {}
        to_insert = []
        updates = []
        for _, r in new_df.iterrows():
            fp = r["fingerprint"]
            if fp not in ex_map:
                to_insert.append(r)
            else:
                old_rp = _safe_float(ex_map[fp]["sales_rp"], 0.0)
                new_rp = _safe_float(r["sales_rp"], 0.0)
                if new_rp > 0 and (overwrite_existing_sales or old_rp <= 0):
                    updates.append((new_rp, _clean_str(r["sales_source"]) or "Form / Sheet", str(ex_map[fp]["tx_id"])))
        if updates:
            conn.executemany(
                "UPDATE sales_transactions SET sales_rp = ?, sales_source = ? WHERE tx_id = ?",
                updates
            )
            upd_ex_cnt = len(updates)
        if to_insert:
            ins_df = pd.DataFrame(to_insert)[list(new_df.columns)]
            db_to_sql(ins_df, "sales_transactions", conn, if_exists="append", index=False)
            added_cnt = len(to_insert)

    conn.commit()
    rules_df, vc_df, all_sales_now, all_pos_now = db_read_batch([
        ("SELECT * FROM voucher_rules", None),
        ("SELECT * FROM voucher_claims", None),
        ("SELECT no_receipt, sales_rp FROM sales_transactions", None),
        ("SELECT rcpt_norm, amt_num FROM partner_pos_sales", None),
    ], conn)
    if not vc_df.empty:
        recomp = recompute_voucher_security_and_values(vc_df, rules_df, sales_df=all_sales_now, partner_pos_df=all_pos_now)
        db_to_sql(recomp, "voucher_claims", conn, if_exists="replace", index=False)

    total_cnt = int(len(all_sales_now))
    still_miss = int((pd.to_numeric(all_sales_now["sales_rp"], errors="coerce").fillna(0.0) <= 0).sum()) if not all_sales_now.empty else 0
    conn.commit()
    conn.close()
    return added_cnt, upd_ex_cnt, pos_batch_cnt, total_cnt, still_miss

# ==============================================================================
# INCENTIVE & DATA LOADERS
# ==============================================================================
def deduplicate_sales_table(conn):
    tx_df = db_read_sql("SELECT * FROM sales_transactions", conn)
    if tx_df.empty:
        return tx_df

    def canonical_key(r):
        rcpt_part = normalize_receipt_no(r.get('no_receipt'))
        prod_part = re.sub(r"\s+", " ", _clean_str(r.get('product')).upper())
        col_part = re.sub(r"\s+", " ", _clean_str(r.get('color_code')).upper())
        qty_part = f"{_safe_float(r.get('quantity'), 0.0):.2f}"
        if not rcpt_part:
            dt_part = _clean_str(r.get('tx_date')) or _clean_str(r.get('tx_timestamp'))[:10]
            raw_s = f"{dt_part}|{prod_part}|{col_part}|{qty_part}"
        else:
            raw_s = f"{rcpt_part}|{prod_part}|{col_part}|{qty_part}"
        return hashlib.sha256(raw_s.encode("utf-8")).hexdigest()[:24]

    tx_df["_canon_fp"] = tx_df.apply(canonical_key, axis=1)
    tx_df["_sales_num"] = pd.to_numeric(tx_df["sales_rp"], errors="coerce").fillna(0.0)
    tx_df["_has_rp"] = (tx_df["_sales_num"] > 0).astype(int)
    tx_df = tx_df.sort_values(["_has_rp", "_sales_num", "tx_timestamp"], ascending=[False, False, False])
    deduped = tx_df.drop_duplicates(subset=["_canon_fp"], keep="first").copy()

    if len(deduped) < len(tx_df):
        deduped["fingerprint"] = deduped["_canon_fp"]
        deduped = deduped.drop(columns=["_canon_fp", "_sales_num", "_has_rp"])
        db_to_sql(deduped, "sales_transactions", conn, if_exists="replace", index=False)
        conn.commit()
    else:
        deduped = deduped.drop(columns=["_canon_fp", "_sales_num", "_has_rp"])

    return deduped.sort_values(["tx_date", "tx_timestamp"], ascending=[False, False]).reset_index(drop=True)

@st.cache_data(ttl=300, show_spinner=False)
def load_all_tables():
    ensure_db_initialized()
    conn = get_db_conn()
    tx_df, sal_df, pic_df, tier_df, rules_df, voucher_df, cost_df, settings_df = db_read_batch([
        ("SELECT * FROM sales_transactions ORDER BY tx_date DESC, tx_timestamp DESC", None),
        ("SELECT * FROM area_salaries ORDER BY area_name", None),
        ("SELECT * FROM pic_master ORDER BY area_name, pic_name", None),
        ("SELECT * FROM incentive_tiers ORDER BY min_achv ASC", None),
        ("SELECT * FROM voucher_rules ORDER BY effective_from ASC", None),
        ("SELECT * FROM voucher_claims ORDER BY claim_timestamp DESC", None),
        ("SELECT * FROM event_cost_ledger ORDER BY tx_month DESC, area_name ASC", None),
        ("SELECT setting_key, setting_value FROM app_settings", None),
    ], conn)
    conn.close()

    s_map = dict(zip(settings_df["setting_key"], settings_df["setting_value"])) if not settings_df.empty else {}
    if not pic_df.empty:
        for idx, pr in pic_df.iterrows():
            af_val = _clean_str(pr.get("active_from"))
            if not af_val:
                als = {_clean_str(pr["pic_name"]).upper()}
                for a in _clean_str(pr.get("sales_aliases")).split(","):
                    if a.strip():
                        als.add(a.strip().upper())
                if not tx_df.empty:
                    m_tx = tx_df[tx_df["pic_name"].fillna("").astype(str).str.strip().str.upper().isin(als)]["tx_month"].dropna()
                    m_tx = sorted([str(x)[:7] for x in m_tx if len(str(x).strip()) >= 7])
                    pic_df.at[idx, "active_from"] = m_tx[0] if m_tx else "2026-10"
                else:
                    pic_df.at[idx, "active_from"] = "2026-10"
        if "rate_premium" not in pic_df.columns:
            pic_df["rate_premium"] = float(s_map.get("default_rate_premium", 2500.0))
        else:
            pic_df["rate_premium"] = pd.to_numeric(pic_df["rate_premium"], errors="coerce").fillna(float(s_map.get("default_rate_premium", 2500.0)))
        if "rate_medium" not in pic_df.columns:
            pic_df["rate_medium"] = float(s_map.get("default_rate_medium", 1000.0))
        else:
            pic_df["rate_medium"] = pd.to_numeric(pic_df["rate_medium"], errors="coerce").fillna(float(s_map.get("default_rate_medium", 1000.0)))
    usd_rate = float(s_map.get("usd_rate", 17500.0))
    def_service = float(s_map.get("default_service_rp", 150000.0))
    min_achv_pct = float(s_map.get("min_achv_pct", 100.0))
    return tx_df, sal_df, pic_df, tier_df, rules_df, voucher_df, cost_df, usd_rate, def_service, min_achv_pct

@st.cache_data(ttl=300, show_spinner=False)
def load_pos_table():
    ensure_db_initialized()
    conn = get_db_conn()
    df_p = db_read_sql("SELECT * FROM partner_pos_sales ORDER BY tx_date DESC", conn)
    conn.close()
    return df_p

def compute_incentive_summary(tx_sub, sal_df, pic_df, tier_df=None, num_months=1, min_achv_pct=100.0):
    sal_map = dict(zip(sal_df["area_name"], sal_df["base_salary"])) if sal_df is not None and not sal_df.empty else {}
    min_ratio = float(min_achv_pct) / 100.0

    rows = []
    for _, p in pic_df.iterrows():
        official_name = _clean_str(p["pic_name"])
        area = _clean_str(p["area_name"])
        base_sal = _safe_float(sal_map.get(area, 0.0), 0.0)
        t_prem = _safe_float(p["target_premium"], 750.0) * num_months
        t_med = _safe_float(p["target_medium"], 375.0) * num_months
        t_tot = t_prem + t_med
        r_prem = _safe_float(p.get("rate_premium", 2500.0), 2500.0) or 2500.0
        r_med = _safe_float(p.get("rate_medium", 1000.0), 1000.0) or 1000.0

        aliases = {official_name.upper()}
        for a in _clean_str(p.get("sales_aliases", "")).split(","):
            if a.strip():
                aliases.add(a.strip().upper())

        if tx_sub.empty:
            p_tx = tx_sub
        else:
            p_tx = tx_sub[tx_sub["pic_name"].fillna("").astype(str).str.upper().str.strip().isin(aliases)]

        achv_prem = float(pd.to_numeric(p_tx[p_tx["product_tier"] == "Premium"]["total_volume"], errors="coerce").fillna(0).sum()) if not p_tx.empty else 0.0
        achv_med = float(pd.to_numeric(p_tx[p_tx["product_tier"] == "Medium"]["total_volume"], errors="coerce").fillna(0).sum()) if not p_tx.empty else 0.0
        achv_tot = achv_prem + achv_med
        rev_rp = float(pd.to_numeric(p_tx["sales_rp"], errors="coerce").fillna(0).sum()) if not p_tx.empty else 0.0
        rcpt_cnt = int(len(p_tx))

        prem_ratio = (achv_prem / t_prem) if t_prem > 0 else 0.0
        med_ratio = (achv_med / t_med) if t_med > 0 else 0.0
        tot_ratio = (achv_tot / t_tot) if t_tot > 0 else 0.0

        prem_qual = (t_prem > 0) and (prem_ratio + 1e-9 >= min_ratio)
        med_qual = (t_med > 0) and (med_ratio + 1e-9 >= min_ratio)

        inc_prem_rp = round(achv_prem * r_prem, 0) if prem_qual else 0.0
        inc_med_rp = round(achv_med * r_med, 0) if med_qual else 0.0
        inc_rp = inc_prem_rp + inc_med_rp

        if prem_qual and med_qual:
            status_lbl = f"Both Achieved (>= {min_achv_pct:.0f}%)"
        elif prem_qual:
            status_lbl = f"Premium Achieved (>= {min_achv_pct:.0f}%)"
        elif med_qual:
            status_lbl = f"Medium Achieved (>= {min_achv_pct:.0f}%)"
        else:
            status_lbl = f"Below Target (< {min_achv_pct:.0f}%)"

        rows.append({
            "PIC Name": official_name,
            "Area": area,
            "Base Salary (Rp)": base_sal,
            "Target Premium": t_prem,
            "Achv Premium": achv_prem,
            "Prem Achv (%)": round(prem_ratio * 100.0, 1),
            "Rate Prem (Rp/L)": r_prem,
            "Inc Premium (Rp)": inc_prem_rp,
            "Target Medium": t_med,
            "Achv Medium": achv_med,
            "Med Achv (%)": round(med_ratio * 100.0, 1),
            "Rate Med (Rp/L)": r_med,
            "Inc Medium (Rp)": inc_med_rp,
            "Total Target (L/Kg)": t_tot,
            "Total Achv (L/Kg)": achv_tot,
            "Total Achv (%)": round(tot_ratio * 100.0, 1),
            "Total Incentive (Rp)": inc_rp,
            "Total Revenue (Rp)": rev_rp,
            "Receipts": rcpt_cnt,
            "Incentive Status": status_lbl
        })

    return pd.DataFrame(rows)

@st.cache_data(ttl=300, show_spinner=False)
def enrich_transactions_with_vouchers(tx_df, voucher_df, rules_df=None):
    """
    Vectorized linking of E-Wallet voucher claims back to customer sales transactions
    by normalized Receipt No (and fallback Customer Phone), including complete payout details.
    """
    if tx_df.empty:
        return tx_df

    work = tx_df.copy()
    work["Voucher Earned (Rp)"] = 0.0
    work["Voucher Merchant"] = "-"
    work["Voucher Status"] = "-"
    work["E-Wallet No"] = "-"
    work["Account Holder Name"] = "-"
    work["Voucher Claim ID"] = "-"
    work["Voucher Claim Date"] = "-"
    work["Sales Include (Rp)"] = 0.0
    work["Min Spend Rule (Rp)"] = 0.0
    work["Voucher Qty"] = 0
    work["Voucher Actual Paid (Rp)"] = 0.0
    work["Voucher Fraud Flags"] = "-"
    work["Voucher Note"] = "-"

    if voucher_df is None or voucher_df.empty:
        valid_vc = pd.DataFrame()
    else:
        valid_vc = voucher_df[~voucher_df["claim_status"].isin(["Rejected", "Duplicate"])].copy()
        if valid_vc.empty:
            valid_vc = voucher_df.copy()

        eff_rp = np.where(
            (valid_vc["claim_status"] == "Done") & (pd.to_numeric(valid_vc["recorded_spent_rp"], errors="coerce").fillna(0) > 0),
            pd.to_numeric(valid_vc["recorded_spent_rp"], errors="coerce").fillna(0),
            pd.to_numeric(valid_vc["calculated_voucher_rp"], errors="coerce").fillna(0)
        )
        valid_vc = valid_vc.assign(_eff_rp=eff_rp)

    def _add_entry(store_dict, key, row_info):
        entry = store_dict.get(key)
        if entry is None:
            store_dict[key] = {
                "rp": float(row_info["rp"]),
                "merchants": {row_info["merchant"]},
                "statuses": {row_info["status"]},
                "ewallets": {row_info["ewallet"]} if row_info["ewallet"] else set(),
                "holders": {row_info["holder"]} if row_info["holder"] else set(),
                "claim_ids": {row_info["claim_id"]} if row_info["claim_id"] else set(),
                "claim_dates": {row_info["claim_date"]} if row_info["claim_date"] else set(),
                "sales_inc": float(row_info["sales_inc"]),
                "min_spend": float(row_info["min_spend"]),
                "calc_qty": int(row_info["calc_qty"]),
                "paid_rp": float(row_info["paid_rp"]),
                "fraud_flags": {row_info["fraud_flags"]} if row_info["fraud_flags"] else set(),
                "notes": {row_info["note"]} if row_info["note"] else set(),
            }
        else:
            entry["rp"] += float(row_info["rp"])
            entry["merchants"].add(row_info["merchant"])
            entry["statuses"].add(row_info["status"])
            if row_info["ewallet"]:
                entry["ewallets"].add(row_info["ewallet"])
            if row_info["holder"]:
                entry["holders"].add(row_info["holder"])
            if row_info["claim_id"]:
                entry["claim_ids"].add(row_info["claim_id"])
            if row_info["claim_date"]:
                entry["claim_dates"].add(row_info["claim_date"])
            entry["sales_inc"] = max(entry["sales_inc"], float(row_info["sales_inc"]))
            entry["min_spend"] = max(entry["min_spend"], float(row_info["min_spend"]))
            entry["calc_qty"] += int(row_info["calc_qty"])
            entry["paid_rp"] += float(row_info["paid_rp"])
            if row_info["fraud_flags"]:
                entry["fraud_flags"].add(row_info["fraud_flags"])
            if row_info["note"]:
                entry["notes"].add(row_info["note"])

    rcpt_info = {}
    phone_info = {}
    if not valid_vc.empty:
        for _, vr in valid_vc.iterrows():
            r_info = {
                "rp": _safe_float(vr.get("_eff_rp"), 0.0),
                "merchant": _clean_str(vr.get("merchant")) or "-",
                "status": _clean_str(vr.get("claim_status")) or "-",
                "ewallet": _clean_str(vr.get("ewallet_account")),
                "holder": _clean_str(vr.get("account_holder_name")),
                "claim_id": _clean_str(vr.get("claim_id")),
                "claim_date": _clean_str(vr.get("claim_date")),
                "sales_inc": _safe_float(vr.get("sales_include_rp"), 0.0),
                "min_spend": _safe_float(vr.get("applied_min_spend_rp"), 0.0),
                "calc_qty": int(_safe_float(vr.get("calculated_qty"), 0.0)),
                "paid_rp": _safe_float(vr.get("recorded_spent_rp"), 0.0),
                "fraud_flags": _clean_str(vr.get("fraud_flags")),
                "note": _clean_str(vr.get("note")),
            }
            r_norm = _clean_str(vr.get("receipt_norm"))
            if r_norm:
                for tok in re.split(r"[,;/]+", r_norm):
                    t = tok.strip()
                    if t:
                        _add_entry(rcpt_info, t, r_info)
            ph = _clean_str(vr.get("customer_phone"))
            if len(ph) >= 8:
                _add_entry(phone_info, ph, r_info)

    def _flatten(v, suffix=""):
        return (
            v["rp"],
            ", ".join(sorted(v["merchants"])) or "-",
            (", ".join(sorted(v["statuses"])) + suffix) if v["statuses"] else "-",
            ", ".join(sorted(v["ewallets"])) or "-",
            ", ".join(sorted(v["holders"])) or "-",
            ", ".join(sorted(v["claim_ids"])) or "-",
            ", ".join(sorted(v["claim_dates"])) or "-",
            v["sales_inc"],
            v["min_spend"],
            v["calc_qty"],
            v["paid_rp"],
            " | ".join(sorted(v["fraud_flags"])) or "-",
            " | ".join(sorted(v["notes"])) or "-",
        )

    rcpt_flat = {k: _flatten(v) for k, v in rcpt_info.items()}
    phone_flat = {k: _flatten(v, " (By Phone)") for k, v in phone_info.items()}

    rn_series = work["no_receipt"].fillna("").astype(str).str.upper().str.replace(r"[\s\-\.]+", "", regex=True)
    sales_num = pd.to_numeric(work["sales_rp"], errors="coerce").fillna(0.0)
    rcpt_sales_sum = {}
    for rn, s_val in zip(rn_series, sales_num):
        if rn and s_val > 0:
            rcpt_sales_sum[rn] = rcpt_sales_sum.get(rn, 0.0) + float(s_val)

    ph_series = work["customer_phone"].fillna("").astype(str).str.strip()
    rcpt_to_phone_hit = {}
    for rn, ph in zip(rn_series, ph_series):
        if rn and rn not in rcpt_flat and ph and ph in phone_flat and rn not in rcpt_to_phone_hit:
            rcpt_to_phone_hit[rn] = phone_flat[ph]

    seen_receipts = set()
    out_rows = []
    for rn, ph, dt_str, s_val in zip(rn_series, ph_series, work["tx_date"].fillna("").astype(str), sales_num):
        is_first_of_rcpt = True
        if rn:
            if rn in seen_receipts:
                is_first_of_rcpt = False
            else:
                seen_receipts.add(rn)

        hit = None
        if rn and rn in rcpt_flat:
            hit = rcpt_flat[rn]
        elif ph and ph in phone_flat:
            hit = phone_flat[ph]
        elif rn and rn in rcpt_to_phone_hit:
            hit = rcpt_to_phone_hit[rn]

        if hit is not None:
            (v_rp, v_merch, v_stat, v_ew, v_hold, v_cid, v_cdate, v_sinc, v_minsp, v_qty, v_paid, v_ff, v_note) = hit
            if v_sinc <= 0:
                v_sinc = rcpt_sales_sum.get(rn, float(s_val)) if rn else float(s_val)
            if v_minsp <= 0 and rules_df is not None and not rules_df.empty:
                v_minsp, _, _, _ = get_applicable_voucher_rule(dt_str, rules_df)
            elif v_minsp <= 0:
                v_minsp = 1500000.0 if dt_str >= "2027-01-02" else 1000000.0

            if is_first_of_rcpt:
                out_rows.append((v_rp, v_merch, v_stat, v_ew, v_hold, v_cid, v_cdate, v_sinc, v_minsp, v_qty, v_paid, v_ff, v_note))
            else:
                out_rows.append((0.0, v_merch, v_stat, v_ew, v_hold, v_cid, v_cdate, 0.0, v_minsp, 0, 0.0, v_ff, v_note))
        else:
            fallback_sinc = rcpt_sales_sum.get(rn, float(s_val)) if (rn and is_first_of_rcpt) else (float(s_val) if is_first_of_rcpt else 0.0)
            if rules_df is not None and not rules_df.empty:
                fallback_minsp, _, _, _ = get_applicable_voucher_rule(dt_str, rules_df)
            else:
                fallback_minsp = 1500000.0 if dt_str >= "2027-01-02" else 1000000.0
            out_rows.append((0.0, "-", "No Claim", "-", "-", "-", "-", fallback_sinc, fallback_minsp, 0, 0.0, "-", "-"))

    cols_out = [
        "Voucher Earned (Rp)", "Voucher Merchant", "Voucher Status",
        "E-Wallet No", "Account Holder Name", "Voucher Claim ID",
        "Voucher Claim Date", "Sales Include (Rp)",
        "Min Spend Rule (Rp)", "Voucher Qty",
        "Voucher Actual Paid (Rp)", "Voucher Fraud Flags", "Voucher Note"
    ]
    out_df = pd.DataFrame(out_rows, columns=cols_out, index=work.index)
    for c in cols_out:
        work[c] = out_df[c]
    return work

@st.cache_data(ttl=300, show_spinner=False)
def build_unified_filter_transactions(tx_df, voucher_df, pic_df, include_unsubmitted_pos=False):
    base_df = enrich_transactions_with_vouchers(tx_df, voucher_df)
    if not base_df.empty:
        base_df["Record Source"] = "Store Form"

    if not include_unsubmitted_pos:
        return base_df

    pos_df = load_pos_table()
    if pos_df.empty:
        return base_df

    existing_rcpts = set(base_df["no_receipt"].fillna("").astype(str).str.upper().str.replace(r"[\s\-\.]+", "", regex=True)) if not base_df.empty else set()
    existing_rcpts.discard("")

    pos_unsubmitted = pos_df[~pos_df["rcpt_norm"].isin(existing_rcpts)].copy()
    if pos_unsubmitted.empty:
        return base_df

    store_pic_map = {}
    if not base_df.empty:
        valid_sp = base_df[(base_df["store_name"].fillna("").str.strip() != "") & (base_df["pic_name"].fillna("").str.strip() != "")]
        if not valid_sp.empty:
            store_pic_map = (
                valid_sp.groupby(valid_sp["store_name"].str.upper().str.strip())["pic_name"]
                .agg(lambda s: s.mode().iloc[0] if not s.mode().empty else s.iloc[0])
                .to_dict()
            )

    bali_pics = pic_df[pic_df["area_name"].fillna("").str.upper().str.contains("BALI", na=False)]["pic_name"].tolist() if not pic_df.empty else []
    default_bali_pic = bali_pics[0] if bali_pics else ""

    vc_rcpt_map = {}
    if voucher_df is not None and not voucher_df.empty:
        for rn, cname, cphone, cemail, rlink, sname, cdate in zip(
            voucher_df["receipt_norm"].fillna(""),
            voucher_df["customer_name"].fillna(""),
            voucher_df["customer_phone"].fillna(""),
            voucher_df["customer_email"].fillna(""),
            voucher_df["receipt_link"].fillna(""),
            voucher_df["store_name"].fillna(""),
            voucher_df["claim_date"].fillna(""),
        ):
            for tok in re.split(r"[,;/]+", str(rn).strip()):
                t = tok.strip()
                if t and t not in vc_rcpt_map:
                    vc_rcpt_map[t] = (
                        str(cname).strip(),
                        str(cphone).strip(),
                        str(cemail).strip(),
                        str(rlink).strip(),
                        str(sname).strip(),
                        str(cdate).strip(),
                    )

    syn_df = pd.DataFrame({
        "tx_id": "POS-" + pos_unsubmitted["pos_id"].astype(str).str[:10].str.upper(),
        "tx_date": pos_unsubmitted["tx_date"].fillna("").astype(str).str.strip(),
        "tx_month": pos_unsubmitted["tx_month"].fillna("").astype(str).str.strip(),
        "store_name": pos_unsubmitted["store_name"].fillna("").astype(str).str.strip(),
        "item_code": pos_unsubmitted["item_code"].fillna("").astype(str).str.strip(),
        "product": pos_unsubmitted["item_raw"].fillna("").astype(str).str.strip(),
        "color_code": "-",
        "quantity": pd.to_numeric(pos_unsubmitted["qty_num"], errors="coerce").fillna(1.0),
        "no_receipt": pos_unsubmitted["receipt_no_raw"].fillna("").astype(str).str.strip(),
        "unit_volume": pd.to_numeric(pos_unsubmitted["vol"], errors="coerce").fillna(0.0),
        "total_volume": pd.to_numeric(pos_unsubmitted["total_vol"], errors="coerce").fillna(0.0),
        "sales_rp": pd.to_numeric(pos_unsubmitted["amt_num"], errors="coerce").fillna(0.0),
        "product_tier": pos_unsubmitted["product_tier"].fillna("Premium").astype(str).str.strip(),
        "sales_source": "Partner POS Only",
        "Record Source": "Partner POS (Not in Store Form)",
        "customer_type": "POS / Voucher",
    })

    c_names, c_phones, c_emails, r_links, s_names, t_dates, t_months, p_names, gifts = [], [], [], [], [], [], [], [], []
    for rn, st_raw, dt_raw, mo_raw, spg_raw in zip(
        pos_unsubmitted["rcpt_norm"].fillna(""),
        syn_df["store_name"],
        syn_df["tx_date"],
        syn_df["tx_month"],
        pos_unsubmitted["salesperson"].fillna("").astype(str).str.strip()
    ):
        rn_s = str(rn).strip()
        vinfo = vc_rcpt_map.get(rn_s)
        if vinfo:
            cn, cp, ce, rl, vs, cd = vinfo
            c_names.append(cn or "-")
            c_phones.append(cp)
            c_emails.append(ce)
            r_links.append(rl)
            st_final = st_raw if st_raw else vs
            dt_final = dt_raw if dt_raw else cd
            gifts.append("Voucher")
        else:
            c_names.append("-")
            c_phones.append("")
            c_emails.append("")
            r_links.append("")
            st_final = st_raw
            dt_final = dt_raw
            gifts.append("-")

        s_names.append(st_final)
        t_dates.append(dt_final)
        t_months.append(mo_raw if mo_raw else (dt_final[:7] if len(dt_final) >= 7 else ""))

        st_u = st_final.upper()
        pg = store_pic_map.get(st_u, "")
        if not pg and default_bali_pic and any(k in st_u for k in ("BALI", "NGURAH", "GATOT", "IMAM BONJOL")):
            pg = default_bali_pic
        if not pg and spg_raw:
            pg = f"{spg_raw} (POS)"
        p_names.append(pg)

    syn_df["customer_name"] = c_names
    syn_df["customer_phone"] = c_phones
    syn_df["customer_email"] = c_emails
    syn_df["receipt_link"] = r_links
    syn_df["store_name"] = s_names
    syn_df["tx_date"] = t_dates
    syn_df["tx_month"] = t_months
    syn_df["pic_name"] = p_names
    syn_df["gift"] = gifts
    syn_df["tx_timestamp"] = np.where(syn_df["tx_date"] != "", syn_df["tx_date"] + " 00:00:00", "")

    syn_enriched = enrich_transactions_with_vouchers(syn_df, voucher_df)
    if base_df.empty:
        return syn_enriched
    return pd.concat([base_df, syn_enriched], ignore_index=True)

def map_store_to_area(store_name, pic_name, pic_df):
    pic_u = _clean_str(pic_name).upper()
    if pic_u and not pic_df.empty:
        for _, pr in pic_df.iterrows():
            aliases = {_clean_str(pr["pic_name"]).upper()}
            for a in _clean_str(pr.get("sales_aliases", "")).split(","):
                if a.strip():
                    aliases.add(a.strip().upper())
            if pic_u in aliases:
                return _clean_str(pr["area_name"])
    st_u = _clean_str(store_name).upper()
    if any(k in st_u for k in ("BALI", "NGURAH", "GATOT", "IMAM BONJOL", "DENPASAR")):
        return "SS EVENT BALI"
    return "SS EVENT JABO"

def compute_event_roi_matrix(tx_all, voucher_all, sal_df, pic_df, tier_df, cost_df, usd_rate, default_service_rp, min_achv_pct=100.0):
    rate = float(usd_rate) if usd_rate and float(usd_rate) > 0 else 17500.0

    pairs = set()
    tx_work = tx_all.copy()
    if not tx_work.empty:
        tx_work["area_name"] = [
            map_store_to_area(s, p, pic_df) for s, p in zip(tx_work["store_name"], tx_work["pic_name"])
        ]
        for m, a in zip(tx_work["tx_month"].fillna(""), tx_work["area_name"]):
            if m and a:
                pairs.add((m, a))

    vc_work = voucher_all.copy() if voucher_all is not None else pd.DataFrame()
    if not vc_work.empty:
        rcpt_area_map = {}
        if not tx_work.empty:
            for rn, ar in zip(tx_work["no_receipt"].apply(normalize_receipt_no), tx_work["area_name"]):
                if rn and rn not in rcpt_area_map:
                    rcpt_area_map[rn] = ar
        vc_areas = []
        for rn_raw, st_raw in zip(vc_work["receipt_norm"].fillna(""), vc_work["store_name"].fillna("")):
            found_a = None
            for tok in re.split(r"[,;/]+", str(rn_raw).strip()):
                t = tok.strip()
                if t and t in rcpt_area_map:
                    found_a = rcpt_area_map[t]
                    break
            if not found_a:
                found_a = map_store_to_area(st_raw, "", pic_df)
            vc_areas.append(found_a)
        vc_work["area_name"] = vc_areas
        for m, a in zip(vc_work["claim_month"].fillna(""), vc_work["area_name"]):
            if m and a:
                pairs.add((m, a))

    cost_map = {}
    if cost_df is not None and not cost_df.empty:
        for _, cr in cost_df.iterrows():
            m = _clean_str(cr["tx_month"])
            a = _clean_str(cr["area_name"])
            if m and a:
                pairs.add((m, a))
                cost_map[(m, a)] = (
                    _safe_float(cr.get("vehicle_service_rp"), 0.0),
                    _safe_float(cr.get("other_ops_rp"), 0.0),
                    _clean_str(cr.get("cost_note"))
                )

    if not pairs:
        return pd.DataFrame()

    rows = []
    for m, area in sorted(pairs, key=lambda x: (x[0], x[1]), reverse=True):
        sub_tx = tx_work[(tx_work["tx_month"] == m) & (tx_work["area_name"] == area)] if not tx_work.empty else pd.DataFrame()
        gross_rp = float(pd.to_numeric(sub_tx["sales_rp"], errors="coerce").fillna(0).sum()) if not sub_tx.empty else 0.0
        vol_tot = float(pd.to_numeric(sub_tx["total_volume"], errors="coerce").fillna(0).sum()) if not sub_tx.empty else 0.0
        vol_prem = float(pd.to_numeric(sub_tx[sub_tx["product_tier"] == "Premium"]["total_volume"], errors="coerce").fillna(0).sum()) if not sub_tx.empty else 0.0
        vol_med = float(pd.to_numeric(sub_tx[sub_tx["product_tier"] == "Medium"]["total_volume"], errors="coerce").fillna(0).sum()) if not sub_tx.empty else 0.0
        rcpt_cnt = int(len(sub_tx))

        all_area_pics = pic_df[pic_df["area_name"] == area].copy() if not pic_df.empty else pd.DataFrame()
        area_pics = all_area_pics.copy()
        if not area_pics.empty:
            def _in_win(r):
                af = _clean_str(r.get("active_from"))[:7]
                at = _clean_str(r.get("active_to"))[:7]
                if af and m < af:
                    return False
                if at and m > at:
                    return False
                return True
            area_pics = area_pics[area_pics.apply(_in_win, axis=1)].copy()
            if not sub_tx.empty and not area_pics.empty:
                tx_names = {_clean_str(x).upper() for x in sub_tx["pic_name"].dropna().unique() if _clean_str(x)}
                def _has_tx(r):
                    als = {_clean_str(r["pic_name"]).upper()}
                    for a in _clean_str(r.get("sales_aliases", "")).split(","):
                        if a.strip():
                            als.add(a.strip().upper())
                    return bool(als & tx_names)
                matched_p = area_pics[area_pics.apply(_has_tx, axis=1)]
                if not matched_p.empty:
                    area_pics = matched_p

        if not area_pics.empty:
            inc_sub = compute_incentive_summary(sub_tx, sal_df, area_pics, tier_df, num_months=1, min_achv_pct=min_achv_pct)
            base_sal_rp = float(inc_sub["Base Salary (Rp)"].sum())
            incentive_rp = float(inc_sub["Total Incentive (Rp)"].sum())
            active_pic_cnt = int(len(area_pics))
        elif all_area_pics.empty and gross_rp > 0:
            sal_row = sal_df[sal_df["area_name"] == area] if not sal_df.empty else pd.DataFrame()
            base_sal_rp = float(sal_row.iloc[0]["base_salary"]) if not sal_row.empty else 0.0
            incentive_rp = 0.0
            active_pic_cnt = 1 if base_sal_rp > 0 else 0
        else:
            base_sal_rp = 0.0
            incentive_rp = 0.0
            active_pic_cnt = 0

        if (m, area) in cost_map:
            service_rp, other_rp, c_note = cost_map[(m, area)]
        else:
            service_rp = float(default_service_rp) * active_pic_cnt if active_pic_cnt > 0 else 0.0
            other_rp = 0.0
            c_note = "Default monthly vehicle service" if active_pic_cnt > 0 else "No active PIC in period"

        vc_paid_rp = 0.0
        vc_pend_rp = 0.0
        if not vc_work.empty:
            sub_vc = vc_work[(vc_work["claim_month"] == m) & (vc_work["area_name"] == area)]
            if not sub_vc.empty:
                done_vc = sub_vc[sub_vc["claim_status"] == "Done"]
                if not done_vc.empty:
                    vc_paid_rp = float(np.where(
                        pd.to_numeric(done_vc["recorded_spent_rp"], errors="coerce").fillna(0) > 0,
                        pd.to_numeric(done_vc["recorded_spent_rp"], errors="coerce").fillna(0),
                        pd.to_numeric(done_vc["calculated_voucher_rp"], errors="coerce").fillna(0)
                    ).sum())
                pend_vc = sub_vc[sub_vc["claim_status"] == "Pending"]
                if not pend_vc.empty:
                    vc_pend_rp = float(pd.to_numeric(pend_vc["calculated_voucher_rp"], errors="coerce").fillna(0).sum())

        vc_total_rp = vc_paid_rp + vc_pend_rp
        total_cost_rp = base_sal_rp + incentive_rp + service_rp + other_rp + vc_total_rp
        net_contrib_rp = gross_rp - total_cost_rp

        gross_usd = gross_rp / rate
        total_cost_usd = total_cost_rp / rate
        net_contrib_usd = net_contrib_rp / rate

        roi_pct = ((gross_rp - total_cost_rp) / total_cost_rp * 100.0) if total_cost_rp > 0 else 0.0
        cost_ratio_pct = (total_cost_rp / gross_rp * 100.0) if gross_rp > 0 else 0.0
        cost_per_liter_rp = (total_cost_rp / vol_tot) if vol_tot > 0 else 0.0
        cost_per_liter_usd = cost_per_liter_rp / rate

        if gross_rp == 0 and total_cost_rp == 0 and vc_total_rp == 0:
            continue
        rows.append({
            "Month": m,
            "Area": area,
            "Active PICs": active_pic_cnt,
            "Receipts": rcpt_cnt,
            "Premium Vol (L/Kg)": vol_prem,
            "Medium Vol (L/Kg)": vol_med,
            "Total Volume (L/Kg)": vol_tot,
            "Gross Sales (Rp)": gross_rp,
            "Gross Sales (USD)": round(gross_usd, 2),
            "Base Salary (Rp)": base_sal_rp,
            "PIC Incentive (Rp)": incentive_rp,
            "Vehicle Service (Rp)": service_rp,
            "Other Ops Cost (Rp)": other_rp,
            "Voucher Paid (Rp)": vc_paid_rp,
            "Voucher Pending (Rp)": vc_pend_rp,
            "Total Voucher (Rp)": vc_total_rp,
            "Total Event Cost (Rp)": total_cost_rp,
            "Total Event Cost (USD)": round(total_cost_usd, 2),
            "Net Contribution (Rp)": net_contrib_rp,
            "Net Contribution (USD)": round(net_contrib_usd, 2),
            "ROI (%)": round(roi_pct, 1),
            "Cost / Sales (%)": round(cost_ratio_pct, 1),
            "Cost / Liter (Rp)": round(cost_per_liter_rp, 0),
            "Cost / Liter (USD)": round(cost_per_liter_usd, 2),
            "Cost Note": c_note,
        })

    return pd.DataFrame(rows)

# ==============================================================================
# CACHED STYLED EXCEL (.XLSX) REPORT BUILDERS
# ==============================================================================
@st.cache_data(ttl=300, max_entries=12, show_spinner=False)
def build_roi_excel_bytes(roi_df, sku_df, usd_rate):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Event ROI (IDR & USD)"

    DARK = "231F20"
    TEAL = "41BDB5"
    DEEP = "3D92A1"
    BORDER_C = "D5E2E4"
    thin = Side(style="thin", color=BORDER_C)
    med = Side(style="medium", color=TEAL)
    bdr = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws["A1"] = "DAVIES PAINTS INDONESIA | SS EVENT BUDGET & ROI REPORT (IDR & USD)"
    ws["A1"].font = Font(name="Plus Jakarta Sans", size=14, bold=True, color=DARK)
    ws["A2"] = f"Exchange Rate: Rp {usd_rate:,.0f} / USD | Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')}"
    ws["A2"].font = Font(name="Plus Jakarta Sans", size=10, italic=True, color=DEEP)

    headers = list(roi_df.columns)
    for c_idx, h in enumerate(headers, start=1):
        c = ws.cell(row=4, column=c_idx, value=h)
        c.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color="FFFFFF")
        c.fill = PatternFill("solid", fgColor=DARK)
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        c.border = Border(left=thin, right=thin, top=med, bottom=med)
    ws.row_dimensions[4].height = 28

    for r_idx, (_, r) in enumerate(roi_df.iterrows(), start=5):
        for c_idx, h in enumerate(headers, start=1):
            val = r[h]
            c = ws.cell(row=r_idx, column=c_idx, value=val)
            c.font = Font(name="Plus Jakarta Sans", size=10, color=DARK)
            c.border = bdr
            if "(Rp)" in h:
                c.number_format = '#,##0'
            elif "(USD)" in h:
                c.number_format = '$#,##0.00'
            elif "(%)" in h:
                c.number_format = '0.0"%"'
            elif isinstance(val, (int, float, np.integer, np.floating)):
                c.number_format = '#,##0.0'

    for col in ws.columns:
        max_len = max((len(str(c.value or "")) for c in col[:80]), default=12)
        ws.column_dimensions[get_column_letter(col[0].column)].width = min(max(max_len + 3, 13), 32)

    if sku_df is not None and not sku_df.empty:
        ws_sku = wb.create_sheet("SKU & Color Mix")
        for c_idx, h in enumerate(sku_df.columns, start=1):
            c = ws_sku.cell(row=1, column=c_idx, value=h)
            c.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color="FFFFFF")
            c.fill = PatternFill("solid", fgColor=DEEP)
        for r_idx, (_, r) in enumerate(sku_df.iterrows(), start=2):
            for c_idx, h in enumerate(sku_df.columns, start=1):
                c = ws_sku.cell(row=r_idx, column=c_idx, value=r[h])
                c.font = Font(name="Plus Jakarta Sans", size=9, color=DARK)
                c.border = bdr
                if "(Rp)" in h:
                    c.number_format = '#,##0'
                elif "(USD)" in h:
                    c.number_format = '$#,##0.00'
        for col in ws_sku.columns:
            max_len = max((len(str(c.value or "")) for c in col[:80]), default=12)
            ws_sku.column_dimensions[get_column_letter(col[0].column)].width = min(max(max_len + 3, 13), 34)

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf.getvalue()

@st.cache_data(ttl=300, max_entries=12, show_spinner=False)
def build_incentive_excel_bytes(tx_sub, inc_df, sal_df, tier_df, period_label, min_achv_pct=100.0, num_months=1):
    wb = openpyxl.Workbook()
    ws_sum = wb.active
    ws_sum.title = "Incentive Summary"

    TEAL = "41BDB5"
    DEEP_TEAL = "3D92A1"
    MINT = "DBFFFB"
    DARK = "231F20"
    BORDER_C = "D5E2E4"
    INPUT_BG = "FFFDF0"
    thin = Side(style="thin", color=BORDER_C)
    med = Side(style="medium", color=TEAL)
    bdr = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws_sum.sheet_view.showGridLines = True
    ws_sum["A1"] = "DAVIES PAINTS INDONESIA | SS EVENT SALES & INCENTIVE REPORT"
    ws_sum["A1"].font = Font(name="Plus Jakarta Sans", size=14, bold=True, color=DARK)
    ws_sum["A2"] = f"Reporting Period: {period_label} | Export Date: {datetime.now().strftime('%Y-%m-%d %H:%M')}"
    ws_sum["A2"].font = Font(name="Plus Jakarta Sans", size=10, italic=True, color=DEEP_TEAL)

    def_t_prem = float(inc_df["Target Premium"].iloc[0] / max(1, num_months)) if not inc_df.empty else 750.0
    def_t_med = float(inc_df["Target Medium"].iloc[0] / max(1, num_months)) if not inc_df.empty else 375.0
    def_r_prem = float(inc_df["Rate Prem (Rp/L)"].iloc[0]) if (not inc_df.empty and "Rate Prem (Rp/L)" in inc_df.columns) else 2500.0
    def_r_med = float(inc_df["Rate Med (Rp/L)"].iloc[0]) if (not inc_df.empty and "Rate Med (Rp/L)" in inc_df.columns) else 1000.0

    param_headers = [
        ("A5", "Monthly Target Premium (L/Kg)", "A6", def_t_prem, "#,##0"),
        ("B5", "Monthly Target Medium (L/Kg)", "B6", def_t_med, "#,##0"),
        ("C5", "Incentive Rate Premium (Rp/L)", "C6", def_r_prem, "#,##0"),
        ("D5", "Incentive Rate Medium (Rp/L)", "D6", def_r_med, "#,##0"),
        ("E5", "Min. Achievement Threshold", "E6", float(min_achv_pct) / 100.0, "0.0%"),
        ("F5", "Period Multiplier (Months)", "F6", int(max(1, num_months)), "#,##0"),
    ]
    for lbl_cell, lbl_txt, val_cell, val_num, num_fmt in param_headers:
        lc = ws_sum[lbl_cell]
        lc.value = lbl_txt
        lc.font = Font(name="Plus Jakarta Sans", size=9, bold=True, color="FFFFFF")
        lc.fill = PatternFill("solid", fgColor=DEEP_TEAL)
        lc.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        lc.border = bdr

        vc = ws_sum[val_cell]
        vc.value = val_num
        vc.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color=DARK)
        vc.fill = PatternFill("solid", fgColor=INPUT_BG)
        vc.alignment = Alignment(horizontal="center", vertical="center")
        vc.number_format = num_fmt
        vc.border = Border(left=thin, right=thin, top=thin, bottom=med)

    ws_sum["G5"] = "Qualification Rule"
    ws_sum["G5"].font = Font(name="Plus Jakarta Sans", size=9, bold=True, color="FFFFFF")
    ws_sum["G5"].fill = PatternFill("solid", fgColor=DEEP_TEAL)
    ws_sum["G5"].alignment = Alignment(horizontal="center", vertical="center")
    ws_sum["G5"].border = bdr

    ws_sum["G6"] = "Achieve >= Min. Threshold on Premium OR Medium"
    ws_sum["G6"].font = Font(name="Plus Jakarta Sans", size=9, italic=True, color=DARK)
    ws_sum["G6"].fill = PatternFill("solid", fgColor=MINT)
    ws_sum["G6"].alignment = Alignment(horizontal="left", vertical="center", wrap_text=True)
    ws_sum["G6"].border = bdr
    ws_sum.row_dimensions[5].height = 57
    ws_sum.row_dimensions[6].height = 57

    headers = [
        "PIC Name", "Area", "Base Salary (Rp)",
        "Target Premium", "Achv Premium", "Prem Achv (%)", "Rate Prem (Rp/L)", "Inc Premium (Rp)",
        "Target Medium", "Achv Medium", "Med Achv (%)", "Rate Med (Rp/L)", "Inc Medium (Rp)",
        "Total Target (L/Kg)", "Total Achv (L/Kg)", "Total Achv (%)",
        "Total Incentive (Rp)", "Total Revenue (Rp)", "Receipts", "Incentive Status"
    ]
    start_row = 8
    for col_idx, h in enumerate(headers, start=1):
        cell = ws_sum.cell(row=start_row, column=col_idx, value=h)
        cell.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=DARK)
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = Border(left=thin, right=thin, top=med, bottom=med)
    ws_sum.row_dimensions[start_row].height = 28

    for idx_i, (_, row) in enumerate(inc_df.iterrows()):
        r = start_row + 1 + idx_i
        row_vals = [
            row.get("PIC Name", ""),
            row.get("Area", ""),
            float(row.get("Base Salary (Rp)", 0.0)),
            "=$A$6*$F$6",
            float(row.get("Achv Premium", 0.0)),
            f"=IF(D{r}>0,E{r}/D{r},0)",
            "=$C$6",
            f"=IF(F{r}>=$E$6,ROUND(E{r}*G{r},0),0)",
            "=$B$6*$F$6",
            float(row.get("Achv Medium", 0.0)),
            f"=IF(I{r}>0,J{r}/I{r},0)",
            "=$D$6",
            f"=IF(K{r}>=$E$6,ROUND(J{r}*L{r},0),0)",
            f"=D{r}+I{r}",
            f"=E{r}+J{r}",
            f"=IF(N{r}>0,O{r}/N{r},0)",
            f"=H{r}+M{r}",
            float(row.get("Total Revenue (Rp)", 0.0)),
            int(row.get("Receipts", 0)),
            f'=IF(AND(F{r}>=$E$6,K{r}>=$E$6),"Both Achieved",IF(F{r}>=$E$6,"Premium Achieved",IF(K{r}>=$E$6,"Medium Achieved","Below Target")))',
        ]
        for c_idx, (h, val) in enumerate(zip(headers, row_vals), start=1):
            cell = ws_sum.cell(row=r, column=c_idx, value=val)
            cell.font = Font(name="Plus Jakarta Sans", size=10, color=DARK, bold=(h == "Total Incentive (Rp)"))
            cell.border = bdr
            if "(Rp)" in h or "(Rp/L)" in h:
                cell.number_format = '#,##0'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif "(%)" in h:
                cell.number_format = '0.0%'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif h == "Receipts":
                cell.number_format = '#,##0'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif isinstance(val, (int, float)) or h in ("Target Premium", "Target Medium", "Total Target (L/Kg)", "Total Achv (L/Kg)"):
                cell.number_format = '#,##0.0'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            else:
                cell.alignment = Alignment(horizontal="left", vertical="center")
            if idx_i % 2 == 1:
                cell.fill = PatternFill("solid", fgColor="F5FAFA")

    if not inc_df.empty:
        first_data_r = start_row + 1
        last_data_r = start_row + len(inc_df)
        tot_r = last_data_r + 1
        for c_idx, h in enumerate(headers, start=1):
            col_ltr = get_column_letter(c_idx)
            cell = ws_sum.cell(row=tot_r, column=c_idx)
            cell.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color=DARK)
            cell.fill = PatternFill("solid", fgColor=MINT)
            cell.border = Border(left=thin, right=thin, top=med, bottom=med)
            if c_idx == 1:
                cell.value = "TOTAL"
                cell.alignment = Alignment(horizontal="left", vertical="center")
            elif c_idx in (2, 7, 12, 20):
                cell.value = "-"
                cell.alignment = Alignment(horizontal="center", vertical="center")
            elif h == "Prem Achv (%)":
                cell.value = f"=IF(D{tot_r}>0,E{tot_r}/D{tot_r},0)"
                cell.number_format = '0.0%'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif h == "Med Achv (%)":
                cell.value = f"=IF(I{tot_r}>0,J{tot_r}/I{tot_r},0)"
                cell.number_format = '0.0%'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            elif h == "Total Achv (%)":
                cell.value = f"=IF(N{tot_r}>0,O{tot_r}/N{tot_r},0)"
                cell.number_format = '0.0%'
                cell.alignment = Alignment(horizontal="right", vertical="center")
            else:
                cell.value = f"=SUM({col_ltr}{first_data_r}:{col_ltr}{last_data_r})"
                if "(Rp)" in h or h == "Receipts":
                    cell.number_format = '#,##0'
                else:
                    cell.number_format = '#,##0.0'
                cell.alignment = Alignment(horizontal="right", vertical="center")

    for col in ws_sum.columns:
        col_idx = col[0].column
        hdr_len = len(str(ws_sum.cell(row=start_row, column=col_idx).value or ""))
        max_len = max([hdr_len] + [len(str(c.value or "")) for c in col[start_row:] if not str(c.value or "").startswith("=")], default=12)
        ws_sum.column_dimensions[get_column_letter(col_idx)].width = min(max(max_len + 4, 14), 32)

    ws_tx = wb.create_sheet("Transactions")
    tx_header_map = [
        ("tx_id", "Transaction ID"),
        ("tx_date", "Transaction Date"),
        ("tx_month", "Month"),
        ("pic_name", "PIC Name"),
        ("store_name", "Store Name"),
        ("customer_name", "Customer Name"),
        ("customer_phone", "Customer Phone"),
        ("customer_email", "Customer Email"),
        ("customer_type", "Customer Type"),
        ("item_code", "Item Code"),
        ("product", "Product"),
        ("product_tier", "Product Tier"),
        ("color_code", "Color Code"),
        ("unit_volume", "Unit Volume"),
        ("quantity", "Quantity"),
        ("total_volume", "Total Volume"),
        ("sales_rp", "Sales (Rp)"),
        ("Sales Include (Rp)", "Sales Include (Rp)"),
        ("Min Spend Rule (Rp)", "Min Spend Rule (Rp)"),
        ("sales_source", "Sales Source"),
        ("no_receipt", "No Receipt"),
        ("receipt_link", "Receipt Link"),
        ("gift", "Gift"),
        ("Voucher Claim ID", "Voucher Claim ID"),
        ("Voucher Claim Date", "Voucher Claim Date"),
        ("Voucher Merchant", "Voucher Merchant"),
        ("E-Wallet No", "E-Wallet No"),
        ("Account Holder Name", "Account Holder Name"),
        ("Voucher Qty", "Voucher Qty"),
        ("Voucher Earned (Rp)", "Voucher Earned (Rp)"),
        ("Voucher Status", "Voucher Status"),
        ("Voucher Fraud Flags", "Voucher Fraud Flags"),
        ("Voucher Note", "Voucher Note"),
    ]
    avail_map = [(col, label) for col, label in tx_header_map if col in tx_sub.columns]
    tx_export = tx_sub[[c for c, _ in avail_map]].copy()
    if "tx_date" in tx_export.columns:
        sort_cols = ["tx_date"] + (["tx_timestamp"] if "tx_timestamp" in tx_export.columns else [])
        tx_export = tx_export.sort_values(sort_cols, ascending=True, na_position="first").reset_index(drop=True)

    rp_cols = {"sales_rp", "Voucher Earned (Rp)", "Voucher Actual Paid (Rp)", "Sales Include (Rp)", "Min Spend Rule (Rp)"}
    for c_idx, (_, h_label) in enumerate(avail_map, start=1):
        c = ws_tx.cell(row=1, column=c_idx, value=h_label)
        c.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color="FFFFFF")
        c.fill = PatternFill("solid", fgColor=DEEP_TEAL)
        c.alignment = Alignment(horizontal="center", vertical="center")
    for r_idx, (_, r) in enumerate(tx_export.iterrows(), start=2):
        for c_idx, (col_key, _) in enumerate(avail_map, start=1):
            c = ws_tx.cell(row=r_idx, column=c_idx, value=r[col_key])
            c.font = Font(name="Plus Jakarta Sans", size=9, color=DARK)
            c.border = bdr
            if col_key in rp_cols:
                c.number_format = '#,##0'
    for col in ws_tx.columns:
        max_len = max((len(str(c.value or "")) for c in col[:80]), default=12)
        ws_tx.column_dimensions[get_column_letter(col[0].column)].width = min(max(max_len + 3, 12), 38)

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf.getvalue()

@st.cache_data(ttl=300, max_entries=12, show_spinner=False)
def build_voucher_excel_bytes(vc_sub):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "E-Wallet Vouchers"

    DARK = "231F20"
    TEAL = "41BDB5"
    BORDER_C = "D5E2E4"
    thin = Side(style="thin", color=BORDER_C)
    med = Side(style="medium", color=TEAL)
    bdr = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws["A1"] = "DAVIES PAINTS INDONESIA | E-WALLET VOUCHER CLAIMS & PAYOUT REPORT"
    ws["A1"].font = Font(name="Plus Jakarta Sans", size=13, bold=True, color=DARK)
    ws["A2"] = f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')} | Total Records: {len(vc_sub)}"
    ws["A2"].font = Font(name="Plus Jakarta Sans", size=10, italic=True, color="3D92A1")

    vc_header_map = [
        ("claim_id", "Claim ID"),
        ("claim_timestamp", "Claim Timestamp"),
        ("claim_date", "Claim Date"),
        ("claim_month", "Claim Month"),
        ("customer_name", "Customer Name"),
        ("customer_phone", "Customer Phone"),
        ("customer_email", "Customer Email"),
        ("store_name", "Store Name"),
        ("receipt_no", "Receipt No"),
        ("receipt_link", "Receipt Link"),
        ("merchant", "Merchant"),
        ("ewallet_account", "E-Wallet No"),
        ("account_holder_name", "Account Holder Name"),
        ("sales_include_rp", "Sales Include (Rp)"),
        ("applied_min_spend_rp", "Applied Min Spend (Rp)"),
        ("calculated_qty", "Calculated Qty"),
        ("calculated_voucher_rp", "Calculated Voucher (Rp)"),
        ("recorded_qty", "Recorded Qty"),
        ("recorded_spent_rp", "Recorded Spent (Rp)"),
        ("claim_status", "Claim Status"),
        ("fraud_flags", "Fraud Flags"),
        ("note", "Note"),
    ]
    avail_map = [(col, label) for col, label in vc_header_map if col in vc_sub.columns]
    df_e = vc_sub[[c for c, _ in avail_map]].copy()
    if "claim_date" in df_e.columns:
        sort_cols = ["claim_date"] + (["claim_timestamp"] if "claim_timestamp" in df_e.columns else [])
        df_e = df_e.sort_values(sort_cols, ascending=True, na_position="first").reset_index(drop=True)

    for c_idx, (_, h_label) in enumerate(avail_map, start=1):
        c = ws.cell(row=4, column=c_idx, value=h_label)
        c.font = Font(name="Plus Jakarta Sans", size=10, bold=True, color="FFFFFF")
        c.fill = PatternFill("solid", fgColor=DARK)
        c.alignment = Alignment(horizontal="center", vertical="center")
        c.border = Border(left=thin, right=thin, top=med, bottom=med)

    for r_idx, (_, r) in enumerate(df_e.iterrows(), start=5):
        for c_idx, (col_key, _) in enumerate(avail_map, start=1):
            c = ws.cell(row=r_idx, column=c_idx, value=r[col_key])
            c.font = Font(name="Plus Jakarta Sans", size=9, color=DARK)
            c.border = bdr
            if col_key.endswith("_rp"):
                c.number_format = '#,##0'

    for col in ws.columns:
        max_len = max((len(str(c.value or "")) for c in col[:100]), default=12)
        ws.column_dimensions[get_column_letter(col[0].column)].width = min(max(max_len + 3, 13), 36)

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf.getvalue()

# ==============================================================================
# ADAPTIVE DARK & LIGHT MODE UI STYLING (DAVIES PAINTS PALETTE)
# ==============================================================================
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    :root {
        --dp-teal: #41BDB5;
        --dp-deep: #3D92A1;
        --dp-mint: #DBFFFB;
        --dp-dark: #231F20;
        --dp-sidebar-bg: #F4F9F9;
        --dp-sidebar-border: #DCE7E8;
        --dp-card-bg: #FFFFFF;
        --dp-card-border: #E4ECEE;
        --dp-text-main: #231F20;
        --dp-text-muted: #5C6B70;
    }

    @media (prefers-color-scheme: dark) {
        :root {
            --dp-sidebar-bg: #151C1E;
            --dp-sidebar-border: #28363A;
            --dp-card-bg: #1B2326;
            --dp-card-border: #2C3B40;
            --dp-text-main: #F1F6F7;
            --dp-text-muted: #9EB2B8;
        }
    }

    [data-theme="dark"], .stApp[data-theme="dark"] {
        --dp-sidebar-bg: #151C1E;
        --dp-sidebar-border: #28363A;
        --dp-card-bg: #1B2326;
        --dp-card-border: #2C3B40;
        --dp-text-main: #F1F6F7;
        --dp-text-muted: #9EB2B8;
    }

    html, body, [class*="css"] {
        font-family: 'Plus Jakarta Sans', sans-serif;
    }
    .block-container {
        padding-top: 3.75rem !important;
        padding-bottom: 2.5rem !important;
        max-width: 1460px;
    }
    header[data-testid="stHeader"] {
        background: transparent !important;
    }
    .main-header {
        background: linear-gradient(125deg, #231F20 0%, #27373A 52%, #3D92A1 100%);
        padding: 1.35rem 1.8rem;
        border-radius: 12px;
        color: #FFFFFF !important;
        margin-bottom: 1.25rem;
        border-left: 5px solid #41BDB5;
        box-shadow: 0 4px 14px rgba(0, 0, 0, 0.18);
        display: flex;
        justify-content: space-between;
        align-items: center;
        flex-wrap: wrap;
        gap: 1rem;
    }
    .main-header .brand-kicker {
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 1.5px;
        text-transform: uppercase;
        color: #41BDB5 !important;
        margin-bottom: 0.2rem;
    }
    .main-header h1 {
        margin: 0;
        font-size: 1.48rem;
        font-weight: 700;
        color: #FFFFFF !important;
    }
    .main-header p {
        margin: 0.25rem 0 0 0;
        font-size: 0.87rem;
        color: #DBFFFB !important;
        opacity: 0.94;
    }
    .header-pill {
        background: rgba(219, 255, 251, 0.14);
        border: 1px solid rgba(65, 189, 181, 0.5);
        color: #DBFFFB !important;
        padding: 0.42rem 0.95rem;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 600;
    }
    .kpi-card {
        background: var(--dp-card-bg);
        border: 1px solid var(--dp-card-border);
        border-top: 4px solid #41BDB5;
        border-radius: 10px;
        padding: 1.0rem 1.15rem;
        box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);
        height: 100%;
    }
    .kpi-card.accent-deep { border-top-color: #3D92A1; }
    .kpi-card.accent-warn { border-top-color: #E5A93B; }
    .kpi-card.accent-alert { border-top-color: #E05A5A; }
    .kpi-label {
        font-size: 0.74rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.5px;
        color: var(--dp-text-muted) !important;
        margin-bottom: 0.35rem;
    }
    .kpi-value-row {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 0.5rem;
    }
    .kpi-value {
        font-size: 1.5rem;
        font-weight: 800;
        color: var(--dp-text-main) !important;
        line-height: 1.15;
    }
    .kpi-badge {
        background-color: rgba(65, 189, 181, 0.18);
        color: #41BDB5 !important;
        font-size: 0.72rem;
        font-weight: 700;
        padding: 0.2rem 0.58rem;
        border-radius: 999px;
        border: 1px solid rgba(65, 189, 181, 0.45);
        white-space: nowrap;
    }
    .kpi-sub {
        font-size: 0.75rem;
        color: var(--dp-text-muted) !important;
        margin-top: 0.38rem;
    }
    .section-title {
        font-size: 1.05rem;
        font-weight: 700;
        margin: 0.4rem 0 0.75rem 0;
        display: flex;
        align-items: center;
        gap: 0.55rem;
    }
    .section-dot {
        width: 9px;
        height: 9px;
        border-radius: 50%;
        background: #41BDB5;
        display: inline-block;
    }

    section[data-testid="stSidebar"] {
        background-color: var(--dp-sidebar-bg) !important;
        border-right: 1px solid var(--dp-sidebar-border) !important;
    }
    section[data-testid="stSidebar"] > div {
        background-color: var(--dp-sidebar-bg) !important;
    }
    section[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p,
    section[data-testid="stSidebar"] [data-testid="stRadio"] label,
    section[data-testid="stSidebar"] [data-testid="stRadio"] label p {
        color: var(--dp-text-main) !important;
    }
    .sidebar-brand {
        padding: 0.3rem 0.2rem 0.85rem 0.2rem;
        border-bottom: 1px solid var(--dp-sidebar-border);
        margin-bottom: 0.9rem;
    }
    .sidebar-brand-title {
        font-size: 0.98rem;
        font-weight: 800;
        color: var(--dp-text-main) !important;
    }
    .sidebar-brand-sub {
        font-size: 0.75rem;
        color: #41BDB5 !important;
        font-weight: 600;
    }
    .db-stat-box {
        background: var(--dp-card-bg);
        border: 1px solid var(--dp-sidebar-border);
        border-left: 4px solid #41BDB5;
        border-radius: 9px;
        padding: 0.85rem 0.95rem;
        font-size: 0.81rem;
        color: var(--dp-text-main) !important;
    }
    .db-stat-box .stat-header {
        font-weight: 700;
        color: #41BDB5 !important;
        font-size: 0.73rem;
        text-transform: uppercase;
        margin-bottom: 0.45rem;
    }
    .db-stat-row {
        display: flex;
        justify-content: space-between;
        padding: 0.22rem 0;
        border-bottom: 1px dashed var(--dp-sidebar-border);
    }
    .db-stat-row:last-child { border-bottom: none; }
    .db-stat-val { font-weight: 700; color: var(--dp-text-main) !important; }

    .stButton > button[kind="primary"] {
        background-color: #41BDB5;
        color: #231F20;
        font-weight: 700;
        border: none;
        border-radius: 7px;
    }
    .stButton > button[kind="primary"]:hover {
        background-color: #3D92A1;
        color: #FFFFFF;
    }
</style>
""", unsafe_allow_html=True)

def append_summary_row(df, mode="Sum", label_col=None, avg_cols=None):
    """Appends a dynamic summary row (Sum, Average, Min, Max, Count) to a dataframe."""
    if df.empty:
        return df
    out = df.copy()
    num_cols = out.select_dtypes(include=[np.number]).columns.tolist()
    if not num_cols:
        return out
    summary_data = {}
    first_col = label_col if (label_col and label_col in out.columns) else out.columns[0]
    for c in out.columns:
        if c == first_col:
            summary_data[c] = f"TOTAL · {mode.upper()}"
        elif c in num_cols:
            s = pd.to_numeric(out[c], errors="coerce").dropna()
            if s.empty:
                summary_data[c] = 0
            elif mode == "Sum":
                if avg_cols and c in avg_cols:
                    summary_data[c] = round(float(s.mean()), 1)
                else:
                    summary_data[c] = float(s.sum())
            elif mode == "Average":
                summary_data[c] = round(float(s.mean()), 2)
            elif mode == "Min":
                summary_data[c] = float(s.min())
            elif mode == "Max":
                summary_data[c] = float(s.max())
            elif mode == "Count":
                summary_data[c] = int(s.count())
        else:
            summary_data[c] = f"{len(out)} rows" if c == out.columns[1] and len(out.columns) > 1 else "-"
    return pd.concat([out, pd.DataFrame([summary_data])], ignore_index=True)

def style_total_row(df_with_total, raw_len):
    """Highlights the appended TOTAL summary row with guaranteed visible contrast in both light & dark modes."""
    def _row_css(row):
        if row.name >= raw_len:
            return [
                "background-color: #D6F5F2; "
                "color: #1A202C; "
                "font-weight: 800; "
                "border-top: 2px solid #41BDB5;"
            ] * len(row)
        return [""] * len(row)
    return df_with_total.style.apply(_row_css, axis=1)

def render_selection_inspector(df_source, selected_rows, numeric_cols, default_metric, key_prefix):
    """Renders an Excel-style status bar (Count, Sum, Average, Min, Max) for selected rows."""
    sub = df_source.iloc[selected_rows] if selected_rows else df_source
    scope_lbl = f"Selected Rows ({len(sub)})" if selected_rows else f"All Visible Rows ({len(sub)})"
    c1, c2 = st.columns([1.2, 2.8])
    with c1:
        metric_col = st.selectbox(
            f"Quick Calc Column ({scope_lbl}):",
            options=numeric_cols,
            index=numeric_cols.index(default_metric) if default_metric in numeric_cols else 0,
            key=f"{key_prefix}_metric"
        )
    s = pd.to_numeric(sub[metric_col], errors="coerce").dropna()
    cnt_v = int(s.count())
    sum_v = float(s.sum()) if cnt_v else 0.0
    avg_v = float(s.mean()) if cnt_v else 0.0
    min_v = float(s.min()) if cnt_v else 0.0
    max_v = float(s.max()) if cnt_v else 0.0
    is_usd = "(USD)" in metric_col
    is_rp = "(Rp)" in metric_col
    is_pct = "(%)" in metric_col
    def _fmt(v):
        if is_usd:
            return f"${v:,.2f}"
        if is_rp:
            return fmt_idr(v)
        if is_pct:
            return f"{v:.1f}%"
        return f"{v:,.1f}"
    with c2:
        st.markdown(
            f"<div style='margin-top:1.68rem;padding:0.55rem 0.95rem;border-radius:8px;"
            f"background:rgba(65,189,181,0.12);border:1px solid rgba(65,189,181,0.4);font-size:0.84rem;'>"
            f"<b>{scope_lbl}</b> &nbsp;|&nbsp; "
            f"<b>Count:</b> {cnt_v:,} &nbsp;|&nbsp; "
            f"<b>Sum:</b> {_fmt(sum_v)} &nbsp;|&nbsp; "
            f"<b>Average:</b> {_fmt(avg_v)} &nbsp;|&nbsp; "
            f"<b>Min:</b> {_fmt(min_v)} &nbsp;|&nbsp; "
            f"<b>Max:</b> {_fmt(max_v)}"
            f"</div>",
            unsafe_allow_html=True
        )

def render_kpi(label, value, badge="", sub="", accent=""):
    b_html = f'<span class="kpi-badge">{badge}</span>' if badge else ""
    s_html = f'<div class="kpi-sub">{sub}</div>' if sub else ""
    st.markdown(
        f'<div class="kpi-card {accent}">'
        f'<div class="kpi-label">{label}</div>'
        f'<div class="kpi-value-row"><div class="kpi-value">{value}</div>{b_html}</div>'
        f'{s_html}</div>',
        unsafe_allow_html=True
    )

def render_hdr(title):
    st.markdown(f'<div class="section-title"><span class="section-dot"></span><span>{title}</span></div>', unsafe_allow_html=True)

def fmt_idr(val):
    return f"Rp {val:,.0f}".replace(",", ".")

# ==============================================================================
# ROLE-BASED ACCESS GATE (OPTIONAL VIA STREAMLIT SECRETS FOR CLOUD DEPLOYMENT)
# ==============================================================================
def check_access_role():
    admin_pin = ""
    viewer_pin = ""
    try:
        admin_pin = str(st.secrets.get("ADMIN_PIN", "")).strip()
        viewer_pin = str(st.secrets.get("VIEWER_PIN", "")).strip()
    except Exception:
        pass
    if not admin_pin:
        admin_pin = os.environ.get("ADMIN_PIN", "").strip()
    if not viewer_pin:
        viewer_pin = os.environ.get("VIEWER_PIN", "").strip()

    if not admin_pin and not viewer_pin:
        return "Admin"

    if st.session_state.get("auth_role") in ("Admin", "Viewer"):
        return st.session_state["auth_role"]

    st.markdown(
        "<style>"
        "section[data-testid='stSidebar'], button[data-testid='collapsedControl'] {display: none !important;}"
        ".block-container {padding-top: 6rem !important;}"
        "</style>",
        unsafe_allow_html=True
    )
    _, mid_col, _ = st.columns([1.1, 1.4, 1.1])
    with mid_col:
        with st.container(border=True):
            st.markdown("### SS Event Portal Access Verification")
            st.caption("Enter your access PIN to view live sales, ROI reports, or manage payouts.")
            entered_pin = st.text_input("Access PIN:", type="password", placeholder="Enter PIN...")
            if st.button("Unlock Portal", type="primary", use_container_width=True):
                if admin_pin and entered_pin == admin_pin:
                    st.session_state["auth_role"] = "Admin"
                    st.rerun()
                elif viewer_pin and entered_pin == viewer_pin:
                    st.session_state["auth_role"] = "Viewer"
                    st.rerun()
                else:
                    st.error("Invalid PIN. Please check with the Event / Marketing Coordinator.")
    st.stop()

user_role = check_access_role()

# ==============================================================================
# HEADER & SIDEBAR NAVIGATION
# ==============================================================================
st.markdown(
    '<div class="main-header">'
    '<div>'
    '<div class="brand-kicker">DAVIES PAINTS INDONESIA</div>'
    '<h1>SS Event Sales, Incentive & E-Wallet Voucher Hub</h1>'
    '<p>Daily sales monitoring, Partner POS reconciliation, PIC incentive engine & digital voucher security tracker.</p>'
    '</div>'
    '<div class="header-pill">Auto Compile & Voucher Security</div>'
    '</div>',
    unsafe_allow_html=True
)

tx_all, sal_df, pic_df, tier_df, rules_df, voucher_all, cost_df, usd_rate_db, def_service_db, min_achv_pct_db = load_all_tables()

pending_vc = pd.DataFrame()
if not voucher_all.empty:
    pending_vc = voucher_all[voucher_all["claim_status"] == "Pending"]

with st.sidebar:
    st.markdown(
        '<div class="sidebar-brand">'
        '<div class="sidebar-brand-title">SS EVENT PORTAL</div>'
        '<div class="sidebar-brand-sub">Sales, Incentive & Voucher Hub</div>'
        '</div>',
        unsafe_allow_html=True
    )
    all_nav_items = [
        "Dashboard Overview & Incentive",
        "Event Budget & ROI (IDR/USD)",
        "E-Wallet Vouchers & Fraud Check",
        "Filter Transactions & Export",
        "Upload & Update Excel Data",
        "Manage Data (Edit & Delete)",
        "Master PIC, Area Salary & Rules"
    ]
    nav_items = all_nav_items if user_role == "Admin" else [
        "Dashboard Overview & Incentive",
        "Event Budget & ROI (IDR/USD)",
        "Filter Transactions & Export"
    ]
    menu = st.radio(
        "Navigation",
        nav_items,
        label_visibility="collapsed"
    )
    db_mode_lbl = "Turso Cloud SQLite (Synced)" if is_cloud_db_active() else "Local SQLite (Offline PC)"
    st.caption(f"Role: **{user_role}** | DB: **{db_mode_lbl}**")
    if st.session_state.get("auth_role") in ("Admin", "Viewer"):
        if st.button("Lock / Switch Role", use_container_width=True):
            st.session_state.pop("auth_role", None)
            st.rerun()
    st.divider()
    tot_vol_all = tx_all["total_volume"].sum() if not tx_all.empty else 0.0
    tot_rp_all = tx_all["sales_rp"].sum() if not tx_all.empty else 0.0
    if not voucher_all.empty:
        done_mask = voucher_all["claim_status"] == "Done"
        done_vals = np.where(
            voucher_all.loc[done_mask, "recorded_spent_rp"].fillna(0) > 0,
            voucher_all.loc[done_mask, "recorded_spent_rp"].fillna(0),
            voucher_all.loc[done_mask, "calculated_voucher_rp"].fillna(0)
        )
        tot_vc_spent = float(done_vals.sum())
    else:
        tot_vc_spent = 0.0
    pend_vc_rp = float(pending_vc["calculated_voucher_rp"].sum()) if not pending_vc.empty else 0.0

    st.markdown(
        f'<div class="db-stat-box">'
        f'<div class="stat-header">Live Database Pulse</div>'
        f'<div class="db-stat-row"><span>Sales Rows</span><span class="db-stat-val">{len(tx_all):,}</span></div>'
        f'<div class="db-stat-row"><span>Total Volume</span><span class="db-stat-val">{tot_vol_all:,.1f} L/Kg</span></div>'
        f'<div class="db-stat-row"><span>Sales Revenue</span><span class="db-stat-val">{fmt_idr(tot_rp_all)}</span></div>'
        f'<div class="db-stat-row"><span>Voucher Paid</span><span class="db-stat-val">{fmt_idr(tot_vc_spent)}</span></div>'
        f'<div class="db-stat-row"><span>Pending Vouchers</span><span class="db-stat-val">{len(pending_vc)} ({fmt_idr(pend_vc_rp)})</span></div>'
        f'</div>',
        unsafe_allow_html=True
    )

# ==============================================================================
# PAGE 1: DASHBOARD OVERVIEW & INCENTIVE CALCULATOR
# ==============================================================================
if menu == "Dashboard Overview & Incentive":
    if tx_all.empty and voucher_all.empty:
        st.info("No sales or voucher data in the database yet. Open **Upload & Update Excel Data** to import your files.")
    elif tx_all.empty and not voucher_all.empty:
        st.warning(
            "You have uploaded **E-Wallet Voucher Claims**, which are tracked separately under **E-Wallet Vouchers & Fraud Check**. "
            "To calculate **PIC Sales Incentive Payout**, please also upload your **Store Form / Sales Report** under **Upload & Update Excel Data**."
        )
    else:
        with st.container(border=True):
            fc1, fc2, fc3, fc4 = st.columns([1.2, 1.3, 1.2, 1.3])
            with fc1:
                filter_mode = st.selectbox("Period Mode:", ["Monthly", "Custom Date Range", "All Periods"])
            months_avail = sorted(tx_all["tx_month"].dropna().unique().tolist(), reverse=True)
            with fc2:
                if filter_mode == "Monthly":
                    sel_month = st.selectbox("Select Month:", months_avail)
                    period_label = f"Month {sel_month}"
                    num_months = 1
                elif filter_mode == "Custom Date Range":
                    _dt_all = pd.to_datetime(tx_all["tx_date"], errors="coerce").dropna()
                    min_d = _dt_all.min().date() if not _dt_all.empty else date.today()
                    max_d = _dt_all.max().date() if not _dt_all.empty else date.today()
                    d_range = st.date_input("Start - End Date:", value=(min_d, max_d), min_value=min_d, max_value=max_d)
                    if isinstance(d_range, tuple) and len(d_range) == 2:
                        d_start, d_end = d_range
                    else:
                        d_start = d_end = d_range[0] if isinstance(d_range, tuple) else d_range
                    period_label = f"{d_start} to {d_end}"
                    num_months = max(1, round(((d_end - d_start).days + 1) / 30))
                else:
                    period_label = "All Periods"
                    num_months = max(1, len(months_avail))
                    st.markdown("<div style='padding-top:1.9rem;font-size:0.85rem;color:#41BDB5;font-weight:600;'>Showing all recorded months</div>", unsafe_allow_html=True)

            pic_options = ["All PICs"] + pic_df["pic_name"].tolist()
            with fc3:
                sel_pic = st.selectbox("Filter PIC:", pic_options)
            store_options = ["All Stores"] + sorted([s for s in tx_all["store_name"].dropna().unique() if s != ""])
            with fc4:
                sel_store = st.selectbox("Filter Store:", store_options)

            auto_scope_pics = st.checkbox(
                "Auto-adjust quota to active PICs in selected period / store",
                value=True,
                key="chk_auto_scope_pics"
            )

        tx_f = tx_all.copy()
        if filter_mode == "Monthly":
            tx_f = tx_f[tx_f["tx_month"] == sel_month]
        elif filter_mode == "Custom Date Range":
            tx_f = tx_f[(tx_f["tx_date"] >= str(d_start)) & (tx_f["tx_date"] <= str(d_end))]

        if sel_store != "All Stores":
            tx_f = tx_f[tx_f["store_name"] == sel_store]

        pic_sub = pic_df.copy()
        if sel_pic != "All PICs":
            pic_sub = pic_sub[pic_sub["pic_name"] == sel_pic]
            aliases = {sel_pic.upper()}
            for a in str(pic_sub.iloc[0]["sales_aliases"]).split(","):
                if a.strip():
                    aliases.add(a.strip().upper())
            tx_f = tx_f[tx_f["pic_name"].str.upper().str.strip().isin(aliases)]
        elif auto_scope_pics:
            if filter_mode == "Monthly":
                def pic_in_month(row):
                    af = str(row.get("active_from") or "").strip()[:7]
                    at = str(row.get("active_to") or "").strip()[:7]
                    if af and sel_month < af:
                        return False
                    if at and sel_month > at:
                        return False
                    return True
                pic_sub = pic_sub[pic_sub.apply(pic_in_month, axis=1)].copy()

            if not tx_f.empty and not pic_sub.empty:
                active_names_in_tx = {str(x).strip().upper() for x in tx_f["pic_name"].dropna().unique() if str(x).strip() != ""}
                def pic_has_tx(row):
                    aliases = {str(row["pic_name"]).strip().upper()}
                    for a in str(row.get("sales_aliases", "")).split(","):
                        if a.strip():
                            aliases.add(a.strip().upper())
                    return bool(aliases & active_names_in_tx)
                matched_active = pic_sub[pic_sub.apply(pic_has_tx, axis=1)].copy()
                if not matched_active.empty:
                    pic_sub = matched_active
            elif not pic_sub.empty:
                act_only = pic_sub[pic_sub["active_status"].str.lower() == "active"].copy()
                if not act_only.empty:
                    pic_sub = act_only

        inc_df = compute_incentive_summary(tx_f, sal_df, pic_sub, tier_df, num_months=num_months, min_achv_pct=min_achv_pct_db)

        mapped_aliases = set()
        for _, pr in pic_df.iterrows():
            mapped_aliases.add(str(pr["pic_name"]).strip().upper())
            for al in str(pr.get("sales_aliases", "")).split(","):
                if al.strip():
                    mapped_aliases.add(al.strip().upper())
        unmapped_pics = sorted({
            str(x).strip() for x in tx_f["pic_name"].dropna().unique()
            if str(x).strip() != "" and str(x).strip().upper() not in mapped_aliases
        })
        if unmapped_pics:
            st.warning(
                f"**Unmapped PIC Names Detected in Sales Data:** `{', '.join(unmapped_pics)}` are not yet registered or aliased in **Master PIC, Area Salary & Rules**, so their volume is excluded from Incentive Payout."
            )

        tot_omzet = tx_f["sales_rp"].sum()
        tot_vol = tx_f["total_volume"].sum()
        tot_target = inc_df["Total Target (L/Kg)"].sum()
        overall_achv = (tot_vol / tot_target * 100.0) if tot_target > 0 else 0.0

        tot_t_prem = inc_df["Target Premium"].sum()
        tot_a_prem = inc_df["Achv Premium"].sum()
        prem_achv_pct = (tot_a_prem / tot_t_prem * 100.0) if tot_t_prem > 0 else 0.0

        tot_t_med = inc_df["Target Medium"].sum()
        tot_a_med = inc_df["Achv Medium"].sum()
        med_achv_pct = (tot_a_med / tot_t_med * 100.0) if tot_t_med > 0 else 0.0

        tot_inc_rp = inc_df["Total Incentive (Rp)"].sum()
        eligible_cnt = int((inc_df["Total Incentive (Rp)"] > 0).sum())

        k1, k2, k3, k4 = st.columns(4)
        with k1:
            render_kpi("Total Sales Revenue", fmt_idr(tot_omzet), badge=f"{len(tx_f):,} receipts", sub=period_label)
        with k2:
            render_kpi("Total Volume Sold", f"{tot_vol:,.1f} L/Kg", badge=f"Target {tot_target:,.0f}", sub="Combined Premium + Medium volume", accent="accent-deep")
        with k3:
            render_kpi(
                "Premium / Medium",
                f"{prem_achv_pct:.1f}% / {med_achv_pct:.1f}%",
                badge=f"{min_achv_pct_db:.0f}% Tier",
                sub=f"Total {overall_achv:.1f}%"
            )
        with k4:
            sub_inc = f"{eligible_cnt} PIC Qualified (>= {min_achv_pct_db:.0f}% Prem or Med)" if eligible_cnt > 0 else f"No PIC reached {min_achv_pct_db:.0f}% tier target yet"
            render_kpi("Total Incentive Payout", fmt_idr(tot_inc_rp), badge=f"{eligible_cnt} PIC Eligible", sub=sub_inc)

        st.markdown("<div style='height:0.8rem;'></div>", unsafe_allow_html=True)

        render_hdr("PIC Achievement & Incentive Breakdown")
        inc_agg_mode = st.selectbox("Summary Row Function:", ["Sum", "Average", "Min", "Max", "Count"], key="inc_agg_mode")
        inc_display = append_summary_row(
            inc_df,
            mode=inc_agg_mode,
            label_col="PIC Name",
            avg_cols=["Prem Achv (%)", "Med Achv (%)", "Total Achv (%)", "Rate Prem (Rp/L)", "Rate Med (Rp/L)"]
        )
        inc_event = st.dataframe(
            style_total_row(inc_display, len(inc_df)),
            use_container_width=True,
            hide_index=True,
            on_select="rerun",
            selection_mode="multi-row",
            key="tbl_inc_summary",
            column_config={
                "PIC Name": st.column_config.TextColumn("PIC Name", width="medium"),
                "Area": st.column_config.TextColumn("Area", width="small"),
                "Base Salary (Rp)": st.column_config.NumberColumn("Base Salary (Rp)", format="Rp %,d"),
                "Target Premium": st.column_config.NumberColumn("Target Prem.", format="%.0f"),
                "Achv Premium": st.column_config.NumberColumn("Achv Prem.", format="%.1f"),
                "Prem Achv (%)": st.column_config.ProgressColumn("Prem Achv (%)", format="%.1f%%", min_value=0, max_value=120),
                "Rate Prem (Rp/L)": st.column_config.NumberColumn("Rate Prem.", format="Rp %,d"),
                "Inc Premium (Rp)": st.column_config.NumberColumn("Inc Prem. (Rp)", format="Rp %,d"),
                "Target Medium": st.column_config.NumberColumn("Target Med.", format="%.0f"),
                "Achv Medium": st.column_config.NumberColumn("Achv Med.", format="%.1f"),
                "Med Achv (%)": st.column_config.ProgressColumn("Med Achv (%)", format="%.1f%%", min_value=0, max_value=120),
                "Rate Med (Rp/L)": st.column_config.NumberColumn("Rate Med.", format="Rp %,d"),
                "Inc Medium (Rp)": st.column_config.NumberColumn("Inc Med. (Rp)", format="Rp %,d"),
                "Total Target (L/Kg)": st.column_config.NumberColumn("Total Target", format="%.0f"),
                "Total Achv (L/Kg)": st.column_config.NumberColumn("Total Achv", format="%.1f"),
                "Total Achv (%)": st.column_config.NumberColumn("Total Achv (%)", format="%.1f%%"),
                "Total Incentive (Rp)": st.column_config.NumberColumn("Total Incentive (Rp)", format="Rp %,d"),
                "Total Revenue (Rp)": st.column_config.NumberColumn("Total Revenue (Rp)", format="Rp %,d"),
                "Receipts": st.column_config.NumberColumn("Receipts", format="%d"),
                "Incentive Status": st.column_config.TextColumn("Status", width="medium"),
            }
        )
        sel_inc_rows = [i for i in inc_event.selection.rows if i < len(inc_df)]
        inc_num_cols = ["Total Revenue (Rp)", "Total Achv (L/Kg)", "Achv Premium", "Achv Medium", "Total Incentive (Rp)", "Inc Premium (Rp)", "Inc Medium (Rp)", "Base Salary (Rp)"]
        render_selection_inspector(inc_df, sel_inc_rows, inc_num_cols, "Total Revenue (Rp)", "inc_sel")

        tx_f_enriched = enrich_transactions_with_vouchers(tx_f, voucher_all)
        ex_c1, ex_c2, _ = st.columns([1.25, 1.25, 2])
        with ex_c1:
            xl_bytes = build_incentive_excel_bytes(tx_f_enriched, inc_df, sal_df, tier_df, period_label, min_achv_pct=min_achv_pct_db, num_months=num_months)
            st.download_button(
                "Export Sales & Incentive Report (.xlsx)",
                data=xl_bytes,
                file_name=_safe_filename(f"SS Event Incentive {period_label}.xlsx"),
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                type="primary",
                use_container_width=True
            )
        with ex_c2:
            st.download_button(
                "Export Incentive Summary (.csv)",
                data=df_to_csv_bytes(inc_df),
                file_name=_safe_filename(f"Incentive Summary {period_label}.csv"),
                mime="text/csv",
                use_container_width=True
            )

        st.markdown("<div style='height:0.6rem;'></div>", unsafe_allow_html=True)

        col_ch1, col_ch2 = st.columns([1.45, 1])
        with col_ch1:
            render_hdr("Daily Sales Trend (Volume & Revenue)")
            if not tx_f.empty:
                daily_df = (
                    tx_f.groupby("tx_date", as_index=False)
                    .agg(
                        Receipts=("tx_id", "count"),
                        Total_Volume=("total_volume", "sum"),
                        Revenue_Rp=("sales_rp", "sum")
                    )
                    .sort_values("tx_date")
                )
                if HAS_PLOTLY:
                    fig_d = px.bar(
                        daily_df,
                        x="tx_date",
                        y="Total_Volume",
                        text="Total_Volume",
                        hover_data={"Revenue_Rp": ":,.0f", "Receipts": ":,"},
                        color_discrete_sequence=["#41BDB5"]
                    )
                    fig_d.update_traces(texttemplate="%{text:.1f}", textposition="outside", cliponaxis=False)
                    max_v = float(daily_df["Total_Volume"].max()) if not daily_df.empty else 10.0
                    fig_d.update_layout(
                        height=330,
                        margin=dict(l=10, r=10, t=30, b=10),
                        plot_bgcolor="rgba(0,0,0,0)",
                        paper_bgcolor="rgba(0,0,0,0)",
                        xaxis_title="Date",
                        yaxis_title="Volume (L/Kg)",
                        yaxis=dict(range=[0, max_v * 1.2], gridcolor="rgba(128,148,152,0.2)"),
                        font=dict(family="Plus Jakarta Sans")
                    )
                    st.plotly_chart(fig_d, use_container_width=True)
                else:
                    st.bar_chart(daily_df.set_index("tx_date")["Total_Volume"], color="#41BDB5")

        with col_ch2:
            render_hdr("Store Performance Leaderboard")
            if not tx_f.empty:
                st_df = (
                    tx_f.groupby("store_name", as_index=False)
                    .agg(
                        Receipts=("tx_id", "count"),
                        Volume=("total_volume", "sum"),
                        Revenue_Rp=("sales_rp", "sum")
                    )
                    .sort_values("Volume", ascending=False)
                )
                st.dataframe(
                    st_df,
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "store_name": st.column_config.TextColumn("Store Name", width="medium"),
                        "Receipts": st.column_config.NumberColumn("Receipts", format="%d"),
                        "Volume": st.column_config.NumberColumn("Volume", format="%.1f"),
                        "Revenue_Rp": st.column_config.NumberColumn("Revenue (Rp)", format="Rp %,d"),
                    }
                )

# ==============================================================================
# PAGE 2: EVENT BUDGET, COST LEDGER & ROI INTELLIGENCE (IDR & USD)
# ==============================================================================
elif menu == "Event Budget & ROI (IDR/USD)":
    render_hdr("Event & Campaign ROI Intelligence (Monthly & Area Breakdown in IDR & USD)")

    with st.container(border=True):
        rc_top1, rc_top2, rc_top3, rc_top4 = st.columns([1.15, 1.15, 1.1, 1.3])
        with rc_top1:
            live_usd_rate = st.number_input(
                "USD Exchange Rate (Rp / USD):",
                min_value=1000.0,
                max_value=100000.0,
                value=float(usd_rate_db),
                step=100.0,
                format="%.0f",
                key="input_usd_rate"
            )
        with rc_top2:
            live_def_srv = st.number_input(
                "Default Monthly Vehicle Service (Rp):",
                min_value=0.0,
                max_value=50000000.0,
                value=float(def_service_db),
                step=25000.0,
                format="%.0f",
                key="input_def_service"
            )
        with rc_top3:
            st.markdown("<div style='height:1.72rem;'></div>", unsafe_allow_html=True)
            if st.button("Save Rate & Default Service", type="primary", use_container_width=True):
                conn = get_db_conn()
                conn.execute("INSERT OR REPLACE INTO app_settings (setting_key, setting_value) VALUES ('usd_rate', ?)", (str(live_usd_rate),))
                conn.execute("INSERT OR REPLACE INTO app_settings (setting_key, setting_value) VALUES ('default_service_rp', ?)", (str(live_def_srv),))
                conn.commit()
                conn.close()
                st.cache_data.clear()
                st.toast(f"Saved rate Rp {live_usd_rate:,.0f}/USD & service Rp {live_def_srv:,.0f}/mo!")
                st.rerun()
        with rc_top4:
            st.markdown(
                f"<div style='padding-top:1.75rem;font-size:0.83rem;color:#41BDB5;font-weight:600;'>"
                f"Active Rate: Rp {live_usd_rate:,.0f} = $1.00 USD"
                f"</div>",
                unsafe_allow_html=True
            )

    roi_all_df = compute_event_roi_matrix(
        tx_all, voucher_all, sal_df, pic_df, tier_df, cost_df, live_usd_rate, live_def_srv, min_achv_pct=min_achv_pct_db
    )

    if roi_all_df.empty:
        st.info("No sales, voucher, or cost data available yet. Upload your sales/voucher data or add a monthly cost entry below.")
    else:
        with st.container(border=True):
            rf1, rf2, rf3 = st.columns([1.2, 1.2, 1.4])
            with rf1:
                m_opts = ["All Months"] + sorted(roi_all_df["Month"].unique().tolist(), reverse=True)
                sel_roi_month = st.selectbox("Filter Month:", m_opts, key="sel_roi_month")
            with rf2:
                a_opts = ["All Areas"] + sorted(roi_all_df["Area"].unique().tolist())
                sel_roi_area = st.selectbox("Filter Area:", a_opts, key="sel_roi_area")
            with rf3:
                currency_focus = st.selectbox(
                    "KPI Headline Currency:",
                    ["Dual View (IDR Primary + USD Badge)", "USD Primary + IDR Badge"],
                    key="sel_curr_focus"
                )

        roi_f = roi_all_df.copy()
        if sel_roi_month != "All Months":
            roi_f = roi_f[roi_f["Month"] == sel_roi_month]
        if sel_roi_area != "All Areas":
            roi_f = roi_f[roi_f["Area"] == sel_roi_area]

        tot_gross_rp = float(roi_f["Gross Sales (Rp)"].sum())
        tot_gross_usd = float(roi_f["Gross Sales (USD)"].sum())
        tot_cost_rp = float(roi_f["Total Event Cost (Rp)"].sum())
        tot_cost_usd = float(roi_f["Total Event Cost (USD)"].sum())
        tot_net_rp = float(roi_f["Net Contribution (Rp)"].sum())
        tot_net_usd = float(roi_f["Net Contribution (USD)"].sum())
        tot_vol_roi = float(roi_f["Total Volume (L/Kg)"].sum())

        agg_roi_pct = ((tot_gross_rp - tot_cost_rp) / tot_cost_rp * 100.0) if tot_cost_rp > 0 else 0.0
        agg_cost_ratio = (tot_cost_rp / tot_gross_rp * 100.0) if tot_gross_rp > 0 else 0.0
        agg_cpl_rp = (tot_cost_rp / tot_vol_roi) if tot_vol_roi > 0 else 0.0
        agg_cpl_usd = agg_cpl_rp / live_usd_rate if live_usd_rate > 0 else 0.0

        rk1, rk2, rk3, rk4 = st.columns(4)
        usd_first = currency_focus.startswith("USD Primary")
        with rk1:
            if usd_first:
                render_kpi("Gross Event Sales", f"${tot_gross_usd:,.2f}", badge=fmt_idr(tot_gross_rp), sub=f"{tot_vol_roi:,.1f} L/Kg total volume")
            else:
                render_kpi("Gross Event Sales", fmt_idr(tot_gross_rp), badge=f"${tot_gross_usd:,.2f}", sub=f"{tot_vol_roi:,.1f} L/Kg total volume")
        with rk2:
            if usd_first:
                render_kpi("Total Event Cost", f"${tot_cost_usd:,.2f}", badge=fmt_idr(tot_cost_rp), sub=f"Cost/Sales: {agg_cost_ratio:.1f}%", accent="accent-warn")
            else:
                render_kpi("Total Event Cost", fmt_idr(tot_cost_rp), badge=f"${tot_cost_usd:,.2f}", sub=f"Cost/Sales: {agg_cost_ratio:.1f}%", accent="accent-warn")
        with rk3:
            if usd_first:
                render_kpi("Net Event Contribution", f"${tot_net_usd:,.2f}", badge=f"ROI {agg_roi_pct:.1f}%", sub=fmt_idr(tot_net_rp), accent="accent-deep")
            else:
                render_kpi("Net Event Contribution", fmt_idr(tot_net_rp), badge=f"ROI {agg_roi_pct:.1f}%", sub=f"${tot_net_usd:,.2f} USD", accent="accent-deep")
        with rk4:
            if usd_first:
                render_kpi("Cost per Liter Sold", f"${agg_cpl_usd:,.2f} / L", badge=fmt_idr(agg_cpl_rp), sub="All-in salary, incentive, service & voucher")
            else:
                render_kpi("Cost per Liter Sold", f"{fmt_idr(agg_cpl_rp)} / L", badge=f"${agg_cpl_usd:,.2f} USD", sub="All-in salary, incentive, service & voucher")

        st.markdown("<div style='height:0.8rem;'></div>", unsafe_allow_html=True)

        render_hdr("Monthly & Area Event P&L and ROI Matrix (IDR & USD)")
        st.caption(
            "Includes **Base Salary**, **PIC Incentive**, **Vehicle Service (default Rp 150.000/mo)**, and **E-Wallet Vouchers (Paid + Pending)**."
        )

        sum_c1, sum_c2 = st.columns([1.1, 2.9])
        with sum_c1:
            roi_agg_mode = st.selectbox(
                "Summary Row Function:",
                ["Sum", "Average", "Min", "Max", "Count"],
                key="roi_agg_mode"
            )
        with sum_c2:
            st.markdown(
                "<div style='padding-top:1.95rem;font-size:0.81rem;color:#41BDB5;'>"
                "Tip: Click or Shift-select rows in the table below to inspect live Count, Sum, Average, Min & Max."
                "</div>",
                unsafe_allow_html=True
            )

        roi_display = append_summary_row(
            roi_f,
            mode=roi_agg_mode,
            label_col="Month",
            avg_cols=["ROI (%)", "Cost / Sales (%)", "Cost / Liter (Rp)", "Cost / Liter (USD)"]
        )

        roi_event = st.dataframe(
            style_total_row(roi_display, len(roi_f)),
            use_container_width=True,
            hide_index=True,
            on_select="rerun",
            selection_mode="multi-row",
            key="tbl_roi_matrix",
            column_config={
                "Month": st.column_config.TextColumn("Month", width="medium"),
                "Area": st.column_config.TextColumn("Area", width="small"),
                "Active PICs": st.column_config.NumberColumn("PICs", format="%d"),
                "Receipts": st.column_config.NumberColumn("Receipts", format="%d"),
                "Premium Vol (L/Kg)": st.column_config.NumberColumn("Prem. Vol", format="%.1f"),
                "Medium Vol (L/Kg)": st.column_config.NumberColumn("Med. Vol", format="%.1f"),
                "Total Volume (L/Kg)": st.column_config.NumberColumn("Total Vol", format="%.1f"),
                "Gross Sales (Rp)": st.column_config.NumberColumn("Gross Sales (Rp)", format="Rp %,d"),
                "Gross Sales (USD)": st.column_config.NumberColumn("Gross Sales (USD)", format="$%,.2f"),
                "Base Salary (Rp)": st.column_config.NumberColumn("Base Salary", format="Rp %,d"),
                "PIC Incentive (Rp)": st.column_config.NumberColumn("PIC Incentive", format="Rp %,d"),
                "Vehicle Service (Rp)": st.column_config.NumberColumn("Vehicle Service", format="Rp %,d"),
                "Other Ops Cost (Rp)": st.column_config.NumberColumn("Other Cost", format="Rp %,d"),
                "Voucher Paid (Rp)": st.column_config.NumberColumn("Voucher Paid", format="Rp %,d"),
                "Voucher Pending (Rp)": st.column_config.NumberColumn("Voucher Pend.", format="Rp %,d"),
                "Total Voucher (Rp)": st.column_config.NumberColumn("Total Voucher", format="Rp %,d"),
                "Total Event Cost (Rp)": st.column_config.NumberColumn("Total Cost (Rp)", format="Rp %,d"),
                "Total Event Cost (USD)": st.column_config.NumberColumn("Total Cost (USD)", format="$%,.2f"),
                "Net Contribution (Rp)": st.column_config.NumberColumn("Net Margin (Rp)", format="Rp %,d"),
                "Net Contribution (USD)": st.column_config.NumberColumn("Net Margin (USD)", format="$%,.2f"),
                "ROI (%)": st.column_config.NumberColumn("ROI (%)", format="%.1f%%"),
                "Cost / Sales (%)": st.column_config.NumberColumn("Cost/Sales", format="%.1f%%"),
                "Cost / Liter (Rp)": st.column_config.NumberColumn("Cost/L (Rp)", format="Rp %,d"),
                "Cost / Liter (USD)": st.column_config.NumberColumn("Cost/L (USD)", format="$%,.2f"),
                "Cost Note": st.column_config.TextColumn("Note", width="medium"),
            }
        )
        sel_roi_rows = [i for i in roi_event.selection.rows if i < len(roi_f)]
        roi_num_cols = [
            "Gross Sales (Rp)", "Gross Sales (USD)", "Total Event Cost (Rp)", "Total Event Cost (USD)",
            "Net Contribution (Rp)", "Net Contribution (USD)", "Total Volume (L/Kg)",
            "Base Salary (Rp)", "PIC Incentive (Rp)", "Vehicle Service (Rp)", "Total Voucher (Rp)", "ROI (%)"
        ]
        render_selection_inspector(roi_f, sel_roi_rows, roi_num_cols, "Gross Sales (Rp)", "roi_sel")

        tx_roi_sub = tx_all.copy()
        if not tx_roi_sub.empty:
            tx_roi_sub["area_name"] = [
                map_store_to_area(s, p, pic_df) for s, p in zip(tx_roi_sub["store_name"], tx_roi_sub["pic_name"])
            ]
            if sel_roi_month != "All Months":
                tx_roi_sub = tx_roi_sub[tx_roi_sub["tx_month"] == sel_roi_month]
            if sel_roi_area != "All Areas":
                tx_roi_sub = tx_roi_sub[tx_roi_sub["area_name"] == sel_roi_area]

        sku_summary = pd.DataFrame()
        if not tx_roi_sub.empty:
            tx_roi_sub["prod_family"] = tx_roi_sub["product"].apply(normalize_product_family)
            sku_summary = (
                tx_roi_sub.groupby(["prod_family", "product_tier"], as_index=False)
                .agg(
                    Receipts=("tx_id", "count"),
                    Volume_L_Kg=("total_volume", "sum"),
                    Sales_Rp=("sales_rp", "sum"),
                )
                .sort_values("Volume_L_Kg", ascending=False)
            )
            sku_summary["Sales_USD"] = (sku_summary["Sales_Rp"] / live_usd_rate).round(2)
            sku_summary = sku_summary.rename(columns={
                "prod_family": "Product Family",
                "product_tier": "Tier",
                "Volume_L_Kg": "Volume (L/Kg)",
                "Sales_Rp": "Sales (Rp)",
                "Sales_USD": "Sales (USD)"
            })

        re1, re2, _ = st.columns([1.35, 1.35, 1.8])
        with re1:
            roi_xl = build_roi_excel_bytes(roi_f, sku_summary, live_usd_rate)
            st.download_button(
                "Export Parent-Company ROI Report (.xlsx)",
                data=roi_xl,
                file_name=_safe_filename(f"SS_Event_ROI_Report_{sel_roi_month}_{sel_roi_area}.xlsx"),
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                type="primary",
                use_container_width=True
            )
        with re2:
            st.download_button(
                "Export ROI Matrix (.csv)",
                data=df_to_csv_bytes(roi_f),
                file_name=_safe_filename(f"SS_Event_ROI_{sel_roi_month}_{sel_roi_area}.csv"),
                mime="text/csv",
                use_container_width=True
            )

        st.markdown("<div style='height:0.6rem;'></div>", unsafe_allow_html=True)

        ch_r1, ch_r2 = st.columns([1.25, 1.15])
        with ch_r1:
            render_hdr("Revenue vs. Event Cost Breakdown by Month & Area")
            if HAS_PLOTLY and not roi_f.empty:
                chart_df = roi_f.copy()
                chart_df["Period_Area"] = chart_df["Month"] + " | " + chart_df["Area"].str.replace("SS EVENT ", "")
                melted = chart_df.melt(
                    id_vars=["Period_Area"],
                    value_vars=["Gross Sales (Rp)", "Base Salary (Rp)", "PIC Incentive (Rp)", "Vehicle Service (Rp)", "Total Voucher (Rp)"],
                    var_name="Component",
                    value_name="Amount_Rp"
                )
                fig_roi = px.bar(
                    melted,
                    x="Period_Area",
                    y="Amount_Rp",
                    color="Component",
                    barmode="group",
                    color_discrete_map={
                        "Gross Sales (Rp)": "#41BDB5",
                        "Base Salary (Rp)": "#3D92A1",
                        "PIC Incentive (Rp)": "#6FD6CF",
                        "Vehicle Service (Rp)": "#9FB3B7",
                        "Total Voucher (Rp)": "#E5A93B",
                    }
                )
                fig_roi.update_layout(
                    height=340,
                    margin=dict(l=10, r=10, t=25, b=10),
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                    xaxis_title="",
                    yaxis_title="Amount (Rp)",
                    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
                    font=dict(family="Plus Jakarta Sans")
                )
                st.plotly_chart(fig_roi, use_container_width=True)
            else:
                st.dataframe(
                    roi_f[["Month", "Area", "Gross Sales (Rp)", "Total Event Cost (Rp)", "Net Contribution (Rp)", "ROI (%)"]],
                    use_container_width=True,
                    hide_index=True
                )

        with ch_r2:
            render_hdr("Product Family & Top Color Code Mix (Selected Scope)")
            if not sku_summary.empty:
                st.dataframe(
                    sku_summary,
                    use_container_width=True,
                    hide_index=True,
                    height=205,
                    column_config={
                        "Volume (L/Kg)": st.column_config.NumberColumn("Vol (L/Kg)", format="%.1f"),
                        "Sales (Rp)": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                        "Sales (USD)": st.column_config.NumberColumn("Sales (USD)", format="$%,.2f"),
                    }
                )
            if not tx_roi_sub.empty:
                valid_colors = tx_roi_sub[
                    tx_roi_sub["color_code"].notna() &
                    (~tx_roi_sub["color_code"].str.strip().isin(["", "-", "NAN", "NONE"]))
                ]
                if not valid_colors.empty:
                    top_colors = (
                        valid_colors.groupby("color_code", as_index=False)
                        .agg(Orders=("tx_id", "count"), Volume=("total_volume", "sum"))
                        .sort_values("Volume", ascending=False)
                        .head(8)
                    )
                    st.caption("Top Color Codes in Selected Event Scope:")
                    st.dataframe(
                        top_colors,
                        use_container_width=True,
                        hide_index=True,
                        height=155,
                        column_config={
                            "color_code": st.column_config.TextColumn("Color Code"),
                            "Orders": st.column_config.NumberColumn("Orders", format="%d"),
                            "Volume": st.column_config.NumberColumn("Volume (L/Kg)", format="%.1f"),
                        }
                    )

    with st.expander("Edit Monthly & Area Vehicle Service / Additional Operational Costs", expanded=False):
        st.caption(
            "By default, every active Month & Area automatically applies **Rp 150.000/month** per active PIC for vehicle service. "
            "Add or edit rows below only if a specific Month & Area had a different service amount or extra event expense."
        )
        area_opts_led = sal_df["area_name"].tolist() if not sal_df.empty else ["SS EVENT JABO", "SS EVENT BALI"]
        seed_ledger = cost_df[["tx_month", "area_name", "vehicle_service_rp", "other_ops_rp", "cost_note"]].copy() if not cost_df.empty else pd.DataFrame(
            columns=["tx_month", "area_name", "vehicle_service_rp", "other_ops_rp", "cost_note"]
        )
        edited_ledger = st.data_editor(
            seed_ledger,
            use_container_width=True,
            hide_index=True,
            num_rows="dynamic",
            column_config={
                "tx_month": st.column_config.TextColumn("Month (YYYY-MM)", required=True),
                "area_name": st.column_config.SelectboxColumn("Area", options=area_opts_led, required=True),
                "vehicle_service_rp": st.column_config.NumberColumn("Vehicle Service (Rp)", min_value=0, step=25000, format="Rp %,d", default=float(live_def_srv)),
                "other_ops_rp": st.column_config.NumberColumn("Other Ops Cost (Rp)", min_value=0, step=25000, format="Rp %,d", default=0),
                "cost_note": st.column_config.TextColumn("Note / Description", width="large"),
            },
            key="ed_event_cost_ledger"
        )
        if st.button("Save Cost Ledger & Recalculate ROI", type="primary"):
            clean_led = edited_ledger.dropna(subset=["tx_month", "area_name"]).copy()
            clean_led["tx_month"] = clean_led["tx_month"].astype(str).str.strip()
            clean_led["area_name"] = clean_led["area_name"].astype(str).str.strip()
            clean_led = clean_led[(clean_led["tx_month"] != "") & (clean_led["area_name"] != "")]
            clean_led["vehicle_service_rp"] = pd.to_numeric(clean_led["vehicle_service_rp"], errors="coerce").fillna(0.0)
            clean_led["other_ops_rp"] = pd.to_numeric(clean_led["other_ops_rp"], errors="coerce").fillna(0.0)
            clean_led["cost_note"] = clean_led["cost_note"].fillna("").astype(str)
            clean_led["cost_id"] = [
                hashlib.sha256(f"{r['tx_month']}|{r['area_name']}".encode("utf-8")).hexdigest()[:16]
                for _, r in clean_led.iterrows()
            ]
            clean_led = clean_led.drop_duplicates(subset=["cost_id"], keep="last")
            conn = get_db_conn()
            db_to_sql(
                clean_led[["cost_id", "tx_month", "area_name", "vehicle_service_rp", "other_ops_rp", "cost_note"]],
                "event_cost_ledger", conn, if_exists="replace", index=False
            )
            conn.commit()
            conn.close()
            st.cache_data.clear()
            st.toast("Event cost ledger updated!")
            st.rerun()

# ==============================================================================
# PAGE 3: E-WALLET VOUCHERS, PENDING REMINDER & FRAUD SECURITY SYSTEM
# ==============================================================================
elif menu == "E-Wallet Vouchers & Fraud Check":
    render_hdr("E-Wallet Voucher Tracker, Payout Reminders & Anti-Fraud Security")

    latest_rule = rules_df.sort_values("effective_from", ascending=True).iloc[-1] if not rules_df.empty else None
    if latest_rule is not None:
        st.info(
            f"**Active Voucher Rule (Effective {latest_rule['effective_from']}):** "
            f"Minimum spend **{fmt_idr(latest_rule['min_spend_rp'])}** earns **{fmt_idr(latest_rule['voucher_unit_rp'])}** "
            f"(applies in multiples up to max **{fmt_idr(latest_rule['max_voucher_rp'])}**). "
            f"Historical claims automatically use the rule active on their transaction date. Edit rules anytime under **Master PIC, Area Salary & Rules**."
        )

    if voucher_all.empty:
        st.warning("No E-Wallet voucher claims imported yet. Go to **Upload & Update Excel Data** and upload `Klaim Voucher Digital - Davies Paints (Responses).xlsx`.")
    else:
        with st.container(border=True):
            vf1, vf2, vf3, vf4, vf5 = st.columns([1.4, 1.1, 1.1, 1.2, 1.1])
            with vf1:
                v_kw = st.text_input("Search Customer, Receipt No, Phone, or E-Wallet:", placeholder="e.g. Chan Jayadi, CB03288, 0811...")
            with vf2:
                merchants_opt = ["All Merchants"] + sorted([m for m in voucher_all["merchant"].dropna().unique() if m != ""])
                f_merchant = st.selectbox("Merchant:", merchants_opt)
            with vf3:
                v_status_opt = ["All Statuses", "Done", "Pending", "Duplicate", "Rejected"]
                f_vstatus = st.selectbox("Claim Status:", v_status_opt)
            with vf4:
                v_stores_opt = ["All Stores"] + sorted([s for s in voucher_all["store_name"].dropna().unique() if s != ""])
                f_vstore = st.selectbox("Store:", v_stores_opt)
            with vf5:
                f_sec = st.selectbox("Security Filter:", ["All Claims", "Flagged / Suspicious Only", "Clean Only"])

        vc_f = voucher_all.copy()
        if v_kw.strip():
            k = v_kw.strip().lower()
            vc_f = vc_f[
                vc_f["customer_name"].str.lower().str.contains(k, na=False) |
                vc_f["receipt_no"].str.lower().str.contains(k, na=False) |
                vc_f["customer_phone"].str.contains(k, na=False) |
                vc_f["ewallet_account"].str.lower().str.contains(k, na=False) |
                vc_f["account_holder_name"].str.lower().str.contains(k, na=False)
            ]
        if f_merchant != "All Merchants":
            vc_f = vc_f[vc_f["merchant"] == f_merchant]
        if f_vstatus != "All Statuses":
            vc_f = vc_f[vc_f["claim_status"] == f_vstatus]
        if f_vstore != "All Stores":
            vc_f = vc_f[vc_f["store_name"] == f_vstore]
        if f_sec == "Flagged / Suspicious Only":
            vc_f = vc_f[vc_f["fraud_flags"] != "Clean"]
        elif f_sec == "Clean Only":
            vc_f = vc_f[vc_f["fraud_flags"] == "Clean"]

        done_sub = vc_f[vc_f["claim_status"] == "Done"]
        done_spent = float(
            np.where(
                done_sub["recorded_spent_rp"].fillna(0) > 0,
                done_sub["recorded_spent_rp"].fillna(0),
                done_sub["calculated_voucher_rp"].fillna(0)
            ).sum()
        ) if not done_sub.empty else 0.0

        calc_eligible_tot = float(vc_f[vc_f["claim_status"].isin(["Done", "Pending"])]["calculated_voucher_rp"].sum())
        pend_filtered_rp = float(vc_f[vc_f["claim_status"] == "Pending"]["calculated_voucher_rp"].sum())
        flagged_cnt = int((vc_f["fraud_flags"] != "Clean").sum())

        vk1, vk2, vk3, vk4 = st.columns(4)
        with vk1:
            render_kpi("Total Voucher Spent (Paid)", fmt_idr(done_spent), badge=f"{len(done_sub)} paid", sub="Confirmed Done transfers")
        with vk2:
            render_kpi("Pending Payout Amount", fmt_idr(pend_filtered_rp), badge=f"{int((vc_f['claim_status']=='Pending').sum())} pending", sub="Unprocessed eligible claims", accent="accent-warn")
        with vk3:
            render_kpi("Total Eligible Value", fmt_idr(calc_eligible_tot), badge=f"{len(vc_f)} rows", sub="Rule-calculated voucher value", accent="accent-deep")
        with vk4:
            render_kpi("Security Alerts", f"{flagged_cnt} Flagged", badge="Anti-Fraud Check", sub="Duplicate receipt, e-wallet or cap", accent="accent-alert")

        st.markdown("<div style='height:0.8rem;'></div>", unsafe_allow_html=True)

        pending_queue = voucher_all[voucher_all["claim_status"] == "Pending"].copy()
        if not pending_queue.empty:
            tot_pending_val = pending_queue["calculated_voucher_rp"].sum()
            with st.expander(f"PENDING PAYOUT QUEUE: {len(pending_queue)} Unprocessed Claims Waiting for Transfer ({fmt_idr(tot_pending_val)})", expanded=True):
                st.caption("Tick the **Select** checkboxes below, choose target status (**Done**, **Rejected**, **Duplicate**, or **Pending**), and apply in one click.")
                rem_cols = [
                    "claim_id", "claim_date", "store_name", "receipt_no", "customer_name", "merchant",
                    "ewallet_account", "account_holder_name", "sales_include_rp",
                    "calculated_voucher_rp", "fraud_flags", "receipt_link", "note"
                ]
                select_all_pend = st.checkbox("Select All Pending Claims in Queue", value=False, key="chk_select_all_pending")
                pend_editor_df = pending_queue[rem_cols].copy()
                pend_editor_df.insert(0, "Select", select_all_pend)

                edited_pending = st.data_editor(
                    pend_editor_df,
                    use_container_width=True,
                    hide_index=True,
                    disabled=[
                        "claim_id", "claim_date", "store_name", "receipt_no", "customer_name", "merchant",
                        "ewallet_account", "account_holder_name", "sales_include_rp",
                        "calculated_voucher_rp", "fraud_flags", "receipt_link"
                    ],
                    column_config={
                        "Select": st.column_config.CheckboxColumn("Select", width="small", default=False),
                        "claim_id": st.column_config.TextColumn("Claim ID", width="small"),
                        "claim_date": st.column_config.TextColumn("Date", width="small"),
                        "store_name": st.column_config.TextColumn("Store", width="medium"),
                        "receipt_no": st.column_config.TextColumn("Receipt No.", width="small"),
                        "customer_name": st.column_config.TextColumn("Customer", width="medium"),
                        "merchant": st.column_config.TextColumn("Merchant", width="small"),
                        "ewallet_account": st.column_config.TextColumn("E-Wallet No.", width="medium"),
                        "account_holder_name": st.column_config.TextColumn("Account Name", width="medium"),
                        "sales_include_rp": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                        "calculated_voucher_rp": st.column_config.NumberColumn("Voucher Value", format="Rp %,d"),
                        "fraud_flags": st.column_config.TextColumn("Security Check", width="medium"),
                        "receipt_link": st.column_config.LinkColumn("Receipt Photo", display_text="View", width="small"),
                        "note": st.column_config.TextColumn("Note (Editable)", width="medium"),
                    },
                    key="pending_queue_editor"
                )

                selected_rows = edited_pending[edited_pending["Select"] == True]
                sel_ids = selected_rows["claim_id"].tolist()

                rc1, rc2, rc3 = st.columns([1.3, 1.5, 1.4])
                with rc1:
                    target_status = st.selectbox(
                        f"Set Status for {len(sel_ids)} Selected Claim(s):",
                        options=["Done", "Rejected", "Duplicate", "Pending"],
                        key="pending_bulk_status"
                    )
                with rc2:
                    st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
                    if st.button(f"Apply '{target_status}' to Selected ({len(sel_ids)})", type="primary", use_container_width=True):
                        if not sel_ids:
                            st.warning("Please tick at least one row's Select checkbox in the table above first.")
                        else:
                            conn = get_db_conn()
                            cur = conn.cursor()
                            done_params = []
                            other_params = []
                            for _, r in selected_rows.iterrows():
                                cid = str(r["claim_id"])
                                note_txt = _clean_str(r.get("note"))
                                if target_status == "Done":
                                    done_params.append((note_txt, cid))
                                else:
                                    other_params.append((target_status, note_txt, cid))
                            if done_params:
                                cur.executemany(
                                    "UPDATE voucher_claims SET claim_status = 'Done', recorded_spent_rp = calculated_voucher_rp, recorded_qty = calculated_qty, note = ? WHERE claim_id = ?",
                                    done_params
                                )
                            if other_params:
                                cur.executemany(
                                    "UPDATE voucher_claims SET claim_status = ?, recorded_spent_rp = 0, recorded_qty = 0, note = ? WHERE claim_id = ?",
                                    other_params
                                )
                            conn.commit()
                            conn.close()
                            st.cache_data.clear()
                            st.toast(f"Updated {len(sel_ids)} claim(s) to '{target_status}'!")
                            st.rerun()
                with rc3:
                    st.markdown("<div style='height:1.75rem;'></div>", unsafe_allow_html=True)
                    st.download_button(
                        "Download Pending Transfer List (.csv)",
                        data=df_to_csv_bytes(pending_queue[rem_cols]),
                        file_name="Pending_EWallet_Transfers.csv",
                        mime="text/csv",
                        use_container_width=True
                    )

        render_hdr("All E-Wallet Voucher Claims (Editable Status, Security Flag & Notes)")
        st.caption("Review each claim's **Status**, **Security Flag**, and **Calc Voucher** directly below. Edit **Status** or **Note** and click **Save Voucher Status Updates**.")

        edit_cols = [
            "claim_date", "customer_name", "store_name", "receipt_no",
            "merchant", "ewallet_account", "sales_include_rp", "calculated_voucher_rp",
            "claim_status", "fraud_flags", "note", "receipt_link",
            "customer_phone", "account_holder_name", "applied_min_spend_rp",
            "calculated_qty", "recorded_spent_rp", "claim_id"
        ]
        edited_vc = st.data_editor(
            vc_f[edit_cols],
            use_container_width=True,
            hide_index=True,
            disabled=[
                "claim_id", "claim_date", "customer_name", "customer_phone", "store_name",
                "receipt_no", "merchant", "ewallet_account", "account_holder_name",
                "sales_include_rp", "applied_min_spend_rp", "calculated_qty",
                "calculated_voucher_rp", "fraud_flags", "receipt_link"
            ],
            column_config={
                "claim_date": st.column_config.TextColumn("Date", width="small"),
                "customer_name": st.column_config.TextColumn("Customer", width="medium"),
                "store_name": st.column_config.TextColumn("Store", width="medium"),
                "receipt_no": st.column_config.TextColumn("Receipt No", width="small"),
                "merchant": st.column_config.TextColumn("Merchant", width="small"),
                "ewallet_account": st.column_config.TextColumn("E-Wallet No", width="medium"),
                "sales_include_rp": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                "calculated_voucher_rp": st.column_config.NumberColumn("Voucher (Rp)", format="Rp %,d"),
                "claim_status": st.column_config.SelectboxColumn("Status", options=["Pending", "Done", "Duplicate", "Rejected"], width="small"),
                "fraud_flags": st.column_config.TextColumn("Security Flag", width="large"),
                "note": st.column_config.TextColumn("Note", width="medium"),
                "receipt_link": st.column_config.LinkColumn("Receipt", display_text="View", width="small"),
                "customer_phone": st.column_config.TextColumn("Phone", width="small"),
                "account_holder_name": st.column_config.TextColumn("Account Name", width="medium"),
                "applied_min_spend_rp": st.column_config.NumberColumn("Min Spend Rule", format="Rp %,d"),
                "calculated_qty": st.column_config.NumberColumn("Calc Qty", format="%d"),
                "recorded_spent_rp": st.column_config.NumberColumn("Actual Paid (Rp)", format="Rp %,d"),
                "claim_id": st.column_config.TextColumn("ID", width="small"),
            },
            key="ed_voucher_claims"
        )

        vb1, vb2, vb3, _ = st.columns([1.3, 1.3, 1.3, 1.5])
        with vb1:
            if st.button("Save Voucher Status Updates", type="primary", use_container_width=True):
                orig_vc_map = {
                    str(r["claim_id"]): (
                        _clean_str(r.get("claim_status")),
                        _safe_float(r.get("recorded_spent_rp")),
                        _clean_str(r.get("note"))
                    )
                    for _, r in vc_f.iterrows()
                }
                upd_params = []
                for _, r in edited_vc.iterrows():
                    cid = str(r["claim_id"])
                    st_val = _clean_str(r.get("claim_status")) or "Pending"
                    rec_val = _safe_float(r.get("recorded_spent_rp"))
                    note_val = _clean_str(r.get("note"))
                    if st_val == "Done" and rec_val <= 0:
                        rec_val = _safe_float(r.get("calculated_voucher_rp"))
                    prev = orig_vc_map.get(cid)
                    if prev != (st_val, rec_val, note_val):
                        upd_params.append((st_val, rec_val, note_val, cid))
                if upd_params:
                    conn = get_db_conn()
                    cur = conn.cursor()
                    cur.executemany(
                        "UPDATE voucher_claims SET claim_status = ?, recorded_spent_rp = ?, note = ? WHERE claim_id = ?",
                        upd_params
                    )
                    conn.commit()
                    conn.close()
                st.cache_data.clear()
                st.toast("Voucher status updates saved!")
                st.rerun()
        with vb2:
            vc_xl = build_voucher_excel_bytes(vc_f)
            st.download_button(
                "Export Filtered Vouchers (.xlsx)",
                data=vc_xl,
                file_name="Davies_EWallet_Vouchers.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True
            )
        with vb3:
            st.download_button(
                "Export Filtered Vouchers (.csv)",
                data=df_to_csv_bytes(vc_f.drop(columns=["fingerprint"], errors="ignore")),
                file_name="Davies_EWallet_Vouchers.csv",
                mime="text/csv",
                use_container_width=True
            )

        st.markdown("<div style='height:1.0rem;'></div>", unsafe_allow_html=True)

        vc_tmp = vc_f.copy()
        vc_tmp["effective_paid_rp"] = np.where(
            vc_tmp["claim_status"] == "Done",
            np.where(vc_tmp["recorded_spent_rp"].fillna(0) > 0, vc_tmp["recorded_spent_rp"].fillna(0), vc_tmp["calculated_voucher_rp"].fillna(0)),
            0.0
        )
        vc_tmp["effective_pend_rp"] = np.where(
            vc_tmp["claim_status"] == "Pending",
            vc_tmp["calculated_voucher_rp"].fillna(0),
            0.0
        )

        mb1, mb2 = st.columns([0.95, 1.55])
        with mb1:
            render_hdr("Spend Summary by Merchant")
            merch_sum = (
                vc_tmp.groupby("merchant", as_index=False)
                .agg(
                    Claims=("claim_id", "count"),
                    Paid_Claims=("claim_status", lambda s: int((s == "Done").sum())),
                    Pending_Claims=("claim_status", lambda s: int((s == "Pending").sum())),
                    Total_Paid_Rp=("effective_paid_rp", "sum"),
                    Pending_Rp=("effective_pend_rp", "sum"),
                )
                .sort_values("Total_Paid_Rp", ascending=False)
            )
            st.dataframe(
                merch_sum,
                use_container_width=True,
                hide_index=True,
                column_config={
                    "merchant": st.column_config.TextColumn("Merchant"),
                    "Claims": st.column_config.NumberColumn("Total", format="%d"),
                    "Paid_Claims": st.column_config.NumberColumn("Done", format="%d"),
                    "Pending_Claims": st.column_config.NumberColumn("Pending", format="%d"),
                    "Total_Paid_Rp": st.column_config.NumberColumn("Paid (Rp)", format="Rp %,d"),
                    "Pending_Rp": st.column_config.NumberColumn("Pending (Rp)", format="Rp %,d"),
                }
            )

        with mb2:
            render_hdr("Anti-Fraud Audit: Suspicious E-Wallet Accounts Only")
            st.caption("Lists only E-Wallet numbers with repeat claims, multiple customer names, or cumulative payouts above Rp 500.000, along with the exact audit reason.")

            def summarize_account_audit(grp):
                cnt = int(len(grp))
                names = sorted({str(x).strip() for x in grp["customer_name"] if str(x).strip() != ""})
                distinct_names = sorted({n.lower() for n in names})
                paid_tot = float(grp["effective_paid_rp"].sum())
                pend_tot = float(grp["effective_pend_rp"].sum())
                rcpts = sorted({str(x).strip() for x in grp["receipt_no"] if str(x).strip() != ""})
                row_flags = sorted({
                    part.strip()
                    for fl in grp["fraud_flags"] if str(fl).strip() not in ("", "Clean")
                    for part in str(fl).split("|")
                    if not part.strip().startswith("Receipt Not in Sales DB")
                })

                reasons = []
                if len(distinct_names) > 1:
                    reasons.append(f"{len(distinct_names)} Different Names on 1 E-Wallet")
                if cnt > 1:
                    reasons.append(f"Repeat E-Wallet ({cnt}x claims)")
                if (paid_tot + pend_tot) > 500000:
                    reasons.append(f"Cumulative Payout {fmt_idr(paid_tot + pend_tot)} > Rp 500k")
                for rf in row_flags:
                    if not rf.startswith("Repeat E-Wallet") and rf not in reasons:
                        reasons.append(rf)

                return pd.Series({
                    "Claims": cnt,
                    "Customer_Names": ", ".join(names),
                    "Total_Paid_Rp": paid_tot,
                    "Total_Pending_Rp": pend_tot,
                    "Audit_Reason": " | ".join(reasons) if reasons else "Clean",
                    "Receipts": ", ".join(rcpts),
                })

            valid_ew = vc_tmp[vc_tmp["ewallet_norm"].str.len() >= 8].copy()
            if not valid_ew.empty:
                try:
                    cust_audit = (
                        valid_ew.groupby(["ewallet_norm", "merchant"], as_index=False)
                        .apply(summarize_account_audit, include_groups=False)
                    )
                except TypeError:
                    cust_audit = (
                        valid_ew.groupby(["ewallet_norm", "merchant"], as_index=False)
                        .apply(summarize_account_audit)
                    )
                suspicious_ew = cust_audit[cust_audit["Audit_Reason"] != "Clean"].sort_values(
                    ["Claims", "Total_Paid_Rp", "Total_Pending_Rp"], ascending=[False, False, False]
                )
            else:
                suspicious_ew = pd.DataFrame()

            if suspicious_ew.empty:
                st.success("No suspicious multi-claim E-Wallet accounts detected in the current filter.")
            else:
                st.dataframe(
                    suspicious_ew,
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "ewallet_norm": st.column_config.TextColumn("E-Wallet Account", width="small"),
                        "merchant": st.column_config.TextColumn("Merchant", width="small"),
                        "Claims": st.column_config.NumberColumn("Claims", format="%d"),
                        "Customer_Names": st.column_config.TextColumn("Customer Name(s)", width="medium"),
                        "Total_Paid_Rp": st.column_config.NumberColumn("Paid (Rp)", format="Rp %,d"),
                        "Total_Pending_Rp": st.column_config.NumberColumn("Pending (Rp)", format="Rp %,d"),
                        "Audit_Reason": st.column_config.TextColumn("Audit Reason / Security Flag", width="large"),
                        "Receipts": st.column_config.TextColumn("Receipts", width="medium"),
                    }
                )

# ==============================================================================
# PAGE 4: FILTER TRANSACTIONS & EXPORT (WITH CUSTOMER VOUCHER PAYOUT INFO)
# ==============================================================================
elif menu == "Filter Transactions & Export":
    render_hdr("Sales Transaction Explorer & Customer Voucher Payout View")
    include_pos_extra = st.checkbox(
        "Include unsubmitted Partner POS rows (POS receipts not yet entered in Store Form. May take 1-2s on large POS exports)",
        value=False,
        key="chk_include_unsubmitted_pos"
    )
    tx_enriched = build_unified_filter_transactions(tx_all, voucher_all, pic_df, include_unsubmitted_pos=include_pos_extra)
    if tx_enriched.empty:
        st.info("No transactions found. Upload your Excel file under **Upload & Update Excel Data**.")
    else:

        with st.container(border=True):
            f1, f2, f3, f4 = st.columns([1.4, 1.1, 1.2, 1.3])
            with f1:
                kw = st.text_input("Search Customer, Product, Color, or Receipt No:", placeholder="e.g. Ibu Risa, Stay Clean, 2673P, GT106...")
            with f2:
                months_opt = ["All Months"] + sorted(tx_enriched["tx_month"].dropna().unique().tolist(), reverse=True)
                f_month = st.selectbox("Filter Month:", months_opt)
            with f3:
                pics_opt = ["All PICs"] + sorted([p for p in tx_enriched["pic_name"].dropna().unique() if p != ""])
                f_pic = st.selectbox("Filter PIC:", pics_opt)
            with f4:
                stores_opt = ["All Stores"] + sorted([s for s in tx_enriched["store_name"].dropna().unique() if s != ""])
                f_store = st.selectbox("Filter Store:", stores_opt)

            f5, f6, f7, f8 = st.columns([1, 1, 1.1, 1.5])
            with f5:
                f_tier = st.selectbox("Product Tier:", ["All Tiers", "Premium", "Medium"])
            with f6:
                f_ctype = st.selectbox("Customer Type:", ["All Types"] + sorted([c for c in tx_enriched["customer_type"].dropna().unique() if c != ""]))
            with f7:
                f_vc_filter = st.selectbox("Customer Voucher:", ["All Rows", "Has E-Wallet Voucher", "No Voucher Claim"])
            with f8:
                _dt_enr = pd.to_datetime(tx_enriched["tx_date"], errors="coerce").dropna()
                min_d = _dt_enr.min().date() if not _dt_enr.empty else date.today()
                max_d = _dt_enr.max().date() if not _dt_enr.empty else date.today()
                use_date_range = st.checkbox("Enable Specific Date Range Filter", value=False)
                if use_date_range:
                    dr = st.date_input("Date Range:", value=(min_d, max_d), min_value=min_d, max_value=max_d)

        df_q = tx_enriched.copy()
        if kw.strip():
            k = kw.strip().lower()
            k_norm = normalize_receipt_no(kw).lower()
            rcpt_norm_series = df_q["no_receipt"].apply(normalize_receipt_no).str.lower()
            mask = (
                df_q["customer_name"].str.lower().str.contains(k, na=False) |
                df_q["product"].str.lower().str.contains(k, na=False) |
                df_q["color_code"].str.lower().str.contains(k, na=False) |
                df_q["no_receipt"].str.lower().str.contains(k, na=False) |
                (rcpt_norm_series.str.contains(k_norm, na=False) if k_norm else False) |
                df_q["customer_phone"].str.contains(k, na=False)
            )
            df_q = df_q[mask]
        if f_month != "All Months":
            df_q = df_q[df_q["tx_month"] == f_month]
        if f_pic != "All PICs":
            df_q = df_q[df_q["pic_name"] == f_pic]
        if f_store != "All Stores":
            df_q = df_q[df_q["store_name"] == f_store]
        if f_tier != "All Tiers":
            df_q = df_q[df_q["product_tier"] == f_tier]
        if f_ctype != "All Types":
            df_q = df_q[df_q["customer_type"] == f_ctype]
        if f_vc_filter == "Has E-Wallet Voucher":
            df_q = df_q[df_q["Voucher Earned (Rp)"] > 0]
        elif f_vc_filter == "No Voucher Claim":
            df_q = df_q[df_q["Voucher Earned (Rp)"] <= 0]
        if use_date_range and isinstance(dr, tuple) and len(dr) == 2:
            df_q = df_q[(df_q["tx_date"] >= str(dr[0])) & (df_q["tx_date"] <= str(dr[1]))]

        unique_rcpt_vc = df_q[df_q["Voucher Earned (Rp)"] > 0].drop_duplicates(subset=["no_receipt"])["Voucher Earned (Rp)"].sum()

        st.info(
            f"Found **{len(df_q):,}** matching transactions | Total Volume: **{df_q['total_volume'].sum():,.1f} L/Kg** | "
            f"Total Revenue: **{fmt_idr(df_q['sales_rp'].sum())}** | Linked Customer Vouchers: **{fmt_idr(unique_rcpt_vc)}**"
        )

        ec1, ec2, _ = st.columns([1.25, 1.25, 2])
        with ec1:
            inc_sub = compute_incentive_summary(df_q, sal_df, pic_df, tier_df, num_months=1, min_achv_pct=min_achv_pct_db)
            xl_filtered = build_incentive_excel_bytes(df_q, inc_sub, sal_df, tier_df, f_month, min_achv_pct=min_achv_pct_db, num_months=1)
            st.download_button(
                "Download Filtered Excel (.xlsx)",
                data=xl_filtered,
                file_name="Filtered_Sales_Incentive.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                type="primary",
                use_container_width=True
            )
        with ec2:
            csv_export_df = df_q.drop(columns=["fingerprint"], errors="ignore").copy()
            if "tx_date" in csv_export_df.columns:
                sc = ["tx_date"] + (["tx_timestamp"] if "tx_timestamp" in csv_export_df.columns else [])
                csv_export_df = csv_export_df.sort_values(sc, ascending=True, na_position="first").reset_index(drop=True)
            csv_export_df = csv_export_df.rename(columns=lambda x: x.replace("_", " ").title())
            st.download_button(
                "Download Filtered CSV (.csv)",
                data=df_to_csv_bytes(csv_export_df),
                file_name="Filtered_Sales_Transactions.csv",
                mime="text/csv",
                use_container_width=True
            )

        show_cols = [
            "tx_id", "tx_date", "tx_month", "pic_name", "store_name", "customer_name", "customer_phone",
            "customer_email", "customer_type", "item_code", "product", "product_tier", "color_code",
            "unit_volume", "quantity", "total_volume", "sales_rp", "Sales Include (Rp)", "Min Spend Rule (Rp)",
            "sales_source", "no_receipt", "receipt_link", "gift",
            "Voucher Claim ID", "Voucher Claim Date", "Voucher Merchant", "E-Wallet No",
            "Account Holder Name", "Voucher Qty", "Voucher Earned (Rp)",
            "Voucher Status", "Voucher Fraud Flags", "Voucher Note"
        ]
        for c in show_cols:
            if c not in df_q.columns:
                df_q[c] = ""
        tx_agg_mode = st.selectbox("Summary Row Function:", ["Sum", "Average", "Min", "Max", "Count"], key="tx_agg_mode")
        tx_disp_df = append_summary_row(df_q[show_cols], mode=tx_agg_mode, label_col="tx_date")
        tx_event = st.dataframe(
            style_total_row(tx_disp_df, len(df_q)),
            use_container_width=True,
            hide_index=True,
            on_select="rerun",
            selection_mode="multi-row",
            key="tbl_filter_tx",
            column_config={
                "tx_date": st.column_config.TextColumn("Date", width="small"),
                "Record Source": st.column_config.TextColumn("Data Source", width="medium"),
                "pic_name": st.column_config.TextColumn("PIC Name", width="medium"),
                "store_name": st.column_config.TextColumn("Store", width="medium"),
                "customer_name": st.column_config.TextColumn("Customer", width="medium"),
                "customer_phone": st.column_config.TextColumn("Phone", width="small"),
                "customer_type": st.column_config.TextColumn("Type", width="small"),
                "product": st.column_config.TextColumn("Product", width="large"),
                "product_tier": st.column_config.TextColumn("Tier", width="small"),
                "color_code": st.column_config.TextColumn("Color Code", width="small"),
                "unit_volume": st.column_config.NumberColumn("Vol", format="%.1f"),
                "quantity": st.column_config.NumberColumn("Qty", format="%.0f"),
                "total_volume": st.column_config.NumberColumn("Total Vol", format="%.1f"),
                "sales_rp": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                "Voucher Claim ID": st.column_config.TextColumn("Claim ID", width="small"),
                "Voucher Claim Date": st.column_config.TextColumn("Claim Date", width="small"),
                "Voucher Earned (Rp)": st.column_config.NumberColumn("Voucher Earned", format="Rp %,d"),
                "Voucher Actual Paid (Rp)": st.column_config.NumberColumn("Actual Paid", format="Rp %,d"),
                "Voucher Merchant": st.column_config.TextColumn("Merchant", width="small"),
                "E-Wallet No": st.column_config.TextColumn("E-Wallet No", width="medium"),
                "Account Holder Name": st.column_config.TextColumn("Account Holder Name", width="medium"),
                "Sales Include (Rp)": st.column_config.NumberColumn("Sales Include (Rp)", format="Rp %,d"),
                "Min Spend Rule (Rp)": st.column_config.NumberColumn("Min Spend Rule (Rp)", format="Rp %,d"),
                "Voucher Qty": st.column_config.NumberColumn("Calc Qty", format="%d"),
                "Voucher Status": st.column_config.TextColumn("Voucher Status", width="small"),
                "Voucher Fraud Flags": st.column_config.TextColumn("Fraud Flags", width="medium"),
                "Voucher Note": st.column_config.TextColumn("Voucher Note", width="medium"),
                "no_receipt": st.column_config.TextColumn("Receipt No", width="small"),
                "gift": st.column_config.TextColumn("Gift", width="small"),
                "receipt_link": st.column_config.LinkColumn("Receipt", display_text="View Receipt", width="small"),
            }
        )
        sel_tx_rows = [i for i in tx_event.selection.rows if i < len(df_q)]
        render_selection_inspector(df_q, sel_tx_rows, ["sales_rp", "total_volume", "quantity", "Voucher Earned (Rp)", "Voucher Actual Paid (Rp)"], "sales_rp", "tx_sel")

# ==============================================================================
# PAGE 5: UPLOAD & UPDATE EXCEL DATA (SALES, PARTNER POS & E-WALLET VOUCHERS)
# ==============================================================================
elif menu == "Upload & Update Excel Data":
    render_hdr("Upload & Auto-Compile Sales, Partner POS & E-Wallet Voucher Claims")

    up_col1, up_col2, up_col3 = st.columns(3)
    with up_col1:
        with st.container(border=True):
            st.markdown("#### 1. Store Form / Sales Report")
            st.caption("Upload `.xlsx`, `.xlsm`, or `.csv` exported from Google Sheets or your Sales tracker.")
            up_sales_files = st.file_uploader(
                "Select Store Form / Sales file(s):",
                type=["xlsx", "xlsm", "csv"],
                accept_multiple_files=True,
                key="uploader_sales_form"
            )

    with up_col2:
        with st.container(border=True):
            st.markdown("#### 2. Partner Channel POS Report")
            st.caption("Upload Mitra10 / Partner POS export (`Receipt No`, `Item Name`, `Amount Include Sales`).")
            up_partner_files = st.file_uploader(
                "Select Partner POS file(s):",
                type=["xlsx", "xlsm", "csv"],
                accept_multiple_files=True,
                key="uploader_partner_pos"
            )

    with up_col3:
        with st.container(border=True):
            st.markdown("#### 3. E-Wallet Voucher Responses")
            st.caption("Upload `Klaim Voucher Digital - Davies Paints (Responses).xlsx` to track payouts & fraud.")
            up_voucher_files = st.file_uploader(
                "Select Voucher Claim file(s):",
                type=["xlsx", "xlsm", "csv"],
                accept_multiple_files=True,
                key="uploader_voucher_claims"
            )

    with st.container(border=True):
        opt_c1, opt_c2 = st.columns(2)
        with opt_c1:
            up_mode = st.radio(
                "Database Import Mode:",
                [
                    "Append / Merge New Data (Keep existing records & skip duplicates)",
                    "Replace All Data (Rebuild database from uploaded files)"
                ]
            )
        with opt_c2:
            overwrite_sales = st.checkbox(
                "Overwrite existing Sales (Rp) values if Partner POS has a match",
                value=False
            )

        if (up_sales_files or up_partner_files or up_voucher_files) and st.button("Process & Compile Selected Files Now", type="primary"):
            with st.spinner("Reading spreadsheets, verifying voucher rules, and running security checks..."):
                try:
                    mode_val = "append" if up_mode.startswith("Append") else "replace"
                    if up_sales_files:
                        added_cnt, upd_ex_cnt, pos_batch_cnt, total_cnt, still_miss = ingest_sales_files(
                            up_sales_files,
                            partner_files=up_partner_files if up_partner_files else None,
                            mode=mode_val,
                            overwrite_existing_sales=overwrite_sales
                        )
                        st.success(
                            f"Sales Data Compiled: Added **{added_cnt:,}** new rows, updated **{upd_ex_cnt:,}** rows, "
                            f"POS matched **{pos_batch_cnt:,}** rows (Total: **{total_cnt:,}**, Missing Rp: **{still_miss:,}**)."
                        )
                    elif up_partner_files:
                        matched_cnt, still_miss = reconcile_db_with_partner_files(
                            up_partner_files, overwrite_existing=overwrite_sales
                        )
                        st.success(
                            f"Partner POS Reconciliation Complete: Auto-filled **{matched_cnt:,}** transactions "
                            f"(Remaining without Sales Rp: **{still_miss:,}**)."
                        )

                    if up_voucher_files:
                        vc_in, vc_tot = ingest_voucher_files(up_voucher_files, mode=mode_val)
                        st.success(
                            f"E-Wallet Voucher Claims Compiled: Processed **{vc_in:,}** rows from file "
                            f"(Total database claims: **{vc_tot:,}**). Security check & rule calculations complete!"
                        )

                    st.cache_data.clear()
                    st.toast("All selected data compiled successfully!")
                except Exception as e:
                    st.error(f"Processing failed: {e}")

    if is_cloud_db_active():
        with st.container(border=True):
            st.markdown("#### Migrate / Restore Existing Local SQLite Database (`.db`) to Cloud")
            st.caption(
                "Already have `ss_event_incentive.db` from your Windows PC? Upload it once below to copy all tables "
                "(Sales, Vouchers, Partner POS, Master PIC, Salaries, Rules & Cost Ledger) into Turso Cloud."
            )
            up_db_file = st.file_uploader("Select local `ss_event_incentive.db` file:", type=["db", "sqlite", "sqlite3"], key="uploader_seed_db")
            if up_db_file is not None and st.button("Push Local .db File to Turso Cloud Now", type="primary"):
                with st.spinner("Uploading all tables to Turso Cloud SQLite..."):
                    tmp_path = os.path.join(OUTPUT_DIR, "_tmp_upload_seed.db")
                    src_conn = None
                    dst_conn = None
                    copied_stats = []
                    failed_tables = []
                    try:
                        with open(tmp_path, "wb") as tf:
                            tf.write(up_db_file.getbuffer())
                        src_conn = sqlite3.connect(tmp_path)
                        dst_conn = get_db_conn()
                        tables_to_copy = [
                            "sales_transactions", "area_salaries", "pic_master", "incentive_tiers",
                            "voucher_rules", "voucher_claims", "app_settings", "event_cost_ledger", "partner_pos_sales"
                        ]
                        for tbl in tables_to_copy:
                            try:
                                df_t = pd.read_sql(f'SELECT * FROM "{tbl}"', src_conn)
                                db_to_sql(df_t, tbl, dst_conn, if_exists="replace", index=False)
                                copied_stats.append(f"{tbl}: {len(df_t):,}")
                            except Exception as e_tbl:
                                failed_tables.append(f"{tbl} ({e_tbl})")
                        dst_conn.commit()
                    finally:
                        if src_conn is not None:
                            try:
                                src_conn.close()
                            except Exception:
                                pass
                        if dst_conn is not None:
                            try:
                                dst_conn.close()
                            except Exception:
                                pass
                        if os.path.exists(tmp_path):
                            try:
                                os.remove(tmp_path)
                            except Exception:
                                pass
                    if failed_tables:
                        st.warning("Some tables could not be migrated: " + "; ".join(failed_tables))
                    st.cache_data.clear()
                    st.success(f"Cloud migration complete! ({', '.join(copied_stats)})")
                    st.toast("Local database synced to Turso Cloud!")

    with st.container(border=True):
        st.markdown("#### Database Maintenance & Historical Data Cleanup")
        st.caption(
            "Delete historical records on or before a cutoff month (e.g. `2026-09` and older) across Sales Transactions, "
            "E-Wallet Voucher Claims, Partner POS records, and Event Cost Ledger."
        )
        if "cleanup_last_msg" in st.session_state and st.session_state["cleanup_last_msg"]:
            st.success(st.session_state["cleanup_last_msg"])

        m_c1, m_c2, m_c3 = st.columns([1.1, 1.5, 1.3])
        with m_c1:
            cutoff_month = st.text_input("Delete Month <= (YYYY-MM):", value="2026-09", key="cleanup_cutoff_month")
        with m_c2:
            cleanup_targets = st.multiselect(
                "Tables to Clean:",
                options=["Sales Transactions", "E-Wallet Voucher Claims", "Partner POS Cache", "Event Cost Ledger"],
                default=["Sales Transactions", "E-Wallet Voucher Claims", "Partner POS Cache", "Event Cost Ledger"],
                key="cleanup_tables_sel"
            )
        with m_c3:
            st.markdown("<div style='height:1.72rem;'></div>", unsafe_allow_html=True)
            do_cleanup = st.button("Delete Historical Data <= Cutoff", use_container_width=True, key="btn_cleanup_hist")

        if do_cleanup:
            cut_s = str(cutoff_month).strip()[:7]
            if not re.match(r"^\d{4}-\d{2}$", cut_s):
                st.error("Please enter a valid month format `YYYY-MM`, for example `2026-09`.")
            elif not cleanup_targets:
                st.warning("Select at least one table to clean.")
            else:
                conn = get_db_conn()
                stmts = []
                labels = []
                if "Sales Transactions" in cleanup_targets:
                    stmts.append(("DELETE FROM sales_transactions WHERE tx_month != '' AND tx_month <= ?", [cut_s]))
                    labels.append("Sales")
                if "E-Wallet Voucher Claims" in cleanup_targets:
                    stmts.append(("DELETE FROM voucher_claims WHERE claim_month != '' AND claim_month <= ?", [cut_s]))
                    labels.append("Vouchers")
                if "Partner POS Cache" in cleanup_targets:
                    stmts.append(("DELETE FROM partner_pos_sales WHERE tx_month != '' AND tx_month <= ?", [cut_s]))
                    labels.append("Partner POS")
                if "Event Cost Ledger" in cleanup_targets:
                    stmts.append(("DELETE FROM event_cost_ledger WHERE tx_month != '' AND tx_month <= ?", [cut_s]))
                    labels.append("Cost Ledger")
                counts = db_exec_counts(stmts, conn)
                summary = [f"{lbl}: {cnt:,}" for lbl, cnt in zip(labels, counts)]
                if "Sales Transactions" in cleanup_targets or "Partner POS Cache" in cleanup_targets or "E-Wallet Voucher Claims" in cleanup_targets:
                    rules_now, vc_now, tx_now, pos_now = db_read_batch([
                        ("SELECT * FROM voucher_rules", None),
                        ("SELECT * FROM voucher_claims", None),
                        ("SELECT no_receipt, sales_rp FROM sales_transactions", None),
                        ("SELECT rcpt_norm, amt_num FROM partner_pos_sales", None),
                    ], conn)
                    if not vc_now.empty:
                        recomp = recompute_voucher_security_and_values(vc_now, rules_now, sales_df=tx_now, partner_pos_df=pos_now)
                        db_to_sql(recomp, "voucher_claims", conn, if_exists="replace", index=False)
                conn.commit()
                conn.close()
                st.cache_data.clear()
                st.session_state["cleanup_last_msg"] = f"Deleted records <= {cut_s} -> {', '.join(summary)}"
                st.rerun()

        st.markdown("---")
        clr_c1, clr_c2 = st.columns([2.2, 1.4])
        with clr_c1:
            st.caption("Need to wipe the entire database and start clean? Tick the confirmation checkbox, then click Clear All.")
            confirm_wipe = st.checkbox("Confirm permanent deletion of Sales, Vouchers, Partner POS & Cost Ledger", key="chk_confirm_wipe")
        with clr_c2:
            if st.button("Clear Entire Database", disabled=not confirm_wipe, use_container_width=True, key="btn_wipe_all"):
                conn = get_db_conn()
                db_exec_counts([
                    ("DELETE FROM sales_transactions", None),
                    ("DELETE FROM voucher_claims", None),
                    ("DELETE FROM partner_pos_sales", None),
                    ("DELETE FROM event_cost_ledger", None),
                ], conn)
                conn.commit()
                conn.close()
                st.cache_data.clear()
                st.session_state["cleanup_last_msg"] = "Database cleared completely (Sales, Vouchers, Partner POS & Cost Ledger are now empty)."
                st.rerun()

# ==============================================================================
# PAGE 6: MANAGE DATA (EDIT & DELETE)
# ==============================================================================
elif menu == "Manage Data (Edit & Delete)":
    render_hdr("Manage Database Records (Inline Edit & Safe Deletion)")
    mtab1, mtab2, mtab3 = st.tabs([
        "1. Sales Transactions",
        "2. E-Wallet Voucher Claims",
        "3. Event Cost Ledger"
    ])

    with mtab1:
        if tx_all.empty:
            st.info("No sales transactions available.")
        else:
            mc1, mc2, mc3, mc4 = st.columns([1.2, 1.1, 1.1, 1.4])
            with mc1:
                m_months = ["All Months"] + sorted([m for m in tx_all["tx_month"].dropna().unique() if m], reverse=True)
                sel_m_tx = st.selectbox("Filter Month:", m_months, key="mgmt_tx_month")
            with mc2:
                m_stores = ["All Stores"] + sorted([s for s in tx_all["store_name"].dropna().unique() if s])
                sel_s_tx = st.selectbox("Filter Store:", m_stores, key="mgmt_tx_store")
            with mc3:
                m_pics = ["All PICs"] + sorted([p for p in tx_all["pic_name"].dropna().unique() if p])
                sel_p_tx = st.selectbox("Filter PIC:", m_pics, key="mgmt_tx_pic")
            with mc4:
                m_kw_tx = st.text_input("Search Receipt / Customer / Product:", key="mgmt_tx_kw")

            tx_m = tx_all.copy()
            if sel_m_tx != "All Months":
                tx_m = tx_m[tx_m["tx_month"] == sel_m_tx]
            if sel_s_tx != "All Stores":
                tx_m = tx_m[tx_m["store_name"] == sel_s_tx]
            if sel_p_tx != "All PICs":
                tx_m = tx_m[tx_m["pic_name"] == sel_p_tx]
            if m_kw_tx.strip():
                k = m_kw_tx.strip().lower()
                tx_m = tx_m[
                    tx_m["no_receipt"].fillna("").str.lower().str.contains(k, na=False) |
                    tx_m["customer_name"].fillna("").str.lower().str.contains(k, na=False) |
                    tx_m["product"].fillna("").str.lower().str.contains(k, na=False) |
                    tx_m["tx_id"].fillna("").str.lower().str.contains(k, na=False)
                ]

            if "mgmt_tx_msg" in st.session_state and st.session_state["mgmt_tx_msg"]:
                st.success(st.session_state.pop("mgmt_tx_msg"))

            st.caption(f"Showing **{len(tx_m):,}** sales records. Tick **Delete** or edit fields directly, then click Save or Delete below.")
            select_all_tx_del = st.checkbox("Select All Filtered Sales Rows for Deletion", value=False, key="chk_all_tx_del")
            tx_edit_cols = [
                "tx_id", "tx_date", "tx_month", "pic_name", "store_name", "customer_name",
                "no_receipt", "product", "product_tier", "color_code", "unit_volume", "quantity",
                "total_volume", "sales_rp", "sales_source"
            ]
            tx_ed_src = tx_m[tx_edit_cols].copy()
            tx_ed_src.insert(0, "Delete", select_all_tx_del)
            edited_tx_m = st.data_editor(
                tx_ed_src,
                use_container_width=True,
                hide_index=True,
                disabled=["tx_id"],
                column_config={
                    "Delete": st.column_config.CheckboxColumn("Delete", width="small", default=False),
                    "tx_id": st.column_config.TextColumn("TX ID", width="small"),
                    "tx_date": st.column_config.TextColumn("Date", width="small"),
                    "tx_month": st.column_config.TextColumn("Month", width="small"),
                    "pic_name": st.column_config.TextColumn("PIC Name", width="medium"),
                    "store_name": st.column_config.TextColumn("Store", width="medium"),
                    "customer_name": st.column_config.TextColumn("Customer", width="medium"),
                    "no_receipt": st.column_config.TextColumn("Receipt No", width="small"),
                    "product": st.column_config.TextColumn("Product", width="large"),
                    "product_tier": st.column_config.SelectboxColumn("Tier", options=["Premium", "Medium"], width="small"),
                    "color_code": st.column_config.TextColumn("Color Code", width="small"),
                    "unit_volume": st.column_config.NumberColumn("Vol", format="%.2f"),
                    "quantity": st.column_config.NumberColumn("Qty", format="%.2f"),
                    "total_volume": st.column_config.NumberColumn("Total Vol", format="%.2f"),
                    "sales_rp": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                    "sales_source": st.column_config.TextColumn("Source", width="small"),
                },
                key="ed_mgmt_tx"
            )

            del_tx_ids = edited_tx_m[edited_tx_m["Delete"] == True]["tx_id"].tolist()
            b_tx1, b_tx2, _ = st.columns([1.3, 1.4, 2.0])
            with b_tx1:
                if st.button("Save Edited Sales Rows", type="primary", use_container_width=True, key="btn_save_mgmt_tx"):
                    orig_tx_map = {str(r["tx_id"]): r for _, r in tx_m.iterrows()}
                    upd_params = []
                    for _, r in edited_tx_m.iterrows():
                        tid = str(r["tx_id"])
                        if tid in del_tx_ids:
                            continue
                        o = orig_tx_map.get(tid)
                        if o is None:
                            continue
                        new_date = _clean_str(r["tx_date"])
                        new_month = _clean_str(r["tx_month"]) or (new_date[:7] if len(new_date) >= 7 else "")
                        new_pic = _clean_str(r["pic_name"])
                        new_store = _clean_str(r["store_name"])
                        new_cust = _clean_str(r["customer_name"])
                        new_rcpt = _clean_str(r["no_receipt"])
                        new_prod = _clean_str(r["product"])
                        new_tier = _clean_str(r["product_tier"]) or "Premium"
                        new_col = _clean_str(r["color_code"])
                        new_uvol = _safe_float(r["unit_volume"], 0.0)
                        new_qty = _safe_float(r["quantity"], 1.0)
                        new_tvol = _safe_float(r["total_volume"], new_uvol * new_qty)
                        new_rp = _safe_float(r["sales_rp"], 0.0)
                        new_src = _clean_str(r["sales_source"]) or "Manual Edit"

                        old_tuple = (
                            _clean_str(o["tx_date"]), _clean_str(o["tx_month"]), _clean_str(o["pic_name"]),
                            _clean_str(o["store_name"]), _clean_str(o["customer_name"]), _clean_str(o["no_receipt"]),
                            _clean_str(o["product"]), _clean_str(o["product_tier"]), _clean_str(o["color_code"]),
                            _safe_float(o["unit_volume"]), _safe_float(o["quantity"]), _safe_float(o["total_volume"]),
                            _safe_float(o["sales_rp"]), _clean_str(o["sales_source"])
                        )
                        new_tuple = (
                            new_date, new_month, new_pic, new_store, new_cust, new_rcpt,
                            new_prod, new_tier, new_col, new_uvol, new_qty, new_tvol, new_rp, new_src
                        )
                        if new_tuple != old_tuple:
                            upd_params.append((*new_tuple, tid))

                    if upd_params:
                        conn = get_db_conn()
                        conn.executemany(
                            "UPDATE sales_transactions SET tx_date=?, tx_month=?, pic_name=?, store_name=?, customer_name=?, "
                            "no_receipt=?, product=?, product_tier=?, color_code=?, unit_volume=?, quantity=?, total_volume=?, "
                            "sales_rp=?, sales_source=? WHERE tx_id=?",
                            upd_params
                        )
                        conn.commit()
                        conn.close()
                        st.cache_data.clear()
                        st.session_state["mgmt_tx_msg"] = f"Saved edits to {len(upd_params):,} sales row(s)!"
                        st.rerun()
                    else:
                        st.info("No modified rows detected.")
            with b_tx2:
                if st.button(f"Delete Checked Sales ({len(del_tx_ids)})", disabled=not del_tx_ids, use_container_width=True, key="btn_del_mgmt_tx"):
                    conn = get_db_conn()
                    real_deleted = db_delete_by_ids("sales_transactions", "tx_id", del_tx_ids, conn)
                    conn.commit()
                    conn.close()
                    st.cache_data.clear()
                    st.session_state["mgmt_tx_msg"] = f"Deleted {real_deleted:,} sales transaction(s)!"
                    st.rerun()

    with mtab2:
        if voucher_all.empty:
            st.info("No E-Wallet voucher claims available.")
        else:
            vm1, vm2, vm3 = st.columns([1.2, 1.2, 1.6])
            with vm1:
                v_months_m = ["All Months"] + sorted([m for m in voucher_all["claim_month"].dropna().unique() if m], reverse=True)
                sel_m_vc = st.selectbox("Filter Month:", v_months_m, key="mgmt_vc_month")
            with vm2:
                sel_st_vc = st.selectbox("Filter Status:", ["All Statuses", "Pending", "Done", "Duplicate", "Rejected"], key="mgmt_vc_status")
            with vm3:
                m_kw_vc = st.text_input("Search Customer / Receipt / E-Wallet:", key="mgmt_vc_kw")

            vc_m = voucher_all.copy()
            if sel_m_vc != "All Months":
                vc_m = vc_m[vc_m["claim_month"] == sel_m_vc]
            if sel_st_vc != "All Statuses":
                vc_m = vc_m[vc_m["claim_status"] == sel_st_vc]
            if m_kw_vc.strip():
                k = m_kw_vc.strip().lower()
                vc_m = vc_m[
                    vc_m["customer_name"].fillna("").str.lower().str.contains(k, na=False) |
                    vc_m["receipt_no"].fillna("").str.lower().str.contains(k, na=False) |
                    vc_m["ewallet_account"].fillna("").str.lower().str.contains(k, na=False) |
                    vc_m["claim_id"].fillna("").str.lower().str.contains(k, na=False)
                ]

            if "mgmt_vc_msg" in st.session_state and st.session_state["mgmt_vc_msg"]:
                st.success(st.session_state.pop("mgmt_vc_msg"))

            st.caption(f"Showing **{len(vc_m):,}** voucher claims. Tick **Delete** or edit details directly.")
            select_all_vc_del = st.checkbox("Select All Filtered Voucher Claims for Deletion", value=False, key="chk_all_vc_del")
            vc_edit_cols = [
                "claim_id", "claim_date", "claim_month", "customer_name", "store_name",
                "receipt_no", "merchant", "ewallet_account", "account_holder_name",
                "sales_include_rp", "calculated_voucher_rp", "recorded_spent_rp", "claim_status", "note"
            ]
            vc_ed_src = vc_m[vc_edit_cols].copy()
            vc_ed_src.insert(0, "Delete", select_all_vc_del)
            edited_vc_m = st.data_editor(
                vc_ed_src,
                use_container_width=True,
                hide_index=True,
                disabled=["claim_id"],
                column_config={
                    "Delete": st.column_config.CheckboxColumn("Delete", width="small", default=False),
                    "claim_id": st.column_config.TextColumn("Claim ID", width="small"),
                    "claim_date": st.column_config.TextColumn("Date", width="small"),
                    "claim_month": st.column_config.TextColumn("Month", width="small"),
                    "customer_name": st.column_config.TextColumn("Customer", width="medium"),
                    "store_name": st.column_config.TextColumn("Store", width="medium"),
                    "receipt_no": st.column_config.TextColumn("Receipt No", width="small"),
                    "merchant": st.column_config.TextColumn("Merchant", width="small"),
                    "ewallet_account": st.column_config.TextColumn("E-Wallet No", width="medium"),
                    "account_holder_name": st.column_config.TextColumn("Account Name", width="medium"),
                    "sales_include_rp": st.column_config.NumberColumn("Sales (Rp)", format="Rp %,d"),
                    "calculated_voucher_rp": st.column_config.NumberColumn("Calc Voucher", format="Rp %,d"),
                    "recorded_spent_rp": st.column_config.NumberColumn("Paid Voucher", format="Rp %,d"),
                    "claim_status": st.column_config.SelectboxColumn("Status", options=["Pending", "Done", "Duplicate", "Rejected"], width="small"),
                    "note": st.column_config.TextColumn("Note", width="medium"),
                },
                key="ed_mgmt_vc"
            )

            del_vc_ids = edited_vc_m[edited_vc_m["Delete"] == True]["claim_id"].tolist()
            b_vc1, b_vc2, _ = st.columns([1.3, 1.4, 2.0])
            with b_vc1:
                if st.button("Save Edited Voucher Claims", type="primary", use_container_width=True, key="btn_save_mgmt_vc"):
                    orig_vc_map = {str(r["claim_id"]): r for _, r in vc_m.iterrows()}
                    upd_vc_params = []
                    for _, r in edited_vc_m.iterrows():
                        cid = str(r["claim_id"])
                        if cid in del_vc_ids:
                            continue
                        o = orig_vc_map.get(cid)
                        if o is None:
                            continue
                        new_date = _clean_str(r["claim_date"])
                        new_month = _clean_str(r["claim_month"]) or (new_date[:7] if len(new_date) >= 7 else "")
                        new_rcpt = _clean_str(r["receipt_no"])
                        new_rcpt_n = normalize_receipt_no(new_rcpt)
                        new_ew = _clean_str(r["ewallet_account"])
                        new_ew_n = normalize_ewallet_account(new_ew)
                        new_tuple = (
                            new_date, new_month, _clean_str(r["customer_name"]), _clean_str(r["store_name"]),
                            new_rcpt, new_rcpt_n, normalize_merchant_name(r["merchant"]), new_ew, new_ew_n,
                            _clean_str(r["account_holder_name"]), _safe_float(r["sales_include_rp"]),
                            _safe_float(r["calculated_voucher_rp"]), _safe_float(r["recorded_spent_rp"]),
                            _clean_str(r["claim_status"]) or "Pending", _clean_str(r["note"])
                        )
                        old_tuple = (
                            _clean_str(o["claim_date"]), _clean_str(o["claim_month"]), _clean_str(o["customer_name"]),
                            _clean_str(o["store_name"]), _clean_str(o["receipt_no"]), _clean_str(o["receipt_norm"]),
                            _clean_str(o["merchant"]), _clean_str(o["ewallet_account"]), _clean_str(o["ewallet_norm"]),
                            _clean_str(o["account_holder_name"]), _safe_float(o["sales_include_rp"]),
                            _safe_float(o["calculated_voucher_rp"]), _safe_float(o["recorded_spent_rp"]),
                            _clean_str(o["claim_status"]), _clean_str(o["note"])
                        )
                        if new_tuple != old_tuple:
                            upd_vc_params.append((*new_tuple, cid))
                    if upd_vc_params:
                        conn = get_db_conn()
                        conn.executemany(
                            "UPDATE voucher_claims SET claim_date=?, claim_month=?, customer_name=?, store_name=?, "
                            "receipt_no=?, receipt_norm=?, merchant=?, ewallet_account=?, ewallet_norm=?, account_holder_name=?, "
                            "sales_include_rp=?, calculated_voucher_rp=?, recorded_spent_rp=?, claim_status=?, note=? WHERE claim_id=?",
                            upd_vc_params
                        )
                        conn.commit()
                        conn.close()
                        st.cache_data.clear()
                        st.session_state["mgmt_vc_msg"] = f"Saved edits to {len(upd_vc_params):,} voucher claim(s)!"
                        st.rerun()
                    else:
                        st.info("No modified voucher rows detected.")
            with b_vc2:
                if st.button(f"Delete Checked Vouchers ({len(del_vc_ids)})", disabled=not del_vc_ids, use_container_width=True, key="btn_del_mgmt_vc"):
                    conn = get_db_conn()
                    real_deleted_vc = db_delete_by_ids("voucher_claims", "claim_id", del_vc_ids, conn)
                    conn.commit()
                    conn.close()
                    st.cache_data.clear()
                    st.session_state["mgmt_vc_msg"] = f"Deleted {real_deleted_vc:,} voucher claim(s)!"
                    st.rerun()

    with mtab3:
        if cost_df.empty:
            st.info("No custom event cost ledger rows saved yet.")
        else:
            st.caption("Tick **Delete** or edit values directly, then click Save Cost Ledger Changes.")
            cost_ed_src = cost_df[["cost_id", "tx_month", "area_name", "vehicle_service_rp", "other_ops_rp", "cost_note"]].copy()
            cost_ed_src.insert(0, "Delete", False)
            edited_cost_m = st.data_editor(
                cost_ed_src,
                use_container_width=True,
                hide_index=True,
                disabled=["cost_id"],
                column_config={
                    "Delete": st.column_config.CheckboxColumn("Delete", width="small", default=False),
                    "cost_id": st.column_config.TextColumn("Cost ID", width="small"),
                    "tx_month": st.column_config.TextColumn("Month (YYYY-MM)"),
                    "area_name": st.column_config.TextColumn("Area"),
                    "vehicle_service_rp": st.column_config.NumberColumn("Vehicle Service (Rp)", format="Rp %,d"),
                    "other_ops_rp": st.column_config.NumberColumn("Other Cost (Rp)", format="Rp %,d"),
                    "cost_note": st.column_config.TextColumn("Note", width="large"),
                },
                key="ed_mgmt_cost"
            )
            if st.button("Save / Delete Cost Ledger Changes", type="primary", key="btn_save_mgmt_cost"):
                kept = edited_cost_m[edited_cost_m["Delete"] == False].drop(columns=["Delete"]).copy()
                conn = get_db_conn()
                db_to_sql(kept, "event_cost_ledger", conn, if_exists="replace", index=False)
                conn.commit()
                conn.close()
                st.cache_data.clear()
                st.toast("Cost ledger updated!")
                st.rerun()

# ==============================================================================
# PAGE 7: MASTER PIC, AREA SALARY & VOUCHER RULES
# ==============================================================================
elif menu == "Master PIC, Area Salary & Rules":
    render_hdr("Master Settings: Area Salaries, PIC Quotas, Incentive Rates & Voucher Rules")

    tab1, tab2, tab3, tab4 = st.tabs([
        "1. Area Base Salaries",
        "2. PIC Targets & Rates",
        "3. Incentive Rule Settings",
        "4. E-Wallet Voucher Rules"
    ])

    with tab1:
        st.caption("Configure the official monthly base salary per operational area.")
        edited_sal = st.data_editor(
            sal_df,
            use_container_width=True,
            hide_index=True,
            num_rows="dynamic",
            column_config={
                "area_name": st.column_config.TextColumn("Area Name", required=True),
                "base_salary": st.column_config.NumberColumn("Base Salary (Rp)", min_value=0, step=50000, format="Rp %,d", required=True),
            },
            key="ed_sal"
        )
        if st.button("Save Area Salaries", type="primary"):
            clean_sal = edited_sal.dropna(subset=["area_name"]).copy()
            clean_sal["area_name"] = clean_sal["area_name"].astype(str).str.strip()
            clean_sal = clean_sal[clean_sal["area_name"] != ""].drop_duplicates(subset=["area_name"], keep="last")
            conn = get_db_conn()
            db_to_sql(clean_sal, "area_salaries", conn, if_exists="replace", index=False)
            conn.commit()
            conn.close()
            st.cache_data.clear()
            st.toast("Area salaries saved successfully!")
            st.rerun()

    with tab2:
        st.caption("Assign each PIC to an Area, monthly Premium & Medium targets, **Rp/L Incentive Rate**, **Active From / To**, and comma-separated **Sales Aliases**.")
        area_opts = sal_df["area_name"].tolist() if not sal_df.empty else ["SS EVENT JABO", "SS EVENT BALI"]
        pic_cols_order = [
            "pic_name", "area_name", "target_premium", "target_medium",
            "rate_premium", "rate_medium", "active_status", "active_from", "active_to", "sales_aliases"
        ]
        pic_edit_df = pic_df.copy()
        for c in pic_cols_order:
            if c not in pic_edit_df.columns:
                pic_edit_df[c] = ""
        edited_pic = st.data_editor(
            pic_edit_df[pic_cols_order],
            use_container_width=True,
            hide_index=True,
            num_rows="dynamic",
            column_config={
                "pic_name": st.column_config.TextColumn("Official PIC Name", required=True),
                "area_name": st.column_config.SelectboxColumn("Area", options=area_opts, required=True),
                "target_premium": st.column_config.NumberColumn("Target Premium (L/Kg)", min_value=0, step=25, default=750),
                "target_medium": st.column_config.NumberColumn("Target Medium (L/Kg)", min_value=0, step=25, default=375),
                "rate_premium": st.column_config.NumberColumn("Rate Premium (Rp/L)", min_value=0, step=100, format="Rp %,d", default=2500),
                "rate_medium": st.column_config.NumberColumn("Rate Medium (Rp/L)", min_value=0, step=100, format="Rp %,d", default=1000),
                "active_status": st.column_config.SelectboxColumn("Status", options=["Active", "Inactive"], default="Active"),
                "active_from": st.column_config.TextColumn("Active From (YYYY-MM)", help="Month PIC joined/started (e.g. 2026-10)"),
                "active_to": st.column_config.TextColumn("Active To (YYYY-MM)", help="Leave blank if still active"),
                "sales_aliases": st.column_config.TextColumn("Aliases in Sales Sheet (comma-separated)", width="large"),
            },
            key="ed_pic"
        )
        if st.button("Save PIC Master Data", type="primary"):
            clean_pic = edited_pic.dropna(subset=["pic_name"]).copy()
            clean_pic["pic_name"] = clean_pic["pic_name"].astype(str).str.strip()
            clean_pic["rate_premium"] = pd.to_numeric(clean_pic["rate_premium"], errors="coerce").fillna(2500.0)
            clean_pic["rate_medium"] = pd.to_numeric(clean_pic["rate_medium"], errors="coerce").fillna(1000.0)
            clean_pic = clean_pic[clean_pic["pic_name"] != ""].drop_duplicates(subset=["pic_name"], keep="last")
            conn = get_db_conn()
            db_to_sql(clean_pic, "pic_master", conn, if_exists="replace", index=False)
            conn.commit()
            conn.close()
            st.cache_data.clear()
            st.toast("PIC Master saved successfully!")
            st.rerun()

    with tab3:
        st.caption(
            "Configure the global **Minimum Achievement Threshold (%)** required to unlock **per-liter/kg Incentive Payout**. "
            "Individual **Premium / Medium Targets** and **Rp/L Rates** are editable in Tab 2 (*PIC Targets & Rates*)."
        )
        ic_r1, ic_r2 = st.columns([1.2, 2.0])
        with ic_r1:
            new_min_achv = st.number_input(
                "Minimum Tier Achievement Threshold (%):",
                min_value=0.0,
                max_value=200.0,
                value=float(min_achv_pct_db),
                step=5.0,
                format="%.1f",
                key="input_min_achv_pct"
            )
            if st.button("Save Achievement Threshold", type="primary", use_container_width=True):
                conn = get_db_conn()
                conn.execute("INSERT OR REPLACE INTO app_settings (setting_key, setting_value) VALUES ('min_achv_pct', ?)", (str(new_min_achv),))
                conn.commit()
                conn.close()
                st.cache_data.clear()
                st.toast(f"Threshold updated to {new_min_achv:.1f}%!")
                st.rerun()
        with ic_r2:
            st.info(
                f"**Active Payout Formula:**\n"
                f"- If **Premium Achievement >= {new_min_achv:.0f}%** → `Premium Incentive = Achv Premium (L/Kg) x Rate Premium (Rp/L)`\n"
                f"- If **Medium Achievement >= {new_min_achv:.0f}%** → `Medium Incentive = Achv Medium (L/Kg) x Rate Medium (Rp/L)`\n"
                f"- Both tiers are evaluated **independently** and summed into **Total Incentive (Rp)**."
            )

    with tab4:
        st.caption(
            "Manage date-effective E-Wallet Voucher Rules. When you save changes, all existing voucher claims in the database "
            "are automatically recalculated using the rule active on each claim's transaction date."
        )
        edited_rules = st.data_editor(
            rules_df[["effective_from", "min_spend_rp", "voucher_unit_rp", "max_voucher_rp", "is_multiple", "rule_note"]],
            use_container_width=True,
            hide_index=True,
            num_rows="dynamic",
            column_config={
                "effective_from": st.column_config.TextColumn("Effective From (YYYY-MM-DD)", required=True),
                "min_spend_rp": st.column_config.NumberColumn("Min Spend (Rp)", min_value=0, step=100000, format="Rp %,d", required=True),
                "voucher_unit_rp": st.column_config.NumberColumn("Voucher Unit (Rp)", min_value=0, step=10000, format="Rp %,d", required=True),
                "max_voucher_rp": st.column_config.NumberColumn("Max Cap (Rp)", min_value=0, step=50000, format="Rp %,d", required=True),
                "is_multiple": st.column_config.CheckboxColumn("Applies in Multiples?", default=True),
                "rule_note": st.column_config.TextColumn("Rule Description", width="large"),
            },
            key="ed_rules"
        )
        if st.button("Save Voucher Rules & Recalculate Claims", type="primary"):
            clean_r = edited_rules.dropna(subset=["effective_from"]).copy()
            clean_r["effective_from"] = clean_r["effective_from"].astype(str).str.strip()
            clean_r["is_multiple"] = clean_r["is_multiple"].apply(lambda x: 1 if bool(x) else 0)
            clean_r = clean_r.sort_values("effective_from", ascending=True).reset_index(drop=True)
            conn = get_db_conn()
            db_to_sql(clean_r, "voucher_rules", conn, if_exists="replace", index=False)
            vc_now = db_read_sql("SELECT * FROM voucher_claims", conn)
            if not vc_now.empty:
                tx_now = db_read_sql("SELECT no_receipt, sales_rp FROM sales_transactions", conn)
                pos_now = db_read_sql("SELECT rcpt_norm, amt_num FROM partner_pos_sales", conn)
                recomp = recompute_voucher_security_and_values(vc_now, clean_r, sales_df=tx_now, partner_pos_df=pos_now)
                db_to_sql(recomp, "voucher_claims", conn, if_exists="replace", index=False)
            conn.commit()
            conn.close()
            st.cache_data.clear()
            st.toast("Voucher rules updated & all claims recalculated!")
            st.rerun()
