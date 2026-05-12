import pymysql
import psycopg2
import pandas as pd
import re
try:
    import cx_Oracle
except ImportError:
    cx_Oracle = None
try:
    import CUBRIDdb
except ImportError:
    CUBRIDdb = None
try:
    import pyodbc
except ImportError:
    pyodbc = None


def _is_cubrid_yes(value):
    return str(value).strip().upper() in {'YES', 'Y', '1', 'TRUE'}


def _normalize_cubrid_text(value):
    if value is None:
        return ''
    if isinstance(value, bytes):
        for encoding in ('utf-8', 'cp949', 'euc-kr', 'latin1'):
            try:
                return value.decode(encoding)
            except Exception:
                pass
        return value.decode('utf-8', errors='replace')
    return str(value)


def _get_cubrid_odbc_drivers():
    if pyodbc is None:
        return []
    return [driver for driver in pyodbc.drivers() if 'cubrid' in driver.lower()]


def _connect_cubrid_via_odbc(host, port, user, password, db):
    drivers = _get_cubrid_odbc_drivers()
    if not drivers:
        raise ImportError('CUBRID ODBC 드라이버를 찾지 못했습니다. CUBRID Driver 설치 상태를 확인하세요.')

    attempts = []
    conn_templates = [
        'DRIVER={{{driver}}};SERVER={host};PORT={port};DATABASE={db};UID={user};PWD={password};',
        'DRIVER={{{driver}}};SERVER={host};PORT={port};DB_NAME={db};UID={user};PWD={password};',
        'DRIVER={{{driver}}};HOST={host};PORT={port};DATABASE={db};UID={user};PWD={password};',
        'DRIVER={{{driver}}};HOST={host};PORT={port};DB_NAME={db};UID={user};PWD={password};',
    ]

    for driver in drivers:
        for template in conn_templates:
            conn_str = template.format(
                driver=driver,
                host=host,
                port=port,
                db=db,
                user=user,
                password=password,
            )
            try:
                conn = pyodbc.connect(conn_str, timeout=5)
                if hasattr(conn, 'setdecoding'):
                    conn.setdecoding(pyodbc.SQL_CHAR, encoding='utf-8')
                    conn.setdecoding(pyodbc.SQL_WCHAR, encoding='utf-16le')
                if hasattr(conn, 'setencoding'):
                    conn.setencoding(encoding='utf-8')
                return conn
            except Exception as exc:
                attempts.append(f'{driver}: {exc}')

    detail = attempts[-1] if attempts else '연결 문자열 시도 기록이 없습니다.'
    raise ConnectionError(
        'CUBRID ODBC 연결에 실패했습니다. '\
        f'드라이버={", ".join(drivers)} / 마지막 오류: {detail}'
    )


def _connect_cubrid(host, port, user, password, db):
    if CUBRIDdb is not None:
        conn_str = f"CUBRID:{host}:{port}:{db}:::"
        return CUBRIDdb.connect(conn_str, user, password)
    if pyodbc is not None:
        return _connect_cubrid_via_odbc(host, port, user, password, db)
    raise ImportError('CUBRID 연결에는 CUBRID-Python 또는 pyodbc 패키지가 필요합니다.')


def _is_pyodbc_connection(conn):
    return pyodbc is not None and isinstance(conn, pyodbc.Connection)


def _format_odbc_type(type_name, column_size, decimal_digits):
    type_name = str(type_name or '')
    if not column_size:
        return type_name
    if decimal_digits:
        return f'{type_name}({column_size},{decimal_digits})'
    return f'{type_name}({column_size})'


def _quote_cubrid_identifier(identifier):
    escaped = str(identifier).replace(']', ']]')
    return f'[{escaped}]'


def _format_cubrid_data_type(data_type, prec, scale):
    type_name = str(data_type or '')
    if prec in (None, 0, '0', ''):
        return type_name
    if scale not in (None, 0, '0', ''):
        return f'{type_name}({prec},{scale})'
    return f'{type_name}({prec})'


def _parse_cubrid_foreign_keys_from_ddl(ddl):
    ddl_text = str(ddl or '')
    pattern = re.compile(
        r'FOREIGN\s+KEY\s+\((?P<src>[^)]+)\)\s+REFERENCES\s+(?P<dst_table>[\[\]\w\.]+)\s*\((?P<dst_cols>[^)]+)\)',
        re.IGNORECASE,
    )
    foreign_keys = []
    for match in pattern.finditer(ddl_text):
        src_cols = [col.strip().strip('[]"`') for col in match.group('src').split(',')]
        dst_cols = [col.strip().strip('[]"`') for col in match.group('dst_cols').split(',')]
        dst_table = match.group('dst_table').split('.')[-1].strip().strip('[]"`')
        for src_col, dst_col in zip(src_cols, dst_cols):
            foreign_keys.append((src_col, dst_table, dst_col))
    return foreign_keys


def _get_cubrid_schema_via_odbc(conn, table):
    table_name = str(table).lower()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT attr_name, data_type, prec, scale, is_nullable, default_value, comment
        FROM db_attribute
        WHERE class_name = ?
        ORDER BY def_order
        """,
        (table_name,),
    )
    rows = cur.fetchall()
    columns = [
        (
            _normalize_cubrid_text(row[0]),
            _format_cubrid_data_type(_normalize_cubrid_text(row[1]), row[2], row[3]),
            '',
            'NO' if not _is_cubrid_yes(row[4]) else 'YES',
            '',
            _normalize_cubrid_text(row[5]),
            '',
            '',
            _normalize_cubrid_text(row[6]),
        )
        for row in rows
    ]

    cur.execute(
        """
        SELECT i.index_name, i.is_unique, i.is_primary_key, i.is_foreign_key, i.comment,
               k.key_attr_name, k.key_order
        FROM db_index i
        JOIN db_index_key k
          ON i.class_name = k.class_name
         AND i.index_name = k.index_name
        WHERE i.class_name = ?
        ORDER BY i.index_name, k.key_order
        """,
        (table_name,),
    )
    index_rows = cur.fetchall()
    index_map = {}
    for row in index_rows:
        index_name = _normalize_cubrid_text(row[0])
        entry = index_map.setdefault(
            index_name,
            {
                'unique': 'Y' if _is_cubrid_yes(row[1]) else '',
                'is_primary_key': _is_cubrid_yes(row[2]),
                'is_foreign_key': _is_cubrid_yes(row[3]),
                'comment': _normalize_cubrid_text(row[4]),
                'columns': [],
            },
        )
        entry['columns'].append((row[6], _normalize_cubrid_text(row[5])))

    pk = []
    indexes = []
    for index_name, data in index_map.items():
        ordered_columns = [column_name for _, column_name in sorted(data['columns'])]
        if data['is_primary_key']:
            pk.extend(ordered_columns)
            continue
        indexes.append((index_name, ','.join(ordered_columns), data['unique']))

    pk_set = set(pk)
    columns = [
        (
            col[0],
            col[1],
            col[2],
            col[3],
            'PRI' if col[0] in pk_set else '',
            col[5],
            col[6],
            col[7],
            col[8],
        )
        for col in columns
    ]

    cur.execute(
        "SELECT comment FROM db_class WHERE class_name = ?",
        (table_name,),
    )
    row = cur.fetchone()
    table_comment = _normalize_cubrid_text(row[0]) if row else ''

    foreign_keys = []
    try:
        ddl = get_table_ddl(conn, 'cubrid', table)
        foreign_keys = _parse_cubrid_foreign_keys_from_ddl(ddl)
    except Exception:
        foreign_keys = [
            (column_name, '', '')
            for index_name, data in index_map.items()
            if data['is_foreign_key']
            for _, column_name in sorted(data['columns'])
        ]

    return {
        'columns': columns,
        'indexes': indexes,
        'primary_key': pk,
        'foreign_keys': foreign_keys,
        'table_comment': table_comment,
    }

# 다양한 DB 지원 (MySQL/MariaDB, PostgreSQL)
def get_connection(dbtype, host, port, user, password, db):
    if dbtype == 'mysql':
        return pymysql.connect(host=host, port=port, user=user, password=password, db=db)
    elif dbtype == 'postgresql':
        return psycopg2.connect(host=host, port=port, user=user, password=password, dbname=db)
    elif dbtype == 'oracle':
        if cx_Oracle is None:
            raise ImportError('cx_Oracle 패키지가 설치되어 있지 않습니다.')
        dsn = cx_Oracle.makedsn(host, port, db)
        return cx_Oracle.connect(user=user, password=password, dsn=dsn)
    elif dbtype == 'cubrid':
        return _connect_cubrid(host, port, user, password, db)
    else:
        raise ValueError('지원하지 않는 DB 타입입니다.')

def get_tables(conn, dbtype):
    with conn.cursor() as cur:
        if dbtype == 'mysql':
            cur.execute("SHOW TABLE STATUS")
            return [(row[0], row[17]) for row in cur.fetchall()]
        elif dbtype == 'postgresql':
            cur.execute("SELECT tablename, obj_description(('public.' || tablename)::regclass) FROM pg_tables WHERE schemaname='public'")
            return [(row[0], row[1]) for row in cur.fetchall()]
        elif dbtype == 'oracle':
            cur.execute("SELECT table_name FROM user_tables")
            return [(row[0], '') for row in cur.fetchall()]
        elif dbtype == 'cubrid':
            if _is_pyodbc_connection(conn):
                cur.execute(
                    "SELECT class_name, comment FROM db_class WHERE is_system_class = 'NO' ORDER BY class_name"
                )
                return [(row[0], row[1] if row[1] is not None else '') for row in cur.fetchall()]
            cur.execute("SELECT class_name FROM db_class WHERE is_system_class = 'NO'")
            return [(row[0], '') for row in cur.fetchall()]

def get_table_schema(conn, dbtype, table):
    with conn.cursor() as cur:
        if dbtype == 'mysql':
            cur.execute(f"SHOW FULL COLUMNS FROM `{table}`")
            columns = cur.fetchall()
            cur.execute(f"SHOW INDEX FROM `{table}`")
            idx_rows = cur.fetchall()
            # 인덱스 정보: (Table, Non_unique, Key_name, Seq_in_index, Column_name, ...)
            # PRIMARY, MUL(자동 생성) 제외, 같은 인덱스 이름은 컬럼명 합치기
            index_dict = {}
            for row in idx_rows:
                key_name = row[2]
                non_unique = row[1]
                # PRIMARY, MUL(자동 생성) 제외: MUL은 일반적으로 Key_name이 'PRIMARY'가 아니면서 Non_unique=1, Unique=0
                # MySQL에서 MUL은 Key_name이 'PRIMARY'가 아니고, Non_unique=1, Unique=0, 그리고 자동 생성된 인덱스임
                # 사용자 생성 인덱스만 포함: Key_name != 'PRIMARY' and (Unique 인덱스 or 일반 인덱스)
                if key_name == 'PRIMARY':
                    continue
                # 자동 생성된 MUL 인덱스(외래키 등)는 MySQL에서 Non_unique=1, Key_name이 컬럼명과 동일한 경우가 많음
                # 일반적으로 사용자가 직접 생성한 인덱스는 Key_name이 컬럼명과 다름
                # 여기서는 Key_name이 컬럼명과 동일하면 제외 (자동 생성 인덱스)
                if key_name == row[4]:
                    continue
                if key_name not in index_dict:
                    index_dict[key_name] = {'columns': [], 'unique': 'Y' if non_unique == 0 else ''}
                index_dict[key_name]['columns'].append(row[4])
            indexes = [(iname, ','.join(data['columns']), data['unique']) for iname, data in index_dict.items()]
            # PK
            pk = [row[0] for row in columns if row[4] == 'PRI']
            # FK (information_schema에서 추출)
            cur.execute(f"""
                SELECT column_name, referenced_table_name, referenced_column_name
                FROM information_schema.KEY_COLUMN_USAGE
                WHERE table_schema=DATABASE() AND table_name=%s AND referenced_table_name IS NOT NULL
            """, (table,))
            fk = cur.fetchall()
            # 코멘트
            cur.execute(f"SELECT table_comment FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='{table}'")
            r = cur.fetchone()
            table_comment = r[0] if r else ''
            return {
                'columns': columns,
                'indexes': indexes,
                'primary_key': pk,
                'foreign_keys': fk,
                'table_comment': table_comment
            }
        elif dbtype == 'postgresql':
            cur.execute(f"SELECT column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_name = '{table}'")
            columns = cur.fetchall()
            # 인덱스 정보
            cur.execute(f"SELECT indexname, indexdef FROM pg_indexes WHERE tablename = '{table}'")
            indexes = [(row[0], row[1], '') for row in cur.fetchall()]
            # PK
            cur.execute(f"SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) WHERE i.indrelid = '{table}'::regclass AND i.indisprimary")
            pk = [row[0] for row in cur.fetchall()]
            # FK
            cur.execute(f"SELECT kcu.column_name, ccu.table_name, ccu.column_name FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_name = kcu.table_name JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = tc.constraint_name WHERE tc.constraint_type = 'FOREIGN KEY' AND tc.table_name='{table}'")
            fk = cur.fetchall()
            # 코멘트
            cur.execute(f"SELECT obj_description('{table}'::regclass)")
            r = cur.fetchone()
            table_comment = r[0] if r else ''
            return {
                'columns': columns,
                'indexes': indexes,
                'primary_key': pk,
                'foreign_keys': fk,
                'table_comment': table_comment
            }
        elif dbtype == 'oracle':
            # 컬럼 정보
            cur.execute(f"SELECT column_name, data_type, nullable, data_default FROM user_tab_columns WHERE table_name = '{table.upper()}'")
            columns = cur.fetchall()
            # 인덱스 정보
            cur.execute(f"SELECT index_name, column_name, uniqueness FROM user_ind_columns JOIN user_indexes USING(index_name) WHERE table_name = '{table.upper()}'")
            indexes = [(table, row[0], row[1], row[2]) for row in cur.fetchall()]
            # PK
            cur.execute(f"SELECT cols.column_name FROM user_constraints cons, user_cons_columns cols WHERE cons.constraint_type = 'P' AND cons.constraint_name = cols.constraint_name AND cons.table_name = '{table.upper()}'")
            pk = [row[0] for row in cur.fetchall()]
            # FK
            cur.execute(f"SELECT a.column_name, c_pk.table_name, b.column_name FROM user_cons_columns a JOIN user_constraints c ON a.constraint_name = c.constraint_name JOIN user_constraints c_pk ON c.r_constraint_name = c_pk.constraint_name JOIN user_cons_columns b ON b.constraint_name = c_pk.constraint_name WHERE c.constraint_type = 'R' AND a.table_name = '{table.upper()}'")
            fk = cur.fetchall()
            # 코멘트
            cur.execute(f"SELECT comments FROM user_tab_comments WHERE table_name = '{table.upper()}'")
            r = cur.fetchone()
            table_comment = r[0] if r else ''
            return {
                'columns': columns,
                'indexes': indexes,
                'primary_key': pk,
                'foreign_keys': fk,
                'table_comment': table_comment
            }
        elif dbtype == 'cubrid':
            if _is_pyodbc_connection(conn):
                return _get_cubrid_schema_via_odbc(conn, table)
            cur.execute(
                'SELECT attr_name, "domain", is_nullable, def_value '
                'FROM db_attribute WHERE class_name = ? ORDER BY def_order',
                (table,),
            )
            raw_columns = cur.fetchall()
            columns = [
                (
                    row[0],
                    str(row[1]) if row[1] is not None else '',
                    '',
                    'NO' if row[2] == 'NO' else 'YES',
                    '',
                    row[3] if row[3] is not None else '',
                    '',
                    '',
                    '',
                )
                for row in raw_columns
            ]
            cur.execute(
                "SELECT key_attr_name FROM db_index WHERE class_name = ? AND is_primary_key = 'YES'",
                (table,),
            )
            pk = []
            for row in cur.fetchall():
                pk.extend([col.strip() for col in str(row[0]).split(',') if col.strip()])
            fk = []
            cur.execute(
                'SELECT index_name, key_attr_name, is_unique '
                'FROM db_index WHERE class_name = ? AND is_primary_key = "NO"',
                (table,),
            )
            indexes = [
                (row[0], row[1], 'Y' if row[2] == 'YES' else '')
                for row in cur.fetchall()
            ]
            comment = ''
            return {
                'columns': columns,
                'indexes': indexes,
                'primary_key': pk,
                'foreign_keys': fk,
                'table_comment': comment
            }

def get_table_ddl(conn, dbtype, table):
    with conn.cursor() as cur:
        if dbtype == 'mysql':
            cur.execute(f"SHOW CREATE TABLE `{table}`")
            return cur.fetchone()[1]
        elif dbtype == 'postgresql':
            cur.execute(f"SELECT 'CREATE TABLE ' || tablename || ' (' || string_agg(column_name || ' ' || data_type, ', ') || ');' FROM information_schema.columns WHERE table_name = '{table}' GROUP BY tablename;")
            return cur.fetchone()[0]
        elif dbtype == 'oracle':
            # 오라클은 DDL 추출이 복잡, 간단히 컬럼 정보로 생성
            cur.execute(f"SELECT column_name, data_type FROM user_tab_columns WHERE table_name = '{table.upper()}'")
            cols = cur.fetchall()
            col_defs = [f"{c[0]} {c[1]}" for c in cols]
            return f"CREATE TABLE {table} (\n  " + ",\n  ".join(col_defs) + "\n);"
        elif dbtype == 'cubrid':
            if _is_pyodbc_connection(conn):
                cur.execute(f"SHOW CREATE TABLE {_quote_cubrid_identifier(table)}")
                row = cur.fetchone()
                if row:
                    return row[-1] if len(row) > 1 else row[0]
            cur.execute(f"DESCRIBE {table}")
            desc = cur.fetchall()
            lines = [f"{row[0]} {row[1]} {'NOT NULL' if row[2]=='NO' else ''} DEFAULT {row[4]}" for row in desc]
            return f"CREATE TABLE {table} (\n  " + ",\n  ".join(lines) + "\n);"

def export_schema_to_excel(schema_data, filename):
    df = pd.DataFrame(schema_data)
    df.to_excel(filename, index=False)
