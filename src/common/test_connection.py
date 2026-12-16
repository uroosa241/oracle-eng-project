import oracledb

from src.common.db import get_connection

try:
    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute("""
        SELECT
            USER,
            SYS_CONTEXT('USERENV', 'DB_NAME')
        FROM DUAL
    """)

    result = cursor.fetchone()

    print("\n================================")
    print("ORACLE CONNECTION SUCCESSFUL!")
    print("================================")
    print("User:", result[0])
    print("Database:", result[1])

    cursor.close()
    conn.close()

except oracledb.Error as e:
    print("\nORACLE CONNECTION FAILED!")
    print("Error:", e)
