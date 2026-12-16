import oracledb

from src.common.db import get_connection


def main() -> None:
    conn = None
    cursor = None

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

    except oracledb.Error as error:
        print("\nORACLE CONNECTION FAILED!")
        print("Error:", error)

    finally:
        if cursor is not None:
            cursor.close()

        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
