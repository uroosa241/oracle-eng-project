import logging
import uuid

from src.common.db import oracle_connection

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)

EXPECTED_CHECKS = 6


def run_quality_checks():
    run_id = uuid.uuid4().hex.upper()

    print("\n========== ORACLE DATA QUALITY ==========")
    print("RUN ID:", run_id)

    with oracle_connection() as connection:
        try:
            with connection.cursor() as cursor:
                logger.info("Executing Oracle data-quality package.")

                cursor.callproc(
                    "PKG_ECONOMIC_DATA_QUALITY.RUN_CHECKS",
                    [run_id],
                )

            connection.commit()

            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT
                        CHECK_NAME,
                        CHECK_STATUS,
                        FAILED_ROWS,
                        DETAILS
                    FROM DQ_RESULTS
                    WHERE RUN_ID = :run_id
                    ORDER BY CHECK_NAME
                    """,
                    {"run_id": run_id},
                )

                results = cursor.fetchall()

            print("\nDATA QUALITY RESULTS")

            for name, status, failed_rows, details in results:
                failed_rows = int(failed_rows or 0)

                print(f"{name}: {status} | Failed rows: {failed_rows} | {details}")

            total_checks = len(results)

            passed_checks = sum(1 for row in results if row[1] == "PASS")

            failed_rows_total = sum(int(row[2] or 0) for row in results)

            if total_checks != EXPECTED_CHECKS:
                raise RuntimeError(
                    f"Expected {EXPECTED_CHECKS} checks, but received {total_checks}."
                )

            if passed_checks != EXPECTED_CHECKS:
                raise RuntimeError(
                    f"Only {passed_checks} of {EXPECTED_CHECKS} checks passed."
                )

            if failed_rows_total != 0:
                raise RuntimeError(
                    f"Data quality found {failed_rows_total} failed rows."
                )

            print("\nALL SIX DATA QUALITY CHECKS PASSED.")
            print("RUN ID:", run_id)

        except Exception:
            connection.rollback()
            logger.exception("Data quality execution failed.")
            raise


if __name__ == "__main__":
    run_quality_checks()
