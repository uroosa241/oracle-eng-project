import os
import oracledb
from dotenv import load_dotenv

load_dotenv()

def get_connection():
    wallet_dir = os.getenv("ORACLE_WALLET_DIR")

    connection = oracledb.connect(
        user=os.getenv("ORACLE_USER"),
        password=os.getenv("ORACLE_PASSWORD"),
        dsn=os.getenv("ORACLE_DSN"),
        config_dir=wallet_dir,
        wallet_location=wallet_dir
    )

    return connection