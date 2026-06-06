import duckdb
from pathlib import Path


def generate_tpch():

    path = Path(__file__).resolve().parent.parent / "data" / "tpch"

    Path(f"{path}").mkdir(parents=True, exist_ok=True)
    # create in-memory db, no path specified, so nothing stored to disk
    db = duckdb.connect()

    db.execute(
        f""" 
        INSTALL tpch;
        LOAD tpch;
        CALL dbgen(sf=1);
        COPY lineitem to '{path}/lineitem.csv' (HEADER, DELIMITER '|')
        """
    )
    print(f"successfully downloaded lineitem.csv")


if __name__ == "__main__":
    generate_tpch()
