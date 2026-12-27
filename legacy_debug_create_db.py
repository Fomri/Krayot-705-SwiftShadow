"""
Creates a fresh SwiftShadow-Server.db with the tables from the project document.
Run once:  python create_db.py
Use --reset to delete an existing DB first.
"""
import os
import sqlite3
import sys

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "SwiftShadow-Server.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS Peers (
    peer_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_ip   TEXT NOT NULL,
    peer_port INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS Files (
    file_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    file_name TEXT NOT NULL,
    file_size INTEGER NOT NULL,
    file_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS PeerFiles (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_id INTEGER NOT NULL REFERENCES Peers(peer_id) ON DELETE CASCADE ON UPDATE CASCADE,
    file_id INTEGER NOT NULL REFERENCES Files(file_id) ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE TABLE IF NOT EXISTS MiddlemenServers (
    middleman_id INTEGER PRIMARY KEY AUTOINCREMENT,
    ip           TEXT NOT NULL,
    port         INTEGER NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('available', 'unavailable'))
);
"""


def create_db(reset=False):
    if reset and os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    conn = sqlite3.connect(DB_PATH)
    conn.executescript(SCHEMA)
    conn.commit()
    conn.close()
    print("Database ready:", DB_PATH)


if __name__ == "__main__":
    create_db(reset="--reset" in sys.argv)