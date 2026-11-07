import sqlite3
import os

DB_PATH = os.path.join(os.path.dirname(__file__), "SwiftShadow-Server.db")
SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "SwiftShadow-Server.db")


def get_connection():
    """
    Opens a connection to the SQLite database.
    row_factory is set so rows can be accessed like dictionaries (row["peer_id"]).
    """
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    """
    Creates the tables if they don't exist yet, using schema.sql.
    Only needed for local testing - in the real system the tables
    already exist.
    """
    conn = get_connection()
    with open(SCHEMA_PATH, "r") as f:
        conn.executescript(f.read())
    conn.commit()
    conn.close()


# Peers

def add_peer(peer_ip, peer_port, peer_bandwidth):
    """
    Inserts a new peer and returns its new peer_id.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO Peers (peer_ip, peer_port, peer_bandwidth) VALUES (?, ?, ?)",
        (peer_ip, peer_port, peer_bandwidth)
    )
    conn.commit()
    new_id = cursor.lastrowid
    conn.close()
    return new_id


def get_peer_by_id(peer_id):
    """
    Returns a single peer's row (as a dict) or None if it doesn't exist.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM Peers WHERE peer_id = ?", (peer_id,))
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None


def get_all_peers():
    """
    Returns a list of all peers (as dicts).
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM Peers")
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]


def update_peer_bandwidth(peer_id, new_bandwidth):
    """
    Updates a peer's bandwidth (after a re-measurement).
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE Peers SET peer_bandwidth = ? WHERE peer_id = ?",
        (new_bandwidth, peer_id)
    )
    conn.commit()
    conn.close()


# Files

def add_file(file_name, file_size, file_hash):
    """
    Inserts a new file record and returns its new file_id.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO Files (file_name, file_size, file_hash) VALUES (?, ?, ?)",
        (file_name, file_size, file_hash)
    )
    conn.commit()
    new_id = cursor.lastrowid
    conn.close()
    return new_id


def get_file_by_name(file_name):
    """
    Returns a file's row (as a dict) by name, or None if it doesn't exist.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM Files WHERE file_name = ?", (file_name,))
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None

def get_file_by_hash(file_hash):
    """
    Returns a file's row (as a dict) by hash, or None if it doesn't exist.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM Files WHERE file_hash = ?", (file_hash,))
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None


def get_all_files():
    """
    Returns a list of all files (as dicts).
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM Files")
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]


# PeerFiles (many-to-many: which peer holds which file)

def link_peer_to_file(peer_id, file_id):
    """
    Records that a given peer holds a given file.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO PeerFiles (peer_id, file_id) VALUES (?, ?)",
        (peer_id, file_id)
    )
    conn.commit()
    conn.close()


def get_peers_holding_file(file_id):
    """
    Returns all peers (as dicts) that currently hold the given file.
    Joins PeerFiles -> Peers so each result has the full peer info
    (ip, port, bandwidth), not just the peer_id.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        SELECT Peers.*
        FROM Peers
        JOIN PeerFiles ON Peers.peer_id = PeerFiles.peer_id
        WHERE PeerFiles.file_id = ?
    """, (file_id,))
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]


def get_files_held_by_peer(peer_id):
    """
    Returns all files (as dicts) held by the given peer.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        SELECT Files.*
        FROM Files
        JOIN PeerFiles ON Files.file_id = PeerFiles.file_id
        WHERE PeerFiles.peer_id = ?
    """, (peer_id,))
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]


# MiddlemenServers

def add_middleman(ip, port, status="available"):
    """
    Inserts a new middleman server record and returns its new middleman_id.
    status must be 'available' or 'unavailable'.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO MiddlemenServers (ip, port, status) VALUES (?, ?, ?)",
        (ip, port, status)
    )
    conn.commit()
    new_id = cursor.lastrowid
    conn.close()
    return new_id


def get_available_middlemen():
    """
    Returns all middlemen currently marked as 'available' (as dicts).
    Used by the DA when choosing a 3-hop middlemen route.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM MiddlemenServers WHERE status = 'available'")
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]


def update_middleman_status(middleman_id, new_status):
    """
    Updates a middleman's status to 'available' or 'unavailable'.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE MiddlemenServers SET status = ? WHERE middleman_id = ?",
        (new_status, middleman_id)
    )
    conn.commit()
    conn.close()


# BandwidthReports

def add_bandwidth_report(reporter_peer_id, reported_peer_id, measured_bandwidth):
    """
    Records that reporter_peer_id measured reported_peer_id's bandwidth
    as measured_bandwidth. Used for the trust-by-majority bandwidth
    verification mechanism.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO BandwidthReports (reporter_peer_id, reported_peer_id, measured_bandwidth) "
        "VALUES (?, ?, ?)",
        (reporter_peer_id, reported_peer_id, measured_bandwidth)
    )
    conn.commit()
    conn.close()


def get_reports_for_peer(reported_peer_id):
    """
    Returns all bandwidth reports (as dicts) that other peers made about
    the given peer.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        "SELECT * FROM BandwidthReports WHERE reported_peer_id = ?",
        (reported_peer_id,)
    )
    rows = cursor.fetchall()
    conn.close()
    return [dict(row) for row in rows]
