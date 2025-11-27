import sqlite3
import logging
from datetime import datetime
from typing import Dict, Optional, Any
from collections import namedtuple

log = logging.getLogger('storage')

# Named tuple for clear data retrieval
DataSample = namedtuple('DataSample', ['udm_tag', 'timestamp', 'value'])

DB_FILE = ""

def initialize_database(filepath: str): # FIXED: Renamed from init_db
    """Initializes the SQLite database and creates the table if it doesn't exist."""
    global DB_FILE
    DB_FILE = filepath
    
    conn = None
    try:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        
        # Table to store all time-series data
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS data_samples (
                udm_tag TEXT NOT NULL,
                timestamp DATETIME NOT NULL,
                value REAL,
                PRIMARY KEY (udm_tag, timestamp)
            )
        """)
        conn.commit()
        log.info(f"Database initialized at {DB_FILE}")
    except sqlite3.Error as e:
        log.error(f"Database error during initialization: {e}")
    finally:
        if conn:
            conn.close()

def save_samples(data_batch: Dict[str, Any]): # FIXED: Renamed from save_samples_batch
    """Saves a batch of UDM tag data to the database."""
    if not DB_FILE:
        log.warning("Database file not set. Cannot save data.")
        return

    conn = None
    try:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        
        timestamp_utc = datetime.utcnow().isoformat()
        records_to_insert = []
        
        for tag, value in data_batch.items():
            # Only insert if the value is not None (None is used for failed reads)
            if value is not None:
                records_to_insert.append((tag, timestamp_utc, value))
        
        if records_to_insert:
            cursor.executemany("""
                INSERT INTO data_samples (udm_tag, timestamp, value)
                VALUES (?, ?, ?)
            """, records_to_insert)
            conn.commit()
            log.debug(f"Saved {len(records_to_insert)} records to DB.")
            
    except sqlite3.Error as e:
        log.error(f"Database error during batch save: {e}")
    finally:
        if conn:
            conn.close()

def get_last_sample(udm_tag: str) -> Optional[DataSample]: # Name confirmed to match API call
    """Retrieves the most recent entry for a given UDM tag for the API."""
    if not DB_FILE:
        return None
        
    conn = None
    try:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT udm_tag, timestamp, value 
            FROM data_samples 
            WHERE udm_tag = ?
            ORDER BY timestamp DESC
            LIMIT 1
        """, (udm_tag,))
        
        row = cursor.fetchone()
        
        if row:
            # Convert timestamp string to datetime object for consistency
            dt = datetime.fromisoformat(row[1].replace(' ', 'T'))
            return DataSample(row[0], dt, row[2])
        return None
        
    except sqlite3.Error as e:
        log.error(f"Database error during last sample retrieval: {e}")
        return None
    finally:
        if conn:
            conn.close()