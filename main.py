import logging
import logging.config
import yaml
import time
import threading
from typing import Dict, Any, List
import json

from fastapi import FastAPI, HTTPException
import uvicorn
import paho.mqtt.client as mqtt

# Local modules
import modbus_client
import storage

# --- Global Variables ---
CONFIG: Dict[str, Any] = {}
MODBUS_CLIENTS: Dict[str, modbus_client.ModbusGateway] = {}
MQTT_CLIENT: mqtt.Client = None
MQTT_CONNECTED = False

# FastAPI application instance
app = FastAPI(title="Edge Gateway UDM API", version="1.0.0")

# --- Logging Setup ---
def setup_logging(level="INFO"):
    """Sets up Python's logging based on configuration."""
    logging_config = {
        'version': 1,
        'disable_existing_loggers': False,
        'formatters': {
            'standard': {
                'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
                'datefmt': '%Y-%m-%d %H:%M:%S'
            },
        },
        'handlers': {
            'console': {
                'level': level,
                'class': 'logging.StreamHandler',
                'formatter': 'standard',
            },
        },
        'loggers': {
            '': {  # root logger
                'handlers': ['console'],
                'level': level,
                'propagate': True
            },
            'storage': {
                'level': level,
                'propagate': False,
                'handlers': ['console']
            },
            'modbus_client': {
                'level': level,
                'propagate': False,
                'handlers': ['console']
            }
        }
    }
    logging.config.dictConfig(logging_config)
    global log
    log = logging.getLogger('main')

# --- Configuration Loading ---
def load_config(filepath="config.yaml") -> Dict[str, Any]:
    """Loads application configuration from a YAML file."""
    try:
        with open(filepath, 'r') as f:
            config = yaml.safe_load(f)
            return config
    except FileNotFoundError:
        log.error(f"Configuration file not found: {filepath}")
    except yaml.YAMLError as e:
        log.error(f"Error parsing YAML file: {e}")
    return {}

# --- Modbus Client Setup ---
def init_modbus_clients(config: Dict[str, Any]):
    """Initializes ModbusGateway objects for all defined devices."""
    global MODBUS_CLIENTS
    
    for device_name, device_config in config.get('devices', {}).items():
        if not device_config.get('enabled', False):
            continue

        mapper_file = device_config.get('mapper')
        if not mapper_file:
            log.warning(f"Device {device_name} is missing a mapper file path.")
            continue
            
        try:
            with open(mapper_file, 'r') as f:
                data = json.load(f)
                # FIXED: Check if the loaded data is a list (JSON array) and take the first element (dictionary).
                if isinstance(data, list):
                    mapping_data = data[0]
                else:
                    mapping_data = data # Otherwise, use the dictionary directly

            # Override simulation mode in mapping with global setting
            mapping_data['simulation_mode'] = config.get('simulation_mode', False)

            gateway = modbus_client.ModbusGateway(device_config, mapping_data)
            MODBUS_CLIENTS[device_name] = gateway
            log.info(f"Initialized client for device: {device_name}")
            
        except FileNotFoundError:
            log.error(f"Mapper file not found for {device_name}: {mapper_file}")
        except Exception as e:
            # This will now catch the original 'list indices must be integers or slices, not str' error, 
            # but only if the fix above didn't resolve the JSON structure issue.
            log.error(f"Error initializing client for {device_name}: {e}")

# --- MQTT Setup ---
def on_connect(client, userdata, flags, rc):
    """Callback function when MQTT client connects."""
    global MQTT_CONNECTED
    if rc == 0:
        MQTT_CONNECTED = True
        log.info("MQTT Client connected successfully.")
    else:
        MQTT_CONNECTED = False
        log.error(f"MQTT connection failed with code {rc}")

def init_mqtt_client(config: Dict[str, Any]):
    """Initializes the MQTT client."""
    global MQTT_CLIENT
    mqtt_config = config.get('mqtt', {})
    
    MQTT_CLIENT = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=mqtt_config.get('client_id'))
    MQTT_CLIENT.on_connect = on_connect

    username = mqtt_config.get('username')
    password = mqtt_config.get('password')
    if username and password:
        MQTT_CLIENT.username_pw_set(username, password)

    try:
        MQTT_CLIENT.connect(
            mqtt_config.get('broker_address', 'localhost'),
            mqtt_config.get('broker_port', 1883),
            keepalive=60
        )
        MQTT_CLIENT.loop_start() # Start a background thread for network traffic
    except Exception as e:
        log.error(f"Failed to connect to MQTT broker: {e}")

def publish_data(topic_suffix: str, value: Any):
    """Publishes a single UDM tag and value."""
    if not MQTT_CONNECTED:
        log.warning("MQTT disconnected, skipping publishing.")
        return

    base_topic = CONFIG['mqtt']['base_topic']
    full_topic = f"{base_topic}/{topic_suffix}"
    
    try:
        result = MQTT_CLIENT.publish(
            full_topic, 
            payload=str(value),
            qos=1, 
            retain=CONFIG['mqtt']['retain_messages']
        )
        # log.debug(f"Published {value} to {full_topic} (RC: {result.rc})")
    except Exception as e:
        log.error(f"Error publishing to MQTT: {e}")

# --- Polling Loop ---
def main_polling_loop():
    """The main thread that polls devices, processes data, and saves/publishes."""
    log.info("Starting main polling loop...")
    
    poll_interval = CONFIG['app']['poll_interval']
    
    while True:
        start_time = time.time()
        all_polled_data = {}

        # 1. Poll all active clients
        for device_name, client in MODBUS_CLIENTS.items():
            if client.is_connected or client.simulation_mode:
                data = client.poll()
                # Prefix tags with device name to ensure unique UDM tags (Optional, but good practice)
                prefixed_data = {f"{device_name}_{tag}": value for tag, value in data.items()}
                all_polled_data.update(prefixed_data)
        
        # 2. Save data to database
        if all_polled_data:
            storage.save_samples(all_polled_data) # Function call matches storage.py

        # 3. Publish data to MQTT
        for tag, value in all_polled_data.items():
            if value is not None:
                publish_data(tag, value)

        log.info(f"Finished polling all devices. Total {len(all_polled_data)} UDM tags gathered.")

        # Sleep for the remainder of the poll interval
        elapsed_time = time.time() - start_time
        sleep_time = max(0, poll_interval - elapsed_time)
        time.sleep(sleep_time)

# --- FastAPI Routes ---
@app.get("/status")
async def get_status():
    """Returns the current operational status of the gateway and devices."""
    device_status = {name: client.is_connected or client.simulation_mode for name, client in MODBUS_CLIENTS.items()}
    return {
        "status": "Online",
        "app_version": app.version,
        "polling_interval_sec": CONFIG['app']['poll_interval'],
        "mqtt_connected": MQTT_CONNECTED,
        "device_status": device_status
    }

@app.get("/last/{tag}")
async def get_last_value(tag: str):
    """Retrieves the last recorded value for a specific UDM tag."""
    sample = storage.get_last_sample(tag) # Name confirmed to match storage.py
    if not sample:
        raise HTTPException(status_code=404, detail=f"Tag '{tag}' not found or no data recorded.")
    
    return {
        "udm_tag": sample.udm_tag,
        "timestamp": sample.timestamp.isoformat(),
        "value": sample.value
    }

# --- Main Execution ---
if __name__ == "__main__":
    
    # 1. Load Configuration and Setup Logging
    CONFIG = load_config()
    if not CONFIG:
        print("FATAL: Could not load configuration or setup logging: Check config.yaml")
        exit(1)
        
    setup_logging(CONFIG['app']['log_level'])

    try:
        # 2. Initialize Dependencies
        storage.initialize_database(CONFIG['database']['filepath']) # Function call matches storage.py
        init_mqtt_client(CONFIG)
        init_modbus_clients(CONFIG)

    except Exception as e:
        log.error(f"FATAL: Failed to initialize dependencies (DB/MQTT). Check settings: {e}")
        exit(1)

    # 3. Start Polling Thread
    polling_thread = threading.Thread(target=main_polling_loop, name="PollingLoop")
    polling_thread.daemon = True # Allows thread to exit when main program exits
    polling_thread.start()
    log.info("Modbus Polling Thread started in background.")

    # 4. Start FastAPI Server
    log.info(f"Starting FastAPI server on {CONFIG['api']['host']}:{CONFIG['api']['port']}")
    try:
        uvicorn.run(
            app, 
            host=CONFIG['api']['host'], 
            port=CONFIG['api']['port'], 
            log_level=CONFIG['app']['log_level'].lower()
        )
    except KeyboardInterrupt:
        log.info("Server manually stopped.")
    finally:
        log.info("Gateway shutdown complete.")
        # Perform cleanup if necessary