import paho.mqtt.client as mqtt
import logging
import json
import time
from typing import Dict, Any

log = logging.getLogger('mqtt_client')

class MQTTClient:
    """Manages connection and publishing for the MQTT broker."""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.client = mqtt.Client(
            client_id=config['client_id'], 
            clean_session=True,
            userdata=None, 
            protocol=mqtt.MQTTv311
        )
        self.client.username_pw_set(config['username'], config['password'])
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self._connected = False

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            log.info("MQTT Broker connection successful.")
            self._connected = True
        else:
            log.error(f"MQTT Broker connection failed. Return code: {rc}")
            self._connected = False

    def _on_disconnect(self, client, userdata, rc):
        self._connected = False
        if rc != 0:
            log.warning("MQTT Broker disconnected unexpectedly. Attempting reconnect.")

    def connect(self):
        """Starts the MQTT loop in a non-blocking thread and attempts connection."""
        try:
            # Non-blocking connection attempt
            self.client.connect_async(
                self.config['broker_address'], 
                self.config['broker_port'], 
                keepalive=60
            )
            # Start the background network loop
            self.client.loop_start() 
            log.info(f"MQTT client loop started for {self.config['broker_address']}")
            
            # Wait briefly for connection success (optional, but good for feedback)
            time.sleep(1) 
            
        except Exception as e:
            log.error(f"Failed to initiate MQTT connection: {e}")

    def stop(self):
        """Stops the MQTT network loop."""
        self.client.loop_stop()
        log.info("MQTT client loop stopped.")

    @property
    def is_connected(self):
        """Returns the current connection status."""
        return self._connected

    def publish_batch(self, data_batch: Dict[str, Any]):
        """Publishes a batch of data, one message per UDM tag."""
        if not self.is_connected:
            log.warning("Cannot publish: MQTT client is disconnected.")
            return

        base_topic = self.config['base_topic']
        retain = self.config.get('retain_messages', False)
        
        for tag, value in data_batch.items():
            # Only publish if the value is not None (None is used for failed reads/mapping)
            if value is not None:
                topic = f"{base_topic}/{tag}"
                # Convert value to string for MQTT payload
                payload = str(value) 
                
                self.client.publish(topic, payload, qos=1, retain=retain)
                log.debug(f"Published: {topic} -> {payload}")
            else:
                log.debug(f"Skipping publish for tag '{tag}' because value is None.")