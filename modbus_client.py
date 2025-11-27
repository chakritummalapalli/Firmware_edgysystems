import logging
import time
from typing import Dict, Any, Optional
from threading import Lock

# FIXED IMPORTS for pymodbus 2.5.3:
from pymodbus.client.sync import ModbusTcpClient, ModbusSerialClient 
from pymodbus.constants import Endian
from pymodbus.payload import BinaryPayloadDecoder

log = logging.getLogger('modbus_client')

class ModbusGateway:
    """Manages Modbus connections, polling, and data retrieval for a single device."""

    def __init__(self, device_config: Dict[str, Any], mapping_data: Dict[str, Any]):
        self.config = device_config
        self.mapping = mapping_data
        self.simulation_mode = mapping_data.get('simulation_mode', False)
        self.device_id = device_config['modbus']['slave_id']
        self.client = None
        self.is_connected = False
        self.lock = Lock()
        self._connect()

    def _connect(self):
        """Initializes and connects the appropriate Modbus client."""
        modbus_type = self.config['modbus']['type']
        host = self.config['modbus'].get('host')
        port = self.config['modbus'].get('port')
        
        if self.simulation_mode:
            log.info(f"Running in SIMULATION mode. Generating fake data.")
            self.is_connected = True
            return

        try:
            if modbus_type == 'tcp':
                self.client = ModbusTcpClient(host, port=port)
            elif modbus_type == 'rtu':
                # Example for Serial RTU setup (modify as needed)
                port_name = self.config['modbus'].get('port_name', '/dev/ttyUSB0')
                self.client = ModbusSerialClient(
                    port=port_name,
                    baudrate=9600,
                    bytesize=8,
                    parity='N',
                    stopbits=1,
                    timeout=1
                )
            
            with self.lock:
                if self.client.connect():
                    self.is_connected = True
                    log.info(f"Connected to {modbus_type.upper()} device at {host or port_name}")
                else:
                    self.is_connected = False
                    log.error(f"Failed to connect to {modbus_type.upper()} device at {host or port_name}")
        except Exception as e:
            self.is_connected = False
            log.error(f"Connection error for {modbus_type.upper()}: {e}")

    def poll(self) -> Dict[str, Optional[float]]:
        """
        Polls the device for all defined register blocks.
        Returns a dictionary of UDM tags and their calculated values.
        """
        if not self.is_connected and not self.simulation_mode:
            log.warning("Client is disconnected. Attempting to reconnect...")
            self._connect()
            if not self.is_connected:
                return {} # Cannot poll if disconnected

        if self.simulation_mode:
            return self._generate_simulation_data()

        all_polled_data = {}
        
        # Iterate through register blocks defined in the mapping
        for block_name, block_config in self.mapping.get('register_blocks', {}).items():
            
            # Use lock to ensure thread-safe Modbus communication
            with self.lock:
                try:
                    # Determine Modbus function code (e.g., read_holding_registers)
                    read_function = self.client.read_holding_registers
                    if block_config['function_code'] == 3: # Holding Registers
                        read_function = self.client.read_holding_registers
                    elif block_config['function_code'] == 4: # Input Registers
                        read_function = self.client.read_input_registers
                    
                    # Read the block of registers
                    response = read_function(
                        address=block_config['start_address'],
                        count=block_config['register_count'],
                        unit=self.device_id
                    )

                    if response.isError():
                        log.error(f"Modbus error reading block {block_name}: {response}")
                        continue

                    # Process the data using the mapper
                    block_data = self._process_registers(
                        response.registers, 
                        block_config.get('word_order', 'BIG'), 
                        block_config.get('byte_order', 'BIG'),
                        block_config.get('tags', {})
                    )
                    all_polled_data.update(block_data)

                except Exception as e:
                    log.error(f"Error polling Modbus block {block_name}: {e}")
        
        return all_polled_data

    def _process_registers(self, registers, word_order_str, byte_order_str, tags_config) -> Dict[str, float]:
        """Decodes raw registers based on mapping and returns UDM tags."""
        
        # Determine Endianness based on configuration strings
        WORD_ORDER = Endian.Big if word_order_str.upper() == 'BIG' else Endian.Little
        BYTE_ORDER = Endian.Big if byte_order_str.upper() == 'BIG' else Endian.Little
        
        # Initialize decoder with raw registers and byte/word order
        decoder = BinaryPayloadDecoder.fromRegisters(
            registers,
            byteorder=BYTE_ORDER,
            wordorder=WORD_ORDER
        )

        results = {}
        for tag_name, tag_config in tags_config.items():
            
            start_offset = tag_config['offset']
            data_type = tag_config['data_type'].lower()
            scale_factor = tag_config.get('scale_factor', 1)
            
            try:
                # Use register offset (2 bytes per register) to set decoder position
                decoder.skip_bytes(start_offset * 2 - decoder.byte_count)
                
                # Decode based on type
                if data_type == 'int16':
                    value = decoder.decode_16bit_int()
                elif data_type == 'uint16':
                    value = decoder.decode_16bit_uint()
                elif data_type == 'int32':
                    value = decoder.decode_32bit_int()
                elif data_type == 'uint32':
                    value = decoder.decode_32bit_uint()
                elif data_type == 'float32':
                    value = decoder.decode_32bit_float()
                # Add more types as needed (e.g., 64-bit, string)
                else:
                    log.warning(f"Unknown data type {data_type} for tag {tag_name}")
                    continue

                # Apply scaling and save to results
                results[tag_name] = round(value * scale_factor, 2)
                
            except Exception as e:
                log.error(f"Error decoding tag {tag_name}: {e}")
                results[tag_name] = None # Use None for failed reads

        return results

    def _generate_simulation_data(self) -> Dict[str, float]:
        """Generates random but realistic-looking data for all UDM tags."""
        import random
        sim_data = {}
        
        # --- FIX APPLIED HERE ---
        # The inner loop must iterate over the tag names, not the tag configuration objects
        for block_name, block_config in self.mapping.get('register_blocks', {}).items():
            for tag_name in block_config.get('tags', {}).keys(): # Correctly iterate over keys/names
                # Generate random float within a reasonable range for simulation
                sim_data[tag_name] = round(random.uniform(10.0, 500.0), 2)
        # ------------------------
                
        return sim_data

    def close(self):
        """Closes the Modbus connection."""
        if self.client and not self.simulation_mode:
            with self.lock:
                self.client.close()
                log.info("Modbus client connection closed.")