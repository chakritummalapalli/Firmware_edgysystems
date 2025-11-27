import logging
from typing import Dict, Any, List, Optional
from pymodbus.payload import BinaryPayloadDecoder
from pymodbus.constants import Endian
from pymodbus.utilities import computeCRC  # Added for completeness, although not strictly needed for this error

log = logging.getLogger('mapper')

# NOTE: These are common settings for Solis. Adjust WORD_ORDER/BYTE_ORDER 
# if your device documentation specifies Little Endian.
WORD_ORDER = Endian.Big 
BYTE_ORDER = Endian.Big 

def _decode_payload(raw_registers: List[int], map_entry: Dict[str, Any]) -> Optional[float]:
    """
    Decodes a list of raw register values into a single, scaled numeric value.
    """
    data_type = map_entry['datatype']
    scale = map_entry.get('scale', 1)
    
    decoder = BinaryPayloadDecoder.fromRegisters(
        raw_registers, 
        wordorder=WORD_ORDER, 
        byteorder=BYTE_ORDER
    )
    
    value = None
    try:
        if data_type == 'int16':
            value = decoder.decode_16bit_int()
        elif data_type == 'uint16':
            value = decoder.decode_16bit_uint()
        elif data_type == 'int32':
            value = decoder.decode_32bit_int()
        elif data_type == 'uint32':
            value = decoder.decode_32bit_uint()
        elif data_type == 'float32':
            value = decoder.decode_float()
        else:
            log.warning(f"Unsupported datatype '{data_type}' for register {map_entry['register']}")
            return None

        # Apply scaling and return
        return value * scale

    except Exception as e:
        log.error(f"Failed to decode register {map_entry['register']} ({map_entry['udm_tag']}): {e}")
        return None

def process_raw_data(raw_data_map: Dict[int, Optional[List[int]]], mapping_list: List[Dict[str, Any]]) -> Dict[str, Optional[float]]:
    """
    Translates raw register data into a dictionary of UDM tags and final values.
    
    :param raw_data_map: Dictionary from Modbus client: {register: [raw_values] or None}
    :param mapping_list: List of mapping dictionaries (from JSON file)
    :return: Dictionary of {udm_tag: final_value or None}
    """
    final_udm_data = {}
    
    for entry in mapping_list:
        reg = entry['register']
        udm_tag = entry['udm_tag']
        
        raw_registers = raw_data_map.get(reg)
        
        # --- BLANK VALUE / FAULT TOLERANCE LOGIC ---
        if raw_registers is None:
            # If the Modbus client returned None (read failed), assign None as the final value.
            final_udm_data[udm_tag] = None
            log.debug(f"Assigned 'None' to {udm_tag} due to failed register read.")
            continue
        # -------------------------------------------
        
        try:
            # Validate register count
            if len(raw_registers) != entry['count']:
                log.warning(f"Register {reg}: Expected {entry['count']} registers, got {len(raw_registers)}. Assigning None.")
                final_udm_data[udm_tag] = None
                continue
                
            # Decode and scale the value
            value = _decode_payload(raw_registers, entry)
            
            final_udm_data[udm_tag] = value
            
        except Exception as e:
            log.error(f"Error processing {udm_tag}: {e}", exc_info=True)
            final_udm_data[udm_tag] = None 
            
    return final_udm_data