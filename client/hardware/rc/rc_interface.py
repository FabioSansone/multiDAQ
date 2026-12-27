from client.utils.logger import get_logger
from client.utils.channels import channels_definition
import mmap
from typing import Optional
import time


RC_WRITE_SETTLE_TIME_S = 0.5

MAX_REGISTER_VALUE = 0xFFFFFFFF  # 32 bit senza segno

ACQ_CONFIG_REGISTERS = {16, 18, 19, 31, 39}

ACQ_REGISTER_WRITE_ORDER = [16, 18, 31, 39, 19]

TRIGGER_REG15_ALLOWED_MASK = (
    (1 << 1) | (1 << 4) | (1 << 7) | (1 << 8)
    | (0x7F << 9)  # bit 15..9: finestra di coincidenza dell'auto-trigger (COINC_WINDOW_REG15_MASK)
)  # deve combaciare con TRIGGER_REG15_MASK | COINC_WINDOW_REG15_MASK lato server (acquisition_service.py)

RC_REG15_TRIGGERED_RATE_ENABLE_BIT = 1 << 1

RC_REG31_MODE_BIT = 1 << 7      # 1 = exact combination
RC_REG31_ATLEAST_BIT = 1 << 8   # 1 = at least the selected channels; both 0 = majority
RC_REG31_CHANNEL_MASK = 0x7F    # bits 0-6, one-hot

RC_HARDWARE_SNAPSHOT = [0, 1, 10, 15, 16, 18, 19, 31, 39]



class RC:

    def __init__(self):
        self.logger = get_logger('run_control')
        self.max_regs = 50
        self.num_channels = 7

        try:
            self.fid = open('/dev/uio0', 'r+b', 0)
        except:
            self.logger.error("E: UIO device /dev/uio0 not found")
            
        try:
            self.regs = mmap.mmap(self.fid.fileno(), 0x10000)
        except Exception as e:
            self.logger.error(f"E: Failed to map memory: {e}")
            self.fid.close()
        
    def auto_int(self, x) -> int:
        if isinstance(x, int): 
            return x
        return int(x, 0)
    
    def checkRegBoundary(self, addr) -> bool:
      if (addr < 0 or addr > self.max_regs):
        self.logger.warning(f"Register {addr} is out of boundary: [0, {self.max_regs}]")
        return False
      return True
    
    def checkChannelsBoundary(self, channel) -> bool:
        if (channel < 0 or channel >= self.num_channels):
            self.logger.warning(f"Channel {channel} is out of boundary: [0, {self.num_channels}]")
            return False
        return True

    def read(self, addr) -> Optional[int]:
        if (self.checkRegBoundary(self.auto_int(addr))):
            try:
                value = int.from_bytes(self.regs[self.auto_int(addr)*4:(self.auto_int(addr)*4)+4], byteorder='little')
                return value
            except Exception as e:
                self.logger.error(f"Problem occured in reading the register {addr}: {e}")
                return None
        else:
            return None    
    
    def write(self, addr, value) -> bool:
        if (self.checkRegBoundary(self.auto_int(addr))):
            try:
                self.regs[addr*4:(addr*4)+4] = int.to_bytes(value, 4, byteorder='little')
                time.sleep(RC_WRITE_SETTLE_TIME_S)
                return True
            except Exception as e:
                self.logger.error(f"Problem occured in writing {value} in register {addr}: {e}")
                return False

        else:
            return False
        

    def read_register(self, address: int) -> dict:
        value = self.read(address)

        if value is None:
            return {
                "success": False,
                "address": address,
                "value": None,
                "message": f"Failed to read register {address}",
            }

        return {
            "success": True,
            "address": address,
            "value": value,
            "message": f"Register {address} read successfully",
        }
    
    def read_acq_registers(self, addresses: list | None) -> dict:
        result = {}
        if not addresses:
            addresses = RC_HARDWARE_SNAPSHOT
        for address in addresses:
            value = self.read(address)
            if address not in result:
                if value is not None:
                    result[address] = value
                else:
                    result[address] = None
    

        return {
            "success": True,
            "addresses": addresses,
            "value": result,
            "message": f"Register {addresses} read successfully",
        }


    def set_acq_registers(self, rc_acq_dit: dict) -> dict:


        if not isinstance(rc_acq_dit, dict):
            self.logger.error(
                f"Invalid RC acquisition configuration type: {type(rc_acq_dit).__name__}"
            )
            return {
                "success": False,
                "successful_registers": [],
                "failed_registers": [],
                "register_results": {},
                "message": "RC acquisition configuration must be a dictionary",
            }

        raw_registers = rc_acq_dit.get("registers", {})
        reg15_config = rc_acq_dit.get("reg15")

        if not isinstance(raw_registers, dict):
            self.logger.error(f"Invalid 'registers' acquisition configuration: {raw_registers!r}")
            return {
                "success": False,
                "successful_registers": [],
                "failed_registers": [],
                "register_results": {},
                "message": "'registers' must be a dictionary",
            }

        if reg15_config is not None and not isinstance(reg15_config, dict):
            self.logger.error(f"Invalid register 15 acquisition configuration: {reg15_config!r}")
            return {
                "success": False,
                "successful_registers": [],
                "failed_registers": [15],
                "register_results": {
                    15: {"success": False, "message": "Register 15 configuration must be a dictionary"}
                },
                "message": "Invalid register 15 configuration",
            }

        successful_registers = []
        failed_registers = []
        register_results = {}


        normalized_registers = {}

        for raw_address, value in raw_registers.items():
            try:
                address = self.auto_int(raw_address)
            except (TypeError, ValueError):
                self.logger.error(f"Invalid RC acquisition register address: {raw_address!r}")
                failed_registers.append(raw_address)
                register_results[raw_address] = {
                    "success": False,
                    "address": raw_address,
                    "requested_value": value,
                    "message": "Invalid register address",
                }
                continue

            if address not in ACQ_CONFIG_REGISTERS:
                self.logger.error(f"RC register {address} is not allowed in acquisition configuration")
                failed_registers.append(address)
                register_results[address] = {
                    "success": False,
                    "address": address,
                    "requested_value": value,
                    "message": f"Register {address} is not an allowed acquisition configuration register",
                }
                continue

            if not isinstance(value, int):
                self.logger.error(f"Invalid value for RC register {address}: {value!r}")
                failed_registers.append(address)
                register_results[address] = {
                    "success": False,
                    "address": address,
                    "requested_value": value,
                    "message": "Register value must be an integer",
                }
                continue

            if value < 0 or value > MAX_REGISTER_VALUE:
                self.logger.error(f"RC register {address} value out of 32-bit range: {value}")
                failed_registers.append(address)
                register_results[address] = {
                    "success": False,
                    "address": address,
                    "requested_value": value,
                    "message": "Register value outside unsigned 32-bit range",
                }
                continue

            normalized_registers[address] = value


        for address in ACQ_REGISTER_WRITE_ORDER:
            if address not in normalized_registers:
                continue

            value = normalized_registers[address]
            write_ok = self.write(address, value)

            # An older firmware does not store bit 8 of register 31: atleast would run as majority.
            if write_ok and address == 31 and self.read(address) != value:
                self.logger.error(f"Register 31 does not keep the value {value}: auto-trigger mode not supported by this firmware")
                write_ok = False

            if write_ok:
                successful_registers.append(address)
                register_results[address] = {
                    "success": True,
                    "address": address,
                    "requested_value": value,
                    "written_value": value,
                    "message": f"Register {address} written successfully",
                }
                self.logger.info(f"RC acquisition register {address} set to {value}")
            else:
                failed_registers.append(address)
                register_results[address] = {
                    "success": False,
                    "address": address,
                    "requested_value": value,
                    "written_value": None,
                    "message": f"Failed to write RC register {address}",
                }
                self.logger.error(f"Failed to set RC acquisition register {address} to {value}")


        if reg15_config is not None:
            mask = reg15_config.get("mask")
            value = reg15_config.get("value")

            reg15_valid = True

            if not isinstance(mask, int):
                self.logger.error(f"Invalid register 15 mask: {mask!r}")
                reg15_valid = False
            elif mask < 0 or mask > MAX_REGISTER_VALUE:
                self.logger.error(f"Register 15 mask outside unsigned 32-bit range: {mask}")
                reg15_valid = False
            elif mask & ~TRIGGER_REG15_ALLOWED_MASK:
                self.logger.error(
                    f"Register 15 mask contains unsupported bits: mask={mask}, "
                    f"allowed_mask={TRIGGER_REG15_ALLOWED_MASK}"
                )
                reg15_valid = False

            if not isinstance(value, int):
                self.logger.error(f"Invalid register 15 trigger value: {value!r}")
                reg15_valid = False
            elif value < 0 or value > MAX_REGISTER_VALUE:
                self.logger.error(f"Register 15 value outside unsigned 32-bit range: {value}")
                reg15_valid = False
            elif isinstance(mask, int) and value & ~mask:
                self.logger.error(
                    f"Register 15 value contains bits outside its mask: value={value}, mask={mask}"
                )
                reg15_valid = False

            if not reg15_valid:
                failed_registers.append(15)
                register_results[15] = {
                    "success": False,
                    "address": 15,
                    "mask": mask,
                    "requested_value": value,
                    "message": "Invalid register 15 trigger configuration",
                }
            else:
                previous_value = self.read(15)

                if previous_value is None:
                    self.logger.error("Failed to read register 15 before trigger configuration")
                    failed_registers.append(15)
                    register_results[15] = {
                        "success": False,
                        "address": 15,
                        "mask": mask,
                        "requested_value": value,
                        "previous_value": None,
                        "written_value": None,
                        "message": "Failed to read register 15 before read-modify-write",
                    }
                else:
                    new_value = (previous_value & (~mask & MAX_REGISTER_VALUE)) | (value & mask)
                    write_ok = self.write(15, new_value)

                    if write_ok:
                        successful_registers.append(15)
                        register_results[15] = {
                            "success": True,
                            "address": 15,
                            "mask": mask,
                            "requested_value": value,
                            "previous_value": previous_value,
                            "written_value": new_value,
                            "message": "Register 15 trigger bits configured successfully",
                        }
                        self.logger.info(
                            f"RC register 15 trigger configuration applied: "
                            f"previous={previous_value}, mask={mask}, trigger_value={value}, new={new_value}"
                        )
                    else:
                        failed_registers.append(15)
                        register_results[15] = {
                            "success": False,
                            "address": 15,
                            "mask": mask,
                            "requested_value": value,
                            "previous_value": previous_value,
                            "written_value": None,
                            "message": "Failed to write register 15 trigger configuration",
                        }
                        self.logger.error(
                            f"Failed to apply RC register 15 trigger configuration: "
                            f"previous={previous_value}, mask={mask}, trigger_value={value}, new_value={new_value}"
                        )

        success = not failed_registers

        return {
            "success": success,
            "successful_registers": successful_registers,
            "failed_registers": failed_registers,
            "register_results": register_results,
            "message": (
                "RC acquisition registers configured successfully"
                if success
                else f"RC acquisition register configuration completed with failures: {failed_registers}"
            ),
        }
        


    def write_register(self, address: int, value: int) -> dict:
        success = self.write(address, value)

        if not success:
            return {
                "success": False,
                "address": address,
                "value": value,
                "message": f"Failed to write register {address}",
            }

        return {
            "success": True,
            "address": address,
            "value": value,
            "message": f"Register {address} written successfully",
        }
    
    def reset_channel(self, channel: int) -> dict:
        """
        Single channel reset
        
        Returns:
            dict: {
                'success': bool,
                'channel': int,
                'message': str,
                'was_on': bool
            }
        """
        if not self.checkChannelsBoundary(channel):
            return {
                'success': False,
                'channel': channel,
                'message': f"Invalid channel {channel}",
                'was_on': False
            }
        
        
        reg0 = self.read(0)
        reg1 = self.read(1)
        
        if reg0 is None or reg1 is None:
            return {
                'success': False,
                'channel': channel,
                'message': "Failed to read status",
                'was_on': False
            }
        
        mask = 1 << (channel)
        is_on = (reg0 & mask) and (reg1 & mask)
        
        if not is_on:
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} is OFF",
                'was_on': False
            }
        
        
        new_reg0 = reg0 & ~ mask
        new_reg1 = reg1 & ~ mask
        
        if self.write(0, new_reg0) and self.write(1, new_reg1):
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} reset",
                'was_on': True
            }
        else:
            return {
                'success': False,
                'channel': channel,
                'message': f"Write failed for channel {channel}",
                'was_on': True
            }

    def reset(self, channels):
        """
        Reset selected channels.
        Only selected channels are reset.
        """
        channel_list = channels_definition(
            channels=channels,
            n_channels=self.num_channels,
        )

        if not channel_list:
            return {
                "success": False,
                "reset_channels": [],
                "failed_channels": [],
                "message": "No valid channels selected",
            }

        mask = 0
        for ch in channel_list:
            if not self.checkChannelsBoundary(ch):
                return {
                    "success": False,
                    "reset_channels": [],
                    "failed_channels": [ch],
                    "message": f"Invalid channel {ch}",
                }

            mask |= 1 << ch

        reg0 = self.read(0)
        reg1 = self.read(1)

        if reg0 is None or reg1 is None:
            return {
                "success": False,
                "reset_channels": [],
                "failed_channels": channel_list,
                "register_mask": mask,
                "message": "Failed to read RC registers 0/1",
            }

        new_reg0 = reg0 & ~mask
        new_reg1 = reg1 & ~mask

        ok0 = self.write(0, new_reg0)
        ok1 = self.write(1, new_reg1)

        if ok0 and ok1:
            return {
                "success": True,
                "reset_channels": channel_list,
                "failed_channels": [],
                "register_mask": mask,
                "message": f"Channels {channel_list} reset",
            }

        return {
            "success": False,
            "reset_channels": [],
            "failed_channels": channel_list,
            "register_mask": mask,
            "message": f"Write failed for channels {channel_list}",
        }
    
    def boot_channel(self, channel) -> dict:
        """
        Start single channel in boot mode
        
        Returns:
            dict: {
                'success': bool,
                'channel': int,
                'message': str,
                'was_boot': bool
            }
        """

        if not self.checkChannelsBoundary(channel):
            return {
                'success': False,
                'channel': channel,
                'message': f"Invalid channel {channel}",
                'was_boot': False
            }
        
        reg0 = self.read(0)
        reg1 = self.read(1)
        reg17 = self.read(17)

        mask = 1 << (channel)
        is_boot = (reg0 & mask) and (reg1 & mask) and (reg17 & mask)

        if is_boot:
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} was already in boot mode",
                'was_boot': True
            }
        
        new_reg0 = reg0 | mask
        new_reg1 = reg1 | mask
        new_reg17 = reg17 | mask
        
        if self.write(17, new_reg17) and self.write(0, new_reg0) and self.write(1, new_reg1) :
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} in boot mode",
                'was_boot': True
            }
        else:
            return {
                'success': False,
                'channel': channel,
                'message': f"Write failed for channel {channel}",
                'was_boot': False
            }
        
    def boot(self, channels):
        """
        Set selected channels in boot mode.
        Only selected channels remain active.
        """
        channel_list = channels_definition(
            channels=channels,
            n_channels=self.num_channels,
        )

        if not channel_list:
            return {
                "success": False,
                "boot_channels": [],
                "failed_channels": [],
                "message": "No valid channels selected",
            }

        mask = 0
        for ch in channel_list:
            if not self.checkChannelsBoundary(ch):
                return {
                    "success": False,
                    "boot_channels": [],
                    "failed_channels": [ch],
                    "message": f"Invalid channel {ch}",
                }

            mask |= 1 << ch

        ok17 = self.write(17, mask)
        ok0 = self.write(0, mask)
        ok1 = self.write(1, mask)

        if ok0 and ok1 and ok17:
            return {
                "success": True,
                "boot_channels": channel_list,
                "failed_channels": [],
                "register_mask": mask,
                "message": f"Channels {channel_list} in boot mode",
            }

        return {
            "success": False,
            "boot_channels": [],
            "failed_channels": channel_list,
            "register_mask": mask,
            "message": f"Write failed for channels {channel_list}",
        }
    

    def start_channel(self, channel) -> dict:
        """
        Start single channel in data mode
        
        Returns:
            dict: {
                'success': bool,
                'channel': int,
                'message': str,
            }
        """

        if not self.checkChannelsBoundary(channel):
            return {
                'success': False,
                'channel': channel,
                'message': f"Invalid channel {channel}",
            }
        
        reg0 = self.read(0)
        reg1 = self.read(1)

        mask = 1 << (channel)
        is_on = (reg0 & mask) and (reg1 & mask) 

        if is_on:
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} was already in data mode",
            }
        
        new_reg0 = reg0 | mask
        new_reg1 = reg1 | mask
        
        if self.write(1, new_reg1) and self.write(0, new_reg0) :
            return {
                'success': True,
                'channel': channel,
                'message': f"Channel {channel} in data mode",
            }
        else:
            return {
                'success': False,
                'channel': channel,
                'message': f"Write failed for channel {channel}",
            }
        
    def start(self, channels):
        """
        Set selected channels in data mode.
        Only selected channels remain active.
        """
        channel_list = channels_definition(
            channels=channels,
            n_channels=self.num_channels,
        )

        if not channel_list:
            return {
                "success": False,
                "started_channels": [],
                "failed_channels": [],
                "message": "No valid channels selected",
            }

        mask = 0
        for ch in channel_list:
            if not self.checkChannelsBoundary(ch):
                return {
                    "success": False,
                    "started_channels": [],
                    "failed_channels": [ch],
                    "message": f"Invalid channel {ch}",
                }

            mask |= 1 << ch

        ok1 = self.write(1, mask)
        ok0 = self.write(0, mask)
        ok39 = self.write(39, mask)

        if ok0 and ok1 and ok39:
            return {
                "success": True,
                "started_channels": channel_list,
                "failed_channels": [],
                "register_mask": mask,
                "message": f"Channels {channel_list} in data mode",
            }

        return {
            "success": False,
            "started_channels": [],
            "failed_channels": channel_list,
            "register_mask": mask,
            "message": f"Write failed for channels {channel_list}",
        }
        
        
        
    def feb_reset_after_flash(self) -> dict:
        """
        Reset RC after FEB firmware flashing.

        Required order:
            reg1 = 0
            reg0 = 0
            reg17 = 0
        """
        ok1 = self.write(1, 0)
        ok0 = self.write(0, 0)
        ok17 = self.write(17, 0)

        success = ok1 and ok0 and ok17

        return {
            "success": success,
            "registers": {
                1: 0,
                0: 0,
                17: 0,
            },
            "message": (
                "FEB post-flash RC reset completed"
                if success
                else "FEB post-flash RC reset failed"
            ),
        }


    def feb_select_for_address_change(self, channels) -> dict:
        """
        Select exactly one FEB channel for Modbus address change.

        Required sequence before Modbus scan:
            reg1 = mask

        Assumption:
            reg0 and reg17 have already been reset.
        """
        channel_list = channels_definition(
            channels=channels,
            n_channels=self.num_channels,
        )

        if len(channel_list) != 1:
            return {
                "success": False,
                "selected_channels": [],
                "failed_channels": channel_list,
                "register_mask": 0,
                "message": "FEB address change must select exactly one channel",
            }

        ch = channel_list[0]

        if not self.checkChannelsBoundary(ch):
            return {
                "success": False,
                "selected_channels": [],
                "failed_channels": [ch],
                "register_mask": 0,
                "message": f"Invalid channel {ch}",
            }

        mask = 1 << ch

        ok1 = self.write(1, mask)

        return {
            "success": ok1,
            "selected_channels": [ch] if ok1 else [],
            "failed_channels": [] if ok1 else [ch],
            "register_mask": mask,
            "message": (
                f"FEB channel {ch} selected for address change"
                if ok1
                else f"Failed to select FEB channel {ch} for address change"
            ),
        }
        

    def free_rate_monitoring(self, channels):
        
        channel_list = channels_definition(channels=channels, n_channels=self.num_channels)
 
        if not channel_list:
            self.logger.warning(f"No valid channels specified: {channels}")
            return {
                "type": "data",
                "data_type": "free_rc_mon",
                "success": False,
                "message": "No valid channels"
            }
 
        enable_mask = self.read(39)
 
        result = {
            "type": "data",
            "data_type": "free_rc_mon",
            "success": enable_mask is not None,
            "enable_mask_register": 39,
            "enable_mask": enable_mask,
            "channels": {}
        }
 
        if enable_mask is None:
            self.logger.error("Failed to read RC channel enable mask (register 39)")
 
        for channel in channel_list:
            reg_addr = channel + 20  # Register 20-26
            value = self.read(reg_addr)
 
            result["channels"][str(channel)] = {
                "value": value,
                "register": reg_addr,
                "enabled": bool(enable_mask & (1 << channel)) if enable_mask is not None else None,
            }
 
            if value is None:
                result["success"] = False
                self.logger.error(f"Failed to read free rate for channel {channel} (reg {reg_addr})")
 
        return result
 
    
 
    def _decode_auto_trigger_config(self, reg31_value):
        
        if reg31_value is None:
            return None
 
        exact_mode = bool(reg31_value & RC_REG31_MODE_BIT)
        atleast_mode = bool(reg31_value & RC_REG31_ATLEAST_BIT) and not exact_mode
        decoded = {
            "raw": reg31_value,
            "mode": "exact" if exact_mode else "atleast" if atleast_mode else "majority",
        }
 
        if exact_mode:
            channel_mask = reg31_value & RC_REG31_CHANNEL_MASK
            decoded["exact_channels"] = [
                ch for ch in range(self.num_channels) if channel_mask & (1 << ch)
            ]
        elif atleast_mode:
            channel_mask = reg31_value & RC_REG31_CHANNEL_MASK
            decoded["atleast_channels"] = [
                ch for ch in range(self.num_channels) if channel_mask & (1 << ch)
            ]
        else:
            channel_mask = reg31_value & RC_REG31_CHANNEL_MASK
            decoded["majority_threshold"] = bin(channel_mask).count("1")
        
 
        return decoded
 
    def trg_rate_monitoring(self, channels, include_trg_channels: bool = True,):

        channel_list = channels_definition(channels=channels, n_channels=self.num_channels)
 
        if not channel_list:
            self.logger.warning(f"No valid channels specified: {channels}")
            return {
                "type": "data",
                "data_type": "trg_rc_mon",
                "success": False,
                "message": "No valid channels"
            }
 
        ext_trg_rate = self.read(27)
        auto_trg_rate = self.read(28)
        auto_trg_config_raw = self.read(31)
        enable_mask = self.read(39)
 
        result = {
            "type": "data",
            "data_type": "trg_rc_mon",
            "success": None not in (ext_trg_rate, auto_trg_rate, auto_trg_config_raw, enable_mask),
            "external_trigger_rate": {"value": ext_trg_rate, "register": 27},
            "auto_trigger_rate": {"value": auto_trg_rate, "register": 28},
            "auto_trigger_config": self._decode_auto_trigger_config(auto_trg_config_raw),
            "enable_mask_register": 39,
            "enable_mask": enable_mask,
            "channels": {},
        }
 
        if not result["success"]:
            self.logger.error(
                "Failed to read one or more RC trigger monitoring registers "
                "(27=external, 28=auto, 31=auto-trigger config, 39=enable mask)"
            )

        if not include_trg_channels:
            return result
        
        for channel in channel_list:
            reg_addr = channel + 32  # Register 32-38
            value = self.read(reg_addr)
 
            result["channels"][str(channel)] = {
                "value": value,
                "register": reg_addr,
                "enabled": bool(enable_mask & (1 << channel)) if enable_mask is not None else None,
            }
 
            if value is None:
                result["success"] = False
                self.logger.error(f"Failed to read triggered rate for channel {channel} (reg {reg_addr})")
 
        return result
 
    def monitor_all_rates(self, channels="all"):
        
        reg15_value = self.read(15)
        if reg15_value is None:
            self.logger.error(
                "Failed to read RC register 15 while checking "
                "triggered channel rate enable"
            )

            return {
                "type": "data",
                "data_type": "all_rates",
                "success": False,
                "message": "Failed to read register 15",
            }
            
        triggered_channel_rates_enabled = bool(reg15_value & RC_REG15_TRIGGERED_RATE_ENABLE_BIT)
        free_rates = self.free_rate_monitoring(channels)
        trigger_rates = self.trg_rate_monitoring(channels, include_trg_channels=triggered_channel_rates_enabled,)
        
        return {
            "type": "data",
            "data_type": "all_rates",
            "success": (
                free_rates.get("success", False)
                and trigger_rates.get("success", False)
            ),
            "triggered_channel_rates_enabled": (
                triggered_channel_rates_enabled
            ),
            "free": free_rates,
            "trigger": trigger_rates,
        }

        