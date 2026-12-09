import argparse
import cmd2

from server.utils.logger import get_logger
from server.core.server_state import command_guard, ServerFSM, ServerFSMEvent
from server.utils.client_targets import add_target_arguments, resolve_targets
from server.services.acquisition_service import (
    COINC_WINDOW_DEFAULT_NS,
    COINC_WINDOW_MAX_NS,
    COINC_WINDOW_REG15_MASK,
    coincidence_window_field,
    coincidence_window_ns,
)


logger = get_logger("rc_commands")


####################
# COMMON RC COMMANDS
####################

rc_parser = cmd2.Cmd2ArgumentParser()
rc_subparsers = rc_parser.add_subparsers(dest="parameter", required=True)

read_parser = rc_subparsers.add_parser("read")
read_parser.add_argument("address", type=int, help="RC register address to read")

read_acq_registers = rc_subparsers.add_parser("get_rc_acq")

write_parser = rc_subparsers.add_parser("write")
write_parser.add_argument("address", type=int, help="RC register address to write")
write_parser.add_argument("value", type=int, help="Value to write into the RC register")

start_parser = rc_subparsers.add_parser("start")
start_parser.add_argument("--channels", type=str, default="all",
                           help='Channels selected. Can be "all" or comma separated string list')

reset_parser = rc_subparsers.add_parser("reset")
reset_parser.add_argument("--channels", type=str, default="all",
                           help='Channels selected. Can be "all" or comma separated string list')

boot_parser = rc_subparsers.add_parser("boot")
boot_parser.add_argument("--channels", type=str, default="all",
                          help='Channels selected. Can be "all" or comma separated string list')

program_parser = rc_subparsers.add_parser("program_feb")
program_parser.add_argument("--channels", type=str, default="all",
                             help='Channels selected. Can be "all" or comma separated string list')
program_parser.add_argument("--baud", type=int, default=115200, help="UART baudrate for stm32flash")
program_parser.add_argument("--firmware", type=str, default=None,
                             help="Firmware path on the client filesystem. If omitted, client uses default firmware near feb_service.py")
program_parser.add_argument("--port", type=str, default="/dev/ttyPS1", help="UART port used by stm32flash on the client")
program_parser.add_argument("--standard-addr", type=int, default=None, help="Optional default FEB Modbus address after flashing")

coinc_window_parser = rc_subparsers.add_parser(
    "coinc_window",
    help="Read or set the auto-trigger coincidence window (RC register 15, bits 15..9)",
)
coinc_window_parser.add_argument(
    "window_ns", type=int, nargs="?", default=None,
    help=(
        f"Coincidence window in ns, multiple of 5, up to {COINC_WINDOW_MAX_NS}; "
        f"0 = firmware default ({COINC_WINDOW_DEFAULT_NS} ns). Omit it to read the current value."
    ),
)

align_parser = rc_subparsers.add_parser("align_hv",
                                        help="Set the HV address of each FEB to its RC channel + 1, without flashing the firmware")
align_parser.add_argument("--channels", type=str, default="all",
                          help='Channels selected. Can be "all" or comma separated string list')
align_parser.add_argument("--standard-addr", type=int, default=None, help="Optional Modbus address to look for first when scanning the FEB")


# Every rc subcommand can be limited to some clients, as the hv commands.
for _rc_subparser in rc_subparsers.choices.values():
    add_target_arguments(_rc_subparser)




# Only the commands that read, without changing the hardware, are allowed during a calibration.
CALIBRATION_STATES = {ServerFSM.CALIBRATING, ServerFSM.CALIBRATION_SEQUENCE, ServerFSM.CALIBRATION_FINALIZING}

COMMAND_FSM_MAP = {
    "start": {ServerFSM.READY, ServerFSM.CONNECTED},
    "reset": {ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ERROR},
    "boot": {ServerFSM.READY, ServerFSM.CONNECTED},
    "read": {ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ERROR, ServerFSM.ACQUIRING, *CALIBRATION_STATES},
    "write": {ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ERROR},
    "program_feb": {ServerFSM.READY, ServerFSM.CONNECTED},
    "align_hv": {ServerFSM.READY, ServerFSM.CONNECTED},
    "get_rc_acq": {ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ERROR, ServerFSM.ACQUIRING, *CALIBRATION_STATES},
    "coinc_window": {ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ERROR},
}

COMMAND_MAP = {
    "start": "rc_acq_start",
    "reset": "rc_reset",
    "boot": "rc_boot",
    "read": "rc_read_register",
    "write": "rc_write_register",
    "program_feb": "feb_program",
    "align_hv": "feb_program",
    "get_rc_acq": "rc_read_acq_registers",
    "coinc_window": "set_rc_acq",   # "rc_read_register" when only reading
}


@cmd2.with_argparser(rc_parser)
@cmd2.with_category("RC Commands")
@command_guard([ServerFSM.READY, ServerFSM.CONNECTED, ServerFSM.ACQUIRING, ServerFSM.ERROR, *CALIBRATION_STATES])
def do_rc(self, args: argparse.Namespace) -> None:
    """RunControl commands."""

    command = COMMAND_MAP[args.parameter]

    if args.parameter == "coinc_window" and args.window_ns is not None:
        if coincidence_window_field(args.window_ns) is None:
            self.poutput(
                f"Invalid coincidence window {args.window_ns} ns: it must be a multiple of 5 "
                f"between 0 (firmware default, {COINC_WINDOW_DEFAULT_NS} ns) and {COINC_WINDOW_MAX_NS} ns."
            )
            return

    current_state = self.server_state.get_server_state()
    allowed_states = COMMAND_FSM_MAP[args.parameter]

    if current_state not in allowed_states:
        allowed_names = ", ".join(sorted(s.value for s in allowed_states))
        self.poutput(
            f"Cannot run 'rc {args.parameter}' while server is '{current_state.value}'. "
            f"Allowed states: {allowed_names}."
        )
        logger.error(
            f"RC command '{args.parameter}' blocked: state={current_state.value}, "
            f"allowed={allowed_names}"
        )
        return

    client_ids = self.server_state.list_connected_clients()

    if not client_ids:
        self.poutput("No connected clients.")
        return

    client_ids = resolve_targets(self, args, client_ids, f"rc {args.parameter}")

    if client_ids is None:
        return

    if args.parameter == "program_feb":
        payload = {
            "channels": args.channels,
            "baud": args.baud,
            "firmware": args.firmware,
            "port": args.port,
            "standard_addr": args.standard_addr,
        }

    elif args.parameter == "align_hv":
        payload = {
            "channels": args.channels,
            "standard_addr": args.standard_addr,
            "flash": False,
        }

    elif args.parameter == "read":
        payload = {"address": args.address}

    elif args.parameter == "write":
        payload = {"address": args.address, "value": args.value}
    
    elif args.parameter == "get_rc_acq":
        payload = {"rc_acq_registers": [0,1,10,15,16,18,19,31,39]}

    elif args.parameter == "coinc_window":
        if args.window_ns is None:
            command = "rc_read_register"
            payload = {"address": 15}
        else:
            # Read-modify-write of only the window bits of register 15 (the client keeps the others)
            payload = {
                "rc_acq_dict": {
                    "reg15": {
                        "mask": COINC_WINDOW_REG15_MASK,
                        "value": coincidence_window_field(args.window_ns),
                    },
                    "registers": {},
                }
            }

    else:
        payload = {"channels": args.channels}

    for client_id in client_ids:
        reply, reason = self.client_command_service.send_rc_command(
            client_id=client_id,
            command=command,
            payload=payload,
        )

        client_name = self.server_state.get_client_label(client_id)

        if reply is None:
            logger.error(f"RC command {command} failed for client {client_name}: {reason}")
            self.poutput(f"No reply from client {client_name}. Reason: {reason}")
            continue

        reply_payload = reply.payload
        status = reply_payload.get("status")
        result = reply_payload.get("result", {})
        error = reply_payload.get("error")

        if args.parameter in ("program_feb", "align_hv"):
            successful = result.get("successful_channels", [])
            failed = result.get("failed_channels", [])
            operation = "FEB programming" if args.parameter == "program_feb" else "HV address alignment"

            if status == "ok":
                self.poutput(f"Client {client_name}: {operation} completed. Successful channels: {successful}")
            else:
                self.poutput(f"Client {client_name}: {operation} failed. Successful: {successful}, failed: {failed}")
                if error:
                    self.poutput(f"Client {client_name}: error: {error}")
            continue

        if args.parameter == "read":
            value = result.get("value")
            address = result.get("address", args.address)

            if status != "ok":
                logger.error(f"RC read register failed for client {client_name}: {error}")
                self.poutput(f"Client {client_name}: failed to read register {address}.")
                if error:
                    self.poutput(f"Client {client_name}: error: {error}")
                continue

            self.poutput(f"Client {client_name}: register {address} = {value}")
            continue
        

        if args.parameter == "write":
            address = result.get("address", args.address)
            value = result.get("value", args.value)

            if status != "ok":
                logger.error(f"RC write register failed for client {client_name}: {error}")
                self.poutput(f"Client {client_name}: failed to write register {address}.")
                if error:
                    self.poutput(f"Client {client_name}: error: {error}")
                continue

            self.poutput(f"Client {client_name}: register {address} written with value {value}")
            continue
        
        if args.parameter == "coinc_window":
            if status != "ok":
                logger.error(f"RC coinc_window failed for client {client_name}: {error}")
                self.poutput(f"Client {client_name}: failed to access the coincidence window (register 15).")
                if error:
                    self.poutput(f"Client {client_name}: error: {error}")
                continue

            if args.window_ns is None:
                reg15 = result.get("value")
            else:
                reg15 = result.get("register_results", {}).get(15, {}).get("written_value")
                if reg15 is None:   # results keyed by string after JSON transport
                    reg15 = result.get("register_results", {}).get("15", {}).get("written_value")

            if reg15 is None:
                self.poutput(f"Client {client_name}: register 15 value not returned.")
                continue

            action = "is" if args.window_ns is None else "set to"
            default = " (firmware default)" if (reg15 & COINC_WINDOW_REG15_MASK) == 0 else ""
            self.poutput(
                f"Client {client_name}: auto-trigger coincidence window {action} "
                f"{coincidence_window_ns(reg15)} ns{default} (register 15 = {reg15})"
            )
            continue

        if args.parameter == "get_rc_acq":
            if status != "ok":
                logger.error(f"RC get_rc_acq failed for client {client_name}: {error}")
                self.poutput(f"Client {client_name}: failed to read RC acquisition registers.")
                if error:
                    self.poutput(f"Client {client_name}: error: {error}")
                continue

            register_values = result.get("value", {})

            normalized_values = {
                int(address): value for address, value in register_values.items()
            }

            lines = [f"Client {client_name}: RC acquisition registers:"]
            for address in sorted(normalized_values.keys()):
                value = normalized_values[address]
                value_str = str(value) if value is not None else "READ FAILED"
                if address == 15 and value is not None:
                    value_str += f"  (auto-trigger coincidence window {coincidence_window_ns(value)} ns)"
                lines.append(f"  reg {address:>2} = {value_str}")

            self.poutput("\n".join(lines))
            continue

        failed = result.get("failed_channels", [])

        if args.parameter == "start":
            successful = result.get("started_channels", [])
            action = "started in acquisition mode"
        elif args.parameter == "boot":
            successful = result.get("boot_channels", [])
            action = "started in boot mode"
        elif args.parameter == "reset":
            successful = result.get("reset_channels", [])
            action = "reset"
        else:
            successful = []
            action = args.parameter

        if status != "ok":
            logger.error(f"RC command {command} returned error from client {client_name}: {error}")
            self.poutput(f"Client {client_name}: RC command failed.")
            if successful:
                self.poutput(f"Client {client_name}: channels {action}: {successful}.")
            if failed:
                self.poutput(f"Client {client_name}: failed channels: {failed}.")
            if error:
                self.poutput(f"Client {client_name}: error: {error}")
            continue

        if failed:
            self.poutput(f"Client {client_name}: channels {action}: {successful}. Failed: {failed}.")
        else:
            self.poutput(f"Client {client_name}: channels {action}: {successful}.")