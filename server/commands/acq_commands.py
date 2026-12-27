import argparse
import cmd2

from server.core.server_state import command_guard, ServerFSM, acquisition_guard, AcquisitionMode
from server.utils.logger import get_logger
from server.utils.client_targets import add_target_arguments


logger = get_logger("acquisition_commands")


########################
# ACQUISITION COMMANDS #
########################


def _add_common_acquisition_arguments(parser: argparse.ArgumentParser) -> None:
    """
    Add arguments shared by all acquisition trigger modes.
    """

    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help=(
            "Acquisition duration in seconds. "
            "If omitted, run until stopped."
        ),
    )

    parser.add_argument(
        "--type",
        dest="acq_type",
        type=str,
        default="test",
        help=(
            "Acquisition type, e.g. test, pedestal, spe, gain, threshold."
        ),
    )

    parser.add_argument(
        "--suffix",
        type=str,
        default="",
        help="Suffix for the output file name.",
    )

    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help=(
            "Optional run ID. "
            "If omitted, an automatic acq_N folder is created."
        ),
    )

    parser.add_argument(
        "--file-format",
        type=str,
        choices=["csv", "bin"],
        default="csv",
        help="Output file format. Default: csv.",
    )
    
    voltage_group = parser.add_mutually_exclusive_group()
    voltage_group.add_argument(
        "--voltage", type=int, default=None,
        help="Common voltage (V) applied to channels involved in this override.",
    )
    voltage_group.add_argument(
        "--voltage-map", type=str, default=None,
        help='Per-channel voltage (V), e.g. "0:1200,1:1250".',
    )

    threshold_group = parser.add_mutually_exclusive_group()
    threshold_group.add_argument("--threshold-mv", type=float, default=None, help="Common threshold in mV.")
    threshold_group.add_argument("--threshold-pe", type=float, default=None, help="Common threshold in PE (converted per-channel via calibration data).")
    threshold_group.add_argument("--threshold-mv-map", type=str, default=None, help='Per-channel threshold in mV, e.g. "0:400,1:420".')
    threshold_group.add_argument("--threshold-pe-map", type=str, default=None, help='Per-channel threshold in PE, e.g. "0:2,1:2.5".')

    # Only some clients take part in the run (default: every operational client).
    add_target_arguments(parser)


acquisition_parser = cmd2.Cmd2ArgumentParser()

acquisition_subparsers = acquisition_parser.add_subparsers(
    dest="command",
    required=True,
)


#####################
# ACQUISITION START #
#####################

start_parser = acquisition_subparsers.add_parser(
    "start",
    help="Start acquisition",
)

trigger_mode_subparsers = start_parser.add_subparsers(
    dest="trigger_mode",
    required=True,
)


################
# SELF TRIGGER #
################

self_trigger_parser = trigger_mode_subparsers.add_parser(
    "self",
    help="Start acquisition in self-trigger mode",
)

_add_common_acquisition_arguments(self_trigger_parser)


####################
# EXTERNAL TRIGGER #
####################

external_trigger_parser = trigger_mode_subparsers.add_parser(
    "external",
    help="Start acquisition using the external trigger",
)

_add_common_acquisition_arguments(external_trigger_parser)

external_trigger_parser.add_argument(
    "--input",
    dest="trigger_input",
    type=str,
    choices=["differential", "single-ended"],
    default="differential",
    help=(
        "External trigger electrical input type. "
        "Default: differential."
    ),
)

external_trigger_parser.add_argument(
    "--polarity",
    type=str,
    choices=["default", "inverted"],
    default="default",
    help=(
        "External trigger polarity. "
        "Default: default."
    ),
)

external_trigger_parser.add_argument(
    "--window-ns",
    type=int,
    default=400,
    help=(
        "Trigger acquisition window in ns. "
        "The hardware resolution is 5 ns. "
        "Default: 400 ns."
    ),
)

external_trigger_parser.add_argument(
    "--delay-ns",
    type=int,
    default=800,
    help=(
        "Delay before opening the trigger window, in ns. "
        "The hardware resolution is 5 ns. "
        "Default: 800 ns."
    ),
)

external_trigger_parser.add_argument(
    "--save-auto",
    action="store_true",
    help=(
        "Also save auto-trigger events while the external trigger "
        "is the main trigger source."
    ),
)


def _add_coincidence_window_argument(parser) -> None:
    parser.add_argument(
        "--coinc-window-ns",
        type=int,
        default=None,
        help=(
            "Auto-trigger coincidence window in ns: the channels that fire within this "
            "time from the first one are counted for the multiplicity. "
            "The hardware resolution is 5 ns, maximum 635 ns; 0 = firmware default (30 ns). "
            "If omitted, the value already in the RC (see 'rc coinc_window') is kept."
        ),
    )


################
# AUTO TRIGGER #
################

auto_trigger_parser = trigger_mode_subparsers.add_parser(
    "auto",
    help="Start acquisition using the auto-trigger",
)

auto_logic_subparsers = auto_trigger_parser.add_subparsers(
    dest="auto_logic",
    required=True,
)


#########################
# AUTO TRIGGER MAJORITY #
#########################

majority_parser = auto_logic_subparsers.add_parser(
    "majority",
    help="Auto-trigger generated by channel multiplicity",
)

_add_common_acquisition_arguments(majority_parser)

majority_parser.add_argument(
    "--multiplicity",
    type=int,
    required=True,
    choices=range(1, 8),
    metavar="N",
    help=(
        "Required channel multiplicity, from 1 to 7. "
        "Example: --multiplicity 2 triggers when at least "
        "two channels are active."
    ),
)

majority_parser.add_argument(
    "--window-ns",
    type=int,
    default=400,
    help=(
        "Trigger acquisition window in ns. "
        "The hardware resolution is 5 ns. "
        "Default: 400 ns."
    ),
)

majority_parser.add_argument(
    "--delay-ns",
    type=int,
    default=800,
    help=(
        "Delay before opening the trigger window, in ns. "
        "The hardware resolution is 5 ns. "
        "Default: 800 ns."
    ),
)

_add_coincidence_window_argument(majority_parser)

majority_parser.add_argument(
    "--save-external",
    action="store_true",
    help=(
        "Also save external-trigger events while auto-trigger "
        "is the main trigger source."
    ),
)


################################
# AUTO TRIGGER EXACT / ATLEAST #
################################

exact_parser = auto_logic_subparsers.add_parser(
    "exact",
    help="Auto-trigger generated only by a specific channel combination",
)

atleast_parser = auto_logic_subparsers.add_parser(
    "atleast",
    help="Auto-trigger generated when all the selected channels are active, others are accepted",
)

_add_common_acquisition_arguments(exact_parser)
_add_common_acquisition_arguments(atleast_parser)

exact_parser.add_argument(
    "--channels",
    type=str,
    required=True,
    help=(
        "Exact auto-trigger channel combination. "
        'Use a comma-separated list, e.g. "0,1,4".'
    ),
)

atleast_parser.add_argument(
    "--channels",
    type=str,
    required=True,
    help=(
        "Channels that must all be active; any other channel can be active too. "
        'Use a comma-separated list, e.g. "0,1,4".'
    ),
)

for _parser in (exact_parser, atleast_parser):
    _parser.add_argument(
        "--window-ns",
        type=int,
        default=400,
        help=(
            "Trigger acquisition window in ns. "
            "The hardware resolution is 5 ns. "
            "Default: 400 ns."
        ),
    )

    _parser.add_argument(
        "--delay-ns",
        type=int,
        default=800,
        help=(
            "Delay before opening the trigger window, in ns. "
            "The hardware resolution is 5 ns. "
            "Default: 800 ns."
        ),
    )

    _add_coincidence_window_argument(_parser)

    _parser.add_argument(
        "--save-external",
        action="store_true",
        help=(
            "Also save external-trigger events while auto-trigger "
            "is the main trigger source."
        ),
    )


####################
# ACQUISITION STOP #
####################

stop_parser = acquisition_subparsers.add_parser(
    "stop",
    help="Stop acquisition",
)


###################
# FSM PER COMMAND #
###################

COMMAND_FSM_MAP = {
    "start": {ServerFSM.READY},
    "stop": {
        ServerFSM.ACQUIRING,
        ServerFSM.FINALIZING,
        ServerFSM.READY,
    },
}


@cmd2.with_argparser(acquisition_parser)
@cmd2.with_category("Acquisition Commands")
@command_guard(
    [
        ServerFSM.READY,
        ServerFSM.ACQUIRING,
        ServerFSM.FINALIZING,
    ]
)
@acquisition_guard([AcquisitionMode.TEST, AcquisitionMode.MULTIPMT]) #TEST should be deleted after testing the system
def do_acquisition(self, args: argparse.Namespace) -> None:
    """
    Acquisition commands:
        acquisition start self
        acquisition start external
        acquisition start auto majority
        acquisition start auto exact
        acquisition start auto atleast
        acquisition stop
    """

    current_state = self.server_state.get_server_state()
    allowed_states = COMMAND_FSM_MAP[args.command]

    if current_state not in allowed_states:
        allowed_names = ", ".join(
            sorted(state.value for state in allowed_states)
        )

        self.poutput(
            f"Cannot run 'acquisition {args.command}' while server is "
            f"'{current_state.value}'. Allowed states: {allowed_names}."
        )

        logger.error(
            f"Acquisition command '{args.command}' blocked: "
            f"state={current_state.value}"
        )
        return

    if args.command == "start":

        self.acquisition_orchestrator.start(args)
        return

    if args.command == "stop":
        self.acquisition_orchestrator.stop()
        return

