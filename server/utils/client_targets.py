"""Choice of the clients a command acts on: --client_ids / --batch_ids / --multipmt_ids.

Shared by the hv, rc and acquisition commands. Without any of the three options a command
acts on every client it would normally address.
"""
import argparse

from server.utils.logger import get_logger

logger = get_logger("client_targets")


def add_target_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the three mutually exclusive ways of choosing the clients."""
    parser.add_argument("--client_ids", type=str, default=None,
                        help="Comma separated client names (mpmt-<MAC>, <multipmt>-<batch>-<MAC suffix> or MAC)")
    parser.add_argument("--batch_ids", type=str, default=None,
                        help="Comma separated batch_ids to identify the clients")
    parser.add_argument("--multipmt_ids", type=str, default=None,
                        help="Comma separated multipmt_ids to identify the clients")


def parse_comma_separated_strings(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def resolve_targets(owner, args, candidate_client_ids: list[bytes], command_label: str) -> list[bytes] | None:
    """
    Clients chosen with --client_ids / --batch_ids / --multipmt_ids among candidate_client_ids
    (all of them when no option is given). owner provides poutput and server_state (a cmd2
    command or a service). Returns None, after printing why, when the choice is ambiguous or
    nothing among the candidates matches; names that do not match are reported and skipped.
    """
    provided_groups = [
        (name, value) for name, value in (
            ("client_ids", getattr(args, "client_ids", None)),
            ("batch_ids", getattr(args, "batch_ids", None)),
            ("multipmt_ids", getattr(args, "multipmt_ids", None)),
        ) if value is not None
    ]

    if len(provided_groups) > 1:
        names = ", ".join(f"--{name}" for name, _ in provided_groups)
        owner.poutput(f"Specify only ONE of --client_ids, --batch_ids, --multipmt_ids (got: {names}).")
        return None

    if not provided_groups:
        return list(candidate_client_ids)

    group_name, group_value = provided_groups[0]
    raw_ids = parse_comma_separated_strings(group_value)

    if not raw_ids:
        owner.poutput(f"No valid values provided for --{group_name}.")
        return None

    resolved_client_ids: list[bytes] = []
    unresolved: list[str] = []

    for raw_id in raw_ids:
        if group_name == "client_ids":
            resolved = owner.server_state.find_client(raw_id)
        elif group_name == "batch_ids":
            resolved = owner.server_state.get_client_id_by_batch_id(raw_id)
        else:
            resolved = owner.server_state.get_client_id_by_multipmt_id(raw_id)

        if resolved is None or resolved not in candidate_client_ids:
            unresolved.append(raw_id)
        elif resolved not in resolved_client_ids:
            resolved_client_ids.append(resolved)

    if unresolved:
        owner.poutput(f"Could not resolve {group_name} among the available clients: {unresolved}")
        logger.error(f"{command_label}: unresolved {group_name}: {unresolved}")

    if not resolved_client_ids:
        owner.poutput(f"No clients resolved for {command_label}. Aborting.")
        return None

    return resolved_client_ids
