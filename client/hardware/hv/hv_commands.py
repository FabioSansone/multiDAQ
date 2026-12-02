from client.hardware.hv.hv_interface import HV
from client.hardware.hv.hv_messages import HVRequest, HVResponse
from common.message_handler import MessageStatus
from common.timeouts import RAMP_WAIT_S




def _alarm_active(alarm) -> bool:
    """get_ch_alarm() gives "none" or a string such as " OV UV " (OV, UV, OC, OT):
    anything other than "none" is an active alarm."""
    return alarm is not None and alarm != "none"

def _wrap_hv_action(
    protocol_version: int,
    hv_request: HVRequest,
    result: dict,
) -> HVResponse:
    failed = result.get("failed_channels", [])
    not_responding = result.get("not_responding_channels", [])

    if failed or not_responding:
        status = MessageStatus.ERROR
        error = (
            "Some HV channels failed or did not respond. "
            f"Failed: {failed}, not responding: {not_responding}"
        )
    else:
        status = MessageStatus.OK
        error = None

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=status,
        result=result or {},
        error=error,
    )
    

def command_common_threshold(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.set_common_threshold(
        channels=hv_request.payload["channels"],
        common_threshold=hv_request.payload["common_threshold"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_hv_on(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.on(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_hv_off(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.off(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_hv_force_off(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    # Unlike hv_off it also acts on the channels that are not OK (BAD, FIXED BAD):
    # used by the safe state, where nothing can be left powered.
    result = hv_interface.force_off(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_common_voltage(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.set_common_voltage(
        channels=hv_request.payload["channels"],
        common_voltage=hv_request.payload["common_voltage"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_acquisition_configuration(
        protocol_version: int,
        hv_interface: HV,
        hv_request: HVRequest,
) -> HVResponse:
    
    result = hv_interface.set_acquisition_configuration(
        channels=hv_request.payload["channels"],
        acq_configuration=hv_request.payload["acquisition_configuration"],
        wait_ramp=hv_request.payload.get("wait_ramp", False),
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_get_voltage(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_voltage(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_get_threshold(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_threshold(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_get_volt_thr_configuration(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_volt_thr_configuration(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)


def command_get_power_state(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_power_state(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(
        protocol_version,
        hv_request,
        result,
    )


def command_check_channel_safety(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    chs = hv_request.payload["channels"]

    status_result = hv_interface.get_ch_status(channels=chs)
    alarm_result = hv_interface.get_ch_alarm(channels=chs)

    unsafe_channels = []
    checked_channels = []

    failed_status = set(status_result.get("failed_channels", []))
    failed_alarm = set(alarm_result.get("failed_channels", []))

    for ch in chs:
        status = status_result["status"].get(ch)
        alarm = alarm_result["alarm"].get(ch)

        read_failed = ch in failed_status or ch in failed_alarm

        checked_channels.append(
            {
                "channel": ch,
                "status": status,
                "alarm": alarm,
                "read_failed": read_failed,
            }
        )

        unsafe = (
            read_failed
            or status == "TRIP"
            or _alarm_active(alarm)
        )

        if unsafe:
            action = None

            if read_failed:
                hv_interface.moveToBad(channel=ch)
                action = "moved_to_bad_read_failed"

            else:
                try:
                    hv_interface.force_reset(channels=ch)
                    hv_interface.force_off(channels=ch)
                    action = "reset_off_moved_to_bad"
                finally:
                    hv_interface.moveToBad(channel=ch)

            unsafe_channels.append(
                {
                    "channel": ch,
                    "status": status,
                    "alarm": alarm,
                    "read_failed": read_failed,
                    "action": action,
                }
            )

    if unsafe_channels:
        return HVResponse(
            protocol_version=protocol_version,
            request_id=hv_request.request_id,
            in_reply_to=hv_request.request_id,
            status=MessageStatus.ERROR,
            result={
                "checked_channels": checked_channels,
                "unsafe_channels": unsafe_channels,
            },
            error=f"Unsafe HV channels detected: {unsafe_channels}",
        )

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "checked_channels": checked_channels,
            "unsafe_channels": [],
            "action": "none",
        },
    )
    
def command_check_channel_acquisition(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.recover_ok_off_acquisition(hv_request.payload.get("acq_info"))

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result=result or {},
    )

def command_check_channel_power(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    chs = hv_request.payload["channels"]

    checked_channels = []
    moved_to_on = []
    moved_to_off = []
    failed_channels = []

    for ch in chs:
        try:
            status = hv_interface.hv.getStatus(slave=ch)

            checked_channels.append({
                "channel": ch,
                "status": status,
                "read_failed": False,
            })

            if status == "UP" and ch in hv_interface.getOffChannels():
                hv_interface.moveToOn(channel=ch)
                moved_to_on.append(ch)

            elif status == "DOWN" and ch in hv_interface.getOnChannels():
                hv_interface.moveToOff(channel=ch)
                moved_to_off.append(ch)

        except Exception as e:
            failed_channels.append(ch)

            checked_channels.append({
                "channel": ch,
                "status": None,
                "read_failed": True,
                "error": str(e),
            })

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "checked_channels": checked_channels,
            "moved_to_on_channels": moved_to_on,
            "moved_to_off_channels": moved_to_off,
            "failed_channels": failed_channels,
            "ok_channels": hv_interface.getOkChannels(),
            "bad_channels": hv_interface.getBadChannels(),
            "on_channels": hv_interface.getOnChannels(),
            "off_channels": hv_interface.getOffChannels(),
        },
    )

def command_check_recovery_bad(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.recover_bad_channels()

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result=result or {},
    )

def command_hv_on_and_wait(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.on_and_wait(
        channels=hv_request.payload["channels"],
    )

    return _wrap_hv_action(protocol_version, hv_request, result)

def command_hv_off_and_wait(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.off_and_wait(
        channels=hv_request.payload["channels"],
        timeout_s=hv_request.payload.get("timeout_s", RAMP_WAIT_S),
        poll_s=hv_request.payload.get("poll_s", 2.0),
    )
    
    return _wrap_hv_action(protocol_version, hv_request, result)


def command_check_channel_presence(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    chs = hv_request.payload["channels"]

    checked_channels = []
    became_bad = []

    for ch in chs:
        try:
            if not hv_interface.hv.checkAddressBoundary(ch):
                hv_interface.moveToBad(ch)
                became_bad.append({
                    "channel": ch,
                    "reason": "out_of_boundary",
                })
                continue

            if not hv_interface.hv.checkAddress(ch):
                hv_interface.moveToBad(ch)
                became_bad.append({
                    "channel": ch,
                    "reason": "not_responding",
                })
                continue

            checked_channels.append({
                "channel": ch,
                "reachable": True,
            })

        except Exception as e:
            hv_interface.moveToBad(ch)
            became_bad.append({
                "channel": ch,
                "reason": str(e),
            })

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "checked_channels": checked_channels,
            "became_bad_channels": became_bad,
            "ok_channels": hv_interface.getOkChannels(),
            "bad_channels": hv_interface.getBadChannels(),
            "on_channels": hv_interface.getOnChannels(),
            "off_channels": hv_interface.getOffChannels(),
        },
    )

def command_hv_sync(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    requested_channels = hv_request.payload.get("channels", "all")
    resolved_channels = hv_interface.hv_channels_definition(channels=requested_channels)

    fixed_bad = set(hv_interface.getFixedBad())
    active_channels = [ch for ch in resolved_channels if ch not in fixed_bad]


    recovery_request = HVRequest(
        protocol_version=hv_request.protocol_version,
        request_id=f"{hv_request.request_id}:recovery",
        command="check_recovery_bad",
        payload={},
        sender=hv_request.sender,
        status=hv_request.status,
    )

    presence_request = HVRequest(
        protocol_version=hv_request.protocol_version,
        request_id=f"{hv_request.request_id}:presence",
        command="check_channel_presence",
        payload={"channels": active_channels},
        sender=hv_request.sender,
        status=hv_request.status,
    )

    power_request = HVRequest(
        protocol_version=hv_request.protocol_version,
        request_id=f"{hv_request.request_id}:power",
        command="check_channel_power",
        payload={"channels": active_channels},
        sender=hv_request.sender,
        status=hv_request.status,
    )

    recovery_response = command_check_recovery_bad(
        protocol_version=protocol_version,
        hv_interface=hv_interface,
        hv_request=recovery_request,
    )

    presence_response = command_check_channel_presence(
        protocol_version=protocol_version,
        hv_interface=hv_interface,
        hv_request=presence_request,
    )

    power_response = command_check_channel_power(
        protocol_version=protocol_version,
        hv_interface=hv_interface,
        hv_request=power_request,
    )

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "recovery": recovery_response.result,
            "presence": presence_response.result,
            "power_sync": power_response.result,
            "ok_channels": hv_interface.getOkChannels(),
            "bad_channels": hv_interface.getBadChannels(),
            "on_channels": hv_interface.getOnChannels(),
            "off_channels": hv_interface.getOffChannels(),
            "fixed_bad_channels": hv_interface.getFixedBad(),
            "missing_serial_channels": hv_interface.getMissingSerial(),
        },
    )
    
    
def command_feb_change_address(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    channel_index = hv_request.payload["channel_index"]
    standard_addr = hv_request.payload.get("standard_addr")

    new_address = channel_index + 1

    result = hv_interface.change_feb_address(
        new_address=new_address,
        standard_addr=standard_addr,
        exclude_addresses=hv_request.payload.get("exclude_addresses"),
    )

    status = MessageStatus.OK if result.get("success") else MessageStatus.ERROR

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=status,
        result=result,
        error=None if result.get("success") else result.get("error"),
    )

def command_hv_set_user_bad(
        protocol_version: int,
        hv_interface: HV,
        hv_request: HVRequest
) -> HVResponse:
    
    channels = hv_request.payload.get("channels", "all")
    try:
        defined_channels = hv_interface.hv_channels_definition(channels=channels, n_channels=7)
    except Exception as e:
        return HVResponse(
            protocol_version=protocol_version,
            request_id=hv_request.request_id,
            in_reply_to=hv_request.request_id,
            status=MessageStatus.ERROR,
            result={},
            error=f"Invalid channels for hv_set_user_bad: {e}",
        )

    for ch in defined_channels:
        hv_interface.moveToFixedBad(channel=ch)

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "requested_channels": channels,
            "fixed_bad_channels": hv_interface.getFixedBad(),
            "bad_channels": hv_interface.getBadChannels(),
            "ok_channels": hv_interface.getOkChannels(),
            "on_channels": hv_interface.getOnChannels(),
            "off_channels": hv_interface.getOffChannels(),
        },
    )

def command_hv_unset_user_bad(
        protocol_version: int,
        hv_interface: HV,
        hv_request: HVRequest
) -> HVResponse:
    
    channels = hv_request.payload.get("channels", "all")
    try:
        defined_channels = hv_interface.hv_channels_definition(channels=channels, n_channels=7)
    except Exception as e:
        return HVResponse(
            protocol_version=protocol_version,
            request_id=hv_request.request_id,
            in_reply_to=hv_request.request_id,
            status=MessageStatus.ERROR,
            result={},
            error=f"Invalid channels for hv_set_user_bad: {e}",
        )

    for ch in defined_channels:
        hv_interface.removeFromFixedBad(channel=ch)

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={
            "requested_channels": channels,
            "fixed_bad_channels": hv_interface.getFixedBad(),
            "bad_channels": hv_interface.getBadChannels(),
            "ok_channels": hv_interface.getOkChannels(),
            "on_channels": hv_interface.getOnChannels(),
            "off_channels": hv_interface.getOffChannels(),
        },
    )

def command_set_pmt_serials(protocol_version, hv_interface, hv_request) -> HVResponse:
    serials = hv_request.payload.get("serials", {})
    successful = []
    failed = []
    
    for channel, serial in serials.items():
        try:
            hv_interface.set_pmt_serial(channel=int(channel), serial=serial)
            successful.append(int(channel))
            hv_interface.removeFromMissingSerial(channel=channel)
        except Exception as e:
            hv_interface.logger.error(f"Failed to write PMT serial for channel {channel}: {e}")
            failed.append(int(channel))

    status = MessageStatus.OK if not failed else MessageStatus.ERROR
    
    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=status,
        result={"successful_channels": successful, "failed_channels": failed},
        error=f"Failed to write serial for channels: {failed}" if failed else None,
    )

def command_get_serial_map(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    requested_channels = hv_request.payload.get("channels", "all")

    try:
        resolved_channels = hv_interface.hv_channels_definition(
            channels=requested_channels, n_channels=7
        )
    except Exception as e:
        return HVResponse(
            protocol_version=protocol_version,
            request_id=hv_request.request_id,
            in_reply_to=hv_request.request_id,
            status=MessageStatus.ERROR,
            result={},
            error=f"Invalid channels for get_serial_map: {e}",
        )

    serial_map = hv_interface.get_serial_map(resolved_channels)

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result={"serial_map": serial_map},
    )
    


def command_hv_electrical_monitoring(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_ch_electrical(
        channels=hv_request.payload.get("channels", "all"),
    )

    failed = result.get("failed_channels", [])

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.ERROR if failed else MessageStatus.OK,
        result=result,
        error=f"Failed to read V/I/T for channels: {failed}" if failed else None,
    )


def command_hv_status_alarm_monitoring(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.get_ch_status_and_alarm(
        channels=hv_request.payload.get("channels", "all"),
    )

    failed = result.get("failed_channels", [])

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.ERROR if failed else MessageStatus.OK,
        result=result,
        error=f"Failed to read status/alarm for channels: {failed}" if failed else None,
    )


def command_hv_channel_lists(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:
    result = hv_interface.get_channel_lists()

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.OK,
        result=result,
    )


def command_hv_monitor_snapshot(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.monitor_snapshot(
        channels=hv_request.payload.get("channels", "all"),
    )

    electrical_failed = result.get("electrical", {}).get("failed_channels", [])
    status_alarm_failed = result.get("status_alarm", {}).get("failed_channels", [])
    any_failed = bool(electrical_failed or status_alarm_failed)

    return HVResponse(
        protocol_version=protocol_version,
        request_id=hv_request.request_id,
        in_reply_to=hv_request.request_id,
        status=MessageStatus.ERROR if any_failed else MessageStatus.OK,
        result=result,
        error="Some HV channels failed to read during monitoring snapshot" if any_failed else None,
    )


def command_restore_hv_configuration(
    protocol_version: int,
    hv_interface: HV,
    hv_request: HVRequest,
) -> HVResponse:

    result = hv_interface.restore_configuration(
        configuration=hv_request.payload["configuration"],
    )

    return _wrap_hv_action(
        protocol_version,
        hv_request,
        result,
    )


COMMAND_HANDLERS = {
    "set_common_voltage": command_common_voltage,
    "set_common_threshold": command_common_threshold,
    "set_acquisition_configuration": command_acquisition_configuration,

    "get_voltage_channels": command_get_voltage,
    "get_threshold_channels": command_get_threshold,
    "get_volt_thr_channels": command_get_volt_thr_configuration,
    "get_power_state_channels": command_get_power_state,

    "hv_set_user_bad": command_hv_set_user_bad,
    "hv_unset_user_bad": command_hv_unset_user_bad,
    
    "hv_on": command_hv_on,
    "hv_off": command_hv_off,
    "hv_force_off": command_hv_force_off,

    "hv_on_and_wait": command_hv_on_and_wait,
    "hv_off_and_wait": command_hv_off_and_wait,
    
    "set_hv_sync": command_hv_sync,
    
    "set_pmt_serials": command_set_pmt_serials,
    "get_serial_map": command_get_serial_map,
    
    "feb_change_address": command_feb_change_address,
    
    "check_channel_safety": command_check_channel_safety,
    "check_channel_power": command_check_channel_power,
    "check_recovery_bad": command_check_recovery_bad,
    
    "check_channel_acquisition": command_check_channel_acquisition,

    "hv_electrical_monitoring": command_hv_electrical_monitoring,
    "hv_status_alarm_monitoring": command_hv_status_alarm_monitoring,
    "hv_channel_lists": command_hv_channel_lists,
    "hv_monitor_snapshot": command_hv_monitor_snapshot,

    "restore_hv_configuration": command_restore_hv_configuration,
}