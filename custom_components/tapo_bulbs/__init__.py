"""Component to embed TP-Link smart home devices."""
# pylint: disable=home-assistant-use-runtime-data  # Uses legacy hass.data[DOMAIN] pattern

import asyncio
import base64
from collections.abc import Iterable
import json
from datetime import timedelta
import logging
from typing import Any, cast

from aiohttp import ClientSession
from .tapo_kasa import (
    AuthenticationError,
    Credentials,
    Device,
    DeviceConfig,
    Discover,
    KasaException,
)
from .tapo_kasa.httpclient import get_cookie_jar

from homeassistant import config_entries
from homeassistant.components import network
from homeassistant.const import (
    CONF_ALIAS,
    CONF_AUTHENTICATION,
    CONF_DEVICE,
    CONF_HOST,
    CONF_MAC,
    CONF_MODEL,
    CONF_PASSWORD,
    CONF_PORT,
    CONF_USERNAME,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ConfigEntryAuthFailed, ConfigEntryNotReady
from homeassistant.helpers import (
    config_validation as cv,
    device_registry as dr,
    discovery_flow,
    entity_registry as er,
)
from homeassistant.helpers.aiohttp_client import async_create_clientsession
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.typing import ConfigType

from .const import (
    CONF_AES_KEYS,
    CONF_CAMERA_CREDENTIALS,
    CONF_CONFIG_ENTRY_MINOR_VERSION,
    CONF_CONNECTION_PARAMETERS,
    CONF_CREDENTIALS_HASH,
    CONF_DEVICE_CONFIG,
    CONF_LIVE_VIEW,
    CONF_USES_HTTP,
    CONNECT_TIMEOUT,
    DISCOVERY_TIMEOUT,
    DOMAIN,
    PLATFORMS,
)
from .coordinator import TPLinkConfigEntry, TPLinkData, TPLinkDataUpdateCoordinator
from .services import async_setup_services

DISCOVERY_INTERVAL = timedelta(minutes=15)
CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

_LOGGER = logging.getLogger(__name__)


def create_async_tplink_clientsession(hass: HomeAssistant) -> ClientSession:
    """Return aiohttp clientsession with cookie jar configured."""
    return async_create_clientsession(
        hass, verify_ssl=False, cookie_jar=get_cookie_jar()
    )


def _credentials_from_tpap_hash(credentials_hash: str | None) -> Credentials | None:
    """Recover account credentials from a stored TPAP credentials_hash.

    The TPAP transport stores base64(json({"un": ..., "pwd": ...})) as its
    credentials_hash. KLAP/AES hashes are one-way and do not decode, so this
    returns None for them.
    """
    if not credentials_hash:
        return None
    try:
        decoded = json.loads(base64.b64decode(credentials_hash.encode()).decode())
        return Credentials(decoded["un"], decoded["pwd"])
    except Exception:  # noqa: BLE001 - any non-TPAP hash simply does not decode
        return None


def _connection_method_changed(
    old_params_dict: dict[str, Any] | None,
    new_params: Device.ConnectionParameters,
) -> bool:
    """Return True only if the device now needs a different transport.

    Compares the fields that select the transport rather than the raw dicts,
    so a formatting difference in stored data never looks like a change (a
    false positive would drop the stored login and force a reauth).
    """
    if not old_params_dict:
        return True
    try:
        old = Device.ConnectionParameters.from_dict(old_params_dict)
    except KasaException, TypeError, ValueError, LookupError:
        return True

    def key(p: Device.ConnectionParameters) -> tuple:
        return (
            p.device_family,
            p.encryption_type,
            p.login_version,
            p.https,
            p.http_port,
        )

    return key(old) != key(new_params)


async def _async_self_repair_connection(
    hass: HomeAssistant,
    entry: TPLinkConfigEntry,
    config: DeviceConfig,
    credentials: Credentials | None,
    original_error: KasaException,
) -> Device:
    """Recover when a device changed its connection method (e.g. KLAP -> TPAP).

    Firmware updates can move a device to a different transport. The stored
    connection parameters then fail forever, and because auto-discovery is
    disabled in this integration nothing would ever refresh them. Ask the one
    device how it wants to be spoken to now; if that changed, store it and
    reconnect once. Raises ConfigEntryAuthFailed when the new transport needs
    account credentials that are not available, so Home Assistant prompts for
    them instead of retrying (repeated failed TPAP logins lock the device out).
    """
    host: str = entry.data[CONF_HOST]
    not_ready = ConfigEntryNotReady(
        translation_domain=DOMAIN,
        translation_key="device_error",
        translation_placeholders={"func": "connect", "exc": str(original_error)},
    )
    try:
        discovered = await Discover.discover_single(
            host,
            discovery_timeout=DISCOVERY_TIMEOUT,
            port=config.port_override,
        )
    except Exception as ex:  # noqa: BLE001 - device offline / unsupported: keep retrying
        _LOGGER.debug("Self-repair discovery of %s failed: %s", host, ex)
        raise not_ready from original_error
    if discovered is None:
        raise not_ready from original_error

    new_params = discovered.config.connection_type
    new_params_dict = new_params.to_dict()
    old_params_dict = entry.data.get(CONF_CONNECTION_PARAMETERS)
    await discovered.disconnect()
    if not _connection_method_changed(old_params_dict, new_params):
        # Same transport: the device is just unreachable or busy right now.
        raise not_ready from original_error

    _LOGGER.warning(
        "%s (%s) changed its connection method from %s to %s; updating the entry",
        entry.title,
        host,
        old_params_dict,
        new_params_dict,
    )
    data = {
        k: v
        for k, v in entry.data.items()
        if k not in (CONF_CREDENTIALS_HASH, CONF_AES_KEYS)
    }
    data[CONF_CONNECTION_PARAMETERS] = new_params_dict
    hass.config_entries.async_update_entry(entry, data=data)

    creds = credentials or _credentials_from_tpap_hash(config.credentials_hash)
    if creds is None:
        raise ConfigEntryAuthFailed(
            translation_domain=DOMAIN,
            translation_key="device_authentication",
            translation_placeholders={
                "func": "connect",
                "exc": (
                    f"device switched to {new_params.encryption_type.value}; "
                    "re-enter your TP-Link account to reconnect"
                ),
            },
        ) from original_error

    config.connection_type = new_params
    config.credentials = creds
    config.credentials_hash = None
    config.aes_keys = None
    config.http_client = (
        create_async_tplink_clientsession(hass) if config.uses_http else None
    )
    try:
        device = await Device.connect(config=config)
    except AuthenticationError as ex:
        raise ConfigEntryAuthFailed(
            translation_domain=DOMAIN,
            translation_key="device_authentication",
            translation_placeholders={"func": "connect", "exc": str(ex)},
        ) from ex
    except KasaException as ex:
        raise ConfigEntryNotReady(
            translation_domain=DOMAIN,
            translation_key="device_error",
            translation_placeholders={"func": "connect", "exc": str(ex)},
        ) from ex
    repaired: dict[str, Any] = {**entry.data, CONF_USES_HTTP: config.uses_http}
    # Persist the login for the new transport, otherwise the next restart has
    # no credentials and asks for reauthentication.
    if device.credentials_hash:
        repaired[CONF_CREDENTIALS_HASH] = device.credentials_hash
    hass.config_entries.async_update_entry(entry, data=repaired)
    _LOGGER.warning("%s (%s) reconnected after self-repair", entry.title, host)
    return device


@callback
def async_trigger_discovery(
    hass: HomeAssistant,
    discovered_devices: dict[str, Device],
) -> None:
    """Trigger config flows for discovered devices."""

    for formatted_mac, device in discovered_devices.items():
        discovery_flow.async_create_flow(
            hass,
            DOMAIN,
            context={"source": config_entries.SOURCE_INTEGRATION_DISCOVERY},
            data={
                CONF_ALIAS: device.alias or mac_alias(device.mac),
                CONF_HOST: device.host,
                CONF_MAC: formatted_mac,
                CONF_DEVICE: device,
            },
        )


async def async_discover_devices(hass: HomeAssistant) -> dict[str, Device]:
    """Discover TPLink devices on configured network interfaces."""

    credentials = await get_credentials(hass)
    broadcast_addresses = await network.async_get_ipv4_broadcast_addresses(hass)
    tasks = [
        Discover.discover(
            target=str(address),
            discovery_timeout=DISCOVERY_TIMEOUT,
            timeout=CONNECT_TIMEOUT,
            credentials=credentials,
        )
        for address in broadcast_addresses
    ]
    discovered_devices: dict[str, Device] = {}
    for device_list in await asyncio.gather(*tasks):
        for device in device_list.values():
            discovered_devices[dr.format_mac(device.mac)] = device
    return discovered_devices


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up the TP-Link component."""
    async_setup_services(hass)
    hass.data.setdefault(DOMAIN, {})

    # Auto-discovery disabled: devices are added manually by host so they do
    # not duplicate those handled by the built-in TP-Link integration.
    return True


@callback
def _async_merge_legacy_registry(
    hass: HomeAssistant, entry: TPLinkConfigEntry, device: Device
) -> None:
    """Merge the device and light created by 0.1.x into the current ones.

    Version 0.1.x identified a bulb by its colon separated MAC and its light by
    the same string. The current code uses the device id and an upper case MAC
    without separators, so without this the bulb would appear twice. The old
    light keeps its entity id and history and the old device keeps its name.
    """
    dev_reg = dr.async_get(hass)
    ent_reg = er.async_get(hass)
    old_ident = dr.format_mac(device.mac)
    old_dev = dev_reg.async_get_device_by_identifier(
        (DOMAIN, old_ident), entry.entry_id
    )
    if old_dev is None:
        return
    _LOGGER.info("Merging legacy device registry entry for %s", device.host)
    new_unique_id = device.mac.replace(":", "").upper()
    new_ident = (DOMAIN, str(device.device_id))
    new_dev = dev_reg.async_get_device_by_identifier(new_ident, entry.entry_id)
    if new_dev is not None and new_dev.id == old_dev.id:
        return

    # The old and new device are separate: copy over the name the user saw.
    keep_name = old_dev.name_by_user or old_dev.name
    if new_dev is not None:
        updates: dict[str, Any] = {}
        if keep_name and keep_name != new_dev.name:
            updates["name_by_user"] = keep_name
        if old_dev.area_id and not new_dev.area_id:
            updates["area_id"] = old_dev.area_id
        if updates:
            dev_reg.async_update_device(new_dev.id, **updates)
        target_device_id = new_dev.id
    else:
        # The new device does not exist yet: let the old one take the new
        # identifiers so the entities attach to it.
        dev_reg.async_update_device(
            old_dev.id,
            new_identifiers=set(old_dev.identifiers) | {new_ident},
            new_connections=set(old_dev.connections)
            | {(dr.CONNECTION_NETWORK_MAC, device.mac)},
        )
        target_device_id = old_dev.id
        keep_name = None

    # Light entity: drop the duplicate the new code created, then re-key the old
    # one so it keeps its entity id and history.
    old_ent_id = ent_reg.async_get_entity_id("light", DOMAIN, old_ident)
    if old_ent_id is not None:
        if (dup := ent_reg.async_get_entity_id("light", DOMAIN, new_unique_id)) and (
            dup != old_ent_id
        ):
            ent_reg.async_remove(dup)
        ent_reg.async_update_entity(
            old_ent_id,
            new_unique_id=new_unique_id,
            device_id=target_device_id,
            config_entry_id=entry.entry_id,
        )
    # Move anything else still on the old device, then remove it.
    if target_device_id != old_dev.id:
        for ent in er.async_entries_for_device(
            ent_reg, old_dev.id, include_disabled_entities=True
        ):
            ent_reg.async_update_entity(ent.entity_id, device_id=target_device_id)
        dev_reg.async_remove_device(old_dev.id)


async def _async_upgrade_legacy_entry(
    hass: HomeAssistant, entry: TPLinkConfigEntry
) -> None:
    """Convert a 0.1.x entry (host, username, password) to the current format."""
    host = entry.data[CONF_HOST]
    _LOGGER.info("Upgrading legacy config entry for %s", host)
    creds = Credentials(entry.data[CONF_USERNAME], entry.data[CONF_PASSWORD])
    try:
        device = await Discover.discover_single(host, credentials=creds)
        if device is None:
            raise ConfigEntryNotReady(f"No response from {host} while upgrading entry")
        await device.update()
    except AuthenticationError as ex:
        raise ConfigEntryAuthFailed(
            translation_domain=DOMAIN,
            translation_key="device_authentication",
            translation_placeholders={"func": "connect", "exc": str(ex)},
        ) from ex
    except KasaException as ex:
        raise ConfigEntryNotReady(
            translation_domain=DOMAIN,
            translation_key="device_error",
            translation_placeholders={"func": "connect", "exc": str(ex)},
        ) from ex
    try:
        data: dict[str, Any] = {
            CONF_HOST: device.host,
            CONF_ALIAS: device.alias,
            CONF_MODEL: device.model,
            CONF_CONNECTION_PARAMETERS: device.config.connection_type.to_dict(),
            CONF_USES_HTTP: device.config.uses_http,
        }
        if device.config.aes_keys:
            data[CONF_AES_KEYS] = device.config.aes_keys
        if device.credentials_hash:
            data[CONF_CREDENTIALS_HASH] = device.credentials_hash
        if port := device.config.port_override:
            data[CONF_PORT] = port
        hass.config_entries.async_update_entry(
            entry,
            data=data,
            minor_version=CONF_CONFIG_ENTRY_MINOR_VERSION,
        )
    finally:
        await device.disconnect()


async def async_setup_entry(hass: HomeAssistant, entry: TPLinkConfigEntry) -> None:
    """Set up TPLink from a config entry."""
    if CONF_CONNECTION_PARAMETERS not in entry.data and CONF_USERNAME in entry.data:
        await _async_upgrade_legacy_entry(hass, entry)

    host: str = entry.data[CONF_HOST]
    credentials = await get_credentials(hass)
    entry_credentials_hash = entry.data.get(CONF_CREDENTIALS_HASH)
    entry_use_http = entry.data.get(CONF_USES_HTTP, False)
    entry_aes_keys = entry.data.get(CONF_AES_KEYS)
    port_override = entry.data.get(CONF_PORT)

    conn_params: Device.ConnectionParameters | None = None
    if conn_params_dict := entry.data.get(CONF_CONNECTION_PARAMETERS):
        try:
            conn_params = Device.ConnectionParameters.from_dict(conn_params_dict)
        except KasaException, TypeError, ValueError, LookupError:
            _LOGGER.warning(
                "Invalid connection parameters dict for %s: %s", host, conn_params_dict
            )

    client = create_async_tplink_clientsession(hass) if entry_use_http else None
    config = DeviceConfig(
        host,
        timeout=CONNECT_TIMEOUT,
        http_client=client,
        aes_keys=entry_aes_keys,
        port_override=port_override,
    )
    if conn_params:
        config.connection_type = conn_params
    # If we have in memory credentials use them otherwise check for credentials_hash
    if credentials:
        config.credentials = credentials
    elif entry_credentials_hash:
        config.credentials_hash = entry_credentials_hash

    try:
        device: Device = await Device.connect(config=config)
    except AuthenticationError as ex:
        # If the stored credentials_hash was used but doesn't work remove it
        if not credentials and entry_credentials_hash:
            data = {k: v for k, v in entry.data.items() if k != CONF_CREDENTIALS_HASH}
            hass.config_entries.async_update_entry(entry, data=data)
        raise ConfigEntryAuthFailed(
            translation_domain=DOMAIN,
            translation_key="device_authentication",
            translation_placeholders={
                "func": "connect",
                "exc": str(ex),
            },
        ) from ex
    except KasaException as ex:
        # Before giving up, check whether a firmware update moved the device
        # to a different transport (e.g. KLAP -> TPAP) and repair the entry.
        device = await _async_self_repair_connection(
            hass, entry, config, credentials, ex
        )

    device_credentials_hash = device.credentials_hash

    # We not need to update the connection parameters or the use_http here
    # because if they were wrong we would have failed to connect.
    # Discovery will update those if necessary.
    updates: dict[str, Any] = {}
    # Compare with the entry as it is now: self-repair may have changed it.
    if device_credentials_hash and device_credentials_hash != entry.data.get(
        CONF_CREDENTIALS_HASH
    ):
        updates[CONF_CREDENTIALS_HASH] = device_credentials_hash
    if entry_aes_keys != device.config.aes_keys:
        updates[CONF_AES_KEYS] = device.config.aes_keys
    if entry.data.get(CONF_ALIAS) != device.alias:
        updates[CONF_ALIAS] = device.alias
    if entry.data.get(CONF_MODEL) != device.model:
        updates[CONF_MODEL] = device.model
    if updates:
        hass.config_entries.async_update_entry(
            entry,
            data={
                **entry.data,
                **updates,
            },
        )
    found_mac = dr.format_mac(device.mac)
    if found_mac != entry.unique_id:
        # If the mac address of the device does not match the unique_id
        # of the config entry, it likely means the DHCP lease has expired
        # and the device has been assigned a new IP address. We need to
        # wait for the next discovery to find the device at its new address
        # and update the config entry so we do not mix up devices.
        raise ConfigEntryNotReady(
            translation_domain=DOMAIN,
            translation_key="unexpected_device",
            translation_placeholders={
                "host": host,
                # all entries have a unique id
                "expected": cast(str, entry.unique_id),
                "found": found_mac,
            },
        )

    _async_merge_legacy_registry(hass, entry, device)

    parent_coordinator = TPLinkDataUpdateCoordinator(
        hass, device, timedelta(seconds=5), entry
    )

    camera_creds: Credentials | None = None
    if camera_creds_dict := entry.data.get(CONF_CAMERA_CREDENTIALS):
        camera_creds = Credentials(
            camera_creds_dict[CONF_USERNAME], camera_creds_dict[CONF_PASSWORD]
        )
    live_view = entry.data.get(CONF_LIVE_VIEW)

    entry.runtime_data = TPLinkData(parent_coordinator, camera_creds, live_view)

    # Register the parent device before forwarding platforms so child device
    # entities can resolve their via_device_id from it.
    device_registry = dr.async_get(hass)
    device_registry.async_get_or_create(
        config_entry_id=entry.entry_id,
        identifiers={(DOMAIN, device.device_id)},
    )

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)


async def async_unload_entry(hass: HomeAssistant, entry: TPLinkConfigEntry) -> None:
    """Unload a config entry."""
    data = entry.runtime_data
    device = data.parent_coordinator.device
    try:
        await hass.config_entries.async_unload_platforms_or_raise(entry, PLATFORMS)
    finally:
        await device.protocol.close()


def legacy_device_id(device: Device) -> str:
    """Convert the device id so it matches what was used in the original version."""
    device_id: str = device.device_id
    # Plugs are prefixed with the mac in python-kasa but not
    # in pyHS100 so we need to strip off the mac
    if "_" not in device_id:
        return device_id
    return device_id.split("_")[1]


def get_device_name(device: Device, parent: Device | None = None) -> str | None:
    """Get a name for the device. alias can be none on some devices."""
    if device.alias:
        return device.alias
    # Return the child device type with an index if there's more than one child device
    # of the same type. i.e. Devices like the ks240 with one child of each type
    # skip the suffix
    if parent:
        devices = [
            child.device_id
            for child in parent.children
            if child.device_type is device.device_type
        ]
        suffix = f" {devices.index(device.device_id) + 1}" if len(devices) > 1 else ""
        return f"{device.device_type.value.capitalize()}{suffix}"
    return None


async def get_credentials(hass: HomeAssistant) -> Credentials | None:
    """Retrieve the credentials from hass data."""
    if DOMAIN in hass.data and CONF_AUTHENTICATION in hass.data[DOMAIN]:
        auth = hass.data[DOMAIN][CONF_AUTHENTICATION]
        return Credentials(auth[CONF_USERNAME], auth[CONF_PASSWORD])

    return None


async def set_credentials(hass: HomeAssistant, username: str, password: str) -> None:
    """Save the credentials to HASS data."""
    hass.data.setdefault(DOMAIN, {})[CONF_AUTHENTICATION] = {
        CONF_USERNAME: username,
        CONF_PASSWORD: password,
    }


def mac_alias(mac: str) -> str:
    """Convert a MAC address to a short address for the UI."""
    return mac.replace(":", "")[-4:].upper()


def _mac_connection_or_none(device: dr.DeviceEntry) -> str | None:
    return next(
        (
            conn
            for type_, conn in device.connections
            if type_ == dr.CONNECTION_NETWORK_MAC
        ),
        None,
    )


def _device_id_is_mac_or_none(mac: str, device_ids: Iterable[str]) -> str | None:
    # Previously only iot devices had child devices and iot devices use
    # the upper and lcase MAC addresses as device_id so match on case
    # insensitive mac address as the parent device.
    upper_mac = mac.upper()
    return next(
        (device_id for device_id in device_ids if device_id.upper() == upper_mac),
        None,
    )


async def async_migrate_entry(
    hass: HomeAssistant, config_entry: TPLinkConfigEntry
) -> None:
    """Migrate old entry."""
    entry_version = config_entry.version
    entry_minor_version = config_entry.minor_version
    # having a condition to check for the current version allows
    # tests to be written per migration step.
    config_flow_minor_version = CONF_CONFIG_ENTRY_MINOR_VERSION

    new_minor_version = 3
    if (
        entry_version == 1
        and entry_minor_version < new_minor_version <= config_flow_minor_version
    ):
        _LOGGER.debug(
            "Migrating from version %s.%s", entry_version, entry_minor_version
        )
        # Previously entities on child devices added themselves to the parent
        # device and set their device id as identifiers along with mac
        # as a connection which creates a single device entry linked by all
        # identifiers. Now we create separate devices connected with via_device
        # so the identifier linkage must be removed otherwise the devices will
        # always be linked into one device.
        dev_reg = dr.async_get(hass)
        for device in dr.async_entries_for_config_entry(dev_reg, config_entry.entry_id):
            original_identifiers = device.identifiers
            # Get only the tplink identifier, could be tapo or other integrations.
            tplink_identifiers = [
                ident[1] for ident in original_identifiers if ident[0] == DOMAIN
            ]
            # Nothing to fix if there's only one identifier. mac connection
            # should never be none but if it is there's no problem.
            if len(tplink_identifiers) <= 1 or not (
                mac := _mac_connection_or_none(device)
            ):
                continue
            if not (
                tplink_parent_device_id := _device_id_is_mac_or_none(
                    mac, tplink_identifiers
                )
            ):
                # No match on mac so raise an error.
                _LOGGER.error(
                    "Unable to replace identifiers for device %s (%s): %s",
                    device.name,
                    device.model,
                    device.identifiers,
                )
                continue
            # Retain any identifiers for other domains
            new_identifiers = {
                ident for ident in device.identifiers if ident[0] != DOMAIN
            }
            new_identifiers.add((DOMAIN, tplink_parent_device_id))
            dev_reg.async_update_device(device.id, new_identifiers=new_identifiers)
            _LOGGER.debug(
                "Replaced identifiers for device %s (%s): %s with: %s",
                device.name,
                device.model,
                original_identifiers,
                new_identifiers,
            )

        hass.config_entries.async_update_entry(
            config_entry, minor_version=new_minor_version
        )

        _LOGGER.debug(
            "Migration to version %s.%s complete", entry_version, new_minor_version
        )

    new_minor_version = 4
    if (
        entry_version == 1
        and entry_minor_version < new_minor_version <= config_flow_minor_version
    ):
        # credentials_hash stored in the device_config should be moved to data.
        updates: dict[str, Any] = {}
        if config_dict := config_entry.data.get(CONF_DEVICE_CONFIG):
            assert isinstance(config_dict, dict)
            if credentials_hash := config_dict.pop(CONF_CREDENTIALS_HASH, None):
                updates[CONF_CREDENTIALS_HASH] = credentials_hash
                updates[CONF_DEVICE_CONFIG] = config_dict
        hass.config_entries.async_update_entry(
            config_entry,
            data={
                **config_entry.data,
                **updates,
            },
            minor_version=new_minor_version,
        )
        _LOGGER.debug(
            "Migration to version %s.%s complete", entry_version, new_minor_version
        )

    new_minor_version = 5
    if (
        entry_version == 1
        and entry_minor_version < new_minor_version <= config_flow_minor_version
    ):
        # complete device config no longer to be stored, only required
        # attributes like connection parameters and aes_keys
        updates = {}
        entry_data = {
            k: v for k, v in config_entry.data.items() if k != CONF_DEVICE_CONFIG
        }
        if config_dict := config_entry.data.get(CONF_DEVICE_CONFIG):
            assert isinstance(config_dict, dict)
            if connection_parameters := config_dict.get("connection_type"):
                updates[CONF_CONNECTION_PARAMETERS] = connection_parameters
            if (use_http := config_dict.get(CONF_USES_HTTP)) is not None:
                updates[CONF_USES_HTTP] = use_http
        hass.config_entries.async_update_entry(
            config_entry,
            data={
                **entry_data,
                **updates,
            },
            minor_version=new_minor_version,
        )
        _LOGGER.debug(
            "Migration to version %s.%s complete", entry_version, new_minor_version
        )
