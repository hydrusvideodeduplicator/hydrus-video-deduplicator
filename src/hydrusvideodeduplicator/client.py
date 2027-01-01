from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable
    from typing import TypeAlias

    FileServiceKeys: TypeAlias = list[str]

from urllib3.connection import NewConnectionError

import hydrusvideodeduplicator.hydrus_api as hydrus_api
import hydrusvideodeduplicator.hydrus_api.utils as hydrus_api_utils

QUERY_EXAMPLES_URL = "https://hydrusnetwork.github.io/hydrus/developer_api.html#get_files_search_files"


class ClientAPIException(Exception):
    """Base exception for HVDClient failures."""

    def __init__(self, pretty_msg: str = "", real_msg: str = ""):
        super().__init__(real_msg)
        self.pretty_msg = pretty_msg


class FailedHVDClientConnection(ClientAPIException):
    """Raise for when HVDClient fails to connect."""


class InsufficientPermissions(ClientAPIException):
    """Raise for when Hydrus API key permissions are insufficient."""


class InvalidQuery(ClientAPIException):
    """Raise for when Hydrus doesn't understand a search query."""


def get_hydrus_error_message(exc: hydrus_api.APIError) -> str:
    """Get only the human-readable part of a Hydrus API error, or the whole response if there isn't one."""
    try:
        return str(exc.response.json()["error"])
    except (ValueError, KeyError, TypeError):
        return str(exc)


class HVDClient:
    _log = logging.getLogger("HVDClient")
    _log.setLevel(logging.INFO)

    def __init__(
        self,
        file_service_keys: FileServiceKeys | None,
        api_url: str,
        access_key: str,
        verify_cert: str | None,  # None means do not verify SSL.
    ):
        # The cert is only used for https.
        if verify_cert and api_url.lower().startswith("https") and not Path(verify_cert).exists():
            raise ClientAPIException(
                "TLS cert not found. Check the path set by '--verify-cert' or 'REQUESTS_CA_BUNDLE'.",
                f"There is no file or directory at '{verify_cert}'.",
            )

        self.client = hydrus_api.Client(access_key=access_key, api_url=api_url, verify_cert=verify_cert)
        self.file_service_keys = (
            [key for key in file_service_keys if key.strip()]
            if (file_service_keys and file_service_keys is not None)
            else self.get_default_file_service_keys()
        )
        self.verify_file_service_keys()

    def get_potential_duplicate_count_hydrus(self) -> int:
        return self.client.get_potentials_count(file_service_keys=self.file_service_keys)["potential_duplicates_count"]

    def get_default_file_service_keys(self) -> FileServiceKeys:
        services = self.client.get_services()

        # Set the file service keys to be used for hashing
        # Default is "all local files"
        file_service_keys = [services["all_local_files"][0]["service_key"]]
        return file_service_keys

    def verify_file_service_keys(self) -> None:
        """
        Verify that the supplied file service keys are valid keys for local file services.

        Throws ClientAPIException if any are not.
        """
        valid_service_types = [
            hydrus_api.ServiceType.ALL_LOCAL_FILES,
            hydrus_api.ServiceType.FILE_DOMAIN,
        ]
        services = self.client.get_services()

        for file_service_key in self.file_service_keys:
            file_service = services["services"].get(file_service_key)
            if file_service is None:
                raise ClientAPIException(
                    "Invalid file service key. Copy the key from Hydrus. "
                    "(hint: services -> review -> copy service key)",
                    f"There is no service in Hydrus with the key '{file_service_key}'.",
                )

            service_type = file_service.get("type")
            if service_type not in valid_service_types:
                raise ClientAPIException(
                    "Invalid file service key. It must be for a local file service, e.g. 'my files'.",
                    f"The service with the key '{file_service_key}' is not a local file service.",
                )

    def get_hydrus_api_version(self) -> str:
        api_version_req = self.client.get_api_version()
        if "version" not in api_version_req:
            raise ClientAPIException(
                "'version' is not in the Hydrus API version response. Something is terribly wrong."
            )
        return api_version_req["version"]

    def get_api_version(self) -> int:
        """Get the API version of the API module used to connect to Hydrus."""
        return self.client.VERSION

    def verify_permissions(self):
        """
        Verify API permissions. Throws InsufficientPermissions if permissions are insufficient, otherwise nothing.

        Throws ClientAPIException on Hydrus API failure.
        """
        try:
            permissions = hydrus_api_utils.verify_permissions(self.client, hydrus_api.utils.Permission)
        except hydrus_api.HydrusAPIException as exc:
            raise ClientAPIException("An error has occurred while trying to verify permissions.", str(exc))

        if not permissions:
            raise ClientAPIException("Insufficient Hydrus permissions.")

    def get_video_hashes(self, search_tags: Iterable[str]) -> Iterable[str]:
        """
        Get video hashes from Hydrus from a list of search tags.

        Get video hashes that have the given search tags.

        Throws InvalidQuery if Hydrus can't understand the search tags.
        """
        try:
            all_video_hashes = self.client.search_files(
                tags=search_tags,
                file_service_keys=self.file_service_keys,
                file_sort_type=hydrus_api.FileSortType.FILE_SIZE,
                return_hashes=True,
                file_sort_asc=True,
                return_file_ids=False,
            )["hashes"]
        except hydrus_api.MissingParameter as exc:  # Any "bad request" response.
            error = get_hydrus_error_message(exc)
            raise InvalidQuery(
                f"Invalid Hydrus query: {error}\n"
                f"Check it for typos. See these query examples in the Hydrus docs: {QUERY_EXAMPLES_URL}",
                error,
            ) from exc
        return all_video_hashes

    def reset_potential_duplicates(self, file_hashes: Iterable[str]):
        """
        Remove the potential duplicate status for the provided file hashes in Hydrus.
        """
        self.client.remove_potentials(hashes=file_hashes)


def create_client(*args) -> HVDClient:
    """
    Try to create a client and connect to Hydrus.

    Throws FailedHVDClientConnection on failure.

    TODO: Try to connect with https first and then fallback to http with a strong warning (GH #58)
    """
    connection_failed = True
    try:
        hvdclient = HVDClient(*args)
    except hydrus_api.InsufficientAccess as exc:
        pretty_msg = "Invalid Hydrus API key."
        real_msg = str(exc)
    except hydrus_api.DatabaseLocked as exc:
        pretty_msg = "Hydrus database is locked. Try again later."
        real_msg = str(exc)
    except hydrus_api.ServerError as exc:
        pretty_msg = "Unknown Server Error."
        real_msg = str(exc)
    except hydrus_api.APIError as exc:
        pretty_msg = "API Error"
        real_msg = str(exc)
    except (NewConnectionError, hydrus_api.ConnectionError, hydrus_api.HydrusAPIException) as exc:
        # Probably SSL error
        if "SSL" in str(exc):
            pretty_msg = "Failed to connect to Hydrus. SSL certificate verification failed."
        # Probably tried using http instead of https when client is https
        elif "Connection aborted" in str(exc):
            pretty_msg = "Failed to connect to Hydrus.\nDoes your Hydrus Client API 'use https' setting match your API URL? (hint: services -> manage services -> client api -> use https)"  # noqa: E501
        elif "Connection refused" in str(exc) or "Max retries exceeded with url" in str(exc):
            pretty_msg = """Failed to connect to Hydrus.
Is your Hydrus instance running?
Is the client API enabled? (hint: services -> manage services -> client api)
Is your port correct? (hint: default is 45869)
            """
        else:
            pretty_msg = "Failed to connect to Hydrus. Unknown exception occurred."
        real_msg = str(exc)
    else:
        connection_failed = False

    if connection_failed:
        raise FailedHVDClientConnection(pretty_msg, real_msg)

    return hvdclient
