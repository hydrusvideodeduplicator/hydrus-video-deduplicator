#!/usr/bin/env bash

Command=(python -m hydrusvideodeduplicator)

# These options are read directly from the environment by the program, so they aren't added to the command:
# - HYDRUS_API_KEY: Don't add it here or it will be printed below.
# - HYDRUS_QUERY: JSON array, e.g. ["system:archive", "character:batman"]
# - HYDRUS_LOCAL_FILE_SERVICE_KEYS: JSON array
# - REQUESTS_CA_BUNDLE: Path to the TLS cert. Same as --verify-cert

[[ -n "${HYDRUS_API_URL}" ]] && Command+=("--api-url=${HYDRUS_API_URL}")

[[ -n "${SIMILARITY_THRESHOLD}" ]] && Command+=("--threshold=${SIMILARITY_THRESHOLD}")

[[ -n "${JOB_COUNT}" ]] && Command+=("--job-count=${JOB_COUNT}")

[[ -n "${FAILED_PAGE_NAME}" ]] && Command+=("--failed-page-name=${FAILED_PAGE_NAME}")

[[ -n "${DEDUP_DATABASE_DIR}" ]] && Command+=("--dedup-database-dir=${DEDUP_DATABASE_DIR}") # you probably don't want to do this inside docker...

[[ ${SKIP_HASHING} = "true" ]] && Command+=(--skip-hashing) || Command+=(--no-skip-hashing)

[[ ${CLEAR_SEARCH_TREE} = "true" ]] && Command+=(--clear-search-tree) || Command+=(--no-clear-search-tree)

[[ ${CLEAR_SEARCH_CACHE} = "true" ]] && Command+=(--clear-search-cache) || Command+=(--no-clear-search-cache)

[[ ${VERBOSE} = "true" ]] && Command+=(--verbose) || Command+=(--no-verbose)

[[ ${DEBUG} = "true" ]] && Command+=(--debug) || Command+=(--no-debug)

echo "${Command[*]}"
"${Command[@]}"
