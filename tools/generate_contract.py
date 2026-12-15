#!/usr/bin/env python3
"""
Deterministically generate the KOSync protocol contract — for BOTH the
production code and the Grimmory test double — from the ACTUAL source code
of ALL FOUR pinned public counterparties:

  1. Grimmory (upstream server):
     grimmory-tools/grimmory @ 9b7772ce139f526640edd8cfd61bc5fe3b2c45f9
  2. KOReader (reference client):
     koreader/koreader @ fa594c68ebcac8241264623a3eae1ecef42f7c17
  3. Reference koreader-sync-server (reference KOSync protocol):
     koreader/koreader-sync-server @ 46ef6b84a3930b3f0265efac74899f2256c158f1
  4. Kobalt (on-device Boox reader client):
     nicoverbruggen/kobalt @ 288a2bdb7bb4019a6ee005e9c461b4933c4aa8cc

Why this exists (see POSTMORTEM.md): v0.1.0's tests verified the app against
a hand-written mock that encoded the app's own assumptions about the KOSync
protocol, so two auth bugs shipped behind a green suite. The guard for that
CLASS of bug is to make drift structurally impossible where feasible:

1. Every extractable generic protocol wire constant the PRODUCTION code uses
   — endpoint paths, header names, progress DTO field names, auth user field,
   PLUS the client/reference-server Accept value, auth OK body, user-create
   success status, and healthcheck route/body — is generated into
   `app/src/main/.../GeneratedKosyncContract.kt` and referenced by production
   code. There is no hand-written second copy to drift, and ZERO server-brand
   route prefixes or HTML titles enter production code (see POSTMORTEM.md v0.1.3).
2. Counterparty consistency is cross-checked at generation time: headers,
   routes, Accept value, auth response fields, and PUT-acknowledgement
   fields extracted from Grimmory, KOReader, koreader-sync-server, and
   Kobalt must agree, or the generator exits non-zero.
3. The test double (`GrimmoryContract.kt` + `GrimmoryStubDispatcher`) is
   generated from the same extraction, so tests verify the app against the
   counterparty's contract, not the app's assumptions.

If any counterparty changes an extracted behaviour, regenerating changes the
generated files and CI (`--check`) or contract tests fail loudly. If an
expected pattern is NOT FOUND in a source file, this script exits non-zero
and generates nothing: a loud failure, never a silent fallback to stale
assumptions.

Usage:
    python3 tools/generate_contract.py [--ref <grimmory-ref>] [--check]

    --ref    Grimmory git ref to extract from (default: pinned commit below).
    --check  Generate in memory and diff against the committed files;
             exit non-zero if any differ (used by CI to prove the committed
             contract is exactly what the pinned sources produce).

Network discipline: every fetch has a per-call timeout, an overall deadline,
and exponential-backoff retries with jitter for transient failures; each
retry re-resolves the endpoint (fresh connection) rather than pinning a
cached address.
"""

import hashlib
import json
import os
import random
import re
import sys
import time
import urllib.request

GRIMMORY_REPO = "grimmory-tools/grimmory"
GRIMMORY_PINNED_REF = "9b7772ce139f526640edd8cfd61bc5fe3b2c45f9"

KOREADER_REPO = "koreader/koreader"
KOREADER_PINNED_REF = "fa594c68ebcac8241264623a3eae1ecef42f7c17"

SYNC_SERVER_REPO = "koreader/koreader-sync-server"
SYNC_SERVER_PINNED_REF = "46ef6b84a3930b3f0265efac74899f2256c158f1"

KOBALT_REPO = "nicoverbruggen/kobalt"
KOBALT_PINNED_REF = "288a2bdb7bb4019a6ee005e9c461b4933c4aa8cc"

RAW_BASE = "https://raw.githubusercontent.com/{repo}/{ref}"

GRIMMORY_FILES = {
    "controller": "backend/src/main/java/org/booklore/controller/KoreaderController.java",
    "service": "backend/src/main/java/org/booklore/service/koreader/KoreaderService.java",
    "user_service": "backend/src/main/java/org/booklore/service/koreader/KoreaderUserService.java",
    "md5_util": "backend/src/main/java/org/booklore/util/Md5Util.java",
    "auth_filter": "backend/src/main/java/org/booklore/config/security/filter/KoreaderAuthFilter.java",
    "auth_check_filter": "backend/src/main/java/org/booklore/config/security/filter/AuthenticationCheckFilter.java",
    "security_config": "backend/src/main/java/org/booklore/config/security/SecurityConfig.java",
    "progress_dto": "backend/src/main/java/org/booklore/model/dto/progress/KoreaderProgress.java",
    "application_yaml": "backend/src/main/resources/application.yaml",
    "build_gradle": "backend/build.gradle.kts",
    "index_html": "frontend/src/index.html",
}

KOREADER_FILES = {
    "client": "plugins/kosync.koplugin/KOSyncClient.lua",
    "api_spec": "plugins/kosync.koplugin/api.json",
    "main": "plugins/kosync.koplugin/main.lua",
}

SYNC_SERVER_FILES = {
    "routes": "config/routes.lua",
    "controller": "app/controllers/1/syncs_controller.lua",
}

KOBALT_FILES = {
    "kosync": "src/sync/kosync.cpp",
    "transport": "src/sync/kosync_transport.cpp",
    "progress": "src/sync/kosync_progress.cpp",
    "navigator": "src/reading/document_navigator.cpp",
    "reading_progress": "src/reading/reading_progress.cpp",
    "android_worker": "src/hosts/android/app/src/org/kobalt/android/KosyncWork.java",
}

# Test-only fixture account. The stub "stores" MD5(fixture password) exactly
# the way Grimmory's KoreaderUserService stores MD5(rawPassword), so tests
# exercise the real derivation on both sides.
FIXTURE_USERNAME = "contract-user"
FIXTURE_PASSWORD = "grimmory-contract-fixture"

OUTPUTS = {
    "prod": "app/src/main/java/com/booxkosync/bridge/kosync/GeneratedKosyncContract.kt",
    "test": "app/src/test/java/com/booxkosync/bridge/contract/GrimmoryContract.kt",
}

PER_CALL_TIMEOUT_S = 20
OVERALL_DEADLINE_S = 180
MAX_ATTEMPTS = 4


def fetch(url: str, deadline: float) -> str:
    """Fetch with per-call timeout, overall deadline, backoff + jitter retries."""
    last_error: Exception | None = None
    for attempt in range(MAX_ATTEMPTS):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "boox-kosync-bridge-contract-generator"}
            )
            with urllib.request.urlopen(req, timeout=min(PER_CALL_TIMEOUT_S, remaining)) as resp:
                return resp.read().decode("utf-8")
        except Exception as exc:  # transient network failure: retry with backoff
            last_error = exc
            if attempt + 1 < MAX_ATTEMPTS:
                backoff = min(2 ** attempt, 8) + random.uniform(0, 0.5)
                time.sleep(min(backoff, max(0.0, deadline - time.monotonic())))
    raise SystemExit(f"ERROR: failed to fetch {url} after {MAX_ATTEMPTS} attempts: {last_error}")


def _fail(what: str, pattern: str) -> SystemExit:
    return SystemExit(
        f"ERROR: contract extraction FAILED — could not find {what} "
        f"(pattern: {pattern!r}). Counterparty source has changed shape; "
        "the contract must be re-derived by a human, not guessed."
    )


def extract(pattern: str, text: str, what: str, flags: int = 0) -> str:
    m = re.search(pattern, text, flags)
    if not m:
        raise _fail(what, pattern)
    return m.group(1)


def extract_groups(pattern: str, text: str, what: str, flags: int = 0) -> tuple[str, ...]:
    m = re.search(pattern, text, flags)
    if not m:
        raise _fail(what, pattern)
    return m.groups()


def extract_brace_block(pattern: str, text: str, what: str, flags: int = 0) -> str:
    """Match a header ending just before or at '{', then return the brace-balanced body."""
    m = re.search(pattern, text, flags)
    if not m:
        raise _fail(what, pattern)
    open_idx = text.find("{", m.end() - 1)
    if open_idx < 0:
        raise _fail(what, pattern)
    depth = 0
    in_str: str | None = None
    escaped = False
    for i in range(open_idx, len(text)):
        ch = text[i]
        if in_str is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_str:
                in_str = None
            continue
        if ch in ('"', "'"):
            in_str = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[open_idx + 1 : i]
    raise _fail(f"{what} (unterminated brace block)", pattern)


def require_pattern(pattern: str, text: str, what: str, flags: int = 0) -> None:
    if not re.search(pattern, text, flags):
        raise _fail(what, pattern)


def require(needle: str, text: str, what: str) -> None:
    if needle not in text:
        raise SystemExit(
            f"ERROR: contract extraction FAILED — expected {what} "
            f"({needle!r}) not present in counterparty source."
        )


def require_equal(actual: object, expected: object, what: str) -> None:
    if actual != expected:
        raise SystemExit(
            f"ERROR: cross-counterparty contract mismatch for {what}: "
            f"got {actual!r}, expected {expected!r}."
        )


def kotlin_escape(s: str) -> str:
    return s.replace("\\", "\\\\").replace('"', '\\"')


def strip_json_trailing_commas(raw: str) -> str:
    # KOReader's api.json uses Lua-friendly trailing commas.
    return re.sub(r",(\s*[\]}])", r"\1", raw)


def main() -> int:
    grimmory_ref = GRIMMORY_PINNED_REF
    check_only = False
    args = sys.argv[1:]
    while args:
        arg = args.pop(0)
        if arg == "--ref":
            grimmory_ref = args.pop(0)
        elif arg == "--check":
            check_only = True
        else:
            raise SystemExit(f"ERROR: unknown argument {arg!r}")

    deadline = time.monotonic() + OVERALL_DEADLINE_S

    def fetch_repo(repo: str, ref: str, files: dict[str, str]) -> dict[str, str]:
        base = RAW_BASE.format(repo=repo, ref=ref)
        return {name: fetch(f"{base}/{path}", deadline) for name, path in files.items()}

    g = fetch_repo(GRIMMORY_REPO, grimmory_ref, GRIMMORY_FILES)
    kr = fetch_repo(KOREADER_REPO, KOREADER_PINNED_REF, KOREADER_FILES)
    ref_srv = fetch_repo(SYNC_SERVER_REPO, SYNC_SERVER_PINNED_REF, SYNC_SERVER_FILES)
    kb = fetch_repo(KOBALT_REPO, KOBALT_PINNED_REF, KOBALT_FILES)

    # =========================================================================
    # 1. Extract upstream server contract from Grimmory
    # =========================================================================
    route_prefix = extract(
        r'@RequestMapping\("([^"]+)"\)',
        g["controller"],
        "Grimmory KoreaderController @RequestMapping route prefix",
    )
    auth_path = extract(
        r'@GetMapping\("([^"]+)"\)\s+public\s+[^{]+\bauthorizeUser\(',
        g["controller"],
        "Grimmory GET authorizeUser mapping",
        re.DOTALL,
    )
    create_path = extract(
        r'@PostMapping\("([^"]+)"\)\s+public\s+[^{]+\bcreateUser\(',
        g["controller"],
        "Grimmory POST createUser mapping",
        re.DOTALL,
    )
    create_body_block = extract_brace_block(
        r'public\s+ResponseEntity<\?>\s+createUser\([^{]+\{',
        g["controller"],
        "Grimmory createUser method body",
        re.DOTALL,
    )
    require("HttpStatus.FORBIDDEN", create_body_block, "Grimmory createUser returning 403 FORBIDDEN")
    create_status = 403
    create_error = extract(
        r'Map\.of\("error",\s*"([^"]+)"\)',
        create_body_block,
        "Grimmory createUser error body",
    )
    progress_get_template = extract(
        r'@GetMapping\("([^"]+)"\)\s+public\s+[^{]+\bgetProgress\(',
        g["controller"],
        "Grimmory GET getProgress mapping",
        re.DOTALL,
    )
    if "{bookHash}" not in progress_get_template:
        raise _fail("Grimmory {bookHash} placeholder in getProgress mapping", "{bookHash}")
    progress_put_path = extract(
        r'@PutMapping\("([^"]+)"\)\s+public\s+[^{]+\bupdateProgress\(',
        g["controller"],
        "Grimmory PUT updateProgress mapping",
        re.DOTALL,
    )
    update_body_block = extract_brace_block(
        r'public\s+ResponseEntity<\?>\s+updateProgress\([^{]+\{',
        g["controller"],
        "Grimmory updateProgress method body",
        re.DOTALL,
    )
    progress_status_value = extract(
        r'Map\.of\("status",\s*"([^"]+)"\)',
        update_body_block,
        "Grimmory updateProgress success status body",
    )

    # Authorize response body key + auth vs sync-checked auth separation
    auth_service_block = extract_brace_block(
        r'public\s+ResponseEntity<Map<String,\s*String>>\s+authorizeUser\(\)\s*\{',
        g["service"],
        "Grimmory KoreaderService.authorizeUser body",
        re.DOTALL,
    )
    require("getAuthDetails()", auth_service_block, "authorizeUser using non-sync-checked getAuthDetails()")
    if "getAuthDetailsWithSyncCheck()" in auth_service_block:
        raise SystemExit("ERROR: Grimmory authorizeUser unexpectedly gates on syncEnabled")
    auth_user_field = extract(
        r'Map\.of\("([^"]+)",\s*authDetails\.getUsername\(\)\)',
        auth_service_block,
        "Grimmory authorizeUser response key",
    )

    get_progress_block = extract_brace_block(
        r'public\s+KoreaderProgress\s+getProgress\([^{]+\{',
        g["service"],
        "Grimmory getProgress body",
        re.DOTALL,
    )
    require("getAuthDetailsWithSyncCheck()", get_progress_block, "Grimmory getProgress gating on syncEnabled")
    save_progress_block = extract_brace_block(
        r'public\s+void\s+saveProgress\([^{]+\{',
        g["service"],
        "Grimmory saveProgress body",
        re.DOTALL,
    )
    require("getAuthDetailsWithSyncCheck()", save_progress_block, "Grimmory saveProgress gating on syncEnabled")
    ensure_sync_block = extract_brace_block(
        r'private\s+void\s+ensureSyncEnabled\([^{]+\{',
        g["service"],
        "Grimmory ensureSyncEnabled method",
        re.DOTALL,
    )
    require("ApiError.GENERIC_UNAUTHORIZED", ensure_sync_block, "ensureSyncEnabled throwing 401 GENERIC_UNAUTHORIZED")
    find_user_progress_block = extract_brace_block(
        r'private\s+UserBookProgressEntity\s+findUserProgress\([^{]+\{',
        g["service"],
        "Grimmory findUserProgress method",
        re.DOTALL,
    )
    no_progress_message = extract(
        r'GENERIC_NOT_FOUND\.createException\("([^"]+)"\)',
        find_user_progress_block,
        "Grimmory findUserProgress 404 message",
    )
    find_book_block = extract_brace_block(
        r'private\s+BookEntity\s+findBookByHash\([^{]+\{',
        g["service"],
        "Grimmory findBookByHash method",
        re.DOTALL,
    )
    require("GENERIC_NOT_FOUND.createException(", find_book_block, "Grimmory findBookByHash throwing 404 GENERIC_NOT_FOUND")

    # Progress DTO field names in declaration order (Jackson serializes @Data fields verbatim)
    dto_fields = re.findall(
        r'private\s+(?:Long|String|Float|Integer|Double)\s+(\w+)\s*;',
        g["progress_dto"],
    )
    if len(dto_fields) < 4:
        raise _fail("Grimmory KoreaderProgress DTO fields", "private <type> <name>;")
    for expected_field in ("document", "percentage", "progress", "timestamp"):
        if expected_field not in dto_fields:
            raise _fail(f"Grimmory KoreaderProgress DTO field {expected_field!r}", "private <type> <name>;")

    # Grimmory metadata / unknown-field disposition on PUT and GET:
    # 1. KoreaderProgress has no metadata field and no @JsonIgnoreProperties(ignoreUnknown = false).
    # 2. Spring Boot 4 + Jackson 3 (tools.jackson.core:jackson-databind) defaults
    #    DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES to false, and application.yaml
    #    does not enable fail-on-unknown-properties: true -> unknown PUT fields (including
    #    optional "metadata") are accepted and silently ignored on PUT.
    # 3. KoreaderController.getProgress returns ResponseEntity<KoreaderProgress> assembled by
    #    KoreaderService.getProgress via KoreaderProgress.builder() -> GET emits strictly dto_fields.
    require(
        'tools.jackson.core:jackson-databind',
        g["build_gradle"],
        "Grimmory using Jackson 3 databind (FAIL_ON_UNKNOWN_PROPERTIES defaults to false)",
    )
    if re.search(r'fail-on-unknown-properties\s*:\s*true', g["application_yaml"], re.IGNORECASE):
        raise SystemExit(
            "ERROR: Grimmory application.yaml enabled fail-on-unknown-properties: true; "
            "metadata pass-through contract must be re-evaluated."
        )
    if re.search(r'ignoreUnknown\s*=\s*false', g["progress_dto"]):
        raise SystemExit(
            "ERROR: Grimmory KoreaderProgress set @JsonIgnoreProperties(ignoreUnknown = false); "
            "metadata pass-through contract must be re-evaluated."
        )
    require(
        "return KoreaderProgress.builder()",
        get_progress_block,
        "Grimmory getProgress building KoreaderProgress DTO exclusively",
    )
    grimmory_accepts_unknown_put_fields = True
    grimmory_stores_metadata = "metadata" in dto_fields
    grimmory_get_emits_metadata = "metadata" in dto_fields
    require_equal(grimmory_stores_metadata, False, "Grimmory KoreaderProgress metadata field absence")

    # Credential derivation + Spring Security filter chain
    require("Md5Util.md5Hex(rawPassword)", g["user_service"], "Grimmory storing Md5Util.md5Hex(rawPassword)")
    require("setPasswordMD5(md5Password)", g["user_service"], "Grimmory saving passwordMD5")
    require('MessageDigest.getInstance("MD5")', g["md5_util"], "Grimmory Md5Util using MD5")
    require("StandardCharsets.UTF_8", g["md5_util"], "Grimmory Md5Util using UTF-8")
    require('"%02x"', g["md5_util"], "Grimmory Md5Util formatting lowercase hex (%02x)")

    header_user = extract(
        r'String username = request\.getHeader\("([^"]+)"\)',
        g["auth_filter"],
        "Grimmory KoreaderAuthFilter username header",
    )
    header_key = extract(
        r'String key = request\.getHeader\("([^"]+)"\)',
        g["auth_filter"],
        "Grimmory KoreaderAuthFilter key header",
    )
    require("HexFormat.of().parseHex", g["auth_filter"], "Grimmory auth filter hex-decoding x-auth-key")
    require("MessageDigest.isEqual", g["auth_filter"], "Grimmory auth filter constant-time byte compare")

    security_chain_block = extract_brace_block(
        r'koreaderSecurityChain\([^{]+\{',
        g["security_config"],
        "Grimmory koreaderSecurityChain configuration",
        re.DOTALL,
    )
    require(f'.securityMatcher("{route_prefix}/**")', security_chain_block, "koreaderSecurityChain matching route prefix")
    require("koreaderAuthFilter", security_chain_block, "koreaderSecurityChain installing KoreaderAuthFilter")
    require("authenticationCheckFilter", security_chain_block, "koreaderSecurityChain installing AuthenticationCheckFilter")
    require("HttpServletResponse.SC_UNAUTHORIZED", g["auth_check_filter"], "AuthenticationCheckFilter sending 401")

    # Grimmory HTML root title (TEST FIXTURE ONLY — never emitted to production
    # code; models Grimmory's SPA HTML fallback in GrimmoryStubDispatcher so
    # tests verify the app performs zero discovery probes or URL rewrites).
    grimmory_html_title = extract(
        r'<title>\s*([^<]+?)\s*</title>',
        g["index_html"],
        "Grimmory frontend index.html <title>",
    )
    # Verify jwtApiSecurityChain guards /api/** (explains why entering
    # /api, /api/v1, or /api/v1/koreader returns a deceptive 401 instead of 404).
    jwt_chain_block = extract_brace_block(
        r'jwtApiSecurityChain\([^{]+\{',
        g["security_config"],
        "Grimmory jwtApiSecurityChain configuration",
        re.DOTALL,
    )
    require('"/api/**"', jwt_chain_block, "Grimmory jwtApiSecurityChain matching /api/**")
    require("jwtAuthenticationFilter", jwt_chain_block, "Grimmory jwtApiSecurityChain using JWT filter")
    require("authenticationCheckFilter", jwt_chain_block, "Grimmory jwtApiSecurityChain using AuthenticationCheckFilter")

    # =========================================================================
    # 2. Extract & cross-check KOReader reference client contract
    # =========================================================================
    accept_v1 = extract(
        r'req\.headers\["accept"\]\s*=\s*"([^"]+)"',
        kr["client"],
        "KOReader KOSyncClient Accept header",
    )
    kr_header_user = extract(
        r'req\.headers\["([^"]+)"\]\s*=\s*args\.username',
        kr["client"],
        "KOReader KOSyncClient username header",
    )
    kr_header_key = extract(
        r'req\.headers\["([^"]+)"\]\s*=\s*args\.userkey',
        kr["client"],
        "KOReader KOSyncClient key header",
    )
    require_equal(kr_header_user, header_user, "username header (KOReader vs Grimmory)")
    require_equal(kr_header_key, header_key, "key header (KOReader vs Grimmory)")

    create_success_status = int(extract(
        r'function KOSyncClient:register\b.*?return\s+res\.status\s*==\s*(\d+)',
        kr["client"],
        "KOReader KOSyncClient:register expected HTTP status",
        re.DOTALL,
    ))
    require_pattern(
        r'function KOSyncClient:authorize\b.*?return\s+res\.status\s*==\s*200',
        kr["client"],
        "KOReader KOSyncClient:authorize expecting HTTP 200",
        re.DOTALL,
    )
    require_pattern(
        r'function KOSyncClient:update_progress\b.*?res\.status\s*==\s*200',
        kr["client"],
        "KOReader KOSyncClient:update_progress expecting HTTP 200",
        re.DOTALL,
    )
    require_pattern(
        r'function KOSyncClient:get_progress\b.*?res\.status\s*==\s*200',
        kr["client"],
        "KOReader KOSyncClient:get_progress expecting HTTP 200",
        re.DOTALL,
    )

    api_spec = json.loads(strip_json_trailing_commas(kr["api_spec"]))
    methods = api_spec["methods"]
    require_equal(methods["authorize"]["path"], auth_path, "auth path (KOReader api.json vs Grimmory)")
    require_equal(methods["register"]["path"], create_path, "create path (KOReader api.json vs Grimmory)")
    require_equal(methods["update_progress"]["path"], progress_put_path, "PUT progress path (KOReader api.json vs Grimmory)")
    require_equal(
        methods["get_progress"]["path"].replace(":document", "{bookHash}"),
        progress_get_template,
        "GET progress path template (KOReader api.json vs Grimmory)",
    )

    # Optional metadata object wire shape from KOReader (api.json + main.lua + KOSyncClient.lua)
    kr_optional_params = methods["update_progress"].get("optional_params", [])
    if len(kr_optional_params) != 1:
        raise _fail("KOReader update_progress optional_params", "optional_params = ['metadata']")
    metadata_field = kr_optional_params[0]
    if metadata_field not in methods["update_progress"].get("payload", []):
        raise _fail("KOReader update_progress payload containing metadata", metadata_field)
    require_pattern(
        rf'function KOSyncClient:update_progress\b.*?{re.escape(metadata_field)}\s*=\s*{re.escape(metadata_field)}',
        kr["client"],
        "KOReader KOSyncClient:update_progress forwarding optional metadata field",
        re.DOTALL,
    )
    kr_get_metadata_block = extract(
        r'(function KOSync:getMetadata\(\).*?\nend)',
        kr["main"],
        "KOReader KOSync:getMetadata() function",
        re.DOTALL,
    )
    kr_send_metadata_setting = extract(
        r'if\s+not\s+self\.settings\.(\w+)\s+then\s+return\s+end',
        kr_get_metadata_block,
        "KOReader opt-in send_metadata setting check",
    )
    kr_metadata_table = extract_brace_block(
        r'return\s*\{',
        kr_get_metadata_block,
        "KOReader getMetadata return table",
    )
    kr_metadata_subfields = re.findall(r'^\s*(\w+)\s*=', kr_metadata_table, re.MULTILINE)
    if not kr_metadata_subfields:
        raise _fail("KOReader getMetadata subfield names", "field = ...")

    # =========================================================================
    # 3. Extract & cross-check reference koreader-sync-server protocol
    # =========================================================================
    healthcheck_path = extract(
        r'v1:GET\("([^"]+)",\s*\{[^}]*action\s*=\s*"healthcheck"',
        ref_srv["routes"],
        "reference koreader-sync-server healthcheck route",
    )
    require(f'v1:GET("{auth_path}"', ref_srv["routes"], "reference server GET /users/auth route")
    require(f'v1:POST("{create_path}"', ref_srv["routes"], "reference server POST /users/create route")
    require(f'v1:PUT("{progress_put_path}"', ref_srv["routes"], "reference server PUT /syncs/progress route")

    auth_ok_field, auth_ok_value = extract_groups(
        r'function SyncsController:auth_user\(\).*?return\s+200,\s*\{\s*(\w+)\s*=\s*"([^"]+)"\s*\}',
        ref_srv["controller"],
        "reference server auth_user success body",
        re.DOTALL,
    )
    ref_create_status, ref_create_user_field = extract_groups(
        r'function SyncsController:create_user\(\).*?return\s+(\d+),\s*\{\s*(\w+)\s*=\s*self\.request\.body\.username\s*\}',
        ref_srv["controller"],
        "reference server create_user success response",
        re.DOTALL,
    )
    require_equal(int(ref_create_status), create_success_status, "create success status (reference server vs KOReader)")
    require_equal(ref_create_user_field, auth_user_field, "create user field (reference server vs Grimmory)")

    healthcheck_state_field, healthcheck_state_value = extract_groups(
        r'function SyncsController:healthcheck\(\).*?return\s+200,\s*\{\s*(\w+)\s*=\s*[\'"]([^\'"]+)[\'"]\s*\}',
        ref_srv["controller"],
        "reference server healthcheck body",
        re.DOTALL,
    )
    require_pattern(
        r'function SyncsController:update_progress\(\).*?return\s+200,\s*\{\s*document\s*=\s*doc,\s*timestamp\s*=\s*timestamp,?\s*\}',
        ref_srv["controller"],
        "reference server PUT ack {document, timestamp}",
        re.DOTALL,
    )
    # Universal safe "no progress" GET response shape: HTTP 200 with empty JSON object "{}"
    # Cross-checked across reference koreader-sync-server, KOReader, and Kobalt.
    get_progress_ref = extract_brace_block(
        r'function SyncsController:get_progress\(\).*?local res\s*=\s*\{',
        ref_srv["controller"],
        "reference server get_progress empty res table",
        re.DOTALL,
    )
    require_equal(get_progress_ref.strip(), "", "reference server empty progress table {}")
    require("return 200, res", ref_srv["controller"], "reference server returning 200 with empty {} when no progress")
    require(
        "if not body.percentage then",
        kr["main"],
        "KOReader treating empty {} (missing percentage) as no-progress",
    )
    require(
        "if (object.isEmpty())",
        kb["progress"],
        "Kobalt parseProgress treating empty {} as valid no-progress (found=false)",
    )
    no_progress_body = "{}"

    # Reference koreader-sync-server metadata / unknown-field disposition:
    # update_progress reads only known scalar fields from self.request.body and ignores
    # extra top-level JSON keys (never rejects or stores metadata); get_progress reads
    # only those 5 Redis fields + document (never emits metadata).
    ref_update_block = extract(
        r'(function SyncsController:update_progress\(\).*?\nend)',
        ref_srv["controller"],
        "reference server update_progress body",
        re.DOTALL,
    )
    ref_get_block = extract(
        r'(function SyncsController:get_progress\(\).*?\nend)',
        ref_srv["controller"],
        "reference server get_progress body",
        re.DOTALL,
    )
    ref_update_body_fields = re.findall(r'self\.request\.body\.(\w+)', ref_update_block)
    require_equal(
        ref_update_body_fields,
        ["document", "percentage", "progress", "device", "device_id"],
        "reference server update_progress body fields (ignores unknown keys)",
    )
    if metadata_field in ref_update_block or metadata_field in ref_get_block:
        raise SystemExit(
            "ERROR: reference koreader-sync-server now references metadata; "
            "re-derive its metadata disposition."
        )
    ref_server_accepts_unknown_put_fields = True
    ref_server_stores_metadata = False
    ref_server_get_emits_metadata = False

    # =========================================================================
    # 4. Cross-check Kobalt client acceptance contract
    # =========================================================================
    kb_accept = extract(
        r'request\.setRawHeader\("Accept",\s*"([^"]+)"\)',
        kb["transport"],
        "Kobalt Accept header",
    )
    require_equal(kb_accept, accept_v1, "Accept header (Kobalt vs KOReader)")
    require(f'request.setRawHeader("{header_user}"', kb["transport"], "Kobalt username header")
    require(f'request.setRawHeader("{header_key}"', kb["transport"], "Kobalt key header")

    # Kobalt auth acceptance: {"authorized":"OK"} OR single-key {"username": username}
    require(
        f'object.value("{auth_ok_field}").toString() == "{auth_ok_value}"',
        kb["kosync"],
        "Kobalt accepting reference auth_ok body",
    )
    require(
        f'object.value("{auth_user_field}").toString() == username',
        kb["kosync"],
        "Kobalt accepting Grimmory username auth body",
    )
    # Kobalt 5xx is server_error (NOT auth_error), justifying bridge local 502 on upstream 401/403 GET
    require_pattern(
        r'if\s*\(status\s*==\s*401\)\s*return\s*"kosync\.auth_error"',
        kb["transport"],
        "Kobalt treating HTTP 401 as auth_error",
    )
    require_pattern(
        r'if\s*\(status\s*>=\s*500\)\s*return\s*"kosync\.server_error"',
        kb["transport"],
        "Kobalt treating HTTP 5xx as server_error (non-auth)",
    )
    # Kobalt PUT ack accepts {"document": ...} (queued ack) OR {"status": "progress updated"} (Grimmory)
    require(
        f'response.contains("document")',
        kb["progress"],
        "Kobalt acknowledgesProgress checking document field",
    )
    require(
        f'response.value("status").toString() == "{progress_status_value}"',
        kb["progress"],
        "Kobalt acknowledgesProgress accepting Grimmory status body",
    )
    require(
        f'object.value("message").toString() == "{no_progress_message}"',
        kb["progress"],
        "Kobalt missingProgress matching Grimmory no-progress 404 message",
    )
    # Kobalt truncates progress percentages toward zero (floor for non-negative
    # fractions and integer page division), matching KosyncProtocol.fractionToTruncatedPercent.
    require(
        "int(fraction.toDouble() * 100)",
        kb["navigator"],
        "Kobalt document_navigator truncating fraction to integer percent",
    )
    require(
        "int(100 * (qint64(qBound(0, page, pages - 1)) + 1) / pages)",
        kb["reading_progress"],
        "Kobalt pageProgressPercent truncating page ratio to integer percent",
    )

    # Kobalt optional metadata wire shape — cross-checked across BOTH Qt C++
    # (kosync_progress.cpp + kosync.cpp) AND Android WorkManager worker (KosyncWork.java)
    # against KOReader (api.json + main.lua).
    kb_encode_block = extract_brace_block(
        r'QJsonObject\s+encodeProgress\([^{]+\{',
        kb["progress"],
        "Kobalt detail::encodeProgress body",
        re.DOTALL,
    )
    kb_metadata_field = extract(
        r'if\s*\(!fields\.isEmpty\(\)\)\s+object\["([^"]+)"\]\s*=\s*fields;',
        kb_encode_block,
        "Kobalt encodeProgress non-empty metadata nesting",
        re.DOTALL,
    )
    kb_metadata_subfields = re.findall(r'fields\["([^"]+)"\]\s*=', kb_encode_block)
    require_equal(kb_metadata_field, metadata_field, "metadata top-level key (Kobalt C++ vs KOReader)")
    require_equal(kb_metadata_subfields, kr_metadata_subfields, "metadata subfields (Kobalt C++ vs KOReader)")
    kb_send_metadata_setting = extract(
        r'sendMetadata_\s*=\s*object\.value\("([^"]+)"\)\.toBool\(false\);',
        kb["kosync"],
        "Kobalt opt-in send_metadata setting key",
    )
    require_equal(kb_send_metadata_setting, kr_send_metadata_setting, "send_metadata setting key (Kobalt vs KOReader)")
    require(
        "sendMetadata_ ? &metadata : nullptr",
        kb["kosync"],
        "Kobalt gating metadata upload on opt-in sendMetadata_",
    )
    # Cross-check Kobalt Android KosyncWork.java matches C++ and KOReader
    kb_android_setting, kb_android_job_key = extract_groups(
        r'account\.optBoolean\("([^"]+)",\s*false\)\s*&&\s*job\.has\("([^"]+)"\)',
        kb["android_worker"],
        "Kobalt Android KosyncWork opt-in send_metadata check",
    )
    require_equal(kb_android_setting, kr_send_metadata_setting, "send_metadata setting (Kobalt Android vs KOReader)")
    require_equal(kb_android_job_key, metadata_field, "metadata job key (Kobalt Android vs KOReader)")
    kb_android_fields_raw = extract(
        r'for\s*\(String\s+field\s*:\s*new\s+String\[\]\s*\{\s*([^}]+)\}\)',
        kb["android_worker"],
        "Kobalt Android KosyncWork metadata subfield list",
    )
    kb_android_subfields = re.findall(r'"([^"]+)"', kb_android_fields_raw)
    require_equal(kb_android_subfields, kr_metadata_subfields, "metadata subfields (Kobalt Android vs KOReader)")
    require(
        f'if (metadata.length() != 0) upload.put("{metadata_field}", metadata);',
        kb["android_worker"],
        "Kobalt Android KosyncWork omitting empty metadata object",
    )
    # Verify Kobalt parseProgress does not require or read metadata on GET
    kb_parse_block = extract_brace_block(
        r'bool\s+parseProgress\([^{]+\{',
        kb["progress"],
        "Kobalt parseProgress body",
        re.DOTALL,
    )
    if f'"{metadata_field}"' in kb_parse_block:
        raise SystemExit("ERROR: Kobalt parseProgress unexpectedly references metadata on GET")
    metadata_omitted_when_empty = True

    # =========================================================================
    # 5. Fixture + known-answer vectors (independent MD5 implementation)
    # =========================================================================
    def md5_hex(s: str) -> str:
        return hashlib.md5(s.encode("utf-8")).hexdigest()

    fixture_md5 = md5_hex(FIXTURE_PASSWORD)
    kat_inputs = [
        "",
        "password",
        "The quick brown fox jumps over the lazy dog",
        FIXTURE_PASSWORD,
        # Non-ASCII UTF-8 vector: proves UTF-8 encoding (would fail under ISO-8859-1/ASCII)
        "café-pässwörd-日本語",
    ]
    kat_lines = ",\n        ".join(
        f'"{kotlin_escape(s)}" to "{md5_hex(s)}"' for s in kat_inputs
    )

    common = {
        "@@GRIMMORY_REF@@": grimmory_ref,
        "@@KOREADER_REF@@": KOREADER_PINNED_REF,
        "@@SYNC_SERVER_REF@@": SYNC_SERVER_PINNED_REF,
        "@@KOBALT_REF@@": KOBALT_PINNED_REF,
        "@@AUTH_PATH@@": kotlin_escape(auth_path),
        "@@CREATE_PATH@@": kotlin_escape(create_path),
        "@@PROGRESS_PUT_PATH@@": kotlin_escape(progress_put_path),
        "@@PROGRESS_GET_TEMPLATE@@": kotlin_escape(progress_get_template),
        "@@HEALTHCHECK_PATH@@": kotlin_escape(healthcheck_path),
        "@@HEADER_USER@@": kotlin_escape(header_user),
        "@@HEADER_KEY@@": kotlin_escape(header_key),
        "@@ACCEPT_V1@@": kotlin_escape(accept_v1),
        "@@AUTH_OK_FIELD@@": kotlin_escape(auth_ok_field),
        "@@AUTH_OK_VALUE@@": kotlin_escape(auth_ok_value),
        "@@AUTH_USER_FIELD@@": kotlin_escape(auth_user_field),
        "@@CREATE_SUCCESS_STATUS@@": str(create_success_status),
        "@@HEALTHCHECK_STATE_FIELD@@": kotlin_escape(healthcheck_state_field),
        "@@HEALTHCHECK_STATE_VALUE@@": kotlin_escape(healthcheck_state_value),
        "@@NO_PROGRESS_BODY@@": kotlin_escape(no_progress_body),
    }

    prod = PROD_TEMPLATE
    field_consts = "\n    ".join(
        f'const val FIELD_{name.upper()} = "{kotlin_escape(name)}"' for name in dto_fields
    )
    for token, value in {**common, "@@FIELD_CONSTS@@": field_consts}.items():
        if token not in prod:
            raise SystemExit(f"ERROR: prod template token {token} missing — generator bug")
        prod = prod.replace(token, value)

    test = TEST_TEMPLATE
    test_replacements = {
        "@@GRIMMORY_REF@@": grimmory_ref,
        "@@KOREADER_REF@@": KOREADER_PINNED_REF,
        "@@SYNC_SERVER_REF@@": SYNC_SERVER_PINNED_REF,
        "@@KOBALT_REF@@": KOBALT_PINNED_REF,
        "@@ROUTE_PREFIX@@": kotlin_escape(route_prefix),
        "@@GRIMMORY_HTML_TITLE@@": kotlin_escape(grimmory_html_title),
        "@@AUTH_PATH@@": kotlin_escape(auth_path),
        "@@CREATE_PATH@@": kotlin_escape(create_path),
        "@@CREATE_STATUS@@": str(create_status),
        "@@CREATE_ERROR@@": kotlin_escape(create_error),
        "@@PROGRESS_PUT_PATH@@": kotlin_escape(progress_put_path),
        "@@PROGRESS_GET_TEMPLATE@@": kotlin_escape(progress_get_template),
        "@@PROGRESS_STATUS_VALUE@@": kotlin_escape(progress_status_value),
        "@@NO_PROGRESS_MESSAGE@@": kotlin_escape(no_progress_message),
        "@@HEADER_USER@@": kotlin_escape(header_user),
        "@@HEADER_KEY@@": kotlin_escape(header_key),
        "@@AUTH_USER_FIELD@@": kotlin_escape(auth_user_field),
        "@@FIXTURE_USERNAME@@": kotlin_escape(FIXTURE_USERNAME),
        "@@FIXTURE_PASSWORD@@": kotlin_escape(FIXTURE_PASSWORD),
        "@@FIXTURE_MD5@@": fixture_md5,
        "@@KAT_LINES@@": kat_lines,
        "@@DTO_FIELDS@@": ", ".join(f'"{kotlin_escape(name)}"' for name in dto_fields),
        "@@GRIMMORY_ACCEPTS_UNKNOWN_PUT_FIELDS@@": str(grimmory_accepts_unknown_put_fields).lower(),
        "@@GRIMMORY_STORES_METADATA@@": str(grimmory_stores_metadata).lower(),
        "@@GRIMMORY_GET_EMITS_METADATA@@": str(grimmory_get_emits_metadata).lower(),
        "@@METADATA_FIELD@@": kotlin_escape(metadata_field),
        "@@SEND_METADATA_SETTING@@": kotlin_escape(kb_send_metadata_setting),
        "@@METADATA_SUBFIELDS@@": ", ".join(f'"{kotlin_escape(name)}"' for name in kb_metadata_subfields),
        "@@METADATA_OMITTED_WHEN_EMPTY@@": str(metadata_omitted_when_empty).lower(),
        "@@REF_SERVER_ACCEPTS_UNKNOWN_PUT_FIELDS@@": str(ref_server_accepts_unknown_put_fields).lower(),
        "@@REF_SERVER_STORES_METADATA@@": str(ref_server_stores_metadata).lower(),
        "@@REF_SERVER_GET_EMITS_METADATA@@": str(ref_server_get_emits_metadata).lower(),
    }
    for token, value in test_replacements.items():
        if token not in test:
            raise SystemExit(f"ERROR: test template token {token} missing — generator bug")
        test = test.replace(token, value)

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    generated = {"prod": prod, "test": test}

    if check_only:
        ok = True
        for key, rel in OUTPUTS.items():
            path = os.path.join(repo_root, rel)
            with open(path, "r", encoding="utf-8") as fh:
                committed = fh.read()
            if committed != generated[key]:
                print(
                    f"ERROR: committed {rel} differs from a fresh generation "
                    "from the pinned counterparty sources. Regenerate with: "
                    "python3 tools/generate_contract.py",
                    file=sys.stderr,
                )
                ok = False
        if ok:
            print("OK: committed contract files match all four pinned counterparty sources.")
            return 0
        return 1

    for key, rel in OUTPUTS.items():
        path = os.path.join(repo_root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(generated[key])
        print(f"Wrote {rel}")
    return 0


PROD_TEMPLATE = '''package com.booxkosync.bridge.kosync

// ============================================================================
// GENERATED FILE — DO NOT EDIT BY HAND.
// Generated by: tools/generate_contract.py
// Sources (cross-checked at generation time):
//   - Grimmory (upstream):  github.com/grimmory-tools/grimmory @ @@GRIMMORY_REF@@
//   - KOReader (client):    github.com/koreader/koreader @ @@KOREADER_REF@@
//   - Sync server (ref):    github.com/koreader/koreader-sync-server @ @@SYNC_SERVER_REF@@
//   - Kobalt (client):      github.com/nicoverbruggen/kobalt @ @@KOBALT_REF@@
//
// PRODUCTION code references ONLY generic KOSync protocol wire constants
// below (zero server-brand prefixes or HTML titles; see POSTMORTEM.md v0.1.3).
// If any pinned counterparty changes a protocol route, header, Accept value,
// auth shape, healthcheck shape, or progress DTO field, regenerating updates
// this file and every consumer at once, and CI (`--check`) or tests fail loudly.
// ============================================================================

object GeneratedKosyncContract {
    const val AUTH_PATH = "@@AUTH_PATH@@"
    const val CREATE_PATH = "@@CREATE_PATH@@"
    const val PROGRESS_PUT_PATH = "@@PROGRESS_PUT_PATH@@"
    const val PROGRESS_GET_PATH_TEMPLATE = "@@PROGRESS_GET_TEMPLATE@@"
    const val HEALTHCHECK_PATH = "@@HEALTHCHECK_PATH@@"

    const val HEADER_USER = "@@HEADER_USER@@"
    const val HEADER_KEY = "@@HEADER_KEY@@"
    const val ACCEPT_V1 = "@@ACCEPT_V1@@"

    // Local & upstream auth / registration / healthcheck wire shapes.
    const val AUTH_OK_FIELD = "@@AUTH_OK_FIELD@@"
    const val AUTH_OK_VALUE = "@@AUTH_OK_VALUE@@"
    const val AUTH_USER_FIELD = "@@AUTH_USER_FIELD@@"
    const val CREATE_SUCCESS_STATUS = @@CREATE_SUCCESS_STATUS@@
    const val HEALTHCHECK_STATE_FIELD = "@@HEALTHCHECK_STATE_FIELD@@"
    const val HEALTHCHECK_STATE_VALUE = "@@HEALTHCHECK_STATE_VALUE@@"
    const val NO_PROGRESS_BODY = "@@NO_PROGRESS_BODY@@"

    // KoreaderProgress DTO field names (Jackson serialization names).
    @@FIELD_CONSTS@@
}
'''

TEST_TEMPLATE = '''package com.booxkosync.bridge.contract

import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.RecordedRequest
import org.json.JSONObject
import java.security.MessageDigest
import java.util.concurrent.CopyOnWriteArrayList

// ============================================================================
// GENERATED FILE — DO NOT EDIT BY HAND.
// Generated by: tools/generate_contract.py
// Source: github.com/grimmory-tools/grimmory @ @@GRIMMORY_REF@@
//
// EXTRACTED FROM SOURCE (mechanical; the generator fails if any of these
// patterns disappears from Grimmory's code): route prefix, method-anchored
// endpoint paths, header names, the credential model (server stores
// MD5(rawPassword) via MessageDigest("MD5") over UTF-8 as lowercase hex and
// compares hex-decoded bytes via MessageDigest.isEqual), SecurityConfig's
// koreaderSecurityChain installing KoreaderAuthFilter +
// AuthenticationCheckFilter (401 on unauthenticated requests), the auth
// success body key {"@@AUTH_USER_FIELD@@": ...}, the progress-update success
// body, the /users/create status AND error body, the KoreaderProgress DTO
// field names, the syncEnabled gate on progress endpoints (and its absence
// on /users/auth), and findUserProgress's 404 message.
//
// HAND-MODELLED BEHAVIOUR (written by a human to mirror the extracted
// facts; NOT itself extracted): the dispatcher's control flow. Its outcomes
// mirror the real Spring Security + service chain:
//   - KoreaderAuthFilter authenticates valid (x-auth-user, hex x-auth-key)
//     pairs by decoding both hex strings and comparing with
//     MessageDigest.isEqual; any missing header, unknown user, non-hex key,
//     or byte mismatch leaves the request unauthenticated.
//   - AuthenticationCheckFilter rejects unauthenticated requests to ANY
//     /api/koreader/** route (including unauthenticated /users/create) with
//     HTTP 401 before the controller is reached.
//   - Authenticated progress requests additionally pass through
//     ensureSyncEnabled (401 when disabled); /users/auth does not.
//   - Unknown books (GrimmoryStubDispatcher.unknownDocuments) return 404;
//     known books with no stored progress return 404 with Grimmory's
//     extracted "No progress found" shape.
//   - PUT progress accepts unknown JSON fields (including optional "metadata")
//     without rejecting, mirroring Grimmory's Jackson 3 deserialization config;
//     GET progress responses are assembled from stored PUT fields using
//     strictly the extracted DTO field names (never emitting metadata).
// ============================================================================

object GrimmoryContract {
    const val SOURCE_REPO = "grimmory-tools/grimmory"
    const val SOURCE_REF = "@@GRIMMORY_REF@@"

    const val ROUTE_PREFIX = "@@ROUTE_PREFIX@@"
    const val HTML_TITLE = "@@GRIMMORY_HTML_TITLE@@"
    const val AUTH_PATH = "@@AUTH_PATH@@"
    const val CREATE_PATH = "@@CREATE_PATH@@"
    const val CREATE_STATUS = @@CREATE_STATUS@@
    const val CREATE_ERROR_MESSAGE = "@@CREATE_ERROR@@"
    const val PROGRESS_PUT_PATH = "@@PROGRESS_PUT_PATH@@"
    const val PROGRESS_GET_PATH_TEMPLATE = "@@PROGRESS_GET_TEMPLATE@@"
    const val PROGRESS_UPDATE_STATUS_VALUE = "@@PROGRESS_STATUS_VALUE@@"
    const val NO_PROGRESS_MESSAGE = "@@NO_PROGRESS_MESSAGE@@"

    const val HEADER_USER = "@@HEADER_USER@@"
    const val HEADER_KEY = "@@HEADER_KEY@@"
    const val AUTH_USER_FIELD = "@@AUTH_USER_FIELD@@"

    /** KoreaderProgress DTO field names, in declaration order. */
    val PROGRESS_FIELDS: List<String> = listOf(@@DTO_FIELDS@@)

    /**
     * Verified metadata / unknown-field disposition on Grimmory:
     * Jackson 3 defaults FAIL_ON_UNKNOWN_PROPERTIES to false (and application.yaml
     * does not override it), so PUT accepts and ignores unknown fields such as
     * "metadata"; KoreaderProgress has no metadata field, so GET never emits it.
     */
    const val ACCEPTS_UNKNOWN_PUT_FIELDS = @@GRIMMORY_ACCEPTS_UNKNOWN_PUT_FIELDS@@
    const val STORES_METADATA = @@GRIMMORY_STORES_METADATA@@
    const val GET_EMITS_METADATA = @@GRIMMORY_GET_EMITS_METADATA@@

    /** Test-only fixture account, as the stub "stores" it server-side. */
    const val FIXTURE_USERNAME = "@@FIXTURE_USERNAME@@"
    const val FIXTURE_PASSWORD = "@@FIXTURE_PASSWORD@@"

    /** MD5(FIXTURE_PASSWORD) — what Grimmory stores and what a correct client sends. */
    const val FIXTURE_STORED_MD5 = "@@FIXTURE_MD5@@"

    /**
     * MD5 known-answer vectors computed by the generator with an independent
     * implementation (Python hashlib), including non-ASCII UTF-8 input.
     * The app's hasher must reproduce every one of them; together with the
     * extraction checks in the generator this pins the app's key derivation
     * to Grimmory's Md5Util semantics (MD5 over UTF-8 bytes, lowercase hex).
     */
    val MD5_KNOWN_ANSWERS: List<Pair<String, String>> = listOf(
        @@KAT_LINES@@
    )
}

/**
 * Counterparty metadata wire-shape and server-disposition contract extracted
 * across Kobalt (C++ encodeProgress + Android KosyncWork), KOReader
 * (api.json + main.lua + KOSyncClient.lua), and reference koreader-sync-server
 * (syncs_controller.lua).
 *
 * Test-fixture only: production code handles "metadata" and all other unknown
 * JSON fields completely opaquely (byte-for-byte forwarding with zero
 * metadata special-casing).
 */
object KosyncMetadataContract {
    const val KOBALT_SOURCE_REPO = "nicoverbruggen/kobalt"
    const val KOBALT_SOURCE_REF = "@@KOBALT_REF@@"
    const val KOREADER_SOURCE_REPO = "koreader/koreader"
    const val KOREADER_SOURCE_REF = "@@KOREADER_REF@@"
    const val SYNC_SERVER_SOURCE_REPO = "koreader/koreader-sync-server"
    const val SYNC_SERVER_SOURCE_REF = "@@SYNC_SERVER_REF@@"

    const val METADATA_FIELD = "@@METADATA_FIELD@@"
    const val SEND_METADATA_SETTING = "@@SEND_METADATA_SETTING@@"
    val METADATA_SUBFIELDS: List<String> = listOf(@@METADATA_SUBFIELDS@@)
    const val METADATA_OMITTED_WHEN_EMPTY = @@METADATA_OMITTED_WHEN_EMPTY@@

    const val REF_SERVER_ACCEPTS_UNKNOWN_PUT_FIELDS = @@REF_SERVER_ACCEPTS_UNKNOWN_PUT_FIELDS@@
    const val REF_SERVER_STORES_METADATA = @@REF_SERVER_STORES_METADATA@@
    const val REF_SERVER_GET_EMITS_METADATA = @@REF_SERVER_GET_EMITS_METADATA@@
}

/**
 * A MockWebServer dispatcher that behaves like Grimmory's KOSync endpoints
 * as generated above. See the file header for which parts are extracted and
 * which are hand-modelled.
 */
class GrimmoryStubDispatcher : Dispatcher() {

    val recordedRequests = CopyOnWriteArrayList<RecordedRequest>()

    /**
     * Mirrors the per-user syncEnabled flag: when false, progress endpoints
     * reject even valid credentials (401) while /users/auth still succeeds —
     * KoreaderService.getAuthDetailsWithSyncCheck vs getAuthDetails.
     */
    @Volatile
    var syncEnabled: Boolean = true

    /**
     * Document hashes the stub should treat as unknown books: PUT/GET for
     * one of these returns 404, mirroring findBookByHash's NOT_FOUND.
     */
    val unknownDocuments: MutableSet<String> =
        java.util.Collections.synchronizedSet(mutableSetOf())

    private val progressByDocument = mutableMapOf<String, JSONObject>()

    private val progressGetPrefix: String =
        GrimmoryContract.PROGRESS_GET_PATH_TEMPLATE.substringBefore("{bookHash}")
    private val progressGetSuffix: String =
        GrimmoryContract.PROGRESS_GET_PATH_TEMPLATE.substringAfter("{bookHash}")
    private val documentField: String =
        GrimmoryContract.PROGRESS_FIELDS.first { it == "document" }

    /** Seed a document as if a previous successful PUT stored it. */
    fun seedProgress(document: String, bodyJson: String) {
        synchronized(progressByDocument) {
            progressByDocument[document.lowercase()] = JSONObject(bodyJson)
        }
    }

    fun lastRequestTo(pathSuffix: String): RecordedRequest? {
        return recordedRequests.lastOrNull { it.path?.endsWith(pathSuffix) == true }
    }

    override fun dispatch(request: RecordedRequest): MockResponse {
        recordedRequests.add(request)
        val path = request.path ?: return MockResponse().setResponseCode(404)
        // Mirror Grimmory's SecurityConfig routing outside /api/koreader:
        //  - Any other /api/** path (e.g. /api/v1/users/auth, /api/users/auth)
        //    hits jwtApiSecurityChain (expects JWT, not x-auth-*), so
        //    AuthenticationCheckFilter returns a deceptive 401 Unauthorized.
        //  - Non-API GET paths (including "/" and "/users/auth") serve the
        //    Angular SPA index.html containing <title>Grimmory</title>.
        if (!path.startsWith(GrimmoryContract.ROUTE_PREFIX)) {
            if (path == "/api" || path.startsWith("/api/")) {
                return json(
                    401,
                    """{"timestamp":"2026-01-01T00:00:00Z","status":401,"error":"Unauthorized","path":"$path"}"""
                )
            }
            if (request.method == "GET") {
                return MockResponse()
                    .setResponseCode(200)
                    .setHeader("Content-Type", "text/html;charset=UTF-8")
                    .setBody("<!doctype html><html><head><title>${GrimmoryContract.HTML_TITLE}</title></head><body></body></html>")
            }
            return json(404, """{"message":"Not Found"}""")
        }
        val route = path.removePrefix(GrimmoryContract.ROUTE_PREFIX)

        // SecurityConfig.koreaderSecurityChain runs KoreaderAuthFilter then
        // AuthenticationCheckFilter on ALL /api/koreader/** routes before
        // KoreaderController is ever invoked.
        if (!isAuthorized(request)) {
            return unauthorized()
        }

        val getDoc = extractGetBookHash(route)

        return when {
            request.method == "GET" && route == GrimmoryContract.AUTH_PATH -> {
                json(200, """{"${GrimmoryContract.AUTH_USER_FIELD}":"${GrimmoryContract.FIXTURE_USERNAME}"}""")
            }

            request.method == "POST" && route == GrimmoryContract.CREATE_PATH -> {
                // Registration is disabled server-side in Grimmory.
                json(
                    GrimmoryContract.CREATE_STATUS,
                    """{"error":"${GrimmoryContract.CREATE_ERROR_MESSAGE}"}"""
                )
            }

            request.method == "PUT" && route == GrimmoryContract.PROGRESS_PUT_PATH -> {
                if (!syncEnabled) {
                    unauthorized()
                } else {
                    // Clone: reading the recorded buffer directly would
                    // consume it and break later test assertions on it.
                    val body = request.body.clone().readUtf8()
                    val parsed = try { JSONObject(body) } catch (_: Exception) { null }
                    val doc = parsed?.optString(documentField, "")?.lowercase().orEmpty()
                    when {
                        doc.isEmpty() -> json(400, """{"message":"Bad Request"}""")
                        unknownDocuments.contains(doc) ->
                            json(404, """{"status":404,"message":"Book not found for hash $doc","timestamp":"2026-01-01T00:00:00Z"}""")
                        else -> {
                            seedProgress(doc, body)
                            json(200, """{"status":"${GrimmoryContract.PROGRESS_UPDATE_STATUS_VALUE}"}""")
                        }
                    }
                }
            }

            request.method == "GET" && getDoc != null -> {
                if (!syncEnabled) {
                    unauthorized()
                } else {
                    val doc = getDoc.lowercase()
                    val stored = synchronized(progressByDocument) { progressByDocument[doc] }
                    when {
                        unknownDocuments.contains(doc) ->
                            json(404, """{"status":404,"message":"Book not found for hash $doc","timestamp":"2026-01-01T00:00:00Z"}""")
                        stored != null -> {
                            // Assemble the response from exactly the extracted
                            // DTO fields — the shape getProgress returns.
                            val out = JSONObject()
                            for (field in GrimmoryContract.PROGRESS_FIELDS) {
                                if (stored.has(field)) out.put(field, stored.get(field))
                            }
                            json(200, out.toString())
                        }
                        else ->
                            json(404, """{"status":404,"message":"${GrimmoryContract.NO_PROGRESS_MESSAGE}","timestamp":"2026-01-01T00:00:00Z"}""")
                    }
                }
            }

            else -> json(404, """{"message":"Not Found"}""")
        }
    }

    private fun extractGetBookHash(route: String): String? {
        if (!route.startsWith(progressGetPrefix)) return null
        if (progressGetSuffix.isNotEmpty() && !route.endsWith(progressGetSuffix)) return null
        val candidate = route.removePrefix(progressGetPrefix).removeSuffix(progressGetSuffix)
        return candidate.takeIf { it.isNotEmpty() && !it.contains('/') }
    }

    /**
     * Mirrors KoreaderAuthFilter literally: decodes both stored passwordMD5
     * and presented x-auth-key from hex into raw bytes (rejecting odd-length
     * or non-hex input) and compares with MessageDigest.isEqual.
     */
    private fun isAuthorized(request: RecordedRequest): Boolean {
        val user = request.getHeader(GrimmoryContract.HEADER_USER) ?: return false
        val key = request.getHeader(GrimmoryContract.HEADER_KEY) ?: return false
        if (user != GrimmoryContract.FIXTURE_USERNAME) return false
        val expectedBytes = parseHexOrNull(GrimmoryContract.FIXTURE_STORED_MD5) ?: return false
        val actualBytes = parseHexOrNull(key) ?: return false
        return MessageDigest.isEqual(expectedBytes, actualBytes)
    }

    private fun parseHexOrNull(hex: String): ByteArray? {
        if (hex.length % 2 != 0) return null
        val out = ByteArray(hex.length / 2)
        for (i in out.indices) {
            val hi = Character.digit(hex[i * 2], 16)
            val lo = Character.digit(hex[i * 2 + 1], 16)
            if (hi < 0 || lo < 0) return null
            out[i] = ((hi shl 4) or lo).toByte()
        }
        return out
    }

    private fun unauthorized(): MockResponse = json(401, """{"message":"Unauthorized"}""")

    private fun json(code: Int, body: String): MockResponse {
        return MockResponse()
            .setResponseCode(code)
            .setHeader("Content-Type", "application/json")
            .setBody(body)
    }
}
'''

if __name__ == "__main__":
    sys.exit(main())
