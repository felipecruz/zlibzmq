/* SPDX-License-Identifier: MPL-2.0 */
/* Additions to Mbed TLS's default configuration for zlibzmq's wss://
 * (MBEDTLS_USER_CONFIG_FILE): engines run in several io threads, and the
 * PSA crypto core behind TLS 1.3 is shared between them. */
#define MBEDTLS_THREADING_C
#define MBEDTLS_THREADING_PTHREAD
