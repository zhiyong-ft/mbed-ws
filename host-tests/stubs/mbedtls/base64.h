/* Host-test stand-in: a fixed "encoding", so the expected Sec-WebSocket-Accept is known ("TESTKEY") */
#ifndef HOST_STUB_MBEDTLS_BASE64_H
#define HOST_STUB_MBEDTLS_BASE64_H

#include <cstddef>
#include <cstring>

inline int mbedtls_base64_encode(unsigned char *dst, size_t dlen, size_t *olen, const unsigned char *, size_t)
{
    const char k[] = "TESTKEY";
    size_t n = (sizeof(k) <= dlen) ? sizeof(k) : dlen;
    memcpy(dst, k, n);
    dst[n - 1] = 0;
    *olen = n - 1;
    return 0;
}

#endif
