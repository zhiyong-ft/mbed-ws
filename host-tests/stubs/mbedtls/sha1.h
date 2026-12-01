/* Host-test stand-in */
#ifndef HOST_STUB_MBEDTLS_SHA1_H
#define HOST_STUB_MBEDTLS_SHA1_H

#include <cstddef>
#include <cstring>

inline int mbedtls_sha1(const unsigned char *, size_t, unsigned char out[20])
{
    memset(out, 0, 20);
    return 0;
}

#endif
