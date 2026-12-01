/* Host-test stand-in for Mbed HTTP's ParsedUrl */
#ifndef HOST_STUB_HTTP_PARSED_URL_H
#define HOST_STUB_HTTP_PARSED_URL_H

#include <cstdint>

class ParsedUrl {
public:
    explicit ParsedUrl(const char *) {}
    char *host() { return _host; }
    uint16_t port() { return 443; }

private:
    char _host[16] = "test.invalid";
};

#endif
