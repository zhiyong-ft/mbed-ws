/* Host-test stand-in for Mbed's Socket: the calls the library makes */
#ifndef HOST_STUB_SOCKET_H
#define HOST_STUB_SOCKET_H

#include "mbed.h"

class Socket {
public:
    virtual ~Socket() {}
    virtual nsapi_size_or_error_t send(const void *data, nsapi_size_t size) = 0;
    virtual nsapi_size_or_error_t recv(void *data, nsapi_size_t size) = 0;
    virtual nsapi_error_t close() = 0;
    virtual void set_blocking(bool blocking) = 0;
    virtual void sigio(Callback<void()> func) = 0;
};

class TCPSocket;

#endif
