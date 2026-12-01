/* The library must also compile with its debug output on (MBED_WS_DEBUG) */
#define MBED_WS_DEBUG 1
#include "mbed.h"
#include "Socket.h"
#include "http_request.h"
#include "http_parsed_url.h"
#include "ws_client_base.h"

HttpResponse *(*HttpRequest::makeResponse)() = nullptr;

int main()
{
    printf("test_debug_build: OK\n");
    return 0;
}
