/* Host-test stand-in for Mbed HTTP: one canned upgrade response, set by the test (HttpRequest::response) */
#ifndef HOST_STUB_HTTP_REQUEST_H
#define HOST_STUB_HTTP_REQUEST_H

#include "mbed.h"
#include "Socket.h"

enum http_method { HTTP_GET };

class HttpResponse {
public:
    int status = 101;
    std::vector<string *> fields, values;
    ~HttpResponse()
    {
        for (auto *s : fields) delete s;
        for (auto *s : values) delete s;
    }
    void add(const char *k, const char *v)
    {
        fields.push_back(new string(k));
        values.push_back(new string(v));
    }
    int get_status_code() { return status; }
    string get_status_message() { return "Switching Protocols"; }
    size_t get_headers_length() { return fields.size(); }
    std::vector<string *> get_headers_fields() { return fields; }
    std::vector<string *> get_headers_values() { return values; }
    size_t get_body_length() { return 0; }
    string get_body_as_string() { return ""; }
};

class HttpRequest {
public:
    /* What send() returns; built by the test before connect() */
    static HttpResponse *(*makeResponse)();
    HttpRequest(TCPSocket *, http_method, const char *) {}
    ~HttpRequest() { delete _res; }
    void set_header(const char *, const char *) {}
    void set_header(const char *, const string &) {}
    HttpResponse *send()
    {
        _res = makeResponse();
        return _res;
    }
    nsapi_error_t get_error() { return NSAPI_ERROR_NO_CONNECTION; }

private:
    HttpResponse *_res = nullptr;
};

#endif
