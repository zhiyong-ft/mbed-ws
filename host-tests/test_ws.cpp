/*
 * Host tests for ws_client_base.h, against stub Mbed headers (stubs/): frame parsing (split at every byte),
 * the ping/pong watchdog, peer close and receive errors, one disconnect callback per connection, and a send
 * racing a disconnect on two threads. Build: host-tests/CMakeLists.txt.
 */
#include "mbed.h"
#include "Socket.h"
#include "http_request.h"
#include "http_parsed_url.h"
#include <atomic>
#include <deque>

// White-box: the tests drive the socket event handler and the ping timer directly
#define private public
#define protected public
#include "ws_client_base.h"
#undef private
#undef protected

static int failures = 0;
#define EXPECT(c) do { if (!(c)) { printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #c); failures++; } } while (0)

static HttpResponse *okResponse()
{
    HttpResponse *r = new HttpResponse();
    r->status = 101;
    r->add("Upgrade", "websocket");
    r->add("Sec-WebSocket-Accept", "TESTKEY");   // what the stub base64 makes of any input
    return r;
}
HttpResponse *(*HttpRequest::makeResponse)() = okResponse;

class FakeSocket : public Socket {
public:
    std::deque<std::vector<uint8_t>> rx;
    bool peerClosed = false;
    nsapi_error_t recvError = 0;
    std::vector<uint8_t> sent;
    std::atomic<int> sendCalls{0}, sendWouldBlock{0}, closes{0}, overlaps{0}, sendsAfterClose{0};
    nsapi_error_t sendError = 0;
    bool answerPings = false;
    int callMs = 0;                 // time spent inside each send() call, for the thread test
    Callback<void()> sigioCb;

    nsapi_size_or_error_t send(const void *data, nsapi_size_t size) override
    {
        Busy b(this);
        sendCalls++;
        if (closes > 0) {
            sendsAfterClose++;
        }
        if (callMs) {
            std::this_thread::sleep_for(std::chrono::milliseconds(callMs));
        }
        if (sendWouldBlock > 0) {
            sendWouldBlock--;
            return NSAPI_ERROR_WOULD_BLOCK;
        }
        if (sendError) {
            return sendError;
        }
        const uint8_t *p = (const uint8_t *)data;
        std::lock_guard<std::mutex> l(m);
        // A ping frame from the client: 0x89, masked empty payload. A live server answers with a pong
        if (answerPings && size >= 2 && p[0] == 0x89) {
            rx.push_back({0x8A, 0x00});
            pendingSigio = true;
        }
        sent.insert(sent.end(), p, p + size);
        return (nsapi_size_or_error_t)size;
    }
    nsapi_size_or_error_t recv(void *data, nsapi_size_t size) override
    {
        Busy b(this);
        std::lock_guard<std::mutex> l(m);
        if (rx.empty()) {
            if (peerClosed) return 0;
            if (recvError) return recvError;
            return NSAPI_ERROR_WOULD_BLOCK;
        }
        std::vector<uint8_t> &c = rx.front();
        size_t n = c.size() < size ? c.size() : size;
        memcpy(data, c.data(), n);
        c.erase(c.begin(), c.begin() + n);
        if (c.empty()) rx.pop_front();
        return (nsapi_size_or_error_t)n;
    }
    nsapi_error_t close() override
    {
        Busy b(this);
        closes++;
        return NSAPI_ERROR_OK;
    }
    void set_blocking(bool) override {}
    void sigio(Callback<void()> f) override { sigioCb = f; }
    void push(const std::vector<uint8_t> &bytes, size_t chunk)
    {
        std::lock_guard<std::mutex> l(m);
        for (size_t i = 0; i < bytes.size(); i += chunk) {
            size_t n = (bytes.size() - i < chunk) ? bytes.size() - i : chunk;
            rx.push_back(std::vector<uint8_t>(bytes.begin() + i, bytes.begin() + i + n));
        }
    }
    void fireSigio()
    {
        if (sigioCb) sigioCb();
    }
    bool pendingSigio = false;

private:
    struct Busy {
        FakeSocket *s;
        explicit Busy(FakeSocket *f) : s(f) { if (s->inside++ > 0) s->overlaps++; }
        ~Busy() { s->inside--; }
    };
    std::atomic<int> inside{0};
    std::mutex m;
};

class TestClient : public WebsocketClientBase {
public:
    TestClient(EventQueue *q, FakeSocket *s) : WebsocketClientBase(q, &net, "wss://test.invalid/ws")
    {
        _socket = s;
        _we_created_socket = false;
    }
    nsapi_error_t connect_socket(char *, uint16_t) override { return NSAPI_ERROR_OK; }
    NetworkInterface net;
};

static std::vector<std::pair<int, std::string>> received;
static int disconnects;
static long long disconnectedAt;
static EventQueue *currentQueue;

static void onRx(WS_OPCODE op, uint8_t *data, size_t len) { received.push_back({(int)op, std::string((char *)data, len)}); }
static void onDisconnect()
{
    disconnects++;
    disconnectedAt = currentQueue ? currentQueue->now() : -1;
}
static ws_callbacks_t callbacks = {onRx, onDisconnect};

static std::vector<uint8_t> frame(uint8_t opcode, const std::string &payload, bool masked = false)
{
    std::vector<uint8_t> f;
    f.push_back(0x80 | opcode);
    size_t n = payload.size();
    uint8_t m = masked ? 0x80 : 0;
    if (n < 126) {
        f.push_back(m | (uint8_t)n);
    } else if (n <= 0xFFFF) {
        f.push_back(m | 126);
        f.push_back((uint8_t)(n >> 8));
        f.push_back((uint8_t)n);
    } else {
        f.push_back(m | 127);
        for (int i = 7; i >= 0; i--) f.push_back(i < 4 ? (uint8_t)(n >> (i * 8)) : 0);
    }
    const uint8_t key[4] = {1, 2, 3, 4};
    if (masked) f.insert(f.end(), key, key + 4);
    for (size_t i = 0; i < n; i++) f.push_back((uint8_t)payload[i] ^ (masked ? key[i % 4] : 0));
    return f;
}

struct Fixture {
    EventQueue q;
    FakeSocket s;
    TestClient c;
    Fixture() : c(&q, &s)
    {
        received.clear();
        disconnects = 0;
        disconnectedAt = -1;
        currentQueue = &q;
    }
    void connect() { EXPECT(c.connect(&callbacks) == NSAPI_ERROR_OK); }
    // Delivers what is queued on the socket, as a sigio would
    void deliver()
    {
        s.fireSigio();
        q.dispatch();
    }
    // Moves the clock, delivering pongs the fake server queued
    void run(int ms, int step = 100)
    {
        for (int t = 0; t < ms; t += step) {
            q.advance(step);
            if (s.pendingSigio) {
                s.pendingSigio = false;
                deliver();
            }
        }
    }
    size_t pongsSent() const
    {
        size_t n = 0;
        for (size_t i = 0; i + 1 < s.sent.size(); i++) {
            // A client frame header: opcode byte, then a length byte with the mask bit
            if (s.sent[i] == 0x8A && s.sent[i + 1] == 0x80) n++;
        }
        return n;
    }
};

// Every way of splitting a stream of frames over reads gives the same messages
static void test_frames_split_at_every_byte()
{
    std::vector<uint8_t> stream;
    auto add = [&](const std::vector<uint8_t> &f) { stream.insert(stream.end(), f.begin(), f.end()); };
    add(frame(WS_TEXT_FRAME, "hello"));
    add(frame(WS_BINARY_FRAME, std::string(200, 'b')));                 // 16-bit length
    add(frame(WS_PING_FRAME, ""));
    add(frame(WS_TEXT_FRAME, std::string(300, 'x')));                   // larger than the buffer: discarded
    add(frame(WS_TEXT_FRAME, "after", true));                           // masked (servers shouldn't, but may)
    add(frame(WS_BINARY_FRAME, std::string(70000, 'y')));               // 64-bit length: discarded
    add(frame(WS_TEXT_FRAME, "end"));
    for (size_t chunk = 1; chunk <= stream.size(); chunk = (chunk < 40) ? chunk + 1 : chunk * 2) {
        Fixture fx;
        fx.connect();
        fx.s.push(stream, chunk);
        fx.deliver();
        EXPECT(received.size() == 4);
        if (received.size() == 4) {
            EXPECT(received[0].second == "hello");
            EXPECT(received[1].second == std::string(200, 'b') && received[1].first == WS_BINARY_FRAME);
            EXPECT(received[2].second == "after");
            EXPECT(received[3].second == "end");
        }
        EXPECT(fx.pongsSent() == 1);
        EXPECT(fx.c.get_discarded_frame_count() == 2);
        EXPECT(disconnects == 0);
    }
}

// A server that never answers: the client gives up after 3 unanswered pings, about 40 s
static void test_dead_link_disconnects()
{
    Fixture fx;
    fx.connect();
    fx.run(10 * 60 * 1000, 1000);
    EXPECT(disconnects == 1);
    EXPECT(disconnectedAt > 0 && disconnectedAt <= 45000);
    EXPECT(fx.s.closes >= 1);
}

// A server that answers every ping keeps the connection, for 10 minutes
static void test_healthy_link_stays()
{
    Fixture fx;
    fx.s.answerPings = true;
    fx.connect();
    fx.run(10 * 60 * 1000);
    EXPECT(disconnects == 0);
}

// A longer ping interval set before connect(): a dead link is noticed after about 4 intervals, not 40 s
static void test_ping_interval_dead_link()
{
    Fixture fx;
    fx.c.set_ping_interval(30000);
    EXPECT(fx.c.get_ping_interval() == 30000);
    fx.connect();
    fx.run(10 * 60 * 1000, 1000);
    EXPECT(disconnects == 1);
    EXPECT(disconnectedAt > 90000 && disconnectedAt <= 125000);
    // One ping per 30 s until then: 3 unanswered, the 4th tick gives up
    size_t pings = 0;
    for (size_t i = 0; i + 1 < fx.s.sent.size(); i++) {
        if (fx.s.sent[i] == 0x89 && fx.s.sent[i + 1] == 0x80) pings++;
    }
    EXPECT(pings == 3);
}

// A longer ping interval with a live server keeps the connection, and pauses/resumes at the same interval
static void test_ping_interval_healthy_and_resume()
{
    Fixture fx;
    fx.s.answerPings = true;
    fx.c.set_ping_interval(30000);
    fx.connect();
    fx.run(10 * 60 * 1000);
    EXPECT(disconnects == 0);
    fx.c.pause_disconnect_checker();
    fx.c.resume_disconnect_checker();
    fx.s.answerPings = false;
    long long resumedAt = fx.q.now();
    fx.run(10 * 60 * 1000, 1000);
    EXPECT(disconnects == 1);
    EXPECT(disconnectedAt - resumedAt > 90000 && disconnectedAt - resumedAt <= 125000);
}

// The default stays 10 s
static void test_ping_interval_default()
{
    Fixture fx;
    EXPECT(fx.c.get_ping_interval() == MBED_WS_PING_INTERVAL_MS);
}

// The server closes TCP without a close frame (recv() returns 0)
static void test_peer_close_disconnects()
{
    Fixture fx;
    fx.connect();
    fx.s.peerClosed = true;
    fx.deliver();
    EXPECT(disconnects == 1);
    EXPECT(fx.s.closes >= 1);
}

static void test_recv_error_disconnects()
{
    Fixture fx;
    fx.connect();
    fx.s.recvError = NSAPI_ERROR_CONNECTION_LOST;
    fx.deliver();
    EXPECT(disconnects == 1);
}

static void test_nothing_to_read_is_not_a_disconnect()
{
    Fixture fx;
    fx.connect();
    fx.deliver();
    fx.deliver();
    EXPECT(disconnects == 0);
}

// A ping that can't be sent ends the connection
static void test_ping_send_failure_disconnects()
{
    Fixture fx;
    fx.connect();
    fx.s.sendError = NSAPI_ERROR_CONNECTION_LOST;
    fx.run(11000, 1000);
    EXPECT(disconnects == 1);
}

// One disconnect callback per connection, however many ways the end shows up
static void test_one_disconnect_callback()
{
    Fixture fx;
    fx.connect();
    fx.s.push(frame(WS_CONNECTION_CLOSE_FRAME, ""), 64);
    fx.deliver();
    EXPECT(disconnects == 1);
    fx.s.peerClosed = true;
    fx.deliver();
    fx.s.recvError = NSAPI_ERROR_NO_SOCKET;
    fx.s.peerClosed = false;
    fx.deliver();
    fx.run(60000, 1000);
    fx.c.disconnect();          // as the application does in its own disconnect handling
    EXPECT(disconnects == 1);
}

// After a disconnect, send() fails without touching the socket
static void test_send_after_disconnect()
{
    Fixture fx;
    fx.connect();
    fx.c.disconnect();
    int before = fx.s.sendCalls;
    EXPECT(fx.c.send(WS_TEXT_FRAME, (const uint8_t *)"x", 1) < 0);
    EXPECT(fx.s.sendCalls == before);
}

// Reconnecting resets the watchdog and the one-callback rule
static void test_reconnect_after_disconnect()
{
    Fixture fx;
    fx.connect();
    fx.s.peerClosed = true;
    fx.deliver();
    EXPECT(disconnects == 1);
    fx.s.peerClosed = false;
    fx.connect();
    fx.s.answerPings = true;
    fx.run(120000);
    EXPECT(disconnects == 1);
    fx.s.answerPings = false;
    fx.run(120000, 1000);
    EXPECT(disconnects == 2);
    EXPECT(fx.q.periodicCount() == 0);   // no timers left running after a disconnect
}

// An application thread is in the middle of a frame (the socket keeps saying "would block") when the server's
// close frame arrives on the event thread: the socket must not be read or closed while the frame is being
// written, and nothing may be written to it after it is closed
static void test_disconnect_waits_for_send_in_progress()
{
    Fixture fx;
    fx.connect();
    fx.s.callMs = 2;
    fx.s.sendWouldBlock = 15;            // about 15 x 12 ms in send_all()
    std::string payload(100, 'p');
    nsapi_error_t sendResult = 1;
    std::thread app([&]() { sendResult = fx.c.send(WS_TEXT_FRAME, (const uint8_t *)payload.data(), payload.size()); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    fx.s.push(frame(WS_CONNECTION_CLOSE_FRAME, ""), 64);
    fx.deliver();
    app.join();
    EXPECT(sendResult == NSAPI_ERROR_OK);   // the frame went out whole
    EXPECT(fx.s.overlaps == 0);
    EXPECT(fx.s.sendsAfterClose == 0);
    EXPECT(disconnects == 1);
}

int main()
{
    test_frames_split_at_every_byte();
    test_dead_link_disconnects();
    test_healthy_link_stays();
    test_ping_interval_dead_link();
    test_ping_interval_healthy_and_resume();
    test_ping_interval_default();
    test_peer_close_disconnects();
    test_recv_error_disconnects();
    test_nothing_to_read_is_not_a_disconnect();
    test_ping_send_failure_disconnects();
    test_one_disconnect_callback();
    test_send_after_disconnect();
    test_reconnect_after_disconnect();
    test_disconnect_waits_for_send_in_progress();
    printf("%s (%d failures)\n", failures ? "test_ws: FAILED" : "test_ws: OK", failures);
    return failures ? 1 : 0;
}
