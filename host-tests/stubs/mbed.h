/*
 * Host-test stand-in for the parts of Mbed OS that ws_client_base.h uses: Callback, EventQueue (with a manual clock),
 * rtos::Mutex, ScopedLock, ThisThread::sleep_for and the nsapi codes. Not the real API, only what the library calls.
 */
#ifndef HOST_STUB_MBED_H
#define HOST_STUB_MBED_H

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using std::string;

typedef int nsapi_error_t;
typedef int nsapi_size_or_error_t;
typedef unsigned int nsapi_size_t;

enum {
    NSAPI_ERROR_OK = 0,
    NSAPI_ERROR_WOULD_BLOCK = -3001,
    NSAPI_ERROR_NO_SOCKET = -3005,
    NSAPI_ERROR_NO_CONNECTION = -3004,
    NSAPI_ERROR_TIMEOUT = -3008,
    NSAPI_ERROR_CONNECTION_LOST = -3016,
};

namespace mbed {
template <typename F> class Callback;
template <typename R, typename... A> class Callback<R(A...)> : public std::function<R(A...)> {
public:
    Callback() {}
    Callback(std::nullptr_t) {}
    Callback(int) {}            // sigio(NULL): NULL is 0 with MSVC
    template <typename F> Callback(F f) : std::function<R(A...)>(f) {}
};
template <typename T, typename U, typename R, typename... A>
Callback<R(A...)> callback(U *obj, R (T::*method)(A...))
{
    T *o = obj;
    return Callback<R(A...)>([o, method](A... a) { return (o->*method)(a...); });
}
}
using mbed::Callback;
using mbed::callback;

/* Single-threaded event queue with a manual clock (advance()); call() posts to run on the next dispatch() */
class EventQueue {
public:
    template <typename F, typename... A> int call(F f, A... args)
    {
        std::lock_guard<std::mutex> l(_m);
        _pending.push_back([f, args...]() mutable { f(args...); });
        return ++_lastId;
    }
    template <typename F> int call_every(int ms, F f)
    {
        std::lock_guard<std::mutex> l(_m);
        int id = ++_lastId;
        _periodic[id] = Periodic{ms, _now + ms, std::function<void()>(f)};
        return id;
    }
    void cancel(int id)
    {
        std::lock_guard<std::mutex> l(_m);
        _periodic.erase(id);
    }
    template <typename T, typename U> Callback<void()> event(U *obj, void (T::*method)())
    {
        T *o = obj;
        return Callback<void()>([this, o, method]() { call([o, method]() { (o->*method)(); }); });
    }
    /* Runs everything posted with call() (and what that posts in turn) */
    void dispatch()
    {
        for (;;) {
            std::function<void()> f;
            {
                std::lock_guard<std::mutex> l(_m);
                if (_pending.empty()) {
                    return;
                }
                f = _pending.front();
                _pending.erase(_pending.begin());
            }
            f();
        }
    }
    /* Moves the clock forward, running periodic events when due (in time, then id order) */
    void advance(int ms)
    {
        long long target = _now + ms;
        for (;;) {
            dispatch();
            int id = 0;
            std::function<void()> f;
            {
                std::lock_guard<std::mutex> l(_m);
                long long best = target + 1;
                for (auto &p : _periodic) {
                    if (p.second.due < best) {
                        best = p.second.due;
                        id = p.first;
                    }
                }
                if (id == 0) {
                    _now = target;
                    break;
                }
                _now = best;
                _periodic[id].due += _periodic[id].period;
                f = _periodic[id].f;
            }
            f();
        }
        dispatch();
    }
    long long now() const { return _now; }
    size_t periodicCount() const { return _periodic.size(); }

private:
    struct Periodic {
        int period;
        long long due;
        std::function<void()> f;
    };
    std::mutex _m;
    std::vector<std::function<void()>> _pending;
    std::map<int, Periodic> _periodic;
    long long _now = 0;
    int _lastId = 0;
};

class NetworkInterface {};

namespace rtos {
class Mutex {
public:
    void lock() { _m.lock(); }
    void unlock() { _m.unlock(); }

private:
    std::recursive_mutex _m;   // rtos::Mutex is recursive
};
}

template <typename T> class ScopedLock {
public:
    explicit ScopedLock(T &m) : _m(m) { _m.lock(); }
    ~ScopedLock() { _m.unlock(); }

private:
    T &_m;
};

namespace ThisThread {
inline void sleep_for(std::chrono::milliseconds ms) { std::this_thread::sleep_for(ms); }
}

#endif
