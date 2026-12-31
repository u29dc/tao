#pragma once

// The measured Apple Vision detector serialises accurate work in-process. Bounded lanes
// receive only raw, already deduplicated grey pixels on private sockets.
// Neither filenames nor source files ever enter a recognition child.
#include <array>
#include <mutex>
#include <mach-o/dyld.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <crt_externs.h>

namespace lanes {
constexpr unsigned maxLanes = 8;
constexpr uint32_t maxReply = 4u << 20;
struct Frame { uint32_t width, height; };

bool transfer(int fd, void *buffer, size_t n, bool send) {
    auto p = static_cast<unsigned char *>(buffer);
    while (n) {
        ssize_t done = send ? write(fd, p, n) : read(fd, p, n);
        if (done < 0 && errno == EINTR) continue;
        if (done <= 0) return false;
        p += done;
        n -= static_cast<size_t>(done);
    }
    return true;
}

int worker(NSString *(*vision)(CGImageRef)) {
    for (;;) @autoreleasepool {
        Frame f{};
        if (!transfer(0, &f, sizeof f, false)) return 0;
        if (!f.width || !f.height || f.width > 1900 || f.height > 1900) return 2;
        const size_t n = static_cast<size_t>(f.width) * f.height;
        CGColorSpaceRef grey = CGColorSpaceCreateDeviceGray();
        if (!grey) return 2;
        CGContextRef ctx = CGBitmapContextCreate(nullptr, f.width, f.height,
            8, f.width, grey, kCGImageAlphaNone);
        CGColorSpaceRelease(grey);
        if (!ctx) return 2;
        if (CGBitmapContextGetBytesPerRow(ctx) != f.width ||
            !transfer(0, CGBitmapContextGetData(ctx), n, false)) {
            CGContextRelease(ctx);
            return 2;
        }
        CGImageRef img = CGBitmapContextCreateImage(ctx);
        if (!img) { CGContextRelease(ctx); return 2; }
        NSData *result = [vision(img) dataUsingEncoding:NSUTF8StringEncoding];
        CGImageRelease(img);
        CGContextRelease(ctx);
        uint32_t size = result && result.length <= maxReply ? (uint32_t)result.length : UINT32_MAX;
        if (!transfer(1, &size, sizeof size, true)) return 2;
        if (size && size <= maxReply && !transfer(1, (void *)result.bytes, size, true)) return 2;
    }
}

struct Lane {
    int fd = -1;
    pid_t pid = 0;
    bool busy = false;
    bool start() {
        char exe[PATH_MAX];
        uint32_t length = sizeof exe;
        if (_NSGetExecutablePath(exe, &length) != 0) return false;
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) return false;
        int yes = 1;
        posix_spawnattr_t attr;
        posix_spawn_file_actions_t actions;
        bool attributes = posix_spawnattr_init(&attr) == 0;
        bool files = posix_spawn_file_actions_init(&actions) == 0;
        char mode[] = "vision";
        char *args[] = {exe, mode, nullptr};
        bool ok = attributes && files &&
            setsockopt(sv[0], SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof yes) == 0 &&
            posix_spawnattr_setflags(&attr, POSIX_SPAWN_CLOEXEC_DEFAULT) == 0 &&
            posix_spawn_file_actions_adddup2(&actions, sv[1], 0) == 0 &&
            posix_spawn_file_actions_adddup2(&actions, sv[1], 1) == 0 &&
            posix_spawn(&pid, exe, &actions, &attr, args, *_NSGetEnviron()) == 0;
        if (attributes) posix_spawnattr_destroy(&attr);
        if (files) posix_spawn_file_actions_destroy(&actions);
        close(sv[1]);
        if (ok) fd = sv[0];
        else close(sv[0]);
        return ok;
    }
    void closeLane() {
        if (fd == -1) return;
        close(fd);
        fd = -1;
        while (waitpid(pid, nullptr, 0) == -1 && errno == EINTR) {}
    }
    ~Lane() { closeLane(); }
    NSString *call(CGContextRef ctx) {
        if (fd == -1 && !start()) return nil;
        Frame f{(uint32_t)CGBitmapContextGetWidth(ctx), (uint32_t)CGBitmapContextGetHeight(ctx)};
        uint32_t length;
        if (CGBitmapContextGetBytesPerRow(ctx) != f.width || f.width > 1900 || f.height > 1900)
            return nil;
        if (!transfer(fd, &f, sizeof f, true) ||
            !transfer(fd, CGBitmapContextGetData(ctx), f.width * f.height, true) ||
            !transfer(fd, &length, sizeof length, false) || length > maxReply) {
            closeLane();
            return nil;
        }
        if (!length) return @"";
        auto output = [NSMutableData dataWithLength:length];
        if (!output || !transfer(fd, output.mutableBytes, length, false)) {
            closeLane();
            return nil;
        }
        return [[NSString alloc] initWithData:output encoding:NSUTF8StringEncoding];
    }
};

std::array<Lane, maxLanes> workers;
std::mutex slots;
// The caller holds a semaphore permit so a lane is always available here.
NSString *sendFrame(CGContextRef ctx) {
    Lane *chosen = nullptr;
    {
        std::lock_guard guard(slots);
        for (auto &lane : workers) if (!lane.busy) {
            chosen = &lane;
            lane.busy = true;
            break;
        }
    }
    if (!chosen) return nil;
    NSString *result = nil;
    @try { result = chosen->call(ctx); }
    @finally {
        std::lock_guard guard(slots);
        chosen->busy = false;
    }
    return result;
}

// A newly signed binary can incur a one-time ANE model compilation.
// Let one real request prime that cache before spawning the remaining lanes.
NSString *run(CGContextRef ctx) {
    static std::once_flag ready;
    bool first = false;
    NSString *result = nil;
    std::call_once(ready, [&] {
        first = true;
        result = sendFrame(ctx);
    });
    return first ? result : sendFrame(ctx);
}
} // namespace lanes
