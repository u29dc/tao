// macOS foreground supervisor. The Rust CLI remains the only snapshot writer.
// One serial queue owns all state, including child reaping and shutdown.
#define _DARWIN_C_SOURCE
#include <CoreServices/CoreServices.h>
#include <dispatch/dispatch.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <spawn.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;
enum { USAGE = 64, TEMPFAIL = 75, DENIED = 77, PROBES = 256, RETRIES = 3 };
static const char usage[] =
    "usage: tao-watch --launcher /path/to/tao --vault-root /vault --index /private/index\n"
    "       [--debounce-ms 750] [--stable-ms 1500] [--rescan-seconds 300] [--timeout-seconds 900]\n";

typedef struct {
    char path[PATH_MAX];
    struct stat seen;
} Probe;

static Probe probes[PROBES];
static struct {
    char root[PATH_MAX], launcher[PATH_MAX], index[PATH_MAX], parent[PATH_MAX];
    struct stat original, location;
    FSEventStreamRef stream;
    dispatch_source_t timer;
    uint64_t debounce, stable, period, timeout, next, due, deadline, backoff;
    unsigned count, failures;
    bool pending, sampling, stopping, terminating, overflow;
    int status;
    pid_t child;
} w = {.debounce = 750, .stable = 1500, .period = 300000, .timeout = 900000};

static uint64_t now(void) { return clock_gettime_nsec_np(CLOCK_MONOTONIC) / NSEC_PER_MSEC; }

static bool number(const char *s, uint64_t *out, unsigned limit, unsigned scale) {
    if (!*s || strspn(s, "0123456789") != strlen(s)) return false;
    unsigned long n = strtoul(s, NULL, 10);
    if (!n || n > limit) return false;
    *out = n * scale;
    return true;
}

static bool options(int argc, char **argv) {
    const char *root = NULL, *launcher = NULL, *index = NULL;
    for (int i = 1; i < argc; i += 2) {
        if (i + 1 >= argc) return false;
        const char *k = argv[i], *v = argv[i + 1];
        for (int j = 1; j < i; j += 2) if (!strcmp(argv[j], k)) return false;
        if (!strcmp(k, "--launcher")) launcher = v;
        else if (!strcmp(k, "--vault-root")) root = v;
        else if (!strcmp(k, "--index")) index = v;
        else if (!strcmp(k, "--debounce-ms") && number(v, &w.debounce, 60000, 1)) continue;
        else if (!strcmp(k, "--stable-ms") && number(v, &w.stable, 300000, 1)) continue;
        else if (!strcmp(k, "--rescan-seconds") && number(v, &w.period, 86400, 1000)) continue;
        else if (!strcmp(k, "--timeout-seconds") && number(v, &w.timeout, 86400, 1000)) continue;
        else return false;
    }
    if (!root || !launcher || !index || *root != '/' || *launcher != '/' || *index != '/') return false;
    const char *leaf = strrchr(index, '/') + 1;
    char buf[PATH_MAX];
    size_t prefix = (size_t)(leaf - index);
    if (!*leaf || !strcmp(leaf, ".") || !strcmp(leaf, "..") || prefix >= sizeof(buf)) return false;
    memcpy(buf, index, prefix);
    buf[prefix] = 0;
    if (!realpath(root, w.root) || !realpath(launcher, w.launcher) || !realpath(buf, w.parent))
        return false;
    return snprintf(w.index, sizeof(w.index), "%s/%s", w.parent, leaf) < PATH_MAX;
}

static bool same(const struct stat *a, const struct stat *b) {
    return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

static bool valid_directory(const char *name, const struct stat *original) {
    struct stat s;
    return !fstatat(AT_FDCWD, name, &s, AT_SYMLINK_NOFOLLOW_ANY) &&
           S_ISDIR(s.st_mode) && same(&s, original);
}

// Compare directory identities rather than text so case-insensitive aliases
// cannot place the lock inside the source tree. Never truncate an existing file.
static int lock_index(void) {
    char dir[PATH_MAX], file[PATH_MAX];
    struct stat info;
    if (stat(w.root, &w.original) || !S_ISDIR(w.original.st_mode) ||
        stat(w.parent, &w.location) || !S_ISDIR(w.location.st_mode) ||
        w.location.st_uid != getuid() || (w.location.st_mode & 0022) ||
        stat(w.launcher, &info) || !S_ISREG(info.st_mode) || access(w.launcher, X_OK) ||
        (info.st_mode & 0022) ||
        snprintf(file, sizeof(file), "%s.watch.lock", w.index) >= PATH_MAX) return DENIED;
    strcpy(dir, w.parent);
    for (;;) {
        if (stat(dir, &info) || same(&info, &w.original)) return DENIED;
        char *slash = strrchr(dir, '/');
        if (!slash || slash == dir) break;
        *slash = 0;
    }
    if (!strcmp(w.root, "/")) return DENIED;
    if (!lstat(w.index, &info)) {
        if (!S_ISREG(info.st_mode) || info.st_uid != getuid() || info.st_nlink != 1) return DENIED;
    } else if (errno != ENOENT) return DENIED;
    int fd = open(file, O_CREAT | O_RDWR | O_NOFOLLOW_ANY | O_NONBLOCK | O_CLOEXEC, 0600);
    if (fd < 0 || fstat(fd, &info) || !S_ISREG(info.st_mode) ||
        info.st_uid != getuid() || info.st_nlink != 1 || (info.st_mode & 0077)) return DENIED;
    // The descriptor lives until exit. Leaving the inode in place avoids lock races.
    return flock(fd, LOCK_EX | LOCK_NB) ? TEMPFAIL : 0;
}

static void arm(uint64_t when) {
    uint64_t t = now();
    dispatch_source_set_timer(w.timer, dispatch_time(DISPATCH_TIME_NOW,
        (int64_t)(when > t ? when - t : 0) * NSEC_PER_MSEC), DISPATCH_TIME_FOREVER, 5 * NSEC_PER_MSEC);
}

static void dirty(void) {
    w.pending = true;
    w.sampling = false;
    w.due = now() + w.debounce;
    if (!w.child) arm(w.due > w.backoff ? w.due : w.backoff);
}

static void rescue(void) {
    // The child always reconciles the full inventory. Never rely on event IDs
    // or assume the paths in a dropped batch exhaust the changes.
    dirty();
    fprintf(stderr, "tao-watch: full reconciliation queued\n");
}

static void stop(int status) {
    if (w.stopping) return;
    w.stopping = true;
    w.status = status;
    FSEventStreamStop(w.stream);
    FSEventStreamInvalidate(w.stream);
    FSEventStreamRelease(w.stream);
    if (!w.child) exit(status);
    kill(-w.child, SIGTERM);
    w.terminating = true;
    w.deadline = now() + 2000;
    arm(now() + 50);
}

static void received(void *info) {
    if ((intptr_t)info == SIGHUP) { if (!w.stopping) rescue(); }
    else stop(0);
}

static bool reserved(const char *rel) {
    while (*rel) {
        size_t n = strcspn(rel, "/");
        if ((n == 4 && (!memcmp(rel, ".git", 4) || !memcmp(rel, ".tao", 4))) ||
            (n == 9 && !memcmp(rel, ".obsidian", 9))) return true;
        rel += n;
        if (*rel) rel++;
    }
    return false;
}

static void events(ConstFSEventStreamRef stream, void *info, size_t n, void *raw,
                   const FSEventStreamEventFlags flags[], const FSEventStreamEventId ids[]) {
    (void)stream; (void)info; (void)ids;
    if (w.stopping) return;
    char **paths = raw;
    bool changed = false, dropped = false;
    size_t prefix = strlen(w.root);
    for (size_t i = 0; i < n; i++) {
        if (flags[i] & kFSEventStreamEventFlagRootChanged) { stop(TEMPFAIL); return; }
        if (flags[i] & (kFSEventStreamEventFlagMustScanSubDirs | kFSEventStreamEventFlagUserDropped |
                        kFSEventStreamEventFlagKernelDropped | kFSEventStreamEventFlagEventIdsWrapped |
                        kFSEventStreamEventFlagMount | kFSEventStreamEventFlagUnmount)) dropped = true;
        const char *p = paths[i];
        if (strncmp(p, w.root, prefix) || p[prefix] != '/') { changed = true; continue; }
        if (reserved(p + prefix + 1)) continue;
        changed = true;
        if (w.overflow) continue;
        unsigned j = 0;
        while (j < w.count && strcmp(probes[j].path, p)) j++;
        if (j != w.count) continue;
        if (w.count == PROBES || strlcpy(probes[j].path, p, PATH_MAX) >= PATH_MAX) {
            w.overflow = true;
            dropped = true;
        } else w.count++;
    }
    if (dropped) rescue();
    else if (changed) dirty();
}

enum Stability { SAMPLE_WAIT, SAMPLE_READY, SAMPLE_ERROR };
static enum Stability stable(void) {
    bool ok = w.sampling;
    for (unsigned i = 0; i < w.count; i++) {
        Probe *p = &probes[i];
        struct stat s = {0};
        if (fstatat(AT_FDCWD, p->path, &s, AT_SYMLINK_NOFOLLOW_ANY)) {
            if (errno != ENOENT && errno != ENOTDIR && errno != ELOOP) return SAMPLE_ERROR;
            memset(&s, 0, sizeof(s));
        }
        struct stat *b = &p->seen;
        if (!same(&s, b) || s.st_size != b->st_size || s.st_mode != b->st_mode ||
            s.st_mtime != b->st_mtime || s.st_mtimespec.tv_nsec != b->st_mtimespec.tv_nsec ||
            s.st_ctime != b->st_ctime || s.st_ctimespec.tv_nsec != b->st_ctimespec.tv_nsec) ok = false;
        *b = s;
    }
    w.sampling = true;
    return ok ? SAMPLE_READY : SAMPLE_WAIT;
}

static bool start_child(void) {
    // A stable, intentionally emptied file must not block unrelated changes forever.
    if (setenv("TAO_WATCHED", w.failures < RETRIES ? "1" : "0", 1)) return false;
    char *args[] = { w.launcher, "--vault-root", w.root, "--index", w.index,
                     "vault", "reindex", NULL };
    posix_spawnattr_t attr;
    posix_spawn_file_actions_t io;
    if (posix_spawnattr_init(&attr)) return false;
    if (posix_spawn_file_actions_init(&io)) { posix_spawnattr_destroy(&attr); return false; }
    sigset_t empty, reset;
    sigemptyset(&empty);
    sigemptyset(&reset);
    sigaddset(&reset, SIGTERM); sigaddset(&reset, SIGINT); sigaddset(&reset, SIGHUP);
    pid_t child = 0;
    bool failed = posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_CLOEXEC_DEFAULT |
                   POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETSIGMASK) ||
        posix_spawnattr_setsigdefault(&attr, &reset) || posix_spawnattr_setsigmask(&attr, &empty) ||
        posix_spawnattr_setpgroup(&attr, 0) ||
        posix_spawn_file_actions_addopen(&io, STDIN_FILENO, "/dev/null", O_RDONLY, 0) ||
        posix_spawn_file_actions_addopen(&io, STDOUT_FILENO, "/dev/null", O_WRONLY, 0) ||
        posix_spawn_file_actions_addopen(&io, STDERR_FILENO, "/dev/null", O_WRONLY, 0) ||
        posix_spawn(&child, w.launcher, &io, &attr, args, environ);
    posix_spawn_file_actions_destroy(&io);
    posix_spawnattr_destroy(&attr);
    if (failed) return false;
    w.child = child;
    w.deadline = now() + w.timeout;
    w.terminating = false;
    return true;
}

static void finished(bool success) {
    w.child = 0;
    w.next = now() + w.period;
    if (success) {
        w.failures = 0;
        w.backoff = 0;
        fprintf(stderr, "tao-watch: reconciliation complete\n");
    } else if (++w.failures <= RETRIES) {
        w.backoff = now() + (1000u << (w.failures - 1));
        fprintf(stderr, "tao-watch: reconciliation failed, retry %u/%d\n", w.failures, RETRIES);
        dirty();
    } else {
        fprintf(stderr, "tao-watch: retry limit reached, waiting for next scan\n");
        w.failures = 0;
        w.backoff = now() + 4000;
    }
}

static void tick(void *unused) {
    (void)unused;
    uint64_t t = now();
    if (w.child) {
        int status = 0;
        pid_t done = waitpid(w.child, &status, WNOHANG);
        if (done == 0 || (done < 0 && errno == EINTR)) {
            if (t >= w.deadline) {
                kill(-w.child, w.terminating ? SIGKILL : SIGTERM);
                w.terminating = true;
                w.deadline = t + 2000;
            }
            arm(t + 100);
            return;
        }
        if (done > 0 && w.terminating) kill(-done, SIGKILL);
        if (w.stopping) exit(w.status);
        finished(done > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 && !w.terminating);
    }
    if (!w.pending && t < w.next) { arm(w.next); return; }
    if (!w.pending) { rescue(); return; }
    uint64_t due = w.due > w.backoff ? w.due : w.backoff;
    if (t < due) { arm(due); return; }
    if (!valid_directory(w.root, &w.original) || !valid_directory(w.parent, &w.location)) {
        stop(TEMPFAIL);
        return;
    }
    enum Stability state = stable();
    if (state == SAMPLE_WAIT) { w.due = t + w.stable; arm(w.due); return; }
    w.pending = false;
    if (state == SAMPLE_READY && start_child()) {
        w.count = 0;
        w.overflow = false;
        arm(t + 100);
    } else {
        // Preserve probes on a transient error, including a failed spawn.
        finished(false);
        if (!w.pending) arm(w.next);
    }
}

int main(int argc, char **argv) {
    if (argc == 2 && !strcmp(argv[1], "--help")) { fputs(usage, stdout); return 0; }
    if (!options(argc, argv)) { fputs(usage, stderr); return USAGE; }
    umask(077);
    int err = lock_index();
    if (err) {
        fputs(err == TEMPFAIL ? "tao-watch: index watcher already active\n" :
              "tao-watch: unsafe paths, permissions or lock\n", stderr);
        return err;
    }
    dispatch_queue_t q = dispatch_get_main_queue();
    signal(SIGCHLD, SIG_DFL);
    int signals[] = {SIGINT, SIGTERM, SIGHUP};
    for (size_t i = 0; i < sizeof(signals) / sizeof(*signals); i++) {
        signal(signals[i], SIG_IGN);
        dispatch_source_t sig = dispatch_source_create(DISPATCH_SOURCE_TYPE_SIGNAL, signals[i], 0, q);
        if (!sig) return TEMPFAIL;
        dispatch_set_context(sig, (void *)(intptr_t)signals[i]);
        dispatch_source_set_event_handler_f(sig, received);
        dispatch_resume(sig);
    }
    w.timer = dispatch_source_create(DISPATCH_SOURCE_TYPE_TIMER, 0, 0, q);
    if (!w.timer) return TEMPFAIL;
    dispatch_source_set_event_handler_f(w.timer, tick);
    dispatch_resume(w.timer);
    CFStringRef root = CFStringCreateWithFileSystemRepresentation(NULL, w.root);
    if (!root) return USAGE;
    CFArrayRef paths = CFArrayCreate(NULL, (const void **)&root, 1, &kCFTypeArrayCallBacks);
    if (!paths) { CFRelease(root); return TEMPFAIL; }
    w.stream = FSEventStreamCreate(NULL, events, NULL, paths, kFSEventStreamEventIdSinceNow, 0.05,
        kFSEventStreamCreateFlagWatchRoot | kFSEventStreamCreateFlagFileEvents |
        kFSEventStreamCreateFlagNoDefer);
    CFRelease(paths);
    CFRelease(root);
    if (!w.stream) return TEMPFAIL;
    FSEventStreamSetDispatchQueue(w.stream, q);
    if (!FSEventStreamStart(w.stream)) {
        FSEventStreamInvalidate(w.stream);
        FSEventStreamRelease(w.stream);
        return TEMPFAIL;
    }
    fprintf(stderr, "tao-watch: ready\n");
    dirty();
    dispatch_main();
}
