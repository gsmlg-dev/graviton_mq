#define _GNU_SOURCE
#include <erl_nif.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

/* Each owner opens an independent file description for the directory itself.
 * No sidecar can be unlinked, and aliases contend on the same inode. */
typedef struct {
    _Atomic int fd;
    ErlNifPid owner;
    ErlNifMonitor monitor;
} DirectoryLock;

static void destroy(ErlNifEnv *env, void *object)
{
    (void)env;
    DirectoryLock *lock = object;
    int fd = atomic_exchange(&lock->fd, -1);
    /* Never retry close on Linux: the descriptor may already have been reused. */
    if (fd >= 0)
        (void)close(fd);
}

static void owner_down(ErlNifEnv *env, void *object, ErlNifPid *pid, ErlNifMonitor *monitor)
{
    (void)pid;
    (void)monitor;
    /* Release even when another process still holds a copy of the resource. */
    destroy(env, object);
    enif_release_resource(object);
}

static ERL_NIF_TERM error(ErlNifEnv *env, const char *reason)
{
    return enif_make_tuple2(env, enif_make_atom(env, "error"), enif_make_atom(env, reason));
}

static ERL_NIF_TERM os_error(ErlNifEnv *env, int code)
{
    ERL_NIF_TERM reason = enif_make_tuple2(env, enif_make_atom(env, "errno"),
                                            enif_make_int(env, code));
    return enif_make_tuple2(env, enif_make_atom(env, "error"), reason);
}

static ERL_NIF_TERM acquire(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[])
{
    (void)argc;
    ErlNifBinary input;
    char path[PATH_MAX];
    if (!enif_inspect_binary(env, argv[0], &input) || input.size == 0 ||
        input.size >= sizeof(path) || memchr(input.data, 0, input.size))
        return error(env, "einval");

    memcpy(path, input.data, input.size);
    path[input.size] = 0;
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return os_error(env, errno);

    struct stat locked, current;
    if (flock(fd, LOCK_EX | LOCK_NB) < 0) {
        int code = errno;
        (void)close(fd);
        return code == EWOULDBLOCK ? error(env, "locked") : os_error(env, code);
    }
    /* Some File.Stat implementations truncate very large inode numbers.
     * Check identity at full width here, before publishing the handle. */
    if (fstat(fd, &locked) < 0 || stat(path, &current) < 0) {
        int code = errno;
        (void)close(fd);
        return os_error(env, code);
    }

    if (locked.st_dev != current.st_dev || locked.st_ino != current.st_ino) {
        (void)close(fd);
        return error(env, "directory_changed");
    }
    DirectoryLock *lock = enif_alloc_resource(enif_priv_data(env), sizeof(*lock));
    if (lock == NULL) {
        (void)close(fd);
        return error(env, "enomem");
    }
    atomic_init(&lock->fd, fd);
    /* Pin the object on this call's heap before arming the monitor. */
    ERL_NIF_TERM resource = enif_make_resource(env, lock);
    if (!enif_self(env, &lock->owner) ||
        enif_monitor_process(env, lock, &lock->owner, &lock->monitor) != 0) {
        destroy(env, lock);
        enif_release_resource(lock);
        return error(env, "monitor_failed");
    }

    /* Transfer the allocation's reference to the monitor, so collecting a
     * dropped Erlang handle cannot unlock a still-running owner's directory.
     * Exactly one of owner_down or a successful demonitor releases it. */
    return enif_make_tuple2(env, enif_make_atom(env, "ok"), resource);
}

static ERL_NIF_TERM release(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[])
{
    (void)argc;
    ErlNifPid caller;
    void *object;
    if (!enif_get_resource(env, argv[0], enif_priv_data(env), &object))
        return enif_make_badarg(env);
    DirectoryLock *lock = object;
    if (!enif_self(env, &caller) || enif_compare_pids(&caller, &lock->owner) != 0)
        return error(env, "not_owner");
    if (enif_demonitor_process(env, lock, &lock->monitor) == 0) {
        destroy(env, lock);
        enif_release_resource(lock);
    }
    return enif_make_atom(env, "ok");
}

static int load(ErlNifEnv *env, void **priv, ERL_NIF_TERM info)
{
    (void)info;
    ErlNifResourceTypeInit init = {.dtor = destroy, .down = owner_down};
    *priv = enif_open_resource_type_x(env, "graviton_directory_lock_v1", &init,
                                       ERL_NIF_RT_CREATE, NULL);
    return *priv == NULL ? -1 : 0;
}

static ErlNifFunc funcs[] = {
    {"native_lock", 1, acquire, ERL_NIF_DIRTY_JOB_IO_BOUND},
    {"native_unlock", 1, release, ERL_NIF_DIRTY_JOB_IO_BOUND}
};
ERL_NIF_INIT(Elixir.GravitonMQ.Core.DirectoryLock, funcs, load, NULL, NULL, NULL)
