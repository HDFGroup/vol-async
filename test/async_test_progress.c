#include <pthread.h>
#include <stdio.h>
#include <time.h>

#include "h5_async_lib.h"

static pthread_mutex_t mutex    = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  progress = PTHREAD_COND_INITIALIZER;
static pthread_t       caller;
static int             read_finished;

/* The worker releases its copy of the read transfer list after the I/O.
 * Ignore the caller closing its original list. */
static herr_t
observe_read(const char *name, size_t size, void *value)
{
    (void)name;
    (void)size;
    (void)value;
    if (!pthread_equal(pthread_self(), caller)) {
        pthread_mutex_lock(&mutex);
        read_finished = 1;
        pthread_cond_signal(&progress);
        pthread_mutex_unlock(&mutex);
    }
    return 0;
}

static int
wait_for_worker(void)
{
    struct timespec deadline;
    int             status = 0;

    if (clock_gettime(CLOCK_REALTIME, &deadline) < 0)
        return -1;
    deadline.tv_sec += 15;
    pthread_mutex_lock(&mutex);
    while (!read_finished && !status)
        status = pthread_cond_timedwait(&progress, &mutex, &deadline);
    pthread_mutex_unlock(&mutex);
    return status;
}

int
main(void)
{
    hid_t       file, space, events, type, attr, dset, dxpl;
    static int  written = 42, result = -1;
    size_t      pending;
    hbool_t     failed;
    H5O_info2_t info;

    caller = pthread_self();
    file   = H5Fcreate("async_progress.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    space  = H5Screate(H5S_SCALAR);
    events = H5EScreate();
    type   = H5Tcopy(H5T_NATIVE_INT);
    dxpl   = H5Pcreate(H5P_DATASET_XFER);
    if (file < 0 || space < 0 || events < 0 || type < 0 || dxpl < 0 ||
        H5Tcommit2(file, "type", type, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT) < 0 ||
        H5Pinsert2(dxpl, "observe read", sizeof(result), &result, NULL, NULL, NULL, NULL, NULL,
                   observe_read) < 0)
        return 1;

    /* Default execution must make progress without a start or wait call. */
    dset = H5Dcreate2(file, "automatic", H5T_NATIVE_INT, space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if (dset < 0 || H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &written, events) < 0 ||
        H5Dread_async(dset, H5T_NATIVE_INT, space, space, dxpl, &result, events) < 0 ||
        wait_for_worker() != 0 || H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed ||
        pending || result != written || H5Dclose(dset) < 0) {
        fprintf(stderr, "Expected automatic background write and read progress\n");
        return 1;
    }
    result = -1;
    pthread_mutex_lock(&mutex);
    read_finished = 0;
    pthread_mutex_unlock(&mutex);
    if (H5Fpause(file, H5P_DEFAULT) < 0)
        return 1;

    attr = H5Acreate_async(file, "canceled", type, space, H5P_DEFAULT, H5P_DEFAULT, events);
    dset = H5Dcreate_async(file, "canceled", type, space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT, events);
    if (attr < 0 || dset < 0 || H5EScancel(events, &pending, &failed) < 0 || failed || pending ||
        H5Iget_ref(type) != 1 || H5Aclose(attr) < 0 || H5Dclose(dset) < 0 ||
        H5Aexists(file, "canceled") != 0 || H5Lexists(file, "canceled", H5P_DEFAULT) != 0) {
        fprintf(stderr, "Paused creates must be cancelable and release the committed type\n");
        return 1;
    }

    attr = H5Acreate_async(file, "attr", type, space, H5P_DEFAULT, H5P_DEFAULT, events);
    dset = H5Dcreate_async(file, "data", type, space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT, events);
    if (attr < 0 || dset < 0 || H5Tclose(type) < 0 ||
        H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &written, events) < 0 ||
        H5Dread_async(dset, H5T_NATIVE_INT, space, space, dxpl, &result, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed || pending != 4) {
        fprintf(stderr, "Expected four pending operations while paused\n");
        return 1;
    }

    /* Do not poll HDF5 or drive progress from a blocking API call. */
    if (H5Fstart(file, H5P_DEFAULT) < 0 || wait_for_worker() != 0) {
        fprintf(stderr, "Read did not progress on a background thread after restart\n");
        return 1;
    }
    if (H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending ||
        result != written || H5Oget_info_by_name3(file, "type", &info, H5O_INFO_BASIC, H5P_DEFAULT) < 0 ||
        info.rc != 3) {
        fprintf(stderr, "Unexpected read data or committed type reference count\n");
        return 1;
    }
    if (H5Pclose(dxpl) < 0 || H5Aclose(attr) < 0 || H5Dclose(dset) < 0 || H5Sclose(space) < 0 ||
        H5ESclose(events) < 0 || H5Fclose(file) < 0)
        return 1;
    return 0;
}
