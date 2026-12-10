#include <stdio.h>
#include <stdlib.h>
#include "hdf5.h"

static int
check_failed_file_open(void)
{
    /* H5Fopen_async submits both an open and a post-open request. */
    hid_t  events = H5EScreate();
    hid_t  file   = H5Fopen_async("absent-directory/missing.h5", H5F_ACC_RDONLY, H5P_DEFAULT, events);
    size_t count, cleared;
    if (file < 0 || H5ESget_count(events, &count) < 0 || count != 2 || H5Fclose_async(file, events) < 0)
        return 1;
    for (unsigned attempt = 0; count && attempt < 3; attempt++) {
        H5ES_err_info_t errors[3];
        hbool_t         failed;
        if (H5ESwait(events, H5ES_WAIT_FOREVER, &count, &failed) < 0 || !failed ||
            H5ESget_err_info(events, 3, errors, &cleared) < 0 || !cleared ||
            H5ESfree_err_info(cleared, errors) < 0 || H5ESget_count(events, &count) < 0)
            return 1;
    }
    return count || H5ESclose(events) < 0;
}

int
main(int argc, char **argv)
{
    hid_t   fapl, file, group, events, missing;
    herr_t  status;
    size_t  count;
    hbool_t failed;

    if (argc == 2) {
        (void)argv;
        if (setenv("HDF5_ASYNC_DISABLE_IMPLICIT_NON_DSET_RW", "1", 1) != 0)
            return 1;
        return check_failed_file_open();
    }

    /* Hold the group close in the queue until the application waits. */
    if (setenv("HDF5_ASYNC_EXE_FCLOSE", "1", 1) != 0)
        return 1;
    fapl = H5Pcreate(H5P_FILE_ACCESS);
    if (fapl < 0 || H5Pset_fclose_degree(fapl, H5F_CLOSE_SEMI) < 0)
        return 1;
    file = H5Fcreate("async_close_lifetime.h5", H5F_ACC_TRUNC, H5P_DEFAULT, fapl);
    if (file < 0)
        return 1;
    group  = H5Gcreate2(file, "group", H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    events = H5EScreate();
    if (group < 0 || events < 0)
        return 1;

    H5E_BEGIN_TRY
    {
        missing = H5Dopen2(file, "missing", H5P_DEFAULT);
        status  = H5Fclose_async(file, events);
    }
    H5E_END_TRY
    if (missing >= 0 || status >= 0 || H5Iis_valid(file) <= 0 || H5ESget_count(events, &count) < 0 ||
        count != 0) {
        fprintf(stderr, "A rejected close must preserve the file ID for retry\n");
        return 1;
    }

    if (H5Gclose_async(group, events) < 0 || H5EScancel(events, &count, &failed) < 0 || failed ||
        count != 1 || H5ESwait(events, H5ES_WAIT_FOREVER, &count, &failed) < 0 || failed || count != 0) {
        fprintf(stderr, "The accepted group close must complete after cancellation is requested\n");
        return 1;
    }
    if (H5Fclose_async(file, events) < 0 || H5ESwait(events, H5ES_WAIT_FOREVER, &count, &failed) < 0 ||
        failed || count != 0) {
        fprintf(stderr, "Retrying the file close after group close failed\n");
        return 1;
    }
    file = H5Fopen("async_close_lifetime.h5", H5F_ACC_RDONLY, fapl);
    if (file < 0 || H5Pclose(fapl) < 0 || (group = H5Gopen2(file, "group", H5P_DEFAULT)) < 0)
        return 1;
    H5E_BEGIN_TRY
    {
        status = H5Fclose_async(file, events);
    }
    H5E_END_TRY
    if (status >= 0 || H5Iis_valid(file) <= 0 || H5Gclose(group) < 0 || H5Fclose_async(file, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_FOREVER, &count, &failed) < 0 || failed || count != 0 ||
        H5ESclose(events) < 0) {
        fprintf(stderr, "A read-only semi-close must also be retryable\n");
        return 1;
    }
    return 0;
}
