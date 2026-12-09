#include <stdbool.h>
#include <stdio.h>

#include "hdf5.h"
#include "h5_async_lib.h"

static int
record_cancellation(const H5ES_op_info_t *info, H5ES_status_t status, hid_t errors, void *context)
{
    (void)info;
    (void)errors;
    if (status == H5ES_STATUS_CANCELED)
        (*(int *)context)++;
    return 0;
}

int
main(void)
{
    hid_t file_a = H5I_INVALID_HID, file_b = H5I_INVALID_HID;
    hid_t space = H5I_INVALID_HID, dset = H5I_INVALID_HID, events = H5I_INVALID_HID;
    hid_t dxpl = H5I_INVALID_HID;
    int original = 42, replacement = 78, result = 0, canceled = 0, ret = 1;
    hbool_t failed;
    size_t pending;
    bool paused = false;

    file_a = H5Fcreate("wait_file_a.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    file_b = H5Fcreate("wait_file_b.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    space = H5Screate(H5S_SCALAR);
    events = H5EScreate();
    dxpl = H5Pcreate(H5P_DATASET_XFER);
    if (file_a < 0 || file_b < 0 || space < 0 || events < 0 || dxpl < 0)
        goto done;

    dset = H5Dcreate2(file_b, "value", H5T_NATIVE_INT, space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if (dset < 0 || H5Pset_dxpl_delay(dxpl, 500000) < 0 ||
        H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, dxpl, &original, events) < 0)
        goto done;

    if (H5ESwait(events, 1000000, &pending, &failed) < 0 || failed || pending != 1) {
        fprintf(stderr, "A finite event-set wait should leave the delayed write pending\n");
        goto done;
    }
    if (H5Fwait(file_a, dxpl) < 0 ||
        H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed || pending != 1) {
        fprintf(stderr, "Waiting for file A should leave file B's delayed write pending\n");
        goto done;
    }
    if (H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending)
        goto done;

    if (H5ESregister_complete_func(events, record_cancellation, &canceled) < 0 ||
        H5Pset_dxpl_delay(dxpl, 0) < 0 || H5Pset_dxpl_pause(dxpl, true) < 0)
        goto done;
    paused = true;
    if (H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, dxpl, &replacement, events) < 0 ||
        H5EScancel(events, &pending, &failed) < 0 || failed || pending || canceled != 1) {
        fprintf(stderr, "Canceling an undispatched write should complete it as canceled\n");
        goto done;
    }

    if (H5Fstart(file_b, H5P_DEFAULT) < 0)
        goto done;
    paused = false;
    if (H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != original) {
        fprintf(stderr, "The canceled write changed the dataset\n");
        goto done;
    }
    ret = 0;

done:
    if (paused)
        H5Fstart(file_b, H5P_DEFAULT);
    if (events >= 0) {
        H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed);
        H5ESclose(events);
    }
    if (dxpl >= 0)
        H5Pclose(dxpl);
    if (dset >= 0)
        H5Dclose(dset);
    if (space >= 0)
        H5Sclose(space);
    if (file_b >= 0)
        H5Fclose(file_b);
    if (file_a >= 0)
        H5Fclose(file_a);
    return ret;
}
