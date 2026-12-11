#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

/* Track copies of the read's transfer property list through cancellation. */
static herr_t
track_copy(const char *name, size_t size, void *value)
{
    (void)name;
    (void)size;
    ++**(int **)value;
    return 0;
}

static herr_t
track_close(const char *name, size_t size, void *value)
{
    (void)name;
    (void)size;
    --**(int **)value;
    return 0;
}

int
main(void)
{
    hid_t   file_a = H5I_INVALID_HID, file_b = H5I_INVALID_HID;
    hid_t   space = H5I_INVALID_HID, dset = H5I_INVALID_HID, events = H5I_INVALID_HID;
    hid_t   dxpl     = H5I_INVALID_HID;
    int     original = 42, replacement = 78, result = 0, canceled = 0, ret = 1;
    hbool_t failed;
    size_t  pending;
    bool    paused = false;

    hid_t      reopened = H5I_INVALID_HID, reopened_dset = H5I_INVALID_HID;
    static int live_lists = 1;
    int *      counter    = &live_lists;
    hid_t      read_dxpl  = H5I_INVALID_HID;
#ifdef ENABLE_WRITE_MEMCPY
    static unsigned char buffer[1048576];
    hsize_t              extent     = sizeof(buffer);
    hid_t                bulk_space = H5I_INVALID_HID, bulk = H5I_INVALID_HID;
    if (setenv("HDF5_ASYNC_MAX_MEM_MB", "1", 1) != 0)
        return 1;
#endif

    file_a = H5Fcreate("wait_file_a.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    file_b = H5Fcreate("wait_file_b.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    space  = H5Screate(H5S_SCALAR);
    events = H5EScreate();
    dxpl   = H5Pcreate(H5P_DATASET_XFER);
    if (file_a < 0 || file_b < 0 || space < 0 || events < 0 || dxpl < 0)
        goto done;

    dset = H5Dcreate2(file_b, "value", H5T_NATIVE_INT, space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if (dset < 0 || H5Pset_dxpl_pause(dxpl, true) < 0 ||
        H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, dxpl, &original, events) < 0)
        goto done;

    paused = true;
    if (H5ESwait(events, 1000000, &pending, &failed) < 0 || failed || pending != 1) {
        fprintf(stderr, "A finite event-set wait should leave the paused write pending\n");
        goto done;
    }
    if (H5Fwait(file_a, dxpl) < 0 || H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed ||
        pending != 1) {
        fprintf(stderr, "Waiting for file A should leave file B's paused write pending\n");
        goto done;
    }
    if (H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending)
        goto done;

#ifdef ENABLE_WRITE_MEMCPY
    bulk_space = H5Screate_simple(1, &extent, NULL);
    if (bulk_space < 0)
        goto done;
    bulk = H5Dcreate2(file_b, "budget", H5T_NATIVE_UCHAR, bulk_space, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if (bulk < 0)
        goto done;
#endif

    if (H5ESregister_complete_func(events, record_cancellation, &canceled) < 0 ||
        H5Pset_dxpl_pause(dxpl, true) < 0)
        goto done;
    paused = true;
    if (H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, dxpl, &replacement, events) < 0 ||
        H5EScancel(events, &pending, &failed) < 0 || failed || pending || canceled != 1) {
        fprintf(stderr, "Canceling an undispatched write should complete it as canceled\n");
        goto done;
    }

    read_dxpl = H5Pcopy(dxpl);
    if (read_dxpl < 0 ||
        H5Pinsert2(read_dxpl, "live copies", sizeof(counter), &counter, NULL, NULL, NULL, track_copy, NULL,
                   track_close) < 0 ||
        H5Dread_async(dset, H5T_NATIVE_INT, space, space, read_dxpl, &result, events) < 0 || live_lists < 2 ||
        H5EScancel(events, &pending, &failed) < 0 || failed || pending || canceled != 2 || result != 0 ||
        live_lists != 1) {
        fprintf(stderr, "Canceling a queued read should release its copied transfer list\n");
        goto done;
    }
    if (H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != original) {
        fprintf(stderr, "The canceled write changed the dataset\n");
        goto done;
    }
#ifdef ENABLE_WRITE_MEMCPY
    /* The earlier scalar write occupied part of the limit. A subsequent
     * full-budget write can remain paused only if cancellation refunded it. */
    if (H5Dwrite_async(bulk, H5T_NATIVE_UCHAR, bulk_space, bulk_space, dxpl, buffer, events) < 0 ||
        H5EScancel(events, &pending, &failed) < 0 || failed || pending || canceled != 3) {
        fprintf(stderr, "The full copy budget should be available before file close\n");
        goto done;
    }

    /* Fill the budget, then submit a scalar that must finish before returning. */
    static unsigned char readback[sizeof(buffer)];
    memset(buffer, 0x37, sizeof(buffer));
    if (H5Dwrite_async(bulk, H5T_NATIVE_UCHAR, bulk_space, bulk_space, dxpl, buffer, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed || pending != 1 ||
        H5Dwrite_async(dset, H5T_NATIVE_INT, space, space, dxpl, &replacement, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed || pending ||
        H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != replacement ||
        H5Dread(bulk, H5T_NATIVE_UCHAR, bulk_space, bulk_space, H5P_DEFAULT, readback) < 0 ||
        memcmp(buffer, readback, sizeof(buffer))) {
        fprintf(stderr, "Over-budget write failed to complete both writes with the expected data\n");
        goto done;
    }

    /* Two copies in one request together occupy the whole budget. */
    const hsize_t start = 0, prefix = extent - sizeof(original);
    hid_t         datasets[] = {bulk, dset}, types[] = {H5T_NATIVE_UCHAR, H5T_NATIVE_INT};
    hid_t         spaces[] = {bulk_space, space};
    const void *  values[] = {buffer, &original};
    memset(buffer, 0x52, prefix);
    if (H5Sselect_hyperslab(bulk_space, H5S_SELECT_SET, &start, NULL, &prefix, NULL) < 0 ||
        H5Dwrite_multi_async(2, datasets, types, spaces, spaces, dxpl, values, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 || failed || pending != 1 ||
        H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending ||
        H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != original ||
        H5Sselect_all(bulk_space) < 0 ||
        H5Dread(bulk, H5T_NATIVE_UCHAR, bulk_space, bulk_space, H5P_DEFAULT, readback) < 0 ||
        memcmp(buffer, readback, sizeof(buffer)) ||
        H5Dwrite_async(bulk, H5T_NATIVE_UCHAR, bulk_space, bulk_space, dxpl, buffer, events) < 0 ||
        H5EScancel(events, &pending, &failed) < 0 || failed || pending || canceled != 4) {
        fprintf(stderr, "Multi-dataset write failed to release its full copy budget\n");
        goto done;
    }
#endif

    if (H5Fstart(file_b, H5P_DEFAULT) < 0)
        goto done;
    paused   = false;
    reopened = H5Freopen(file_b);
    if (reopened < 0 || (reopened_dset = H5Dopen2(reopened, "value", H5P_DEFAULT)) < 0)
        goto done;
    result = 0;
    if (H5Dread_async(reopened_dset, H5T_NATIVE_INT, space, space, dxpl, &result, events) < 0 ||
        H5Fwait(reopened, dxpl) < 0 || result != original) {
        fprintf(stderr, "File wait missed a read through the reopened file handle\n");
        goto done;
    }
    /* Close a separately opened writable handle while the original is live. */
    hid_t independent = H5Fopen("wait_file_b.h5", H5F_ACC_RDWR, H5P_DEFAULT);
    if (independent < 0 || H5Fclose_async(independent, events) < 0 ||
        H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending) {
        fprintf(stderr, "Asynchronous close of a separately opened writable handle failed\n");
        goto done;
    }
    /* Keep both writable file handles and their datasets live until the
     * original file's asynchronous close request completes. */
    if (H5Fclose_async(file_b, events) < 0)
        goto done;
    file_b = H5I_INVALID_HID;
    if (H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed) < 0 || failed || pending)
        goto done;
    result = 0;
    if (H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != original) {
        fprintf(stderr, "An open dataset must remain readable after its file handle closes\n");
        goto done;
    }
    if (H5Dwrite(reopened_dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &replacement) < 0 ||
        H5Fflush(reopened, H5F_SCOPE_LOCAL) < 0 ||
        H5Dread(dset, H5T_NATIVE_INT, space, space, H5P_DEFAULT, &result) < 0 || result != replacement) {
        fprintf(stderr, "The reopened handle must remain writable after the original closes\n");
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
    if (reopened_dset >= 0)
        H5Dclose(reopened_dset);
    if (reopened >= 0)
        H5Fclose(reopened);
    if (read_dxpl >= 0)
        H5Pclose(read_dxpl);
#ifdef ENABLE_WRITE_MEMCPY
    if (bulk >= 0)
        H5Dclose(bulk);
    if (bulk_space >= 0)
        H5Sclose(bulk_space);
#endif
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
