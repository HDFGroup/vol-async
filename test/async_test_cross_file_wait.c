#include <stdio.h>
#include <stdlib.h>

#include "hdf5.h"
#include "h5_async_lib.h"

int
main(void)
{
    hid_t   source = H5I_INVALID_HID, destination = H5I_INVALID_HID;
    hid_t   group = H5I_INVALID_HID, events = H5I_INVALID_HID;
    size_t  pending;
    hbool_t failed;
    int     ret = 1;

    /* Keep the copy queued until an explicit file wait drives it. */
    if (setenv("HDF5_ASYNC_EXE_FCLOSE", "1", 1) != 0)
        return 1;
    source      = H5Fcreate("copy_source.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    destination = H5Fcreate("copy_destination.h5", H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    events      = H5EScreate();
    if (source < 0 || destination < 0 || events < 0)
        goto done;
    group = H5Gcreate2(source, "original", H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if (group < 0 ||
        H5Ocopy_async(source, "original", destination, "copy", H5P_DEFAULT, H5P_DEFAULT, events) < 0 ||
        H5Fwait(destination, H5P_DEFAULT) < 0 || H5ESwait(events, H5ES_WAIT_NONE, &pending, &failed) < 0 ||
        failed || pending || H5Lexists(destination, "copy", H5P_DEFAULT) <= 0) {
        fprintf(stderr, "Waiting on the destination file must complete its object copy\n");
        goto done;
    }
    ret = 0;
done:
    if (events >= 0) {
        H5ESwait(events, H5ES_WAIT_FOREVER, &pending, &failed);
        H5ESclose(events);
    }
    if (group >= 0)
        H5Gclose(group);
    if (destination >= 0)
        H5Fclose(destination);
    if (source >= 0)
        H5Fclose(source);
    return ret;
}
