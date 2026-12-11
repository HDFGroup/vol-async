#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include "hdf5.h"
#include "h5_async_lib.h"

/* #define DIMLEN 1024 */
#define DIMLEN 4

int print_dbg_msg = 1;

int
main(int argc, char *argv[])
{
    hid_t       file_id, grp_id, dset_ids[2], fspace_id[2], mspace_id[2], mem_type_ids[2];
    hid_t       empty_space  = H5I_INVALID_HID;
    hid_t       partial_file = H5I_INVALID_HID, partial_mem = H5I_INVALID_HID;
    hsize_t     ds_size[2] = {DIMLEN, DIMLEN};
    herr_t      status;
    hbool_t     op_failed;
    size_t      num_in_progress;
    int *       write_buf[2] = {NULL, NULL}, *read_buf[2] = {NULL, NULL};
    int         i, ret                                    = 0;
    const char *file_name = "async_test_serial.h5";
    const char *grp_name  = "Group";

    if (print_dbg_msg)
        fprintf(stderr, "H5Fcreate start\n");

    hid_t es_id = H5EScreate();

    file_id = H5Fcreate_async(file_name, H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT, es_id);
    if (file_id < 0) {
        fprintf(stderr, "Error with file create\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5Fcreate done\n");

    if (print_dbg_msg)
        fprintf(stderr, "H5Gcreate start\n");
    grp_id = H5Gcreate_async(file_id, grp_name, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT, es_id);
    if (grp_id < 0) {
        fprintf(stderr, "Error with group create\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5Gcreate done\n");

    write_buf[0] = malloc(sizeof(int) * DIMLEN * DIMLEN);
    write_buf[1] = malloc(sizeof(int) * DIMLEN * DIMLEN);
    read_buf[0]  = malloc(sizeof(int) * DIMLEN * DIMLEN);
    read_buf[1]  = malloc(sizeof(int) * DIMLEN * DIMLEN);
    for (i = 0; i < DIMLEN * DIMLEN; ++i) {
        write_buf[0][i] = i;
        write_buf[1][i] = i * 2;
    }

    mem_type_ids[0] = H5T_NATIVE_INT;
    mem_type_ids[1] = H5T_NATIVE_INT;
    fspace_id[0]    = H5Screate_simple(2, ds_size, NULL);
    fspace_id[1]    = H5Screate_simple(2, ds_size, NULL);
    mspace_id[0]    = H5S_ALL;
    mspace_id[1]    = H5S_ALL;

    if (print_dbg_msg)
        fprintf(stderr, "H5Dcreate 0 start\n");
    dset_ids[0] = H5Dcreate_async(grp_id, "dset0", mem_type_ids[0], fspace_id[0], H5P_DEFAULT, H5P_DEFAULT,
                                  H5P_DEFAULT, es_id);
    if (dset_ids[0] < 0) {
        fprintf(stderr, "Error with dset0 create\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5Dcreate 0 done\n");

    if (print_dbg_msg)
        fprintf(stderr, "H5Dcreate 1 start\n");
    dset_ids[1] = H5Dcreate_async(grp_id, "dset1", mem_type_ids[1], fspace_id[1], H5P_DEFAULT, H5P_DEFAULT,
                                  H5P_DEFAULT, es_id);
    if (dset_ids[1] < 0) {
        fprintf(stderr, "Error with dset1 create\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5Dcreate 1 done\n");

    if (print_dbg_msg)
        fprintf(stderr, "H5Dwrite multi start\n");
    status = H5Dwrite_multi_async(2, dset_ids, mem_type_ids, mspace_id, fspace_id, H5P_DEFAULT,
                                  (const void **)write_buf, es_id);
    if (status < 0) {
        fprintf(stderr, "Error with dset 0 write\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5Dwrite multi done\n");

    /* Finish the initial write before changing the caller-owned buffers. */
    if (H5ESwait(es_id, H5ES_WAIT_FOREVER, &num_in_progress, &op_failed) < 0 || num_in_progress ||
        op_failed) {
        ret = -1;
        goto done;
    }

    /* Copy from a nonzero memory offset while the second selection is empty. */
    const hsize_t memory_extent = 3, memory_start = 1, memory_count = 1, memory_block = 2;
    const hsize_t file_start[2] = {0, 1}, file_count[2] = {1, 2};
    empty_space  = H5Scopy(fspace_id[1]);
    partial_file = H5Scopy(fspace_id[0]);
    partial_mem  = H5Screate_simple(1, &memory_extent, NULL);
    if (empty_space < 0 || partial_file < 0 || partial_mem < 0 || H5Sselect_none(empty_space) < 0 ||
        H5Sselect_hyperslab(partial_file, H5S_SELECT_SET, file_start, NULL, file_count, NULL) < 0 ||
        H5Sselect_hyperslab(partial_mem, H5S_SELECT_SET, &memory_start, NULL, &memory_count, &memory_block) <
            0) {
        ret = -1;
        goto done;
    }
    hid_t mixed_mem_space[2]  = {partial_mem, empty_space};
    hid_t mixed_file_space[2] = {partial_file, empty_space};
    for (i = 0; i < DIMLEN * DIMLEN; ++i) {
        write_buf[0][i] = i + 100;
        write_buf[1][i] = -1;
    }
    if (H5Dwrite_multi_async(2, dset_ids, mem_type_ids, mixed_mem_space, mixed_file_space, H5P_DEFAULT,
                             (const void **)write_buf, es_id) < 0 ||
        H5ESwait(es_id, H5ES_WAIT_FOREVER, &num_in_progress, &op_failed) < 0 || num_in_progress ||
        op_failed) {
        fprintf(stderr, "Error with mixed-selection dataset write\n");
        ret = -1;
        goto done;
    }

    /* H5S_ALL as the memory dataspace adopts the explicit file selection. */
    const hsize_t single_point[2] = {0, 3};
    write_buf[0][3]               = 303;
    if (H5Sselect_elements(partial_file, H5S_SELECT_SET, 1, single_point) < 0 ||
        H5Dwrite_async(dset_ids[0], H5T_NATIVE_INT, H5S_ALL, partial_file, H5P_DEFAULT, write_buf[0], es_id) <
            0) {
        fprintf(stderr, "Error writing through the file selection\n");
        ret = -1;
        goto done;
    }

    if (print_dbg_msg)
        fprintf(stderr, "H5Dread multi start\n");
    hid_t paused_dxpl = H5Pcreate(H5P_DATASET_XFER);
    if (paused_dxpl < 0 || H5Pset_dxpl_pause(paused_dxpl, true) < 0)
        return 1;
    read_buf[1][1] = -1;
    status         = H5Dread_multi_async(2, dset_ids, mem_type_ids, mspace_id, fspace_id, paused_dxpl,
                                 (void **)read_buf, es_id);
    if (status < 0) {
        fprintf(stderr, "Error with dset 0 read\n");
        ret = -1;
        goto done;
    }
    if (H5Dwait(dset_ids[1], paused_dxpl) < 0 || read_buf[1][1] != 2) {
        fprintf(stderr, "Waiting on the second dataset missed the multi-dataset read\n");
        ret = -1;
    }
    H5Pclose(paused_dxpl);
    if (print_dbg_msg)
        fprintf(stderr, "H5Dread multi done\n");
    if (print_dbg_msg)
        fprintf(stderr, "H5ESwait start\n");

    status = H5ESwait(es_id, H5ES_WAIT_FOREVER, &num_in_progress, &op_failed);
    if (status < 0 || num_in_progress || op_failed) {
        fprintf(stderr, "Error with H5ESwait\n");
        ret = -1;
        goto done;
    }
    if (print_dbg_msg)
        fprintf(stderr, "H5ESwait done %lu %d\n", num_in_progress, (int)op_failed);

    // Verify read data
    for (i = 0; i < DIMLEN * DIMLEN; ++i) {
        int expected = i;
        if (i == 1 || i == 2)
            expected = i + 100;
        else if (i == 3)
            expected = 303;
        if (read_buf[0][i] != expected || read_buf[1][i] != 2 * i) {
            fprintf(stderr, "Error with mixed dataset read %d/%d %d/%d\n", read_buf[0][i], expected,
                    read_buf[1][i], i * 2);
            ret = -1;
            break;
        }
    }

    if (ret != -1)
        fprintf(stderr, "Finished verification\n");

    H5ESclose(es_id);
    H5Sclose(fspace_id[0]);
    H5Sclose(fspace_id[1]);
    H5Dclose(dset_ids[0]);
    H5Dclose(dset_ids[1]);
    H5Gclose(grp_id);
    H5Fclose(file_id);

done:
    if (empty_space >= 0)
        H5Sclose(empty_space);
    if (partial_file >= 0)
        H5Sclose(partial_file);
    if (partial_mem >= 0)
        H5Sclose(partial_mem);
    if (write_buf[0] != NULL)
        free(write_buf[0]);
    if (write_buf[1] != NULL)
        free(write_buf[1]);
    if (read_buf[0] != NULL)
        free(read_buf[0]);
    if (read_buf[1] != NULL)
        free(read_buf[1]);

    return ret;
}
